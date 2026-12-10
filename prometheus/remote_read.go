//go:build !noprom
// +build !noprom

package prometheus

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"time"

	"github.com/klauspost/compress/snappy"
	"github.com/lomik/graphite-clickhouse/config"
	"github.com/lomik/graphite-clickhouse/helper/errs"
	"github.com/lomik/graphite-clickhouse/limiter"
	"github.com/lomik/graphite-clickhouse/logs"
	"github.com/lomik/graphite-clickhouse/pkg/scope"
	"github.com/prometheus/prometheus/prompb"
)

const (
	// readPath is the only path served by ReadHandler
	readPath = "/api/v1/read"

	// maxReadRequestSize is the maximum compressed request body size (4 MiB)
	maxReadRequestSize = 4 << 20
	// maxReadRequestDecodedSize is the maximum snappy-decoded request size (32 MiB),
	// checked with snappy.DecodedLen before decoding
	maxReadRequestDecodedSize = 32 << 20

	// defaultReadStepMs is the query step used when Hints are absent
	defaultReadStepMs = 60000
)

var (
	// errBadRequest wraps errors that map to HTTP 400
	errBadRequest = errors.New("bad request")
	// errTooLarge wraps errors that map to HTTP 413
	errTooLarge = errors.New("request too large")
	// errNoPositiveMatchers rejects queries that can not be served without
	// an unindexed full scan of the tag table; see hasPositiveMatcher
	errNoPositiveMatchers = errors.New("at least one matcher must select a non-empty value")
)

// ReadHandler serves Prometheus remote_read requests:
// POST /api/v1/read with a snappy-encoded prompb.ReadRequest, answered with
// a snappy-encoded prompb.ReadResponse (SAMPLES only).
type ReadHandler struct {
	cfg *config.Config
	sem chan struct{}
	// fetch resolves a single query; defaults to fetchClickHouse, tests replace it
	fetch func(ctx context.Context, q *prompb.Query) ([]*prompb.TimeSeries, error)
}

// NewReadHandler returns a new ReadHandler.
// RemoteReadConcurrencyLimit <= 0 means unlimited concurrent requests.
func NewReadHandler(cfg *config.Config) *ReadHandler {
	h := &ReadHandler{
		cfg: cfg,
	}
	h.fetch = h.fetchClickHouse

	if cfg.Prometheus.RemoteReadConcurrencyLimit > 0 {
		h.sem = make(chan struct{}, cfg.Prometheus.RemoteReadConcurrencyLimit)
	}

	return h
}

// ServeHTTP implements http.Handler.
func (h *ReadHandler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	start := time.Now()
	status := http.StatusOK

	accessLogger := scope.LoggerWithHeaders(r.Context(), r, h.cfg.Common.HeadersToLog).Named("http")
	defer func() {
		logs.AccessLog(accessLogger, h.cfg, r, status, time.Since(start), 0, false, false)
	}()

	if r.URL.Path != readPath {
		status = http.StatusNotFound
		http.NotFound(w, r)
		return
	}

	if r.Method != http.MethodPost {
		status = http.StatusMethodNotAllowed
		w.Header().Set("Allow", http.MethodPost)
		http.Error(w, "method not allowed", status)
		return
	}

	req, err := h.decodeRequest(r)
	if err != nil {
		status = errorStatus(err)
		http.Error(w, err.Error(), status)
		return
	}

	// when the limit is full, wait until the request context is done
	if h.sem != nil {
		select {
		case h.sem <- struct{}{}:
			defer func() { <-h.sem }()
		case <-r.Context().Done():
			status = http.StatusServiceUnavailable
			http.Error(w, errConcurrencyFull.Error(), status)
			return
		}
	}

	resp := &prompb.ReadResponse{
		Results: make([]*prompb.QueryResult, 0, len(req.Queries)),
	}

	for _, q := range req.Queries {
		timeseries, err := h.fetch(r.Context(), q)
		if err != nil {
			status = errorStatus(err)
			http.Error(w, err.Error(), status)
			return
		}

		resp.Results = append(resp.Results, &prompb.QueryResult{Timeseries: timeseries})
	}

	body, err := resp.Marshal()
	if err != nil {
		status = http.StatusInternalServerError
		http.Error(w, err.Error(), status)
		return
	}

	w.Header().Set("Content-Type", "application/x-protobuf")
	w.Header().Set("Content-Encoding", "snappy")
	w.Write(snappy.Encode(nil, body))
}

// decodeRequest reads, snappy-decodes and unmarshals the request body.
func (h *ReadHandler) decodeRequest(r *http.Request) (*prompb.ReadRequest, error) {
	body, err := io.ReadAll(io.LimitReader(r.Body, maxReadRequestSize+1))
	if err != nil {
		return nil, fmt.Errorf("%w: %s", errBadRequest, err)
	}

	if len(body) > maxReadRequestSize {
		return nil, errTooLarge
	}

	decodedLen, err := snappy.DecodedLen(body)
	if err != nil {
		return nil, fmt.Errorf("%w: %s", errBadRequest, err)
	}

	if decodedLen > maxReadRequestDecodedSize {
		return nil, errTooLarge
	}

	decoded, err := snappy.Decode(nil, body)
	if err != nil {
		return nil, fmt.Errorf("%w: %s", errBadRequest, err)
	}

	var req prompb.ReadRequest
	if err := req.Unmarshal(decoded); err != nil {
		return nil, fmt.Errorf("%w: %s", errBadRequest, err)
	}

	return &req, nil
}

// errConcurrencyFull is reported when the concurrency limit is full and the
// request context is done while waiting for a slot
var errConcurrencyFull = errors.New("too many concurrent requests, context done")

// errorStatus maps an internal error to an HTTP status code:
// errTooLarge -> 413, errBadRequest/errNoPositiveMatchers -> 400,
// errs.ErrorWithCode -> its code, limiter/ctx timeouts -> 503, rest -> 500.
func errorStatus(err error) int {
	switch {
	case errors.Is(err, errTooLarge):
		return http.StatusRequestEntityTooLarge
	case errors.Is(err, errBadRequest), errors.Is(err, errNoPositiveMatchers):
		return http.StatusBadRequest
	}

	var errWithCode errs.ErrorWithCode
	if errors.As(err, &errWithCode) {
		return errWithCode.Code
	}

	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) ||
		errors.Is(err, limiter.ErrTimeout) || errors.Is(err, limiter.ErrOverflow) {
		return http.StatusServiceUnavailable
	}

	return http.StatusInternalServerError
}
