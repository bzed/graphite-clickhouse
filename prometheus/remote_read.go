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
	"github.com/lomik/graphite-clickhouse/helper/clickhouse"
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

	// maxReadRequestQueries bounds how many stored queries one request may
	// execute; the byte caps above do not count messages, and a single small
	// upload must not turn into an unbounded number of ClickHouse queries
	maxReadRequestQueries = 100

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

const (
	// readDeadlineMargin is subtracted from the server write timeout when
	// deriving the per-request deadline: the deadline must expire while the
	// write deadline is still ahead, so the handler's own answer (503 for a
	// full concurrency pool, 500/503 for a fetch error) can still reach the
	// client instead of only a bare connection close.
	readDeadlineMargin = 5 * time.Second

	// readDeadlineMin is the sane minimum for the per-request deadline; the
	// production write timeout is always at least 30s
	// (config.Config.RequestTimeout), so this floor only guards pathological
	// configurations.
	readDeadlineMin = 1 * time.Second
)

// requestDeadline derives the per-request deadline from the server write
// timeout: a margin ahead of the write deadline, floored at readDeadlineMin.
func requestDeadline(writeTimeout time.Duration) time.Duration {
	if d := writeTimeout - readDeadlineMargin; d >= readDeadlineMin {
		return d
	}

	return readDeadlineMin
}

// readRequestTimeout is the deadline for a single remote_read request, across
// all of its queries: the server write timeout minus readDeadlineMargin, so
// the handler's own error answer still fits into the write window. It is an
// indirection so unit tests can shorten it.
var readRequestTimeout = func(c *config.Config) time.Duration {
	return requestDeadline(c.RequestTimeout())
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

	// a single upload must not turn into an unbounded number of ClickHouse
	// queries: the byte caps do not count messages
	if len(req.Queries) > maxReadRequestQueries {
		status = http.StatusBadRequest
		err = fmt.Errorf("%w: too many queries", errBadRequest)
		http.Error(w, err.Error(), status)
		return
	}

	// bound the whole request, so nothing upstream of the client disconnect
	// (a stalled query, a long query list) holds its concurrency slot or
	// ClickHouse capacity indefinitely; the deadline expires readDeadlineMargin
	// before the server write timeout, so this handler's own answer still fits
	// into the write window
	ctx, cancel := context.WithTimeout(r.Context(), readRequestTimeout(h.cfg))
	defer cancel()

	resp := &prompb.ReadResponse{
		Results: make([]*prompb.QueryResult, 0, len(req.Queries)),
	}

	for _, q := range req.Queries {
		// take the slot per query and give it right back, so a long request
		// cannot monopolise the pool for its whole run; the wait honours the
		// request deadline, not just a client disconnect
		if h.sem != nil {
			select {
			case h.sem <- struct{}{}:
			case <-ctx.Done():
				status = http.StatusServiceUnavailable
				http.Error(w, errConcurrencyFull.Error(), status)
				return
			}
		}

		// release the slot from a defer inside a per-query closure: if fetch
		// panics, the panic unwinds through this defer first, so the slot can
		// never leak (net/http recovers the panic per connection, but a leaked
		// slot would starve every later request until restart)
		timeseries, err := func() ([]*prompb.TimeSeries, error) {
			if h.sem != nil {
				defer func() { <-h.sem }()
			}

			return h.fetch(ctx, q)
		}()

		if err != nil {
			status = writeErrorResponse(w, err)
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
	_, _ = w.Write(snappy.Encode(nil, body))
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
// request deadline is reached while waiting for a slot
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

// writeErrorResponse answers err and returns its HTTP status. ClickHouse
// storage errors (and their wrapped forms, e.g. "prepareData failed: ...")
// go through clickhouse.HandleError, the single gate that turns storage
// errors into answers with generic messages -- an upstream body (table
// names, query text, internal addresses, reverse-proxy error pages) must
// never reach the client. The handler's own request errors (errTooLarge,
// errBadRequest, ...) and context/limiter errors keep their errorStatus
// mapping and their short, safe text.
func writeErrorResponse(w http.ResponseWriter, err error) int {
	var (
		errWithDescr *clickhouse.ErrWithDescr
		errWithCode  errs.ErrorWithCode
	)

	switch {
	case errors.As(err, &errWithDescr):
		// pass the storage error itself: HandleError type-asserts at the top level
		status, _ := clickhouse.HandleError(w, errWithDescr)
		return status
	case errors.As(err, &errWithCode):
		status, _ := clickhouse.HandleError(w, errs.NewErrorWithCode(errWithCode.Error(), errWithCode.Code))
		return status
	}

	status := errorStatus(err)
	http.Error(w, err.Error(), status)

	return status
}
