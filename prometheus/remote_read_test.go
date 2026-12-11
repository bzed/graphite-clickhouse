package prometheus

import (
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/klauspost/compress/snappy"
	"github.com/lomik/graphite-clickhouse/config"
	"github.com/lomik/graphite-clickhouse/helper/clickhouse"
	"github.com/lomik/graphite-clickhouse/helper/errs"
	"github.com/lomik/graphite-clickhouse/limiter"
	"github.com/prometheus/prometheus/prompb"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const testReadPath = "/api/v1/read"

// readBody snappy-encodes a prompb.ReadRequest into an HTTP POST request body.
func readBody(t *testing.T, req *prompb.ReadRequest) []byte {
	t.Helper()

	body, err := req.Marshal()
	require.NoError(t, err)

	return snappy.Encode(nil, body)
}

// doRead sends req to h and decodes the response. For non-200 responses the
// returned ReadResponse is empty; assert on resp.StatusCode instead.
func doRead(t *testing.T, h *ReadHandler, req *prompb.ReadRequest) (*http.Response, *prompb.ReadResponse) {
	t.Helper()

	httpReq := httptest.NewRequest(http.MethodPost, testReadPath, bytes.NewReader(readBody(t, req)))
	httpReq.Header.Set("Content-Encoding", "snappy")

	w := httptest.NewRecorder()
	h.ServeHTTP(w, httpReq)
	resp := w.Result()

	rr := &prompb.ReadResponse{}
	if resp.StatusCode == http.StatusOK {
		assert.Equal(t, "application/x-protobuf", resp.Header.Get("Content-Type"))
		assert.Equal(t, "snappy", resp.Header.Get("Content-Encoding"))

		raw, err := io.ReadAll(resp.Body)
		require.NoError(t, err)

		decoded, err := snappy.Decode(nil, raw)
		require.NoError(t, err)
		require.NoError(t, rr.Unmarshal(decoded))
	}

	return resp, rr
}

func TestReadSamples(t *testing.T) {
	h := NewReadHandler(&config.Config{})

	series := &prompb.TimeSeries{
		Labels: []prompb.Label{
			{Name: "__name__", Value: "up"},
			{Name: "job", Value: "a"},
		},
		Samples: []prompb.Sample{
			{Timestamp: 1000, Value: 1},
			{Timestamp: 2000, Value: 2},
		},
	}

	h.fetch = func(ctx context.Context, q *prompb.Query) ([]*prompb.TimeSeries, error) {
		return []*prompb.TimeSeries{series}, nil
	}

	req := &prompb.ReadRequest{Queries: []*prompb.Query{{
		Matchers: []*prompb.LabelMatcher{{
			Type:  prompb.LabelMatcher_EQ,
			Name:  "__name__",
			Value: "up",
		}},
	}}}

	resp, rr := doRead(t, h, req)
	require.Equal(t, http.StatusOK, resp.StatusCode)
	require.Len(t, rr.Results, 1)
	assert.Equal(t, series, rr.Results[0].Timeseries[0])
}

func TestReadTwoQueriesOrder(t *testing.T) {
	h := NewReadHandler(&config.Config{})

	h.fetch = func(ctx context.Context, q *prompb.Query) ([]*prompb.TimeSeries, error) {
		name := q.GetMatchers()[0].GetValue()
		return []*prompb.TimeSeries{{
			Labels:  []prompb.Label{{Name: "__name__", Value: name}},
			Samples: []prompb.Sample{{Timestamp: 1000, Value: 1}},
		}}, nil
	}

	req := &prompb.ReadRequest{Queries: []*prompb.Query{
		{Matchers: []*prompb.LabelMatcher{{
			Type:  prompb.LabelMatcher_EQ,
			Name:  "__name__",
			Value: "a",
		}}},
		{Matchers: []*prompb.LabelMatcher{{
			Type:  prompb.LabelMatcher_EQ,
			Name:  "__name__",
			Value: "b",
		}}},
	}}

	resp, rr := doRead(t, h, req)
	require.Equal(t, http.StatusOK, resp.StatusCode)
	require.Len(t, rr.Results, 2)
	require.Len(t, rr.Results[0].Timeseries, 1)
	require.Len(t, rr.Results[1].Timeseries, 1)
	assert.Equal(t, "a", rr.Results[0].Timeseries[0].Labels[0].Value)
	assert.Equal(t, "b", rr.Results[1].Timeseries[0].Labels[0].Value)
}

func TestReadNilHints(t *testing.T) {
	h := NewReadHandler(&config.Config{})

	called := false
	h.fetch = func(ctx context.Context, q *prompb.Query) ([]*prompb.TimeSeries, error) {
		called = true
		assert.Nil(t, q.Hints)
		return nil, nil
	}

	req := &prompb.ReadRequest{Queries: []*prompb.Query{{
		Matchers: []*prompb.LabelMatcher{{
			Type:  prompb.LabelMatcher_EQ,
			Name:  "__name__",
			Value: "up",
		}},
		// no Hints
	}}}

	resp, rr := doRead(t, h, req)
	require.Equal(t, http.StatusOK, resp.StatusCode)
	require.True(t, called)
	require.Len(t, rr.Results, 1)
	assert.Empty(t, rr.Results[0].Timeseries)
}

func TestReadBadSnappy(t *testing.T) {
	h := NewReadHandler(&config.Config{})

	// single 0xff byte: incomplete snappy varint header
	w := httptest.NewRecorder()
	h.ServeHTTP(w, httptest.NewRequest(http.MethodPost, testReadPath, bytes.NewReader([]byte{0xff})))

	assert.Equal(t, http.StatusBadRequest, w.Code)
}

func TestReadBadProto(t *testing.T) {
	h := NewReadHandler(&config.Config{})

	// valid snappy of garbage that is not a valid prompb.ReadRequest
	w := httptest.NewRecorder()
	h.ServeHTTP(w, httptest.NewRequest(
		http.MethodPost, testReadPath,
		bytes.NewReader(snappy.Encode(nil, []byte{0xff, 0xff, 0xff, 0xff})),
	))

	assert.Equal(t, http.StatusBadRequest, w.Code)
}

func TestReadTooLarge(t *testing.T) {
	h := NewReadHandler(&config.Config{})

	w := httptest.NewRecorder()
	h.ServeHTTP(w, httptest.NewRequest(
		http.MethodPost, testReadPath,
		bytes.NewReader(make([]byte, maxReadRequestSize+1)),
	))

	assert.Equal(t, http.StatusRequestEntityTooLarge, w.Code)
}

func TestReadSnappyBomb(t *testing.T) {
	h := NewReadHandler(&config.Config{})

	// snappy block with a varint header claiming more than maxReadRequestDecodedSize
	var buf bytes.Buffer
	var vbuf [binary.MaxVarintLen64]byte
	n := binary.PutUvarint(vbuf[:], uint64(maxReadRequestDecodedSize)+1)
	buf.Write(vbuf[:n])
	buf.Write([]byte("junk"))

	w := httptest.NewRecorder()
	h.ServeHTTP(w, httptest.NewRequest(http.MethodPost, testReadPath, &buf))

	assert.Equal(t, http.StatusRequestEntityTooLarge, w.Code)
}

func TestReadMethodNotAllowed(t *testing.T) {
	h := NewReadHandler(&config.Config{})

	w := httptest.NewRecorder()
	h.ServeHTTP(w, httptest.NewRequest(http.MethodGet, testReadPath, nil))
	assert.Equal(t, http.StatusMethodNotAllowed, w.Code)

	// any other path is not served
	w = httptest.NewRecorder()
	h.ServeHTTP(w, httptest.NewRequest(http.MethodPost, "/api/v1/query", nil))
	assert.Equal(t, http.StatusNotFound, w.Code)
}

func TestReadOnlyNegativeMatchers(t *testing.T) {
	// a closed local port: any ClickHouse access would fail here, so a 400
	// proves the rejection happens before the first query
	l, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	addr := l.Addr().String()
	require.NoError(t, l.Close())

	cfg := &config.Config{
		ClickHouse: config.ClickHouse{
			URL:          "http://" + addr,
			TaggedTable:  "graphite_tagged",
			IndexTimeout: time.Second,
			QueryParams: []config.QueryParam{{
				URL:         "http://" + addr,
				DataTimeout: time.Second,
				Limiter:     limiter.NoopLimiter{},
			}},
		},
	}

	h := NewReadHandler(cfg)

	const wantErr = "at least one matcher must select a non-empty value"

	tests := []struct {
		name     string
		matchers []*prompb.LabelMatcher
	}{
		{
			name:     "NEQ only",
			matchers: []*prompb.LabelMatcher{{Type: prompb.LabelMatcher_NEQ, Name: "job", Value: "x"}},
		},
		{
			name:     "EQ with empty value",
			matchers: []*prompb.LabelMatcher{{Type: prompb.LabelMatcher_EQ, Name: "job", Value: ""}},
		},
		{
			name:     "RE matching the empty string",
			matchers: []*prompb.LabelMatcher{{Type: prompb.LabelMatcher_RE, Name: "job", Value: ".*"}},
		},
		{
			name: "NEQ and RE matching the empty string",
			matchers: []*prompb.LabelMatcher{
				{Type: prompb.LabelMatcher_NEQ, Name: "job", Value: "x"},
				{Type: prompb.LabelMatcher_RE, Name: "instance", Value: ".*"},
			},
		},
		{
			name:     "no matchers",
			matchers: nil,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			w := httptest.NewRecorder()
			h.ServeHTTP(w, httptest.NewRequest(
				http.MethodPost, testReadPath,
				bytes.NewReader(readBody(t, &prompb.ReadRequest{Queries: []*prompb.Query{{
					Matchers: tt.matchers,
				}}})),
			))

			assert.Equal(t, http.StatusBadRequest, w.Code)
			assert.Contains(t, w.Body.String(), wantErr)
		})
	}

	t.Run("positive matcher reaches ClickHouse", func(t *testing.T) {
		w := httptest.NewRecorder()
		h.ServeHTTP(w, httptest.NewRequest(
			http.MethodPost, testReadPath,
			bytes.NewReader(readBody(t, &prompb.ReadRequest{Queries: []*prompb.Query{{
				Matchers: []*prompb.LabelMatcher{{Type: prompb.LabelMatcher_EQ, Name: "__name__", Value: "up"}},
			}}})),
		))

		// ClickHouse is unreachable on the closed port, so the request must
		// fail with something other than 400 (or success)
		assert.NotEqual(t, http.StatusBadRequest, w.Code)
		assert.NotEqual(t, http.StatusOK, w.Code)
	})
}

func TestReadReleasesSlotOnCancel(t *testing.T) {
	cfg := &config.Config{
		Prometheus: config.Prometheus{RemoteReadConcurrencyLimit: 1},
	}
	h := NewReadHandler(cfg)
	require.Equal(t, 1, cap(h.sem))

	reqBody := readBody(t, &prompb.ReadRequest{Queries: []*prompb.Query{{
		Matchers: []*prompb.LabelMatcher{{Type: prompb.LabelMatcher_EQ, Name: "__name__", Value: "up"}},
	}}})

	started := make(chan struct{})
	h.fetch = func(ctx context.Context, q *prompb.Query) ([]*prompb.TimeSeries, error) {
		close(started)
		<-ctx.Done()
		return nil, ctx.Err()
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	firstDone := make(chan struct{})
	go func() {
		defer close(firstDone)
		h.ServeHTTP(httptest.NewRecorder(),
			httptest.NewRequest(http.MethodPost, testReadPath, bytes.NewReader(reqBody)).WithContext(ctx))
	}()

	<-started
	cancel()
	<-firstDone // first request aborted, its slot must be released

	// now the second request must be served promptly
	h.fetch = func(ctx context.Context, q *prompb.Query) ([]*prompb.TimeSeries, error) {
		return []*prompb.TimeSeries{{
			Labels:  []prompb.Label{{Name: "__name__", Value: "up"}},
			Samples: []prompb.Sample{{Timestamp: 1000, Value: 1}},
		}}, nil
	}

	w2 := httptest.NewRecorder()
	secondDone := make(chan int)
	go func() {
		h.ServeHTTP(w2, httptest.NewRequest(http.MethodPost, testReadPath, bytes.NewReader(reqBody)))
		secondDone <- w2.Code
	}()

	select {
	case code := <-secondDone:
		assert.Equal(t, http.StatusOK, code)
	case <-time.After(time.Second):
		t.Fatal("second request did not complete within 1s: concurrency slot was not released")
	}
}

// TestReadReleasesSlotOnFetchPanic proves the per-query concurrency slot is
// released with defer: a panicking fetch must not leak the slot. A leaked
// slot would make every later remote_read wait until its deadline and answer
// 503 -- a sticky denial of service until restart.
func TestReadReleasesSlotOnFetchPanic(t *testing.T) {
	cfg := &config.Config{
		Prometheus: config.Prometheus{RemoteReadConcurrencyLimit: 1},
	}
	h := NewReadHandler(cfg)
	require.Equal(t, 1, cap(h.sem))

	h.fetch = func(ctx context.Context, q *prompb.Query) ([]*prompb.TimeSeries, error) {
		panic("fetch exploded")
	}

	reqBody := readBody(t, &prompb.ReadRequest{Queries: []*prompb.Query{{
		Matchers: []*prompb.LabelMatcher{{Type: prompb.LabelMatcher_EQ, Name: "__name__", Value: "up"}},
	}}})

	// the panic propagates out of ServeHTTP; recover it here the way
	// net/http recovers it per connection, so the test can live on
	func() {
		defer func() {
			_ = recover()
		}()
		h.ServeHTTP(httptest.NewRecorder(),
			httptest.NewRequest(http.MethodPost, testReadPath, bytes.NewReader(reqBody)))
	}()

	assert.Empty(t, h.sem, "the panicking fetch must not leak the concurrency slot")

	// a second request with a working fetch must be served promptly
	h.fetch = func(ctx context.Context, q *prompb.Query) ([]*prompb.TimeSeries, error) {
		return []*prompb.TimeSeries{{
			Labels:  []prompb.Label{{Name: "__name__", Value: "up"}},
			Samples: []prompb.Sample{{Timestamp: 1000, Value: 1}},
		}}, nil
	}

	w := httptest.NewRecorder()
	done := make(chan struct{})
	go func() {
		defer close(done)
		h.ServeHTTP(w, httptest.NewRequest(http.MethodPost, testReadPath, bytes.NewReader(reqBody)))
	}()

	select {
	case <-done:
		assert.Equal(t, http.StatusOK, w.Code)
	case <-time.After(time.Second):
		t.Fatal("second request did not complete within 1s: the panicking fetch leaked the concurrency slot")
	}
}

func TestReadConcurrencyFull(t *testing.T) {
	cfg := &config.Config{
		Prometheus: config.Prometheus{RemoteReadConcurrencyLimit: 1},
	}
	h := NewReadHandler(cfg)
	require.Equal(t, 1, cap(h.sem))

	h.sem <- struct{}{} // hold the only slot
	defer func() { <-h.sem }()

	h.fetch = func(ctx context.Context, q *prompb.Query) ([]*prompb.TimeSeries, error) {
		t.Error("fetch must not run while the concurrency limit is full")
		return nil, nil
	}

	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()

	w := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, testReadPath,
		bytes.NewReader(readBody(t, &prompb.ReadRequest{Queries: []*prompb.Query{{
			Matchers: []*prompb.LabelMatcher{{Type: prompb.LabelMatcher_EQ, Name: "__name__", Value: "up"}},
		}}}))).WithContext(ctx)
	h.ServeHTTP(w, req)

	assert.Equal(t, http.StatusServiceUnavailable, w.Code)
}

func TestRemoteReadTooManyQueries(t *testing.T) {
	h := NewReadHandler(&config.Config{})

	var fetchCalls int
	h.fetch = func(ctx context.Context, q *prompb.Query) ([]*prompb.TimeSeries, error) {
		fetchCalls++
		return nil, nil
	}

	query := func(name string) *prompb.Query {
		return &prompb.Query{Matchers: []*prompb.LabelMatcher{{
			Type:  prompb.LabelMatcher_EQ,
			Name:  "__name__",
			Value: name,
		}}}
	}

	t.Run("over the limit is rejected with 400 before any fetch", func(t *testing.T) {
		fetchCalls = 0

		queries := make([]*prompb.Query, 0, maxReadRequestQueries+1)
		for i := 0; i < maxReadRequestQueries+1; i++ {
			queries = append(queries, query(fmt.Sprintf("q%d", i)))
		}

		resp, _ := doRead(t, h, &prompb.ReadRequest{Queries: queries})
		body, err := io.ReadAll(resp.Body)
		require.NoError(t, err)

		assert.Equal(t, http.StatusBadRequest, resp.StatusCode)
		assert.Contains(t, string(body), "too many queries")
		assert.Equal(t, 0, fetchCalls, "fetch must not run when the query count is over the limit")
	})

	t.Run("at the limit all queries run", func(t *testing.T) {
		fetchCalls = 0

		queries := make([]*prompb.Query, 0, maxReadRequestQueries)
		for i := 0; i < maxReadRequestQueries; i++ {
			queries = append(queries, query(fmt.Sprintf("q%d", i)))
		}

		resp, rr := doRead(t, h, &prompb.ReadRequest{Queries: queries})

		require.Equal(t, http.StatusOK, resp.StatusCode)
		assert.Len(t, rr.Results, maxReadRequestQueries)
		assert.Equal(t, maxReadRequestQueries, fetchCalls)
	})
}

// TestRemoteReadSlotPerQuery pins the per-query semaphore behaviour: the
// slot is acquired inside the query loop (not once for the whole request) and
// the acquire waits on the request deadline, not only on the client context.
// A request queued behind a busy slot must therefore give up with 503 after
// its deadline even while the client stays connected -- under a
// hold-for-the-whole-request semaphore it would block forever.
func TestRemoteReadSlotPerQuery(t *testing.T) {
	orig := readRequestTimeout
	readRequestTimeout = func(*config.Config) time.Duration { return 50 * time.Millisecond }
	t.Cleanup(func() { readRequestTimeout = orig })

	cfg := &config.Config{
		Prometheus: config.Prometheus{RemoteReadConcurrencyLimit: 1},
	}
	h := NewReadHandler(cfg)
	require.Equal(t, 1, cap(h.sem))

	h.sem <- struct{}{} // hold the only slot for the whole test
	defer func() { <-h.sem }()

	fetchCalled := false
	h.fetch = func(ctx context.Context, q *prompb.Query) ([]*prompb.TimeSeries, error) {
		fetchCalled = true
		return nil, nil
	}

	queries := make([]*prompb.Query, 0, 3)
	for i := 0; i < 3; i++ {
		queries = append(queries, &prompb.Query{Matchers: []*prompb.LabelMatcher{{
			Type:  prompb.LabelMatcher_EQ,
			Name:  "__name__",
			Value: fmt.Sprintf("q%d", i),
		}}})
	}

	// the client context stays alive: only the request deadline may end this
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	w := httptest.NewRecorder()
	done := make(chan struct{})
	go func() {
		defer close(done)
		h.ServeHTTP(w, httptest.NewRequest(http.MethodPost, testReadPath, bytes.NewReader(readBody(t, &prompb.ReadRequest{Queries: queries}))).WithContext(ctx))
	}()

	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("handler did not give up waiting for the concurrency slot; slot acquire must respect the request deadline")
	}

	assert.False(t, fetchCalled, "fetch must not run while waiting for the slot")
	assert.Equal(t, http.StatusServiceUnavailable, w.Code)
	assert.Contains(t, w.Body.String(), "too many concurrent requests")
}

// TestReadRequestTimeoutMargin pins the per-request deadline derivation: the
// deadline is the server write timeout minus a small margin, so that when it
// expires the handler can still write its own answer (the 503 for a full
// concurrency pool, the 500/503 for a fetch error) before the write deadline
// passes and the client only sees a bare connection close.
func TestReadRequestTimeoutMargin(t *testing.T) {
	// the production budget is at least 30s (RequestTimeout adds a 30s
	// margin), so the subtraction always leaves a usable deadline
	assert.Equal(t, 25*time.Second, requestDeadline(30*time.Second))
	assert.Equal(t, 5*time.Minute+25*time.Second, requestDeadline(5*time.Minute+30*time.Second))

	// a pathological small budget floors at a sane minimum instead of going
	// zero or negative
	assert.Equal(t, readDeadlineMin, requestDeadline(3*time.Second))
	assert.Equal(t, readDeadlineMin, requestDeadline(0))

	// the hook ServeHTTP uses applies the margin to the write timeout
	assert.Equal(t, requestDeadline((&config.Config{}).RequestTimeout()), readRequestTimeout(&config.Config{}))
}

// TestRemoteReadDeadline checks that one remote_read request carries a
// deadline across all its queries: a fetch that waits on the request context
// sees context.DeadlineExceeded when it expires, and the handler maps it to
// 503 via errorStatus.
func TestRemoteReadDeadline(t *testing.T) {
	// the production deadline is at least 30s plus the clickhouse timeouts,
	// so tests shorten it through the readRequestTimeout hook
	orig := readRequestTimeout
	readRequestTimeout = func(*config.Config) time.Duration { return 10 * time.Millisecond }
	t.Cleanup(func() { readRequestTimeout = orig })

	h := NewReadHandler(&config.Config{})

	var gotErr error
	h.fetch = func(ctx context.Context, q *prompb.Query) ([]*prompb.TimeSeries, error) {
		<-ctx.Done() // wait for the request deadline to expire
		gotErr = ctx.Err()
		return nil, gotErr
	}

	req := &prompb.ReadRequest{Queries: []*prompb.Query{{
		Matchers: []*prompb.LabelMatcher{{
			Type:  prompb.LabelMatcher_EQ,
			Name:  "__name__",
			Value: "up",
		}},
	}}}

	resp, _ := doRead(t, h, req)
	body, err := io.ReadAll(resp.Body)
	require.NoError(t, err)

	assert.Equal(t, http.StatusServiceUnavailable, resp.StatusCode)
	assert.Contains(t, string(body), "context deadline exceeded")
	assert.ErrorIs(t, gotErr, context.DeadlineExceeded,
		"fetch must receive the request deadline context, not just the client context")
}

// TestRemoteReadSanitizesClickHouseErrors proves a raw ClickHouse error from
// the query stack never reaches the client: the answer carries the status
// clickhouse.HandleError gives for the same error, and neither the upstream
// body nor table details appear in it.
func TestRemoteReadSanitizesClickHouseErrors(t *testing.T) {
	const chBody404 = "Code: 60. DB::Exception: Table default.graphite_tagged doesn't exist (UNKNOWN_TABLE)"

	wrapErr := clickhouse.NewErrWithDescr("Malformed response from clickhouse", "<internal parse detail>")

	req := &prompb.ReadRequest{Queries: []*prompb.Query{{
		Matchers: []*prompb.LabelMatcher{{
			Type:  prompb.LabelMatcher_EQ,
			Name:  "__name__",
			Value: "up",
		}},
	}}}

	tests := []struct {
		name string
		err  error
		// the error HandleError is asked about: a wrapped storage error is
		// routed through its storage part, so that is the reference
		refErr error
	}{
		{
			name: "ErrWithDescr carrying a ClickHouse body",
			err:  clickhouse.NewErrWithDescr("clickhouse response status 404", chBody404),
		},
		{
			// since the 5xx error is built in the clickhouse helper with just
			// the status, the body never enters the error message
			name: "ErrorWithCode from a reverse-proxy 502",
			err:  errs.NewErrorWithCode("clickhouse response status 502", http.StatusBadGateway),
		},
		{
			name:   "storage error wrapped by the fetch stack",
			err:    fmt.Errorf("prepareData failed: %w", wrapErr),
			refErr: wrapErr,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			h := NewReadHandler(&config.Config{})
			h.fetch = func(ctx context.Context, q *prompb.Query) ([]*prompb.TimeSeries, error) {
				return nil, tt.err
			}

			resp, _ := doRead(t, h, req)
			body, err := io.ReadAll(resp.Body)
			require.NoError(t, err)

			notIn := []string{"DB::Exception", "doesn't exist", "internal parse detail", "secret-internal-detail"}
			for _, s := range notIn {
				assert.NotContains(t, string(body), s)
			}

			// the status must be what HandleError gives for the storage error
			refErr := tt.refErr
			if refErr == nil {
				refErr = tt.err
			}

			ref := httptest.NewRecorder()
			wantStatus, _ := clickhouse.HandleError(ref, refErr)
			assert.Equal(t, wantStatus, resp.StatusCode)
			assert.Equal(t, strings.TrimSpace(ref.Body.String()), strings.TrimSpace(string(body)))
		})
	}

	t.Run("storage error through the real fetch stack", func(t *testing.T) {
		// a stub ClickHouse where the tagged lookup fails with a Code: 60 body
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(http.StatusNotFound)
			_, _ = w.Write([]byte(chBody404))
		}))
		defer srv.Close()

		cfg := &config.Config{
			ClickHouse: config.ClickHouse{
				URL:          srv.URL,
				TaggedTable:  "graphite_tagged",
				IndexTimeout: time.Second,
				QueryParams: []config.QueryParam{{
					URL:         srv.URL,
					DataTimeout: time.Second,
					Limiter:     limiter.NoopLimiter{},
				}},
			},
		}
		h := NewReadHandler(cfg)

		resp, _ := doRead(t, h, req)
		body, err := io.ReadAll(resp.Body)
		require.NoError(t, err)

		assert.NotContains(t, string(body), "DB::Exception")
		assert.NotContains(t, string(body), "doesn't exist")
		assert.Contains(t, string(body), "Storage default tables damaged")
		assert.Equal(t, http.StatusServiceUnavailable, resp.StatusCode)
	})

	t.Run("handler sentinel errors keep their own answer", func(t *testing.T) {
		h := NewReadHandler(&config.Config{})
		h.fetch = func(ctx context.Context, q *prompb.Query) ([]*prompb.TimeSeries, error) {
			return nil, errNoPositiveMatchers
		}

		w := httptest.NewRecorder()
		h.ServeHTTP(w, httptest.NewRequest(http.MethodPost, testReadPath, bytes.NewReader(readBody(t, &prompb.ReadRequest{Queries: []*prompb.Query{{
			Matchers: []*prompb.LabelMatcher{{Type: prompb.LabelMatcher_NEQ, Name: "job", Value: "x"}},
		}}}))))

		assert.Equal(t, http.StatusBadRequest, w.Code)
		assert.Contains(t, w.Body.String(), "at least one matcher must select a non-empty value")
	})
}

func TestQueryTimeRange(t *testing.T) {
	// fixed for stable results; restored after the test
	timeNow = func() time.Time {
		// 2022-11-29 09:30:47 UTC
		return time.Unix(1669714247, 0)
	}
	t.Cleanup(func() {
		timeNow = time.Now
	})

	cfg := &config.Config{
		ClickHouse: config.ClickHouse{
			TaggedAutocompleDays: 4,
		},
	}

	tests := []struct {
		name      string
		startMs   int64
		endMs     int64
		wantFrom  int64
		wantUntil int64
	}{
		{
			name:      "default from/until",
			wantFrom:  1669368647, // timeNow() - config.Clickhouse.TaggedAutocompleDays
			wantUntil: 1669714247, // timeNow() result
		},
		{
			name:      "start/end set",
			startMs:   1669453200000,
			endMs:     1669626000000,
			wantFrom:  1669453200,
			wantUntil: 1669626000,
		},
		{
			name: "start/end overflow ClickHouse Date range",
			// ClickHouse supported range of values by the Date type:  [1970-01-01, 2149-06-06]
			startMs:   5662310400001,
			endMs:     5662310400100,
			wantFrom:  1669368647, // timeNow() - config.Clickhouse.TaggedAutocompleDays
			wantUntil: 1669714247, // timeNow() result
		},
		{
			name:      "start only, until defaults",
			startMs:   1669453200000,
			wantFrom:  1669453200,
			wantUntil: 1669714247,
		},
		{
			name:      "end only, from defaults",
			endMs:     1669626000000,
			wantFrom:  1669280400, // until - TaggedAutocompleDays
			wantUntil: 1669626000,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			q := &prompb.Query{
				StartTimestampMs: tt.startMs,
				EndTimestampMs:   tt.endMs,
			}

			gotFrom, gotUntil := queryTimeRange(cfg, q)
			assert.Equal(t, tt.wantFrom, gotFrom, fmt.Sprintf("from: want %d, got %d", tt.wantFrom, gotFrom))
			assert.Equal(t, tt.wantUntil, gotUntil, fmt.Sprintf("until: want %d, got %d", tt.wantUntil, gotUntil))
		})
	}
}
