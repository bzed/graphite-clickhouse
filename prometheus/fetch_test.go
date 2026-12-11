package prometheus

import (
	"bytes"
	"context"
	"encoding/binary"
	"io"
	"math"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/lomik/graphite-clickhouse/config"
	"github.com/lomik/graphite-clickhouse/helper/rollup"
	"github.com/lomik/graphite-clickhouse/limiter"
	"github.com/lomik/graphite-clickhouse/metrics"
	"github.com/prometheus/prometheus/prompb"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func putUvarint(buf *bytes.Buffer, v uint64) {
	var vb [binary.MaxVarintLen64]byte
	n := binary.PutUvarint(vb[:], v)
	buf.Write(vb[:n])
}

// chQuery extracts the SQL of a ClickHouse request: the clickhouse helper
// sends it as the raw POST body, or as a URL parameter when external data is used.
func chQuery(r *http.Request) string {
	if q := r.URL.Query().Get("query"); q != "" {
		return q
	}

	body, err := io.ReadAll(r.Body)
	if err != nil {
		return ""
	}

	return string(body)
}

// aggregatedRow builds one RowBinary row in the format expected by
// dataSplitAggregated: uvarint name, name, uvarint len, times, uvarint len, values.
func aggregatedRow(name string, times []uint32, values []float64) []byte {
	var buf bytes.Buffer

	putUvarint(&buf, uint64(len(name)))
	buf.WriteString(name)

	putUvarint(&buf, uint64(len(times)))
	for _, t := range times {
		var vb [4]byte
		binary.LittleEndian.PutUint32(vb[:], t)
		buf.Write(vb[:])
	}

	putUvarint(&buf, uint64(len(values)))
	for _, v := range values {
		var vb [8]byte
		binary.LittleEndian.PutUint64(vb[:], math.Float64bits(v))
		buf.Write(vb[:])
	}

	return buf.Bytes()
}

// TestFetchClickHouse runs the real fetchClickHouse path against a mock
// ClickHouse: tagged lookup + aggregated data query. Asserts that series
// names come from the alias display names, NaN points are dropped and
// sample timestamps are milliseconds.
func TestFetchClickHouse(t *testing.T) {
	timeNow = func() time.Time {
		// 2022-11-29 09:30:47 UTC
		return time.Unix(1669714247, 0)
	}
	t.Cleanup(func() {
		timeNow = time.Now
	})

	var mockBody bytes.Buffer
	mockBody.Write(aggregatedRow("up?job=a",
		[]uint32{1669714200, 1669714260, 1669714320},
		[]float64{1.5, math.NaN(), 2.5},
	))
	// this series is NaN-only and must be omitted from the response
	mockBody.Write(aggregatedRow("down?job=b",
		[]uint32{1669714200},
		[]float64{math.NaN()},
	))

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		query := chQuery(r)

		switch {
		case strings.Contains(query, "SELECT Path FROM"): // tagged lookup
			w.Write([]byte("up?job=a\ndown?job=b\n"))
		case strings.Contains(query, "anyResample"): // aggregated data query
			w.Write(mockBody.Bytes())
		default:
			http.Error(w, "unexpected query: "+query, http.StatusBadGateway)
		}
	}))
	defer srv.Close()

	rollupRules, err := rollup.NewDefault(0, "avg")
	require.NoError(t, err)

	cfg := &config.Config{
		ClickHouse: config.ClickHouse{
			URL:                  srv.URL,
			TaggedTable:          "graphite_tagged",
			TaggedAutocompleDays: 4,
			IndexTimeout:         10 * time.Second,
			ConnectTimeout:       time.Second,
			DataTimeout:          10 * time.Second,
			InternalAggregation:  true,
			MaxDataPoints:        1048576,
			QueryParams: []config.QueryParam{{
				URL:         srv.URL,
				DataTimeout: 10 * time.Second,
				Limiter:     limiter.NoopLimiter{},
			}},
		},
		DataTable: []config.DataTable{{
			Table:        "graphite_data",
			ContextMap:   map[string]bool{"graphite": true, "prometheus": true},
			Rollup:       rollupRules,
			QueryMetrics: metrics.InitQueryMetrics("prometheus_fetch_test", nil),
		}},
	}

	h := NewReadHandler(cfg)

	q := &prompb.Query{
		StartTimestampMs: 1669710000000,
		EndTimestampMs:   1669720000000,
		Matchers: []*prompb.LabelMatcher{
			{Type: prompb.LabelMatcher_EQ, Name: "__name__", Value: "up"},
			{Type: prompb.LabelMatcher_EQ, Name: "job", Value: "a"},
		},
		Hints: &prompb.ReadHints{StepMs: 60000},
	}

	series, err := h.fetchClickHouse(context.Background(), q)
	require.NoError(t, err)

	want := []*prompb.TimeSeries{{
		Labels: []prompb.Label{
			{Name: "__name__", Value: "up"},
			{Name: "job", Value: "a"},
		},
		// NaN point at 1669714260 is dropped, timestamps are ms
		Samples: []prompb.Sample{
			{Timestamp: 1669714200000, Value: 1.5},
			{Timestamp: 1669714320000, Value: 2.5},
		},
	}}
	assert.Equal(t, want, series)
}

// TestFetchClickHouseEmptyIndex checks that an empty tagged lookup returns
// no series without querying the data table.
func TestFetchClickHouseEmptyIndex(t *testing.T) {
	unexpected := make(chan string, 1)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		query := chQuery(r)

		if strings.Contains(query, "SELECT Path FROM") {
			w.Write(nil) // no series found
			return
		}

		unexpected <- query
		http.Error(w, "unexpected query: "+query, http.StatusBadGateway)
	}))
	defer srv.Close()

	rollupRules, err := rollup.NewDefault(0, "avg")
	require.NoError(t, err)

	cfg := &config.Config{
		ClickHouse: config.ClickHouse{
			URL:                  srv.URL,
			TaggedTable:          "graphite_tagged",
			TaggedAutocompleDays: 4,
			IndexTimeout:         10 * time.Second,
			ConnectTimeout:       time.Second,
			QueryParams: []config.QueryParam{{
				URL:         srv.URL,
				DataTimeout: 10 * time.Second,
				Limiter:     limiter.NoopLimiter{},
			}},
		},
		DataTable: []config.DataTable{{
			Table:        "graphite_data",
			ContextMap:   map[string]bool{"graphite": true, "prometheus": true},
			Rollup:       rollupRules,
			QueryMetrics: metrics.InitQueryMetrics("prometheus_fetch_test_empty", nil),
		}},
	}

	h := NewReadHandler(cfg)

	q := &prompb.Query{
		StartTimestampMs: 1669710000000,
		EndTimestampMs:   1669720000000,
		Matchers: []*prompb.LabelMatcher{
			{Type: prompb.LabelMatcher_EQ, Name: "__name__", Value: "nonexistent"},
		},
	}

	series, err := h.fetchClickHouse(context.Background(), q)
	require.NoError(t, err)
	assert.Empty(t, series)

	select {
	case query := <-unexpected:
		t.Fatalf("unexpected data query: %s", query)
	default:
	}
}

// TestRemoteReadReleasesFinderSlotBeforeFetch runs fetchClickHouse against a
// capacity-1 query limiter: the finder stage must release the slot before
// MultiTarget.Fetch takes its own slot of the same pool. Holding the finder
// slot across the data stage makes the request block on the slot it already
// holds and fail with limiter.ErrTimeout after DataTimeout.
func TestRemoteReadReleasesFinderSlotBeforeFetch(t *testing.T) {
	var mockBody bytes.Buffer
	mockBody.Write(aggregatedRow("up?job=a", []uint32{1669714200}, []float64{1.5}))

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		query := chQuery(r)

		switch {
		case strings.Contains(query, "SELECT Path FROM"): // tagged lookup
			w.Write([]byte("up?job=a\n"))
		case strings.Contains(query, "anyResample"): // aggregated data query
			w.Write(mockBody.Bytes())
		default:
			http.Error(w, "unexpected query: "+query, http.StatusBadGateway)
		}
	}))
	defer srv.Close()

	rollupRules, err := rollup.NewDefault(0, "avg")
	require.NoError(t, err)

	cfg := &config.Config{
		ClickHouse: config.ClickHouse{
			URL:                  srv.URL,
			TaggedTable:          "graphite_tagged",
			TaggedAutocompleDays: 4,
			IndexTimeout:         10 * time.Second,
			ConnectTimeout:       time.Second,
			DataTimeout:          300 * time.Millisecond,
			InternalAggregation:  true,
			MaxDataPoints:        1048576,
			QueryParams: []config.QueryParam{{
				URL:         srv.URL,
				DataTimeout: 300 * time.Millisecond,
				Limiter:     limiter.NewLimiter(1, false, "render", "slot_test"),
			}},
		},
		DataTable: []config.DataTable{{
			Table:        "graphite_data",
			ContextMap:   map[string]bool{"graphite": true, "prometheus": true},
			Rollup:       rollupRules,
			QueryMetrics: metrics.InitQueryMetrics("prometheus_fetch_slot_test", nil),
		}},
	}

	h := NewReadHandler(cfg)

	q := &prompb.Query{
		StartTimestampMs: 1669710000000,
		EndTimestampMs:   1669720000000,
		Matchers: []*prompb.LabelMatcher{
			{Type: prompb.LabelMatcher_EQ, Name: "__name__", Value: "up"},
		},
		Hints: &prompb.ReadHints{StepMs: 60000},
	}

	series, err := h.fetchClickHouse(context.Background(), q)
	require.NoError(t, err, "finder slot must be released before the data stage takes one")
	assert.Len(t, series, 1)
}
