package main

import (
	"bytes"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/lomik/graphite-clickhouse/config"
	"github.com/lomik/graphite-clickhouse/metrics"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestNewServerTimeouts(t *testing.T) {
	// the write timeout comes from the config via cfg.RequestTimeout();
	// whatever value is passed must reach the server unchanged
	writeTimeout := 6*time.Minute + 30*time.Second

	srv := newServer("127.0.0.1:0", nil, writeTimeout)

	assert.Equal(t, 10*time.Second, srv.ReadHeaderTimeout)
	assert.Equal(t, time.Minute, srv.ReadTimeout)
	assert.Equal(t, writeTimeout, srv.WriteTimeout)
	assert.Equal(t, 2*time.Minute, srv.IdleTimeout)

	assert.EqualValues(t, 16<<20, maxRequestBodySize) // 16 MiB
}

func TestMainHandlerBodyLimit(t *testing.T) {
	metrics.DisableMetrics() // handlers report metrics; keep them as no-ops

	cfg := config.New()
	app := App{config: cfg}

	ts := httptest.NewServer(newMux(cfg, &app))
	defer ts.Close()

	// A ~1 MiB form is well under the limit and must not be rejected as 413.
	smallBody := "format=pickle&query=&padding=" + strings.Repeat("a", 1<<20)
	resp, err := http.Post(ts.URL+"/metrics/find/", "application/x-www-form-urlencoded", strings.NewReader(smallBody))
	require.NoError(t, err)
	resp.Body.Close()
	assert.NotEqual(t, http.StatusRequestEntityTooLarge, resp.StatusCode, "1 MiB body must not hit the request limit")

	// A 17 MiB body is over the 16 MiB limit and must be rejected up front.
	bigBody := bytes.NewReader(bytes.Repeat([]byte("a"), 17<<20))
	resp, err = http.Post(ts.URL+"/metrics/find/", "application/x-www-form-urlencoded", bigBody)
	require.NoError(t, err)
	resp.Body.Close()
	assert.Equal(t, http.StatusRequestEntityTooLarge, resp.StatusCode, "17 MiB body must be rejected with 413")
}
