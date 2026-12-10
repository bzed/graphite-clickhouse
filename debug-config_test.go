package main

import (
	"bytes"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/lomik/graphite-clickhouse/config"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestDebugConfigRedacted(t *testing.T) {
	cfg := config.New()
	cfg.ClickHouse.URL = "http://user:secret@ch:8123/"
	cfg.ClickHouse.QueryParams = []config.QueryParam{
		{URL: "http://ch:8123/?password=secret2"},
	}

	srv := httptest.NewServer(debugConfigHandler(cfg))
	defer srv.Close()

	resp, err := http.Get(srv.URL)
	require.NoError(t, err)
	defer resp.Body.Close()
	require.Equal(t, http.StatusOK, resp.StatusCode)

	buf := new(bytes.Buffer)
	_, err = buf.ReadFrom(resp.Body)
	require.NoError(t, err)
	body := buf.String()

	assert.NotContains(t, body, "secret")
	assert.Contains(t, body, "xxxxx")

	// the original config is untouched
	assert.Equal(t, "http://user:secret@ch:8123/", cfg.ClickHouse.URL)
	assert.Equal(t, "http://ch:8123/?password=secret2", cfg.ClickHouse.QueryParams[0].URL)
}
