package prometheus

import (
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/klauspost/compress/snappy"
	"github.com/lomik/graphite-clickhouse/config"
	"github.com/prometheus/prometheus/prompb"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func mustMarshal(t *testing.T, m interface{ Marshal() ([]byte, error) }) []byte {
	t.Helper()
	b, err := m.Marshal()
	require.NoError(t, err)
	return b
}

// TestRunServesOnlyRead verifies Run serves only POST /api/v1/read:
// a valid empty request gets 200, other paths 404, non-POST 405, the
// server has the required timeouts and the listener is bound before Run returns.
func TestRunServesOnlyRead(t *testing.T) {
	cfg := config.New()
	cfg.Common.HeadersToLog = []string{}
	cfg.Prometheus.Listen = "127.0.0.1:0"

	addr, srv, err := run(cfg)
	require.NoError(t, err)
	require.NotNil(t, srv)
	defer srv.Close()

	assert.Equal(t, 10*time.Second, srv.ReadHeaderTimeout)
	assert.Equal(t, 2*time.Minute, srv.IdleTimeout)

	base := "http://" + addr.String()

	// empty-but-valid ReadRequest -> 200
	body := snappy.Encode(nil, mustMarshal(t, &prompb.ReadRequest{}))

	req, err := http.NewRequest(http.MethodPost, base+"/api/v1/read", strings.NewReader(string(body)))
	require.NoError(t, err)
	req.Header.Set("Content-Encoding", "snappy")
	resp, err := http.DefaultClient.Do(req)
	require.NoError(t, err)
	resp.Body.Close()
	assert.Equal(t, http.StatusOK, resp.StatusCode)
	assert.Equal(t, "application/x-protobuf", resp.Header.Get("Content-Type"))
	assert.Equal(t, "snappy", resp.Header.Get("Content-Encoding"))

	// other Prometheus API paths are gone
	resp, err = http.Post(base+"/api/v1/query", "", strings.NewReader(""))
	require.NoError(t, err)
	resp.Body.Close()
	assert.Equal(t, http.StatusNotFound, resp.StatusCode)

	resp, err = http.Get(base + "/graph")
	require.NoError(t, err)
	resp.Body.Close()
	assert.Equal(t, http.StatusNotFound, resp.StatusCode)

	// non-POST to /api/v1/read
	resp, err = http.Get(base + "/api/v1/read")
	require.NoError(t, err)
	resp.Body.Close()
	assert.Equal(t, http.StatusMethodNotAllowed, resp.StatusCode)
}
