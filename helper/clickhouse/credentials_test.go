package clickhouse

import (
	"context"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"strings"
	"testing"

	"github.com/lomik/graphite-clickhouse/pkg/scope"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestCredentialsToHeadersUserinfo(t *testing.T) {
	u, err := url.Parse("http://u:p@h:8123/?x=1")
	require.NoError(t, err)

	user, password, ok := extractCredentials(u)
	assert.True(t, ok)
	assert.Equal(t, "u", user)
	assert.Equal(t, "p", password)
	assert.Equal(t, "http://h:8123/?x=1", u.String())

	h := http.Header{}
	setCredentialHeaders(h, user, password)
	assert.Equal(t, []string{"u"}, h.Values("X-ClickHouse-User"))
	assert.Equal(t, []string{"p"}, h.Values("X-ClickHouse-Key"))
}

func TestCredentialsToHeadersParams(t *testing.T) {
	u, err := url.Parse("http://h/?user=u&password=p&cancel_http_readonly_queries_on_client_close=1")
	require.NoError(t, err)

	user, password, ok := extractCredentials(u)
	assert.True(t, ok)
	assert.Equal(t, "u", user)
	assert.Equal(t, "p", password)
	assert.Equal(t, "http://h/?cancel_http_readonly_queries_on_client_close=1", u.String())

	h := http.Header{}
	setCredentialHeaders(h, user, password)
	assert.Equal(t, []string{"u"}, h.Values("X-ClickHouse-User"))
	assert.Equal(t, []string{"p"}, h.Values("X-ClickHouse-Key"))
}

func TestCredentialsToHeadersBoth(t *testing.T) {
	u, err := url.Parse("http://a:b@h/?user=u&password=p")
	require.NoError(t, err)

	user, password, ok := extractCredentials(u)
	assert.True(t, ok)
	assert.Equal(t, "u", user)
	assert.Equal(t, "p", password)

	h := http.Header{}
	setCredentialHeaders(h, user, password)
	assert.Equal(t, []string{"u"}, h.Values("X-ClickHouse-User"))
	assert.Equal(t, []string{"p"}, h.Values("X-ClickHouse-Key"))
}

func TestCredentialsToHeadersEscaped(t *testing.T) {
	u, err := url.Parse("http://u:p%40ss%3Aw%2Frd%25@h/")
	require.NoError(t, err)

	user, password, ok := extractCredentials(u)
	assert.True(t, ok)
	assert.Equal(t, "u", user)
	assert.Equal(t, "p@ss:w/rd%", password)
	assert.Equal(t, "http://h/", u.String())
}

func TestCredentialsNone(t *testing.T) {
	u, err := url.Parse("http://h:8123/?x=1")
	require.NoError(t, err)
	before := u.String()

	user, password, ok := extractCredentials(u)
	assert.False(t, ok)
	assert.Empty(t, user)
	assert.Empty(t, password)
	assert.Equal(t, before, u.String())

	h := http.Header{}
	setCredentialHeaders(h, user, password)
	assert.Empty(t, h)
}

func TestQueryErrorHasNoPassword(t *testing.T) {
	// reserve a port and close it so the connection is refused fast
	l, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	port := l.Addr().(*net.TCPAddr).Port
	require.NoError(t, l.Close())

	dsn := "http://u:secret@127.0.0.1:" + strconv.Itoa(port) + "/"

	_, _, _, err = Query(scope.New(context.Background()), dsn, "SELECT 1", Options{}, nil)
	require.Error(t, err)
	assert.NotContains(t, strings.ToLower(err.Error()), "secret")
}

func TestQuerySendsHeaders(t *testing.T) {
	for _, tt := range []struct {
		name     string
		makeDSN  func(base string) string
		wantUser string
		wantKey  string
	}{
		{
			name:     "params",
			makeDSN:  func(base string) string { return base + "/?user=u2&password=p2" },
			wantUser: "u2",
			wantKey:  "p2",
		},
		{
			name: "userinfo",
			makeDSN: func(base string) string {
				return strings.Replace(base, "http://", "http://u2:p2@", 1)
			},
			wantUser: "u2",
			wantKey:  "p2",
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			var gotUser, gotKey, gotRawQuery string

			ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				gotUser = r.Header.Get("X-ClickHouse-User")
				gotKey = r.Header.Get("X-ClickHouse-Key")
				gotRawQuery = r.URL.RawQuery
				w.WriteHeader(http.StatusOK)
				_, _ = w.Write([]byte("1\n"))
			}))
			defer ts.Close()

			body, _, _, err := Query(scope.New(context.Background()), tt.makeDSN(ts.URL), "SELECT 1", Options{}, nil)
			require.NoError(t, err)
			assert.Equal(t, "1\n", string(body))

			assert.Equal(t, tt.wantUser, gotUser)
			assert.Equal(t, tt.wantKey, gotKey)
			assert.NotContains(t, strings.ToLower(gotRawQuery), "password")
			assert.NotContains(t, strings.ToLower(gotRawQuery), "user=")
		})
	}
}
