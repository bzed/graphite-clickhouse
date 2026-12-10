package config

import (
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestRedactURL(t *testing.T) {
	tests := []struct {
		name string
		in   string
		want string
	}{
		{
			name: "userinfo password",
			in:   "http://user:secret@h:8123/?x=1",
			want: "http://user:xxxxx@h:8123/?x=1",
		},
		{
			name: "password query param",
			in:   "http://h:8123/?x=1&password=secret",
			want: "http://h:8123/?password=xxxxx&x=1",
		},
		{
			name: "both",
			in:   "http://user:secret@h:8123/?password=secret&user=u",
			want: "http://user:xxxxx@h:8123/?password=xxxxx&user=u",
		},
		{
			name: "none",
			in:   "http://h:8123/?cancel_http_readonly_queries_on_client_close=1",
			want: "http://h:8123/?cancel_http_readonly_queries_on_client_close=1",
		},
		{
			name: "user without password stays visible",
			in:   "http://user@h:8123/",
			want: "http://user@h:8123/",
		},
		{
			name: "unparsable",
			in:   "http://exa mple:8123/",
			want: "<unparsable url>",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.want, RedactURL(tt.in))
		})
	}
}

func TestClickhouseURLValidateErrorsRedacted(t *testing.T) {
	_, err := clickhouseURLValidate("ftp://user:secret@h:8123/")
	require.Error(t, err)
	assert.NotContains(t, err.Error(), "secret")
	assert.Contains(t, err.Error(), "xxxxx")

	_, err = clickhouseURLValidate("http://user:secret@host:notaport/")
	require.Error(t, err)
	assert.NotContains(t, err.Error(), "secret")
}

func TestRedactedConfigAllURLs(t *testing.T) {
	cfg := &Config{
		ClickHouse: ClickHouse{
			URL: "http://user:secret@ch1:8123/",
			QueryParams: []QueryParam{
				{URL: "http://user:secret@ch1:8123/"},
				{URL: "http://ch2:8123/?user=u&password=secret2"},
			},
		},
		DataTable: []DataTable{
			{Table: "graphite_data"},
		},
	}

	b, err := json.Marshal(cfg.Redacted())
	require.NoError(t, err)

	assert.NotContains(t, string(b), "secret")
	assert.Contains(t, string(b), "xxxxx")

	// the original config is untouched
	assert.Equal(t, "http://user:secret@ch1:8123/", cfg.ClickHouse.URL)
	assert.Equal(t, "http://user:secret@ch1:8123/", cfg.ClickHouse.QueryParams[0].URL)
	assert.Equal(t, "http://ch2:8123/?user=u&password=secret2", cfg.ClickHouse.QueryParams[1].URL)
}
