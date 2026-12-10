package config

import (
	"net/url"
)

// RedactedPlaceholder replaces passwords in URLs
const RedactedPlaceholder = "xxxxx"

// RedactURL replaces the password in the URL userinfo and the `password` query
// param with a placeholder. Usernames stay visible. Unparsable URLs are replaced
// with "<unparsable url>".
func RedactURL(raw string) string {
	u, err := url.Parse(raw)
	if err != nil {
		return "<unparsable url>"
	}

	redacted := false

	if u.User != nil {
		if _, isSet := u.User.Password(); isSet {
			u.User = url.UserPassword(u.User.Username(), RedactedPlaceholder)
			redacted = true
		}
	}

	q := u.Query()
	if q.Has("password") {
		q.Set("password", RedactedPlaceholder)
		u.RawQuery = q.Encode()
		redacted = true
	}

	if !redacted {
		return raw
	}

	return u.String()
}

// Redacted returns a copy of the config with all ClickHouse URLs redacted:
// the password in the URL userinfo and the `password` query param is replaced
// with a placeholder. The original config is not modified.
func (c *Config) Redacted() *Config {
	out := *c

	out.ClickHouse.URL = RedactURL(c.ClickHouse.URL)

	if len(c.ClickHouse.QueryParams) > 0 {
		queryParams := make([]QueryParam, len(c.ClickHouse.QueryParams))
		copy(queryParams, c.ClickHouse.QueryParams)

		for i := range queryParams {
			queryParams[i].URL = RedactURL(queryParams[i].URL)
		}

		out.ClickHouse.QueryParams = queryParams
	}

	if len(c.DataTable) > 0 {
		dataTable := make([]DataTable, len(c.DataTable))
		copy(dataTable, c.DataTable)
		out.DataTable = dataTable
	}

	return &out
}
