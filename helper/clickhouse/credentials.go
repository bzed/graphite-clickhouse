package clickhouse

import (
	"net/http"
	"net/url"
)

// extractCredentials removes the credentials from the URL in place and returns them.
// Credentials are taken either from the URL userinfo (http://user:password@host) or
// from the `user`/`password` query params (query params win over userinfo).
// The returned ok is false when the URL contains no credentials at all.
func extractCredentials(u *url.URL) (user, password string, ok bool) {
	if u.User != nil {
		user = u.User.Username()
		password, _ = u.User.Password()
		u.User = nil
		ok = true
	}

	q := u.Query()
	qUser, qPassword := q.Get("user"), q.Get("password")
	if qUser != "" || qPassword != "" {
		q.Del("user")
		q.Del("password")
		u.RawQuery = q.Encode()
		ok = true

		if qUser != "" {
			user = qUser
		}

		if qPassword != "" {
			password = qPassword
		}
	}

	return user, password, ok
}

// setCredentialHeaders adds the ClickHouse HTTP credentials headers.
func setCredentialHeaders(h http.Header, user, password string) {
	if user != "" {
		h.Set("X-ClickHouse-User", user)
	}

	if password != "" {
		h.Set("X-ClickHouse-Key", password)
	}
}

// ExtractCredentials is the exported form of extractCredentials for packages
// outside helper/clickhouse that build their own ClickHouse requests.
func ExtractCredentials(u *url.URL) (user, password string, ok bool) {
	return extractCredentials(u)
}

// SetCredentialHeaders is the exported form of setCredentialHeaders.
func SetCredentialHeaders(h http.Header, user, password string) {
	setCredentialHeaders(h, user, password)
}
