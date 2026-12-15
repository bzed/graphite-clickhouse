package headers

import (
	"net/http"
	"strings"
)

// Redacted replaces the value of a credential-bearing header in logs.
const Redacted = "[REDACTED]"

var sensitiveHeaders = map[string]bool{
	"authorization":       true,
	"proxy-authorization": true,
	"cookie":              true,
	"set-cookie":          true,
}

var sensitiveSubstrings = []string{"token", "secret", "password", "passwd", "api-key", "apikey", "session", "auth"}

// IsSensitive reports whether a header name usually carries credentials.
func IsSensitive(key string) bool {
	k := strings.ToLower(key)
	if sensitiveHeaders[k] {
		return true
	}

	for _, s := range sensitiveSubstrings {
		if strings.Contains(k, s) {
			return true
		}
	}

	return false
}

// GetHeaders returns the values of the given request headers for logging.
// Values of credential-bearing headers are replaced with Redacted.
func GetHeaders(header *http.Header, keys []string) map[string]string {
	if len(keys) == 0 {
		return nil
	}

	headers := make(map[string]string)

	for _, key := range keys {
		value := header.Get(key)
		if len(value) == 0 {
			continue
		}

		if IsSensitive(key) {
			headers[key] = Redacted
		} else {
			headers[key] = value
		}
	}

	return headers
}
