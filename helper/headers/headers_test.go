package headers

import (
	"net/http"
	"testing"
)

func TestGetHeaders(t *testing.T) {
	h := http.Header{}
	h.Set("X-Dashboard-Id", "42")
	h.Set("Authorization", "Basic dXNlcjpwYXNz")
	h.Set("Proxy-Authorization", "Bearer secret")
	h.Set("Cookie", "session=abc")
	h.Set("X-Api-Key", "k")
	h.Set("X-Auth-Token", "t")
	h.Set("X-Grafana-Org-Id", "1")

	got := GetHeaders(&h, []string{
		"X-Dashboard-Id", "authorization", "Proxy-Authorization", "Cookie",
		"X-Api-Key", "X-Auth-Token", "X-Grafana-Org-Id", "X-Missing",
	})

	want := map[string]string{
		"X-Dashboard-Id":      "42",
		"authorization":       Redacted,
		"Proxy-Authorization": Redacted,
		"Cookie":              Redacted,
		"X-Api-Key":           Redacted,
		"X-Auth-Token":        Redacted,
		"X-Grafana-Org-Id":    "1",
	}

	if len(got) != len(want) {
		t.Fatalf("got %v, want %v", got, want)
	}

	for k, v := range want {
		if got[k] != v {
			t.Errorf("header %q: got %q, want %q", k, got[k], v)
		}
	}

	if GetHeaders(&h, nil) != nil {
		t.Error("expected nil for no keys")
	}
}
