package main

import (
	"io"
	"net/http"
	"net/http/httptest"
	"regexp"
	"strings"
	"testing"
	"time"
)

func proxyPost(t *testing.T, p *HttpReverseProxy, rawQuery, body string) (time.Duration, string) {
	t.Helper()

	start := time.Now()

	resp, err := http.Post(p.URL()+"/?"+rawQuery, "text/plain", strings.NewReader(body)) //nolint:noctx
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()

	b, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatal(err)
	}

	return time.Since(start), string(b)
}

func TestProxyDelayMatch(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		_, _ = w.Write(b)
	}))
	defer upstream.Close()

	p := &HttpReverseProxy{}
	if err := p.Start(upstream.URL); err != nil {
		t.Fatal(err)
	}
	defer p.Stop()

	p.wg.Wait() // Start launches the server asynchronously

	const delay = 300 * time.Millisecond

	p.SetDelay(delay)

	// nil match delays everything
	if d, _ := proxyPost(t, p, "", "SELECT 1 FROM graphite WHERE x"); d < delay {
		t.Fatalf("nil match: expected >= %v, got %v", delay, d)
	}

	p.SetDelayMatch(regexp.MustCompile(`graphite_index`))

	idx := "SELECT 1\nFROM graphite_index\nWHERE x"
	if d, echo := proxyPost(t, p, "", idx); d < delay || echo != idx {
		t.Fatalf("matching body: delay %v, echo %q", d, echo)
	}

	data := "SELECT 1\nFROM graphite WHERE x"
	if d, echo := proxyPost(t, p, "", data); d >= delay || echo != data {
		t.Fatalf("non-matching body: delay %v, echo %q", d, echo)
	}

	// SQL in the (encoded) query parameter
	if d, _ := proxyPost(t, p, "query=SELECT+1+FROM+graphite_index", ""); d < delay {
		t.Fatalf("matching url query: expected >= %v, got %v", delay, d)
	}

	if d, _ := proxyPost(t, p, "query=SELECT+1+FROM+graphite", ""); d >= delay {
		t.Fatalf("non-matching url query: got %v", d)
	}

	// clearing restores delay-everything
	p.SetDelayMatch(nil)

	if d, _ := proxyPost(t, p, "", data); d < delay {
		t.Fatalf("cleared match: expected >= %v, got %v", delay, d)
	}
}

func TestProxyReset(t *testing.T) {
	p := &HttpReverseProxy{}
	p.SetDelay(time.Second)
	p.SetBreakStatusCode(500)
	p.SetDelayMatch(regexp.MustCompile("x"))

	p.Reset()

	if p.GetDelay() != 0 || p.GetBreakStatusCode() != 0 || p.delayMatch.Load() != nil {
		t.Fatalf("Reset left state: delay=%v code=%d match=%v", p.GetDelay(), p.GetBreakStatusCode(), p.delayMatch.Load())
	}
}
