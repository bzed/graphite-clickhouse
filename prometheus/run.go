package prometheus

import (
	"fmt"
	"net"
	"net/http"
	"time"

	"github.com/lomik/graphite-clickhouse/config"
)

const (
	// httpReadTimeout bounds the time to read the whole request body. The
	// value must match the main server's httpReadTimeout (package main),
	// which cannot be imported here without an import cycle.
	httpReadTimeout = 1 * time.Minute
)

// run builds the remote_read server, binds cfg.Prometheus.Listen
// synchronously and starts serving in the background. It returns the bound
// address and the server so tests can talk to it and shut it down.
func run(cfg *config.Config) (net.Addr, *http.Server, error) {
	mux := http.NewServeMux()
	mux.Handle(readPath, NewReadHandler(cfg))

	srv := &http.Server{
		Handler:           mux,
		ReadHeaderTimeout: 10 * time.Second,
		ReadTimeout:       httpReadTimeout,
		// the whole exchange is bounded by the same budget as the main
		// server: 2x index timeout (finder queue wait + find queries) +
		// largest data timeout + 30s margin
		WriteTimeout: cfg.RequestTimeout(),
		IdleTimeout:  2 * time.Minute,
	}

	l, err := net.Listen("tcp", cfg.Prometheus.Listen)
	if err != nil {
		return nil, nil, fmt.Errorf("prometheus listen %q: %w", cfg.Prometheus.Listen, err)
	}

	go func() { _ = srv.Serve(l) }()

	return l.Addr(), srv, nil
}

// Run serves the Prometheus remote_read API on cfg.Prometheus.Listen.
// This is the only interface graphite-clickhouse offers to Prometheus:
// point the remote_write receiver of carbon-clickhouse at it and point
// Grafana/Prometheus at a real Prometheus server for queries.
func Run(cfg *config.Config) error {
	_, _, err := run(cfg)
	return err
}
