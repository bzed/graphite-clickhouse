package main

import (
	"bytes"
	"fmt"
	"io"
	"net/http"
	"sort"
	"time"

	"github.com/gogo/protobuf/proto"
	"github.com/klauspost/compress/snappy"
	"github.com/prometheus/prometheus/prompb"
)

// PromWriteSeries is one series pushed to carbon-clickhouse's Prometheus
// remote_write receiver: prompb.Label pairs and samples with plain-text
// times (the same "rnow" syntax as test.input).
type PromWriteSeries struct {
	Labels map[string]string `toml:"labels"`
	Points []Point           `toml:"points"`
}

// sendPromWrite sends series to carbon-clickhouse's remote_write endpoint
// (POST http://<addr>/api/v1/write) as a snappy-encoded prompb.WriteRequest,
// the same wire format Prometheus remote_write uses. Point.time must be
// already resolved to epoch seconds (see initTest); now is the test's "now",
// used only to reject samples implausibly far in the future, which carbon
// would silently drop and the queries would then miss.
func sendPromWrite(addr string, series []PromWriteSeries, now int64) error {
	req := &prompb.WriteRequest{}

	for _, s := range series {
		if len(s.Labels) == 0 {
			return fmt.Errorf("prom_write series without labels")
		}

		if _, ok := s.Labels["__name__"]; !ok {
			return fmt.Errorf("prom_write series %v without __name__ label", s.Labels)
		}

		ts := &prompb.TimeSeries{}

		// Prometheus sends labels sorted by name; __name__ is part of that sort.
		names := make([]string, 0, len(s.Labels))
		for name := range s.Labels {
			names = append(names, name)
		}

		sort.Strings(names)

		for _, name := range names {
			ts.Labels = append(ts.Labels, prompb.Label{Name: name, Value: s.Labels[name]})
		}

		for _, p := range s.Points {
			if p.time <= 0 {
				return fmt.Errorf("prom_write point time is not resolved: %v", p)
			}

			if p.time > now+60 {
				return fmt.Errorf("prom_write point time %d is more than a minute in the future (now %d)", p.time, now)
			}

			ts.Samples = append(ts.Samples, prompb.Sample{Value: p.Value, Timestamp: p.time * 1000})
		}

		req.Timeseries = append(req.Timeseries, *ts)
	}

	body, err := proto.Marshal(req)
	if err != nil {
		return err
	}

	httpReq, err := http.NewRequest(http.MethodPost, "http://"+addr+"/api/v1/write", bytes.NewReader(snappy.Encode(nil, body)))
	if err != nil {
		return err
	}

	httpReq.Header.Set("Content-Type", "application/x-protobuf")
	httpReq.Header.Set("Content-Encoding", "snappy")

	client := &http.Client{Timeout: 10 * time.Second}

	resp, err := client.Do(httpReq)
	if err != nil {
		return err
	}

	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		msg, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		return fmt.Errorf("remote_write %s: %s", resp.Status, bytes.TrimRight(msg, "\n"))
	}

	return nil
}
