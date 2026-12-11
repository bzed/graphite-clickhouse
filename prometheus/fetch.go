package prometheus

import (
	"context"
	"fmt"
	"math"
	"sort"
	"time"

	"github.com/grafana/regexp"
	"github.com/lomik/graphite-clickhouse/config"
	"github.com/lomik/graphite-clickhouse/finder"
	"github.com/lomik/graphite-clickhouse/pkg/alias"
	"github.com/lomik/graphite-clickhouse/render/data"
	"github.com/prometheus/prometheus/prompb"
)

// maxDateMs is the upper bound of the range of values supported by the
// ClickHouse Date type: [1970-01-01, 2149-06-06]
const maxDateMs = 5662310400000

// timeNow is overridden in unit tests for stable results
var timeNow = time.Now

// queryTimeRange returns the from/until range (Unix seconds) of a remote read
// query. Zero or out-of-Date-range timestamps fall back to the defaults:
// until = now, from = until - tagged-autocomplete-days.
func queryTimeRange(cfg *config.Config, q *prompb.Query) (from, until int64) {
	var startTime, endTime time.Time

	if q.GetStartTimestampMs() > 0 && q.GetStartTimestampMs() < maxDateMs {
		startTime = time.Unix(q.GetStartTimestampMs()/1000, (q.GetStartTimestampMs()%1000)*1000000)
	}

	if q.GetEndTimestampMs() > 0 && q.GetEndTimestampMs() < maxDateMs {
		endTime = time.Unix(q.GetEndTimestampMs()/1000, (q.GetEndTimestampMs()%1000)*1000000)
	}

	if endTime.IsZero() {
		endTime = timeNow()
	}

	if startTime.IsZero() {
		startTime = endTime.AddDate(0, 0, -cfg.ClickHouse.TaggedAutocompleDays)
	}

	return startTime.Unix(), endTime.Unix()
}

// hasPositiveMatcher reports whether at least one matcher selects a non-empty
// value: an EQ with a non-empty value, or an RE whose regex does not match the
// empty string. Without one, the tagged finder runs an unindexed full scan of
// the tag table, so such queries are rejected before touching ClickHouse.
func hasPositiveMatcher(matchers []*prompb.LabelMatcher) bool {
	for _, m := range matchers {
		if m == nil {
			continue
		}

		switch m.GetType() {
		case prompb.LabelMatcher_EQ:
			if m.GetValue() != "" {
				return true
			}
		case prompb.LabelMatcher_RE:
			re, err := regexp.Compile(m.GetValue())
			if err == nil && !re.MatchString("") {
				return true
			}
		}
	}

	return false
}

// fetchClickHouse resolves a single remote read query against ClickHouse:
// tagged lookup, then a data fetch, converted to Prometheus time series.
func (h *ReadHandler) fetchClickHouse(ctx context.Context, q *prompb.Query) ([]*prompb.TimeSeries, error) {
	if !hasPositiveMatcher(q.GetMatchers()) {
		return nil, errNoPositiveMatchers
	}

	terms, err := makeTaggedFromPromPB(q.GetMatchers())
	if err != nil {
		return nil, fmt.Errorf("%w: %s", errBadRequest, err)
	}

	from, until := queryTimeRange(h.cfg, q)

	qlimiter := data.GetQueryLimiterFrom("", h.cfg, from, until)

	// the finder stage owns the limiter slot; it must be released before the
	// data stage, which takes its own slot in MultiTarget.Fetch. Holding both
	// makes one remote_read query occupy two slots of the same pool and wait
	// on itself.
	fndResult, err := func() (finder.Result, error) {
		if !qlimiter.Enabled() {
			return finder.FindTagged(ctx, h.cfg, terms, from, until)
		}

		// no reason wait longer than index-timeout
		limitCtx, cancel := context.WithTimeout(ctx, h.cfg.ClickHouse.IndexTimeout)
		defer cancel()

		if err := qlimiter.Enter(limitCtx, "render"); err != nil {
			return nil, err
		}

		defer qlimiter.Leave(limitCtx, "render")

		return finder.FindTagged(ctx, h.cfg, terms, from, until)
	}()
	if err != nil {
		return nil, err
	}

	am := alias.New()
	am.Merge(fndResult, false)

	if am.Len() == 0 {
		return nil, nil
	}

	stepMs := int64(defaultReadStepMs)
	if q.GetHints().GetStepMs() > 0 {
		stepMs = q.GetHints().GetStepMs()
	}

	stepSec := stepMs / 1000
	if stepSec < 1 {
		stepSec = 1
	}

	multiTarget := data.MultiTarget{
		data.TimeFrame{
			From:          from,
			Until:         until,
			MaxDataPoints: int64(1000) * (until - from) / stepSec,
		}: data.NewTargets(nil, am),
	}

	var queueDuration time.Duration

	replies, err := multiTarget.Fetch(ctx, h.cfg, config.ContextPrometheus, qlimiter, &queueDuration)
	if err != nil {
		return nil, err
	}

	return makeTimeseries(replies)
}

// makeTimeseries converts fetched ClickHouse data to Prometheus time series:
// one series per alias display name, samples with ascending timestamps in
// milliseconds, NaN values skipped, series without samples omitted.
func makeTimeseries(replies data.CHResponses) ([]*prompb.TimeSeries, error) {
	var out []*prompb.TimeSeries

	for _, reply := range replies {
		d := reply.Data
		if d == nil {
			continue
		}

		nextMetric := d.GroupByMetric()

		for {
			points := nextMetric()
			if len(points) == 0 {
				break
			}

			name := d.MetricName(points[0].MetricID)

			for _, a := range d.AM.Get(name) {
				samples := make([]prompb.Sample, 0, len(points))

				for _, p := range points {
					if math.IsNaN(p.Value) {
						continue
					}

					samples = append(samples, prompb.Sample{
						Timestamp: int64(p.Time) * 1000,
						Value:     p.Value,
					})
				}

				if len(samples) == 0 {
					continue
				}

				sort.Slice(samples, func(i, j int) bool {
					return samples[i].Timestamp < samples[j].Timestamp
				})

				out = append(out, &prompb.TimeSeries{
					Labels:  Labels(a.DisplayName),
					Samples: samples,
				})
			}
		}
	}

	return out, nil
}
