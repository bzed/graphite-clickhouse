package data

import (
	"context"
	"errors"
	"net/http"
	"testing"
	"time"

	"github.com/lomik/graphite-clickhouse/config"
	"github.com/lomik/graphite-clickhouse/helper/errs"
	"github.com/lomik/graphite-clickhouse/helper/rollup"
	"github.com/lomik/graphite-clickhouse/limiter"
	"github.com/lomik/graphite-clickhouse/metrics"
	"github.com/lomik/graphite-clickhouse/pkg/alias"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestFetchWorkerPanicBecomesError(t *testing.T) {
	cfg := config.New()
	// unlimited, so checkMetricsLimitExceeded does not touch the broken targets
	cfg.Common.MaxMetricsPerTarget = 0
	cfg.ClickHouse.DataTimeout = time.Second
	cfg.DataTable = []config.DataTable{
		{
			Table:                  "graphite_data",
			ContextMap:             map[string]bool{config.ContextGraphite: true},
			Rollup:                 &rollup.Rollup{}, // rules never loaded
			RollupDefaultPrecision: 60,
			RollupDefaultFunction:  "avg",
		},
	}

	// targets without an alias map panic inside the fetch worker:
	// prepareMetricsLists -> c.AM.Series -> nil pointer dereference
	targets := NewTargets([]string{"a.b"}, alias.New())
	targets.AM = nil

	m := MultiTarget{
		TimeFrame{From: 1000, Until: 2000, MaxDataPoints: 100}: targets,
	}

	var queueDuration time.Duration
	_, err := m.Fetch(context.Background(), cfg, config.ContextGraphite, limiter.NoopLimiter{}, &queueDuration)
	assert.Error(t, err)

	var e errs.ErrorWithCode
	assert.True(t, errors.As(err, &e))
	assert.Equal(t, "internal render error", e.Error())
	assert.Equal(t, 500, e.Code)
}

func TestCheckMetricsLimitCountsDuplicates(t *testing.T) {
	cfg := config.New()
	cfg.Common.MaxMetricsPerTarget = 5

	targets := NewTargets([]string{"dup.target"}, alias.New())
	res := dupFinderResult{}
	for i := 0; i < 6; i++ {
		targets.AM.MergeTarget(res, "dup.target", false)
	}

	// one distinct metric name, received six times
	assert.Equal(t, 1, targets.AM.Len())
	assert.Equal(t, 6, targets.AM.Size())

	m := MultiTarget{
		TimeFrame{From: 1000, Until: 2000, MaxDataPoints: 100}: targets,
	}

	err := m.checkMetricsLimitExceeded(cfg.Common.MaxMetricsPerTarget)
	require.Error(t, err)

	var e errs.ErrorWithCode
	assert.True(t, errors.As(err, &e))
	assert.Contains(t, e.Error(), "metrics limit exceeded")
	assert.Equal(t, http.StatusForbidden, e.Code)
}

func TestCheckMetricsLimitWithinLimit(t *testing.T) {
	cfg := config.New()
	cfg.Common.MaxMetricsPerTarget = 5

	targets := NewTargets([]string{"dup.target"}, alias.New())
	res := dupFinderResult{}
	for i := 0; i < 5; i++ {
		targets.AM.MergeTarget(res, "dup.target", false)
	}

	m := MultiTarget{
		TimeFrame{From: 1000, Until: 2000, MaxDataPoints: 100}: targets,
	}

	assert.NoError(t, m.checkMetricsLimitExceeded(cfg.Common.MaxMetricsPerTarget))
}

// dupFinderResult is a finder.Result yielding a single metric for every
// MergeTarget call
type dupFinderResult struct{}

func (dupFinderResult) List() [][]byte              { return nil }
func (dupFinderResult) Series() [][]byte            { return [][]byte{[]byte("dup.metric")} }
func (dupFinderResult) Abs(s []byte) []byte         { return s }
func (dupFinderResult) Bytes() ([]byte, error)      { return nil, nil }
func (dupFinderResult) Stats() []metrics.FinderStat { return nil }

func Test_getDataTimeout(t *testing.T) {
	tests := []struct {
		name string
		cfg  *config.Config
		m    *MultiTarget
		want time.Duration
	}{
		{
			name: "one DataTimeout",
			cfg: &config.Config{
				ClickHouse: config.ClickHouse{
					DataTimeout: time.Second,
					QueryParams: []config.QueryParam{
						{ // default params
							Duration:    0,
							DataTimeout: time.Second,
						},
					},
				},
			},
			m: &MultiTarget{
				TimeFrame{
					From:  1647198000,
					Until: 1647234000,
				}: &Targets{},
			},
			want: time.Second,
		},
		{
			name: "default DataTimeout",
			cfg: &config.Config{
				ClickHouse: config.ClickHouse{
					DataTimeout: time.Second,
					QueryParams: []config.QueryParam{
						{ // default params
							Duration:    0,
							DataTimeout: time.Second,
						},
						{
							Duration:    time.Hour,
							DataTimeout: time.Minute,
						},
					},
				},
			},
			m: &MultiTarget{
				TimeFrame{ // 1 hour - 1s
					From:  1647198000,
					Until: 1647201600 - 1,
				}: &Targets{},
			},
			want: time.Second,
		},
		{
			name: "1m DataTimeout (1 param), select 1h duration",
			cfg: &config.Config{
				ClickHouse: config.ClickHouse{
					DataTimeout: time.Second * 10,
					QueryParams: []config.QueryParam{
						{ // default params
							Duration:    0,
							DataTimeout: time.Second,
						},
						{
							Duration:    time.Hour,
							DataTimeout: time.Minute,
						},
					},
				},
			},
			m: &MultiTarget{
				TimeFrame{ // 1 hour
					From:  1647198000,
					Until: 1647201600,
				}: &Targets{},
			},
			want: time.Minute,
		},
		{
			name: "1m DataTimeout (2 param), select 1h duration",
			cfg: &config.Config{
				ClickHouse: config.ClickHouse{
					DataTimeout: time.Second,
					QueryParams: []config.QueryParam{
						{ // default params
							Duration:    0,
							DataTimeout: time.Second,
						},
						{
							Duration:    time.Hour,
							DataTimeout: time.Minute,
						},
						{
							Duration:    time.Hour * 2,
							DataTimeout: 10 * time.Minute,
						},
					},
				},
			},
			m: &MultiTarget{
				TimeFrame{ // 1 hour
					From:  1647198000,
					Until: 1647201600,
				}: &Targets{},
			},
			want: time.Minute,
		},
		{
			name: "10m DataTimeout (2 param), select 2h1s duration",
			cfg: &config.Config{
				ClickHouse: config.ClickHouse{
					DataTimeout: time.Second,
					QueryParams: []config.QueryParam{
						{ // default params
							Duration:    0,
							DataTimeout: time.Second,
						},
						{
							Duration:    time.Hour,
							DataTimeout: time.Minute,
						},
						{
							Duration:    time.Hour * 2,
							DataTimeout: 10 * time.Minute,
						},
					},
				},
			},
			m: &MultiTarget{
				TimeFrame{ // 2 hour 1s
					From:  1647198000,
					Until: 1647205201,
				}: &Targets{},
			},
			want: 10 * time.Minute,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := getDataTimeout(tt.cfg, tt.m); got != tt.want {
				t.Errorf("getDataTimeout() = %v, want %v", got, tt.want)
			}
		})
	}
}
