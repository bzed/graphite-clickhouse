//go:build !noprom
// +build !noprom

package prometheus

import (
	"testing"

	"github.com/prometheus/prometheus/prompb"
	"github.com/stretchr/testify/assert"
)

func TestLabels(t *testing.T) {
	assert := assert.New(t)

	table := []struct {
		path string
		want []prompb.Label
	}{
		{
			"cpu_usage_system?cpu=cpu5&host=telegraf-b9468c8b5-g47xt&instance=telegraf.default%3A9273&job=telegraf",
			[]prompb.Label{
				{Name: "__name__", Value: "cpu_usage_system"},
				{Name: "cpu", Value: "cpu5"},
				{Name: "host", Value: "telegraf-b9468c8b5-g47xt"},
				{Name: "instance", Value: "telegraf.default:9273"},
				{Name: "job", Value: "telegraf"},
			},
		},
		{
			"cpu_usage_system",
			[]prompb.Label{
				{Name: "__name__", Value: "cpu_usage_system"},
			},
		},
		{
			":metric:?instance=localhost",
			[]prompb.Label{
				{Name: "__name__", Value: ":metric:"},
				{Name: "instance", Value: "localhost"},
			},
		},
	}

	for _, c := range table {
		assert.Equal(c.want, Labels(c.path))
	}
}

func TestLabelsEscaped(t *testing.T) {
	assert := assert.New(t)

	// paths written by carbon-clickhouse's remote_write receiver keep
	// URL-escaped values: they must round-trip exactly
	got := Labels("up?path=%2Fvar%2Flog&x=a+b")

	assert.Equal([]prompb.Label{
		{Name: "__name__", Value: "up"},
		{Name: "path", Value: "/var/log"},
		{Name: "x", Value: "a b"},
	}, got)
}

func TestLabelsBadPath(t *testing.T) {
	assert := assert.New(t)

	// a path that fails to parse becomes a single __name__ label
	got := Labels("metric\x7fname")

	assert.Equal([]prompb.Label{
		{Name: "__name__", Value: "metric\x7fname"},
	}, got)
}
