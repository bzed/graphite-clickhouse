//go:build !noprom
// +build !noprom

package prometheus

import (
	"net/url"
	"sort"
	"strings"

	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/prompb"
)

func urlParse(rawurl string) (*url.URL, error) {
	p := strings.IndexByte(rawurl, '?')
	if p < 0 {
		return url.Parse(rawurl)
	}

	m, err := url.Parse(rawurl[p:])
	if m != nil {
		m.Path = rawurl[:p]
	}

	return m, err
}

// Labels converts a graphite metric path (name?k1=v1&k2=v2) into prompb
// labels sorted by name. A path that fails to parse becomes a single
// __name__ label with the raw path.
func Labels(path string) []prompb.Label {
	u, err := urlParse(path)
	if err != nil {
		return []prompb.Label{{Name: "__name__", Value: path}}
	}

	q := u.Query()
	lb := make([]prompb.Label, 0, len(q)+1)
	lb = append(lb, prompb.Label{Name: "__name__", Value: u.Path})

	for k, v := range q {
		lb = append(lb, prompb.Label{Name: k, Value: v[0]})
	}

	if len(lb) > 1 {
		sort.Slice(lb, func(i, j int) bool { return lb[i].Name < lb[j].Name })
	}

	return lb
}

// promLabels adapts Labels to the labels.Labels type required by the legacy
// storage code, which Task 2 removes.
func promLabels(path string) labels.Labels {
	pl := Labels(path)

	lb := make(labels.Labels, len(pl))
	for i, l := range pl {
		lb[i] = labels.Label{Name: l.Name, Value: l.Value}
	}

	return lb
}
