package main

import (
	"fmt"
	"strconv"
	"strings"
)

// SQLCheck runs a query directly against ClickHouse and compares the TSV output.
// Unlike render checks it sees the stored rows, so it shows merge-time rollup.
type SQLCheck struct {
	Name     string   `toml:"name"`
	Optimize []string `toml:"optimize"` // OPTIMIZE TABLE <t> FINAL before the query
	Query    string   `toml:"query"`    // {{ .RNOW }} is replaced with the resolved rnow
	Result   []string `toml:"result"`   // expected TSV lines
}

func renderSQL(query string, rnow int64) string {
	return strings.ReplaceAll(query, "{{ .RNOW }}", strconv.FormatInt(rnow, 10))
}

func splitSQLOutput(out string) []string {
	out = strings.TrimRight(out, "\n")
	if out == "" {
		return nil
	}

	return strings.Split(out, "\n")
}

func compareSQLResult(name string, want, got []string) []string {
	var errs []string

	for i := 0; i < len(want) || i < len(got); i++ {
		switch {
		case i >= len(got):
			errs = append(errs, fmt.Sprintf("%s: [%d] - %s", name, i, want[i]))
		case i >= len(want):
			errs = append(errs, fmt.Sprintf("%s: [%d] + %s", name, i, got[i]))
		case want[i] != got[i]:
			errs = append(errs, fmt.Sprintf("%s: [%d] mismatch:\n- %s\n+ %s", name, i, want[i], got[i]))
		}
	}

	return errs
}

func verifySQL(ch *Clickhouse, check *SQLCheck, now int64) []string {
	for _, table := range check.Optimize {
		if success, out := ch.Exec("OPTIMIZE TABLE " + table + " FINAL"); !success {
			return []string{fmt.Sprintf("%s: optimize table %s failed: %s", check.Name, table, out)}
		}
	}

	out, err := ch.Query(renderSQL(check.Query, now))
	if err != nil {
		return []string{fmt.Sprintf("%s: query failed: %v", check.Name, err)}
	}

	return compareSQLResult(check.Name, check.Result, splitSQLOutput(out))
}
