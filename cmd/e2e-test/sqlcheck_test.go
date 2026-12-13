package main

import (
	"reflect"
	"strings"
	"testing"
)

func TestRenderSQL(t *testing.T) {
	got := renderSQL("SELECT Time - {{ .RNOW }}, {{ .RNOW }}", 1700000000)
	if want := "SELECT Time - 1700000000, 1700000000"; got != want {
		t.Fatalf("got %q want %q", got, want)
	}
}

func TestCompareSQLResult(t *testing.T) {
	if errs := compareSQLResult("c", []string{"a\t1", "b\t2"}, []string{"a\t1", "b\t2"}); len(errs) != 0 {
		t.Fatalf("unexpected errors: %v", errs)
	}

	errs := compareSQLResult("c", []string{"a\t1", "b\t2"}, []string{"a\t1", "b\t3", "c\t4"})
	joined := strings.Join(errs, "\n")

	for _, s := range []string{"[1]", "b\t2", "b\t3", "+ c\t4"} {
		if !strings.Contains(joined, s) {
			t.Errorf("missing %q in %q", s, joined)
		}
	}

	errs = compareSQLResult("c", []string{"a", "b"}, []string{"a"})
	if !strings.Contains(strings.Join(errs, "\n"), "- b") {
		t.Errorf("missing row not reported: %v", errs)
	}
}

func TestSplitSQLOutput(t *testing.T) {
	if got := splitSQLOutput("a\nb\n"); !reflect.DeepEqual(got, []string{"a", "b"}) {
		t.Fatalf("got %v", got)
	}

	if got := splitSQLOutput(""); len(got) != 0 {
		t.Fatalf("got %v", got)
	}
}
