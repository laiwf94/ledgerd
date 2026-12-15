package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func closedRun(thr float64) *Report {
	return &Report{Workload: "transfers", Mode: "closed", Throughput: thr, Latency: Latency{Count: 100, P99US: 5000}}
}

func openRun(rate, p99US float64, rss uint64) *Report {
	r := &Report{Workload: "transfers", Mode: "open", Arrival: "uniform", OfferedRate: rate, Throughput: rate,
		Latency: Latency{Count: 100, P99US: p99US}}
	if rss > 0 {
		r.RSS = &RSSReport{PeakBytes: rss}
	}
	return r
}

func named(rs ...*Report) []namedReport {
	out := make([]namedReport, len(rs))
	for i, r := range rs {
		out[i] = namedReport{name: fmt.Sprintf("r%d.json", i), rep: r}
	}
	return out
}

func verdict(t *testing.T, c *Comparison, metric string) Verdict {
	t.Helper()
	for _, v := range c.Verdicts {
		if v.Metric.name == metric {
			return v
		}
	}
	t.Fatalf("no verdict for %s in %+v", metric, c.Verdicts)
	return Verdict{}
}

func TestMedian(t *testing.T) {
	for _, tc := range []struct {
		in   []float64
		want float64
	}{
		{[]float64{3}, 3},
		{[]float64{5, 1, 3}, 3},
		{[]float64{4, 1, 3, 2}, 2.5},
		{[]float64{1, 100, 2, 3, 2}, 2},
	} {
		in := append([]float64(nil), tc.in...)
		if got := median(tc.in); got != tc.want {
			t.Errorf("median(%v) = %v, want %v", tc.in, got, tc.want)
		}
		if fmt.Sprint(in) != fmt.Sprint(tc.in) {
			t.Errorf("median reordered its input: %v", tc.in)
		}
	}
}

func TestCompareThroughput(t *testing.T) {
	base := named(closedRun(10000), closedRun(10200), closedRun(9800))
	for _, tc := range []struct {
		head      []float64
		change    float64
		regressed bool
	}{
		{[]float64{10000, 10100, 9900}, 0, false},
		{[]float64{9600, 9500, 9550}, 4.5, false},    // 4.5% slower: within 5%
		{[]float64{9400, 9300, 9450}, 6, true},       // 6% slower
		{[]float64{12000, 12500, 11000}, -20, false}, // faster
		// One slow run among fast ones does not decide it.
		{[]float64{5000, 10000, 10050}, 0, false},
	} {
		var head []*Report
		for _, v := range tc.head {
			head = append(head, closedRun(v))
		}
		c, err := Compare(base, named(head...), 5)
		if err != nil {
			t.Fatal(err)
		}
		if len(c.Verdicts) != 1 {
			t.Fatalf("closed loop judged on %d metrics, want throughput only", len(c.Verdicts))
		}
		v := verdict(t, c, "throughput")
		if math.Abs(v.Change-tc.change) > 0.01 || v.Regressed != tc.regressed || c.Regressed() != tc.regressed {
			t.Errorf("head %v: change %.2f regressed %v, want %.2f %v", tc.head, v.Change, v.Regressed, tc.change, tc.regressed)
		}
	}
}

func TestCompareOpenLoopLatencyAndMemory(t *testing.T) {
	base := named(openRun(5000, 2000, 100<<20), openRun(5000, 2100, 102<<20), openRun(5000, 1900, 98<<20))

	c, err := Compare(base, named(openRun(5000, 2080, 104<<20), openRun(5000, 2000, 103<<20), openRun(5000, 2090, 105<<20)), 5)
	if err != nil {
		t.Fatal(err)
	}
	if p := verdict(t, c, "p99"); p.Regressed || math.Abs(p.Change-4) > 0.01 {
		t.Errorf("p99 +4%%: %+v", p)
	}
	if m := verdict(t, c, "peak RSS"); m.Regressed || math.Abs(m.Change-4) > 0.01 {
		t.Errorf("RSS +4%%: %+v", m)
	}
	if c.Regressed() {
		t.Error("within the threshold but regressed")
	}

	c, err = Compare(base, named(openRun(5000, 2300, 100<<20), openRun(5000, 2200, 100<<20), openRun(5000, 2250, 100<<20)), 5)
	if err != nil {
		t.Fatal(err)
	}
	if p := verdict(t, c, "p99"); !p.Regressed || math.Abs(p.Change-12.5) > 0.01 {
		t.Errorf("p99 +12.5%%: %+v", p)
	}
	if m := verdict(t, c, "peak RSS"); m.Regressed {
		t.Errorf("RSS unchanged: %+v", m)
	}
	if !c.Regressed() {
		t.Error("p99 regression not reported")
	}

	c, err = Compare(base, named(openRun(5000, 2000, 110<<20), openRun(5000, 2000, 107<<20), openRun(5000, 2000, 120<<20)), 5)
	if err != nil {
		t.Fatal(err)
	}
	if m := verdict(t, c, "peak RSS"); !m.Regressed || math.Abs(m.Change-10) > 0.01 {
		t.Errorf("RSS +10%%: %+v", m)
	}
}

func TestCompareThreshold(t *testing.T) {
	base, head := named(closedRun(10000)), named(closedRun(9200))
	for _, tc := range []struct {
		threshold float64
		regressed bool
	}{{5, true}, {8, false}, {10, false}} {
		c, err := Compare(base, head, tc.threshold)
		if err != nil {
			t.Fatal(err)
		}
		if c.Regressed() != tc.regressed {
			t.Errorf("threshold %g: regressed %v", tc.threshold, c.Regressed())
		}
	}
	if _, err := Compare(base, head, 0); err == nil {
		t.Error("zero threshold accepted")
	}
}

func TestCompareFailedArrivals(t *testing.T) {
	failing := openRun(5000, 1000, 1<<20)
	failing.Unsent = 3
	c, err := Compare(named(openRun(5000, 2000, 2<<20)), named(failing), 5)
	if err != nil {
		t.Fatal(err)
	}
	if !c.Regressed() || len(c.Failures) != 1 || !strings.Contains(c.Failures[0], "0 failed and 3 unsent") {
		t.Fatalf("head with unsent arrivals: %+v", c)
	}
	// Failures on the base only are noted.
	c, err = Compare(named(failing), named(openRun(5000, 1000, 1<<20)), 5)
	if err != nil {
		t.Fatal(err)
	}
	if c.Regressed() || len(c.Notes) != 1 || !strings.Contains(c.Notes[0], "base run") {
		t.Fatalf("base with unsent arrivals: %+v", c)
	}
}

func TestCompareGroups(t *testing.T) {
	reads := closedRun(30000)
	reads.Workload = "reads"
	slow := openRun(1000, 1000, 0)
	// Throughput of reads regressed; the open loop at another rate is a separate group.
	c, err := Compare(
		named(closedRun(10000), reads, openRun(5000, 2000, 0), slow),
		named(closedRun(10000), func() *Report { r := closedRun(20000); r.Workload = "reads"; return r }(), openRun(5000, 2000, 0), openRun(1000, 1000, 0)),
		5)
	if err != nil {
		t.Fatal(err)
	}
	var got []string
	for _, v := range c.Verdicts {
		got = append(got, fmt.Sprintf("%s/%s/%v", v.Group, v.Metric.name, v.Regressed))
	}
	want := []string{
		"reads, closed loop/throughput/true",
		"transfers, closed loop/throughput/false",
		"transfers, open loop at 1000/s/p99/false",
		"transfers, open loop at 5000/s/p99/false",
	}
	if strings.Join(got, "\n") != strings.Join(want, "\n") {
		t.Fatalf("verdicts:\n%s\nwant:\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
	}
	// Without memory samples, RSS is noted, not compared.
	if len(c.Notes) != 2 || !strings.Contains(c.Notes[0], "peak RSS not measured on either side") {
		t.Fatalf("notes: %q", c.Notes)
	}

	if _, err := Compare(named(closedRun(1)), named(openRun(5000, 1, 0)), 5); err == nil || !strings.Contains(err.Error(), "head has none") {
		t.Fatalf("mismatched groups: %v", err)
	}
	if _, err := Compare(named(closedRun(1)), named(closedRun(1), openRun(5000, 1, 0)), 5); err == nil || !strings.Contains(err.Error(), "base has none") {
		t.Fatalf("extra head group: %v", err)
	}
	if _, err := Compare(nil, nil, 5); err == nil {
		t.Fatal("nothing to compare accepted")
	}
}

func TestCompareFromZero(t *testing.T) {
	c, err := Compare(named(closedRun(0)), named(closedRun(100)), 5)
	if err != nil {
		t.Fatal(err)
	}
	if v := verdict(t, c, "throughput"); v.Regressed || !math.IsInf(v.Change, -1) {
		t.Fatalf("throughput from 0 to 100: %+v", v)
	}
	c, err = Compare(named(closedRun(0)), named(closedRun(0)), 5)
	if err != nil {
		t.Fatal(err)
	}
	if c.Regressed() {
		t.Fatal("0 against 0 regressed")
	}
}

func writeReports(t *testing.T, dir string, rs ...*Report) {
	t.Helper()
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	for i, r := range rs {
		b, err := json.Marshal(r)
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, fmt.Sprintf("run-%d.json", i)), b, 0o644); err != nil {
			t.Fatal(err)
		}
	}
}

func TestCompareCommand(t *testing.T) {
	dir := t.TempDir()
	base, same, slower := filepath.Join(dir, "base"), filepath.Join(dir, "same"), filepath.Join(dir, "slower")
	writeReports(t, base, closedRun(10000), closedRun(10100), openRun(5000, 2000, 100<<20))
	writeReports(t, same, closedRun(9900), closedRun(10050), openRun(5000, 2040, 101<<20))
	writeReports(t, slower, closedRun(8000), closedRun(8100), openRun(5000, 2000, 100<<20))
	summary := filepath.Join(dir, "summary.md")

	var stdout, stderr bytes.Buffer
	if code := run(t.Context(), []string{"compare", "-markdown", summary, base, same}, &stdout, &stderr); code != 0 {
		t.Fatalf("exit %d: %s%s", code, stdout.String(), stderr.String())
	}
	if !strings.Contains(stdout.String(), "No regression beyond 5%") || !strings.Contains(stdout.String(), "| transfers, closed loop | throughput | 10050/s | 9975/s | +0.7% | 10000/s, 10100/s | 9900/s, 10050/s | ok |") {
		t.Fatalf("report:\n%s", stdout.String())
	}
	md, err := os.ReadFile(summary)
	if err != nil || string(md) != stdout.String() {
		t.Fatalf("summary file %q, %v", md, err)
	}

	stdout.Reset()
	if code := run(t.Context(), []string{"compare", "-threshold", "5", base, slower}, &stdout, &stderr); code != 1 {
		t.Fatalf("slower head: exit %d\n%s", code, stdout.String())
	}
	if !strings.Contains(stdout.String(), "**Regression**") || !strings.Contains(stdout.String(), "+19.9% | 10000/s, 10100/s | 8000/s, 8100/s | regressed |") {
		t.Fatalf("report:\n%s", stdout.String())
	}
	stdout.Reset()
	if code := run(t.Context(), []string{"compare", "-threshold", "25", base, slower}, &stdout, &stderr); code != 0 {
		t.Fatalf("within 25%%: exit %d\n%s", code, stdout.String())
	}

	notReport := filepath.Join(dir, "other")
	if err := os.MkdirAll(notReport, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(notReport, "env.json"), []byte(`{"cpu":"x"}`), 0o644); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		args []string
		want string
	}{
		{[]string{"compare", base}, "usage: ledgerbench compare"},
		{[]string{"compare", base, filepath.Join(dir, "missing")}, "no *.json reports"},
		{[]string{"compare", base, notReport}, "not a ledgerbench report"},
		{[]string{"compare", "-threshold", "0", base, same}, "threshold must be positive"},
		{[]string{"compare", "-threshold", "x", base, same}, "invalid value"},
	} {
		stdout.Reset()
		stderr.Reset()
		if code := run(t.Context(), tc.args, &stdout, &stderr); code != 2 || !strings.Contains(stderr.String()+stdout.String(), tc.want) {
			t.Errorf("%v: exit %d, output %q, want %q", tc.args, code, stderr.String(), tc.want)
		}
	}
	stderr.Reset()
	if code := run(t.Context(), []string{"compare", "-h"}, &stdout, &stderr); code != 0 || !strings.Contains(stderr.String(), "-threshold") {
		t.Errorf("help: exit %d, %q", code, stderr.String())
	}
}
