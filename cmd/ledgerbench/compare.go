package main

import (
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
)

// ledgerbench compare reads the -json reports of two builds, base and head,
// run the same way on the same machine, and says whether head is slower:
//
//	ledgerbench compare [-threshold 5] [-markdown FILE] BASE_DIR HEAD_DIR
//
// Reports are grouped by workload, loop and offered rate, and each group
// is judged on the median of its runs, so one noisy run cannot decide it.
// A closed loop is judged on throughput: it runs as fast as the target
// answers, so its latency only restates its throughput. An open loop
// offers the same arrivals to both builds, so it is judged on p99 latency
// and on the server's peak resident memory, which then cover the same
// amount of work. A head run with failed or unsent arrivals is a
// regression whatever its figures. The exit status is 1 when any group
// regressed by more than -threshold percent, 2 for bad arguments or
// reports that cannot be compared.

// metric is one figure the gate judges, read from a report.
type metric struct {
	name string
	// higher is true when a larger value is better.
	higher bool
	get    func(*Report) (float64, bool)
	format func(float64) string
}

var (
	throughputMetric = metric{"throughput", true,
		func(r *Report) (float64, bool) { return r.Throughput, true },
		func(v float64) string { return strconv.FormatFloat(v, 'f', 0, 64) + "/s" }}
	p99Metric = metric{"p99", false,
		func(r *Report) (float64, bool) { return r.Latency.P99US, r.Latency.Count > 0 },
		fmtUS}
	rssMetric = metric{"peak RSS", false,
		func(r *Report) (float64, bool) {
			if r.RSS == nil || r.RSS.PeakBytes == 0 {
				return 0, false
			}
			return float64(r.RSS.PeakBytes), true
		},
		func(v float64) string { return strconv.FormatFloat(v/(1<<20), 'f', 1, 64) + " MiB" }}
)

// groupKey names the runs that are compared with each other.
type groupKey struct {
	Workload string
	Mode     string
	Rate     float64
}

func (k groupKey) String() string {
	if k.Mode == "closed" {
		return k.Workload + ", closed loop"
	}
	return k.Workload + ", open loop at " + strconv.FormatFloat(k.Rate, 'f', -1, 64) + "/s"
}

func keyOf(r *Report) groupKey {
	k := groupKey{Workload: r.Workload, Mode: r.Mode}
	if r.Mode == "open" {
		k.Rate = r.OfferedRate
	}
	return k
}

// metricsFor is what a group is judged on.
func metricsFor(k groupKey) []metric {
	if k.Mode == "closed" {
		return []metric{throughputMetric}
	}
	return []metric{p99Metric, rssMetric}
}

// Verdict is one metric of one group.
type Verdict struct {
	Group  groupKey
	Metric metric
	Base   []float64
	Head   []float64
	// Change is head's median against base's, in percent; positive is worse.
	Change    float64
	Regressed bool
}

// Comparison is the outcome of comparing two sets of reports.
type Comparison struct {
	Threshold float64
	Verdicts  []Verdict
	// Failures lists head runs with failed or unsent arrivals, each a regression.
	Failures []string
	// Notes are things a reader should know that do not fail the gate.
	Notes []string
}

// Regressed reports whether head is worse than base beyond the threshold.
func (c *Comparison) Regressed() bool {
	if len(c.Failures) > 0 {
		return true
	}
	for _, v := range c.Verdicts {
		if v.Regressed {
			return true
		}
	}
	return false
}

func median(v []float64) float64 {
	s := slices.Clone(v)
	slices.Sort(s)
	n := len(s)
	if n%2 == 1 {
		return s[n/2]
	}
	return (s[n/2-1] + s[n/2]) / 2
}

type namedReport struct {
	name string
	rep  *Report
}

// Compare judges head's reports against base's. Every group must have runs
// on both sides.
func Compare(base, head []namedReport, threshold float64) (*Comparison, error) {
	if threshold <= 0 {
		return nil, errors.New("threshold must be positive")
	}
	group := func(rs []namedReport) map[groupKey][]namedReport {
		m := map[groupKey][]namedReport{}
		for _, r := range rs {
			k := keyOf(r.rep)
			m[k] = append(m[k], r)
		}
		return m
	}
	bg, hg := group(base), group(head)
	var keys []groupKey
	for k := range bg {
		if _, ok := hg[k]; !ok {
			return nil, fmt.Errorf("%s: base has %d runs, head has none", k, len(bg[k]))
		}
		keys = append(keys, k)
	}
	for k := range hg {
		if _, ok := bg[k]; !ok {
			return nil, fmt.Errorf("%s: head has %d runs, base has none", k, len(hg[k]))
		}
	}
	if len(keys) == 0 {
		return nil, errors.New("no reports to compare")
	}
	slices.SortFunc(keys, func(a, b groupKey) int {
		return strings.Compare(a.String(), b.String())
	})
	c := &Comparison{Threshold: threshold}
	for _, k := range keys {
		for _, r := range hg[k] {
			if n := r.rep.Failed + r.rep.Unsent; n > 0 {
				c.Failures = append(c.Failures, fmt.Sprintf("%s: head run %s had %d failed and %d unsent arrivals", k, r.name, r.rep.Failed, r.rep.Unsent))
			}
		}
		for _, r := range bg[k] {
			if n := r.rep.Failed + r.rep.Unsent; n > 0 {
				c.Notes = append(c.Notes, fmt.Sprintf("%s: base run %s had %d failed and %d unsent arrivals", k, r.name, r.rep.Failed, r.rep.Unsent))
			}
		}
		for _, m := range metricsFor(k) {
			collect := func(rs []namedReport) []float64 {
				var out []float64
				for _, r := range rs {
					if v, ok := m.get(r.rep); ok {
						out = append(out, v)
					}
				}
				return out
			}
			b, h := collect(bg[k]), collect(hg[k])
			if len(b) == 0 || len(h) == 0 {
				c.Notes = append(c.Notes, fmt.Sprintf("%s: %s not measured on %s, not compared", k, m.name, missingSide(len(b), len(h))))
				continue
			}
			v := Verdict{Group: k, Metric: m, Base: b, Head: h}
			bm, hm := median(b), median(h)
			switch {
			case bm == 0 && hm == 0:
			case bm == 0:
				v.Change = math.Inf(1)
				if m.higher {
					v.Change = math.Inf(-1)
				}
			default:
				v.Change = (hm - bm) / bm * 100
				if m.higher {
					v.Change = -v.Change
				}
			}
			v.Regressed = v.Change > threshold
			c.Verdicts = append(c.Verdicts, v)
		}
	}
	return c, nil
}

func missingSide(b, h int) string {
	switch {
	case b == 0 && h == 0:
		return "either side"
	case b == 0:
		return "base"
	}
	return "head"
}

// WriteMarkdown prints the comparison as a Markdown report.
func (c *Comparison) WriteMarkdown(w io.Writer) {
	verdict := "No regression"
	if c.Regressed() {
		verdict = "**Regression**"
	}
	fmt.Fprintf(w, "### Benchmark against the base: %s beyond %g%%\n\n", verdict, c.Threshold)
	fmt.Fprintln(w, "| Run | Metric | Base median | Head median | Change | Base runs | Head runs | |")
	fmt.Fprintln(w, "|---|---|--:|--:|--:|---|---|---|")
	for _, v := range c.Verdicts {
		mark := "ok"
		if v.Regressed {
			mark = "regressed"
		}
		fmt.Fprintf(w, "| %s | %s | %s | %s | %s | %s | %s | %s |\n", v.Group, v.Metric.name,
			v.Metric.format(median(v.Base)), v.Metric.format(median(v.Head)), fmtChange(v.Change),
			fmtRuns(v.Base, v.Metric), fmtRuns(v.Head, v.Metric), mark)
	}
	if len(c.Failures) > 0 {
		fmt.Fprintln(w, "\nHead runs with failed or unsent arrivals:")
		for _, f := range c.Failures {
			fmt.Fprintf(w, "- %s\n", f)
		}
	}
	if len(c.Notes) > 0 {
		fmt.Fprintln(w, "\nNotes:")
		for _, n := range c.Notes {
			fmt.Fprintf(w, "- %s\n", n)
		}
	}
	fmt.Fprintln(w, "\nChange is the head's median against the base's; a positive change is worse (lower throughput, higher p99 or memory).")
}

func fmtChange(p float64) string {
	switch {
	case math.IsInf(p, 1):
		return "worse from 0"
	case math.IsInf(p, -1):
		return "better from 0"
	}
	return fmt.Sprintf("%+.1f%%", p)
}

func fmtRuns(v []float64, m metric) string {
	s := make([]string, len(v))
	for i, x := range v {
		s[i] = m.format(x)
	}
	return strings.Join(s, ", ")
}

// loadReports reads every *.json report in dir, sorted by file name.
func loadReports(dir string) ([]namedReport, error) {
	paths, err := filepath.Glob(filepath.Join(dir, "*.json"))
	if err != nil {
		return nil, err
	}
	if len(paths) == 0 {
		return nil, fmt.Errorf("no *.json reports in %s", dir)
	}
	slices.Sort(paths)
	var out []namedReport
	for _, p := range paths {
		b, err := os.ReadFile(p)
		if err != nil {
			return nil, err
		}
		var r Report
		if err := json.Unmarshal(b, &r); err != nil {
			return nil, fmt.Errorf("%s: %w", p, err)
		}
		if r.Workload == "" || (r.Mode != "open" && r.Mode != "closed") {
			return nil, fmt.Errorf("%s: not a ledgerbench report", p)
		}
		out = append(out, namedReport{name: filepath.Base(p), rep: &r})
	}
	return out, nil
}

func runCompare(args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("ledgerbench compare", flag.ContinueOnError)
	fs.SetOutput(stderr)
	threshold := fs.Float64("threshold", 5, "largest change for the worse, in percent, that is not a regression")
	mdPath := fs.String("markdown", "", "also append the Markdown report to this file (such as $GITHUB_STEP_SUMMARY)")
	fs.Usage = func() {
		fmt.Fprintln(stderr, "usage: ledgerbench compare [-threshold 5] [-markdown FILE] BASE_DIR HEAD_DIR")
		fs.PrintDefaults()
	}
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return 0
		}
		return 2
	}
	if fs.NArg() != 2 {
		fs.Usage()
		return 2
	}
	base, err := loadReports(fs.Arg(0))
	if err != nil {
		fmt.Fprintln(stderr, "ledgerbench compare:", err)
		return 2
	}
	head, err := loadReports(fs.Arg(1))
	if err != nil {
		fmt.Fprintln(stderr, "ledgerbench compare:", err)
		return 2
	}
	c, err := Compare(base, head, *threshold)
	if err != nil {
		fmt.Fprintln(stderr, "ledgerbench compare:", err)
		return 2
	}
	c.WriteMarkdown(stdout)
	if *mdPath != "" {
		f, err := os.OpenFile(*mdPath, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644)
		if err == nil {
			c.WriteMarkdown(f)
			err = f.Close()
		}
		if err != nil {
			fmt.Fprintln(stderr, "ledgerbench compare:", err)
			return 2
		}
	}
	if c.Regressed() {
		return 1
	}
	return 0
}
