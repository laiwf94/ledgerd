// Package metrics exposes counters and latency histograms in the Prometheus
// text format, and in OpenMetrics with histogram exemplars that name a trace,
// without third-party dependencies.
package metrics

import (
	"encoding/hex"
	"fmt"
	"io"
	"math"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// Registry holds every metric. The zero value is not usable; call New.
type Registry struct {
	mu         sync.Mutex
	counters   map[string]*Counter
	histograms map[string]*Histogram
	gauges     map[string]func() float64
	families   map[string]family
	help       map[string]string
}

// Sample is one series of a family: its labels, rendered as given, and its
// value.
type Sample struct {
	Labels string
	Value  float64
}

// family is a set of series whose labels are only known at scrape time,
// such as one per API key, so series can come and go.
type family struct {
	typ string
	fn  func() []Sample
}

// New returns an empty registry.
func New() *Registry {
	return &Registry{counters: map[string]*Counter{}, histograms: map[string]*Histogram{},
		gauges: map[string]func() float64{}, families: map[string]family{}, help: map[string]string{}}
}

// Counter is a monotonically increasing count.
type Counter struct{ v atomic.Uint64 }

// Inc adds one.
func (c *Counter) Inc() { c.v.Add(1) }

// Add adds n.
func (c *Counter) Add(n uint64) { c.v.Add(n) }

// Value returns the current count.
func (c *Counter) Value() uint64 { return c.v.Load() }

// Histogram counts observations into fixed buckets (seconds).
type Histogram struct {
	bounds []float64
	counts []atomic.Uint64 // len(bounds)+1, last is +Inf
	sumNs  atomic.Uint64
	total  atomic.Uint64
	// ex holds the newest exemplar of each bucket, written only by
	// ObserveExemplar, so plain observations never take exMu.
	exMu sync.Mutex
	ex   []exemplar // len(bounds)+1 once the first exemplar arrives
}

// Exemplar names the trace an observation came from: a W3C trace ID and
// span ID, rendered in lowercase hex as the trace_id and span_id labels.
type Exemplar struct {
	TraceID [16]byte
	SpanID  [8]byte
}

type exemplar struct {
	Exemplar
	value float64
	at    time.Time
}

// DefaultLatencyBuckets covers 50µs to 2.5s.
var DefaultLatencyBuckets = []float64{0.00005, 0.0001, 0.00025, 0.0005, 0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 1, 2.5}

// Observe records one duration.
func (h *Histogram) Observe(d time.Duration) { h.observe(d, 1) }

// ObserveN records n observations of the same duration, at the cost of one.
func (h *Histogram) ObserveN(d time.Duration, n uint64) {
	if n > 0 {
		h.observe(d, n)
	}
}

func (h *Histogram) observe(d time.Duration, n uint64) int {
	if d < 0 {
		d = 0
	}
	s := d.Seconds()
	i := sort.SearchFloat64s(h.bounds, s)
	h.counts[i].Add(n)
	h.sumNs.Add(n * uint64(d.Nanoseconds()))
	h.total.Add(n)
	return i
}

// ObserveExemplar records one duration, as Observe does, and keeps ex as
// the exemplar of the bucket it falls in, replacing that bucket's older
// one. OpenMetrics output shows each bucket's exemplar with the observed
// value and the time it was recorded.
func (h *Histogram) ObserveExemplar(d time.Duration, ex Exemplar, now time.Time) {
	i := h.observe(d, 1)
	if d < 0 {
		d = 0
	}
	h.exMu.Lock()
	if h.ex == nil {
		h.ex = make([]exemplar, len(h.bounds)+1)
	}
	h.ex[i] = exemplar{Exemplar: ex, value: d.Seconds(), at: now}
	h.exMu.Unlock()
}

// Count returns the number of observations.
func (h *Histogram) Count() uint64 { return h.total.Load() }

// Counter returns the counter with this name and labels, creating it.
// name must be a valid Prometheus metric name; labels are rendered as given,
// e.g. `route="/v1/check",code="200"`.
func (r *Registry) Counter(name, labels, help string) *Counter {
	r.mu.Lock()
	defer r.mu.Unlock()
	k := series(name, labels)
	c, ok := r.counters[k]
	if !ok {
		c = &Counter{}
		r.counters[k] = c
		r.help[name] = help
	}
	return c
}

// Histogram returns the histogram with this name and labels, creating it.
func (r *Registry) Histogram(name, labels, help string) *Histogram {
	r.mu.Lock()
	defer r.mu.Unlock()
	k := series(name, labels)
	h, ok := r.histograms[k]
	if !ok {
		h = &Histogram{bounds: DefaultLatencyBuckets, counts: make([]atomic.Uint64, len(DefaultLatencyBuckets)+1)}
		r.histograms[k] = h
		r.help[name] = help
	}
	return h
}

// Gauge registers a function read at scrape time.
func (r *Registry) Gauge(name, help string, fn func() float64) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.gauges[name] = fn
	r.help[name] = help
}

// LabeledGauge registers a function read at scrape time for one labelled
// series of a gauge, such as `bucket="0-2"`.
func (r *Registry) LabeledGauge(name, labels, help string, fn func() float64) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.gauges[series(name, labels)] = fn
	r.help[name] = help
}

// CounterFamily registers a counter whose series are read at scrape time:
// fn returns one sample per label set. A series that fn stops returning is
// no longer exposed, which bounds the output by what fn holds.
func (r *Registry) CounterFamily(name, help string, fn func() []Sample) {
	r.family(name, "counter", help, fn)
}

// GaugeFamily is CounterFamily for a gauge.
func (r *Registry) GaugeFamily(name, help string, fn func() []Sample) {
	r.family(name, "gauge", help, fn)
}

func (r *Registry) family(name, typ, help string, fn func() []Sample) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.families[name] = family{typ: typ, fn: fn}
	r.help[name] = help
}

func series(name, labels string) string {
	if labels == "" {
		return name
	}
	return name + "{" + labels + "}"
}

func splitSeries(k string) (name, labels string) {
	if i := strings.IndexByte(k, '{'); i >= 0 {
		return k[:i], k[i+1 : len(k)-1]
	}
	return k, ""
}

// Content types of the two formats Write and WriteOpenMetrics render.
const (
	TextContentType        = "text/plain; version=0.0.4; charset=utf-8"
	OpenMetricsContentType = "application/openmetrics-text; version=1.0.0; charset=utf-8"
)

// Write renders every metric in the Prometheus text exposition format
// (version 0.0.4), which has no exemplars.
func (r *Registry) Write(w io.Writer) error { return r.write(w, false) }

// WriteOpenMetrics renders every metric in the OpenMetrics 1.0 text format:
// a counter's family is named without its _total suffix, each histogram
// bucket carries its newest exemplar, if it has one, and the exposition ends
// with # EOF.
func (r *Registry) WriteOpenMetrics(w io.Writer) error { return r.write(w, true) }

func (r *Registry) write(w io.Writer, om bool) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	var b strings.Builder
	typed := map[string]bool{}
	header := func(name, typ string) {
		if typed[name] {
			return
		}
		typed[name] = true
		family := name
		if om && typ == "counter" {
			// OpenMetrics names a counter's family without the suffix its
			// samples carry; a counter without one cannot be a counter there.
			if f, ok := strings.CutSuffix(name, "_total"); ok {
				family = f
			} else {
				typ = "unknown"
			}
		}
		fmt.Fprintf(&b, "# HELP %s %s\n# TYPE %s %s\n", family, escapeHelp(r.help[name], om), family, typ)
	}
	for _, k := range sortedSeries(r.counters) {
		name, _ := splitSeries(k)
		header(name, "counter")
		fmt.Fprintf(&b, "%s %d\n", k, r.counters[k].Value())
	}
	for _, k := range sortedSeries(r.gauges) {
		name, _ := splitSeries(k)
		header(name, "gauge")
		fmt.Fprintf(&b, "%s %s\n", k, formatFloat(r.gauges[k]()))
	}
	for _, name := range sortedKeys(r.families) {
		f := r.families[name]
		samples := f.fn()
		if len(samples) == 0 {
			continue
		}
		sort.Slice(samples, func(i, j int) bool { return samples[i].Labels < samples[j].Labels })
		header(name, f.typ)
		for _, smp := range samples {
			fmt.Fprintf(&b, "%s %s\n", series(name, smp.Labels), formatFloat(smp.Value))
		}
	}
	for _, k := range sortedSeries(r.histograms) {
		name, labels := splitSeries(k)
		header(name, "histogram")
		h := r.histograms[k]
		var ex []exemplar
		if om {
			h.exMu.Lock()
			ex = slices.Clone(h.ex)
			h.exMu.Unlock()
		}
		sep := ""
		if labels != "" {
			sep = ","
		}
		var cum uint64
		for i := 0; i <= len(h.bounds); i++ {
			cum += h.counts[i].Load()
			le := "+Inf"
			if i < len(h.bounds) {
				le = formatFloat(h.bounds[i])
			}
			fmt.Fprintf(&b, "%s_bucket{%s%sle=\"%s\"} %d", name, labels, sep, le, cum)
			if i < len(ex) && !ex[i].at.IsZero() {
				e := ex[i]
				fmt.Fprintf(&b, ` # {trace_id="%s",span_id="%s"} %s %s`, hex.EncodeToString(e.TraceID[:]),
					hex.EncodeToString(e.SpanID[:]), strconv.FormatFloat(e.value, 'g', -1, 64),
					strconv.FormatFloat(float64(e.at.UnixMilli())/1e3, 'f', 3, 64))
			}
			b.WriteByte('\n')
		}
		fmt.Fprintf(&b, "%s_sum%s %s\n", name, braces(labels), formatFloat(float64(h.sumNs.Load())/1e9))
		fmt.Fprintf(&b, "%s_count%s %d\n", name, braces(labels), h.total.Load())
	}
	if om {
		b.WriteString("# EOF\n")
	}
	_, err := io.WriteString(w, b.String())
	return err
}

// escapeHelp escapes a HELP text: a backslash and a line break in both
// formats, and a double quote too in OpenMetrics.
func escapeHelp(s string, om bool) string {
	if !strings.ContainsAny(s, "\\\n\"") {
		return s
	}
	var b strings.Builder
	for _, c := range s {
		switch {
		case c == '\\':
			b.WriteString(`\\`)
		case c == '\n':
			b.WriteString(`\n`)
		case c == '"' && om:
			b.WriteString(`\"`)
		default:
			b.WriteRune(c)
		}
	}
	return b.String()
}

// Negotiate picks the format for a scrape from its Accept header:
// OpenMetrics when the scraper ranks it above the plain text format, which
// is what Prometheus does when it stores exemplars, and plain text
// otherwise.
func Negotiate(accept string) (openMetrics bool) {
	om, text := -1.0, -1.0
	for _, part := range strings.Split(accept, ",") {
		fields := strings.Split(part, ";")
		typ := strings.ToLower(strings.TrimSpace(fields[0]))
		q := 1.0
		for _, p := range fields[1:] {
			k, v, ok := strings.Cut(strings.TrimSpace(p), "=")
			if ok && strings.EqualFold(strings.TrimSpace(k), "q") {
				if f, err := strconv.ParseFloat(strings.TrimSpace(v), 64); err == nil && f >= 0 && f <= 1 {
					q = f
				} else {
					q = 0
				}
			}
		}
		switch typ {
		case "application/openmetrics-text":
			om = max(om, q)
		case "text/plain", "text/*", "*/*":
			text = max(text, q)
		}
	}
	return om > 0 && om > text
}

func braces(labels string) string {
	if labels == "" {
		return ""
	}
	return "{" + labels + "}"
}

func formatFloat(f float64) string {
	if math.IsInf(f, 1) {
		return "+Inf"
	}
	return strings.TrimRight(strings.TrimRight(fmt.Sprintf("%.6f", f), "0"), ".")
}

// sortedSeries orders series by metric name, then labels, so the series of
// one family are always together, as both formats require.
func sortedSeries[V any](m map[string]V) []string {
	ks := sortedKeys(m)
	sort.SliceStable(ks, func(i, j int) bool {
		ni, li := splitSeries(ks[i])
		nj, lj := splitSeries(ks[j])
		if ni != nj {
			return ni < nj
		}
		return li < lj
	})
	return ks
}

func sortedKeys[V any](m map[string]V) []string {
	ks := make([]string, 0, len(m))
	for k := range m {
		ks = append(ks, k)
	}
	sort.Strings(ks)
	return ks
}
