package metrics

import (
	"strings"
	"testing"
	"time"
)

func TestExposition(t *testing.T) {
	r := New()
	c := r.Counter("reqs_total", `code="200"`, "Requests.")
	c.Inc()
	c.Add(2)
	r.Counter("reqs_total", `code="500"`, "Requests.").Inc()
	if r.Counter("reqs_total", `code="200"`, "Requests.") != c {
		t.Fatal("counter not reused")
	}
	h := r.Histogram("lat_seconds", `route="/x"`, "Latency.")
	h.Observe(30 * time.Microsecond)
	h.Observe(2 * time.Millisecond)
	h.Observe(10 * time.Second)
	if r.Histogram("lat_seconds", `route="/x"`, "Latency.") != h || h.Count() != 3 {
		t.Fatal("histogram not reused")
	}
	r.Histogram("plain_seconds", "", "No labels.").Observe(time.Millisecond)
	r.Gauge("head", "Head.", func() float64 { return 12 })
	r.LabeledGauge("open", `bucket="0-2"`, "Open items.", func() float64 { return 3 })
	r.LabeledGauge("open", `bucket="30+"`, "Open items.", func() float64 { return 1 })
	var b strings.Builder
	if err := r.Write(&b); err != nil {
		t.Fatal(err)
	}
	out := b.String()
	for _, want := range []string{
		"# TYPE reqs_total counter",
		`reqs_total{code="200"} 3`,
		`reqs_total{code="500"} 1`,
		"# TYPE head gauge",
		"head 12",
		"# HELP open Open items.\n# TYPE open gauge\n" + `open{bucket="0-2"} 3` + "\n" + `open{bucket="30+"} 1` + "\n",
		"# TYPE lat_seconds histogram",
		`lat_seconds_bucket{route="/x",le="0.00005"} 1`,
		`lat_seconds_bucket{route="/x",le="0.0025"} 2`,
		`lat_seconds_bucket{route="/x",le="+Inf"} 3`,
		`lat_seconds_count{route="/x"} 3`,
		`plain_seconds_bucket{le="0.001"} 1`,
		"plain_seconds_count 1",
	} {
		if !strings.Contains(out, want) {
			t.Errorf("missing %q in:\n%s", want, out)
		}
	}
	if strings.Count(out, "# TYPE open") != 1 {
		t.Error("labelled gauge TYPE line repeated")
	}
	if strings.Count(out, "# TYPE reqs_total") != 1 {
		t.Error("TYPE line repeated")
	}
}

func TestFormatFloat(t *testing.T) {
	for in, want := range map[float64]string{0: "0", 1: "1", 0.5: "0.5", 0.00005: "0.00005", 2.5: "2.5"} {
		if got := formatFloat(in); got != want {
			t.Errorf("formatFloat(%v) = %q, want %q", in, got, want)
		}
	}
}

func TestFamilies(t *testing.T) {
	r := New()
	var samples []Sample
	r.CounterFamily("limited_total", "Limited.", func() []Sample { return samples })
	r.GaugeFamily("tokens", "Tokens.", func() []Sample { return []Sample{{`key="b"`, 2.5}, {`key="a"`, 7}} })
	write := func() string {
		var b strings.Builder
		if err := r.Write(&b); err != nil {
			t.Fatal(err)
		}
		return b.String()
	}
	out := write()
	if strings.Contains(out, "limited_total") {
		t.Errorf("an empty family is exposed:\n%s", out)
	}
	if !strings.Contains(out, "# HELP tokens Tokens.\n# TYPE tokens gauge\n"+`tokens{key="a"} 7`+"\n"+`tokens{key="b"} 2.5`+"\n") {
		t.Errorf("gauge family not sorted by labels:\n%s", out)
	}
	samples = []Sample{{`key="a"`, 12345678}}
	if out = write(); !strings.Contains(out, "# TYPE limited_total counter\n"+`limited_total{key="a"} 12345678`+"\n") {
		t.Errorf("counter family:\n%s", out)
	}
	samples = nil
	if out = write(); strings.Contains(out, "limited_total") {
		t.Errorf("a series fn dropped is still exposed:\n%s", out)
	}
}

func TestOpenMetrics(t *testing.T) {
	r := New()
	r.Counter("reqs_total", `code="200"`, "Requests.").Add(3)
	r.Counter("odd", "", `A "counter" without the suffix.`).Inc()
	r.CounterFamily("limited_total", "Limited.", func() []Sample { return []Sample{{`key="a"`, 2}} })
	r.Gauge("head", "Head\\of the\nlog.", func() float64 { return 12 })
	h := r.Histogram("lat_seconds", `stage="fsync"`, "Latency.")
	h.Observe(30 * time.Microsecond)
	at := time.UnixMilli(1700000000123)
	ex := Exemplar{TraceID: [16]byte{0x4b, 0xf9, 15: 0x36}, SpanID: [8]byte{0x00, 0xf0, 7: 0xb7}}
	h.ObserveExemplar(3*time.Millisecond, ex, at)
	later := Exemplar{TraceID: [16]byte{1, 15: 1}, SpanID: [8]byte{2, 7: 2}}
	h.ObserveExemplar(4*time.Millisecond, later, at.Add(time.Second)) // same bucket: replaces the first
	h.ObserveExemplar(-time.Second, ex, at)                           // a negative duration counts as zero
	var b strings.Builder
	if err := r.WriteOpenMetrics(&b); err != nil {
		t.Fatal(err)
	}
	out := b.String()
	for _, want := range []string{
		"# HELP reqs Requests.\n# TYPE reqs counter\n" + `reqs_total{code="200"} 3` + "\n",
		"# HELP limited Limited.\n# TYPE limited counter\n" + `limited_total{key="a"} 2` + "\n",
		`# HELP odd A \"counter\" without the suffix.` + "\n# TYPE odd unknown\nodd 1\n",
		`# HELP head Head\\of the\nlog.` + "\n# TYPE head gauge\nhead 12\n",
		"# TYPE lat_seconds histogram\n",
		`lat_seconds_bucket{stage="fsync",le="0.00005"} 2 # {trace_id="4bf90000000000000000000000000036",span_id="00f00000000000b7"} 0 1700000000.123` + "\n",
		`lat_seconds_bucket{stage="fsync",le="0.0025"} 2` + "\n",
		`lat_seconds_bucket{stage="fsync",le="0.005"} 4 # {trace_id="01000000000000000000000000000001",span_id="0200000000000002"} 0.004 1700000001.123` + "\n",
		`lat_seconds_bucket{stage="fsync",le="+Inf"} 4` + "\n",
		`lat_seconds_count{stage="fsync"} 4` + "\n",
	} {
		if !strings.Contains(out, want) {
			t.Errorf("missing %q in:\n%s", want, out)
		}
	}
	if !strings.HasSuffix(out, "\n# EOF\n") || strings.Count(out, "# EOF") != 1 {
		t.Errorf("the exposition does not end with # EOF:\n%s", out)
	}
	// The plain text format has no exemplars and no EOF, and keeps the
	// counter's full name.
	b.Reset()
	if err := r.Write(&b); err != nil {
		t.Fatal(err)
	}
	text := b.String()
	if strings.Contains(text, "trace_id") || strings.Contains(text, "# EOF") || !strings.Contains(text, "# TYPE reqs_total counter") {
		t.Errorf("text format:\n%s", text)
	}
	if !strings.Contains(text, `# HELP head Head\\of the\nlog.`) || !strings.Contains(text, `# HELP odd A "counter" without the suffix.`) {
		t.Errorf("text format escapes HELP wrongly:\n%s", text)
	}
}

// Series of one family are written together even when another name sorts
// between a family's unlabelled and labelled series.
func TestSeriesStayTogether(t *testing.T) {
	r := New()
	r.Counter("a_total", "", "A.").Inc()
	r.Counter("a_total_x", "", "X.").Inc()
	r.Counter("a_total", `k="v"`, "A.").Inc()
	var b strings.Builder
	if err := r.Write(&b); err != nil {
		t.Fatal(err)
	}
	want := "# HELP a_total A.\n# TYPE a_total counter\na_total 1\na_total{k=\"v\"} 1\n# HELP a_total_x X.\n"
	if !strings.HasPrefix(b.String(), want) {
		t.Fatalf("got:\n%s\nwant prefix:\n%s", b.String(), want)
	}
}

func TestNegotiate(t *testing.T) {
	for accept, om := range map[string]bool{
		"":                             false,
		"text/plain":                   false,
		"*/*":                          false,
		"application/openmetrics-text": true,
		// What Prometheus sends when it stores exemplars.
		"application/openmetrics-text;version=1.0.0,application/openmetrics-text;version=0.0.1;q=0.75,text/plain;version=0.0.4;q=0.5,*/*;q=0.1": true,
		// And when it does not.
		"text/plain;version=0.0.4;q=1,*/*;q=0.1":                             false,
		"application/openmetrics-text;q=0.3, text/plain;q=0.9":               false,
		"Application/OpenMetrics-Text; Q=0.9, text/plain;q=0.2":              true,
		"application/openmetrics-text;q=0":                                   false,
		"application/openmetrics-text;q=oops, text/plain;q=0.1":              false,
		"application/openmetrics-text;q=0.5, application/json, text/*;q=0.4": true,
		"application/openmetrics-text;q=0.5, application/json, text/*;q=0.5": false,
	} {
		if got := Negotiate(accept); got != om {
			t.Errorf("Negotiate(%q) = %v, want %v", accept, got, om)
		}
	}
}

func BenchmarkObserve(b *testing.B) {
	h := New().Histogram("lat_seconds", "", "Latency.")
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			h.Observe(time.Millisecond)
		}
	})
}

func BenchmarkObserveExemplar(b *testing.B) {
	h := New().Histogram("lat_seconds", "", "Latency.")
	now := time.Now()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			h.ObserveExemplar(time.Millisecond, Exemplar{}, now)
		}
	})
}

func TestObserveN(t *testing.T) {
	r := New()
	h := r.Histogram("lat_seconds", "", "Latency.")
	h.ObserveN(2*time.Millisecond, 5)
	h.ObserveN(time.Second, 0) // nothing
	if h.Count() != 5 {
		t.Fatalf("count %d, want 5", h.Count())
	}
	var b strings.Builder
	if err := r.Write(&b); err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{`lat_seconds_bucket{le="0.001"} 0`, `lat_seconds_bucket{le="0.0025"} 5`,
		`lat_seconds_bucket{le="2.5"} 5`, "lat_seconds_sum 0.01\n", "lat_seconds_count 5\n"} {
		if !strings.Contains(b.String(), want) {
			t.Errorf("missing %q in:\n%s", want, b.String())
		}
	}
}
