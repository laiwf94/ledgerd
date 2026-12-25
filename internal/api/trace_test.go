package api

import (
	"bufio"
	"encoding/json"
	"log/slog"
	"regexp"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/laiwf94/ledgerd/internal/ledger"
	"github.com/laiwf94/ledgerd/internal/metrics"
	"github.com/laiwf94/ledgerd/internal/trace"
)

// requestLogs returns the request log lines, decoded.
func (l *lockedBuffer) requestLogs(t *testing.T) []map[string]any {
	t.Helper()
	var out []map[string]any
	sc := bufio.NewScanner(strings.NewReader(l.String()))
	for sc.Scan() {
		var m map[string]any
		if err := json.Unmarshal(sc.Bytes(), &m); err != nil {
			t.Fatalf("log line is not JSON: %s", sc.Bytes())
		}
		if m["msg"] == "request" {
			out = append(out, m)
		}
	}
	return out
}

var (
	hex32 = regexp.MustCompile(`^[0-9a-f]{32}$`)
	hex16 = regexp.MustCompile(`^[0-9a-f]{16}$`)
)

// A request's traceparent is continued into its log line, with how long
// its write spent in each stage of the writer, and a sampled request
// becomes the exemplar of the latency buckets it lands in.
func TestTraceparentInLogsAndExemplars(t *testing.T) {
	logs := &lockedBuffer{}
	f := newFixture(t, func(o *ledger.Options, c *Config) {
		log := slog.New(slog.NewJSONHandler(logs, nil))
		o.Logger, c.Logger = log, log
	})
	f.accounts()
	const tid, parent = "4bf92f3577b34da6a3ce929d0e0e4736", "00f067aa0ba902b7"
	f.must(201, "POST", "/v1/transfers", `{"currency":"USD","postings":[
		{"account":"bank","direction":"debit","amount":100},{"account":"alice","direction":"credit","amount":100}]}`,
		"Traceparent", "00-"+tid+"-"+parent+"-01", "Tracestate", "vendor=1")
	f.must(200, "GET", "/v1/accounts/alice", "",
		"Traceparent", "00-"+strings.ToUpper(tid)+"-"+parent+"-01") // invalid: uppercase

	var write, read map[string]any
	for _, m := range logs.requestLogs(t) {
		switch {
		case m["route"] == "/v1/transfers":
			write = m
		case m["route"] == "/v1/accounts/{id}":
			read = m
		}
	}
	if write == nil || read == nil {
		t.Fatalf("request logs missing: %v %v", write, read)
	}
	if write["trace_id"] != tid || write["parent_span_id"] != parent {
		t.Fatalf("the write's log did not continue the caller's trace: %v", write)
	}
	span, _ := write["span_id"].(string)
	if !hex16.MatchString(span) || span == parent {
		t.Fatalf("the write's span ID %q is not the server's own", span)
	}
	for _, k := range []string{"queue_ms", "apply_ms", "fsync_ms", "respond_ms"} {
		if v, ok := write[k].(float64); !ok || v < 0 {
			t.Errorf("the write's log has %s = %v", k, write[k])
		}
	}
	// The invalid traceparent started a new trace, and a read has no stages.
	if id, _ := read["trace_id"].(string); !hex32.MatchString(id) || id == tid {
		t.Fatalf("the read's trace ID is %v", read["trace_id"])
	}
	if _, ok := read["parent_span_id"]; ok {
		t.Fatal("a new trace has a parent")
	}
	if _, ok := read["queue_ms"]; ok {
		t.Fatal("a read logged write stages")
	}

	// A scraper that asks for OpenMetrics gets exemplars naming the trace.
	r := f.call("GET", "/metrics", "", "Accept",
		"application/openmetrics-text;version=1.0.0,text/plain;version=0.0.4;q=0.5,*/*;q=0.1")
	if r.status != 200 || r.header.Get("Content-Type") != metrics.OpenMetricsContentType || r.header.Get("Vary") != "Accept" {
		t.Fatalf("OpenMetrics scrape: %d %v", r.status, r.header)
	}
	body := string(r.body)
	if !strings.HasSuffix(body, "# EOF\n") {
		t.Fatal("OpenMetrics output does not end with # EOF")
	}
	ex := `# {trace_id="` + tid + `",span_id="` + span + `"}`
	for _, family := range []string{`ledgerd_write_stage_seconds_bucket{stage="queue",`,
		`ledgerd_write_stage_seconds_bucket{stage="apply",`, `ledgerd_write_stage_seconds_bucket{stage="fsync",`,
		`ledgerd_write_stage_seconds_bucket{stage="respond",`, `ledgerd_http_request_duration_seconds_bucket{route="/v1/transfers",`} {
		found := false
		for _, line := range strings.Split(body, "\n") {
			if strings.HasPrefix(line, family) && strings.Contains(line, ex) {
				found = true
			}
		}
		if !found {
			t.Errorf("no exemplar for the sampled write in %s", family)
		}
	}
	if strings.Contains(body, read["trace_id"].(string)) {
		t.Error("an unsampled request became an exemplar")
	}
	if !strings.Contains(body, "# TYPE ledgerd_commands counter\n") {
		t.Error("OpenMetrics counters are not named without _total")
	}

	// The default scrape is the plain text format, without exemplars.
	r = f.call("GET", "/metrics", "")
	if r.header.Get("Content-Type") != metrics.TextContentType || strings.Contains(string(r.body), "trace_id") ||
		!strings.Contains(string(r.body), `ledgerd_write_stage_seconds_count{stage="fsync"}`) {
		t.Fatalf("text scrape: %v\n%s", r.header, r.body)
	}
}

// spanSink keeps the spans the server hands it.
type spanSink struct {
	mu   sync.Mutex
	recs []trace.Record
}

func (s *spanSink) Export(r trace.Record) {
	s.mu.Lock()
	s.recs = append(s.recs, r)
	s.mu.Unlock()
}

func (s *spanSink) all() []trace.Record {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]trace.Record(nil), s.recs...)
}

// Sampled requests reach the span sink once answered, with their write's
// stages; a trace started here is sampled as the sampler says, and a
// continued one as its caller said.
func TestSampledSpansReachTheSink(t *testing.T) {
	for _, ratio := range []float64{0, 1} {
		sink := &spanSink{}
		f := newFixture(t, func(o *ledger.Options, c *Config) {
			s, err := trace.NewSampler(ratio)
			if err != nil {
				t.Fatal(err)
			}
			c.TraceSampler, c.Spans = s, sink
		})
		f.accounts() // unsampled traces at ratio 0
		before := len(sink.all())
		const tid, parent = "4bf92f3577b34da6a3ce929d0e0e4736", "00f067aa0ba902b7"
		transfer := `{"currency":"USD","postings":[
			{"account":"bank","direction":"debit","amount":100},{"account":"alice","direction":"credit","amount":100}]}`
		r := f.call("POST", "/v1/transfers", transfer, "Traceparent", "00-"+tid+"-"+parent+"-01", "Tracestate", "v=1")
		if r.status != 201 {
			t.Fatalf("transfer: %d %s", r.status, r.body)
		}
		f.must(201, "POST", "/v1/transfers", transfer, "Traceparent", "00-"+tid+"-"+parent+"-00") // the caller did not sample
		f.must(404, "GET", "/v1/accounts/nobody", "")

		want := 1 // the sampled caller's write
		if ratio == 1 {
			want = 2 // and the read, whose trace started here
		}
		// A span is handed over after its reply is written, so the client
		// can have the reply a moment before.
		recs := sink.all()
		for deadline := time.Now().Add(5 * time.Second); len(recs) < before+want && time.Now().Before(deadline); recs = sink.all() {
			time.Sleep(time.Millisecond)
		}
		if ratio == 0 && before != 0 {
			t.Fatalf("ratio 0 exported %d spans of traces started here", before)
		}
		got := recs[before:]
		if len(got) != want {
			t.Fatalf("ratio %v: %d spans exported, want %d: %+v", ratio, len(got), want, got)
		}
		w := got[0]
		if w.Span.TraceID.String() != tid || w.Span.Parent.String() != parent || w.Span.State != "v=1" ||
			w.Method != "POST" || w.Route != "/v1/transfers" || w.Status != 201 || w.RequestID != r.header.Get("X-Request-Id") {
			t.Fatalf("the write's record: %+v", w)
		}
		if !w.Span.Wrote || !w.Span.Write.Synced || w.Span.Write.End.IsZero() || w.End.Before(w.Span.Write.End) ||
			w.Span.Write.StageStart(trace.StageQueue).Before(w.Span.Start) {
			t.Fatalf("the write's stages do not sit inside its span: %+v", w.Span)
		}
		if ratio == 1 {
			rd := got[1]
			if rd.Span.Parent.IsValid() || !rd.Span.Sampled() || rd.Status != 404 || rd.Route != "/v1/accounts/{id}" || rd.Span.Wrote {
				t.Fatalf("the read's record: %+v", rd)
			}
		}
	}
}
