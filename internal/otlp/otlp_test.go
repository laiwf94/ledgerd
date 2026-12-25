package otlp

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/laiwf94/ledgerd/internal/metrics"
	"github.com/laiwf94/ledgerd/internal/trace"
)

// collector is a fake OTLP/HTTP receiver that decodes every request it
// accepts and answers as reply says.
type collector struct {
	t     *testing.T
	srv   *httptest.Server
	mu    sync.Mutex
	reqs  []decoded
	hdrs  []http.Header
	calls atomic.Int32
	// reply answers the nth call (from 1); 200 with an empty body when nil.
	reply func(n int, w http.ResponseWriter) bool
}

// decoded is a request body as a collector reads it.
type decoded struct {
	ResourceSpans []struct {
		Resource struct {
			Attributes []jsonAttr `json:"attributes"`
		} `json:"resource"`
		ScopeSpans []struct {
			Scope struct {
				Name    string `json:"name"`
				Version string `json:"version"`
			} `json:"scope"`
			Spans []jsonSpan `json:"spans"`
		} `json:"scopeSpans"`
	} `json:"resourceSpans"`
}

type jsonAttr struct {
	Key   string `json:"key"`
	Value struct {
		StringValue *string `json:"stringValue"`
		IntValue    *string `json:"intValue"`
	} `json:"value"`
}

type jsonSpan struct {
	TraceID           string     `json:"traceId"`
	SpanID            string     `json:"spanId"`
	ParentSpanID      string     `json:"parentSpanId"`
	TraceState        string     `json:"traceState"`
	Flags             uint32     `json:"flags"`
	Name              string     `json:"name"`
	Kind              int        `json:"kind"`
	StartTimeUnixNano string     `json:"startTimeUnixNano"`
	EndTimeUnixNano   string     `json:"endTimeUnixNano"`
	Attributes        []jsonAttr `json:"attributes"`
	Status            struct {
		Code int `json:"code"`
	} `json:"status"`
}

func (d decoded) spans() []jsonSpan {
	var out []jsonSpan
	for _, rs := range d.ResourceSpans {
		for _, ss := range rs.ScopeSpans {
			out = append(out, ss.Spans...)
		}
	}
	return out
}

func newCollector(t *testing.T, reply func(n int, w http.ResponseWriter) bool) *collector {
	c := &collector{t: t, reply: reply}
	c.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := int(c.calls.Add(1))
		if r.Method != http.MethodPost || r.URL.Path != "/v1/traces" || r.Header.Get("Content-Type") != "application/json" {
			t.Errorf("export: %s %s %q", r.Method, r.URL.Path, r.Header.Get("Content-Type"))
		}
		body, _ := io.ReadAll(r.Body)
		if c.reply != nil && !c.reply(n, w) {
			return // refused: not received
		}
		var d decoded
		dec := json.NewDecoder(strings.NewReader(string(body)))
		dec.DisallowUnknownFields()
		if err := dec.Decode(&d); err != nil {
			t.Errorf("the body is not OTLP/JSON: %v\n%s", err, body)
		}
		c.mu.Lock()
		c.reqs = append(c.reqs, d)
		c.hdrs = append(c.hdrs, r.Header.Clone())
		c.mu.Unlock()
	}))
	t.Cleanup(c.srv.Close)
	return c
}

func (c *collector) received() []decoded {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]decoded(nil), c.reqs...)
}

func (c *collector) spans() []jsonSpan {
	var out []jsonSpan
	for _, d := range c.received() {
		out = append(out, d.spans()...)
	}
	return out
}

func newExporter(t *testing.T, c *collector, cfg Config) *Exporter {
	t.Helper()
	cfg.Endpoint = c.srv.URL + "/v1/traces"
	if cfg.Metrics == nil {
		cfg.Metrics = metrics.New()
	}
	if cfg.Interval == 0 {
		cfg.Interval = time.Hour // tests flush by hand
	}
	e, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = e.Close(context.Background()) })
	return e
}

func flush(t *testing.T, e *Exporter) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := e.Flush(ctx); err != nil {
		t.Fatal(err)
	}
}

// record is a finished request continuing tid under parent, sampled.
func record(tid string, write bool, status int) trace.Record {
	start := time.Unix(1798163200, 123456789)
	sp := trace.Start("00-"+tid+"-00f067aa0ba902b7-01", "vendor=1", start)
	r := trace.Record{Span: sp, Method: "POST", Route: "/v1/transfers", Status: status, RequestID: "req-1", End: start.Add(10 * time.Millisecond)}
	if write {
		r.Span.Wrote = true
		r.Span.Write = trace.Stages{Synced: true, End: start.Add(9 * time.Millisecond)}
		r.Span.Write.D = [trace.NumStages]time.Duration{2 * time.Millisecond, time.Millisecond, 4 * time.Millisecond, time.Millisecond}
	}
	return r
}

func attrs(as []jsonAttr) map[string]string {
	m := map[string]string{}
	for _, a := range as {
		switch {
		case a.Value.StringValue != nil:
			m[a.Key] = *a.Value.StringValue
		case a.Value.IntValue != nil:
			m[a.Key] = "int:" + *a.Value.IntValue
		}
	}
	return m
}

func nanos(t *testing.T, s string) int64 {
	t.Helper()
	n, err := strconv.ParseInt(s, 10, 64)
	if err != nil {
		t.Fatalf("time %q is not a decimal string", s)
	}
	return n
}

// A write's server span arrives in OTLP/JSON with its resource, scope,
// parent, flags, attributes, and a child span for each stage of the writer,
// back to back inside it.
func TestExportEncodesServerAndStageSpans(t *testing.T) {
	c := newCollector(t, nil)
	e := newExporter(t, c, Config{ServiceVersion: "1.2.3", InstanceID: "node-a",
		Header: http.Header{"Authorization": {"Bearer secret-token"}}})
	const tid = "4bf92f3577b34da6a3ce929d0e0e4736"
	w := record(tid, true, 201)
	e.Export(w)
	flush(t, e)

	reqs := c.received()
	if len(reqs) != 1 {
		t.Fatalf("%d requests, want 1", len(reqs))
	}
	if got := c.hdrs[0].Get("Authorization"); got != "Bearer secret-token" {
		t.Fatalf("header not sent: %q", got)
	}
	rs := reqs[0].ResourceSpans
	if len(rs) != 1 || len(rs[0].ScopeSpans) != 1 {
		t.Fatalf("shape: %+v", reqs[0])
	}
	res := attrs(rs[0].Resource.Attributes)
	if res["service.name"] != "ledgerd" || res["service.version"] != "1.2.3" || res["service.instance.id"] != "node-a" {
		t.Fatalf("resource: %v", res)
	}
	if sc := rs[0].ScopeSpans[0].Scope; sc.Name != ScopeName || sc.Version != "1.2.3" {
		t.Fatalf("scope: %+v", sc)
	}
	spans := reqs[0].spans()
	if len(spans) != 5 {
		t.Fatalf("%d spans, want the server span and 4 stages", len(spans))
	}
	srv := spans[0]
	if srv.TraceID != tid || srv.SpanID != w.Span.SpanID.String() || srv.ParentSpanID != "00f067aa0ba902b7" ||
		srv.TraceState != "vendor=1" || srv.Name != "POST /v1/transfers" || srv.Kind != 2 || srv.Status.Code != 0 ||
		srv.Flags != 0x301 {
		t.Fatalf("server span: %+v", srv)
	}
	if nanos(t, srv.StartTimeUnixNano) != w.Span.Start.UnixNano() || nanos(t, srv.EndTimeUnixNano) != w.End.UnixNano() {
		t.Fatalf("server span times: %s %s", srv.StartTimeUnixNano, srv.EndTimeUnixNano)
	}
	a := attrs(srv.Attributes)
	if a["http.request.method"] != "POST" || a["http.route"] != "/v1/transfers" ||
		a["http.response.status_code"] != "int:201" || a["ledgerd.request_id"] != "req-1" {
		t.Fatalf("server span attributes: %v", a)
	}
	names := []string{"ledger.queue", "ledger.apply", "ledger.fsync", "ledger.respond"}
	prevEnd := w.Span.Write.StageStart(trace.StageQueue).UnixNano()
	if prevEnd < nanos(t, srv.StartTimeUnixNano) {
		t.Fatal("the stages start before the server span")
	}
	seen := map[string]bool{srv.SpanID: true}
	for i, st := range spans[1:] {
		if st.Name != names[i] || st.Kind != 1 || st.TraceID != tid || st.ParentSpanID != srv.SpanID || len(st.SpanID) != 16 || seen[st.SpanID] {
			t.Fatalf("stage span %d: %+v", i, st)
		}
		seen[st.SpanID] = true
		start, end := nanos(t, st.StartTimeUnixNano), nanos(t, st.EndTimeUnixNano)
		if start != prevEnd || end-start != w.Span.Write.D[i].Nanoseconds() {
			t.Fatalf("%s runs %d..%d, want from %d for %v", st.Name, start, end, prevEnd, w.Span.Write.D[i])
		}
		prevEnd = end
	}
	if prevEnd != w.Span.Write.End.UnixNano() {
		t.Fatal("the stages do not end when the caller had the reply")
	}
}

// A 5xx is an error span, a 4xx is not; a root span has no parent and is
// not marked remote; a write that synced nothing has no fsync stage.
func TestExportStatusRootAndUnsynced(t *testing.T) {
	c := newCollector(t, nil)
	e := newExporter(t, c, Config{})
	fail := record("4bf92f3577b34da6a3ce929d0e0e4736", false, 503)
	notFound := record("4bf92f3577b34da6a3ce929d0e0e4737", false, 404)
	root := trace.Start("", "", time.Now())
	root.Flags = trace.FlagSampled
	rootRec := trace.Record{Span: root, Method: "GET", Route: "/v1/accounts/{id}", Status: 200, End: time.Now()}
	unsynced := record("4bf92f3577b34da6a3ce929d0e0e4738", true, 409)
	unsynced.Span.Write.Synced = false
	unsynced.Span.Write.D[trace.StageFsync] = 0
	for _, r := range []trace.Record{fail, notFound, rootRec, unsynced} {
		e.Export(r)
	}
	flush(t, e)
	spans := c.spans()
	if len(spans) != 1+1+1+4 {
		t.Fatalf("%d spans", len(spans))
	}
	if spans[0].Status.Code != 2 || attrs(spans[0].Attributes)["error.type"] != "503" {
		t.Fatalf("a 503 is not an error span: %+v", spans[0])
	}
	if spans[1].Status.Code != 0 {
		t.Fatalf("a 404 is an error span: %+v", spans[1])
	}
	if spans[2].ParentSpanID != "" || spans[2].Flags != 0x101 {
		t.Fatalf("root span: %+v", spans[2])
	}
	var stages []string
	for _, s := range spans[4:] {
		stages = append(stages, s.Name)
	}
	if strings.Join(stages, ",") != "ledger.queue,ledger.apply,ledger.respond" {
		t.Fatalf("stages of an unsynced write: %v", stages)
	}
}

// Spans go out in batches of at most MaxBatch requests, and a batch is
// sent when it is full or the interval passes.
func TestExportBatches(t *testing.T) {
	c := newCollector(t, nil)
	e := newExporter(t, c, Config{MaxBatch: 3})
	for i := range 7 {
		e.Export(record("4bf92f3577b34da6a3ce929d0e0e47"+strconv.Itoa(10+i), false, 200))
	}
	flush(t, e)
	var sizes []int
	for _, d := range c.received() {
		sizes = append(sizes, len(d.spans()))
	}
	if len(sizes) != 3 || sizes[0] != 3 || sizes[1] != 3 || sizes[2] != 1 {
		t.Fatalf("batch sizes %v, want [3 3 1]", sizes)
	}

	// Without a flush, the interval sends what waits.
	c2 := newCollector(t, nil)
	e2 := newExporter(t, c2, Config{Interval: 20 * time.Millisecond})
	e2.Export(record("4bf92f3577b34da6a3ce929d0e0e4736", false, 200))
	deadline := time.Now().Add(5 * time.Second)
	for len(c2.spans()) == 0 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if len(c2.spans()) != 1 {
		t.Fatal("the interval did not send the waiting span")
	}
}

// A retryable refusal is tried again after the backoff, or as long as
// Retry-After asks, at most MaxBackoff; the batch is delivered once.
func TestExportRetries(t *testing.T) {
	c := newCollector(t, func(n int, w http.ResponseWriter) bool {
		switch n {
		case 1:
			w.Header().Set("Retry-After", "3")
			w.WriteHeader(http.StatusTooManyRequests)
			return false
		case 2:
			w.WriteHeader(http.StatusServiceUnavailable)
			return false
		case 3:
			w.Header().Set("Retry-After", "120")
			w.WriteHeader(http.StatusBadGateway)
			return false
		}
		return true
	})
	reg := metrics.New()
	e := newExporter(t, c, Config{Metrics: reg, Backoff: 100 * time.Millisecond, MaxBackoff: 60 * time.Second, MaxAttempts: 5})
	var mu sync.Mutex
	var waits []time.Duration
	e.sleep = func(ctx context.Context, d time.Duration) bool {
		mu.Lock()
		waits = append(waits, d)
		mu.Unlock()
		return true
	}
	e.Export(record("4bf92f3577b34da6a3ce929d0e0e4736", true, 201))
	flush(t, e)
	if got := len(c.spans()); got != 5 {
		t.Fatalf("%d spans delivered, want 5", got)
	}
	mu.Lock()
	defer mu.Unlock()
	want := []time.Duration{3 * time.Second, 200 * time.Millisecond, 60 * time.Second}
	if len(waits) != 3 || waits[0] != want[0] || waits[1] != want[1] || waits[2] != want[2] {
		t.Fatalf("waits %v, want %v", waits, want)
	}
	if e.mExported.Value() != 5 || e.mBatches.Value() != 1 || e.mExportFailures.Value() != 3 || e.mDropFailed.Value() != 0 {
		t.Fatalf("exported %d, batches %d, failures %d, dropped %d", e.mExported.Value(), e.mBatches.Value(),
			e.mExportFailures.Value(), e.mDropFailed.Value())
	}
}

// A permanent refusal is not retried, and retries stop after MaxAttempts;
// either way the spans are dropped and counted.
func TestExportGivesUp(t *testing.T) {
	c := newCollector(t, func(n int, w http.ResponseWriter) bool {
		w.WriteHeader(http.StatusBadRequest)
		_, _ = w.Write([]byte(`{"code":3,"message":"bad span"}`))
		return false
	})
	e := newExporter(t, c, Config{})
	e.Export(record("4bf92f3577b34da6a3ce929d0e0e4736", false, 200))
	flush(t, e)
	if c.calls.Load() != 1 || e.mDropFailed.Value() != 1 || e.mExported.Value() != 0 {
		t.Fatalf("400: %d calls, %d dropped", c.calls.Load(), e.mDropFailed.Value())
	}

	c2 := newCollector(t, func(n int, w http.ResponseWriter) bool {
		w.WriteHeader(http.StatusServiceUnavailable)
		return false
	})
	e2 := newExporter(t, c2, Config{MaxAttempts: 3, Backoff: time.Millisecond})
	e2.Export(record("4bf92f3577b34da6a3ce929d0e0e4736", true, 201))
	flush(t, e2)
	if c2.calls.Load() != 3 || e2.mDropFailed.Value() != 5 || e2.mExportFailures.Value() != 3 {
		t.Fatalf("503: %d calls, %d dropped, %d failures", c2.calls.Load(), e2.mDropFailed.Value(), e2.mExportFailures.Value())
	}
}

// Spans the collector reports rejected in a partial success are counted
// as dropped, the rest as exported.
func TestExportPartialSuccess(t *testing.T) {
	c := newCollector(t, func(n int, w http.ResponseWriter) bool {
		_, _ = w.Write([]byte(`{"partialSuccess":{"rejectedSpans":"2","errorMessage":"too old"}}`))
		return true
	})
	e := newExporter(t, c, Config{})
	e.Export(record("4bf92f3577b34da6a3ce929d0e0e4736", true, 201))
	flush(t, e)
	if e.mExported.Value() != 3 || e.mDropRejected.Value() != 2 {
		t.Fatalf("exported %d, rejected %d", e.mExported.Value(), e.mDropRejected.Value())
	}
}

// A collector that hangs never slows Export: spans beyond the queue are
// dropped and counted, and Close gives up when its context ends.
func TestExportNeverBlocks(t *testing.T) {
	release := make(chan struct{})
	c := newCollector(t, func(n int, w http.ResponseWriter) bool {
		<-release
		return true
	})
	defer close(release)
	e, err := New(Config{Endpoint: c.srv.URL + "/v1/traces", QueueSize: 8, MaxBatch: 1, Interval: time.Hour, Metrics: metrics.New()})
	if err != nil {
		t.Fatal(err)
	}
	start := time.Now()
	const n = 10000
	for range n {
		e.Export(record("4bf92f3577b34da6a3ce929d0e0e4736", false, 200))
	}
	if d := time.Since(start); d > 2*time.Second {
		t.Fatalf("%d exports took %v with the collector hung", n, d)
	}
	if dropped := e.mDropQueue.Value(); dropped < n-8-2 {
		t.Fatalf("only %d of %d spans dropped with a queue of 8", dropped, n)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	start = time.Now()
	if err := e.Close(ctx); err == nil {
		t.Fatal("Close returned nil with the collector hung")
	}
	if d := time.Since(start); d > 5*time.Second {
		t.Fatalf("Close took %v after its context ended", d)
	}
	if e.mExported.Value() != 0 || e.mDropFailed.Value() == 0 {
		t.Fatalf("exported %d, failed %d", e.mExported.Value(), e.mDropFailed.Value())
	}
	e.Export(record("4bf92f3577b34da6a3ce929d0e0e4736", false, 200)) // after Close: dropped, no panic
}

// Close sends what is queued before it returns.
func TestCloseSendsQueued(t *testing.T) {
	c := newCollector(t, nil)
	e, err := New(Config{Endpoint: c.srv.URL + "/v1/traces", Interval: time.Hour})
	if err != nil {
		t.Fatal(err)
	}
	for range 5 {
		e.Export(record("4bf92f3577b34da6a3ce929d0e0e4736", false, 200))
	}
	if err := e.Close(context.Background()); err != nil {
		t.Fatal(err)
	}
	if got := len(c.spans()); got != 5 {
		t.Fatalf("%d spans delivered at Close, want 5", got)
	}
	if err := e.Flush(context.Background()); err == nil {
		t.Fatal("Flush after Close succeeded")
	}
}

func TestNewRefusesBadEndpoints(t *testing.T) {
	for _, u := range []string{"", "collector:4318", "ftp://c/v1/traces", "http:///v1/traces", "http://user:pw@c/v1/traces", "http://c\x7f/"} {
		if _, err := New(Config{Endpoint: u}); err == nil {
			t.Errorf("endpoint %q accepted", u)
		}
	}
}

func TestParseRetryAfter(t *testing.T) {
	now := time.Date(2026, 12, 25, 12, 0, 0, 0, time.UTC)
	for h, want := range map[string]time.Duration{
		"": 0, "0": 0, "-3": 0, "7": 7 * time.Second, " 2 ": 2 * time.Second, "soon": 0,
		"Fri, 25 Dec 2026 12:00:30 GMT": 30 * time.Second,
		"Fri, 25 Dec 2026 11:59:00 GMT": 0, // passed
		"99999999":                      24 * time.Hour,
	} {
		if got := parseRetryAfter(h, now); got != want {
			t.Errorf("Retry-After %q: %v, want %v", h, got, want)
		}
	}
}

// BenchmarkExport is what a sampled request pays to hand its span over.
func BenchmarkExport(b *testing.B) {
	e, err := New(Config{Endpoint: "http://127.0.0.1:1/v1/traces", QueueSize: 1 << 20, Interval: time.Hour, MaxAttempts: 1})
	if err != nil {
		b.Fatal(err)
	}
	defer func() { _ = e.Close(context.Background()) }()
	r := record("4bf92f3577b34da6a3ce929d0e0e4736", true, 201)
	b.ReportAllocs()
	for b.Loop() {
		e.Export(r)
	}
}

// BenchmarkEncode is the exporter's cost per request, off the request's
// goroutine: a batch of 512 writes, each a server span and four stages.
func BenchmarkEncode(b *testing.B) {
	e, err := New(Config{Endpoint: "http://127.0.0.1:1/v1/traces", Interval: time.Hour})
	if err != nil {
		b.Fatal(err)
	}
	defer func() { _ = e.Close(context.Background()) }()
	recs := make([]trace.Record, 512)
	for i := range recs {
		recs[i] = record("4bf92f3577b34da6a3ce929d0e0e4736", true, 201)
	}
	b.ReportAllocs()
	var size int
	for b.Loop() {
		body, _, err := e.encode(recs)
		if err != nil {
			b.Fatal(err)
		}
		size = len(body)
	}
	b.ReportMetric(float64(size)/512, "bytes/request")
	b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N)/512, "ns/request")
}
