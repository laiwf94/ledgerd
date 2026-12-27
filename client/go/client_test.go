package ledgerd

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"
)

// fake is a scripted server: each request gets the next answer.
type fake struct {
	t       *testing.T
	mu      sync.Mutex
	answers []func(w http.ResponseWriter, r *http.Request)
	reqs    []*http.Request
	bodies  []string
}

func (f *fake) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	b, _ := io.ReadAll(r.Body)
	f.mu.Lock()
	n := len(f.reqs)
	f.reqs = append(f.reqs, r)
	f.bodies = append(f.bodies, string(b))
	var a func(w http.ResponseWriter, r *http.Request)
	if n < len(f.answers) {
		a = f.answers[n]
	}
	f.mu.Unlock()
	if a == nil {
		f.t.Errorf("request %d (%s %s) was not expected", n+1, r.Method, r.URL)
		http.Error(w, "unexpected", http.StatusTeapot)
		return
	}
	a(w, r)
}

func (f *fake) count() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.reqs)
}

func apiErr(status int, code string, headers ...string) func(http.ResponseWriter, *http.Request) {
	return func(w http.ResponseWriter, r *http.Request) {
		for i := 0; i+1 < len(headers); i += 2 {
			w.Header().Set(headers[i], headers[i+1])
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(status)
		fmt.Fprintf(w, `{"error":{"code":%q,"message":"m","request_id":"req-1"}}`, code)
	}
}

func ok(body string, headers ...string) func(http.ResponseWriter, *http.Request) {
	return func(w http.ResponseWriter, r *http.Request) {
		for i := 0; i+1 < len(headers); i += 2 {
			w.Header().Set(headers[i], headers[i+1])
		}
		w.Header().Set("Content-Type", "application/json")
		io.WriteString(w, body)
	}
}

// hangUp cuts the connection without an answer.
func hangUp(w http.ResponseWriter, r *http.Request) {
	conn, _, err := http.NewResponseController(w).Hijack()
	if err == nil {
		conn.Close()
	}
}

const transferJSON = `{"id":"tr_1","state":"posted","currency":"USD","postings":[],"created_at":"2030-03-01T09:00:00Z","entries":[]}`

// newFake returns a client of a scripted server whose waits are recorded
// instead of slept.
func newFake(t *testing.T, answers ...func(http.ResponseWriter, *http.Request)) (*fake, *Client, *[]time.Duration) {
	t.Helper()
	f := &fake{t: t, answers: answers}
	srv := httptest.NewServer(f)
	t.Cleanup(srv.Close)
	c, err := New(srv.URL+"/", WithToken("tok"), WithHTTPClient(&http.Client{Transport: &http.Transport{DisableKeepAlives: true}}))
	if err != nil {
		t.Fatal(err)
	}
	var waits []time.Duration
	c.sleep = func(ctx context.Context, d time.Duration) error {
		waits = append(waits, d)
		return ctx.Err()
	}
	return f, c, &waits
}

func TestNewChecksTheURL(t *testing.T) {
	for _, u := range []string{"", "localhost:8080", "ftp://h", "http://", "http://h?x=1", "http://h#f", "http://h:bad"} {
		if _, err := New(u); err == nil {
			t.Errorf("New(%q) accepted", u)
		}
	}
	c, err := New("https://ledger.example.test/prefix/", WithRetry(RetryPolicy{}), WithHTTPClient(nil))
	if err != nil {
		t.Fatal(err)
	}
	if c.base != "https://ledger.example.test/prefix" || c.retry.MaxAttempts != 1 || c.hc != http.DefaultClient {
		t.Fatalf("client %+v", c)
	}
}

// A keyed write is sent with one generated key on every attempt and
// retried after a lost answer, a 503 and a 500.
func TestKeyedWriteRetriesWithOneKey(t *testing.T) {
	f, c, waits := newFake(t, hangUp, apiErr(503, CodeUnavailable), apiErr(500, CodeInternal),
		ok(transferJSON, "Ledger-Seq", "42", "Idempotent-Replayed", "true", "X-Request-Id", "req-9"))
	var info ResponseInfo
	tr, err := c.CreateTransfer(context.Background(), Move("USD", "a", "b", 5), WithResponseInfo(&info))
	if err != nil {
		t.Fatal(err)
	}
	if tr.ID != "tr_1" || f.count() != 4 || len(*waits) != 3 {
		t.Fatalf("transfer %+v after %d requests and waits %v", tr, f.count(), *waits)
	}
	key := f.reqs[0].Header.Get("Idempotency-Key")
	if len(key) != 32 {
		t.Fatalf("generated key %q", key)
	}
	for i, r := range f.reqs {
		if r.Header.Get("Idempotency-Key") != key || r.Header.Get("Authorization") != "Bearer tok" ||
			r.Header.Get("Content-Type") != "application/json" || r.Header.Get("User-Agent") != UserAgent || r.URL.Path != "/v1/transfers" {
			t.Fatalf("attempt %d: %s %v", i+1, r.URL, r.Header)
		}
		if f.bodies[i] != f.bodies[0] {
			t.Fatalf("attempt %d sent %s, the first %s", i+1, f.bodies[i], f.bodies[0])
		}
	}
	want := ResponseInfo{Status: 200, RequestID: "req-9", LedgerSeq: 42, Replayed: true, Attempts: 4, IdempotencyKey: key}
	if info != want {
		t.Fatalf("info %+v, want %+v", info, want)
	}
	if c.LastSeq() != 42 {
		t.Fatalf("last seq %d", c.LastSeq())
	}
	// Each wait is drawn from half to all of the doubling delay.
	for i, w := range *waits {
		d := min(DefaultRetry.BaseDelay<<i, DefaultRetry.MaxDelay)
		if w < d/2 || w > d {
			t.Errorf("wait %d is %v, want within [%v, %v]", i+1, w, d/2, d)
		}
	}
}

func TestCallerKeyAndNoAutomaticKeys(t *testing.T) {
	f, c, _ := newFake(t, ok(transferJSON), hangUp)
	if _, err := c.CreateTransfer(context.Background(), Move("USD", "a", "b", 5), WithIdempotencyKey("order-7")); err != nil {
		t.Fatal(err)
	}
	if got := f.reqs[0].Header.Get("Idempotency-Key"); got != "order-7" {
		t.Fatalf("key %q", got)
	}
	// Without a key a write whose answer is lost is not sent again.
	WithIdempotencyKeys(nil)(c)
	_, err := c.CreateTransfer(context.Background(), Move("USD", "a", "b", 5))
	if err == nil || f.count() != 2 || f.reqs[1].Header.Get("Idempotency-Key") != "" {
		t.Fatalf("unkeyed write: %v after %d requests", err, f.count())
	}
}

// Writes that take no key are retried only when they cannot have run.
func TestUnkeyedWriteRetries(t *testing.T) {
	backup := `{"name":"b","path":"p","duration_ms":1,"manifest":{"format":"f","started_at":"2030-03-01T09:00:00Z","finished_at":"2030-03-01T09:00:00Z","snapshot":null,"first_record":1,"last_record":2,"segments":[],"epoch":0,"bytes":3}}`
	for _, tc := range []struct {
		name     string
		answers  []func(http.ResponseWriter, *http.Request)
		requests int
		code     string
	}{
		{"rate limited", []func(http.ResponseWriter, *http.Request){apiErr(429, CodeRateLimited, "Retry-After", "1"), ok(backup)}, 2, ""},
		{"busy with Retry-After", []func(http.ResponseWriter, *http.Request){apiErr(429, CodeResourceExhausted, "Retry-After", "1"), ok(backup)}, 2, ""},
		{"exhausted without Retry-After", []func(http.ResponseWriter, *http.Request){apiErr(429, CodeResourceExhausted)}, 1, CodeResourceExhausted},
		{"unavailable", []func(http.ResponseWriter, *http.Request){apiErr(503, CodeUnavailable)}, 1, CodeUnavailable},
		{"internal", []func(http.ResponseWriter, *http.Request){apiErr(500, CodeInternal)}, 1, CodeInternal},
		{"timed out", []func(http.ResponseWriter, *http.Request){apiErr(504, CodeDeadlineExceeded)}, 1, CodeDeadlineExceeded},
		{"answer lost", []func(http.ResponseWriter, *http.Request){hangUp}, 1, ""},
		{"in progress", []func(http.ResponseWriter, *http.Request){apiErr(409, CodeBackupInProgress)}, 1, CodeBackupInProgress},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f, c, _ := newFake(t, tc.answers...)
			_, err := c.Backup(context.Background(), "b")
			if f.count() != tc.requests || ErrorCode(err) != tc.code || (tc.requests == 1) == (err == nil) {
				t.Fatalf("%d requests, error %v", f.count(), err)
			}
			if f.reqs[0].Header.Get("Idempotency-Key") != "" {
				t.Fatal("a backup was sent with an idempotency key")
			}
		})
	}
}

// failDial makes the first n connections fail before they are made.
type failDial struct {
	n    int
	next http.RoundTripper
}

func (d *failDial) RoundTrip(r *http.Request) (*http.Response, error) {
	if d.n > 0 {
		d.n--
		return nil, &net.OpError{Op: "dial", Net: "tcp", Err: errors.New("connection refused")}
	}
	return d.next.RoundTrip(r)
}

func TestRefusedConnectionIsRetriedForAnyWrite(t *testing.T) {
	f, c, waits := newFake(t, ok(`{"role":"leader","epoch":2,"seq":9}`))
	c.hc = &http.Client{Transport: &failDial{n: 2, next: http.DefaultTransport}}
	p, err := c.Promote(context.Background())
	if err != nil || p.Epoch != 2 || f.count() != 1 || len(*waits) != 2 {
		t.Fatalf("promotion %+v, %v, %d requests, waits %v", p, err, f.count(), *waits)
	}
}

func TestReadsRetryLaggingAndHonourRetryAfter(t *testing.T) {
	f, c, waits := newFake(t, apiErr(503, CodeLagging, "Retry-After", "1"), apiErr(429, CodeRateLimited, "Retry-After", "3"),
		ok(`{"id":"alice","currency":"USD","exponent":2,"normal_balance":"credit","non_negative":false,"non_positive":false,"created_at":"2030-03-01T09:00:00Z","version":1,"balance":{"debits_posted":0,"credits_posted":0,"debits_pending":0,"credits_pending":0,"posted":0,"pending":0,"available":0},"status":"open","limits":{"overdraft":0,"credit":null},"as_of_seq":3}`))
	a, err := c.GetAccount(context.Background(), "alice/x", WithMinSeq(7))
	if err != nil {
		t.Fatal(err)
	}
	if a.ID != "alice" || a.Limits.Overdraft == nil || *a.Limits.Overdraft != 0 || a.Limits.Credit != nil {
		t.Fatalf("account %+v", a)
	}
	if (*waits)[0] < time.Second || (*waits)[1] < 3*time.Second {
		t.Fatalf("waits %v, want at least the Retry-After of 1s and 3s", *waits)
	}
	for _, r := range f.reqs {
		if r.URL.EscapedPath() != "/v1/accounts/alice%2Fx" || r.URL.Query().Get("min_seq") != "7" || r.Header.Get("Idempotency-Key") != "" {
			t.Fatalf("read %s %v", r.URL, r.Header)
		}
	}
}

func TestRetriesStopAtTheDeadlineAndTheBudget(t *testing.T) {
	// A Retry-After past the deadline ends the call at once.
	f, c, waits := newFake(t, apiErr(429, CodeRateLimited, "Retry-After", "5"))
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	_, err := c.GetTransfer(ctx, "tr_1")
	var e *Error
	if !errors.As(err, &e) || e.Code != CodeRateLimited || e.RetryAfter != 5*time.Second || e.RequestID != "req-1" || f.count() != 1 || len(*waits) != 0 {
		t.Fatalf("error %v (%+v), %d requests, waits %v", err, e, f.count(), *waits)
	}
	// MaxAttempts bounds the attempts.
	f, c, _ = newFake(t, apiErr(500, CodeInternal), apiErr(500, CodeInternal), apiErr(500, CodeInternal))
	WithRetry(RetryPolicy{MaxAttempts: 3, BaseDelay: time.Millisecond, MaxDelay: time.Millisecond})(c)
	if _, err := c.GetTransfer(context.Background(), "tr_1"); !IsCode(err, CodeInternal) || f.count() != 3 {
		t.Fatalf("%v after %d requests", err, f.count())
	}
	// A canceled context ends the wait and the call.
	f, c, _ = newFake(t, apiErr(503, CodeUnavailable), apiErr(503, CodeUnavailable))
	ctx, cancel = context.WithCancel(context.Background())
	c.sleep = func(ctx context.Context, d time.Duration) error { cancel(); return sleepCtx(ctx, d) }
	if _, err := c.GetTransfer(ctx, "tr_1"); !IsCode(err, CodeUnavailable) || f.count() != 1 {
		t.Fatalf("%v after %d requests", err, f.count())
	}
}

func TestDefaultTimeout(t *testing.T) {
	block := make(chan struct{})
	defer close(block)
	_, c, _ := newFake(t, func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-block:
		case <-r.Context().Done():
		}
	})
	WithTimeout(50 * time.Millisecond)(c)
	WithRetry(RetryPolicy{MaxAttempts: 1})(c)
	start := time.Now()
	_, err := c.GetTransfer(context.Background(), "tr_1")
	if !errors.Is(err, context.DeadlineExceeded) || time.Since(start) > 5*time.Second {
		t.Fatalf("%v after %v", err, time.Since(start))
	}
}

// Stored errors, wrong requests and misdirected ones are final.
func TestFinalErrors(t *testing.T) {
	for _, a := range []func(http.ResponseWriter, *http.Request){
		apiErr(500, CodeInternal, "Idempotent-Replayed", "true"),
		apiErr(422, CodeLimitExceeded),
		apiErr(421, CodeFenced),
		apiErr(409, CodeAlreadyExists),
		apiErr(401, CodeUnauthenticated),
	} {
		f, c, _ := newFake(t, a)
		_, err := c.CreateTransfer(context.Background(), Move("USD", "a", "b", 1))
		var e *Error
		if !errors.As(err, &e) || f.count() != 1 {
			t.Fatalf("%v after %d requests", err, f.count())
		}
		if e.Replayed != (e.Code == CodeInternal) || !strings.Contains(e.Error(), e.Code) {
			t.Fatalf("error %+v", e)
		}
	}
	// The first request with the key still running is waited for.
	f, c, _ := newFake(t, apiErr(409, CodeIdempotencyInProg), ok(transferJSON))
	if _, err := c.CreateTransfer(context.Background(), Move("USD", "a", "b", 1)); err != nil || f.count() != 2 {
		t.Fatalf("%v after %d requests", err, f.count())
	}
}

func TestErrorBodies(t *testing.T) {
	f, c, _ := newFake(t,
		func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(404)
			io.WriteString(w, `{"error":{"code":"not_found","message":"no account nobody","request_id":"r","item":1},"results":[{"status":"not_applied"},{"status":"failed","error":{"code":"not_found","message":"no account nobody","item":1}}]}`)
		},
		func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("X-Request-Id", "edge-1")
			w.WriteHeader(502)
			io.WriteString(w, "<html>bad gateway</html>"+strings.Repeat(" ", 300)+"tail")
		},
		func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(502) },
		func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(503)
			io.WriteString(w, `{"error":{"code":"lagging","message":"behind","request_id":"r","seq":5,"min_seq":9,"lag_records":4}}`)
		},
	)
	WithRetry(RetryPolicy{MaxAttempts: 1})(c)
	_, err := c.CreateTransferBatch(context.Background(), []TransferRequest{Move("USD", "a", "b", 1), Move("USD", "a", "nobody", 1)})
	var e *Error
	if !errors.As(err, &e) || e.Status != 404 || e.Code != CodeNotFound || e.Item == nil || *e.Item != 1 || len(e.Results) != 2 || e.Results[1].Error.Code != CodeNotFound {
		t.Fatalf("batch error %v %+v", err, e)
	}
	_, err = c.GetTransfer(context.Background(), "x")
	if !errors.As(err, &e) || e.Code != "" || e.Status != 502 || e.RequestID != "edge-1" || !strings.HasPrefix(e.Message, "<html>") || len(e.Message) > 200 || !strings.Contains(e.Error(), "HTTP 502") {
		t.Fatalf("proxy error %v %+v", err, e)
	}
	_, err = c.GetTransfer(context.Background(), "x")
	if !errors.As(err, &e) || e.Message != "Bad Gateway" {
		t.Fatalf("empty proxy error %v", err)
	}
	_, err = c.GetTransfer(context.Background(), "x")
	if !errors.As(err, &e) || e.Seq != 5 || e.MinSeq != 9 || e.LagRecords != 4 {
		t.Fatalf("lagging error %+v", e)
	}
	if ErrorCode(errors.New("x")) != "" || f.count() != 4 {
		t.Fatal("ErrorCode of a plain error")
	}
	// An answer that does not decode is an error, not a zero value.
	_, c2, _ := newFake(t, ok(`{"id":`))
	if tr, err := c2.GetTransfer(context.Background(), "x"); err == nil || tr != nil {
		t.Fatalf("undecodable answer: %+v, %v", tr, err)
	}
}

func TestReadYourWrites(t *testing.T) {
	f, c, _ := newFake(t, ok(transferJSON, "Ledger-Seq", "17"), ok(transferJSON, "Ledger-Seq", "12"), ok(transferJSON), ok(transferJSON), ok(`{"status":"ok"}`))
	WithReadYourWrites()(c)
	ctx := context.Background()
	if _, err := c.GetTransfer(ctx, "tr_1"); err != nil { // nothing seen yet: no min_seq
		t.Fatal(err)
	}
	if _, err := c.CreateTransfer(ctx, Move("USD", "a", "b", 1)); err != nil { // an older position does not lower it
		t.Fatal(err)
	}
	if _, err := c.GetTransfer(ctx, "tr_1"); err != nil {
		t.Fatal(err)
	}
	if _, err := c.GetTransfer(ctx, "tr_1", WithMinSeq(3)); err != nil {
		t.Fatal(err)
	}
	if _, err := c.Health(ctx); err != nil {
		t.Fatal(err)
	}
	got := []string{}
	for _, r := range f.reqs {
		got = append(got, r.URL.Query().Get("min_seq"))
	}
	if strings.Join(got, ",") != ",,17,3," || c.LastSeq() != 17 {
		t.Fatalf("min_seq sent %q, last seq %d", got, c.LastSeq())
	}
	if f.reqs[1].URL.Query().Has("min_seq") {
		t.Fatal("a write carried min_seq")
	}
}

func TestQueryParameters(t *testing.T) {
	page := `{"accounts":[],"has_more":false,"as_of_seq":0}`
	f, c, _ := newFake(t, ok(page), ok(`{"transfers":[],"has_more":false,"as_of_seq":0}`),
		ok(`{"entries":[],"has_more":false,"next_after_seq":0,"head_seq":0}`), ok(`{"alerts":[],"has_more":false,"next_after_seq":0,"head_seq":0}`),
		ok(`{"reconciliations":null,"has_more":false,"next_after":0}`), ok(`{"as_of":"2030-03-20","open_breaks":0,"buckets":[]}`),
		ok(`{"account":"a","lines":[],"has_more":false}`), ok(`{"monitors":[],"alert_head_seq":0}`))
	ctx := context.Background()
	c.ListAccounts(ctx, ListAccountsParams{Currency: "USD", Prefix: "t1:", Metadata: map[string]string{"desk": "ops"}, Limit: 5, Cursor: "cur"})
	c.ListTransfers(ctx, ListTransfersParams{Account: "a", State: "pending", Currency: "EUR", Reference: "r", Order: "desc", Limit: 2, Cursor: "c"})
	c.ListEntries(ctx, EntryFilter{AfterSeq: 4, Account: "a", Kinds: []string{"posted", "reversal"}, Currency: "USD", Alerts: "only", AlertMonitor: "m", AlertAccount: "b"}, 9)
	c.ListAlerts(ctx, ListAlertsParams{AfterSeq: 2, Monitor: "m", Account: "a", Limit: 3})
	c.ListReconciliations(ctx, ListReconciliationsParams{Account: "a", After: 6, Limit: 1})
	c.BreakAging(ctx, "a", "2030-03-20")
	c.Statement(ctx, "a", StatementParams{AfterSeq: 8, Limit: 4})
	c.ListMonitors(ctx, "")
	want := []string{
		"/v1/accounts?currency=USD&cursor=cur&limit=5&metadata%5Bdesk%5D=ops&prefix=t1%3A",
		"/v1/transfers?account=a&currency=EUR&cursor=c&limit=2&order=desc&reference=r&state=pending",
		"/v1/entries?account=a&after_seq=4&alert_account=b&alert_monitor=m&alerts=only&currency=USD&kind=posted%2Creversal&limit=9",
		"/v1/balance-alerts?account=a&after_seq=2&limit=3&monitor=m",
		"/v1/reconciliations?account=a&after=6&limit=1",
		"/v1/reconciliations/breaks/aging?account=a&as_of=2030-03-20",
		"/v1/accounts/a/statement?after_seq=8&limit=4",
		"/v1/balance-monitors",
	}
	for i, r := range f.reqs {
		if r.URL.String() != want[i] {
			t.Errorf("request %d: %s, want %s", i+1, r.URL, want[i])
		}
	}
}

// The stream reconnects with Last-Event-ID after a dropped connection,
// passing every event once and in order.
func TestStreamReconnects(t *testing.T) {
	sse := func(body string) func(http.ResponseWriter, *http.Request) {
		return func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "text/event-stream")
			io.WriteString(w, body)
		}
	}
	entry := func(seq int) string {
		return fmt.Sprintf("id: %d\nevent: entry\ndata: {\"seq\":%d,\"time\":\"2030-03-01T09:00:00Z\",\"kind\":\"posted\",\"transfer_id\":\"t\",\"currency\":\"USD\",\"lines\":[]}\n\n", seq, seq)
	}
	f, c, waits := newFake(t,
		sse("retry: 2000\n\n"+entry(3)+entry(5)),
		apiErr(503, CodeUnavailable), // the server restarting: retried within the reconnect
		sse(": comment\n\nevent: heartbeat\nid: 9\ndata: {\"head_seq\":11}\n\n"+entry(12)),
		sse(""), // ends before any event
		sse(entry(13)+entry(14)),
	)
	var got []string
	err := c.StreamEntries(context.Background(), EntryFilter{Account: "a", AfterSeq: 2}, func(ev StreamEvent) error {
		if ev.Entry != nil {
			got = append(got, fmt.Sprint(ev.Entry.Seq))
		} else {
			got = append(got, fmt.Sprintf("hb%d/%d", ev.Seq, ev.HeadSeq))
		}
		if ev.Seq == 14 {
			return ErrStopStream
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if strings.Join(got, " ") != "3 5 hb9/11 12 13 14" {
		t.Fatalf("events %v", got)
	}
	lastIDs := []string{}
	for _, r := range f.reqs {
		lastIDs = append(lastIDs, r.Header.Get("Last-Event-ID"))
		if r.URL.Query().Get("after_seq") != "2" || r.URL.Query().Get("account") != "a" || r.Header.Get("Accept") != "text/event-stream" {
			t.Fatalf("stream request %s %v", r.URL, r.Header)
		}
	}
	if strings.Join(lastIDs, ",") != ",5,5,12,12" {
		t.Fatalf("Last-Event-ID sent %v", lastIDs)
	}
	if len(*waits) != 4 { // three reconnects and one retry of the 503
		t.Fatalf("waits %v", *waits)
	}

	// A callback's error ends the stream with it; a refusal ends it too.
	boom := errors.New("boom")
	_, c, _ = newFake(t, sse(entry(1)))
	if err := c.StreamEntries(context.Background(), EntryFilter{}, func(StreamEvent) error { return boom }); !errors.Is(err, boom) {
		t.Fatalf("callback error: %v", err)
	}
	_, c, _ = newFake(t, apiErr(403, CodePermissionDenied))
	if err := c.StreamEntries(context.Background(), EntryFilter{}, func(StreamEvent) error { return nil }); !IsCode(err, CodePermissionDenied) {
		t.Fatalf("refused stream: %v", err)
	}
	_, c, _ = newFake(t, sse("event: entry\ndata: {}\n\n"))
	if err := c.StreamEntries(context.Background(), EntryFilter{}, func(StreamEvent) error { return nil }); err == nil || !strings.Contains(err.Error(), "ID") {
		t.Fatalf("event without an ID: %v", err)
	}
}

func TestParseEvent(t *testing.T) {
	for _, tc := range []struct{ id, event, data string }{
		{"x", "entry", "{}"}, {"1", "entry", "{"}, {"1", "heartbeat", "["}, {"1", "other", "{}"},
	} {
		if _, err := parseEvent(tc.id, tc.event, tc.data); err == nil {
			t.Errorf("parseEvent(%q, %q, %q) accepted", tc.id, tc.event, tc.data)
		}
	}
}

func TestBackoffIsCapped(t *testing.T) {
	c := &Client{retry: RetryPolicy{BaseDelay: 10 * time.Millisecond, MaxDelay: 80 * time.Millisecond}}
	for n := 1; n <= 64; n++ {
		d := min(10*time.Millisecond<<min(n-1, 10), 80*time.Millisecond)
		for range 20 {
			if w := c.backoff(n); w < d/2 || w > d {
				t.Fatalf("backoff(%d) = %v, want within [%v, %v]", n, w, d/2, d)
			}
		}
	}
	if (&Client{}).backoff(3) != 0 {
		t.Fatal("a zero policy waits")
	}
}

func TestIteratorsStopAndFail(t *testing.T) {
	acct := `{"id":"%s","currency":"USD","exponent":2,"normal_balance":"debit","non_negative":false,"non_positive":false,"created_at":"2030-03-01T09:00:00Z","version":0,"balance":{"debits_posted":0,"credits_posted":0,"debits_pending":0,"credits_pending":0,"posted":0,"pending":0,"available":0},"status":"open","limits":{"overdraft":null,"credit":null},"as_of_seq":0}`
	page := `{"accounts":[` + fmt.Sprintf(acct, "a") + `,` + fmt.Sprintf(acct, "b") + `],"has_more":true,"next_cursor":"c2","as_of_seq":0}`
	f, c, _ := newFake(t, ok(page), ok(page), apiErr(400, CodeInvalidArgument), ok(`{"transfers":[`+transferJSON+`],"has_more":true,"next_cursor":"n","as_of_seq":0}`), apiErr(404, CodeNotFound))
	WithUserAgent("probe/2")(c)
	ctx := context.Background()
	var ids []string
	for a, err := range c.AllAccounts(ctx, ListAccountsParams{}) {
		if err != nil {
			t.Fatal(err)
		}
		ids = append(ids, a.ID)
		break
	}
	var errs []error
	for a, err := range c.AllAccounts(ctx, ListAccountsParams{Limit: 2}) {
		if err != nil {
			errs = append(errs, err)
			continue
		}
		ids = append(ids, a.ID)
	}
	if strings.Join(ids, "") != "aab" || len(errs) != 1 || !IsCode(errs[0], CodeInvalidArgument) {
		t.Fatalf("accounts %v, errors %v", ids, errs)
	}
	if f.reqs[2].URL.Query().Get("cursor") != "c2" || f.reqs[0].Header.Get("User-Agent") != "probe/2" {
		t.Fatalf("page request %s %v", f.reqs[2].URL, f.reqs[0].Header)
	}
	errs = nil
	n := 0
	for _, err := range c.AllTransfers(ctx, ListTransfersParams{}) {
		if err != nil {
			errs = append(errs, err)
		} else {
			n++
		}
	}
	if n != 1 || len(errs) != 1 || !IsCode(errs[0], CodeNotFound) {
		t.Fatalf("%d transfers, errors %v", n, errs)
	}
}
