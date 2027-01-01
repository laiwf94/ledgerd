package ledgerd

import (
	"bufio"
	"context"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/laiwf94/ledgerd/internal/api"
	"github.com/laiwf94/ledgerd/internal/ledger"
	"github.com/laiwf94/ledgerd/internal/metrics"
)

// The contract tests run the client against a real server: the API and a
// ledger on disk, over HTTP. The client decodes strictly, so a field the
// server sends that a client type lacks fails the test.

const testKey = "client-test-key-0123456789"

// specOp is an operation of api/openapi.yaml.
type specOp struct {
	id, method, path string
	keyed            bool // it declares the Idempotency-Key header
	segs             []string
}

// readSpec reads the operations of api/openapi.yaml: their method, path,
// ID and whether they take an Idempotency-Key.
func readSpec(t *testing.T) []*specOp {
	t.Helper()
	f, err := os.Open("../../api/openapi.yaml")
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	pathRe := regexp.MustCompile(`^  (/\S*):$`)
	methodRe := regexp.MustCompile(`^    (get|post|put|patch|delete):$`)
	var ops []*specOp
	var path string
	var op *specOp
	sc := bufio.NewScanner(f)
	for sc.Scan() {
		ln := sc.Text()
		if ln == "components:" {
			break
		}
		if m := pathRe.FindStringSubmatch(ln); m != nil {
			path, op = m[1], nil
			continue
		}
		if m := methodRe.FindStringSubmatch(ln); m != nil {
			op = &specOp{method: strings.ToUpper(m[1]), path: path, segs: strings.Split(path, "/")}
			ops = append(ops, op)
			continue
		}
		if op == nil {
			continue
		}
		if id, ok := strings.CutPrefix(strings.TrimSpace(ln), "operationId: "); ok {
			op.id = id
		}
		if strings.Contains(ln, `"#/components/parameters/IdempotencyKey"`) {
			op.keyed = true
		}
	}
	if len(ops) < 40 {
		t.Fatalf("read %d operations from the spec", len(ops))
	}
	return ops
}

// match finds the operation a request is for: the one whose path matches
// with the most literal segments.
func match(ops []*specOp, method, path string) *specOp {
	segs := strings.Split(path, "/")
	var best *specOp
	bestLit := -1
	for _, op := range ops {
		if op.method != method || len(op.segs) != len(segs) {
			continue
		}
		lit, ok := 0, true
		for i, s := range op.segs {
			if strings.HasPrefix(s, "{") {
				continue
			}
			if s != segs[i] {
				ok = false
				break
			}
			lit++
		}
		if ok && lit > bestLit {
			best, bestLit = op, lit
		}
	}
	return best
}

// proxy stands in front of the server. It notes which operation every
// request is for and whether it carried an Idempotency-Key, and while drop
// is set it lets the first request of each write key and each read URL
// reach the server and then cuts the connection without an answer, as a
// network failure after the server acted would.
type proxy struct {
	t    *testing.T
	ops  []*specOp
	h    http.Handler
	drop atomic.Bool

	mu        sync.Mutex
	served    map[string]int  // operation ID: requests
	keyed     map[string]bool // operation ID: requests with a key
	unkeyed   map[string]bool // operation ID: requests without one
	seen      map[string]int  // write key or read URL: requests
	replayed  map[string]bool // write key: the second answer was a replay
	dropped   int
	unmatched []string
}

func newProxy(t *testing.T, ops []*specOp, h http.Handler) *proxy {
	return &proxy{t: t, ops: ops, h: h, served: map[string]int{}, keyed: map[string]bool{},
		unkeyed: map[string]bool{}, seen: map[string]int{}, replayed: map[string]bool{}}
}

type headerSpy struct {
	http.ResponseWriter
	onHeader func(http.Header)
	done     bool
}

func (s *headerSpy) WriteHeader(code int) {
	if !s.done {
		s.done = true
		s.onHeader(s.Header())
	}
	s.ResponseWriter.WriteHeader(code)
}

func (s *headerSpy) Write(b []byte) (int, error) {
	if !s.done {
		s.WriteHeader(http.StatusOK)
	}
	return s.ResponseWriter.Write(b)
}

func (s *headerSpy) Flush() {
	if f, ok := s.ResponseWriter.(http.Flusher); ok {
		f.Flush()
	}
}

func (s *headerSpy) Unwrap() http.ResponseWriter { return s.ResponseWriter }

func (p *proxy) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	op := match(p.ops, r.Method, r.URL.Path)
	key := r.Header.Get("Idempotency-Key")
	dedupe := key
	if r.Method == http.MethodGet {
		dedupe = "GET " + r.URL.String()
	}
	p.mu.Lock()
	if op == nil {
		p.unmatched = append(p.unmatched, r.Method+" "+r.URL.Path)
	} else {
		p.served[op.id]++
		if key != "" {
			p.keyed[op.id] = true
		} else if r.Method != http.MethodGet {
			p.unkeyed[op.id] = true
		}
	}
	n := 0
	if dedupe != "" {
		p.seen[dedupe]++
		n = p.seen[dedupe]
	}
	stream := r.URL.Path == "/v1/entries/stream"
	drop := p.drop.Load() && n == 1 && !stream
	if drop {
		p.dropped++
	}
	p.mu.Unlock()
	if drop {
		rec := httptest.NewRecorder()
		p.h.ServeHTTP(rec, r)
		conn, _, err := http.NewResponseController(w).Hijack()
		if err != nil {
			p.t.Errorf("hijack: %v", err)
			return
		}
		conn.Close()
		return
	}
	if key != "" && n == 2 {
		w = &headerSpy{ResponseWriter: w, onHeader: func(h http.Header) {
			p.mu.Lock()
			p.replayed[key] = h.Get("Idempotent-Replayed") == "true"
			p.mu.Unlock()
		}}
	}
	p.h.ServeHTTP(w, r)
}

// testServer is a real server for the contract tests.
type testServer struct {
	l   *ledger.Ledger
	api *api.Server
	url string
}

func newTestServer(t *testing.T, follower bool, snapshotEvery int, wrap func(http.Handler) http.Handler) *testServer {
	t.Helper()
	log := slog.New(slog.NewJSONHandler(io.Discard, nil))
	reg := metrics.New()
	now := time.Date(2030, 3, 1, 9, 0, 0, 0, time.UTC)
	opts := ledger.Options{Dir: t.TempDir(), Clock: func() time.Time { return now }, SweepInterval: -1,
		Logger: log, Metrics: reg, SegmentBytes: 4096, SnapshotEvery: snapshotEvery, Follower: follower}
	l, err := ledger.Open(opts)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { l.Close() })
	spec := api.KeySpec{ID: "ops", Secret: "ops-key-0123456789abcdef", Permissions: api.AllPermissions}
	s, err := api.New(api.Config{Ledger: l, APIKeys: []string{testKey}, Logger: log, Metrics: reg,
		BackupDir: t.TempDir(), StreamHeartbeat: 20 * time.Millisecond, ReadWait: -1,
		LoadKeys: func() ([]api.KeySpec, error) { return []api.KeySpec{spec}, nil }})
	if err != nil {
		t.Fatal(err)
	}
	var h http.Handler = s
	if wrap != nil {
		h = wrap(s)
	}
	srv := httptest.NewServer(h)
	t.Cleanup(srv.Close)
	return &testServer{l: l, api: s, url: srv.URL}
}

func newTestClient(t *testing.T, url string, opts ...Option) *Client {
	t.Helper()
	opts = append([]Option{WithToken(testKey), WithRetry(RetryPolicy{MaxAttempts: 4, BaseDelay: time.Millisecond, MaxDelay: 5 * time.Millisecond})}, opts...)
	c, err := New(url, opts...)
	if err != nil {
		t.Fatal(err)
	}
	c.strict = true
	return c
}

func must[T any](t *testing.T, what string) func(T, error) T {
	t.Helper()
	return func(v T, err error) T {
		t.Helper()
		if err != nil {
			t.Fatalf("%s: %v", what, err)
		}
		return v
	}
}

func ptr[T any](v T) *T { return &v }

// TestContract calls every operation of the spec through the client, with
// the first answer to every write and read lost on the way back. Each
// keyed write must come back as a replay of its first run, which also
// shows the server honours the key on every route the spec says takes one.
func TestContract(t *testing.T) {
	ops := readSpec(t)
	var px *proxy
	srv := newTestServer(t, false, 16, func(h http.Handler) http.Handler { px = newProxy(t, ops, h); return px })
	c := newTestClient(t, srv.url)
	ctx := context.Background()
	px.drop.Store(true)

	if h := must[*Health](t, "health")(c.Health(ctx)); h.Status != "ok" {
		t.Fatalf("health %+v", h)
	}
	if r := must[*Ready](t, "ready")(c.Ready(ctx)); r.Role != "leader" {
		t.Fatalf("ready %+v", r)
	}

	open := func(id, cur string, normal Direction, extra func(*AccountRequest)) *Account {
		a := AccountRequest{ID: id, Currency: cur, NormalBalance: normal}
		if extra != nil {
			extra(&a)
		}
		return must[*Account](t, "open "+id)(c.CreateAccount(ctx, a))
	}
	cash := open("cash", "USD", Debit, func(a *AccountRequest) { a.Metadata = map[string]string{"desk": "ops"} })
	if cash.ID != "cash" || cash.Exponent != 2 || cash.Status != "open" || cash.Metadata["desk"] != "ops" {
		t.Fatalf("cash %+v", cash)
	}
	open("alice", "USD", Credit, func(a *AccountRequest) { a.NonNegative = true })
	open("merchant", "USD", Credit, nil)
	open("spare", "USD", Credit, nil)
	open("eur:cash", "EUR", Debit, nil)
	open("fx:usd", "USD", Credit, func(a *AccountRequest) { a.Exchange = true })
	open("fx:eur", "EUR", Debit, func(a *AccountRequest) { a.Exchange = true })

	must[*Account](t, "unlimited overdraft")(c.SetLimit(ctx, "cash", LimitRequest{Kind: "overdraft", Unlimited: true, Reason: "house"}))
	m := must[*Account](t, "credit limit")(c.SetLimit(ctx, "merchant", LimitRequest{Kind: "credit", Amount: ptr[int64](1_000_000)}))
	if m.Limits.Credit == nil || *m.Limits.Credit != 1_000_000 {
		t.Fatalf("merchant limits %+v", m.Limits)
	}
	if h := must[*LimitHistory](t, "limits")(c.Limits(ctx, "merchant")); len(h.Changes) != 1 {
		t.Fatalf("limit history %+v", h)
	}
	must[*Monitor](t, "monitor")(c.CreateMonitor(ctx, MonitorRequest{ID: "alice-low", Account: "alice",
		Condition: Condition{Field: "available", Operator: "less_than", Value: 500}, Description: "low"}))

	var info ResponseInfo
	top := TransferRequest{Currency: "USD", Reference: "top-up-1", Metadata: map[string]string{"order": "o-1"},
		Postings: Move("USD", "cash", "alice", 5000).Postings}
	tr := must[*Transfer](t, "top up")(c.CreateTransfer(ctx, top, WithResponseInfo(&info)))
	if tr.State != "posted" || info.IdempotencyKey == "" || !info.Replayed || info.LedgerSeq == 0 {
		t.Fatalf("top up %+v %+v", tr, info)
	}
	pay := Move("USD", "alice", "merchant", 4000)
	pay.Reference = "pay-1"
	pay.Preconditions = []Precondition{{Account: "alice", Version: ptr[uint64](1)}}
	payT := must[*Transfer](t, "pay")(c.CreateTransfer(ctx, pay))
	hold := Move("USD", "alice", "merchant", 100)
	hold.Pending, hold.TimeoutSeconds = true, 3600
	holdT := must[*Transfer](t, "hold")(c.CreateTransfer(ctx, hold))
	if holdT.State != "pending" || holdT.ExpiresAt == nil {
		t.Fatalf("hold %+v", holdT)
	}
	hold2 := Move("USD", "alice", "merchant", 50)
	hold2.Pending = true
	hold2T := must[*Transfer](t, "hold 2")(c.CreateTransfer(ctx, hold2))
	sweep := Move("USD", "alice", "spare", 500)
	sweep.BalanceDebit = true
	if s := must[*Transfer](t, "sweep")(c.CreateTransfer(ctx, sweep)); s.Balancing == nil {
		t.Fatalf("sweep %+v", s)
	}
	fx := TransferRequest{Currency: "USD", Postings: []PostingRequest{
		{Account: "cash", Direction: Debit, Amount: 1100}, {Account: "fx:usd", Direction: Credit, Amount: 1100},
		{Account: "fx:eur", Direction: Debit, Currency: "EUR", Amount: 1000}, {Account: "eur:cash", Direction: Credit, Currency: "EUR", Amount: 1000}},
		FX: &FXRequest{Rate: "0.909090", Source: "ecb", QuotedAt: time.Date(2030, 3, 1, 8, 0, 0, 0, time.UTC)}}
	if f := must[*Transfer](t, "fx")(c.CreateTransfer(ctx, fx)); f.FX == nil || f.FX.Quote != "EUR" {
		t.Fatalf("fx %+v", f)
	}
	b1, b2 := Move("USD", "cash", "spare", 10), Move("USD", "cash", "spare", 20)
	b2.Reference = "b-2"
	items := must[[]BatchItem](t, "batch")(c.CreateTransferBatch(ctx, []TransferRequest{b1, b2}))
	if len(items) != 2 || items[0].Status != "created" || items[1].Transfer == nil {
		t.Fatalf("batch %+v", items)
	}

	if g := must[*Transfer](t, "get transfer")(c.GetTransfer(ctx, payT.ID)); g.Reference != "pay-1" {
		t.Fatalf("get transfer %+v", g)
	}
	must[*Transfer](t, "increase")(c.IncreaseTransfer(ctx, holdT.ID, Amounts{Amount: 20}))
	must[*Transfer](t, "extend")(c.ExtendTransfer(ctx, holdT.ID, 7200))
	if p := must[*Transfer](t, "post")(c.PostTransfer(ctx, holdT.ID, &Amounts{Amount: 60})); p.State != "posted" {
		t.Fatalf("post %+v", p)
	}
	if v := must[*Transfer](t, "void")(c.VoidTransfer(ctx, hold2T.ID)); v.State != "voided" {
		t.Fatalf("void %+v", v)
	}
	rev := must[*Transfer](t, "reverse")(c.ReverseTransfer(ctx, payT.ID, &ReverseRequest{Amount: 200, Reference: "refund-1"}))
	if rev.Reverses != payT.ID {
		t.Fatalf("reverse %+v", rev)
	}

	page := must[*TransferPage](t, "list transfers")(c.ListTransfers(ctx, ListTransfersParams{Account: "alice", Limit: 2}))
	if len(page.Transfers) != 2 || !page.HasMore || page.NextCursor == "" {
		t.Fatalf("transfer page %+v", page)
	}
	var walked []string
	for tr, err := range c.AllTransfers(ctx, ListTransfersParams{Account: "alice", Limit: 2}) {
		if err != nil {
			t.Fatal(err)
		}
		walked = append(walked, tr.ID)
	}
	if len(walked) != 6 { // the top-up, the payment, two holds, the sweep and the refund
		t.Fatalf("alice's transfers: %v", walked)
	}
	all := must[*TransferPage](t, "all of alice")(c.ListTransfers(ctx, ListTransfersParams{Account: "alice", Limit: 1000}))
	if len(walked) != len(all.Transfers) {
		t.Fatalf("walked %d transfers, one page has %d", len(walked), len(all.Transfers))
	}
	if p := must[*AccountPage](t, "list accounts")(c.ListAccounts(ctx, ListAccountsParams{Currency: "USD", Limit: 2})); len(p.Accounts) != 2 || !p.HasMore {
		t.Fatalf("account page %+v", p)
	}
	n := 0
	for a, err := range c.AllAccounts(ctx, ListAccountsParams{Limit: 3, Metadata: nil}) {
		if err != nil {
			t.Fatal(err)
		}
		_ = a
		n++
	}
	if n != 7 {
		t.Fatalf("walked %d accounts, want 7", n)
	}
	if p := must[*AccountPage](t, "metadata filter")(c.ListAccounts(ctx, ListAccountsParams{Metadata: map[string]string{"desk": "ops"}})); len(p.Accounts) != 1 || p.Accounts[0].ID != "cash" {
		t.Fatalf("metadata filter %+v", p)
	}
	alice := must[*Account](t, "alice")(c.GetAccount(ctx, "alice"))
	if alice.Balance.Posted != 5000-4000-60-500+200 {
		t.Fatalf("alice %+v", alice.Balance)
	}
	if old := must[*Account](t, "alice as of 1")(c.GetAccountAsOf(ctx, "alice", 1)); old.Balance.Posted != 5000 {
		t.Fatalf("alice as of 1: %+v", old.Balance)
	}
	st := must[*Statement](t, "statement")(c.Statement(ctx, "alice", StatementParams{Limit: 3}))
	if len(st.Lines) != 3 || !st.HasMore {
		t.Fatalf("statement %+v", st)
	}
	if st2 := must[*Statement](t, "statement 2")(c.Statement(ctx, "alice", StatementParams{AfterSeq: st.NextAfterSeq})); len(st2.Lines) == 0 {
		t.Fatalf("statement page 2 %+v", st2)
	}
	ep := must[*EntryPage](t, "entries")(c.ListEntries(ctx, EntryFilter{Account: "alice", Alerts: "include"}, 0))
	if len(ep.Entries) == 0 || ep.HeadSeq == 0 {
		t.Fatalf("entries %+v", ep)
	}
	alerted := false
	for _, e := range ep.Entries {
		alerted = alerted || len(e.Alerts) > 0
	}
	if !alerted {
		t.Fatal("no entry carries alice's low-balance alert")
	}
	if ep := must[*EntryPage](t, "pending entries")(c.ListEntries(ctx, EntryFilter{Kinds: []string{"pending", "void_pending"}}, 10)); len(ep.Entries) != 3 {
		t.Fatalf("pending entries %+v", ep.Entries)
	}

	// The stream: every entry of alice's in order, then a heartbeat.
	var events []StreamEvent
	err := c.StreamEntries(ctx, EntryFilter{Account: "alice", Alerts: "include"}, func(ev StreamEvent) error {
		events = append(events, ev)
		if ev.Entry == nil {
			return ErrStopStream
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(events) != len(ep.Entries)+1 && len(events) < 2 {
		t.Fatalf("stream events %+v", events)
	}
	if events[len(events)-1].HeadSeq == 0 {
		t.Fatalf("heartbeat %+v", events[len(events)-1])
	}

	if ml := must[*MonitorList](t, "monitors")(c.ListMonitors(ctx, "alice")); len(ml.Monitors) != 1 || ml.AlertHeadSeq == 0 {
		t.Fatalf("monitors %+v", ml)
	}
	if mo := must[*Monitor](t, "monitor")(c.GetMonitor(ctx, "alice-low")); mo.Alerts != 3 || mo.ConditionMet {
		t.Fatalf("monitor %+v", mo)
	}
	if ap := must[*AlertPage](t, "alerts")(c.ListAlerts(ctx, ListAlertsParams{Account: "alice"})); len(ap.Alerts) == 0 {
		t.Fatalf("alerts %+v", ap)
	}

	stmt := "external_id,date,amount,currency,reference\ns1,2030-03-01,40.00,USD,pay-1\ns2,2030-03-01,9.99,USD,unknown\n"
	saved := must[*ReconcileReport](t, "saved reconcile")(c.Reconcile(ctx, "merchant", strings.NewReader(stmt), ReconcileParams{Save: true, ID: "r1"}))
	if saved.Reconciliation == nil || saved.Reconciliation.ID != "r1" || saved.Summary.Matched != 1 {
		t.Fatalf("saved reconcile %+v", saved)
	}
	near := must[*ReconcileReport](t, "reconcile")(c.Reconcile(ctx, "merchant", strings.NewReader(stmt), ReconcileParams{Tolerance: "1", WindowDays: ptr(5)}))
	if near.WindowDays != 5 || near.Reconciliation != nil {
		t.Fatalf("reconcile %+v", near)
	}
	camt := `<?xml version="1.0" encoding="UTF-8"?>` + "\n" +
		`<Document xmlns="urn:iso:std:iso:20022:tech:xsd:camt.053.001.08"><BkToCstmrStmt><GrpHdr><MsgId>m</MsgId></GrpHdr>` +
		`<Stmt><Id>st-1001-77</Id><Acct><Id><Othr><Id>1001-77</Id></Othr></Id><Ccy>USD</Ccy></Acct>` +
		`<Ntry><Amt Ccy="USD">40.00</Amt><CdtDbtInd>CRDT</CdtDbtInd><Sts><Cd>BOOK</Cd></Sts>` +
		`<BookgDt><DtTm>2030-03-01T18:00:00Z</DtTm></BookgDt><AcctSvcrRef>b1</AcctSvcrRef>` +
		`<NtryDtls><TxDtls><Refs><EndToEndId>pay-1</EndToEndId></Refs></TxDtls></NtryDtls></Ntry></Stmt></BkToCstmrStmt></Document>` + "\n"
	cr := must[*ReconcileReport](t, "camt reconcile")(c.Reconcile(ctx, "merchant", strings.NewReader(camt), ReconcileParams{ContentType: "application/xml", StatementAccount: "1001-77"}))
	if cr.Camt053 == nil || len(cr.Camt053.Statements) != 1 {
		t.Fatalf("camt reconcile %+v", cr)
	}
	if rp := must[*ReconciliationPage](t, "reconciliations")(c.ListReconciliations(ctx, ListReconciliationsParams{Account: "merchant"})); len(rp.Reconciliations) != 1 {
		t.Fatalf("reconciliations %+v", rp)
	}
	if rr := must[*Reconciliation](t, "reconciliation")(c.GetReconciliation(ctx, "r1")); len(rr.Matches) != 1 || len(rr.Breaks) == 0 {
		t.Fatalf("reconciliation %+v", rr)
	}
	if ag := must[*AgingReport](t, "aging")(c.BreakAging(ctx, "", "2030-03-20")); ag.OpenBreaks == 0 || len(ag.Buckets) == 0 {
		t.Fatalf("aging %+v", ag)
	}
	if rv := must[*ReviewResult](t, "confirm")(c.ConfirmMatches(ctx, "r1", ReviewRequest{All: true, Note: "checked"})); rv.Changed != 1 {
		t.Fatalf("confirm %+v", rv)
	}
	if rv := must[*ReviewResult](t, "reopen")(c.ReopenMatches(ctx, "r1", ReviewRequest{All: true})); rv.Changed != 1 {
		t.Fatalf("reopen %+v", rv)
	}

	// Periods: a back-dated sale, February closed, a late entry refused
	// and then moved into March, and the balance as recorded and as
	// effective.
	feb := time.Date(2030, 2, 27, 12, 0, 0, 0, time.UTC)
	late := Move("USD", "cash", "merchant", 15)
	late.EffectiveAt = &feb
	dt := must[*Transfer](t, "dated transfer")(c.CreateTransfer(ctx, late))
	if dt.ValueDate != "2030-02-27" || dt.EffectiveAt == nil || !dt.EffectiveAt.Equal(feb) {
		t.Fatalf("dated %+v", dt.Dates)
	}
	if p := must[*Period](t, "close")(c.ClosePeriod(ctx, ClosePeriodRequest{Through: "2030-02-28", Reason: "February"})); p.Through != "2030-02-28" || p.Seq == 0 {
		t.Fatalf("close %+v", p)
	}
	if ps := must[*PeriodList](t, "periods")(c.Periods(ctx)); ps.OpenFrom != "2030-03-01" || len(ps.Closed) != 1 {
		t.Fatalf("periods %+v", ps)
	}
	// Reports: February is closed, so its trial balance is final.
	tb := must[*TrialBalance](t, "trial balance")(c.TrialBalance(ctx, ReportParams{From: "2030-02-01", To: "2030-02-28"}))
	if !tb.Closed || tb.From != "2030-02-01" || len(tb.Accounts) != 2 || len(tb.Totals) != 1 || !tb.Totals[0].Balanced || tb.Totals[0].PeriodDebits != 15 {
		t.Fatalf("trial balance %+v", tb)
	}
	bs := must[*BalanceSheet](t, "balance sheet")(c.BalanceSheet(ctx, ReportParams{To: "2030-02-28", Currency: "USD", IncludeZero: true}))
	if bs.Currency != "USD" || len(bs.Currencies) != 1 || bs.Currencies[0].Unclassified != 0 || !bs.Currencies[0].Balanced {
		t.Fatalf("balance sheet %+v", bs)
	}
	if _, err := c.BalanceSheet(ctx, ReportParams{From: "2030-02-01"}); err == nil {
		t.Fatal("a balance sheet with From")
	}
	is := must[*IncomeStatement](t, "income statement")(c.IncomeStatement(ctx, ReportParams{From: "2030-02-01", AsOfSeq: 1}))
	if is.AsOfSeq != 1 || is.Currencies == nil {
		t.Fatalf("income statement %+v", is)
	}
	if _, err := c.TrialBalance(ctx, ReportParams{Branch: "nobody"}); !IsCode(err, CodeNotFound) {
		t.Fatalf("missing branch: %v", err)
	}
	again := Move("USD", "cash", "merchant", 5)
	again.ValueDate = "2030-02-10"
	if _, err := c.CreateTransfer(ctx, again); !IsCode(err, CodePeriodClosed) {
		t.Fatalf("late entry: %v", err)
	}
	again.NextOpenPeriod = true
	if mv := must[*Transfer](t, "moved")(c.CreateTransfer(ctx, again)); mv.ValueDate != "2030-03-01" || mv.AdjustedFrom != "2030-02-10" {
		t.Fatalf("moved %+v", mv.Dates)
	}
	rv := must[*Transfer](t, "dated reversal")(c.ReverseTransfer(ctx, dt.ID, &ReverseRequest{Amount: 1, Dating: Dating{ValueDate: "2030-03-02"}}))
	if rv.ValueDate != "2030-03-02" {
		t.Fatalf("dated reversal %+v", rv.Dates)
	}
	m0 := must[*Account](t, "merchant now")(c.GetAccount(ctx, "merchant"))
	if a := must[*Account](t, "merchant in February")(c.GetAccountAt(ctx, "merchant", BalanceQuery{EffectiveAt: time.Date(2030, 2, 28, 0, 0, 0, 0, time.UTC)})); a.Balance.Posted != 15 || a.EffectiveAt == nil || a.AsOfSeq != m0.AsOfSeq {
		t.Fatalf("merchant effective in February %+v", a)
	}
	if a := must[*Account](t, "merchant recorded")(c.GetAccountAt(ctx, "merchant", BalanceQuery{RecordedAt: time.Date(2030, 3, 1, 9, 0, 0, 0, time.UTC), EffectiveAt: feb})); a.Balance.Posted != 15 {
		t.Fatalf("merchant recorded %+v", a)
	}

	// Scheduled transfers: one scheduled, read and listed, one cancelled.
	// The server's clock stands still, so neither runs.
	rent := Move("USD", "cash", "merchant", 7)
	rent.Reference = "rent"
	sc := must[*ScheduledTransfer](t, "schedule")(c.ScheduleTransfer(ctx, ScheduleRequest{ExecuteAt: time.Date(2030, 4, 1, 0, 0, 0, 0, time.UTC), Transfer: rent}))
	if sc.State != ScheduleWaiting || sc.Transfer.Reference != "rent" || sc.Number != 1 {
		t.Fatalf("scheduled %+v", sc)
	}
	if g := must[*ScheduledTransfer](t, "get schedule")(c.GetScheduledTransfer(ctx, sc.ID)); g.ID != sc.ID || !g.ExecuteAt.Equal(sc.ExecuteAt) {
		t.Fatalf("read %+v", g)
	}
	if _, err := c.ScheduleTransfer(ctx, ScheduleRequest{ExecuteAt: time.Date(2030, 1, 1, 0, 0, 0, 0, time.UTC), Transfer: rent}); !IsCode(err, CodeInvalidArgument) {
		t.Fatalf("scheduling in the past: %v", err)
	}
	cx := must[*ScheduledTransfer](t, "cancel")(c.CancelScheduledTransfer(ctx, sc.ID, "moved out"))
	if cx.State != ScheduleCancelled || cx.CancelReason != "moved out" || cx.CancelledAt == nil {
		t.Fatalf("cancelled %+v", cx)
	}
	if pg := must[*ScheduledTransferPage](t, "list schedules")(c.ListScheduledTransfers(ctx, ListScheduledTransfersParams{State: ScheduleCancelled, Account: "merchant"})); len(pg.ScheduledTransfers) != 1 || pg.Outstanding != 0 {
		t.Fatalf("listed %+v", pg)
	}

	must[*Account](t, "freeze")(c.FreezeAccount(ctx, "spare", "review"))
	if a := must[*Account](t, "frozen")(c.GetAccount(ctx, "spare")); a.Status != "frozen" || a.StatusReason != "review" {
		t.Fatalf("frozen %+v", a)
	}
	must[*Account](t, "unfreeze")(c.UnfreezeAccount(ctx, "spare", ""))
	must[*Transfer](t, "empty spare")(c.CreateTransfer(ctx, Move("USD", "spare", "cash", 530)))
	if a := must[*Account](t, "close")(c.CloseAccount(ctx, "spare", "done")); a.Status != "closed" {
		t.Fatalf("closed %+v", a)
	}

	wh := must[*Webhook](t, "webhook")(c.CreateWebhook(ctx, WebhookRequest{ID: "orders", URL: "https://hooks.example.test/ledger",
		Kinds: []string{"posted", "pending"}, MaxBatch: 50, AfterSeq: ptr[uint64](0)}))
	if len(wh.Secret) < 24 {
		t.Fatalf("webhook %+v", wh)
	}
	if wl := must[*WebhookList](t, "webhooks")(c.ListWebhooks(ctx)); len(wl.Webhooks) != 1 {
		t.Fatalf("webhooks %+v", wl)
	}
	must[*Webhook](t, "get webhook")(c.GetWebhook(ctx, "orders"))
	must[*Webhook](t, "replay")(c.ReplayWebhook(ctx, "orders", ReplayRequest{AfterSeq: ptr[uint64](0)}))
	if d := must[*Deleted](t, "delete webhook")(c.DeleteWebhook(ctx, "orders")); !d.Deleted {
		t.Fatalf("delete webhook %+v", d)
	}

	for _, format := range []string{"", "csv"} {
		ex := must[*Export](t, "export")(c.Export(ctx, ExportParams{Format: format, From: "2030-01-01"}))
		body, err := io.ReadAll(ex)
		ex.Close()
		if err != nil || ex.HeadSeq == 0 || !strings.Contains(string(body), `"manifest"`) && format == "" {
			t.Fatalf("export %q: head %d, %v, %.200s", format, ex.HeadSeq, err, body)
		}
	}
	if k := must[*ExportKey](t, "export key")(c.ExportKey(ctx)); k.Algorithm != "ed25519" {
		t.Fatalf("export key %+v", k)
	}
	for _, om := range []bool{false, true} {
		if b := must[[]byte](t, "metrics")(c.Metrics(ctx, om)); !strings.Contains(string(b), "ledgerd_") {
			t.Fatalf("metrics %.200s", b)
		}
	}
	if inv := must[*Invariants](t, "invariants")(c.Invariants(ctx)); !inv.OK {
		t.Fatalf("invariants %+v", inv)
	}
	if kr := must[*KeyReload](t, "reload")(c.ReloadKeys(ctx)); len(kr.Added) != 1 {
		t.Fatalf("reload %+v", kr)
	}
	if bk := must[*Backup](t, "backup")(c.Backup(ctx, "spec-1")); bk.Name != "spec-1" || bk.Manifest.LastRecord == 0 {
		t.Fatalf("backup %+v", bk)
	}
	if d := must[*Deleted](t, "delete monitor")(c.DeleteMonitor(ctx, "alice-low")); !d.Deleted {
		t.Fatalf("delete monitor %+v", d)
	}

	// A follower copies a leader's log through the client and is
	// promoted; then the leader under test is fenced at the new epoch.
	// (Its own log has lost its first segments to snapshots.)
	origin := newTestServer(t, false, 1<<20, func(h http.Handler) http.Handler { return newProxyFor(px, h) })
	oc := newTestClient(t, origin.url)
	for i := range 40 {
		must[*Account](t, "origin account")(oc.CreateAccount(ctx, AccountRequest{ID: "a" + strconv.Itoa(i), Currency: "USD", NormalBalance: Credit}))
	}
	fol := newTestServer(t, true, 1<<20, func(h http.Handler) http.Handler { return newProxyFor(px, h) })
	ship(t, oc, origin.l, fol.l)
	snap := must[*SnapshotData](t, "snapshot")(c.Snapshot(ctx))
	sb, _ := io.ReadAll(snap)
	snap.Close()
	if len(sb) == 0 || snap.Record == 0 || snap.CRC32C == "" {
		t.Fatalf("snapshot of %d bytes, %+v", len(sb), snap)
	}
	fc := newTestClient(t, fol.url)
	pr := must[*Promotion](t, "promote")(fc.Promote(ctx))
	if pr.Role != "leader" || pr.Epoch != 1 {
		t.Fatalf("promotion %+v", pr)
	}
	if f := must[*Fence](t, "fence")(c.Fence(ctx, pr.Epoch)); !f.Fenced {
		t.Fatalf("fence %+v", f)
	}
	px.drop.Store(false)
	_, err = c.Ready(ctx)
	var e *Error
	if !errors.As(err, &e) || e.Status != 503 || e.Role != "fenced" || e.FencedAt != 1 {
		t.Fatalf("ready after the fence: %v %+v", err, e)
	}
	if _, err := c.CreateTransfer(ctx, Move("USD", "cash", "alice", 1)); !IsCode(err, CodeFenced) {
		t.Fatalf("write to a fenced leader: %v", err)
	}

	// Every operation was called; keys went to exactly the operations the
	// spec says take one; and each keyed write lost on the way back was
	// answered as a replay of its first run.
	px.mu.Lock()
	defer px.mu.Unlock()
	if len(px.unmatched) > 0 {
		t.Errorf("requests for no operation: %v", px.unmatched)
	}
	var missing, wrongKey []string
	for _, op := range ops {
		if px.served[op.id] == 0 {
			missing = append(missing, op.id)
		}
		if op.keyed != px.keyed[op.id] || (op.keyed && px.unkeyed[op.id]) {
			wrongKey = append(wrongKey, op.id)
		}
	}
	if len(missing) > 0 {
		t.Errorf("operations the client did not call: %v", missing)
	}
	if len(wrongKey) > 0 {
		t.Errorf("operations whose Idempotency-Key the client and the spec disagree on: %v", wrongKey)
	}
	var notReplayed []string
	for k, n := range px.seen {
		if strings.HasPrefix(k, "GET ") || n != 2 {
			continue
		}
		if !px.replayed[k] {
			notReplayed = append(notReplayed, k)
		}
	}
	// An unsaved reconciliation only reads: its key is not kept, and the
	// retry computes the same report again.
	if len(notReplayed) != 2 {
		sort.Strings(notReplayed)
		t.Errorf("%d keyed writes were not replayed on retry, want the 2 unsaved reconciliations: %v", len(notReplayed), notReplayed)
	}
	if px.dropped < 60 {
		t.Errorf("only %d answers were lost", px.dropped)
	}
}

// newProxyFor makes a proxy for another server that records into p.
func newProxyFor(p *proxy, h http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		op := match(p.ops, r.Method, r.URL.Path)
		p.mu.Lock()
		if op != nil {
			p.served[op.id]++
			if r.Header.Get("Idempotency-Key") == "" && r.Method != http.MethodGet {
				p.unkeyed[op.id] = true
			}
		}
		p.mu.Unlock()
		h.ServeHTTP(w, r)
	})
}

// ship copies the leader's log to the follower through the client's
// segment endpoints until the follower has all of it.
func ship(t *testing.T, c *Client, leader, follower *ledger.Ledger) {
	t.Helper()
	ctx := context.Background()
	list := must[*SegmentList](t, "segments")(c.Segments(ctx))
	if len(list.Segments) < 2 || list.Segments[0].First != 1 {
		t.Fatalf("segments %+v", list)
	}
	for {
		tail, err := follower.LogTail()
		if err != nil {
			t.Fatal(err)
		}
		seg := must[*SegmentData](t, "segment")(c.Segment(ctx, tail.First, uint64(tail.Bytes), WithEpoch(0)))
		b, err := io.ReadAll(seg)
		seg.Close()
		if err != nil {
			t.Fatal(err)
		}
		if seg.First != tail.First || seg.Offset != uint64(tail.Bytes) || seg.End != seg.Offset+uint64(len(b)) {
			t.Fatalf("segment %d from %d: %+v with %d bytes", tail.First, tail.Bytes, seg, len(b))
		}
		if len(b) == 0 && !seg.Sealed {
			break
		}
		if _, err := follower.ApplyShipped(tail.First, tail.Bytes, b); err != nil {
			t.Fatal(err)
		}
	}
	if leader.Head() != follower.Head() {
		t.Fatalf("follower at %d, leader at %d", follower.Head(), leader.Head())
	}
}

// The server's refusals reach the caller as *Error with their details.
func TestContractErrors(t *testing.T) {
	srv := newTestServer(t, false, 1<<20, nil)
	c := newTestClient(t, srv.url)
	ctx := context.Background()
	must[*Account](t, "open")(c.CreateAccount(ctx, AccountRequest{ID: "a", Currency: "USD", NormalBalance: Debit}))
	must[*Account](t, "open")(c.CreateAccount(ctx, AccountRequest{ID: "b", Currency: "USD", NormalBalance: Credit, NonNegative: true}))

	if _, err := c.GetAccount(ctx, "nobody"); !IsCode(err, CodeNotFound) {
		t.Fatalf("missing account: %v", err)
	}
	if _, err := c.CreateAccount(ctx, AccountRequest{ID: "a", Currency: "USD", NormalBalance: Debit}); !IsCode(err, CodeAlreadyExists) {
		t.Fatalf("second open: %v", err)
	}
	_, err := c.CreateTransferBatch(ctx, []TransferRequest{Move("USD", "a", "b", 1), Move("USD", "a", "nobody", 1)})
	var e *Error
	if !errors.As(err, &e) || e.Code != CodeNotFound || e.Item == nil || *e.Item != 1 || len(e.Results) != 2 ||
		e.Results[0].Status != "not_applied" || e.Results[1].Status != "failed" || e.RequestID == "" {
		t.Fatalf("refused batch: %v %+v", err, e)
	}
	// An overdraft is stored with its key and stays one on retry.
	var info ResponseInfo
	if _, err := c.CreateTransfer(ctx, Move("USD", "b", "a", 5), WithIdempotencyKey("k1")); !IsCode(err, CodeLimitExceeded) {
		t.Fatalf("overdraft: %v", err)
	}
	_, err = c.CreateTransfer(ctx, Move("USD", "b", "a", 5), WithIdempotencyKey("k1"), WithResponseInfo(&info))
	if !errors.As(err, &e) || e.Code != CodeLimitExceeded || !e.Replayed || !info.Replayed || info.Attempts != 1 {
		t.Fatalf("overdraft again: %v %+v %+v", err, e, info)
	}
	if _, err := c.CreateTransfer(ctx, Move("USD", "a", "b", 6), WithIdempotencyKey("k1")); !IsCode(err, CodeIdempotencyKeyReused) {
		t.Fatalf("key reused: %v", err)
	}
	if _, err := c.CreateTransfer(ctx, TransferRequest{Currency: "USD"}); !IsCode(err, CodeInvalidArgument) {
		t.Fatalf("no postings: %v", err)
	}
	bad := newTestClient(t, srv.url, WithToken("wrong-key-0123456789"))
	if _, err := bad.GetAccount(ctx, "a"); !IsCode(err, CodeUnauthenticated) {
		t.Fatalf("wrong key: %v", err)
	}
	// A read ahead of the server is answered lagging with Retry-After: 1;
	// a deadline closer than that ends the call after one attempt.
	dl, cancel := context.WithTimeout(ctx, 300*time.Millisecond)
	defer cancel()
	start := time.Now()
	_, err = c.GetAccount(dl, "a", WithMinSeq(1_000_000), WithResponseInfo(&info))
	if !errors.As(err, &e) || e.Code != CodeLagging || e.MinSeq != 1_000_000 || e.RetryAfter != time.Second || info.Attempts != 1 || time.Since(start) > 250*time.Millisecond {
		t.Fatalf("lagging: %v %+v %+v after %v", err, e, info, time.Since(start))
	}
	// With read-your-writes every read carries the newest position seen.
	ryw := newTestClient(t, srv.url, WithReadYourWrites())
	must[*Transfer](t, "pay")(ryw.CreateTransfer(ctx, Move("USD", "a", "b", 7)))
	seq := ryw.LastSeq()
	if seq == 0 {
		t.Fatal("no Ledger-Seq seen")
	}
	if a := must[*Account](t, "read")(ryw.GetAccount(ctx, "b", WithResponseInfo(&info))); a.Balance.Posted != 7 || info.LedgerSeq < seq {
		t.Fatalf("read your write: %+v %+v", a.Balance, info)
	}
}

// Eight clients make transfers while a third of the answers are lost after
// the server acted. Every transfer must be made exactly once.
func TestConcurrentLostAnswersExactlyOnce(t *testing.T) {
	var n atomic.Int64
	srv := newTestServer(t, false, 64, func(h http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method == http.MethodPost && n.Add(1)%3 == 0 {
				h.ServeHTTP(httptest.NewRecorder(), r)
				if conn, _, err := http.NewResponseController(w).Hijack(); err == nil {
					conn.Close()
				}
				return
			}
			h.ServeHTTP(w, r)
		})
	})
	c := newTestClient(t, srv.url, WithRetry(RetryPolicy{MaxAttempts: 10, BaseDelay: time.Millisecond, MaxDelay: 2 * time.Millisecond}))
	ctx := context.Background()
	must[*Account](t, "open")(c.CreateAccount(ctx, AccountRequest{ID: "src", Currency: "USD", NormalBalance: Debit}))
	const clients, each = 8, 40
	var wg sync.WaitGroup
	errs := make(chan error, clients)
	for i := range clients {
		wg.Add(1)
		go func() {
			defer wg.Done()
			id := "dst" + strconv.Itoa(i)
			if _, err := c.CreateAccount(ctx, AccountRequest{ID: id, Currency: "USD", NormalBalance: Credit}); err != nil {
				errs <- err
				return
			}
			for j := range each {
				if _, err := c.CreateTransfer(ctx, Move("USD", "src", id, int64(j+1))); err != nil {
					errs <- err
					return
				}
			}
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}
	want := int64(each * (each + 1) / 2)
	for i := range clients {
		a := must[*Account](t, "read")(c.GetAccount(ctx, "dst"+strconv.Itoa(i)))
		if a.Balance.Posted != want || a.Version != each {
			t.Fatalf("dst%d: posted %d in %d entries, want %d in %d", i, a.Balance.Posted, a.Version, want, each)
		}
	}
	if inv := must[*Invariants](t, "invariants")(c.Invariants(ctx)); !inv.OK || inv.Stats.Transfers != clients*each {
		t.Fatalf("invariants %+v", inv)
	}
	if n.Load() < clients*each {
		t.Fatalf("only %d writes reached the server", n.Load())
	}
}
