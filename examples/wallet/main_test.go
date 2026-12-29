package main

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	ledgerd "github.com/laiwf94/ledgerd/client/go"
	"github.com/laiwf94/ledgerd/internal/api"
	"github.com/laiwf94/ledgerd/internal/ledger"
	"github.com/laiwf94/ledgerd/internal/metrics"
	"github.com/laiwf94/ledgerd/internal/webhook"
)

const testToken = "wallet-test-key-0123456789"

const testAdminToken = "wallet-test-admin-token-0123"

// newServer runs the real API on a ledger on disk, with the webhook
// dispatcher delivering, as ledgerd does. configure, when given, changes
// the API's configuration first.
func newServer(t *testing.T, configure ...func(*api.Config)) string {
	t.Helper()
	log := slog.New(slog.NewJSONHandler(io.Discard, nil))
	reg := metrics.New()
	now := time.Date(2030, 3, 1, 9, 0, 0, 0, time.UTC)
	l, err := ledger.Open(ledger.Options{Dir: t.TempDir(), Clock: func() time.Time { return now }, SweepInterval: -1,
		Logger: log, Metrics: reg, SegmentBytes: 1 << 16})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { l.Close() })
	hooks, err := webhook.Start(webhook.Options{Ledger: l, Timeout: 5 * time.Second, BackoffBase: 5 * time.Millisecond,
		BackoffMax: 50 * time.Millisecond, Logger: log, Metrics: reg})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(hooks.Close) // before the ledger closes
	cfg := api.Config{Ledger: l, APIKeys: []string{testToken}, Logger: log, Metrics: reg, ReadWait: -1}
	for _, f := range configure {
		f(&cfg)
	}
	s, err := api.New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	srv := httptest.NewServer(s)
	t.Cleanup(srv.Close)
	return srv.URL
}

func client(t *testing.T, url string) *ledgerd.Client {
	t.Helper()
	c, err := ledgerd.New(url, ledgerd.WithToken(testToken))
	if err != nil {
		t.Fatal(err)
	}
	return c
}

func runFlow(t *testing.T, url, run string, wrap func(http.Handler) http.Handler, extra ...string) (string, error) {
	t.Helper()
	var out bytes.Buffer
	args := append([]string{"-server", url, "-token", testToken, "-run", run, "-hook-wait", "20s"}, extra...)
	err := runArgs(t, args, &out, wrap)
	return out.String(), err
}

func runArgs(t *testing.T, args []string, out io.Writer, wrap func(http.Handler) http.Handler) error {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	return run(ctx, args, out, wrap)
}

// The balances every run ends with, in cents.
var wantPosted = map[string]int64{
	"bank":         25000 - 4116 - 8820 - 150, // top-ups in; two payouts and the charge out
	"alice":        20000 - 4200 - 9000,
	"bob":          5000 - 2500,
	"cafe":         0,
	"books":        0,
	"florist":      2450, // the payout came back
	"fees":         84 + 180 + 50,
	"bank-charges": 150,
}

func checkBalances(t *testing.T, c *ledgerd.Client, run string) {
	t.Helper()
	for name, want := range wantPosted {
		a, err := c.GetAccount(context.Background(), name+"-"+run)
		if err != nil {
			t.Fatal(err)
		}
		if a.Balance.Posted != want || a.Balance.Pending != 0 || a.Balance.Available != want {
			t.Errorf("%s: balance %+v, want %d posted and nothing held", a.ID, a.Balance, want)
		}
	}
}

// The whole flow runs against a real server twice, each run in its own
// accounts, ends with the balances the story says, and leaves no webhook
// endpoint behind.
func TestWalletFlow(t *testing.T) {
	url := newServer(t)
	c := client(t, url)
	for _, run := range []string{"r1", "r2"} {
		out, err := runFlow(t, url, run, nil)
		if err != nil {
			t.Fatalf("run %s: %v\n%s", run, err, out)
		}
		for _, want := range []string{
			"atlas    80.00 from bob refused: limit_exceeded",
			"novels   captured 90.00 of 120.00, the rest released: posted",
			"lunch    cancelled, the hold voided: voided",
			"florist     24.50 rejected by the bank, voided",
			"8 accounts agree with the ledger",
			"by reference_batch",
			"not in ledger:   bk-charge-" + run,
			"saved and confirmed: 4 matches confirmed, 0 breaks",
			"ok: true",
			"Done: run " + run,
		} {
			if !strings.Contains(out, want) {
				t.Errorf("run %s: output lacks %q:\n%s", run, want, out)
			}
		}
		checkBalances(t, c, run)
	}
	hooks, err := c.ListWebhooks(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if len(hooks.Webhooks) != 0 {
		t.Fatalf("endpoints left behind: %+v", hooks.Webhooks)
	}
	// alice's notices: a top-up, two holds, a capture in full and one in part.
	out, _ := runFlow(t, url, "r3", nil)
	block := out[strings.Index(out, "what alice was told:"):strings.Index(out, "\n7. ")]
	if n := strings.Count(block, "\n     #"); n != 5 {
		t.Fatalf("alice was told of %d changes, want 5:\n%s", n, block)
	}
	for _, kind := range []string{" posted ", " pending ", " post_pending "} {
		if !strings.Contains(block, kind) {
			t.Errorf("no %q notice:\n%s", kind, block)
		}
	}
}

// loseAnswers applies every other delivery and then cuts the connection
// before the answer, as a network failure or a crash after the commit
// would: the server sends the same entries again and the receiver must
// apply them once.
func loseAnswers(n *atomic.Int64) func(http.Handler) http.Handler {
	return func(h http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			rec := httptest.NewRecorder()
			h.ServeHTTP(rec, r)
			if n.Add(1)%2 == 1 {
				conn, _, err := http.NewResponseController(w).Hijack()
				if err == nil {
					conn.Close()
					return
				}
			}
			for k, v := range rec.Header() {
				w.Header()[k] = v
			}
			w.WriteHeader(rec.Code)
			w.Write(rec.Body.Bytes())
		})
	}
}

func TestWalletFlowWithLostWebhookAnswers(t *testing.T) {
	url := newServer(t)
	var n atomic.Int64
	out, err := runFlow(t, url, "lost", loseAnswers(&n))
	if err != nil {
		t.Fatalf("%v\n%s", err, out)
	}
	checkBalances(t, client(t, url), "lost")
	if n.Load() < 2 {
		t.Fatalf("only %d deliveries", n.Load())
	}
	if strings.Contains(out, " 0 entries delivered again and skipped") {
		t.Fatalf("no delivery came again:\n%s", out)
	}
}

// A webhook that never catches up fails the run, which still removes its
// endpoint.
func TestWalletFlowFailsWhenTheWebhookLags(t *testing.T) {
	url := newServer(t)
	dead := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusServiceUnavailable)
	}))
	defer dead.Close()
	out, err := runFlow(t, url, "lag", nil, "-hook-url", dead.URL+"/hook", "-hook-wait", "300ms")
	if err == nil || !strings.Contains(err.Error(), "step 6") || !strings.Contains(err.Error(), "the webhook delivered through entry 0") {
		t.Fatalf("err %v\n%s", err, out)
	}
	hooks, err := client(t, url).ListWebhooks(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if len(hooks.Webhooks) != 0 {
		t.Fatalf("endpoint left behind: %+v", hooks.Webhooks)
	}
}

// A key without the admin permission cannot register the webhook, and the
// run stops before it writes anything.
func TestWalletFlowRefusedWithoutAdmin(t *testing.T) {
	const narrow = "wallet-test-narrow-key-0123"
	url := newServer(t, func(c *api.Config) {
		c.Keys = []api.KeySpec{{ID: "app", Secret: narrow,
			Permissions: []api.Permission{api.PermRead, api.PermWrite, api.PermReconcile}}}
	})
	out, err := runFlow(t, url, "noadmin", nil, "-token", narrow)
	if err == nil || !strings.Contains(err.Error(), "registering the webhook") || !ledgerd.IsCode(err, ledgerd.CodePermissionDenied) {
		t.Fatalf("err %v\n%s", err, out)
	}
	if _, err := client(t, url).GetAccount(context.Background(), "bank-noadmin"); !ledgerd.IsCode(err, ledgerd.CodeNotFound) {
		t.Fatalf("the run went on without its webhook: %v", err)
	}
}

// With LEDGERD_ADMIN_TOKEN set on the server, as in a container, the API
// key registers the webhook and the admin token is used only for the
// invariant check under /v1/admin. Without the token the run fails there,
// at its last step, and still removes its endpoint.
func TestWalletFlowWithAdminToken(t *testing.T) {
	url := newServer(t, func(c *api.Config) { c.AdminToken = testAdminToken })
	out, err := runFlow(t, url, "tok", nil, "-admin-token", testAdminToken)
	if err != nil || !strings.Contains(out, "ok: true") || !strings.Contains(out, "Done: run tok") {
		t.Fatalf("err %v\n%s", err, out)
	}
	checkBalances(t, client(t, url), "tok")
	out, err = runFlow(t, url, "notok", nil)
	if err == nil || !strings.Contains(err.Error(), "step 8") || !ledgerd.IsCode(err, ledgerd.CodeUnauthenticated) {
		t.Fatalf("err %v\n%s", err, out)
	}
	hooks, err := client(t, url).ListWebhooks(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if len(hooks.Webhooks) != 0 {
		t.Fatalf("endpoints left behind: %+v", hooks.Webhooks)
	}
}

func TestParse(t *testing.T) {
	t.Setenv("LEDGERD_URL", "http://ledger.test:8080")
	t.Setenv("LEDGERD_API_KEY", "env-key")
	t.Setenv("LEDGERD_ADMIN_TOKEN", "")
	c, err := parse([]string{"-run", "x1"})
	if err != nil {
		t.Fatal(err)
	}
	if c.server != "http://ledger.test:8080" || c.token != "env-key" || c.adminToken != "env-key" || c.run != "x1" {
		t.Fatalf("config %+v", c)
	}
	t.Setenv("LEDGERD_ADMIN_TOKEN", "admin")
	if c, _ := parse(nil); c.adminToken != "admin" || c.run == "" {
		t.Fatalf("config %+v", c)
	}
	for _, args := range [][]string{{"extra"}, {"-run", ""}, {"-run", "a/b"}, {"-run", "a b"}, {"-nope"}} {
		if _, err := parse(args); err == nil {
			t.Errorf("parse(%q) accepted", args)
		}
	}
}

func TestCents(t *testing.T) {
	for v, want := range map[int64]string{0: "0.00", 5: "0.05", 150: "1.50", -150: "-1.50", -5: "-0.05", 1234567: "12345.67"} {
		if got := cents(v); got != want {
			t.Errorf("cents(%d) = %q, want %q", v, got, want)
		}
	}
}

const secret = "whsec_wallet_test_0123456789abcdef"

func signed(t *testing.T, r *receiver, body []byte, at time.Time, key string) int {
	t.Helper()
	req := httptest.NewRequest(http.MethodPost, "/hook", bytes.NewReader(body))
	if key != "" {
		req.Header.Set(signatureHeader, webhook.Sign(key, at, body))
	}
	w := httptest.NewRecorder()
	r.ServeHTTP(w, req)
	return w.Code
}

func deliveryOf(t *testing.T, entries ...ledgerd.FeedEntry) []byte {
	t.Helper()
	b, err := json.Marshal(delivery{ID: "x", Endpoint: "wallet", Entries: entries})
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func entry(seq uint64, kind string, lines ...ledgerd.Line) ledgerd.FeedEntry {
	return ledgerd.FeedEntry{Entry: ledgerd.Entry{Seq: seq, Kind: kind, TransferID: "t" + string(rune('0'+seq)), Currency: "USD", Lines: lines}}
}

// The receiver accepts what the server's signer signs, refuses the rest,
// applies each entry once whatever order deliveries repeat in, and keeps
// to the accounts it follows.
func TestReceiver(t *testing.T) {
	now := time.Unix(1_900_000_000, 0)
	r := newReceiver(secret, func() time.Time { return now })
	r.follow("alice", ledgerd.Credit, true)
	r.follow("bank", ledgerd.Debit, false)

	topup := entry(1, "posted", ledgerd.Line{Account: "bank", Direction: ledgerd.Debit, Posted: 1000},
		ledgerd.Line{Account: "alice", Direction: ledgerd.Credit, Posted: 1000})
	hold := entry(2, "pending", ledgerd.Line{Account: "alice", Direction: ledgerd.Debit, Pending: 300},
		ledgerd.Line{Account: "shop", Direction: ledgerd.Credit, Pending: 300})
	void := entry(3, "void_pending", ledgerd.Line{Account: "alice", Direction: ledgerd.Debit, Pending: -300},
		ledgerd.Line{Account: "shop", Direction: ledgerd.Credit, Pending: -300})

	for _, c := range []struct {
		name string
		body []byte
		at   time.Time
		key  string
		want int
	}{
		{"first", deliveryOf(t, topup, hold), now, secret, 200},
		{"again", deliveryOf(t, topup, hold), now, secret, 200},
		{"overlapping", deliveryOf(t, hold, void), now.Add(-time.Minute), secret, 200},
		{"unsigned", deliveryOf(t, topup), now, "", 401},
		{"other secret", deliveryOf(t, topup), now, "whsec_other_0123456789abcdef", 401},
		{"stale", deliveryOf(t, topup), now.Add(-6 * time.Minute), secret, 401},
		{"not json", []byte(`{"entries":`), now, secret, 400},
		{"too large", bytes.Repeat([]byte(" "), maxDelivery+1), now, secret, 413},
	} {
		if got := signed(t, r, c.body, c.at, c.key); got != c.want {
			t.Errorf("%s: answered %d, want %d", c.name, got, c.want)
		}
	}
	if got := r.totals("alice"); got != (totals{CreditsPosted: 1000, DebitsPending: 0}) {
		t.Fatalf("alice %+v", got)
	}
	if got := r.totals("bank"); got != (totals{DebitsPosted: 1000}) {
		t.Fatalf("bank %+v", got)
	}
	if got := r.totals("shop"); got != (totals{}) {
		t.Fatalf("shop is not followed: %+v", got)
	}
	deliveries, dups, refused := r.stats()
	if deliveries != 3 || dups != 3 || refused != 5 {
		t.Fatalf("deliveries %d, duplicates %d, refused %d", deliveries, dups, refused)
	}
	ns := r.noticesFor("alice")
	if len(ns) != 3 || ns[0].Posted != 1000 || ns[1].Pending != -300 || ns[2].Pending != 300 || ns[2].Kind != "void_pending" {
		t.Fatalf("notices %+v", ns)
	}
	if len(r.noticesFor("bank")) != 0 {
		t.Fatal("the bank is not a wallet")
	}
	if err := r.waitFor(3, time.Second); err != nil {
		t.Fatal(err)
	}
	if err := r.waitFor(4, 20*time.Millisecond); err == nil || !strings.Contains(err.Error(), "through entry 3") {
		t.Fatalf("waitFor past the end: %v", err)
	}
	// A wait ends as soon as the entry arrives.
	done := make(chan error)
	go func() { done <- r.waitFor(4, 10*time.Second) }()
	time.Sleep(10 * time.Millisecond)
	if got := signed(t, r, deliveryOf(t, entry(4, "posted")), now, secret); got != 200 {
		t.Fatal(got)
	}
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}

// verify agrees with the server's own signer on malformed headers too.
func TestVerify(t *testing.T) {
	now := time.Unix(1_900_000_000, 0)
	body := []byte(`{"entries":[]}`)
	good := webhook.Sign(secret, now, body)
	_, mac, _ := strings.Cut(good, ",v1=")
	for h, want := range map[string]error{
		good:                                         nil,
		"t=1900000000,v1=00," + "v1=" + mac:          errNoSignature,
		"v0=abc,t=1900000000,v1=" + mac:              nil,
		"t=1900000001,v1=" + mac:                     errBadSignature,
		"t=1900000000":                               errNoSignature,
		"t=1900000000,t=1900000000,v1=" + mac:        errNoSignature,
		"t=x,v1=" + mac:                              errNoSignature,
		"t=1900000000,v1":                            errNoSignature,
		"t=99999999999999999999,v1=" + mac:           errNoSignature,
		"t=1900000000,v1=" + strings.Repeat("0", 64): errBadSignature,
	} {
		if got := verify(secret, h, body, now, time.Minute); got != want {
			t.Errorf("verify(%q) = %v, want %v", h, got, want)
		}
	}
}
