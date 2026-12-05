package main

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"math/big"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"
)

// fakeFormance is the part of Formance Ledger's v2 API the adapter uses,
// with its rules: addresses must match the address pattern, a ledger is
// created once, a transaction is refused when a source other than world
// would go negative unless force is set, and errors are
// {"errorCode", "errorMessage"}.
type fakeFormance struct {
	mu       sync.Mutex
	ledgers  map[string]bool
	accounts map[string]bool // ledger/address with metadata
	balances map[string]*big.Int
	txs      int
	unforced int // transactions sent without force
}

func newFakeFormance() *fakeFormance {
	return &fakeFormance{ledgers: map[string]bool{}, accounts: map[string]bool{}, balances: map[string]*big.Int{}}
}

func ferr(w http.ResponseWriter, status int, code string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	json.NewEncoder(w).Encode(map[string]string{"errorCode": code, "errorMessage": code})
}

func (f *fakeFormance) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if r.URL.Path == "/_info" && r.Method == http.MethodGet {
		io.WriteString(w, `{"server":"ledger","version":"fake"}`)
		return
	}
	parts := strings.Split(strings.TrimPrefix(r.URL.Path, "/"), "/")
	if len(parts) < 2 || parts[0] != "v2" || !formanceLedgerName.MatchString(parts[1]) {
		ferr(w, 404, "NOT_FOUND")
		return
	}
	ledger := parts[1]
	if len(parts) == 2 && r.Method == http.MethodPost {
		if f.ledgers[ledger] {
			ferr(w, 400, "LEDGER_ALREADY_EXISTS")
			return
		}
		f.ledgers[ledger] = true
		w.WriteHeader(http.StatusNoContent)
		return
	}
	if !f.ledgers[ledger] {
		ferr(w, 404, "LEDGER_NOT_FOUND")
		return
	}
	switch {
	case len(parts) == 5 && parts[2] == "accounts" && parts[4] == "metadata" && r.Method == http.MethodPost:
		var md map[string]string
		if err := json.NewDecoder(r.Body).Decode(&md); err != nil || len(md) == 0 || !formanceAddress.MatchString(parts[3]) {
			ferr(w, 400, "VALIDATION")
			return
		}
		f.accounts[ledger+"/"+parts[3]] = true
		w.WriteHeader(http.StatusNoContent)
	case len(parts) == 4 && parts[2] == "accounts" && r.Method == http.MethodGet:
		if r.URL.Query().Get("expand") != "volumes" {
			ferr(w, 400, "VALIDATION")
			return
		}
		b := f.balances[ledger+"/"+parts[3]]
		if b == nil {
			b = new(big.Int)
		}
		json.NewEncoder(w).Encode(map[string]any{"data": map[string]any{"address": parts[3], "volumes": map[string]any{"USD/2": map[string]any{"balance": b}}}})
	case len(parts) == 3 && parts[2] == "transactions" && r.Method == http.MethodPost:
		var tx struct {
			Postings []struct {
				Source, Destination, Asset string
				Amount                     *big.Int
			} `json:"postings"`
		}
		dec := json.NewDecoder(r.Body)
		dec.DisallowUnknownFields()
		if err := dec.Decode(&tx); err != nil || len(tx.Postings) == 0 {
			ferr(w, 400, "VALIDATION")
			return
		}
		force := r.URL.Query().Get("force") == "true"
		if !force {
			f.unforced++
		}
		next := map[string]*big.Int{}
		bal := func(a string) *big.Int {
			k := ledger + "/" + a
			if b, ok := next[k]; ok {
				return b
			}
			b := new(big.Int)
			if old := f.balances[k]; old != nil {
				b.Set(old)
			}
			next[k] = b
			return b
		}
		for _, p := range tx.Postings {
			if !formanceAddress.MatchString(p.Source) || !formanceAddress.MatchString(p.Destination) || p.Asset != "USD/2" || p.Amount == nil || p.Amount.Sign() < 0 {
				ferr(w, 400, "VALIDATION")
				return
			}
			bal(p.Source).Sub(bal(p.Source), p.Amount)
			bal(p.Destination).Add(bal(p.Destination), p.Amount)
			if !force && p.Source != "world" && bal(p.Source).Sign() < 0 {
				ferr(w, 400, "INSUFFICIENT_FUND")
				return
			}
		}
		for k, v := range next {
			f.balances[k] = v
		}
		f.txs++
		f.mu.Unlock()
		defer f.mu.Lock()
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		io.WriteString(w, `{"data":{"id":1}}`)
	default:
		ferr(w, 404, "NOT_FOUND")
	}
}

// check asserts that the ledger's balances sum to zero, the escrow
// accounts are empty, every ID was created and every transaction forced.
func (f *fakeFormance) check(t *testing.T, ledger string, ids []string) {
	t.Helper()
	f.mu.Lock()
	defer f.mu.Unlock()
	sum := new(big.Int)
	for k, b := range f.balances {
		if !strings.HasPrefix(k, ledger+"/") {
			continue
		}
		sum.Add(sum, b)
		if strings.Contains(k, ":hold:") && b.Sign() != 0 {
			t.Fatalf("escrow %s holds %s after every hold was finished", k, b)
		}
	}
	if sum.Sign() != 0 {
		t.Fatalf("balances sum to %s", sum)
	}
	for _, id := range ids {
		if !f.accounts[ledger+"/"+id] {
			t.Fatalf("account %s was never created", id)
		}
	}
	if f.unforced != 0 {
		t.Fatalf("%d transactions sent without force", f.unforced)
	}
}

func TestWorkloadsAgainstFormance(t *testing.T) {
	for _, name := range workloadNames {
		t.Run(name, func(t *testing.T) {
			fake := newFakeFormance()
			srv := httptest.NewServer(fake)
			defer srv.Close()
			tg, err := newFormanceTarget(srv.URL, "bench", "", 8, 10*time.Second)
			if err != nil {
				t.Fatal(err)
			}
			if err := tg.Ready(context.Background()); err != nil {
				t.Fatal(err)
			}
			wl, err := NewWorkload(name, WorkloadConfig{Accounts: 50, Prefix: "lb-x1-", Hot: 2, HotShare: 0.9, VoidShare: 0.3, MaxAmount: 1000})
			if err != nil {
				t.Fatal(err)
			}
			if err := tg.CreateAccounts(context.Background(), wl.Accounts()); err != nil {
				t.Fatal(err)
			}
			cfg := RunConfig{Rate: 400, Duration: 500 * time.Millisecond, Workers: 8, Drain: 10 * time.Second, Seed: 2}
			res, err := Run(context.Background(), cfg, tg, wl)
			if err != nil {
				t.Fatal(err)
			}
			if res.Offered != 200 || res.Completed != 200 || res.Failed != 0 || res.Unsent != 0 {
				t.Fatalf("offered %d completed %d failed %d unsent %d, ops %+v", res.Offered, res.Completed, res.Failed, res.Unsent, res.Ops)
			}
			// One transaction per transfer, two per hold.
			want := map[string]int{"transfers": 200, "hot": 200, "two-phase": 400, "reads": 0}[name]
			if fake.txs != want {
				t.Fatalf("%d transactions, want %d", fake.txs, want)
			}
			if name == "two-phase" && (res.Ops[opPost].OK == 0 || res.Ops[opVoid].OK == 0) {
				t.Fatalf("post %d void %d", res.Ops[opPost].OK, res.Ops[opVoid].OK)
			}
			fake.check(t, "bench", wl.Accounts())

			// A second run on the same ledger finds it already there.
			tg2, _ := newFormanceTarget(srv.URL+"/", "bench", "", 2, time.Second)
			if err := tg2.CreateAccounts(context.Background(), []string{"lb-x2-0"}); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestFormanceHolds(t *testing.T) {
	fake := newFakeFormance()
	srv := httptest.NewServer(fake)
	defer srv.Close()
	tg, _ := newFormanceTarget(srv.URL, "holds", "", 2, 5*time.Second)
	ctx := context.Background()
	if err := tg.CreateAccounts(ctx, []string{"a", "b"}); err != nil {
		t.Fatal(err)
	}
	balance := func(a string) int64 {
		fake.mu.Lock()
		defer fake.mu.Unlock()
		if b := fake.balances["holds/"+a]; b != nil {
			return b.Int64()
		}
		return 0
	}
	posted, err := tg.Reserve(ctx, "a", "b", 70)
	if err != nil {
		t.Fatal(err)
	}
	voided, err := tg.Reserve(ctx, "a", "b", 30)
	if err != nil {
		t.Fatal(err)
	}
	if posted == voided || !strings.HasPrefix(posted, "a:hold:") || balance("a") != -100 || balance(posted) != 70 {
		t.Fatalf("holds %q %q, a %d", posted, voided, balance("a"))
	}
	if err := tg.Post(ctx, posted); err != nil {
		t.Fatal(err)
	}
	if err := tg.Void(ctx, voided); err != nil {
		t.Fatal(err)
	}
	if balance("a") != -70 || balance("b") != 70 || balance(posted) != 0 || balance(voided) != 0 {
		t.Fatalf("a %d b %d", balance("a"), balance("b"))
	}
	// A hold is finished once, and an unknown one not at all.
	for _, id := range []string{posted, voided, "a:hold:999"} {
		if err := tg.Post(ctx, id); err == nil || !strings.Contains(err.Error(), "no open hold") {
			t.Fatalf("post %s again: %v", id, err)
		}
	}
	if err := tg.Balance(ctx, "b"); err != nil {
		t.Fatal(err)
	}
}

func TestFormanceErrorsAndValidation(t *testing.T) {
	fake := newFakeFormance()
	var auth []string
	var mu sync.Mutex
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		auth = append(auth, r.Header.Get("Authorization"))
		mu.Unlock()
		fake.ServeHTTP(w, r)
	}))
	defer srv.Close()
	ctx := context.Background()
	tg, _ := newFormanceTarget(srv.URL, "errs", "tok", 2, 5*time.Second)
	// Before the ledger exists, its error code is reported.
	err := tg.Transfer(ctx, "a", "b", 1)
	if se, ok := err.(*StatusError); !ok || se.Class() != "404 LEDGER_NOT_FOUND" {
		t.Fatalf("transfer on a missing ledger: %v", err)
	}
	if err := tg.CreateAccounts(ctx, []string{"a", "bad address"}); err == nil || !strings.Contains(err.Error(), "not a Formance address") {
		t.Fatalf("bad address: %v", err)
	}
	if err := tg.CreateAccounts(ctx, []string{"a", "b"}); err != nil {
		t.Fatal(err)
	}
	if err := tg.Transfer(ctx, "a", "b", 5); err != nil {
		t.Fatal(err)
	}
	mu.Lock()
	for _, h := range auth {
		if h != "Bearer tok" {
			t.Fatalf("authorization %q", h)
		}
	}
	mu.Unlock()
	// Without a key no Authorization header is sent.
	open, _ := newFormanceTarget(srv.URL, "errs", "", 2, 5*time.Second)
	mu.Lock()
	auth = nil
	mu.Unlock()
	open.Balance(ctx, "a")
	if auth[0] != "" {
		t.Fatalf("authorization %q without a key", auth[0])
	}
	// A failure that is not the ledger existing stops setup.
	down := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { ferr(w, 503, "BACKEND") }))
	defer down.Close()
	tg3, _ := newFormanceTarget(down.URL, "x", "", 2, 5*time.Second)
	if err := tg3.CreateAccounts(ctx, []string{"a"}); err == nil || !strings.Contains(err.Error(), "503 BACKEND") {
		t.Fatalf("create on a failing server: %v", err)
	}
	if err := tg3.Ready(ctx); err == nil {
		t.Fatal("a failing server is ready")
	}
	for _, name := range []string{"", "has space", strings.Repeat("x", 64)} {
		if _, err := newFormanceTarget(srv.URL, name, "", 1, time.Second); err == nil {
			t.Fatalf("ledger name %q accepted", name)
		}
	}
	if _, err := newFormanceTarget("ftp://x", "l", "", 1, time.Second); err == nil {
		t.Fatal("ftp URL accepted")
	}
}

func TestFormanceTransactionBody(t *testing.T) {
	tg, _ := newFormanceTarget("http://x", "l", "", 1, time.Second)
	b := tg.transactionBody(`we"ird`, "b:hold:1", 42)
	var tx struct {
		Postings []struct {
			Source      string `json:"source"`
			Destination string `json:"destination"`
			Amount      int64  `json:"amount"`
			Asset       string `json:"asset"`
		} `json:"postings"`
	}
	dec := json.NewDecoder(bytes.NewReader(b))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&tx); err != nil {
		t.Fatalf("%s: %v", b, err)
	}
	if len(tx.Postings) != 1 || tx.Postings[0].Source != `we"ird` || tx.Postings[0].Destination != "b:hold:1" || tx.Postings[0].Amount != 42 || tx.Postings[0].Asset != "USD/2" {
		t.Fatalf("%s", b)
	}
}

func TestCommandAgainstFormance(t *testing.T) {
	fake := newFakeFormance()
	srv := httptest.NewServer(fake)
	defer srv.Close()
	t.Setenv("LEDGERD_API_KEY", "")
	var stdout, stderr bytes.Buffer
	args := []string{"-target", "formance", "-url", srv.URL, "-ledger", "cmd", "-workload", "transfers", "-rate", "200",
		"-duration", "200ms", "-warmup", "0s", "-workers", "4", "-accounts", "10"}
	if code := run(context.Background(), args, &stdout, &stderr); code != 0 {
		t.Fatalf("exit %d\nstdout: %s\nstderr: %s", code, &stdout, &stderr)
	}
	if !strings.Contains(stdout.String(), "formance transfers, open loop at 200/s") || fake.txs != 40 {
		t.Fatalf("%d transactions, summary:\n%s", fake.txs, &stdout)
	}
}
