package main

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"runtime"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/laiwf94/ledgerd/internal/api"
	"github.com/laiwf94/ledgerd/internal/ledger"
	"github.com/laiwf94/ledgerd/internal/metrics"
)

const benchKey = "ledgerbench-test-key-0123456789"

// startLedgerd runs ledgerd's API in process over a data directory, as the
// binary does, and returns its URL.
func startLedgerd(t *testing.T) string {
	t.Helper()
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	reg := metrics.New()
	l, err := ledger.Open(ledger.Options{Dir: t.TempDir(), Logger: log, Metrics: reg})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { l.Close() })
	s, err := api.New(api.Config{Ledger: l, APIKeys: []string{benchKey}, Logger: log, Metrics: reg})
	if err != nil {
		t.Fatal(err)
	}
	srv := httptest.NewServer(s)
	t.Cleanup(srv.Close)
	return srv.URL
}

// get reads a JSON answer from the server.
func get(t *testing.T, url string, out any) {
	t.Helper()
	req, _ := http.NewRequest(http.MethodGet, url, nil)
	req.Header.Set("Authorization", "Bearer "+benchKey)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(resp.Body)
	if resp.StatusCode != 200 {
		t.Fatalf("GET %s: %d %s", url, resp.StatusCode, body)
	}
	if err := json.Unmarshal(body, out); err != nil {
		t.Fatal(err)
	}
}

// checkLedger asserts that the journal holds entries entries, the
// invariant checker passes, and the accounts' balances sum to zero.
func checkLedger(t *testing.T, base string, ids []string, entries uint64) {
	t.Helper()
	var feed struct {
		HeadSeq uint64 `json:"head_seq"`
	}
	get(t, base+"/v1/entries?limit=1", &feed)
	if feed.HeadSeq != entries {
		t.Fatalf("journal head %d, want %d entries", feed.HeadSeq, entries)
	}
	var inv struct {
		OK bool `json:"ok"`
	}
	get(t, base+"/v1/admin/invariants", &inv)
	if !inv.OK {
		t.Fatal("invariant check failed")
	}
	var sum, pending int64
	for _, id := range ids {
		var a struct {
			Balance struct {
				Posted  int64 `json:"posted"`
				Pending int64 `json:"pending"`
			} `json:"balance"`
		}
		get(t, base+"/v1/accounts/"+id, &a)
		sum += a.Balance.Posted
		pending += a.Balance.Pending
	}
	if sum != 0 || pending != 0 {
		t.Fatalf("posted balances sum to %d and pending to %d", sum, pending)
	}
}

func TestWorkloadsAgainstLedgerd(t *testing.T) {
	for _, name := range workloadNames {
		t.Run(name, func(t *testing.T) {
			base := startLedgerd(t)
			tg, err := newLedgerdTarget(base, benchKey, 8, 10*time.Second)
			if err != nil {
				t.Fatal(err)
			}
			wl, err := NewWorkload(name, WorkloadConfig{Accounts: 50, Prefix: "acct-", Hot: 2, HotShare: 0.9, VoidShare: 0.3, MaxAmount: 1000})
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
			for op, s := range res.Ops {
				if len(s.Errors) != 0 {
					t.Fatalf("%s errors %v", op, s.Errors)
				}
			}
			// Each arrival of a writing workload is one journal entry,
			// or two (reserve, then post or void) for two-phase.
			want := map[string]uint64{"transfers": 200, "hot": 200, "two-phase": 400, "reads": 0}[name]
			checkLedger(t, base, wl.Accounts(), want)
			if name == "two-phase" && (res.Ops[opPost].OK == 0 || res.Ops[opVoid].OK == 0) {
				t.Fatalf("post %d void %d", res.Ops[opPost].OK, res.Ops[opVoid].OK)
			}
		})
	}
}

func TestLedgerdErrorsAreClassified(t *testing.T) {
	base := startLedgerd(t)
	good, _ := newLedgerdTarget(base, benchKey, 2, 5*time.Second)
	ctx := context.Background()
	if err := good.CreateAccounts(ctx, []string{"a", "b"}); err != nil {
		t.Fatal(err)
	}
	if err := good.CreateAccounts(ctx, []string{"a"}); errorClass(err) != "409 already_exists" {
		t.Fatalf("second open: %v (%s)", err, errorClass(err))
	}
	if err := good.Transfer(ctx, "a", "missing", 5); errorClass(err) != "404 not_found" {
		t.Fatalf("transfer to a missing account: %v (%s)", err, errorClass(err))
	}
	if err := good.Post(ctx, "tr_nope"); errorClass(err) != "404 not_found" {
		t.Fatalf("post of a missing transfer: %v (%s)", err, errorClass(err))
	}
	bad, _ := newLedgerdTarget(base, "not-the-key-0123456789", 2, 5*time.Second)
	if err := bad.Balance(ctx, "a"); errorClass(err) != "401 unauthenticated" {
		t.Fatalf("wrong key: %v (%s)", err, errorClass(err))
	}
	down, _ := newLedgerdTarget("http://127.0.0.1:1", benchKey, 2, time.Second)
	if err := down.Balance(ctx, "a"); errorClass(err) != errTransport {
		t.Fatalf("no server: %v (%s)", err, errorClass(err))
	}
	if _, err := newLedgerdTarget("localhost:8080", benchKey, 1, time.Second); err == nil {
		t.Fatal("URL without a scheme accepted")
	}
}

func TestTransferBodyIsValidJSON(t *testing.T) {
	tg, _ := newLedgerdTarget("http://x", benchKey, 1, time.Second)
	for _, pending := range []bool{false, true} {
		var spec ledger.TransferSpec
		dec := json.NewDecoder(bytes.NewReader(tg.transferBody(`we"ird`, "b\\c", 42, pending)))
		dec.DisallowUnknownFields()
		if err := dec.Decode(&spec); err != nil {
			t.Fatal(err)
		}
		if spec.Currency != "USD" || spec.Pending != pending || len(spec.Postings) != 2 ||
			spec.Postings[0].Account != `we"ird` || spec.Postings[0].Direction != ledger.Debit || spec.Postings[0].Amount != 42 ||
			spec.Postings[1].Account != "b\\c" || spec.Postings[1].Direction != ledger.Credit || spec.Postings[1].Amount != 42 {
			t.Fatalf("decoded %+v", spec)
		}
		if pending && spec.TimeoutSeconds != pendingTimeout {
			t.Fatalf("timeout %d", spec.TimeoutSeconds)
		}
	}
}

func TestCommandEndToEnd(t *testing.T) {
	base := startLedgerd(t)
	out := t.TempDir() + "/report.json"
	var stdout, stderr bytes.Buffer
	args := []string{"-url", base, "-key", benchKey, "-workload", "two-phase", "-rate", "300", "-arrival", "poisson",
		"-duration", "300ms", "-warmup", "100ms", "-workers", "4", "-accounts", "20", "-prefix", "e2e-", "-json", out}
	if runtime.GOOS == "linux" {
		args = append(args, "-pid", strconv.Itoa(os.Getpid()))
	}
	if code := run(context.Background(), args, &stdout, &stderr); code != 0 {
		t.Fatalf("exit %d\nstdout: %s\nstderr: %s", code, &stdout, &stderr)
	}
	text := stdout.String()
	for _, want := range []string{"ledgerd two-phase, open loop at 300/s (poisson), 4 workers", "throughput", "arrival", "reserve", "p99.9"} {
		if !strings.Contains(text, want) {
			t.Fatalf("summary lacks %q:\n%s", want, text)
		}
	}
	b, err := os.ReadFile(out)
	if err != nil {
		t.Fatal(err)
	}
	var rep Report
	if err := json.Unmarshal(b, &rep); err != nil {
		t.Fatal(err)
	}
	if rep.Target != "ledgerd" || rep.Workload != "two-phase" || rep.Mode != "open" || rep.Accounts != 20 ||
		rep.Offered == 0 || rep.Completed != rep.Offered || rep.Latency.Count != rep.Completed ||
		rep.Ops["reserve"].OK != rep.Completed || len(rep.Latency.Buckets) == 0 || rep.Host.CPUs < 1 {
		t.Fatalf("report %s", b)
	}
	l := rep.Latency
	if !(l.MinUS <= l.P50US && l.P50US <= l.P90US && l.P90US <= l.P99US && l.P99US <= l.P999US && l.P999US <= l.MaxUS) {
		t.Fatalf("quantiles out of order: %+v", l)
	}
	var n uint64
	for _, b := range l.Buckets {
		n += b[1]
	}
	if n != l.Count {
		t.Fatalf("buckets hold %d values, count %d", n, l.Count)
	}
	if runtime.GOOS == "linux" && (rep.RSS == nil || rep.RSS.PeakBytes == 0 || rep.RSS.HighWaterBytes < rep.RSS.PeakBytes || rep.RSS.Error != "") {
		t.Fatalf("rss %+v", rep.RSS)
	}
	// The same prefix again: the accounts exist, so setup fails.
	stdout.Reset()
	stderr.Reset()
	if code := run(context.Background(), args, &stdout, &stderr); code != 1 || !strings.Contains(stderr.String(), "409 already_exists") {
		t.Fatalf("rerun: exit %d, stderr %s", code, &stderr)
	}
}

func TestCommandJSONToStdout(t *testing.T) {
	base := startLedgerd(t)
	var stdout, stderr bytes.Buffer
	args := []string{"-url", base, "-key", benchKey, "-rate", "0", "-duration", "200ms", "-warmup", "0s",
		"-workers", "2", "-accounts", "10", "-json", "-"}
	if code := run(context.Background(), args, &stdout, &stderr); code != 0 {
		t.Fatalf("exit %d: %s", code, &stderr)
	}
	var rep Report
	if err := json.Unmarshal(stdout.Bytes(), &rep); err != nil {
		t.Fatalf("stdout is not only the report: %v\n%s", err, &stdout)
	}
	if rep.Mode != "closed" || rep.Completed == 0 || rep.Failed != 0 || !strings.Contains(stderr.String(), "closed loop") {
		t.Fatalf("report %+v, stderr %s", rep, &stderr)
	}
}

func TestCommandFailsWhenArrivalsFail(t *testing.T) {
	// A server that accepts accounts and refuses every transfer.
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/v1/accounts" {
			w.WriteHeader(http.StatusCreated)
			return
		}
		w.WriteHeader(http.StatusServiceUnavailable)
		io.WriteString(w, `{"error":{"code":"unavailable","message":"storage failed"}}`)
	}))
	defer srv.Close()
	var stdout, stderr bytes.Buffer
	args := []string{"-url", srv.URL, "-key", benchKey, "-rate", "100", "-duration", "100ms", "-warmup", "0s", "-accounts", "5"}
	if code := run(context.Background(), args, &stdout, &stderr); code != 1 {
		t.Fatalf("exit %d", code)
	}
	if !strings.Contains(stdout.String(), "transfer: 10 × 503 unavailable") {
		t.Fatalf("summary:\n%s", &stdout)
	}
}

func TestFlags(t *testing.T) {
	t.Setenv("LEDGERD_API_KEY", "")
	bad := map[string][]string{
		"no API key":           {},
		"unknown target":       {"-key", "k", "-target", "other"},
		"-rate":                {"-key", "k", "-rate", "-1"},
		"-duration":            {"-key", "k", "-duration", "0s"},
		"-warmup":              {"-key", "k", "-warmup", "-1s"},
		"-workers":             {"-key", "k", "-workers", "0"},
		"-timeout":             {"-key", "k", "-timeout", "0s"},
		"-pid":                 {"-key", "k", "-pid", "-3"},
		"unknown -arrival":     {"-key", "k", "-arrival", "bursty"},
		"unexpected argument":  {"-key", "k", "extra"},
		"unknown workload":     {"-key", "k", "-workload", "mixed"},
		"hot accounts":         {"-key", "k", "-workload", "hot", "-hot", "0"},
		"is not an http":       {"-key", "k", "-url", "ftp://x"},
		"flag provided but no": {"-nope"},
	}
	for want, args := range bad {
		var stdout, stderr bytes.Buffer
		if code := run(context.Background(), args, &stdout, &stderr); code != 2 || !strings.Contains(stderr.String(), want) {
			t.Fatalf("%v: exit %d, stderr %q, want %q", args, code, &stderr, want)
		}
	}
	t.Setenv("LEDGERD_API_KEY", "from-env")
	o, err := parseFlags(nil, io.Discard)
	if err != nil {
		t.Fatal(err)
	}
	if o.key != "from-env" || !strings.HasPrefix(o.wl.Prefix, "lb-") || o.run.Rate != 1000 || o.run.Workers != 64 || o.run.Poisson {
		t.Fatalf("defaults %+v", o)
	}
	var stdout, stderr bytes.Buffer
	if code := run(context.Background(), []string{"-h"}, &stdout, &stderr); code != 0 || !strings.Contains(stderr.String(), "-workload") {
		t.Fatalf("-h: exit %d, %s", code, &stderr)
	}
}
