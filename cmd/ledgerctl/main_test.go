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
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"testing"
	"time"

	ledgerd "github.com/laiwf94/ledgerd/client/go"
	"github.com/laiwf94/ledgerd/internal/api"
	"github.com/laiwf94/ledgerd/internal/ledger"
	"github.com/laiwf94/ledgerd/internal/metrics"
)

const testToken = "ledgerctl-test-key-0123456789"

// server is a real ledgerd: the API and a ledger on disk, over HTTP.
type server struct {
	l         *ledger.Ledger
	url       string
	backupDir string
}

func newServer(t *testing.T, follower bool) *server {
	t.Helper()
	log := slog.New(slog.NewJSONHandler(io.Discard, nil))
	reg := metrics.New()
	now := time.Date(2030, 3, 1, 9, 0, 0, 0, time.UTC)
	l, err := ledger.Open(ledger.Options{Dir: t.TempDir(), Clock: func() time.Time { return now }, SweepInterval: -1,
		Logger: log, Metrics: reg, SegmentBytes: 4096, SnapshotEvery: 1 << 20, Follower: follower})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { l.Close() })
	spec := api.KeySpec{ID: "ops", Secret: "ops-key-0123456789abcdef", Permissions: api.AllPermissions}
	backups := t.TempDir()
	s, err := api.New(api.Config{Ledger: l, APIKeys: []string{testToken}, Logger: log, Metrics: reg,
		BackupDir: backups, ReadWait: -1,
		LoadKeys: func() ([]api.KeySpec, error) { return []api.KeySpec{spec}, nil }})
	if err != nil {
		t.Fatal(err)
	}
	srv := httptest.NewServer(s)
	t.Cleanup(srv.Close)
	return &server{l: l, url: srv.URL, backupDir: backups}
}

// result is one run of ledgerctl.
type result struct {
	code           int
	stdout, stderr string
}

// ctl runs ledgerctl against url with the test token in its environment.
func ctl(t *testing.T, url, stdin string, args ...string) result {
	t.Helper()
	getenv := func(k string) string {
		switch k {
		case "LEDGERD_URL":
			return url
		case "LEDGERD_TOKEN":
			return testToken
		}
		return ""
	}
	var out, errb bytes.Buffer
	code := run(context.Background(), args, getenv, strings.NewReader(stdin), &out, &errb)
	return result{code, out.String(), errb.String()}
}

// ok runs ledgerctl and fails the test unless it exits 0.
func ok(t *testing.T, url string, args ...string) string {
	t.Helper()
	r := ctl(t, url, "", args...)
	if r.code != exitOK {
		t.Fatalf("ledgerctl %q: exit %d\nstdout:\n%s\nstderr:\n%s", args, r.code, r.stdout, r.stderr)
	}
	return r.stdout
}

// okJSON runs ledgerctl with -o json and decodes its output into v.
func okJSON(t *testing.T, url string, v any, args ...string) {
	t.Helper()
	out := ok(t, url, append(args, "-o", "json")...)
	dec := json.NewDecoder(strings.NewReader(out))
	dec.DisallowUnknownFields()
	if err := dec.Decode(v); err != nil {
		t.Fatalf("ledgerctl %q: decoding %q: %v", args, out, err)
	}
}

// fails runs ledgerctl and checks it exits with code.
func fails(t *testing.T, url string, code int, stdin string, args ...string) result {
	t.Helper()
	r := ctl(t, url, stdin, args...)
	if r.code != code {
		t.Fatalf("ledgerctl %q: exit %d, want %d\nstdout:\n%s\nstderr:\n%s", args, r.code, code, r.stdout, r.stderr)
	}
	return r
}

// has fails the test unless out matches every pattern.
func has(t *testing.T, out string, patterns ...string) {
	t.Helper()
	for _, p := range patterns {
		if !regexp.MustCompile(p).MatchString(out) {
			t.Errorf("output does not match %q:\n%s", p, out)
		}
	}
}

func TestAccounts(t *testing.T) {
	s := newServer(t, false)
	var a ledgerd.Account
	okJSON(t, s.url, &a, "accounts", "create", "cash", "-currency", "USD", "-normal", "debit", "-meta", "kind=asset")
	if a.ID != "cash" || a.NormalBalance != ledgerd.Debit || a.Metadata["kind"] != "asset" || a.Exponent != 2 {
		t.Fatalf("created %+v", a)
	}
	// Flags may follow the ID, and global flags may sit among them.
	out := ok(t, s.url, "accounts", "create", "merchant", "-o", "table", "-currency", "USD", "-normal", "credit", "-non-negative")
	has(t, out, `id:\s+merchant`, `currency:\s+USD \(exponent 2\)`, `normal balance:\s+credit`, `flags:\s+non-negative`, `status:\s+open`)
	ok(t, s.url, "accounts", "create", "-currency", "EUR", "-normal", "credit", "-meta", "kind=fee", "fees")

	var page ledgerd.AccountPage
	okJSON(t, s.url, &page, "accounts", "list")
	if len(page.Accounts) != 3 || page.HasMore {
		t.Fatalf("list %+v", page)
	}
	okJSON(t, s.url, &page, "accounts", "list", "-currency", "USD")
	if len(page.Accounts) != 2 {
		t.Fatalf("USD accounts %+v", page.Accounts)
	}
	okJSON(t, s.url, &page, "accounts", "list", "-meta", "kind=fee")
	if len(page.Accounts) != 1 || page.Accounts[0].ID != "fees" {
		t.Fatalf("fee accounts %+v", page.Accounts)
	}
	// One page at a time: the table says how to get the next.
	r := ctl(t, s.url, "", "accounts", "list", "-limit", "2")
	if r.code != 0 || strings.Count(r.stdout, "\n") != 3 || !strings.Contains(r.stderr, "more: run again with -cursor ") {
		t.Fatalf("first page: %+v", r)
	}
	cursor := strings.Fields(strings.TrimPrefix(r.stderr, "more: run again with -cursor "))[0]
	cursor = strings.TrimSuffix(cursor, ",")
	out = ok(t, s.url, "accounts", "list", "-limit", "2", "-cursor", cursor)
	has(t, out, `(?m)^ID\s+CURRENCY\s+NORMAL\s+STATUS\s+POSTED\s+PENDING\s+AVAILABLE\s+METADATA$`, `(?m)^merchant\s+USD\s+credit\s+open\s+0\s+0\s+0\s+-$`)
	okJSON(t, s.url, &page, "accounts", "list", "-limit", "1", "-all")
	if len(page.Accounts) != 3 || page.HasMore || page.Accounts[2].ID != "merchant" {
		t.Fatalf("every page %+v", page)
	}

	// Limits, freezing and closing.
	okJSON(t, s.url, &a, "accounts", "set-limit", "merchant", "-kind", "overdraft", "-amount", "500", "-reason", "trusted")
	if a.Limits.Overdraft == nil || *a.Limits.Overdraft != 500 {
		t.Fatalf("limit %+v", a.Limits)
	}
	ok(t, s.url, "accounts", "set-limit", "merchant", "-kind", "overdraft", "-unlimited")
	out = ok(t, s.url, "accounts", "limits", "merchant")
	has(t, out, `overdraft:\s+unlimited`, `(?m)^overdraft\s+500\s+\d+\s+\S+\s+trusted$`, `(?m)^overdraft\s+unlimited\s+\d+\s+\S+\s+-$`)
	out = ok(t, s.url, "accounts", "freeze", "merchant", "-reason", "review")
	has(t, out, `status:\s+frozen \(review\)`)
	r = fails(t, s.url, exitRefused, "", "transfers", "create", "-from", "cash", "-to", "merchant", "-amount", "1", "-currency", "USD", "-o", "json")
	var refusal struct {
		Status int           `json:"status"`
		Error  ledgerd.Error `json:"error"`
	}
	if err := json.Unmarshal([]byte(r.stderr), &refusal); err != nil || refusal.Error.Code != ledgerd.CodeAccountFrozen || refusal.Status != 422 && refusal.Status != 409 {
		t.Fatalf("transfer to a frozen account: %v %q", err, r.stderr)
	}
	r = fails(t, s.url, exitRefused, "", "transfers", "create", "-from", "cash", "-to", "merchant", "-amount", "1", "-currency", "USD")
	has(t, r.stderr, `^ledgerctl: account_frozen \(HTTP \d+\): `)
	ok(t, s.url, "accounts", "unfreeze", "merchant")
	okJSON(t, s.url, &a, "accounts", "close", "fees", "-reason", "unused")
	if a.Status != "closed" {
		t.Fatalf("closed %+v", a)
	}
	r = fails(t, s.url, exitRefused, "", "accounts", "get", "nobody")
	has(t, r.stderr, `not_found`)
}

// The chart of accounts: a type implies the normal balance, a child its
// parent's type, and a parent shows its roll-up.
func TestChartOfAccounts(t *testing.T) {
	s := newServer(t, false)
	ok(t, s.url, "accounts", "create", "assets", "-currency", "USD", "-type", "asset", "-code", "1000")
	var a ledgerd.Account
	okJSON(t, s.url, &a, "accounts", "create", "cash", "-currency", "USD", "-parent", "assets", "-code", "1100")
	if a.Type != ledgerd.Asset || a.NormalBalance != ledgerd.Debit || a.Parent != "assets" || a.Code != "1100" {
		t.Fatalf("child %+v", a)
	}
	ok(t, s.url, "accounts", "create", "owner", "-currency", "USD", "-type", "equity")
	ok(t, s.url, "transfers", "create", "-from", "cash", "-to", "owner", "-amount", "250", "-currency", "USD")
	out := ok(t, s.url, "accounts", "get", "assets")
	has(t, out, `type:\s+asset`, `code:\s+1000`, `children:\s+1`, `roll-up posted / pending / available:\s+250 / 0 / 250`, `posted:\s+0`)
	has(t, ok(t, s.url, "accounts", "get", "cash"), `parent:\s+assets`)
	var page ledgerd.AccountPage
	okJSON(t, s.url, &page, "accounts", "list", "-parent", "assets")
	if len(page.Accounts) != 1 || page.Accounts[0].ID != "cash" {
		t.Fatalf("children %+v", page.Accounts)
	}
	okJSON(t, s.url, &page, "accounts", "list", "-type", "equity")
	if len(page.Accounts) != 1 || page.Accounts[0].ID != "owner" {
		t.Fatalf("equity %+v", page.Accounts)
	}
	okJSON(t, s.url, &page, "accounts", "list", "-code", "1100")
	if len(page.Accounts) != 1 || page.Accounts[0].ID != "cash" {
		t.Fatalf("code 1100 %+v", page.Accounts)
	}
	r := ctl(t, s.url, "", "accounts", "create", "x", "-currency", "USD")
	if r.code == exitOK || !strings.Contains(r.stderr, "-type or -parent") {
		t.Fatalf("no normal balance: %+v", r)
	}
}

// Dated transfers and reversals, closing a period, a late entry refused
// and moved, and an account read as recorded and as effective.
func TestPeriods(t *testing.T) {
	s := newServer(t, false)
	ok(t, s.url, "accounts", "create", "cash", "-currency", "USD", "-type", "asset")
	ok(t, s.url, "accounts", "create", "sales", "-currency", "USD", "-type", "revenue")
	ok(t, s.url, "transfers", "create", "-from", "cash", "-to", "sales", "-amount", "100", "-currency", "USD")
	out := ok(t, s.url, "transfers", "create", "-from", "cash", "-to", "sales", "-amount", "40", "-currency", "USD", "-effective-at", "2030-02-27T10:00:00Z")
	has(t, out, `effective:\s+2030-02-27T10:00:00Z`, `value date:\s+2030-02-27`)
	var tr ledgerd.Transfer
	file := `{"currency":"USD","postings":[{"account":"cash","direction":"debit","amount":3},{"account":"sales","direction":"credit","amount":3}],"value_date":"2030-02-26"}`
	// A -file keeps its dates; a flag overrides one.
	r := ctl(t, s.url, file, "transfers", "create", "-file", "-", "-effective-at", "2030-02-26T08:00:00Z", "-o", "json")
	if err := json.Unmarshal([]byte(r.stdout), &tr); r.code != exitOK || err != nil || tr.ValueDate != "2030-02-26" || !tr.EffectiveAt.Equal(time.Date(2030, 2, 26, 8, 0, 0, 0, time.UTC)) {
		t.Fatalf("dated from a file: %+v %+v", r, tr.Dates)
	}
	if r = ctl(t, s.url, "", "periods", "close"); r.code != exitUsage {
		t.Fatalf("close without -through: %+v", r)
	}
	if r := ctl(t, s.url, "", "periods", "close", "-through", "2030-03-01"); r.code != exitRefused || !strings.Contains(r.stderr, "has not ended") {
		t.Fatalf("closing today: %+v", r)
	}
	has(t, ok(t, s.url, "periods", "close", "-through", "2030-02-28", "-reason", "February"), `through:\s+2030-02-28`, `reason:\s+February`)
	has(t, ok(t, s.url, "periods", "list"), `open from:\s+2030-03-01`, `2030-02-28\s+2030-03-01T09:00:00Z\s+\d+\s+February`)
	if r := ctl(t, s.url, "", "transfers", "create", "-from", "cash", "-to", "sales", "-amount", "5", "-currency", "USD", "-value-date", "2030-02-10"); r.code != exitRefused || !strings.Contains(r.stderr, "period_closed") {
		t.Fatalf("late entry: %+v", r)
	}
	okJSON(t, s.url, &tr, "transfers", "create", "-from", "cash", "-to", "sales", "-amount", "5", "-currency", "USD", "-value-date", "2030-02-10", "-next-open-period")
	if tr.ValueDate != "2030-03-01" || tr.AdjustedFrom != "2030-02-10" {
		t.Fatalf("moved %+v", tr.Dates)
	}
	has(t, ok(t, s.url, "transfers", "get", tr.ID), `adjusted from:\s+2030-02-10`)
	// February is closed: 40 + 3 dated into it, the 5 moved to March.
	has(t, ok(t, s.url, "reports", "trial-balance", "-from", "2030-02-01", "-to", "2030-02-28"),
		`closed:\s+true`, `cash\s+-\s+USD\s+0\s+43\s+0\s+43\s+43\s+0`, `USD\s+43\s+43\s+43\s+43\s+true`)
	var tb ledgerd.TrialBalance
	okJSON(t, s.url, &tb, "reports", "trial-balance", "-branch", "cash", "-as-of-seq", "1", "-include-zero")
	if tb.Branch != "cash" || len(tb.Accounts) != 1 || tb.Accounts[0].Closing.Balance != 100 {
		t.Fatalf("trial balance %+v", tb)
	}
	has(t, ok(t, s.url, "reports", "balance-sheet", "-to", "2030-03-01"), `total assets\s+148`, `earnings\s+148`, `balanced\s+true`)
	has(t, ok(t, s.url, "reports", "income-statement", "-from", "2030-03-01", "-currency", "USD"), `total revenue\s+105`, `net income\s+105`)
	if r := ctl(t, s.url, "", "reports", "balance-sheet", "-from", "2030-02-01"); r.code != exitUsage {
		t.Fatalf("balance sheet with -from: %+v", r)
	}
	var rev ledgerd.Transfer
	okJSON(t, s.url, &rev, "transfers", "reverse", tr.ID, "-amount", "2", "-value-date", "2030-03-02")
	if rev.ValueDate != "2030-03-02" || rev.Reverses != tr.ID {
		t.Fatalf("dated reversal %+v", rev)
	}
	has(t, ok(t, s.url, "accounts", "get", "cash", "-effective-at", "2030-02-28"), `posted:\s+43\n`, `effective at:\s+2030-02-28T00:00:00Z`)
	has(t, ok(t, s.url, "accounts", "get", "cash", "-recorded-at", "2030-03-01T09:00:00Z", "-effective-at", "2030-03-01T09:00:00Z"), `posted:\s+146\n`)
	if r := ctl(t, s.url, "", "accounts", "get", "cash", "-as-of-seq", "1", "-recorded-at", "2030-03-01"); r.code != exitUsage {
		t.Fatalf("both recorded axes: %+v", r)
	}
	if r := ctl(t, s.url, "", "accounts", "get", "cash", "-effective-at", "soon"); r.code != exitUsage {
		t.Fatalf("bad time: %+v", r)
	}
}

func TestTransfersAndStatements(t *testing.T) {
	s := newServer(t, false)
	ok(t, s.url, "accounts", "create", "cash", "-currency", "USD", "-normal", "debit")
	ok(t, s.url, "accounts", "create", "alice", "-currency", "USD", "-normal", "credit")
	ok(t, s.url, "accounts", "create", "bob", "-currency", "USD", "-normal", "credit")

	// A command run twice with the same key moves money once.
	var t1, again ledgerd.Transfer
	okJSON(t, s.url, &t1, "transfers", "create", "-from", "cash", "-to", "alice", "-amount", "10000", "-currency", "USD",
		"-reference", "top-up-1", "-meta", "channel=cli", "-key", "top-up-1")
	okJSON(t, s.url, &again, "transfers", "create", "-from", "cash", "-to", "alice", "-amount", "10000", "-currency", "USD",
		"-reference", "top-up-1", "-meta", "channel=cli", "-key", "top-up-1")
	if t1.ID == "" || again.ID != t1.ID || t1.State != "posted" || t1.Metadata["channel"] != "cli" {
		t.Fatalf("first %+v, again %+v", t1, again)
	}
	out := ok(t, s.url, "transfers", "get", t1.ID)
	has(t, out, `id:\s+`+t1.ID, `state:\s+posted`, `reference:\s+top-up-1`, `entries:\s+\d+ posted`,
		`(?m)^cash\s+debit\s+USD\s+10000\s+10000\s+0$`, `(?m)^alice\s+credit\s+USD\s+10000\s+10000\s+0$`)

	// Postings on the command line, and a whole request from standard input.
	var split ledgerd.Transfer
	okJSON(t, s.url, &split, "transfers", "create", "-currency", "USD",
		"-posting", "alice:debit:300", "-posting", "bob:credit:200", "-posting", "cash:credit:100")
	if len(split.Postings) != 3 {
		t.Fatalf("split %+v", split)
	}
	body := `{"currency":"USD","postings":[{"account":"alice","direction":"debit","amount":50},{"account":"bob","direction":"credit","amount":50}],"reference":"from-file"}`
	r := ctl(t, s.url, body, "transfers", "create", "-file", "-", "-meta", "via=stdin", "-o", "json")
	var fromFile ledgerd.Transfer
	if r.code != 0 || json.Unmarshal([]byte(r.stdout), &fromFile) != nil || fromFile.Reference != "from-file" || fromFile.Metadata["via"] != "stdin" {
		t.Fatalf("from a file: %+v", r)
	}
	fails(t, s.url, exitUsage, `{"currency":"USD","postngs":[]}`, "transfers", "create", "-file", "-")

	// A hold: increased, extended, partly posted; another voided; the
	// posted one partly reversed.
	var hold ledgerd.Transfer
	okJSON(t, s.url, &hold, "transfers", "create", "-from", "alice", "-to", "bob", "-amount", "1000", "-currency", "USD",
		"-pending", "-hold-timeout", "1h")
	if hold.State != "pending" || hold.ExpiresAt == nil || !hold.ExpiresAt.Equal(time.Date(2030, 3, 1, 10, 0, 0, 0, time.UTC)) {
		t.Fatalf("hold %+v", hold)
	}
	okJSON(t, s.url, &hold, "transfers", "increase", hold.ID, "-amount", "500")
	if hold.Postings[0].Amount != 1500 {
		t.Fatalf("increased %+v", hold.Postings)
	}
	okJSON(t, s.url, &hold, "transfers", "extend", hold.ID, "-seconds", "7200")
	if !hold.ExpiresAt.Equal(time.Date(2030, 3, 1, 11, 0, 0, 0, time.UTC)) {
		t.Fatalf("extended to %v", hold.ExpiresAt)
	}
	okJSON(t, s.url, &hold, "transfers", "post", hold.ID, "-amount", "1200")
	if hold.State != "posted" || hold.Postings[0].Posted != 1200 {
		t.Fatalf("posted %+v", hold)
	}
	var other ledgerd.Transfer
	okJSON(t, s.url, &other, "transfers", "create", "-from", "alice", "-to", "bob", "-amount", "10", "-currency", "USD", "-pending")
	okJSON(t, s.url, &other, "transfers", "void", other.ID)
	if other.State != "voided" {
		t.Fatalf("voided %+v", other)
	}
	var rev ledgerd.Transfer
	okJSON(t, s.url, &rev, "transfers", "reverse", hold.ID, "-amount", "200", "-reference", "refund")
	if rev.Reverses != hold.ID || rev.Reference != "refund" {
		t.Fatalf("reversal %+v", rev)
	}
	out = ok(t, s.url, "transfers", "get", hold.ID)
	has(t, out, `reversals:\s+`+rev.ID, `(?m)^alice\s+debit\s+USD\s+1500\s+1200\s+200$`)

	// A batch is all or none.
	batch := `[{"currency":"USD","postings":[{"account":"cash","direction":"debit","amount":5},{"account":"bob","direction":"credit","amount":5}]},
	           {"currency":"USD","postings":[{"account":"cash","direction":"debit","amount":7},{"account":"alice","direction":"credit","amount":7}]}]`
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "batch.json"), []byte(batch), 0o600); err != nil {
		t.Fatal(err)
	}
	out = ok(t, s.url, "transfers", "batch", "-file", filepath.Join(dir, "batch.json"))
	has(t, out, `(?m)^0\s+created\s+\S+\s+posted\s+-$`, `(?m)^1\s+created\s+\S+\s+posted\s+-$`)
	var before ledgerd.TransferPage
	okJSON(t, s.url, &before, "transfers", "list", "-all", "-limit", "3")
	bad := `{"transfers":[{"currency":"USD","postings":[{"account":"cash","direction":"debit","amount":5},{"account":"bob","direction":"credit","amount":5}]},
	        {"currency":"USD","postings":[{"account":"cash","direction":"debit","amount":5},{"account":"nobody","direction":"credit","amount":5}]}]}`
	r = fails(t, s.url, exitRefused, bad, "transfers", "batch", "-file", "-")
	has(t, r.stdout, `(?m)^0\s+not_applied\s+-\s+-\s+-$`, `(?m)^1\s+failed\s+-\s+-\s+not_found: `)
	has(t, r.stderr, `the batch was refused; no transfer of it was made`)
	var after ledgerd.TransferPage
	okJSON(t, s.url, &after, "transfers", "list", "-all", "-limit", "3")
	if len(after.Transfers) != len(before.Transfers) || len(before.Transfers) != 8 {
		t.Fatalf("%d transfers before the refused batch, %d after", len(before.Transfers), len(after.Transfers))
	}

	// Listings filter and page.
	var page ledgerd.TransferPage
	okJSON(t, s.url, &page, "transfers", "list", "-state", "voided")
	if len(page.Transfers) != 1 || page.Transfers[0].ID != other.ID {
		t.Fatalf("voided transfers %+v", page.Transfers)
	}
	okJSON(t, s.url, &page, "transfers", "list", "-reference", "top-up-1")
	if len(page.Transfers) != 1 || page.Transfers[0].ID != t1.ID {
		t.Fatalf("by reference %+v", page.Transfers)
	}
	out = ok(t, s.url, "transfers", "list", "-account", "cash", "-desc", "-limit", "1")
	has(t, out, `(?m)^ID\s+STATE\s+CURRENCY\s+AMOUNT\s+POSTINGS\s+REFERENCE\s+CREATED$`, `(?m)^\S+\s+posted\s+USD\s+7\s+cash -> alice\s+-\s+2030-03-01T09:00:00Z$`)

	// Statements: every line once, with the balance after it.
	var st ledgerd.Statement
	okJSON(t, s.url, &st, "accounts", "statement", "alice", "-limit", "2", "-all")
	var acct ledgerd.Account
	okJSON(t, s.url, &acct, "accounts", "get", "alice")
	if st.HasMore || len(st.Lines) < 6 || st.Lines[len(st.Lines)-1].Balance != acct.Balance {
		t.Fatalf("statement of %d lines ending %+v; account %+v", len(st.Lines), st.Lines[len(st.Lines)-1].Balance, acct.Balance)
	}
	for n := 1; n < len(st.Lines); n++ {
		if st.Lines[n].Seq <= st.Lines[n-1].Seq {
			t.Fatalf("statement out of order at %d: %+v", n, st.Lines)
		}
	}
	r = ctl(t, s.url, "", "accounts", "statement", "alice", "-limit", "1")
	if r.code != 0 || !strings.Contains(r.stderr, "more: run again with -after-seq ") {
		t.Fatalf("one line: %+v", r)
	}
	has(t, r.stdout, `(?m)^SEQ\s+TIME\s+KIND\s+TRANSFER\s+DIRECTION\s+POSTED CHANGE\s+PENDING CHANGE\s+POSTED\s+PENDING\s+AVAILABLE$`,
		`(?m)^\d+\s+2030-03-01T09:00:00Z\s+posted\s+`+t1.ID+`\s+credit\s+10000\s+0\s+10000\s+0\s+10000$`)
	okJSON(t, s.url, &acct, "accounts", "get", "alice", "-as-of-seq", u(st.Lines[0].Seq))
	if acct.Balance.Posted != 10000 || acct.AsOfSeq != st.Lines[0].Seq {
		t.Fatalf("as of the first line %+v", acct)
	}
}

func TestReconciliation(t *testing.T) {
	s := newServer(t, false)
	ok(t, s.url, "accounts", "create", "cash", "-currency", "USD", "-normal", "debit")
	ok(t, s.url, "accounts", "create", "merchant", "-currency", "USD", "-normal", "credit")
	ok(t, s.url, "transfers", "create", "-from", "cash", "-to", "merchant", "-amount", "4000", "-currency", "USD", "-reference", "pay-1")
	ok(t, s.url, "transfers", "create", "-from", "cash", "-to", "merchant", "-amount", "1500", "-currency", "USD", "-reference", "pay-2")
	stmt := filepath.Join(t.TempDir(), "bank.csv")
	csv := "external_id,date,amount,currency,reference\ns1,2030-03-01,40.00,USD,pay-1\ns2,2030-03-01,9.99,USD,unknown\n"
	if err := os.WriteFile(stmt, []byte(csv), 0o600); err != nil {
		t.Fatal(err)
	}
	out := ok(t, s.url, "recon", "run", "merchant", "-file", stmt)
	has(t, out, `statement lines:\s+2`, `matched:\s+1 \(0 batch, 0 near\)`, `missing in ledger:\s+1`, `missing in statement:\s+1`,
		`(?m)^missing_in_ledger\s+3\s+s2\s+-\s+-\s+2030-03-01\s+999\s+-$`, `(?m)^missing_in_statement\s+-\s+-\s+\S+\s+\d+\s+2030-03-01\s+-\s+1500$`)
	if out := ok(t, s.url, "recon", "list"); strings.Count(out, "\n") != 1 {
		t.Fatalf("an unsaved run was kept:\n%s", out)
	}
	var rep ledgerd.ReconcileReport
	okJSON(t, s.url, &rep, "recon", "run", "merchant", "-file", stmt, "-save", "-id", "r1", "-window-days", "5")
	if rep.Reconciliation == nil || rep.Reconciliation.ID != "r1" || rep.WindowDays != 5 {
		t.Fatalf("saved %+v", rep)
	}
	// From standard input too.
	r := ctl(t, s.url, csv, "recon", "run", "merchant", "-file", "-", "-tolerance", "1", "-o", "json")
	if r.code != 0 || json.Unmarshal([]byte(r.stdout), &rep) != nil || rep.Tolerance != 100 {
		t.Fatalf("from stdin: %+v", r)
	}

	out = ok(t, s.url, "recon", "list", "-account", "merchant")
	has(t, out, `(?m)^NUMBER\s+ID\s+ACCOUNT`, `(?m)^1\s+r1\s+merchant\s+2030-03-01 to 2030-03-01\s+2\s+1\s+1\s+0\s+0\s+2\s+`)
	out = ok(t, s.url, "recon", "get", "r1")
	has(t, out, `id:\s+r1`, `(?m)^1\s+proposed\s+2\s+s1\s+2030-03-01\s+4000\s+\S+\s+reference\s+-$`,
		`(?m)^\d+\s+missing_in_ledger\s+3\s+s2\s+-\s+2030-03-01\s+999$`, `(?m)^\d+\s+missing_in_statement\s+-\s+-\s+\S+\s+2030-03-01\s+1500$`)
	fails(t, s.url, exitUsage, "", "recon", "confirm", "r1")
	fails(t, s.url, exitUsage, "", "recon", "confirm", "r1", "-all", "-match", "1")
	out = ok(t, s.url, "recon", "confirm", "r1", "-match", "1", "-note", "checked")
	has(t, out, `^confirmed 1 match\n`, `matches:\s+1 \(0 proposed, 1 confirmed, 0 reopened, 0 near\)`)
	has(t, ok(t, s.url, "recon", "get", "r1"), `(?m)^1\s+confirmed\s+.*\s+checked$`)
	var rv ledgerd.ReviewResult
	okJSON(t, s.url, &rv, "recon", "reopen", "r1", "-all", "-note", "wrong")
	if rv.Changed != 1 || rv.Reconciliation.Summary.Reopened != 1 {
		t.Fatalf("reopen %+v", rv)
	}
	var ag ledgerd.AgingReport
	okJSON(t, s.url, &ag, "recon", "aging", "-account", "merchant", "-as-of", "2030-03-20")
	if ag.OpenBreaks != 3 || ag.AsOf != "2030-03-20" {
		t.Fatalf("aging %+v", ag)
	}
	out = ok(t, s.url, "recon", "aging", "-as-of", "2030-03-20")
	has(t, out, `open breaks:\s+3`, `(?m)^BUCKET\s+OPEN`)
}

func TestBackupVerifyExport(t *testing.T) {
	s := newServer(t, false)
	ok(t, s.url, "accounts", "create", "cash", "-currency", "USD", "-normal", "debit")
	ok(t, s.url, "accounts", "create", "alice", "-currency", "USD", "-normal", "credit")
	for range 20 {
		ok(t, s.url, "transfers", "create", "-from", "cash", "-to", "alice", "-amount", "100", "-currency", "USD")
	}

	var b ledgerd.Backup
	okJSON(t, s.url, &b, "backup", "-name", "nightly-1")
	if b.Name != "nightly-1" || b.Manifest.LastRecord == 0 {
		t.Fatalf("backup %+v", b)
	}
	if _, err := os.Stat(filepath.Join(s.backupDir, "nightly-1")); err != nil {
		t.Fatalf("the backup is not in the target: %v", err)
	}
	out := ok(t, s.url, "backup", "-name", "nightly-2")
	has(t, out, `name:\s+nightly-2`, `records:\s+\d+ to \d+`, `snapshot:\s+number \d+ at record \d+`, `(?m)^SEGMENT\s+FIRST\s+RECORDS`)
	r := fails(t, s.url, exitRefused, "", "backup", "-name", "nightly-2")
	has(t, r.stderr, `already_exists|backup`)

	out = ok(t, s.url, "verify")
	has(t, out, `invariants:\s+ok`, `accounts:\s+2`, `transfers:\s+20`)
	var inv ledgerd.Invariants
	okJSON(t, s.url, &inv, "verify")
	if !inv.OK || inv.Stats.Transfers != 20 || inv.Violations == nil {
		t.Fatalf("invariants %+v", inv)
	}

	// An export is written only once it verifies against the server's key.
	dir := t.TempDir()
	file := filepath.Join(dir, "journal.ndjson")
	out = ok(t, s.url, "export", "-file", file)
	has(t, out, `downloaded \d+ bytes, journal head \d+`, `export:\s+verified`, `signature:\s+valid`, `file:\s+20 entries`, `wrote `+regexp.QuoteMeta(file))
	if ents, _ := os.ReadDir(dir); len(ents) != 1 {
		t.Fatalf("left behind in the directory: %v", ents)
	}
	csvFile := filepath.Join(dir, "journal.csv")
	ok(t, s.url, "export", "-file", csvFile, "-format", "csv", "-from", "2030-03-01")
	var rep struct {
		Status    string `json:"status"`
		Signature string `json:"signature"`
		Entries   uint64 `json:"entries"`
	}
	out = ok(t, s.url, "verify", "-export", csvFile, "-o", "json")
	if err := json.Unmarshal([]byte(out), &rep); err != nil || rep.Status != "verified" || rep.Entries != 20 {
		t.Fatalf("verify the CSV export: %v %s", err, out)
	}

	// One changed byte, or another key, is caught.
	data, err := os.ReadFile(file)
	if err != nil {
		t.Fatal(err)
	}
	tampered := bytes.Replace(data, []byte(`"amount":100`), []byte(`"amount":900`), 1)
	if bytes.Equal(tampered, data) {
		tampered = bytes.Replace(data, []byte("100"), []byte("900"), 1)
	}
	r = fails(t, s.url, exitRefused, string(tampered), "verify", "-export", "-")
	has(t, r.stdout, `export:\s+damaged`, `problem:`)
	other := newServer(t, false)
	var key ledgerd.ExportKey
	if err := json.Unmarshal([]byte(ctl(t, other.url, "", "verify", "-export", file).stdout), &key); err == nil {
		t.Fatal("table output decoded as JSON")
	}
	c, err := ledgerd.New(other.url, ledgerd.WithToken(testToken))
	if err != nil {
		t.Fatal(err)
	}
	k, err := c.ExportKey(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	r = fails(t, s.url, exitRefused, "", "verify", "-export", file, "-key", k.PublicKey)
	has(t, r.stdout, `signature:\s+invalid`)
	fails(t, other.url, exitRefused, "", "verify", "-export", file)
	fails(t, s.url, exitUsage, "", "verify", "-key", k.PublicKey)

	// Key reload and status.
	out = ok(t, s.url, "keys", "reload")
	has(t, out, `generation:\s+\d+`, `keys:\s+2`, `added:\s+ops`)
	out = ok(t, s.url, "status")
	has(t, out, `ready:\s+true`, `role:\s+leader`, `head:\s+\d+`)
}

// The checks fail when the server finds a violation, and an answer that
// is not the API is no answer.
func TestVerifyFailures(t *testing.T) {
	stub := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v1/admin/invariants":
			w.Header().Set("Content-Type", "application/json")
			io.WriteString(w, `{"ok":false,"violations":["account a: posted 5, journal says 4"],"checked_through_seq":9,"stats":{"head":9},"duration_ms":0.5}`)
		default:
			http.Error(w, "bad gateway", http.StatusBadGateway)
		}
	}))
	defer stub.Close()
	r := fails(t, stub.URL, exitRefused, "", "verify")
	has(t, r.stdout, `invariants:\s+FAILED: 1 violations`, `violation:\s+account a: posted 5, journal says 4`)
	r = fails(t, stub.URL, exitTransport, "", "accounts", "get", "a", "-timeout", "2s")
	has(t, r.stderr, `HTTP 502`)
}

func TestReplication(t *testing.T) {
	leader := newServer(t, false)
	ok(t, leader.url, "accounts", "create", "cash", "-currency", "USD", "-normal", "debit")
	ok(t, leader.url, "accounts", "create", "alice", "-currency", "USD", "-normal", "credit")
	for range 30 {
		ok(t, leader.url, "transfers", "create", "-from", "cash", "-to", "alice", "-amount", "1", "-currency", "USD")
	}
	var segs ledgerd.SegmentList
	okJSON(t, leader.url, &segs, "replication", "segments")
	if len(segs.Segments) < 2 || segs.FirstIndex != 1 {
		t.Fatalf("segments %+v", segs)
	}
	out := ok(t, leader.url, "replication", "segments")
	has(t, out, `first index:\s+1`, `(?m)^FIRST\s+RECORDS\s+BYTES\s+SEALED\s+CRC32C$`, `(?m)^1\s+\d+\s+\d+\s+true\s+\S+$`)

	// A follower copies the leader's log and is promoted; the old leader
	// is fenced at the new epoch and says so.
	follower := newServer(t, true)
	ship(t, leader, follower)
	out = ok(t, follower.url, "status")
	has(t, out, `role:\s+follower`)
	var p ledgerd.Promotion
	okJSON(t, follower.url, &p, "replication", "promote")
	if p.Role != "leader" || p.Epoch != 1 || p.Seq < leader.l.Head() {
		t.Fatalf("promotion %+v, leader head %d", p, leader.l.Head())
	}
	fails(t, leader.url, exitUsage, "", "replication", "fence")
	out = ok(t, leader.url, "replication", "fence", "-epoch", "1")
	has(t, out, `fenced:\s+true`, `fenced at epoch:\s+1`, `own epoch:\s+0`)
	r := fails(t, leader.url, exitRefused, "", "status", "-o", "json")
	var st struct {
		Ready  bool   `json:"ready"`
		Status string `json:"status"`
		Role   string `json:"role"`
		Epoch  uint64 `json:"epoch"`
	}
	if err := json.Unmarshal([]byte(r.stdout), &st); err != nil || st.Ready || st.Role != "fenced" {
		t.Fatalf("status of the fenced leader: %v %q", err, r.stdout)
	}
	r = fails(t, leader.url, exitRefused, "", "transfers", "create", "-from", "cash", "-to", "alice", "-amount", "1", "-currency", "USD")
	has(t, r.stderr, `fenced`)
	// The new leader takes writes.
	ok(t, follower.url, "transfers", "create", "-from", "cash", "-to", "alice", "-amount", "1", "-currency", "USD")
	out = ok(t, follower.url, "status")
	has(t, out, `role:\s+leader`, `epoch:\s+1`)
}

// ship copies the leader's log to the follower through the client until
// the follower has all of it.
func ship(t *testing.T, leader, follower *server) {
	t.Helper()
	c, err := ledgerd.New(leader.url, ledgerd.WithToken(testToken))
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	for {
		tail, err := follower.l.LogTail()
		if err != nil {
			t.Fatal(err)
		}
		seg, err := c.Segment(ctx, tail.First, uint64(tail.Bytes), ledgerd.WithEpoch(0))
		if err != nil {
			t.Fatal(err)
		}
		b, err := io.ReadAll(seg)
		seg.Close()
		if err != nil {
			t.Fatal(err)
		}
		if len(b) == 0 && !seg.Sealed {
			break
		}
		if _, err := follower.l.ApplyShipped(tail.First, tail.Bytes, b); err != nil {
			t.Fatal(err)
		}
	}
	if leader.l.Head() != follower.l.Head() {
		t.Fatalf("follower at %d, leader at %d", follower.l.Head(), leader.l.Head())
	}
}

func TestUsage(t *testing.T) {
	s := newServer(t, false)
	for _, args := range [][]string{
		{},
		{"nope"},
		{"accounts"},
		{"accounts", "nope"},
		{"accounts", "get"},
		{"accounts", "get", "a", "b"},
		{"accounts", "list", "extra"},
		{"accounts", "create", "x"},
		{"accounts", "create", "x", "-currency", "USD", "-normal", "sideways"},
		{"accounts", "set-limit", "x", "-kind", "overdraft"},
		{"accounts", "set-limit", "x", "-kind", "overdraft", "-amount", "5", "-unlimited"},
		{"transfers", "create", "-currency", "USD"},
		{"transfers", "create", "-currency", "USD", "-from", "a", "-to", "b"},
		{"transfers", "create", "-from", "a", "-to", "b", "-amount", "5"},
		{"transfers", "create", "-currency", "USD", "-from", "a", "-to", "b", "-amount", "5", "-posting", "a:debit:5"},
		{"transfers", "create", "-currency", "USD", "-posting", "a:up:5"},
		{"transfers", "create", "-currency", "USD", "-posting", "a:debit:-5"},
		{"transfers", "create", "-currency", "USD", "-from", "a", "-to", "b", "-amount", "5", "-hold-timeout", "1500ms"},
		{"transfers", "batch"},
		{"transfers", "post", "t", "-amount", "5", "-part", "a=5"},
		{"transfers", "increase", "t"},
		{"transfers", "extend", "t"},
		{"recon", "run", "a"},
		{"recon", "confirm", "r", "-match", "x"},
		{"replication", "fence"},
		{"export"},
		{"accounts", "list", "-o", "yaml"},
		{"accounts", "list", "-server", "ftp://host"},
		{"accounts", "list", "-bogus"},
	} {
		r := ctl(t, s.url, "", args...)
		if r.code != exitUsage || r.stderr == "" {
			t.Errorf("ledgerctl %q: exit %d, stderr %q", args, r.code, r.stderr)
		}
	}
	if r := ctl(t, s.url, "", "-h"); r.code != exitOK || !strings.Contains(r.stderr, "usage: ledgerctl") {
		t.Errorf("-h: %+v", r)
	}
	if r := ctl(t, s.url, "", "help"); r.code != exitOK || !strings.Contains(r.stdout, "accounts create ID") {
		t.Errorf("help: %+v", r)
	}
	if r := ctl(t, s.url, "", "accounts", "get", "-h"); r.code != exitOK {
		t.Errorf("accounts get -h: %+v", r)
	}
	// "--" ends the flags: what follows is an argument, sent as the ID.
	r := fails(t, s.url, exitRefused, "", "accounts", "get", "--", "-odd")
	has(t, r.stderr, `invalid_argument .*"-odd"`)
	// No server, and the wrong token.
	r = ctl(t, "http://127.0.0.1:1", "", "status", "-timeout", "300ms")
	if r.code != exitTransport {
		t.Errorf("no server: %+v", r)
	}
	r = fails(t, s.url, exitRefused, "", "accounts", "list", "-token", "wrong")
	has(t, r.stderr, `unauthenticated`)
}

// proxy forwards to target and lets edit change the answer to /v1/export:
// it gets the real body and the response's headers, and returns the body
// to send and, when cut is set, how many bytes of it to actually write
// before the connection is dropped.
func proxy(t *testing.T, target string, edit func(body []byte) (out []byte, cut int)) string {
	t.Helper()
	p := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		req, err := http.NewRequestWithContext(r.Context(), r.Method, target+r.URL.RequestURI(), nil)
		if err != nil {
			t.Error(err)
			return
		}
		req.Header = r.Header.Clone()
		res, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Error(err)
			return
		}
		defer res.Body.Close()
		body, err := io.ReadAll(res.Body)
		if err != nil {
			t.Error(err)
			return
		}
		for k, v := range res.Header {
			w.Header()[k] = v
		}
		if r.URL.Path != "/v1/export" {
			w.WriteHeader(res.StatusCode)
			w.Write(body)
			return
		}
		out, cut := edit(body)
		if cut > 0 {
			w.Header().Set("Content-Length", strconv.Itoa(len(out)))
			w.WriteHeader(res.StatusCode)
			w.Write(out[:cut])
			return
		}
		w.Header().Del("Content-Length")
		w.WriteHeader(res.StatusCode)
		w.Write(out)
	}))
	t.Cleanup(p.Close)
	return p.URL
}

// A download that is damaged, cut short or has nowhere to go is never
// given the file's name, and a file already there is left as it was.
func TestExportKeepsBadDownloadsOut(t *testing.T) {
	s := newServer(t, false)
	ok(t, s.url, "accounts", "create", "cash", "-currency", "USD", "-normal", "debit")
	ok(t, s.url, "accounts", "create", "alice", "-currency", "USD", "-normal", "credit")
	for range 5 {
		ok(t, s.url, "transfers", "create", "-from", "cash", "-to", "alice", "-amount", "100", "-currency", "USD")
	}
	names := func(dir string) []string {
		ents, err := os.ReadDir(dir)
		if err != nil {
			t.Fatal(err)
		}
		var n []string
		for _, e := range ents {
			n = append(n, e.Name())
		}
		return n
	}

	damaged := proxy(t, s.url, func(b []byte) ([]byte, int) {
		out := bytes.Replace(b, []byte("100"), []byte("900"), 1)
		if bytes.Equal(out, b) {
			t.Error("the export has no 100 to change")
		}
		return out, 0
	})
	dir := t.TempDir()
	file := filepath.Join(dir, "journal.ndjson")
	r := fails(t, damaged, exitRefused, "", "export", "-file", file)
	has(t, r.stdout, `export:\s+damaged`, `problem:`)
	has(t, r.stderr, `the export did not verify; `+regexp.QuoteMeta(file)+` was not written`)
	if n := names(dir); len(n) != 0 {
		t.Fatalf("a damaged download left %v", n)
	}

	// The file from an earlier run survives a later download that fails.
	if err := os.WriteFile(file, []byte("earlier export\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	fails(t, damaged, exitRefused, "", "export", "-file", file)
	if b, err := os.ReadFile(file); err != nil || string(b) != "earlier export\n" {
		t.Fatalf("the earlier export is now %q, %v", b, err)
	}
	if n := names(dir); len(n) != 1 {
		t.Fatalf("directory holds %v", n)
	}

	cut := proxy(t, s.url, func(b []byte) ([]byte, int) { return b, len(b) / 2 })
	r = fails(t, cut, exitTransport, "", "export", "-file", filepath.Join(dir, "cut.ndjson"))
	has(t, r.stderr, `downloading the export:`)
	if n := names(dir); len(n) != 1 {
		t.Fatalf("a cut-short download left %v", n)
	}

	r = fails(t, s.url, exitTransport, "", "export", "-file", filepath.Join(dir, "missing", "journal.ndjson"))
	has(t, r.stderr, `ledgerctl: .*missing`)

	// With the same bytes unharmed the file is written and replaces the old one.
	ok(t, s.url, "export", "-file", file)
	if b, err := os.ReadFile(file); err != nil || !bytes.Contains(b, []byte("100")) || bytes.Contains(b, []byte("earlier")) {
		t.Fatalf("the verified export was not written: %v", err)
	}
}

// Scheduling a transfer with the transfer flags, reading, listing and
// cancelling it. The server's clock stands still, so nothing runs.
func TestSchedules(t *testing.T) {
	s := newServer(t, false)
	ok(t, s.url, "accounts", "create", "cash", "-currency", "USD", "-normal", "debit")
	ok(t, s.url, "accounts", "create", "rent", "-currency", "USD", "-normal", "credit")
	if r := ctl(t, s.url, "", "schedules", "create", "-from", "cash", "-to", "rent", "-amount", "5", "-currency", "USD"); r.code != exitUsage || !strings.Contains(r.stderr, "-at") {
		t.Fatalf("no -at: %+v", r)
	}
	if r := ctl(t, s.url, "", "schedules", "create", "-at", "2030-04-01", "-currency", "USD"); r.code != exitUsage || !strings.Contains(r.stderr, "schedules create needs exactly one") {
		t.Fatalf("no transfer: %+v", r)
	}
	if r := ctl(t, s.url, "", "schedules", "create", "-at", "2030-02-01", "-from", "cash", "-to", "rent", "-amount", "5", "-currency", "USD"); r.code != exitRefused || !strings.Contains(r.stderr, "not in the future") {
		t.Fatalf("in the past: %+v", r)
	}
	var sc ledgerd.ScheduledTransfer
	okJSON(t, s.url, &sc, "schedules", "create", "-at", "2030-04-01", "-from", "cash", "-to", "rent", "-amount", "900", "-currency", "USD",
		"-reference", "april", "-meta", "unit=4b", "-key", "rent-april")
	if sc.State != ledgerd.ScheduleWaiting || !sc.ExecuteAt.Equal(time.Date(2030, 4, 1, 0, 0, 0, 0, time.UTC)) || sc.Transfer.Metadata["unit"] != "4b" {
		t.Fatalf("scheduled %+v", sc)
	}
	has(t, ok(t, s.url, "schedules", "get", sc.ID), `state:\s+scheduled`, `execute at:\s+2030-04-01T00:00:00Z`, `postings:\s+cash:debit:900 rent:credit:900`, `reference:\s+april`)
	file := `{"currency":"USD","postings":[{"account":"cash","direction":"debit","amount":1},{"account":"rent","direction":"credit","amount":1}]}`
	r := ctl(t, s.url, file, "schedules", "create", "-at", "2030-05-01T12:00:00+02:00", "-file", "-", "-o", "json")
	var second ledgerd.ScheduledTransfer
	if err := json.Unmarshal([]byte(r.stdout), &second); r.code != exitOK || err != nil || !second.ExecuteAt.Equal(time.Date(2030, 5, 1, 10, 0, 0, 0, time.UTC)) {
		t.Fatalf("from a file: %+v %+v", r, second)
	}
	has(t, ok(t, s.url, "schedules", "cancel", second.ID, "-reason", "paid early"), `state:\s+cancelled`, `reason:\s+paid early`)
	if r := ctl(t, s.url, "", "schedules", "cancel", second.ID); r.code != exitRefused || !strings.Contains(r.stderr, "invalid_state") {
		t.Fatalf("cancelled twice: %+v", r)
	}
	out := ok(t, s.url, "schedules", "list", "-account", "rent", "-limit", "1", "-all")
	has(t, out, `1\s+`+sc.ID+`\s+scheduled\s+2030-04-01T00:00:00Z\s+USD\s+cash:debit:900 rent:credit:900\s+april`, `2\s+`+second.ID+`\s+cancelled`, `outstanding: 1`)
	has(t, ok(t, s.url, "schedules", "list", "-state", "cancelled"), second.ID)
	if r := ctl(t, s.url, "", "schedules", "get", "nope"); r.code != exitRefused || !strings.Contains(r.stderr, "not_found") {
		t.Fatalf("get nothing: %+v", r)
	}
}
