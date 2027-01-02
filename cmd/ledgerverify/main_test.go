package main

import (
	"bytes"
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/laiwf94/ledgerd/internal/export"
	"github.com/laiwf94/ledgerd/internal/ledger"
	"github.com/laiwf94/ledgerd/internal/ledger/reports"
)

// files writes a ledger's report export (CSV and JSON) and journal export
// into a directory and returns their paths and the signer's public key.
func files(t *testing.T) (dir, key string) {
	t.Helper()
	now := time.Date(2026, 3, 1, 12, 0, 0, 0, time.UTC)
	l, err := ledger.Open(ledger.Options{Clock: func() time.Time { return now }, SweepInterval: -1})
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	ctx := context.Background()
	for _, c := range []ledger.Command{
		{CreateAccount: &ledger.AccountSpec{ID: "cash", Currency: "USD", Type: ledger.TypeAsset, Code: "1100"}},
		{CreateAccount: &ledger.AccountSpec{ID: "sales", Currency: "USD", Type: ledger.TypeRevenue, Code: "4100"}},
		{CreateTransfer: &ledger.TransferSpec{Currency: "USD", Postings: []ledger.PostingSpec{
			{Account: "cash", Direction: ledger.Debit, Amount: 250}, {Account: "sales", Direction: ledger.Credit, Amount: 250}}}},
	} {
		if _, err := l.Do(ctx, c, nil); err != nil {
			t.Fatal(err)
		}
	}
	s, err := export.NewSigner(bytes.Repeat([]byte{3}, export.SeedSize))
	if err != nil {
		t.Fatal(err)
	}
	dir = t.TempDir()
	for _, f := range []reports.Format{reports.CSV, reports.JSON} {
		var buf bytes.Buffer
		sp := reports.Spec{Kind: reports.TrialBalance, Format: f, Every: reports.Month, From: "2026-01-01", To: "2026-03-31"}
		if _, err := reports.Export(&buf, l, sp, s, now); err != nil {
			t.Fatal(err)
		}
		os.WriteFile(filepath.Join(dir, "tb."+string(f)), buf.Bytes(), 0o644)
	}
	var buf bytes.Buffer
	j := l.Journal()
	x, err := export.NewWriter(&buf, export.NDJSON, time.Time{}, time.Time{}, j.Head())
	if err != nil {
		t.Fatal(err)
	}
	if err := j.Each(time.Time{}, time.Time{}, x.Write); err != nil {
		t.Fatal(err)
	}
	if _, err := x.Close(s, now); err != nil {
		t.Fatal(err)
	}
	os.WriteFile(filepath.Join(dir, "journal.ndjson"), buf.Bytes(), 0o644)
	key = export.EncodeKey(s.PublicKey())
	os.WriteFile(filepath.Join(dir, "key"), []byte(key+"\n"), 0o644)
	return dir, key
}

func runIt(args []string, stdin []byte) (int, string, string) {
	var out, errb bytes.Buffer
	code := run(args, bytes.NewReader(stdin), &out, &errb)
	return code, out.String(), errb.String()
}

func TestLedgerverify(t *testing.T) {
	dir, key := files(t)
	p := func(name string) string { return filepath.Join(dir, name) }
	other := export.EncodeKey(bytes.Repeat([]byte{1}, 32))
	read := func(name string) []byte { b, _ := os.ReadFile(p(name)); return b }
	damaged := read("tb.csv")
	damaged[len(damaged)/2] ^= 1

	for _, c := range []struct {
		name  string
		args  []string
		stdin []byte
		code  int
		out   string
	}{
		{"report csv", []string{"-key", key, p("tb.csv")}, nil, exitVerified, "report export verified"},
		{"report json", []string{"-key-file", p("key"), p("tb.json")}, nil, exitVerified, "trial-balance, 2026-01-01 to 2026-03-31 by month, 3 periods"},
		{"journal", []string{"-key", key, p("journal.ndjson")}, nil, exitVerified, "journal export verified"},
		{"stdin", []string{"-key", key, "-"}, read("tb.json"), exitVerified, "report export verified"},
		{"no key", []string{p("tb.csv")}, nil, exitIntact, "signature unchecked"},
		{"wrong key", []string{"-key", other, p("tb.json")}, nil, exitDamaged, "not the trusted key"},
		{"damaged", []string{"-key", key, "-"}, damaged, exitDamaged, "problem:"},
		{"not an export", []string{"-key", key, "-"}, []byte("hello\n"), exitDamaged, "journal export damaged"},
		{"missing file", []string{"-key", key, p("nope")}, nil, exitError, ""},
		{"bad key", []string{"-key", "xyz", p("tb.csv")}, nil, exitError, ""},
		{"two keys", []string{"-key", key, "-key-file", p("key"), p("tb.csv")}, nil, exitError, ""},
		{"no file", []string{"-key", key}, nil, exitError, ""},
	} {
		code, out, errOut := runIt(c.args, c.stdin)
		if code != c.code || !strings.Contains(out, c.out) {
			t.Errorf("%s: exit %d, want %d; output %q (stderr %q), want %q", c.name, code, c.code, out, errOut, c.out)
		}
	}

	code, out, _ := runIt([]string{"-json", "-key", key, p("tb.csv")}, nil)
	var rep reports.Report
	if err := json.Unmarshal([]byte(out), &rep); err != nil || code != exitVerified || rep.Status != export.StatusVerified || rep.Periods != 3 {
		t.Fatalf("-json: exit %d, %v, %+v", code, err, rep)
	}
}
