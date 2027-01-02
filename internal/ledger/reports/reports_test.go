package reports

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/laiwf94/ledgerd/internal/export"
	"github.com/laiwf94/ledgerd/internal/ledger"
)

// clock is a ledger clock the test moves by hand.
type clock struct {
	mu sync.Mutex
	t  time.Time
}

func (c *clock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.t
}

func (c *clock) Advance(d time.Duration) {
	c.mu.Lock()
	c.t = c.t.Add(d)
	c.mu.Unlock()
}

func signer(t testing.TB) *export.Signer {
	s, err := export.NewSigner(bytes.Repeat([]byte{7}, export.SeedSize))
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func do(t testing.TB, l *ledger.Ledger, c ledger.Command) {
	t.Helper()
	if _, err := l.Do(context.Background(), c, nil); err != nil {
		t.Fatalf("%+v: %v", c, err)
	}
}

func acct(id, cur string, typ ledger.AccountType, code, parent string, normal ledger.Direction) ledger.Command {
	return ledger.Command{CreateAccount: &ledger.AccountSpec{ID: id, Currency: cur, Type: typ, Code: code, Parent: parent, NormalBalance: normal}}
}

func xfer(cur string, amount int64, debit, credit string) ledger.Command {
	return ledger.Command{CreateTransfer: &ledger.TransferSpec{Currency: cur, Postings: []ledger.PostingSpec{
		{Account: debit, Direction: ledger.Debit, Amount: amount}, {Account: credit, Direction: ledger.Credit, Amount: amount}}}}
}

// books opens a chart of accounts in two currencies, with a contra asset
// and an account without a type, and runs 2026 through it: capital in
// January, then sales, rent and depreciation every few days. March is
// closed in April, and a late March invoice then goes into April.
func books(t testing.TB) *ledger.Ledger {
	c := &clock{t: time.Date(2026, 1, 1, 9, 0, 0, 0, time.UTC)}
	l, err := ledger.Open(ledger.Options{Clock: c.Now, SweepInterval: -1})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { l.Close() })
	for _, a := range []ledger.Command{
		acct("assets", "USD", ledger.TypeAsset, "1000", "", ""),
		acct("cash", "USD", ledger.TypeAsset, "1100", "assets", ""),
		acct("receivables", "USD", ledger.TypeAsset, "1200", "assets", ""),
		acct("depreciation", "USD", ledger.TypeAsset, "1900", "assets", ledger.Credit),
		acct("liabilities", "USD", ledger.TypeLiability, "2000", "", ""),
		acct("payables", "USD", ledger.TypeLiability, "2100", "liabilities", ""),
		acct("equity", "USD", ledger.TypeEquity, "3000", "", ""),
		acct("capital", "USD", ledger.TypeEquity, "3100", "equity", ""),
		acct("revenue", "USD", ledger.TypeRevenue, "4000", "", ""),
		acct("sales", "USD", ledger.TypeRevenue, "4100", "revenue", ""),
		acct("expenses", "USD", ledger.TypeExpense, "5000", "", ""),
		acct("rent", "USD", ledger.TypeExpense, "5100", "expenses", ""),
		acct("suspense", "USD", "", "", "", ledger.Debit),
		acct("eur-cash", "EUR", ledger.TypeAsset, "1500", "", ""),
		acct("eur-sales", "EUR", ledger.TypeRevenue, "4500", "", ""),
	} {
		do(t, l, a)
	}
	do(t, l, xfer("USD", 1_000_000, "cash", "capital"))
	for day := 0; day < 365; day++ {
		switch day % 5 {
		case 0:
			do(t, l, xfer("USD", int64(1000+day), "receivables", "sales"))
		case 1:
			do(t, l, xfer("USD", int64(500+day), "cash", "receivables"))
		case 2:
			do(t, l, xfer("USD", 700, "rent", "payables"))
			do(t, l, xfer("EUR", int64(300+day), "eur-cash", "eur-sales"))
		case 3:
			do(t, l, xfer("USD", 700, "payables", "cash"))
		case 4:
			do(t, l, xfer("USD", 50, "rent", "depreciation"))
			do(t, l, xfer("USD", 5, "suspense", "cash"))
		}
		if c.Now().Format(ledger.DateLayout) == "2026-04-03" {
			do(t, l, ledger.Command{ClosePeriod: &ledger.ClosePeriodSpec{Through: "2026-03-31"}})
			late := xfer("USD", 4321, "receivables", "sales")
			late.CreateTransfer.DateSpec = ledger.DateSpec{ValueDate: "2026-03-30", NextOpenPeriod: true}
			do(t, l, late)
		}
		c.Advance(24 * time.Hour)
	}
	return l
}

var kinds = []Kind{TrialBalance, BalanceSheet, IncomeStatement}

// verifyWith runs the verifier and collects each period's report as it
// read it back.
func verifyWith(t *testing.T, file []byte, key ed25519.PublicKey) (*Report, []Period, []any) {
	t.Helper()
	var periods []Period
	var reps []any
	rep, err := verify(bytes.NewReader(file), key, func(p Period, r any) {
		periods = append(periods, p)
		reps = append(reps, r)
	})
	if err != nil {
		t.Fatal(err)
	}
	return rep, periods, reps
}

func exportFile(t testing.TB, l *ledger.Ledger, sp Spec, s *export.Signer) ([]byte, *Manifest) {
	t.Helper()
	var buf bytes.Buffer
	m, err := Export(&buf, l, sp, s, time.Date(2027, 1, 2, 0, 0, 0, 0, time.UTC))
	if err != nil {
		t.Fatalf("%+v: %v", sp, err)
	}
	return buf.Bytes(), m
}

// single is the report of one period read alone.
func single(l *ledger.Ledger, kind Kind, q ledger.ReportQuery) (any, error) {
	switch kind {
	case TrialBalance:
		return l.TrialBalance(q)
	case BalanceSheet:
		return l.BalanceSheet(q)
	}
	return l.IncomeStatement(q)
}

func asJSON(v any) string {
	b, _ := json.Marshal(v)
	return string(b)
}

// TestExportRoundTrip exports every report in both formats, by month,
// quarter and year, over the whole ledger and a branch, and requires each
// file to verify against the key, and each period the verifier reads back
// to be exactly the report of that period read on its own.
func TestExportRoundTrip(t *testing.T) {
	l := books(t)
	s := signer(t)
	head := l.Head()
	for _, kind := range kinds {
		for _, format := range []Format{CSV, JSON} {
			for _, sp := range []Spec{
				{Every: Month, From: "2026-01-01", To: "2026-12-31"},
				{Every: Quarter, From: "2026-02-15", To: "2026-11-30", IncludeZero: true},
				{Every: Year, From: "2025-06-01", To: "2026-12-31", Branch: "assets", AsOfSeq: head / 2},
				{Every: Month, From: "2026-03-01", To: "2026-05-31", Currency: "EUR"},
			} {
				sp.Kind, sp.Format = kind, format
				t.Run(fmt.Sprintf("%s/%s/%s/%s", kind, format, sp.Every, sp.From), func(t *testing.T) {
					file, m := exportFile(t, l, sp, s)
					rep, periods, reps := verifyWith(t, file, s.PublicKey())
					if rep.Status != export.StatusVerified || rep.Signature != export.SignatureValid || len(rep.Problems) > 0 {
						t.Fatalf("%s, signature %s: %v\n%s", rep.Status, rep.Signature, rep.Problems, file)
					}
					if rep.Manifest == nil || *rep.Manifest != *m {
						t.Fatalf("manifest read back %+v, written %+v", rep.Manifest, m)
					}
					starts, _ := Split(sp.From, sp.To, sp.Every)
					if len(periods) != len(starts) || m.Periods != len(starts) || rep.Periods != len(starts) {
						t.Fatalf("%d periods read, %d in the manifest, want %d", len(periods), m.Periods, len(starts))
					}
					asOf := sp.AsOfSeq
					if asOf == 0 {
						asOf = head
					}
					for i, p := range periods {
						q := ledger.ReportQuery{From: p.From, To: p.To, Branch: sp.Branch, Currency: sp.Currency, AsOfSeq: asOf, IncludeZero: sp.IncludeZero}
						want, err := single(l, kind, q)
						if err != nil {
							t.Fatal(err)
						}
						if g, w := asJSON(reps[i]), asJSON(want); g != w {
							t.Fatalf("period %d (%s to %s):\nexported %s\nalone    %s", p.Number, p.From, p.To, g, w)
						}
					}
				})
			}
		}
	}
}

// TestExportLayout checks what a reader sees: JSON is one valid document
// whose header and period headers say what it covers, and CSV has the
// header comment, the columns, a period row opening each period, and the
// manifest comment last. March, closed in April, and the months before it
// are closed; April on is open.
func TestExportLayout(t *testing.T) {
	l := books(t)
	s := signer(t)
	file, _ := exportFile(t, l, Spec{Kind: TrialBalance, Format: JSON, Every: Month, From: "2026-01-01", To: "2026-06-30"}, s)
	var doc struct {
		Report  Header `json:"report"`
		Periods []struct {
			Period       Period              `json:"period"`
			TrialBalance ledger.TrialBalance `json:"trial_balance"`
		} `json:"periods"`
		Manifest  Manifest `json:"manifest"`
		Signature string   `json:"signature"`
	}
	dec := json.NewDecoder(bytes.NewReader(file))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&doc); err != nil {
		t.Fatalf("not one JSON document: %v\n%s", err, file)
	}
	if _, err := dec.Token(); err != io.EOF {
		t.Fatalf("more after the document: %v", err)
	}
	if doc.Report.Kind != TrialBalance || len(doc.Report.Periods) != 6 || len(doc.Periods) != 6 || doc.Manifest.Periods != 6 {
		t.Fatalf("header %+v, %d periods", doc.Report, len(doc.Periods))
	}
	for i, p := range doc.Periods {
		if want := i < 3; p.Period.Closed != want || p.TrialBalance.Closed != want {
			t.Errorf("period %d closed %v, want %v", p.Period.Number, p.Period.Closed, want)
		}
		if p.Period.Number != i+1 || p.Period.From != fmt.Sprintf("2026-%02d-01", i+1) {
			t.Errorf("period %d header %+v", i+1, p.Period)
		}
		for _, tot := range p.TrialBalance.Totals {
			if !tot.Balanced {
				t.Errorf("period %d: %s does not balance", i+1, tot.Currency)
			}
		}
	}
	if doc.Periods[1].Period.To != "2026-02-28" {
		t.Errorf("February ends %s", doc.Periods[1].Period.To)
	}

	file, _ = exportFile(t, l, Spec{Kind: BalanceSheet, Format: CSV, Every: Quarter, From: "2026-01-01", To: "2026-12-31"}, s)
	lines := strings.Split(strings.TrimSuffix(string(file), "\n"), "\n")
	if !strings.HasPrefix(lines[0], csvHeaderPrefix+`{"kind":"balance-sheet"`) || lines[1] != strings.Join(StatementColumns, ",") ||
		!strings.HasPrefix(lines[len(lines)-1], csvManifestPrefix+`{"manifest":{"version":1,"format":"csv","kind":"balance-sheet"`) {
		t.Fatalf("CSV layout:\n%s", file)
	}
	var opens []string
	for _, ln := range lines[2 : len(lines)-1] {
		if f := strings.Split(ln, ","); f[4] == rowPeriod {
			opens = append(opens, strings.Join(f[:4], ","))
		}
	}
	want := []string{"1,2026-01-01,2026-03-31,true", "2,2026-04-01,2026-06-30,false", "3,2026-07-01,2026-09-30,false", "4,2026-10-01,2026-12-31,false"}
	if !slices.Equal(opens, want) {
		t.Fatalf("period rows %q, want %q", opens, want)
	}
}

// TestExportRefusesBeforeWriting: a spec or a ledger refusal before the
// first period writes nothing.
func TestExportRefusesBeforeWriting(t *testing.T) {
	l := books(t)
	s := signer(t)
	for name, sp := range map[string]Spec{
		"kind":       {Kind: "ledger", Format: CSV, Every: Month, From: "2026-01-01", To: "2026-01-31"},
		"format":     {Kind: TrialBalance, Format: "xml", Every: Month, From: "2026-01-01", To: "2026-01-31"},
		"every":      {Kind: TrialBalance, Format: CSV, Every: "week", From: "2026-01-01", To: "2026-01-31"},
		"no from":    {Kind: TrialBalance, Format: CSV, Every: Month, To: "2026-01-31"},
		"backwards":  {Kind: TrialBalance, Format: CSV, Every: Month, From: "2026-02-01", To: "2026-01-31"},
		"too long":   {Kind: TrialBalance, Format: CSV, Every: Month, From: "2000-01-01", To: "2026-01-31"},
		"branch":     {Kind: TrialBalance, Format: JSON, Every: Month, From: "2026-01-01", To: "2026-01-31", Branch: "nope"},
		"currency":   {Kind: BalanceSheet, Format: JSON, Every: Month, From: "2026-01-01", To: "2026-01-31", Currency: "XXY"},
		"future seq": {Kind: IncomeStatement, Format: JSON, Every: Month, From: "2026-01-01", To: "2026-01-31", AsOfSeq: l.Head() + 1},
	} {
		var buf bytes.Buffer
		if _, err := Export(&buf, l, sp, s, time.Now()); err == nil || buf.Len() > 0 {
			t.Errorf("%s: error %v, %d bytes written", name, err, buf.Len())
		}
	}
}

// failingWriter fails once it has taken n bytes.
type failingWriter struct{ n int }

func (w *failingWriter) Write(b []byte) (int, error) {
	if len(b) > w.n {
		return 0, errors.New("disk full")
	}
	w.n -= len(b)
	return len(b), nil
}

func TestExportWriteFailure(t *testing.T) {
	l := books(t)
	for _, n := range []int{0, 100, 5000} {
		_, err := Export(&failingWriter{n}, l, Spec{Kind: TrialBalance, Format: CSV, Every: Month, From: "2026-01-01", To: "2026-12-31"}, signer(t), time.Now())
		if err == nil {
			t.Errorf("%d bytes: no error", n)
		}
	}
}

func TestSplit(t *testing.T) {
	for _, c := range []struct {
		from, to string
		every    Every
		want     string
	}{
		{"2026-01-01", "2026-12-31", Month, "2026-01-01 2026-02-01 2026-03-01 2026-04-01 2026-05-01 2026-06-01 2026-07-01 2026-08-01 2026-09-01 2026-10-01 2026-11-01 2026-12-01"},
		{"2026-01-31", "2026-03-01", Month, "2026-01-31 2026-02-01 2026-03-01"},
		{"2026-05-05", "2026-05-05", Month, "2026-05-05"},
		{"2026-02-15", "2027-01-01", Quarter, "2026-02-15 2026-04-01 2026-07-01 2026-10-01 2027-01-01"},
		{"2026-12-31", "2027-01-01", Quarter, "2026-12-31 2027-01-01"},
		{"2024-06-01", "2026-12-31", Year, "2024-06-01 2025-01-01 2026-01-01"},
		{"2016-01-01", "2025-12-31", Month, ""}, // 120 months: the most
	} {
		got, err := Split(c.from, c.to, c.every)
		if err != nil {
			t.Fatalf("%v: %v", c, err)
		}
		if c.want == "" {
			if len(got) != ledger.MaxReportPeriods {
				t.Fatalf("%v: %d periods", c, len(got))
			}
			continue
		}
		if s := strings.Join(got, " "); s != c.want {
			t.Errorf("%v: %s", c, s)
		}
	}
	for _, c := range [][3]string{{"2016-01-01", "2026-01-01", "month"}, {"2026-02-30", "2026-03-01", "month"},
		{"2026-03-02", "2026-03-01", "month"}, {"2026-01-01", "2026-03-01", "day"}, {"", "2026-03-01", "year"}} {
		if _, err := Split(c[0], c[1], Every(c[2])); err == nil {
			t.Errorf("%v: no error", c)
		}
	}
}

// resign recomputes a file's digest and signs its manifest again, as a
// writer with a bug, or someone with the key, would.
func resign(t *testing.T, file []byte, s *export.Signer) []byte {
	t.Helper()
	body := bytes.TrimSuffix(file, []byte("\n"))
	cut := bytes.LastIndexByte(body, '\n') + 1
	prefix, last := file[:cut], file[cut:]
	csvFile := bytes.HasPrefix(last, []byte(csvManifestPrefix))
	if csvFile {
		last = last[len(csvManifestPrefix):]
	} else {
		last = append([]byte{'{'}, last...)
	}
	var ml manifestLine
	var m Manifest
	if err := json.Unmarshal(last, &ml); err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(ml.Manifest, &m); err != nil {
		t.Fatal(err)
	}
	sum := sha256.Sum256(prefix)
	m.Bytes, m.SHA256 = uint64(len(prefix)), hex.EncodeToString(sum[:])
	raw, _ := json.Marshal(m)
	line, _ := json.Marshal(manifestLine{Manifest: raw, Signature: export.EncodeKey(s.Sign(signatureContext, raw))})
	out := slices.Clone(prefix)
	if csvFile {
		out = append(append(out, csvManifestPrefix...), line...)
	} else {
		out = append(out, line[1:]...)
	}
	return append(out, '\n')
}

// TestVerifyCatchesDamage: every single-byte change, every cut at a line
// boundary and anything appended fail; so does the wrong key, a missing
// key (intact, not verified), and a signature made for a journal export.
// A file whose figures don't add up fails even when it is signed.
func TestVerifyCatchesDamage(t *testing.T) {
	l := books(t)
	s := signer(t)
	other, _ := export.NewSigner(bytes.Repeat([]byte{9}, export.SeedSize))
	for _, format := range []Format{CSV, JSON} {
		file, _ := exportFile(t, l, Spec{Kind: TrialBalance, Format: format, Every: Quarter, From: "2026-01-01", To: "2026-12-31"}, s)
		check := func(what string, f []byte, key ed25519.PublicKey, want export.Status, problem string) {
			t.Helper()
			rep, _, _ := verifyWith(t, f, key)
			if rep.Status != want || problem != "" && !strings.Contains(strings.Join(rep.Problems, "\n"), problem) {
				t.Errorf("%s %s: %s, want %s with %q: %v", format, what, rep.Status, want, problem, rep.Problems)
			}
		}
		check("intact", file, nil, export.StatusIntact, "")
		check("wrong key", file, other.PublicKey(), export.StatusDamaged, "not the trusted key")
		check("appended", append(slices.Clone(file), "more\n"...), s.PublicKey(), export.StatusDamaged, "follow the manifest")
		check("empty", nil, s.PublicKey(), export.StatusDamaged, "not a report export")
		check("journal export", []byte("seq,time\n"), s.PublicKey(), export.StatusDamaged, "not a report export")
		// Every byte of a small file: two periods of one branch.
		small, _ := exportFile(t, l, Spec{Kind: TrialBalance, Format: format, Every: Month, From: "2026-11-15", To: "2026-12-31", Branch: "assets"}, s)
		for i := 0; i < len(small); i++ {
			f := slices.Clone(small)
			f[i] ^= 0x01
			if rep, _, _ := verifyWith(t, f, s.PublicKey()); rep.Status != export.StatusDamaged {
				t.Fatalf("%s: byte %d changed (%q), still %s", format, i, small[i], rep.Status)
			}
		}
		for i := 0; i < len(file); i++ {
			if file[i] != '\n' || i == len(file)-1 {
				continue
			}
			if rep, _, _ := verifyWith(t, file[:i+1], s.PublicKey()); rep.Status != export.StatusDamaged {
				t.Fatalf("%s: cut after byte %d, still %s", format, i, rep.Status)
			}
		}
		// The same manifest signed in a journal export's context.
		body := bytes.TrimSuffix(file, []byte("\n"))
		last := file[bytes.LastIndexByte(body, '\n')+1:]
		var ml manifestLine
		if format == CSV {
			json.Unmarshal(last[len(csvManifestPrefix):], &ml)
		} else {
			json.Unmarshal(append([]byte{'{'}, last...), &ml)
		}
		forged := bytes.Replace(file, []byte(ml.Signature), []byte(export.EncodeKey(s.Sign("ledgerd export manifest v1\x00", ml.Manifest))), 1)
		check("journal signature", forged, s.PublicKey(), export.StatusDamaged, "does not verify")

		// A figure changed and signed again: the digest and signature are
		// good, the arithmetic is not.
		var changed []byte
		if format == CSV {
			changed = bytes.Replace(file, []byte(",1000000,0,1000000,"), []byte(",1000001,0,1000001,"), 1)
		} else {
			changed = bytes.Replace(file, []byte(`"credits":1000000`), []byte(`"credits":1000001`), 1)
		}
		if bytes.Equal(changed, file) {
			t.Fatalf("%s: nothing to change", format)
		}
		check("signed bad figure", resign(t, changed, s), s.PublicKey(), export.StatusDamaged, "")
		check("signed good file", resign(t, file, s), s.PublicKey(), export.StatusVerified, "")
	}
}

// TestVerifyStatementArithmetic: a statement whose total, net income or
// balanced flag disagrees with its lines fails though signed.
func TestVerifyStatementArithmetic(t *testing.T) {
	l := books(t)
	s := signer(t)
	for _, c := range []struct {
		kind     Kind
		format   Format
		old, new string
		problem  string
	}{
		{BalanceSheet, CSV, ",balanced,USD,2,,,,,,,,true,", ",balanced,USD,2,,,,,,,,false,", "balanced"},
		{BalanceSheet, JSON, `"balanced":true`, `"balanced":false`, "balanced"},
		{IncomeStatement, CSV, ",net_income,", ",net_income,1", "net income"},
		{IncomeStatement, JSON, `"net_income":`, `"net_income":1`, "net income"},
		{TrialBalance, JSON, `"depth":1`, `"depth":2`, "depth"},
	} {
		file, _ := exportFile(t, l, Spec{Kind: c.kind, Format: c.format, Every: Quarter, From: "2026-01-01", To: "2026-12-31"}, s)
		changed := bytes.Replace(file, []byte(c.old), []byte(c.new), 1)
		if bytes.Equal(changed, file) {
			t.Fatalf("%s %s: %q not found in\n%s", c.kind, c.format, c.old, file)
		}
		rep, _, _ := verifyWith(t, resign(t, changed, s), s.PublicKey())
		if rep.Status != export.StatusDamaged || !strings.Contains(strings.Join(rep.Problems, "\n"), c.problem) {
			t.Errorf("%s %s: %s %v", c.kind, c.format, rep.Status, rep.Problems)
		}
	}
}
