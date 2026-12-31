package ledger

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"reflect"
	"slices"
	"strconv"
	"sync"
	"testing"
	"time"
)

// The fake clock starts at 2001-09-09T01:46:40Z.

// reportChart opens a small chart in USD and one EUR account pair:
//
//	assets 1000 (asset)        liabilities 2000    equity 3000
//	├── cash 1100              └── payables 2100   └── capital 3100
//	│   ├── checking 1110
//	│   └── savings 1120       revenue 4000        expenses 5000
//	├── receivables 1200       ├── sales 4100      └── rent 5100
//	└── depreciation 1900      └── fees 4200
//	    (credit: a contra asset)
//
// and suspense, an untyped USD account.
func reportChart(e *env) {
	e.t.Helper()
	for _, c := range []Command{
		chartAcct("assets", TypeAsset, "1000", "", ""),
		chartAcct("cash", "", "1100", "assets", ""),
		chartAcct("checking", "", "1110", "cash", ""),
		chartAcct("savings", "", "1120", "cash", ""),
		chartAcct("receivables", "", "1200", "assets", ""),
		chartAcct("depreciation", "", "1900", "assets", Credit),
		chartAcct("liabilities", TypeLiability, "2000", "", ""),
		chartAcct("payables", "", "2100", "liabilities", ""),
		chartAcct("equity", TypeEquity, "3000", "", ""),
		chartAcct("capital", "", "3100", "equity", ""),
		chartAcct("revenue", TypeRevenue, "4000", "", ""),
		chartAcct("sales", "", "4100", "revenue", ""),
		chartAcct("fees", "", "4200", "revenue", ""),
		chartAcct("expenses", TypeExpense, "5000", "", ""),
		chartAcct("rent", "", "5100", "expenses", ""),
		openAcct("suspense", "USD", Debit),
		{CreateAccount: &AccountSpec{ID: "eur-cash", Currency: "EUR", Type: TypeAsset}},
		{CreateAccount: &AccountSpec{ID: "eur-capital", Currency: "EUR", Type: TypeEquity}},
	} {
		e.do(c)
	}
}

func (e *env) trial(q ReportQuery) *TrialBalance {
	e.t.Helper()
	tb, err := e.l.TrialBalance(q)
	if err != nil {
		e.t.Fatal(err)
	}
	return tb
}

func lineOf(tb *TrialBalance, id string) *TrialBalanceLine {
	for i := range tb.Accounts {
		if tb.Accounts[i].Account == id {
			return &tb.Accounts[i]
		}
	}
	return nil
}

func TestReports(t *testing.T) {
	e := newEnv(t, true)
	reportChart(e)
	vd := func(c Command, day string) Command { return dated(c, time.Time{}, day, false) }
	// August, back-dated: capital in, rent paid, a sale on credit.
	e.do(vd(move(dr("checking", 10_000), cr("capital", 10_000)), "2001-08-01"))
	e.do(vd(move(dr("rent", 1_500), cr("checking", 1_500)), "2001-08-03"))
	e.do(vd(move(dr("receivables", 2_000), cr("sales", 2_000)), "2001-08-20"))
	e.do(vd(move(dr("rent", 300), cr("depreciation", 300)), "2001-08-31"))
	// September: the sale is paid, a fee earned, a bill owed, money moved
	// to savings, something unexplained parked in suspense.
	e.do(vd(move(dr("checking", 2_000), cr("receivables", 2_000)), "2001-09-02"))
	e.do(move(dr("savings", 250), cr("fees", 250))) // today, 2001-09-09
	e.do(vd(move(dr("rent", 700), cr("payables", 700)), "2001-09-05"))
	e.do(vd(move(dr("savings", 4_000), cr("checking", 4_000)), "2001-09-06"))
	e.do(vd(move(dr("suspense", 50), cr("payables", 50)), "2001-09-07"))
	// Forward-dated into October: not in a report through today.
	e.do(vd(move(dr("checking", 999), cr("sales", 999)), "2001-10-01"))
	// A hold is not in the books; its post is, on the post's day.
	h := e.do(hold(3600, dr("receivables", 400), cr("sales", 400))).Transfer
	e.do(hold(3600, dr("receivables", 77), cr("sales", 77)))
	e.do(postCmd(h.ID, 0))
	// EUR, on its own.
	e.do(Command{CreateTransfer: &TransferSpec{Currency: "EUR", Postings: []PostingSpec{dr("eur-cash", 500), cr("eur-capital", 500)}}})
	e.clock.Advance(24 * time.Hour) // 2001-09-10

	sept := ReportQuery{From: "2001-09-01", To: "2001-09-30"}
	tb := e.trial(ReportQuery{From: "2001-09-01", To: "2001-09-09"})
	if tb.From != "2001-09-01" || tb.To != "2001-09-09" || tb.AsOfSeq != e.l.Head() || tb.Closed {
		t.Fatalf("header %s %+v", tb.From, tb.ReportHeader)
	}
	// Chart order (by code, then uncoded accounts by ID), depths, and
	// every account, since each one moved.
	var order []string
	for _, ln := range tb.Accounts {
		order = append(order, ln.Account)
	}
	want := []string{"assets", "cash", "checking", "savings", "receivables", "depreciation", "liabilities", "payables",
		"equity", "capital", "revenue", "sales", "fees", "expenses", "rent", "eur-capital", "eur-cash", "suspense"}
	if !slices.Equal(order, want) {
		t.Fatalf("order %v", order)
	}
	ck := lineOf(tb, "checking")
	if ck.Depth != 2 || ck.Code != "1110" || ck.Type != TypeAsset || ck.Parent != "cash" ||
		ck.Opening != (ReportAmounts{Debits: 10_000, Credits: 1_500, Balance: 8_500}) ||
		ck.Period != (ReportAmounts{Debits: 2_000, Credits: 4_000, Balance: -2_000}) ||
		ck.Closing != (ReportAmounts{Debits: 12_000, Credits: 5_500, Balance: 6_500}) ||
		ck.DebitBalance != 6_500 || ck.CreditBalance != 0 || ck.Rollup != nil {
		t.Fatalf("checking %+v", ck)
	}
	if r := lineOf(tb, "cash").Rollup; r == nil || r.Balance != 6_500+4_250 {
		t.Fatalf("cash roll-up %+v", r)
	}
	if r := lineOf(tb, "assets").Rollup; r == nil || r.Balance != 10_750+400-300 {
		t.Fatalf("assets roll-up %+v", r)
	}
	if d := lineOf(tb, "depreciation"); d.Closing.Balance != 300 || d.CreditBalance != 300 {
		t.Fatalf("depreciation %+v", d)
	}
	if s := lineOf(tb, "sales"); s.Closing.Balance != 2_400 || s.Period.Balance != 400 {
		t.Fatalf("sales %+v (the forward-dated sale or the open hold counted?)", s)
	}
	if len(tb.Totals) != 2 || tb.Totals[0].Currency != "EUR" || tb.Totals[1].Currency != "USD" {
		t.Fatalf("totals %+v", tb.Totals)
	}
	for _, tot := range tb.Totals {
		if !tot.Balanced || tot.DebitBalances != tot.CreditBalances || tot.PeriodDebits != tot.PeriodCredits {
			t.Fatalf("unbalanced %+v", tot)
		}
	}
	if usd := tb.Totals[1]; usd.OpeningDebits != 13_800 || usd.PeriodDebits != 2_000+250+700+4_000+50+400 || usd.Exponent != 2 {
		t.Fatalf("USD totals %+v", usd)
	}

	// The October sale is counted in a report through October.
	if s := lineOf(e.trial(ReportQuery{To: "2001-10-31"}), "sales"); s.Closing.Balance != 3_399 {
		t.Fatalf("sales through October %+v", s)
	}

	// A branch: cash and its children, depths from the branch.
	br := e.trial(ReportQuery{To: "2001-09-30", Branch: "cash"})
	if len(br.Accounts) != 3 || br.Accounts[0].Account != "cash" || br.Accounts[0].Depth != 0 || br.Accounts[1].Depth != 1 ||
		br.Branch != "cash" || br.Totals[0].Balanced {
		t.Fatalf("branch %+v", br)
	}
	// Currency, and accounts with nothing.
	if eur := e.trial(ReportQuery{Currency: "EUR"}); len(eur.Accounts) != 2 || len(eur.Totals) != 1 {
		t.Fatalf("EUR %+v", eur)
	}
	e.do(chartAcct("idle", "", "1300", "assets", ""))
	if lineOf(e.trial(sept), "idle") != nil {
		t.Fatal("an idle account is listed")
	}
	if ln := lineOf(e.trial(ReportQuery{IncludeZero: true}), "idle"); ln == nil || ln.Closing != (ReportAmounts{}) || ln.Depth != 1 {
		t.Fatalf("idle with include_zero %+v", ln)
	}

	// The balance sheet at the end of September.
	bs, err := e.l.BalanceSheet(ReportQuery{From: "2001-09-05", To: "2001-09-30"})
	if err != nil {
		t.Fatal(err)
	}
	if bs.To != "2001-09-30" || len(bs.Currencies) != 2 {
		t.Fatalf("balance sheet %+v", bs)
	}
	usd := bs.Currencies[1]
	if usd.Assets.Total != 6_500+4_250+400-300 || usd.Liabilities.Total != 750 || usd.Equity.Total != 10_000 ||
		usd.Earnings != 2_400+250-2_500 || usd.Unclassified != 50 || !usd.Balanced {
		t.Fatalf("USD balance sheet %+v", usd)
	}
	if a := usd.Assets.Accounts[0]; a.Account != "assets" || a.Balance != 0 || a.Rollup == nil || *a.Rollup != usd.Assets.Total {
		t.Fatalf("assets line %+v", a)
	}
	for _, ln := range usd.Assets.Accounts {
		if ln.Account == "depreciation" && (ln.Balance != 300 || ln.Rollup != nil) {
			t.Fatalf("contra asset %+v", ln)
		}
	}
	if eur := bs.Currencies[0]; eur.Assets.Total != 500 || eur.Equity.Total != 500 || !eur.Balanced {
		t.Fatalf("EUR balance sheet %+v", eur)
	}

	// The income statement for September, and for August.
	is, err := e.l.IncomeStatement(sept)
	if err != nil {
		t.Fatal(err)
	}
	if len(is.Currencies) != 1 {
		t.Fatalf("income statement %+v", is)
	}
	in := is.Currencies[0]
	if in.Revenue.Total != 650 || in.Expenses.Total != 700 || in.NetIncome != -50 {
		t.Fatalf("September %+v", in)
	}
	if r := in.Revenue.Accounts[0]; r.Account != "revenue" || r.Rollup == nil || *r.Rollup != 650 {
		t.Fatalf("revenue line %+v", r)
	}
	is, _ = e.l.IncomeStatement(ReportQuery{From: "2001-08-01", To: "2001-08-31"})
	if in := is.Currencies[0]; in.Revenue.Total != 2_000 || in.Expenses.Total != 1_800 || in.NetIncome != 200 {
		t.Fatalf("August %+v", in)
	}

	// Close August: its reports are final, at any later entry.
	e.do(closeCmdThrough("2001-08-31", "August"))
	aug := ReportQuery{From: "2001-08-01", To: "2001-08-31"}
	before := e.trial(aug)
	if !before.Closed || e.trial(sept).Closed {
		t.Fatal("closed flag")
	}
	e.do(dated(move(dr("rent", 5), cr("checking", 5)), time.Time{}, "2001-08-15", true)) // moved to 2001-09-01
	e.do(move(dr("rent", 6), cr("checking", 6)))
	after := e.trial(aug)
	before.AsOfSeq, after.AsOfSeq = 0, 0
	if !reflect.DeepEqual(before, after) {
		t.Fatalf("a closed period's trial balance changed:\n%+v\n%+v", before, after)
	}
	// As of an earlier entry.
	old := e.trial(ReportQuery{To: "2001-09-30", AsOfSeq: 2})
	if old.AsOfSeq != 2 || lineOf(old, "rent").Closing.Balance != 1_500 || lineOf(old, "sales") != nil {
		t.Fatalf("as of 2 %+v", old)
	}

	// The same after a restart, from the snapshot or the log.
	now := e.trial(sept)
	e.restart()
	if again := e.trial(sept); !reflect.DeepEqual(now, again) {
		t.Fatalf("after restart:\n%+v\n%+v", now, again)
	}

	// Bad queries.
	for name, q := range map[string]ReportQuery{
		"from":        {From: "2001-02-30"},
		"to":          {To: "1969-12-31"},
		"order":       {From: "2001-09-02", To: "2001-09-01"},
		"currency":    {Currency: "usd"},
		"as of":       {AsOfSeq: e.l.Head() + 1},
		"no branch":   {Branch: "nobody"},
		"to too late": {To: "9999-12-31"},
	} {
		_, err := e.l.TrialBalance(q)
		var le *Error
		if !errors.As(err, &le) || (le.Code != CodeInvalid && le.Code != CodeNotFound) {
			t.Errorf("%s: %v", name, err)
		}
	}
	if _, err := e.l.IncomeStatement(ReportQuery{Branch: "nobody"}); err == nil {
		t.Error("income statement of a missing branch")
	}
	if _, err := e.l.BalanceSheet(ReportQuery{To: "x"}); err == nil {
		t.Error("balance sheet with a bad date")
	}
}

// TestReportsMatchTheJournal holds trial balances over random histories,
// periods and branches to a plain fold of the journal by value date.
func TestReportsMatchTheJournal(t *testing.T) {
	for seed := uint64(1); seed <= 8; seed++ {
		rng := rand.New(rand.NewPCG(seed, 99))
		e := newEnv(t, false)
		ids := []string{}
		for i := range 12 {
			id := "a" + string(rune('a'+i))
			spec := &AccountSpec{ID: id, Currency: "USD", Type: TypeAsset}
			if i > 0 && rng.IntN(3) > 0 {
				spec.Parent = ids[rng.IntN(len(ids))]
				spec.Type = ""
			}
			if rng.IntN(4) == 0 {
				spec.NormalBalance = Credit
			}
			e.do(Command{CreateAccount: spec})
			ids = append(ids, id)
		}
		var holds []string
		for range 300 {
			a, b := ids[rng.IntN(len(ids))], ids[rng.IntN(len(ids))]
			if a == b {
				continue
			}
			amt := int64(1 + rng.IntN(1000))
			switch rng.IntN(5) {
			case 0:
				holds = append(holds, e.do(hold(30*86400, dr(a, amt), cr(b, amt))).Transfer.ID)
			case 1:
				if len(holds) > 0 {
					e.do(postCmd(holds[0], 0))
					holds = holds[1:]
					continue
				}
				fallthrough
			default:
				day := time.Date(2001, 8, 1, 0, 0, 0, 0, time.UTC).AddDate(0, 0, rng.IntN(70)).Format(DateLayout)
				c := move(dr(a, amt), cr(b, amt))
				if rng.IntN(3) > 0 {
					c = dated(c, time.Time{}, day, false)
				}
				e.do(c)
			}
			e.clock.Advance(time.Duration(rng.IntN(7200)) * time.Second)
		}
		head := e.l.Head()
		for range 20 {
			q := ReportQuery{To: time.Date(2001, 8, 1, 0, 0, 0, 0, time.UTC).AddDate(0, 0, rng.IntN(80)).Format(DateLayout),
				AsOfSeq: uint64(rng.IntN(int(head) + 1)), IncludeZero: rng.IntN(2) == 0}
			if rng.IntN(2) == 0 {
				q.From = time.Date(2001, 7, 25, 0, 0, 0, 0, time.UTC).AddDate(0, 0, rng.IntN(80)).Format(DateLayout)
				if q.From > q.To {
					q.From, q.To = q.To, q.From
				}
			}
			if rng.IntN(2) == 0 {
				q.Branch = ids[rng.IntN(len(ids))]
			}
			got := e.trial(q)
			checkTrial(t, e, q, got)
		}
	}
}

// checkTrial folds the journal entry by entry, by each entry's value date
// as the journal reports it, and compares every account's figures.
func checkTrial(t *testing.T, e *env, q ReportQuery, got *TrialBalance) {
	t.Helper()
	e.l.mu.RLock()
	j := e.l.st.journal()
	asOf := q.AsOfSeq
	if asOf == 0 {
		asOf = j.head()
	}
	inBranch := map[string]bool{}
	var walk func(id string)
	walk = func(id string) {
		inBranch[id] = true
		for _, k := range e.l.st.kids[id] {
			walk(k)
		}
	}
	if q.Branch != "" {
		walk(q.Branch)
	} else {
		for _, id := range e.l.st.order {
			inBranch[id] = true
		}
	}
	open, per := map[string]*Balance{}, map[string]*Balance{}
	for id := range inBranch {
		open[id], per[id] = &Balance{}, &Balance{}
	}
	for seq := uint64(1); seq <= asOf; seq++ {
		en := j.entry(seq)
		vd := j.valueDate(seq)
		if vd > q.To {
			continue
		}
		for _, ln := range en.Lines {
			if !inBranch[ln.Account] {
				continue
			}
			b := per[ln.Account]
			if q.From != "" && vd < q.From {
				b = open[ln.Account]
			}
			if ln.Direction == Debit {
				b.DebitsPosted += ln.Posted
			} else {
				b.CreditsPosted += ln.Posted
			}
		}
	}
	e.l.mu.RUnlock()
	seen := 0
	var debits, credits int64
	for _, ln := range got.Accounts {
		seen++
		o, p := open[ln.Account], per[ln.Account]
		if o == nil {
			t.Fatalf("%+v: account %s is outside the branch", q, ln.Account)
		}
		if ln.Opening.Debits != o.DebitsPosted || ln.Opening.Credits != o.CreditsPosted ||
			ln.Period.Debits != p.DebitsPosted || ln.Period.Credits != p.CreditsPosted ||
			ln.Closing.Debits != o.DebitsPosted+p.DebitsPosted || ln.Closing.Credits != o.CreditsPosted+p.CreditsPosted {
			t.Fatalf("%+v: account %s: %+v, journal open %+v period %+v", q, ln.Account, ln, *o, *p)
		}
		debits += ln.DebitBalance
		credits += ln.CreditBalance
	}
	active := 0
	for id := range inBranch {
		if q.IncludeZero || *open[id] != (Balance{}) || *per[id] != (Balance{}) {
			active++
		}
	}
	// Without include_zero, an idle parent of an active child is listed.
	if q.IncludeZero && seen != len(inBranch) || !q.IncludeZero && seen < active {
		t.Fatalf("%+v: %d accounts listed, %d in the branch, %d active", q, seen, len(inBranch), active)
	}
	if q.Branch == "" && debits != credits {
		t.Fatalf("%+v: columns %d and %d", q, debits, credits)
	}
}

// reportBenchEntries is the journal BenchmarkReports reads: a year of
// two-line transfers between the 200 leaves of a chart of accounts.
const reportBenchEntries = 1_000_000

var reportBench struct {
	once sync.Once
	l    *Ledger
	err  error
}

// reportLedger builds, once, a ledger whose clock runs through 2001 as
// the entries go in, with five typed roots and 40 leaves under each.
func reportLedger() (*Ledger, error) {
	reportBench.once.Do(func() {
		clock := newClock()
		l, err := Open(Options{Clock: clock.Now, SweepInterval: -1, MaxBatch: 64})
		if err != nil {
			reportBench.err = err
			return
		}
		ctx := context.Background()
		var leaves []string
		for i, typ := range []AccountType{TypeAsset, TypeLiability, TypeEquity, TypeRevenue, TypeExpense} {
			root := string(typ)
			if _, err := l.Do(ctx, chartAcct(root, typ, strconv.Itoa((i+1)*1000), "", ""), nil); err != nil {
				reportBench.err = err
				return
			}
			for k := range 40 {
				id := fmt.Sprintf("%s-%02d", root, k)
				if _, err := l.Do(ctx, chartAcct(id, "", strconv.Itoa((i+1)*1000+k+1), root, ""), nil); err != nil {
					reportBench.err = err
					return
				}
				leaves = append(leaves, id)
			}
		}
		const batch = 1_000
		step := 365 * 24 * time.Hour / (reportBenchEntries / batch)
		specs := make([]TransferSpec, 0, batch)
		for n := 0; n < reportBenchEntries; {
			specs = specs[:0]
			for ; len(specs) < batch && n < reportBenchEntries; n++ {
				from, to := (n*7919)%len(leaves), (n*104729+1)%len(leaves)
				if from == to {
					to = (to + 1) % len(leaves)
				}
				specs = append(specs, TransferSpec{Currency: "USD", Postings: []PostingSpec{
					dr(leaves[from], int64(n%1000+1)), cr(leaves[to], int64(n%1000+1))}})
			}
			if _, err := l.Do(ctx, Command{CreateBatch: &BatchSpec{Transfers: specs}}, nil); err != nil {
				reportBench.err = err
				return
			}
			clock.Advance(step)
		}
		reportBench.l = l
	})
	return reportBench.l, reportBench.err
}

// BenchmarkReports reads each report over the year of the journal,
// reporting the time per journal entry read.
//
//	go test -run=^$ -bench=Reports ./internal/ledger/
func BenchmarkReports(b *testing.B) {
	l, err := reportLedger()
	if err != nil {
		b.Fatal(err)
	}
	head := l.Head()
	q := ReportQuery{From: "2001-09-09", To: "2002-09-08"}
	for name, run := range map[string]func() error{
		"trial-balance":    func() error { _, err := l.TrialBalance(q); return err },
		"balance-sheet":    func() error { _, err := l.BalanceSheet(q); return err },
		"income-statement": func() error { _, err := l.IncomeStatement(q); return err },
	} {
		b.Run(name, func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				if err := run(); err != nil {
					b.Fatal(err)
				}
			}
			b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N)/float64(head), "ns/entry")
		})
	}
}
