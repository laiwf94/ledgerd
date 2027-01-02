package ledger

import (
	"encoding/json"
	"fmt"
	"math/big"
	"math/rand"
	"slices"
	"strings"
)

// The reference model's chart of accounts and reports. Roll-ups are checked
// two ways: the ledger's must equal the model's, which adds up each subtree
// afresh from the accounts' histories (see model.rollup), and each must
// equal the account's own totals plus its children's roll-ups as the
// ledger itself returns them. Reports are checked against a fold of the
// model's journal by value date, written here without reference to the
// ledger's: every line of every report, in chart order, and every total,
// with big.Int arithmetic so the model also says when a total can't fit.

// mRepAcct is an account as the model's report sees it: its posted debits
// and credits before the period (open) and in it (per), and its roll-up of
// open and per over its subtree.
type mRepAcct struct {
	a                *mAcct
	open, per, roll  [2]int64 // debits, credits
	perRoll          [2]int64 // the roll-up of per alone
	parent, kids, at int      // parent's index in the report (-1 for a top), children in it, depth
}

// mReport is the model's fold for a query: the accounts in chart order and
// the header the report should carry.
type mReport struct {
	from  string
	head  ReportHeader
	accts []mRepAcct
}

// report folds the model's journal for q. A balance sheet (sheet) counts
// every entry from the beginning. The code is why the query is refused.
func (m *model) report(q ReportQuery, sheet bool) (*mReport, Code) {
	to := q.To
	if to == "" {
		to = m.now.UTC().Format(DateLayout)
	}
	from := q.From
	if sheet {
		from = ""
	}
	if from != "" && from > to {
		return nil, CodeInvalid
	}
	asOf := q.AsOfSeq
	if asOf == 0 {
		asOf = m.head
	}
	rep := &mReport{from: from, head: ReportHeader{To: to, Branch: q.Branch, Currency: q.Currency, AsOfSeq: asOf}}
	for _, p := range m.periods {
		if p.seq <= asOf && to <= p.through {
			rep.head.Closed = true
		}
	}
	// The accounts it covers.
	in := map[string]*mRepAcct{}
	var ids []string
	if q.Branch != "" {
		b, ok := m.accts[q.Branch]
		if !ok {
			return nil, CodeNotFound
		}
		if q.Currency == "" || b.cur == q.Currency {
			for stack := []string{b.id}; len(stack) > 0; {
				id := stack[len(stack)-1]
				stack = append(stack[:len(stack)-1], m.accts[id].kids...)
				ids = append(ids, id)
			}
		}
	} else {
		for id, a := range m.accts {
			if q.Currency == "" || a.cur == q.Currency {
				ids = append(ids, id)
			}
		}
	}
	for _, id := range ids {
		in[id] = &mRepAcct{a: m.accts[id]}
	}
	// The fold: posted amounts only, by value date.
	for _, e := range m.journal[:asOf] {
		if e.day > to {
			continue
		}
		for _, ln := range e.lines {
			ra := in[ln.acct]
			if ra == nil || ln.posted == 0 {
				continue
			}
			side := 0
			if ln.dir == Credit {
				side = 1
			}
			if from != "" && e.day < from {
				ra.open[side] += ln.posted
			} else {
				ra.per[side] += ln.posted
			}
		}
	}
	// Roll-ups, over the subtree within the report.
	var roll func(id string) ([2]int64, [2]int64)
	roll = func(id string) ([2]int64, [2]int64) {
		ra := in[id]
		ra.roll = [2]int64{ra.open[0] + ra.per[0], ra.open[1] + ra.per[1]}
		ra.perRoll = ra.per
		for _, k := range ra.a.kids {
			if in[k] == nil {
				continue
			}
			r, pr := roll(k)
			for s := range 2 {
				ra.roll[s] += r[s]
				ra.perRoll[s] += pr[s]
			}
		}
		return ra.roll, ra.perRoll
	}
	kept := map[string]bool{}
	for _, id := range ids {
		if p := in[id].a.parent; p == "" || in[p] == nil {
			roll(id)
		}
	}
	for _, id := range ids {
		if q.IncludeZero || in[id].roll != [2]int64{} {
			kept[id] = true
		}
	}
	// Chart order: each account followed by its subtree, siblings by code,
	// then those without a code by ID.
	order := func(list []string) []string {
		list = slices.Clone(list)
		slices.SortFunc(list, func(x, y string) int {
			a, b := m.accts[x], m.accts[y]
			switch {
			case a.code != "" && b.code != "":
				return strings.Compare(a.code, b.code)
			case a.code != "":
				return -1
			case b.code != "":
				return 1
			}
			return strings.Compare(x, y)
		})
		return list
	}
	var tops []string
	for id := range kept {
		if p := m.accts[id].parent; !kept[p] {
			tops = append(tops, id)
		}
	}
	var visit func(id string, parent, depth int)
	visit = func(id string, parent, depth int) {
		ra := *in[id]
		ra.parent, ra.at = parent, depth
		var kids []string
		for _, k := range ra.a.kids {
			if kept[k] {
				kids = append(kids, k)
			}
		}
		ra.kids = len(kids)
		rep.accts = append(rep.accts, ra)
		me := len(rep.accts) - 1
		for _, k := range order(kids) {
			visit(k, me, depth+1)
		}
	}
	for _, id := range order(tops) {
		visit(id, -1, 0)
	}
	return rep, ""
}

func (ra *mRepAcct) account() ReportAccount {
	a := ra.a
	return ReportAccount{Account: a.id, Code: a.code, Type: a.typ, Parent: a.parent, Depth: ra.at, Currency: a.cur,
		Exponent: int(mExponents[a.cur]), NormalBalance: a.normal}
}

// currencies lists the currencies of the report's accounts, sorted.
func (r *mReport) currencies() []string {
	var out []string
	for _, ra := range r.accts {
		if !slices.Contains(out, ra.a.cur) {
			out = append(out, ra.a.cur)
		}
	}
	slices.Sort(out)
	return out
}

// mSigned is the balance of debits d and credits c on side normal.
func mSigned(d, c int64, normal Direction) int64 {
	if normal == Debit {
		return d - c
	}
	return c - d
}

func mAmounts(t [2]int64, normal Direction) ReportAmounts {
	return ReportAmounts{Debits: t[0], Credits: t[1], Balance: mSigned(t[0], t[1], normal)}
}

// mSum is a running total that remembers whether any partial sum, taken in
// the order the report lists its accounts, left the range of an int64.
type mSum struct {
	v   big.Int
	out bool
}

func (s *mSum) add(v int64) {
	s.v.Add(&s.v, big.NewInt(v))
	s.out = s.out || !s.v.IsInt64()
}

func (s *mSum) get() int64 { return s.v.Int64() }

// trialBalance is the model's trial balance, or the code refusing it.
func (m *model) trialBalance(q ReportQuery) (*TrialBalance, Code) {
	r, code := m.report(q, false)
	if code != "" {
		return nil, code
	}
	tb := &TrialBalance{From: r.from, ReportHeader: r.head, Accounts: []TrialBalanceLine{}, Totals: []TrialBalanceTotals{}}
	for _, cur := range r.currencies() {
		var od, oc, pd, pc, db, cb mSum
		for i := range r.accts {
			ra := &r.accts[i]
			if ra.a.cur != cur {
				continue
			}
			od.add(ra.open[0])
			oc.add(ra.open[1])
			pd.add(ra.per[0])
			pc.add(ra.per[1])
			d, c := ra.open[0]+ra.per[0], ra.open[1]+ra.per[1]
			if d >= c {
				db.add(d - c)
			} else {
				cb.add(c - d)
			}
		}
		for _, s := range []*mSum{&od, &oc, &pd, &pc, &db, &cb} {
			if s.out {
				return nil, CodeOverflow
			}
		}
		tb.Totals = append(tb.Totals, TrialBalanceTotals{Currency: cur, Exponent: int(mExponents[cur]),
			OpeningDebits: od.get(), OpeningCredits: oc.get(), PeriodDebits: pd.get(), PeriodCredits: pc.get(),
			DebitBalances: db.get(), CreditBalances: cb.get(),
			Balanced: od.get() == oc.get() && pd.get() == pc.get() && db.get() == cb.get()})
	}
	for i := range r.accts {
		ra := &r.accts[i]
		n := ra.a.normal
		closing := [2]int64{ra.open[0] + ra.per[0], ra.open[1] + ra.per[1]}
		ln := TrialBalanceLine{ReportAccount: ra.account(), Opening: mAmounts(ra.open, n), Period: mAmounts(ra.per, n), Closing: mAmounts(closing, n)}
		if closing[0] >= closing[1] {
			ln.DebitBalance = closing[0] - closing[1]
		} else {
			ln.CreditBalance = closing[1] - closing[0]
		}
		if ra.kids > 0 {
			roll := mAmounts(ra.roll, n)
			ln.Rollup = &roll
		}
		tb.Accounts = append(tb.Accounts, ln)
	}
	return tb, ""
}

// mSection is a statement section the model builds: its lines, and its
// total with whether a partial sum left the range of an int64.
type mSection struct {
	s     ReportSection
	total mSum
}

// add lists account ra with its own totals and its subtree's, and adds its
// own balance on side to the total.
func (sec *mSection) add(ra *mRepAcct, own, roll [2]int64, side Direction) {
	ln := ReportLine{ReportAccount: ra.account(), Balance: mSigned(own[0], own[1], ra.a.normal)}
	if ra.kids > 0 {
		v := mSigned(roll[0], roll[1], ra.a.normal)
		ln.Rollup = &v
	}
	sec.s.Accounts = append(sec.s.Accounts, ln)
	sec.total.add(mSigned(own[0], own[1], side))
	sec.s.Total = sec.total.get()
}

func newMSection() *mSection { return &mSection{s: ReportSection{Accounts: []ReportLine{}}} }

// fits returns the sum of vs and whether it fits an int64.
func fits(vs ...int64) (int64, bool) {
	var s big.Int
	for _, v := range vs {
		s.Add(&s, big.NewInt(v))
	}
	return s.Int64(), s.IsInt64()
}

const mMinInt64 = -1 << 63

// balanceSheet is the model's balance sheet, or the code refusing it.
func (m *model) balanceSheet(q ReportQuery) (*BalanceSheet, Code) {
	r, code := m.report(q, true)
	if code != "" {
		return nil, code
	}
	bs := &BalanceSheet{ReportHeader: r.head, Currencies: []BalanceSheetCurrency{}}
	for _, cur := range r.currencies() {
		assets, liabs, equity := newMSection(), newMSection(), newMSection()
		var revenue, expenses, unclassified mSum
		for i := range r.accts {
			ra := &r.accts[i]
			if ra.a.cur != cur {
				continue
			}
			switch ra.a.typ {
			case TypeAsset:
				assets.add(ra, ra.per, ra.roll, Debit)
			case TypeLiability:
				liabs.add(ra, ra.per, ra.roll, Credit)
			case TypeEquity:
				equity.add(ra, ra.per, ra.roll, Credit)
			case TypeRevenue:
				revenue.add(mSigned(ra.per[0], ra.per[1], Credit))
			case TypeExpense:
				expenses.add(mSigned(ra.per[0], ra.per[1], Debit))
			default:
				unclassified.add(mSigned(ra.per[0], ra.per[1], Debit))
			}
		}
		for _, s := range []*mSum{&assets.total, &liabs.total, &equity.total, &revenue, &expenses, &unclassified} {
			if s.out {
				return nil, CodeOverflow
			}
		}
		earnings, ok := fits(revenue.get(), -expenses.get())
		if !ok || expenses.get() == mMinInt64 {
			return nil, CodeOverflow
		}
		c := BalanceSheetCurrency{Currency: cur, Exponent: int(mExponents[cur]), Assets: assets.s, Liabilities: liabs.s, Equity: equity.s,
			Earnings: earnings, Unclassified: unclassified.get()}
		left, f1 := fits(c.Assets.Total, c.Unclassified)
		right, f2 := fits(c.Liabilities.Total, c.Equity.Total)
		_, f3 := fits(right, c.Earnings)
		right3, _ := fits(c.Liabilities.Total, c.Equity.Total, c.Earnings)
		c.Balanced = f1 && f2 && f3 && left == right3
		bs.Currencies = append(bs.Currencies, c)
	}
	return bs, ""
}

// incomeStatement is the model's income statement, or the code refusing it.
func (m *model) incomeStatement(q ReportQuery) (*IncomeStatement, Code) {
	r, code := m.report(q, false)
	if code != "" {
		return nil, code
	}
	is := &IncomeStatement{From: r.from, ReportHeader: r.head, Currencies: []IncomeStatementCurrency{}}
	for _, cur := range r.currencies() {
		rev, exp := newMSection(), newMSection()
		found := false
		for i := range r.accts {
			ra := &r.accts[i]
			switch {
			case ra.a.cur != cur:
			case ra.a.typ == TypeRevenue:
				rev.add(ra, ra.per, ra.perRoll, Credit)
				found = true
			case ra.a.typ == TypeExpense:
				exp.add(ra, ra.per, ra.perRoll, Debit)
				found = true
			}
		}
		if !found {
			continue
		}
		if rev.total.out || exp.total.out {
			return nil, CodeOverflow
		}
		net, ok := fits(rev.s.Total, -exp.s.Total)
		if !ok || exp.s.Total == mMinInt64 {
			return nil, CodeOverflow
		}
		is.Currencies = append(is.Currencies, IncomeStatementCurrency{Currency: cur, Exponent: int(mExponents[cur]),
			Revenue: rev.s, Expenses: exp.s, NetIncome: net})
	}
	return is, ""
}

// reportQuery draws a query: a period that is sometimes open-ended and now
// and then backwards, the whole ledger or a branch (sometimes of an account
// that does not exist), a currency now and then, and an earlier entry half
// the time.
func reportQuery(r *rand.Rand, m *model) ReportQuery {
	day := func() string { return m.now.UTC().AddDate(0, 0, -14+r.Intn(18)).Format(DateLayout) }
	q := ReportQuery{IncludeZero: r.Intn(2) == 0}
	if r.Intn(4) != 0 {
		q.From = day()
	}
	if r.Intn(4) != 0 {
		q.To = day()
		if q.From > q.To && r.Intn(8) != 0 {
			q.From, q.To = q.To, q.From
		}
	}
	if r.Intn(2) == 0 {
		ids := slices.Sorted(func(yield func(string) bool) {
			for id := range m.accts {
				if !yield(id) {
					return
				}
			}
		})
		q.Branch = "h" // never opened
		if r.Intn(12) != 0 {
			q.Branch = ids[r.Intn(len(ids))]
		}
	}
	if r.Intn(4) == 0 {
		q.Currency = []string{"USD", "EUR", "JPY"}[r.Intn(3)]
	}
	if m.head > 0 && r.Intn(2) == 0 {
		q.AsOfSeq = 1 + uint64(r.Int63n(int64(m.head)))
	}
	return q
}

// sameReport compares a report the ledger returned, or its error, with the
// model's.
func sameReport(what string, q ReportQuery, got any, err error, want any, code Code) error {
	if codeOf(err) != code {
		return fmt.Errorf("%s %+v: ledger %v, model says %q", what, q, err, code)
	}
	if code != "" {
		return nil
	}
	g, _ := json.Marshal(got)
	w, _ := json.Marshal(want)
	if string(g) != string(w) {
		return fmt.Errorf("%s %+v:\nledger %s\nmodel  %s", what, q, g, w)
	}
	return nil
}

// checkReports compares the ledger's trial balance, balance sheet and
// income statement with the model's for the whole ledger and for a random
// query, requires the whole ledger to balance in every currency, and
// requires the report of a closed period, a random one each time, to read
// the same at the entry it closed at as it does now. Every report folds the
// whole journal, so the model runs this every other round, a few reports
// at a time.
func checkReports(l *Ledger, m *model, r *rand.Rand) error {
	queries := []ReportQuery{{IncludeZero: r.Intn(2) == 0}, reportQuery(r, m)}
	for _, q := range queries {
		tb, err := l.TrialBalance(q)
		wtb, code := m.trialBalance(q)
		if e := sameReport("trial balance", q, tb, err, wtb, code); e != nil {
			return e
		}
		bs, err := l.BalanceSheet(q)
		wbs, code := m.balanceSheet(q)
		if e := sameReport("balance sheet", q, bs, err, wbs, code); e != nil {
			return e
		}
		is, err := l.IncomeStatement(q)
		wis, code := m.incomeStatement(q)
		if e := sameReport("income statement", q, is, err, wis, code); e != nil {
			return e
		}
		// Double entry, whatever the model says: across the whole ledger
		// every currency balances.
		if q.Branch == "" && q.Currency == "" {
			for _, t := range tbTotals(tb) {
				if !t.Balanced {
					return fmt.Errorf("trial balance %+v: %s does not balance: %+v", q, t.Currency, t)
				}
			}
			// The balance sheet balances too, though the sums of its two
			// sides may not fit an int64, when it can't say so.
			for _, c := range bsCurrencies(bs) {
				_, lok := fits(c.Assets.Total, c.Unclassified)
				_, pok := fits(c.Liabilities.Total, c.Equity.Total)
				_, rok := fits(c.Liabilities.Total, c.Equity.Total, c.Earnings)
				var l2, r2 big.Int
				l2.Add(big.NewInt(c.Assets.Total), big.NewInt(c.Unclassified))
				r2.Add(big.NewInt(c.Liabilities.Total), big.NewInt(c.Equity.Total))
				r2.Add(&r2, big.NewInt(c.Earnings))
				if l2.Cmp(&r2) != 0 || !c.Balanced && lok && pok && rok {
					return fmt.Errorf("balance sheet %+v: %s does not balance: %+v", q, c.Currency, c)
				}
			}
		}
	}
	if err := checkPeriodReports(l, m, r); err != nil {
		return err
	}
	if len(m.periods) > 0 {
		p := m.periods[r.Intn(len(m.periods))]
		q := ReportQuery{To: p.through}
		now, err := l.TrialBalance(q)
		if codeOf(err) == CodeOverflow {
			return nil
		}
		if err != nil {
			return err
		}
		q.AsOfSeq = p.seq // 0, closed before the first entry, reads the newest: trivially the same
		then, err := l.TrialBalance(q)
		if err != nil {
			return err
		}
		if !then.Closed || !now.Closed {
			return fmt.Errorf("the trial balance through %s is not marked closed", p.through)
		}
		g, _ := json.Marshal(now.Accounts)
		w, _ := json.Marshal(then.Accounts)
		if string(g) != string(w) {
			return fmt.Errorf("the closed period through %s changed since it closed at entry %d:\nthen %s\nnow  %s", p.through, p.seq, w, g)
		}
	}
	return nil
}

// checkPeriodReports splits a random query's days into one to four
// periods and requires the one-pass reports of one kind, chosen at random,
// to be the model's report of each period, read at the same entry.
func checkPeriodReports(l *Ledger, m *model, r *rand.Rand) error {
	q := reportQuery(r, m)
	if q.From == "" {
		q.From = m.now.UTC().AddDate(0, 0, -14).Format(DateLayout)
	}
	starts := []string{q.From}
	for range r.Intn(4) {
		d := dayStart(starts[len(starts)-1]).AddDate(0, 0, 1+r.Intn(6)).Format(DateLayout)
		starts = append(starts, d)
	}
	if r.Intn(2) == 0 {
		q.From = "" // given by starts
	}
	var got []any
	var err error
	kind := r.Intn(3)
	switch kind {
	case 0:
		err = l.TrialBalances(q, starts, func(tb *TrialBalance) error { got = append(got, tb); return nil })
	case 1:
		err = l.BalanceSheets(q, starts, func(bs *BalanceSheet) error { got = append(got, bs); return nil })
	default:
		err = l.IncomeStatements(q, starts, func(is *IncomeStatement) error { got = append(got, is); return nil })
	}
	// The model reads every period at the entry the ledger read them at.
	if q.AsOfSeq == 0 {
		q.AsOfSeq = m.head
	}
	to := q.To
	if to == "" {
		to = m.now.UTC().Format(DateLayout)
	}
	var firstCode Code
	for i := range starts {
		pq := q
		pq.From, pq.To = starts[i], to
		if i+1 < len(starts) {
			pq.To = dayStart(starts[i+1]).AddDate(0, 0, -1).Format(DateLayout)
		}
		var want any
		var code Code
		switch kind {
		case 0:
			want, code = m.trialBalance(pq)
		case 1:
			want, code = m.balanceSheet(pq)
		default:
			want, code = m.incomeStatement(pq)
		}
		if starts[len(starts)-1] > to {
			code = CodeInvalid // the last period starts after to
		}
		if code != "" {
			if firstCode == "" {
				firstCode = code
			}
			continue
		}
		if firstCode != "" {
			break // the ledger stopped at the first period that failed
		}
		if i >= len(got) {
			return fmt.Errorf("period reports %+v %v: %d reports, then %v", q, starts, len(got), err)
		}
		if e := sameReport(fmt.Sprintf("period %d report", i), pq, got[i], nil, want, ""); e != nil {
			return e
		}
	}
	if codeOf(err) != firstCode {
		return fmt.Errorf("period reports %+v %v: ledger %v, model says %q", q, starts, err, firstCode)
	}
	return nil
}

func tbTotals(tb *TrialBalance) []TrialBalanceTotals {
	if tb == nil {
		return nil
	}
	return tb.Totals
}

func bsCurrencies(bs *BalanceSheet) []BalanceSheetCurrency {
	if bs == nil {
		return nil
	}
	return bs.Currencies
}

// checkRollups requires the roll-up of every account with children, as the
// ledger returns it, to be its own totals plus those of its children's
// subtrees, also as the ledger returns them.
func checkRollups(l *Ledger, m *model) error {
	for id, ma := range m.accts {
		if len(ma.kids) == 0 {
			continue
		}
		a, err := l.Account(id, 0)
		if err != nil {
			return err
		}
		if a.Rollup == nil || a.Children != len(ma.kids) {
			return fmt.Errorf("account %s has %d children but the ledger gives %d and roll-up %v", id, len(ma.kids), a.Children, a.Rollup)
		}
		var sum [4]big.Int
		add := func(b Balance) {
			for i, v := range []int64{b.DebitsPosted, b.CreditsPosted, b.DebitsPending, b.CreditsPending} {
				sum[i].Add(&sum[i], big.NewInt(v))
			}
		}
		add(a.Balance.Balance)
		for _, k := range ma.kids {
			c, err := l.Account(k, 0)
			if err != nil {
				return err
			}
			if c.Rollup != nil {
				add(c.Rollup.Balance)
			} else {
				add(c.Balance.Balance)
			}
		}
		r := a.Rollup.Balance
		got := fmt.Sprint([]int64{r.DebitsPosted, r.CreditsPosted, r.DebitsPending, r.CreditsPending})
		if want := fmt.Sprint([]*big.Int{&sum[0], &sum[1], &sum[2], &sum[3]}); got != want {
			return fmt.Errorf("account %s: roll-up %s is not its own totals plus its children's %s", id, got, want)
		}
	}
	return nil
}
