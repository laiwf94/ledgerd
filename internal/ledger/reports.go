package ledger

// Reports: the trial balance, the balance sheet and the income statement,
// read straight from the journal. Each is a fold of the journal by value
// date: an entry belongs to the day its value date names (see period.go),
// and a report over days From to To counts the posted amounts of every
// entry dated in them, with everything dated before From as the opening
// balance. Pending amounts are not in the books until they post, so no
// report counts them.
//
// A report is read as the ledger held it at a journal entry (AsOfSeq, by
// default the newest). Because no entry may be dated into a closed period,
// a report whose days are all closed is final: read at any later entry it
// gives the same figures, and Closed says so.
//
// A report covers the whole ledger, or one branch of the chart of accounts:
// an account and its descendants. Amounts in different currencies are never
// added together, so every total is per currency.
//
// The fold copies what it needs of the accounts under the read lock, then
// reads the journal without it: the journal a reader takes is an immutable
// prefix (see journal.go), so a report of ten million entries never holds
// up the writer for longer than the copy.

import (
	"slices"
	"strings"

	"github.com/laiwf94/ledgerd/internal/money"
)

// MaxReportAccounts is the most accounts one report lists. A ledger with
// more accounts in use reports on a branch or a currency at a time.
const MaxReportAccounts = 100_000

// ReportQuery selects what a report covers: the value dates From to To,
// inclusive (From "" is the ledger's beginning, To "" the ledger clock's
// day), a branch of the chart (an account and its descendants; "" for every
// account), one currency ("" for all), and the journal entry it is read
// at (0 for the newest). Accounts with nothing in the report are left out
// unless IncludeZero is set.
type ReportQuery struct {
	From        string
	To          string
	Branch      string
	Currency    string
	AsOfSeq     uint64
	IncludeZero bool
}

// ReportAmounts are an account's posted totals over some days and its
// balance from them, signed so that a positive number is more on its normal
// side.
type ReportAmounts struct {
	Debits  int64 `json:"debits"`
	Credits int64 `json:"credits"`
	Balance int64 `json:"balance"`
}

// ReportAccount places an account in a report: Depth is its level below
// the report's top (0 for the branch, or for a root of the chart).
type ReportAccount struct {
	Account       string      `json:"account"`
	Code          string      `json:"code,omitempty"`
	Type          AccountType `json:"type,omitempty"`
	Parent        string      `json:"parent,omitempty"`
	Depth         int         `json:"depth"`
	Currency      string      `json:"currency"`
	Exponent      int         `json:"exponent"`
	NormalBalance Direction   `json:"normal_balance"`
}

// TrialBalanceLine is one account in a trial balance: its totals before
// the period (Opening), in it (Period) and through its end (Closing), and
// its closing balance in the debit or the credit column. Rollup, for an
// account with children in the report, is the closing totals of the
// account and its descendants together.
type TrialBalanceLine struct {
	ReportAccount
	Opening       ReportAmounts  `json:"opening"`
	Period        ReportAmounts  `json:"period"`
	Closing       ReportAmounts  `json:"closing"`
	DebitBalance  int64          `json:"debit_balance"`
	CreditBalance int64          `json:"credit_balance"`
	Rollup        *ReportAmounts `json:"rollup,omitempty"`
}

// TrialBalanceTotals adds up one currency's accounts. For the whole ledger
// the period's debits equal its credits and the debit column equals the
// credit column, and Balanced is true; a branch need not balance.
type TrialBalanceTotals struct {
	Currency       string `json:"currency"`
	Exponent       int    `json:"exponent"`
	OpeningDebits  int64  `json:"opening_debits"`
	OpeningCredits int64  `json:"opening_credits"`
	PeriodDebits   int64  `json:"period_debits"`
	PeriodCredits  int64  `json:"period_credits"`
	DebitBalances  int64  `json:"debit_balances"`
	CreditBalances int64  `json:"credit_balances"`
	Balanced       bool   `json:"balanced"`
}

// ReportHeader says what a report covers, besides the first day of a
// period. Closed is true when every day through To is in a closed period,
// so the figures can't change.
type ReportHeader struct {
	To       string `json:"to"`
	Branch   string `json:"branch,omitempty"`
	Currency string `json:"currency,omitempty"`
	AsOfSeq  uint64 `json:"as_of_seq"`
	Closed   bool   `json:"closed"`
}

// TrialBalance lists every account's debits and credits, in chart order:
// each account followed by its children, and siblings by code, then those
// without a code by ID.
type TrialBalance struct {
	From string `json:"from,omitempty"`
	ReportHeader
	Accounts []TrialBalanceLine   `json:"accounts"`
	Totals   []TrialBalanceTotals `json:"totals"`
}

// ReportLine is one account in a financial statement: its own balance
// and, when it has children in the statement, the balance of its subtree,
// both on its normal side.
type ReportLine struct {
	ReportAccount
	Balance int64  `json:"balance"`
	Rollup  *int64 `json:"rollup,omitempty"`
}

// ReportSection is the accounts of one type, in chart order, and their
// total on the type's normal side, so a contra account (one whose normal
// balance is the other side) reduces it.
type ReportSection struct {
	Accounts []ReportLine `json:"accounts"`
	Total    int64        `json:"total"`
}

// BalanceSheetCurrency is the balance sheet of one currency at the end of
// To. Earnings is revenue less expenses through To that no closing entry has
// moved into equity yet. Unclassified is the balance, on the debit side, of
// accounts that have no type. For the whole ledger assets plus unclassified
// equal liabilities plus equity plus earnings, and Balanced is true.
type BalanceSheetCurrency struct {
	Currency     string        `json:"currency"`
	Exponent     int           `json:"exponent"`
	Assets       ReportSection `json:"assets"`
	Liabilities  ReportSection `json:"liabilities"`
	Equity       ReportSection `json:"equity"`
	Earnings     int64         `json:"earnings"`
	Unclassified int64         `json:"unclassified"`
	Balanced     bool          `json:"balanced"`
}

// BalanceSheet is the position at the end of To, per currency. From does
// not apply: a balance sheet counts every entry dated through To.
type BalanceSheet struct {
	ReportHeader
	Currencies []BalanceSheetCurrency `json:"currencies"`
}

// IncomeStatementCurrency is one currency's revenue and expenses over the
// period, and NetIncome, revenue less expenses.
type IncomeStatementCurrency struct {
	Currency  string        `json:"currency"`
	Exponent  int           `json:"exponent"`
	Revenue   ReportSection `json:"revenue"`
	Expenses  ReportSection `json:"expenses"`
	NetIncome int64         `json:"net_income"`
}

// IncomeStatement is the period's revenue and expenses, per currency.
type IncomeStatement struct {
	From string `json:"from,omitempty"`
	ReportHeader
	Currencies []IncomeStatementCurrency `json:"currencies"`
}

// repAcct is an account as a report sees it: copied under the lock, with
// its totals from the fold. open is before From, per in From to To.
type repAcct struct {
	ReportAccount
	open, per Balance
	parent    int32 // index of the parent in the report, -1 for a top
	kids      int32 // children in the report
	roll      Balance
}

// repFold is the result of folding the journal for a query.
type repFold struct {
	From string
	ReportHeader
	accts []repAcct // chart order
}

// dayNumber is a day's number since 1970-01-01.
func dayNumber(d string) int64 { return dayStart(d).Unix() / 86400 }

// floorDiv divides rounding towards minus infinity.
func floorDiv(a, b int64) int64 {
	q := a / b
	if (a%b != 0) && ((a < 0) != (b < 0)) {
		q--
	}
	return q
}

// fold validates q, copies the accounts it covers and folds the journal
// into their totals. A balance sheet (sheet) counts everything from the
// beginning, so its From is dropped.
func (l *Ledger) fold(q ReportQuery, sheet bool) (*repFold, error) {
	if q.From != "" && !validDay(q.From) {
		return nil, errf(CodeInvalid, "from must be a date YYYY-MM-DD from 1970-01-01 to 9999-12-30")
	}
	if q.To != "" && !validDay(q.To) {
		return nil, errf(CodeInvalid, "to must be a date YYYY-MM-DD from 1970-01-01 to 9999-12-30")
	}
	if q.To == "" {
		q.To = dayOf(l.now())
	}
	if sheet {
		q.From = ""
	}
	if q.From != "" && q.From > q.To {
		return nil, errf(CodeInvalid, "from %s is after to %s", q.From, q.To)
	}
	if q.Currency != "" {
		if _, ok := money.Lookup(q.Currency); !ok {
			return nil, errf(CodeInvalid, "currency %q is not an ISO 4217 code ledgerd knows", q.Currency)
		}
	}
	f := &repFold{From: q.From, ReportHeader: ReportHeader{To: q.To, Branch: q.Branch, Currency: q.Currency}}

	// Under the lock: the journal, and the accounts.
	l.mu.RLock()
	j := l.st.journal()
	head := j.head()
	switch {
	case q.AsOfSeq > head:
		l.mu.RUnlock()
		return nil, errf(CodeInvalid, "as_of_seq %d is after the newest entry %d", q.AsOfSeq, head)
	case q.AsOfSeq == 0:
		q.AsOfSeq = head
	}
	f.AsOfSeq = q.AsOfSeq
	for _, p := range l.st.periods {
		if p.Seq <= q.AsOfSeq && q.To <= p.Through {
			f.Closed = true
			break
		}
	}
	// index maps an account's journal number to its place in the report.
	// The accounts are copied in any order here and put in chart order
	// once the lock is released.
	index := make([]int32, len(j.accts))
	for i := range index {
		index[i] = -1
	}
	take := func(a *account, parent int32) bool {
		if (q.Currency != "" && a.Currency != q.Currency) || int(a.num) >= len(index) {
			// Another currency (and a tree is in one), or opened after
			// the journal was taken, so in no entry yet.
			return false
		}
		index[a.num] = int32(len(f.accts))
		f.accts = append(f.accts, repAcct{ReportAccount: ReportAccount{Account: a.ID, Code: a.Code, Type: a.Type, Parent: a.Parent,
			Currency: a.Currency, Exponent: a.Exponent, NormalBalance: a.NormalBalance}, parent: parent})
		return true
	}
	if q.Branch != "" {
		b, ok := l.st.accounts[q.Branch]
		if !ok {
			l.mu.RUnlock()
			return nil, errf(CodeNotFound, "account %s does not exist", q.Branch)
		}
		if take(b, -1) {
			for k := 0; k < len(f.accts); k++ {
				for _, id := range l.st.kids[f.accts[k].Account] {
					take(l.st.accounts[id], int32(k))
				}
			}
		}
	} else {
		for _, id := range l.st.order {
			take(l.st.accounts[id], -1)
		}
		for k := range f.accts {
			if p := f.accts[k].Parent; p != "" {
				f.accts[k].parent = index[l.st.accounts[p].num]
			}
		}
	}
	l.mu.RUnlock()

	// The fold, without the lock.
	from, to := int64(minDay), dayNumber(q.To)
	if q.From != "" {
		from = dayNumber(q.From)
	}
	lastVD, lastDay := "", int64(0)
	for seq := uint64(1); seq <= q.AsOfSeq; seq++ {
		e := j.at(seq)
		if len(e.lines) == 0 {
			continue
		}
		var day int64
		switch {
		case e.more != nil && e.more.dates != nil:
			if vd := e.more.dates.ValueDate; vd != lastVD {
				lastVD, lastDay = vd, dayNumber(vd)
			}
			day = lastDay
		case e.kind&kindTimeMore != 0:
			day = floorDiv(e.more.time.Unix(), 86400)
		default:
			day = floorDiv(e.ns, 86400e9)
		}
		if day > to {
			continue
		}
		for i := range e.lines {
			ln := &e.lines[i]
			if ln.posted == 0 {
				continue
			}
			k := index[ln.acct]
			if k < 0 {
				continue
			}
			b := &f.accts[k].per
			if day < from {
				b = &f.accts[k].open
			}
			// A subset of an account's posted entries adds up to at most
			// its posted total, which fits.
			if ln.credit {
				b.CreditsPosted += ln.posted
			} else {
				b.DebitsPosted += ln.posted
			}
		}
	}
	f.accts = chartOrder(f.accts)
	// Roll-ups, children before parents: chart order puts every child
	// after its parent.
	for i := len(f.accts) - 1; i >= 0; i-- {
		a := &f.accts[i]
		a.roll.DebitsPosted += a.open.DebitsPosted + a.per.DebitsPosted
		a.roll.CreditsPosted += a.open.CreditsPosted + a.per.CreditsPosted
		if a.parent >= 0 {
			p := &f.accts[a.parent]
			p.roll.DebitsPosted += a.roll.DebitsPosted
			p.roll.CreditsPosted += a.roll.CreditsPosted
		}
	}
	if !q.IncludeZero {
		keep := f.accts[:0]
		moved := make([]int32, len(f.accts))
		for i := range f.accts {
			a := f.accts[i]
			moved[i] = -1
			if a.roll == (Balance{}) {
				continue
			}
			if a.parent >= 0 {
				a.parent = moved[a.parent]
			}
			moved[i] = int32(len(keep))
			keep = append(keep, a)
		}
		// Recount children among those kept.
		for i := range keep {
			keep[i].kids = 0
		}
		for i := range keep {
			if p := keep[i].parent; p >= 0 {
				keep[p].kids++
			}
		}
		f.accts = keep
	}
	if len(f.accts) > MaxReportAccounts {
		return nil, errf(CodeInvalid, "the report has %d accounts, more than %d; report on a branch or a currency at a time", len(f.accts), MaxReportAccounts)
	}
	return f, nil
}

// chartOrder returns accts, whose parent fields index accts, in chart
// order: each account followed by its subtree, siblings by code, then those
// without a code by ID, with depths and parents to match. Neither code nor
// ID changes, so the order is the same on every replica and after every
// restart, whatever order the accounts were loaded in.
func chartOrder(accts []repAcct) []repAcct {
	cmp := func(x, y int32) int {
		a, b := &accts[x], &accts[y]
		switch {
		case a.Code != "" && b.Code != "":
			return strings.Compare(a.Code, b.Code)
		case a.Code != "":
			return -1
		case b.Code != "":
			return 1
		}
		return strings.Compare(a.Account, b.Account)
	}
	var tops []int32
	kids := map[int32][]int32{}
	for i := range accts {
		if p := accts[i].parent; p >= 0 {
			kids[p] = append(kids[p], int32(i))
		} else {
			tops = append(tops, int32(i))
		}
	}
	slices.SortFunc(tops, cmp)
	for _, k := range kids {
		slices.SortFunc(k, cmp)
	}
	type frame struct {
		i      int32
		depth  int
		parent int32
	}
	out := make([]repAcct, 0, len(accts))
	stack := make([]frame, 0, 64)
	for i := len(tops) - 1; i >= 0; i-- {
		stack = append(stack, frame{tops[i], 0, -1})
	}
	for len(stack) > 0 {
		fr := stack[len(stack)-1]
		stack = stack[:len(stack)-1]
		a := accts[fr.i]
		a.Depth, a.parent, a.kids = fr.depth, fr.parent, int32(len(kids[fr.i]))
		out = append(out, a)
		k := kids[fr.i]
		for i := len(k) - 1; i >= 0; i-- {
			stack = append(stack, frame{k[i], fr.depth + 1, int32(len(out) - 1)})
		}
	}
	return out
}

// minDay is before every day a report can be given.
const minDay = -1 << 40

// signed is the balance of totals on the normal side.
func signed(debits, credits int64, normal Direction) int64 {
	if normal == Debit {
		return debits - credits
	}
	return credits - debits
}

func amounts(b Balance, normal Direction) ReportAmounts {
	return ReportAmounts{Debits: b.DebitsPosted, Credits: b.CreditsPosted, Balance: signed(b.DebitsPosted, b.CreditsPosted, normal)}
}

// sum adds checked; ok turns false on overflow and stays false.
func sum(acc *int64, v int64, ok *bool) {
	n, fits := money.Add(*acc, v)
	if !fits {
		*ok = false
	}
	*acc = n
}

// currencies lists the currencies of the accounts in a report, sorted.
func (f *repFold) currencies() []string {
	var curs []string
	for i := range f.accts {
		if !slices.Contains(curs, f.accts[i].Currency) {
			curs = append(curs, f.accts[i].Currency)
		}
	}
	slices.Sort(curs)
	return curs
}

func overflowed(what string) *Error {
	return errf(CodeOverflow, "the %s totals do not fit an int64; report on a branch or a currency at a time", what)
}

// TrialBalance returns the trial balance q selects.
func (l *Ledger) TrialBalance(q ReportQuery) (*TrialBalance, error) {
	f, err := l.fold(q, false)
	if err != nil {
		return nil, err
	}
	tb := &TrialBalance{From: f.From, ReportHeader: f.ReportHeader, Accounts: make([]TrialBalanceLine, len(f.accts)), Totals: []TrialBalanceTotals{}}
	totals := map[string]*TrialBalanceTotals{}
	ok := true
	for _, cur := range f.currencies() {
		tb.Totals = append(tb.Totals, TrialBalanceTotals{Currency: cur})
	}
	for i := range tb.Totals {
		totals[tb.Totals[i].Currency] = &tb.Totals[i]
	}
	for i := range f.accts {
		a := &f.accts[i]
		closing := Balance{DebitsPosted: a.open.DebitsPosted + a.per.DebitsPosted, CreditsPosted: a.open.CreditsPosted + a.per.CreditsPosted}
		ln := TrialBalanceLine{ReportAccount: a.ReportAccount, Opening: amounts(a.open, a.NormalBalance),
			Period: amounts(a.per, a.NormalBalance), Closing: amounts(closing, a.NormalBalance)}
		if net := closing.DebitsPosted - closing.CreditsPosted; net >= 0 {
			ln.DebitBalance = net
		} else {
			ln.CreditBalance = -net
		}
		if a.kids > 0 {
			r := amounts(a.roll, a.NormalBalance)
			ln.Rollup = &r
		}
		tb.Accounts[i] = ln
		t := totals[a.Currency]
		t.Exponent = a.Exponent
		sum(&t.OpeningDebits, a.open.DebitsPosted, &ok)
		sum(&t.OpeningCredits, a.open.CreditsPosted, &ok)
		sum(&t.PeriodDebits, a.per.DebitsPosted, &ok)
		sum(&t.PeriodCredits, a.per.CreditsPosted, &ok)
		sum(&t.DebitBalances, ln.DebitBalance, &ok)
		sum(&t.CreditBalances, ln.CreditBalance, &ok)
	}
	if !ok {
		return nil, overflowed("trial balance")
	}
	for i := range tb.Totals {
		t := &tb.Totals[i]
		t.Balanced = t.OpeningDebits == t.OpeningCredits && t.PeriodDebits == t.PeriodCredits && t.DebitBalances == t.CreditBalances
	}
	return tb, nil
}

// statementLine is account a's line in a statement, from totals b, and
// adds it to the section's total on side.
func statementLine(a *repAcct, b, roll Balance, sec *ReportSection, side Direction, ok *bool) {
	ln := ReportLine{ReportAccount: a.ReportAccount, Balance: signed(b.DebitsPosted, b.CreditsPosted, a.NormalBalance)}
	if a.kids > 0 {
		r := signed(roll.DebitsPosted, roll.CreditsPosted, a.NormalBalance)
		ln.Rollup = &r
	}
	sec.Accounts = append(sec.Accounts, ln)
	sum(&sec.Total, signed(b.DebitsPosted, b.CreditsPosted, side), ok)
}

func newSection() ReportSection { return ReportSection{Accounts: []ReportLine{}} }

// BalanceSheet returns the balance sheet at the end of q.To; q.From does
// not apply.
func (l *Ledger) BalanceSheet(q ReportQuery) (*BalanceSheet, error) {
	f, err := l.fold(q, true)
	if err != nil {
		return nil, err
	}
	bs := &BalanceSheet{ReportHeader: f.ReportHeader, Currencies: []BalanceSheetCurrency{}}
	ok := true
	for _, cur := range f.currencies() {
		c := BalanceSheetCurrency{Currency: cur, Assets: newSection(), Liabilities: newSection(), Equity: newSection()}
		var revenue, expenses int64
		for i := range f.accts {
			a := &f.accts[i]
			if a.Currency != cur {
				continue
			}
			c.Exponent = a.Exponent
			b := a.per // From is "" for a balance sheet: everything is in per
			switch a.Type {
			case TypeAsset:
				statementLine(a, b, a.roll, &c.Assets, Debit, &ok)
			case TypeLiability:
				statementLine(a, b, a.roll, &c.Liabilities, Credit, &ok)
			case TypeEquity:
				statementLine(a, b, a.roll, &c.Equity, Credit, &ok)
			case TypeRevenue:
				sum(&revenue, signed(b.DebitsPosted, b.CreditsPosted, Credit), &ok)
			case TypeExpense:
				sum(&expenses, signed(b.DebitsPosted, b.CreditsPosted, Debit), &ok)
			default:
				sum(&c.Unclassified, signed(b.DebitsPosted, b.CreditsPosted, Debit), &ok)
			}
		}
		earnings, fits := money.Add(revenue, -expenses)
		ok = ok && fits && expenses != minInt64
		c.Earnings = earnings
		left, f1 := money.Add(c.Assets.Total, c.Unclassified)
		right, f2 := money.Add(c.Liabilities.Total, c.Equity.Total)
		right, f3 := money.Add(right, c.Earnings)
		c.Balanced = f1 && f2 && f3 && left == right
		bs.Currencies = append(bs.Currencies, c)
	}
	if !ok {
		return nil, overflowed("balance sheet")
	}
	return bs, nil
}

const minInt64 = -1 << 63

// IncomeStatement returns the revenue and expenses dated in q's period.
func (l *Ledger) IncomeStatement(q ReportQuery) (*IncomeStatement, error) {
	f, err := l.fold(q, false)
	if err != nil {
		return nil, err
	}
	is := &IncomeStatement{From: f.From, ReportHeader: f.ReportHeader, Currencies: []IncomeStatementCurrency{}}
	ok := true
	// Roll-ups over the period alone: roll counts opening amounts too.
	per := make([]Balance, len(f.accts))
	for i := len(f.accts) - 1; i >= 0; i-- {
		a := &f.accts[i]
		per[i].DebitsPosted += a.per.DebitsPosted
		per[i].CreditsPosted += a.per.CreditsPosted
		if a.parent >= 0 {
			per[a.parent].DebitsPosted += per[i].DebitsPosted
			per[a.parent].CreditsPosted += per[i].CreditsPosted
		}
	}
	for _, cur := range f.currencies() {
		c := IncomeStatementCurrency{Currency: cur, Revenue: newSection(), Expenses: newSection()}
		found := false
		for i := range f.accts {
			a := &f.accts[i]
			if a.Currency != cur {
				continue
			}
			switch a.Type {
			case TypeRevenue:
				statementLine(a, a.per, per[i], &c.Revenue, Credit, &ok)
			case TypeExpense:
				statementLine(a, a.per, per[i], &c.Expenses, Debit, &ok)
			default:
				continue
			}
			c.Exponent = a.Exponent
			found = true
		}
		if !found {
			continue
		}
		var fits bool
		c.NetIncome, fits = money.Add(c.Revenue.Total, -c.Expenses.Total)
		ok = ok && fits && c.Expenses.Total != minInt64
		is.Currencies = append(is.Currencies, c)
	}
	if !ok {
		return nil, overflowed("income statement")
	}
	return is, nil
}
