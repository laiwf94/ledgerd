package reports

import (
	"bufio"
	"bytes"
	"crypto/ed25519"
	"crypto/sha256"
	"encoding/base64"
	"encoding/csv"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"hash"
	"io"
	"slices"
	"strconv"
	"time"

	"github.com/laiwf94/ledgerd/internal/export"
	"github.com/laiwf94/ledgerd/internal/ledger"
	"github.com/laiwf94/ledgerd/internal/money"
)

// MaxLineBytes bounds one line of a report export: a JSON period line
// holds a whole period's report, up to ledger.MaxReportAccounts accounts.
const MaxLineBytes = 256 << 20

const maxProblems = 32

// Report is what Verify found. Status, Signature and their values are a
// journal export's (see package export).
type Report struct {
	Status    export.Status `json:"status"`
	Format    Format        `json:"format,omitempty"`
	Header    *Header       `json:"header,omitempty"`
	Manifest  *Manifest     `json:"manifest,omitempty"`
	Signature string        `json:"signature"`
	// Periods, Rows and Bytes are what the file holds before its manifest.
	Periods  int      `json:"periods"`
	Rows     uint64   `json:"rows"`
	Bytes    uint64   `json:"bytes"`
	Problems []string `json:"problems,omitempty"`
	more     int
}

func (r *Report) problem(format string, args ...any) {
	if len(r.Problems) < maxProblems {
		r.Problems = append(r.Problems, fmt.Sprintf(format, args...))
	} else {
		r.more++
	}
}

// verifier holds the state of one pass over a file.
type verifier struct {
	rep    *Report
	h      hash.Hash
	hd     *Header
	closed bool // the last period read was closed
	// CSV: the columns, the row being read, and the period being put
	// together from its rows.
	columns []string
	row     uint64
	cur     *Period
	tb      *ledger.TrialBalance
	bs      *ledger.BalanceSheet
	is      *ledger.IncomeStatement

	onPeriod func(Period, any)
}

// Verify reads a report export and checks it: every byte before the
// manifest against its digest, the signature against trusted (when not
// nil), that the header describes the periods Split gives, that each
// period's header is the next of them and its report covers those days at
// the header's journal entry, and that the figures add up: each account's
// closing totals are its opening and period totals, roll-ups are the sum
// of their subtrees, and every total is the sum of its lines. It returns
// an error only when reading fails; anything wrong with the content is in
// the report.
func Verify(r io.Reader, trusted ed25519.PublicKey) (*Report, error) {
	return verify(r, trusted, nil)
}

// verify is Verify, calling onPeriod, when not nil, with each period's
// report as it is read back.
func verify(r io.Reader, trusted ed25519.PublicKey, onPeriod func(Period, any)) (*Report, error) {
	rep := &Report{Signature: export.SignatureMissing}
	v := &verifier{rep: rep, h: sha256.New(), onPeriod: onPeriod}
	br := bufio.NewReaderSize(r, 1<<16)
	line, err := readLine(br, nil, false)
	switch {
	case errors.Is(err, errLineTooLong):
		rep.problem("the first line is longer than %d bytes; this is not a report export", MaxLineBytes)
		return v.finish(nil, trusted), nil
	case err != nil && err != io.EOF:
		return nil, err
	case bytes.HasPrefix(line, []byte(csvHeaderPrefix)):
		rep.Format = CSV
		v.header(line, line[len(csvHeaderPrefix):])
	case bytes.HasPrefix(line, []byte(jsonHeaderPrefix)):
		rep.Format = JSON
		v.header(line, bytes.TrimSuffix(line[len(jsonHeaderPrefix):], []byte(",\n")))
	default:
		rep.problem("the first line is not a report header; this is not a report export")
		return v.finish(nil, trusted), nil
	}
	if v.hd == nil {
		return v.finish(nil, trusted), nil
	}
	var manifest []byte
	after := 0
	periodsEnded := false // JSON: the line closing the periods was read
	for n := 1; ; n++ {
		line, err = readLine(br, line[:0], rep.Format == CSV && manifest == nil)
		if len(line) == 0 && err == io.EOF {
			break
		}
		if errors.Is(err, errLineTooLong) {
			rep.problem("line %d is longer than %d bytes", n+1, MaxLineBytes)
			break
		}
		if err != nil && err != io.EOF {
			return nil, err
		}
		if err == io.EOF {
			rep.problem("the last line has no final newline")
		}
		switch {
		case manifest != nil:
			after++
		case rep.Format == CSV && bytes.HasPrefix(line, []byte(csvManifestPrefix)):
			manifest = slices.Clone(line[len(csvManifestPrefix):])
			v.endPeriod()
		case rep.Format == JSON && bytes.HasPrefix(line, []byte(jsonManifestPrefix)):
			if !periodsEnded {
				rep.problem("the periods are not closed before the manifest")
			}
			// The manifest's fields close the document; read them as an object.
			manifest = append([]byte{'{'}, line...)
		case rep.Format == CSV && n == 1:
			v.hash(line)
			v.columnHeader(line)
		case rep.Format == CSV:
			v.hash(line)
			v.csvRow(line)
		case n == 1:
			v.hash(line)
			if string(line) != jsonPeriodsLine {
				rep.problem("line 2 does not open the periods")
			}
		case string(line) == jsonPeriodsEnd && !periodsEnded:
			v.hash(line)
			periodsEnded = true
		case periodsEnded:
			v.hash(line)
			rep.problem("line %d follows the periods but is not the manifest", n+1)
		default:
			v.hash(line)
			v.jsonPeriod(line)
		}
	}
	if after > 0 {
		rep.problem("%d lines follow the manifest", after)
	}
	return v.finish(manifest, trusted), nil
}

var errLineTooLong = errors.New("reports: line too long")

// readLine appends the next line to buf, newline included. For a CSV
// record it keeps reading while a quoted field is open, so a field that
// holds a newline stays whole.
func readLine(br *bufio.Reader, buf []byte, csvRecord bool) ([]byte, error) {
	quotes := 0 // counted chunk by chunk, so a long open field costs linear time
	for {
		chunk, err := br.ReadSlice('\n')
		buf = append(buf, chunk...)
		quotes += bytes.Count(chunk, []byte{'"'})
		if len(buf) > MaxLineBytes {
			return buf, errLineTooLong
		}
		if err == bufio.ErrBufferFull {
			continue
		}
		if err != nil {
			return buf, err
		}
		if csvRecord && quotes%2 == 1 && !bytes.HasPrefix(buf, []byte("#")) {
			continue
		}
		return buf, nil
	}
}

func (v *verifier) hash(line []byte) {
	v.h.Write(line)
	v.rep.Bytes += uint64(len(line))
}

// header reads the header line and checks its periods are what Split gives.
func (v *verifier) header(line, raw []byte) {
	v.hash(line)
	var hd Header
	if err := json.Unmarshal(raw, &hd); err != nil {
		v.rep.problem("the header line is not a report header")
		return
	}
	v.hd = &hd
	v.rep.Header = &hd
	if _, err := ParseKind(string(hd.Kind)); err != nil {
		v.rep.problem("the header: %v", err)
	}
	starts, err := Split(hd.From, hd.To, hd.Every)
	if err != nil {
		v.rep.problem("the header: %v", err)
		return
	}
	ok := len(starts) == len(hd.Periods)
	for i := 0; ok && i < len(starts); i++ {
		end := hd.To
		if i+1 < len(starts) {
			end = dayBefore(starts[i+1])
		}
		ok = hd.Periods[i] == Span{Number: i + 1, From: starts[i], To: end}
	}
	if !ok {
		v.rep.problem("the header's periods are not %s to %s by %s", hd.From, hd.To, hd.Every)
	}
}

func dayBefore(d string) string {
	t, _ := time.Parse(ledger.DateLayout, d)
	return t.AddDate(0, 0, -1).Format(ledger.DateLayout)
}

// period checks a period's header: it is the next period the header lists.
// It returns false when there is no such period.
func (v *verifier) period(p Period) bool {
	rep := v.rep
	rep.Periods++
	i := rep.Periods - 1
	if i >= len(v.hd.Periods) {
		rep.problem("period %d is more than the %d the header lists", rep.Periods, len(v.hd.Periods))
		return false
	}
	if want := v.hd.Periods[i]; p.Number != want.Number || p.From != want.From || p.To != want.To {
		rep.problem("period %d's header says %d, %s to %s; the header lists %s to %s", rep.Periods, p.Number, p.From, p.To, want.From, want.To)
	}
	if p.Closed && i > 0 && !v.closed {
		rep.problem("period %d is closed after an open period", p.Number)
	}
	v.closed = p.Closed
	return true
}

// covers checks that a period's report covers its days at the header's
// entry and scope.
func (v *verifier) covers(p Period, from string, h *ledger.ReportHeader) {
	hd := v.hd
	if from != p.From || h.To != p.To || h.Closed != p.Closed || h.AsOfSeq != hd.AsOfSeq || h.Branch != hd.Branch || h.Currency != hd.Currency {
		v.rep.problem("period %d's report covers %s to %s (closed %v) at entry %d, branch %q, currency %q, not what its headers say",
			p.Number, from, h.To, h.Closed, h.AsOfSeq, h.Branch, h.Currency)
	}
}

// jsonPeriod reads and checks one JSON period line.
func (v *verifier) jsonPeriod(line []byte) {
	rep := v.rep
	rep.Rows++
	body := bytes.TrimSuffix(line, []byte("\n"))
	comma := bytes.HasSuffix(body, []byte(","))
	body = bytes.TrimSuffix(body, []byte(","))
	var pl struct {
		Period          *Period                 `json:"period"`
		TrialBalance    *ledger.TrialBalance    `json:"trial_balance"`
		BalanceSheet    *ledger.BalanceSheet    `json:"balance_sheet"`
		IncomeStatement *ledger.IncomeStatement `json:"income_statement"`
	}
	if err := json.Unmarshal(body, &pl); err != nil || pl.Period == nil {
		rep.problem("period line %d is not a period", rep.Rows)
		return
	}
	if !v.period(*pl.Period) {
		return
	}
	if last := rep.Periods == len(v.hd.Periods); comma == last {
		rep.problem("period %d's line has the wrong separator", pl.Period.Number)
	}
	p := *pl.Period
	switch {
	case v.hd.Kind == TrialBalance && pl.TrialBalance != nil && pl.BalanceSheet == nil && pl.IncomeStatement == nil:
		v.covers(p, pl.TrialBalance.From, &pl.TrialBalance.ReportHeader)
		v.checkTrialBalance(p, pl.TrialBalance)
		v.read(p, pl.TrialBalance)
	case v.hd.Kind == BalanceSheet && pl.BalanceSheet != nil && pl.TrialBalance == nil && pl.IncomeStatement == nil:
		v.covers(p, p.From, &pl.BalanceSheet.ReportHeader)
		v.checkBalanceSheet(p, pl.BalanceSheet)
		v.read(p, pl.BalanceSheet)
	case v.hd.Kind == IncomeStatement && pl.IncomeStatement != nil && pl.TrialBalance == nil && pl.BalanceSheet == nil:
		v.covers(p, pl.IncomeStatement.From, &pl.IncomeStatement.ReportHeader)
		v.checkIncomeStatement(p, pl.IncomeStatement)
		v.read(p, pl.IncomeStatement)
	default:
		rep.problem("period %d does not hold exactly one %s", p.Number, v.hd.Kind)
	}
}

func (v *verifier) read(p Period, report any) {
	if v.onPeriod != nil {
		v.onPeriod(p, report)
	}
}

// columnHeader checks the CSV column header is the one for the report.
func (v *verifier) columnHeader(line []byte) {
	want := StatementColumns
	if v.hd.Kind == TrialBalance {
		want = TrialBalanceColumns
	}
	v.columns = want
	cols, err := csv.NewReader(bytes.NewReader(line)).Read()
	if err != nil || !slices.Equal(cols, want) {
		v.rep.problem("the CSV column header is not a %s's", v.hd.Kind)
	}
}

// csvRow reads one CSV data row into the period being put together.
func (v *verifier) csvRow(line []byte) {
	rep := v.rep
	rep.Rows++
	r := csv.NewReader(bytes.NewReader(line))
	r.FieldsPerRecord = len(v.columns)
	cols, err := r.Read()
	if err != nil {
		rep.problem("row %d is not a CSV row of %d columns", rep.Rows, len(v.columns))
		return
	}
	num, err1 := strconv.Atoi(cols[0])
	closed, err2 := strconv.ParseBool(cols[3])
	if err1 != nil || err2 != nil {
		rep.problem("row %d has no valid period number and closed flag", rep.Rows)
		return
	}
	p := Period{Number: num, From: cols[1], To: cols[2], Closed: closed}
	if cols[4] == rowPeriod {
		v.endPeriod()
		if v.period(p) {
			v.startPeriod(p)
		}
		return
	}
	if v.cur == nil || p != *v.cur {
		rep.problem("row %d is not in the period whose rows precede it", rep.Rows)
		return
	}
	var perr error
	if v.tb != nil {
		perr = v.tbRow(cols)
	} else {
		perr = v.statementRow(cols)
	}
	if perr != nil {
		rep.problem("row %d: %v", rep.Rows, perr)
	}
}

// startPeriod begins putting a period's report together from its rows.
func (v *verifier) startPeriod(p Period) {
	v.cur = &p
	h := ledger.ReportHeader{To: p.To, Branch: v.hd.Branch, Currency: v.hd.Currency, AsOfSeq: v.hd.AsOfSeq, Closed: p.Closed}
	switch v.hd.Kind {
	case TrialBalance:
		v.tb = &ledger.TrialBalance{From: p.From, ReportHeader: h, Accounts: []ledger.TrialBalanceLine{}, Totals: []ledger.TrialBalanceTotals{}}
	case BalanceSheet:
		v.bs = &ledger.BalanceSheet{ReportHeader: h, Currencies: []ledger.BalanceSheetCurrency{}}
	default:
		v.is = &ledger.IncomeStatement{From: p.From, ReportHeader: h, Currencies: []ledger.IncomeStatementCurrency{}}
	}
}

// endPeriod checks the period put together from CSV rows, if any.
func (v *verifier) endPeriod() {
	if v.cur == nil {
		return
	}
	switch {
	case v.tb != nil:
		v.checkTrialBalance(*v.cur, v.tb)
		v.read(*v.cur, v.tb)
	case v.bs != nil:
		v.checkBalanceSheet(*v.cur, v.bs)
		v.read(*v.cur, v.bs)
	case v.is != nil:
		v.checkIncomeStatement(*v.cur, v.is)
		v.read(*v.cur, v.is)
	}
	v.cur, v.tb, v.bs, v.is = nil, nil, nil, nil
}

// fields parses CSV columns as integers, where an empty column is left
// alone when blank allows it.
type fields struct {
	cols []string
	err  error
}

func (f *fields) int64(i int, dst *int64) {
	if f.err != nil {
		return
	}
	n, err := strconv.ParseInt(f.cols[i], 10, 64)
	if err != nil {
		f.err = fmt.Errorf("column %d is not an integer", i+1)
	}
	*dst = n
}

func (f *fields) int(i int, dst *int) {
	var n int64
	f.int64(i, &n)
	*dst = int(n)
}

func (f *fields) amounts(i int, a *ledger.ReportAmounts) {
	f.int64(i, &a.Debits)
	f.int64(i+1, &a.Credits)
	f.int64(i+2, &a.Balance)
}

// account reads an account's columns from col on, and its currency and
// exponent.
func (f *fields) account(col int, a *ledger.ReportAccount) {
	c := f.cols
	a.Currency = c[5]
	f.int(6, &a.Exponent)
	a.Account, a.Code, a.Type, a.Parent = c[col], c[col+1], ledger.AccountType(c[col+2]), c[col+3]
	f.int(col+4, &a.Depth)
	a.NormalBalance = ledger.Direction(c[col+5])
}

// tbRow adds a trial balance row.
func (v *verifier) tbRow(c []string) error {
	f := &fields{cols: c}
	switch c[4] {
	case rowAccount:
		var ln ledger.TrialBalanceLine
		f.account(7, &ln.ReportAccount)
		f.amounts(13, &ln.Opening)
		f.amounts(16, &ln.Period)
		f.amounts(19, &ln.Closing)
		f.int64(22, &ln.DebitBalance)
		f.int64(23, &ln.CreditBalance)
		if c[24] != "" || c[25] != "" || c[26] != "" {
			ln.Rollup = &ledger.ReportAmounts{}
			f.amounts(24, ln.Rollup)
		}
		v.tb.Accounts = append(v.tb.Accounts, ln)
	case rowTotal:
		var t ledger.TrialBalanceTotals
		t.Currency = c[5]
		f.int(6, &t.Exponent)
		f.int64(13, &t.OpeningDebits)
		f.int64(14, &t.OpeningCredits)
		f.int64(16, &t.PeriodDebits)
		f.int64(17, &t.PeriodCredits)
		f.int64(22, &t.DebitBalances)
		f.int64(23, &t.CreditBalances)
		b, err := strconv.ParseBool(c[27])
		if err != nil && f.err == nil {
			f.err = errors.New("balanced is not true or false")
		}
		t.Balanced = b
		v.tb.Totals = append(v.tb.Totals, t)
	default:
		return fmt.Errorf("%q is not a trial balance row", c[4])
	}
	return f.err
}

// statementRow adds a balance sheet or income statement row.
func (v *verifier) statementRow(c []string) error {
	f := &fields{cols: c}
	cur := c[5]
	var exp int
	f.int(6, &exp)
	if f.err != nil {
		return f.err
	}
	var sec *ledger.ReportSection
	var bc *ledger.BalanceSheetCurrency
	var ic *ledger.IncomeStatementCurrency
	// A new currency starts with the first row that names it.
	if v.bs != nil {
		if n := len(v.bs.Currencies); n == 0 || v.bs.Currencies[n-1].Currency != cur {
			v.bs.Currencies = append(v.bs.Currencies, ledger.BalanceSheetCurrency{Currency: cur, Exponent: exp,
				Assets: newSection(), Liabilities: newSection(), Equity: newSection()})
		}
		bc = &v.bs.Currencies[len(v.bs.Currencies)-1]
		switch c[7] {
		case "assets":
			sec = &bc.Assets
		case "liabilities":
			sec = &bc.Liabilities
		case "equity":
			sec = &bc.Equity
		}
	} else {
		if n := len(v.is.Currencies); n == 0 || v.is.Currencies[n-1].Currency != cur {
			v.is.Currencies = append(v.is.Currencies, ledger.IncomeStatementCurrency{Currency: cur, Exponent: exp,
				Revenue: newSection(), Expenses: newSection()})
		}
		ic = &v.is.Currencies[len(v.is.Currencies)-1]
		switch c[7] {
		case "revenue":
			sec = &ic.Revenue
		case "expenses":
			sec = &ic.Expenses
		}
	}
	switch row := c[4]; {
	case (row == rowAccount || row == rowTotal) && sec == nil:
		return fmt.Errorf("%q is not a section of a %s", c[7], v.hd.Kind)
	case row == rowAccount:
		var ln ledger.ReportLine
		f.account(8, &ln.ReportAccount)
		f.int64(14, &ln.Balance)
		if c[15] != "" {
			ln.Rollup = new(int64)
			f.int64(15, ln.Rollup)
		}
		sec.Accounts = append(sec.Accounts, ln)
	case row == rowTotal:
		f.int64(14, &sec.Total)
	case bc != nil && row == rowEarnings:
		f.int64(14, &bc.Earnings)
	case bc != nil && row == rowUnclassified:
		f.int64(14, &bc.Unclassified)
	case bc != nil && row == rowBalanced:
		b, err := strconv.ParseBool(c[14])
		if err != nil {
			return errors.New("balanced is not true or false")
		}
		bc.Balanced = b
	case ic != nil && row == rowNetIncome:
		f.int64(14, &ic.NetIncome)
	default:
		return fmt.Errorf("%q is not a %s row", row, v.hd.Kind)
	}
	return f.err
}

func newSection() ledger.ReportSection { return ledger.ReportSection{Accounts: []ledger.ReportLine{}} }

// signed is the balance of totals on the normal side.
func signed(debits, credits int64, normal ledger.Direction) int64 {
	if normal == ledger.Debit {
		return debits - credits
	}
	return credits - debits
}

// adder sums int64s, noting an overflow.
type adder struct {
	v  int64
	ok bool
}

func newAdder() adder { return adder{ok: true} }

func (a *adder) add(n int64) {
	s, fits := money.Add(a.v, n)
	a.v, a.ok = s, a.ok && fits
}

// checkTrialBalance checks that a trial balance adds up: every account's
// closing totals are its opening and period totals, its balances follow
// from its totals, every roll-up is its subtree's closing totals, and each
// currency's totals are the sums of its accounts.
func (v *verifier) checkTrialBalance(p Period, tb *ledger.TrialBalance) {
	rep := v.rep
	type sums struct{ od, oc, pd, pc, db, cb adder }
	totals := map[string]*sums{}
	var curs []string
	// The open subtrees, innermost last, and their closing totals so far.
	type open struct {
		i      int
		d, c   adder
		nested bool
	}
	var stack []open
	closeTop := func() {
		o := stack[len(stack)-1]
		stack = stack[:len(stack)-1]
		ln := &tb.Accounts[o.i]
		switch {
		case !o.d.ok || !o.c.ok:
			rep.problem("period %d: account %s's roll-up overflows", p.Number, ln.Account)
		case o.nested != (ln.Rollup != nil):
			rep.problem("period %d: account %s has a roll-up exactly when it has children in the report, and does not", p.Number, ln.Account)
		case ln.Rollup != nil && (ln.Rollup.Debits != o.d.v || ln.Rollup.Credits != o.c.v || ln.Rollup.Balance != signed(o.d.v, o.c.v, ln.NormalBalance)):
			rep.problem("period %d: account %s's roll-up is not its subtree's closing totals", p.Number, ln.Account)
		}
		if len(stack) > 0 {
			top := &stack[len(stack)-1]
			top.d.add(o.d.v)
			top.c.add(o.c.v)
			top.nested = true
		}
	}
	for i := range tb.Accounts {
		ln := &tb.Accounts[i]
		for len(stack) > 0 && tb.Accounts[stack[len(stack)-1].i].Depth >= ln.Depth {
			closeTop()
		}
		if ln.Depth != len(stack) {
			rep.problem("period %d: account %s is at depth %d under %d open accounts", p.Number, ln.Account, ln.Depth, len(stack))
		} else if len(stack) > 0 && ln.Parent != tb.Accounts[stack[len(stack)-1].i].Account {
			rep.problem("period %d: account %s follows %s but names parent %q", p.Number, ln.Account, tb.Accounts[stack[len(stack)-1].i].Account, ln.Parent)
		}
		cd, f1 := money.Add(ln.Opening.Debits, ln.Period.Debits)
		cc, f2 := money.Add(ln.Opening.Credits, ln.Period.Credits)
		net := cd - cc
		good := f1 && f2 && cd == ln.Closing.Debits && cc == ln.Closing.Credits
		for _, a := range []ledger.ReportAmounts{ln.Opening, ln.Period, ln.Closing} {
			good = good && a.Balance == signed(a.Debits, a.Credits, ln.NormalBalance)
		}
		good = good && (net >= 0 && ln.DebitBalance == net && ln.CreditBalance == 0 || net < 0 && ln.CreditBalance == -net && ln.DebitBalance == 0)
		if !good {
			rep.problem("period %d: account %s's figures do not add up", p.Number, ln.Account)
		}
		o := open{i: i, d: newAdder(), c: newAdder()}
		o.d.add(ln.Closing.Debits)
		o.c.add(ln.Closing.Credits)
		stack = append(stack, o)
		s := totals[ln.Currency]
		if s == nil {
			s = &sums{newAdder(), newAdder(), newAdder(), newAdder(), newAdder(), newAdder()}
			totals[ln.Currency] = s
			curs = append(curs, ln.Currency)
		}
		s.od.add(ln.Opening.Debits)
		s.oc.add(ln.Opening.Credits)
		s.pd.add(ln.Period.Debits)
		s.pc.add(ln.Period.Credits)
		s.db.add(ln.DebitBalance)
		s.cb.add(ln.CreditBalance)
	}
	for len(stack) > 0 {
		closeTop()
	}
	slices.Sort(curs)
	var got []string
	for _, t := range tb.Totals {
		got = append(got, t.Currency)
		s := totals[t.Currency]
		if s == nil {
			continue
		}
		balanced := t.OpeningDebits == t.OpeningCredits && t.PeriodDebits == t.PeriodCredits && t.DebitBalances == t.CreditBalances
		if !s.od.ok || !s.oc.ok || !s.pd.ok || !s.pc.ok || !s.db.ok || !s.cb.ok ||
			t.OpeningDebits != s.od.v || t.OpeningCredits != s.oc.v || t.PeriodDebits != s.pd.v || t.PeriodCredits != s.pc.v ||
			t.DebitBalances != s.db.v || t.CreditBalances != s.cb.v || t.Balanced != balanced {
			rep.problem("period %d: the %s totals are not the sums of its accounts", p.Number, t.Currency)
		}
	}
	if !slices.Equal(got, curs) {
		rep.problem("period %d: totals for %v, but accounts in %v", p.Number, got, curs)
	}
}

// checkSection checks a section's total is its lines' balances on side.
func (v *verifier) checkSection(p Period, cur, name string, s *ledger.ReportSection, side ledger.Direction) {
	t := newAdder()
	for _, ln := range s.Accounts {
		if ln.Currency != cur {
			v.rep.problem("period %d: account %s in %s is listed under %s", p.Number, ln.Account, ln.Currency, cur)
		}
		if ln.NormalBalance == side {
			t.add(ln.Balance)
		} else {
			t.add(-ln.Balance)
		}
	}
	if !t.ok || t.v != s.Total {
		v.rep.problem("period %d: the %s %s total is not the sum of its accounts", p.Number, cur, name)
	}
}

func (v *verifier) checkCurrencies(p Period, curs []string) {
	if !slices.IsSorted(curs) || len(slices.Compact(slices.Clone(curs))) != len(curs) {
		v.rep.problem("period %d: the currencies %v are not each listed once in order", p.Number, curs)
	}
}

// checkBalanceSheet checks each section's total and that balanced says
// whether assets and unclassified equal liabilities, equity and earnings.
func (v *verifier) checkBalanceSheet(p Period, bs *ledger.BalanceSheet) {
	var curs []string
	for i := range bs.Currencies {
		c := &bs.Currencies[i]
		curs = append(curs, c.Currency)
		v.checkSection(p, c.Currency, "assets", &c.Assets, ledger.Debit)
		v.checkSection(p, c.Currency, "liabilities", &c.Liabilities, ledger.Credit)
		v.checkSection(p, c.Currency, "equity", &c.Equity, ledger.Credit)
		left, f1 := money.Add(c.Assets.Total, c.Unclassified)
		right, f2 := money.Add(c.Liabilities.Total, c.Equity.Total)
		right, f3 := money.Add(right, c.Earnings)
		if c.Balanced != (f1 && f2 && f3 && left == right) {
			v.rep.problem("period %d: the %s balance sheet says balanced %v, and its totals say otherwise", p.Number, c.Currency, c.Balanced)
		}
	}
	v.checkCurrencies(p, curs)
}

// checkIncomeStatement checks each section's total and the net income.
func (v *verifier) checkIncomeStatement(p Period, is *ledger.IncomeStatement) {
	var curs []string
	for i := range is.Currencies {
		c := &is.Currencies[i]
		curs = append(curs, c.Currency)
		v.checkSection(p, c.Currency, "revenue", &c.Revenue, ledger.Credit)
		v.checkSection(p, c.Currency, "expenses", &c.Expenses, ledger.Debit)
		if n, ok := money.Add(c.Revenue.Total, -c.Expenses.Total); !ok || c.Expenses.Total == -1<<63 || n != c.NetIncome {
			v.rep.problem("period %d: the %s net income is not revenue less expenses", p.Number, c.Currency)
		}
	}
	v.checkCurrencies(p, curs)
}

// finish checks the manifest against what was read and settles the status.
func (v *verifier) finish(line []byte, trusted ed25519.PublicKey) *Report {
	rep := v.rep
	defer func() {
		if rep.more > 0 {
			rep.Problems = append(rep.Problems, fmt.Sprintf("and %d more problems", rep.more))
		}
		switch {
		case len(rep.Problems) > 0 || rep.Signature == export.SignatureInvalid || rep.Signature == export.SignatureMissing:
			rep.Status = export.StatusDamaged
		case rep.Signature == export.SignatureValid:
			rep.Status = export.StatusVerified
		default:
			rep.Status = export.StatusIntact
		}
	}()
	if line == nil {
		if v.hd != nil || len(rep.Problems) == 0 {
			rep.problem("there is no manifest: the file was cut short or is not a report export")
		}
		return rep
	}
	var ml manifestLine
	var m Manifest
	if err := json.Unmarshal(line, &ml); err != nil || len(ml.Manifest) == 0 || json.Unmarshal(ml.Manifest, &m) != nil {
		rep.problem("the manifest line is not a manifest")
		return rep
	}
	rep.Manifest = &m
	sig, err := decodeSignature(ml.Signature)
	switch {
	case err != nil:
		rep.Signature = export.SignatureMissing
		rep.problem("the manifest has no well-formed signature")
	case trusted == nil:
		rep.Signature = export.SignatureUnchecked
	case m.KeyID != export.KeyID(trusted):
		rep.Signature = export.SignatureInvalid
		rep.problem("the manifest names key %s, not the trusted key %s", m.KeyID, export.KeyID(trusted))
	case !ed25519.Verify(trusted, append([]byte(signatureContext), ml.Manifest...), sig):
		rep.Signature = export.SignatureInvalid
		rep.problem("the manifest's signature does not verify with the trusted key")
	default:
		rep.Signature = export.SignatureValid
	}
	if m.Version != Version {
		rep.problem("manifest version %d is not %d", m.Version, Version)
		return rep
	}
	if m.Format != rep.Format {
		rep.problem("the manifest says %s but the file is %s", m.Format, rep.Format)
	}
	if sum := hex.EncodeToString(v.h.Sum(nil)); m.Bytes != rep.Bytes || m.SHA256 != sum {
		rep.problem("the file holds %d bytes with SHA-256 %s; the manifest says %d bytes with %s", rep.Bytes, sum, m.Bytes, m.SHA256)
	}
	if m.Rows != rep.Rows {
		rep.problem("the file holds %d rows; the manifest says %d", rep.Rows, m.Rows)
	}
	if hd := v.hd; m.Kind != hd.Kind || m.From != hd.From || m.To != hd.To || m.AsOfSeq != hd.AsOfSeq || m.Periods != len(hd.Periods) {
		rep.problem("the manifest (%s, %s to %s, entry %d, %d periods) does not match the header (%s, %s to %s, entry %d, %d periods)",
			m.Kind, m.From, m.To, m.AsOfSeq, m.Periods, hd.Kind, hd.From, hd.To, hd.AsOfSeq, len(hd.Periods))
	}
	if rep.Periods != len(v.hd.Periods) {
		rep.problem("the file holds %d periods; the header lists %d", rep.Periods, len(v.hd.Periods))
	}
	return rep
}

// decodeSignature reads a signature as the writer encodes it: standard
// base64 of the 64 bytes.
func decodeSignature(s string) ([]byte, error) {
	b, err := base64.StdEncoding.DecodeString(s)
	if err != nil || len(b) != ed25519.SignatureSize {
		return nil, errors.New("reports: not a signature")
	}
	return b, nil
}
