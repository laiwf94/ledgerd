// Package reports exports the ledger's reports for a run of periods (a
// trial balance for each month of a year, say) as a file an accountant can
// load and an auditor can check: CSV or JSON, opening with a header that
// says what the file covers, a header for each period, and ending in a
// manifest of counts and the SHA-256 digest of every byte before it,
// signed with the server's Ed25519 export key (see package export).
//
// The journal is folded once for all the periods (ledger.TrialBalances
// and its siblings), and each period's report is written out as soon as
// it is built, so the export holds one period's report at a time besides
// the fold's totals.
//
// Layout, JSON (one document; newlines fall only between tokens):
//
//	{"report":{...header...},
//	"periods":[
//	{"period":{"number":1,"from":...,"to":...,"closed":...},"trial_balance":{...}},
//	...
//	{"period":{"number":12,...},"trial_balance":{...}}
//	],
//	"manifest":{...},"signature":"..."}
//
// Layout, CSV (readers that skip # comment lines see plain CSV):
//
//	#ledgerd-report {...header...}
//	period,period_from,period_to,closed,row,...
//	1,2026-01-01,2026-01-31,true,period,...
//	1,2026-01-01,2026-01-31,true,account,...
//	...
//	#ledgerd-report-manifest {"manifest":{...},"signature":"..."}
//
// The digest covers every byte before the manifest line, so the header and
// the period headers are signed with the figures. A file cut short has no
// manifest and fails verification.
package reports

import (
	"bytes"
	"crypto/sha256"
	"encoding/csv"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"hash"
	"io"
	"strconv"
	"time"

	"github.com/laiwf94/ledgerd/internal/export"
	"github.com/laiwf94/ledgerd/internal/ledger"
)

// Kind is which report a file holds.
type Kind string

// Report kinds.
const (
	TrialBalance    Kind = "trial-balance"
	BalanceSheet    Kind = "balance-sheet"
	IncomeStatement Kind = "income-statement"
)

// ParseKind reads a report name.
func ParseKind(s string) (Kind, error) {
	switch k := Kind(s); k {
	case TrialBalance, BalanceSheet, IncomeStatement:
		return k, nil
	}
	return "", fmt.Errorf("report must be %s, %s or %s", TrialBalance, BalanceSheet, IncomeStatement)
}

// key is the name of the report in a JSON period line.
func (k Kind) key() string {
	switch k {
	case TrialBalance:
		return "trial_balance"
	case BalanceSheet:
		return "balance_sheet"
	}
	return "income_statement"
}

// Format is the encoding of a report export.
type Format string

// Export formats.
const (
	CSV  Format = "csv"
	JSON Format = "json"
)

// ParseFormat reads a format name.
func ParseFormat(s string) (Format, error) {
	switch f := Format(s); f {
	case CSV, JSON:
		return f, nil
	}
	return "", fmt.Errorf("format must be %s or %s", CSV, JSON)
}

// ContentType is the media type of a file in the format.
func (f Format) ContentType() string {
	if f == CSV {
		return "text/csv; charset=utf-8"
	}
	return "application/json"
}

// Every is the length of a period.
type Every string

// Period lengths. Periods follow the calendar: a month is a calendar
// month, a quarter starts in January, April, July or October and a year on
// 1 January, so only the first and the last period may be partial.
const (
	Month   Every = "month"
	Quarter Every = "quarter"
	Year    Every = "year"
)

// ParseEvery reads a period length.
func ParseEvery(s string) (Every, error) {
	switch e := Every(s); e {
	case Month, Quarter, Year:
		return e, nil
	}
	return "", fmt.Errorf("every must be %s, %s or %s", Month, Quarter, Year)
}

func validDay(s string) bool {
	d, err := time.Parse(ledger.DateLayout, s)
	return err == nil && d.Format(ledger.DateLayout) == s && d.Year() >= 1970 && s < "9999-12-31"
}

// Split returns the first day of each period from from to to, inclusive,
// cut at the calendar boundaries of every.
func Split(from, to string, every Every) ([]string, error) {
	if !validDay(from) || !validDay(to) {
		return nil, errors.New("from and to must be dates YYYY-MM-DD from 1970-01-01 to 9999-12-30")
	}
	if from > to {
		return nil, fmt.Errorf("from %s is after to %s", from, to)
	}
	if _, err := ParseEvery(string(every)); err != nil {
		return nil, err
	}
	d, _ := time.Parse(ledger.DateLayout, from)
	starts := []string{from}
	for {
		y, m, _ := d.Date()
		switch every {
		case Month:
			d = time.Date(y, m+1, 1, 0, 0, 0, 0, time.UTC)
		case Quarter:
			d = time.Date(y, m-(m-1)%3+3, 1, 0, 0, 0, 0, time.UTC)
		default:
			d = time.Date(y+1, 1, 1, 0, 0, 0, 0, time.UTC)
		}
		s := d.Format(ledger.DateLayout)
		if s > to {
			return starts, nil
		}
		if len(starts) == ledger.MaxReportPeriods {
			return nil, fmt.Errorf("%s to %s by %s is more than %d periods", from, to, every, ledger.MaxReportPeriods)
		}
		starts = append(starts, s)
	}
}

// Period is one period of an export: its number, from 1, and its days,
// inclusive. Closed, in a period header, says every day through To is in a
// closed period, so the figures are final.
type Period struct {
	Number int    `json:"number"`
	From   string `json:"from"`
	To     string `json:"to"`
	Closed bool   `json:"closed"`
}

// Span is a period as the header lists it: its number and days. Whether
// it is closed is in the period's own header.
type Span struct {
	Number int    `json:"number"`
	From   string `json:"from"`
	To     string `json:"to"`
}

// Header opens an export: what it covers and its periods.
type Header struct {
	Kind        Kind   `json:"kind"`
	From        string `json:"from"`
	To          string `json:"to"`
	Every       Every  `json:"every"`
	Branch      string `json:"branch,omitempty"`
	Currency    string `json:"currency,omitempty"`
	AsOfSeq     uint64 `json:"as_of_seq"`
	IncludeZero bool   `json:"include_zero"`
	Periods     []Span `json:"periods"`
}

// Version is the manifest version this package writes.
const Version = 1

// Manifest ends an export. It is signed as the exact bytes it was written
// with.
type Manifest struct {
	Version int    `json:"version"`
	Format  Format `json:"format"`
	Kind    Kind   `json:"kind"`
	From    string `json:"from"`
	To      string `json:"to"`
	AsOfSeq uint64 `json:"as_of_seq"`
	Periods int    `json:"periods"`
	// Rows counts CSV data rows (not the column header), or JSON period
	// lines.
	Rows uint64 `json:"rows"`
	// Bytes and SHA256 cover every byte before the manifest line.
	Bytes     uint64    `json:"bytes"`
	SHA256    string    `json:"sha256"`
	CreatedAt time.Time `json:"created_at"`
	// KeyID names the signing key, as in a journal export.
	KeyID string `json:"key_id"`
}

// Markers of the header and manifest lines.
const (
	csvHeaderPrefix    = "#ledgerd-report "
	csvManifestPrefix  = "#ledgerd-report-manifest "
	jsonHeaderPrefix   = `{"report":`
	jsonPeriodsLine    = "\"periods\":[\n"
	jsonPeriodsEnd     = "],\n"
	jsonManifestPrefix = `"manifest":`
	signatureContext   = "ledgerd report manifest v1\x00"
)

// Sniff reports whether a file starting with b is a report export, as
// opposed to a journal export or anything else.
func Sniff(b []byte) bool {
	return bytes.HasPrefix(b, []byte(csvHeaderPrefix)) || bytes.HasPrefix(b, []byte(jsonHeaderPrefix))
}

// CSV columns. A trial balance's rows are a period header, one row per
// account and one total per currency; a statement's are a period header,
// accounts and totals by section, and the statement's own lines.
var (
	TrialBalanceColumns = []string{"period", "period_from", "period_to", "closed", "row", "currency", "exponent",
		"account", "code", "type", "parent", "depth", "normal_balance",
		"opening_debits", "opening_credits", "opening_balance", "period_debits", "period_credits", "period_balance",
		"closing_debits", "closing_credits", "closing_balance", "debit_balance", "credit_balance",
		"rollup_debits", "rollup_credits", "rollup_balance", "balanced"}
	StatementColumns = []string{"period", "period_from", "period_to", "closed", "row", "currency", "exponent",
		"section", "account", "code", "type", "parent", "depth", "normal_balance", "amount", "rollup"}
)

// Row kinds in the CSV row column.
const (
	rowPeriod       = "period"
	rowAccount      = "account"
	rowTotal        = "total"
	rowEarnings     = "earnings"
	rowUnclassified = "unclassified"
	rowBalanced     = "balanced"
	rowNetIncome    = "net_income"
)

// Spec says what to export: a report over the days From to To, inclusive,
// split into periods by Every, over the whole ledger or a branch, in one
// currency or all, read at journal entry AsOfSeq (0 for the newest).
type Spec struct {
	Kind        Kind
	Format      Format
	Every       Every
	From        string
	To          string
	Branch      string
	Currency    string
	AsOfSeq     uint64
	IncludeZero bool
}

// writer writes one export, hashing every byte it writes.
type writer struct {
	w   io.Writer
	h   hash.Hash
	m   Manifest
	buf bytes.Buffer
	csv *csv.Writer
	row []string
	err error
}

// emit hashes the buffer and writes it out.
func (x *writer) emit() error {
	if x.err != nil {
		return x.err
	}
	x.h.Write(x.buf.Bytes())
	x.m.Bytes += uint64(x.buf.Len())
	_, x.err = x.w.Write(x.buf.Bytes())
	x.buf.Reset()
	return x.err
}

// Export writes the report sp asks for to w and returns its manifest, which
// s signs. Nothing is written when sp or the ledger refuses the report
// before its first period, so a caller can still answer with an error;
// after that, a failure leaves a file with no manifest, which no verifier
// accepts.
func Export(w io.Writer, l *ledger.Ledger, sp Spec, s *export.Signer, now time.Time) (*Manifest, error) {
	if _, err := ParseKind(string(sp.Kind)); err != nil {
		return nil, err
	}
	if _, err := ParseFormat(string(sp.Format)); err != nil {
		return nil, err
	}
	starts, err := Split(sp.From, sp.To, sp.Every)
	if err != nil {
		return nil, err
	}
	if sp.AsOfSeq == 0 {
		// Pinned, so the header can say which entry every period is read at.
		sp.AsOfSeq = l.Head()
	}
	hd := Header{Kind: sp.Kind, From: sp.From, To: sp.To, Every: sp.Every, Branch: sp.Branch, Currency: sp.Currency,
		AsOfSeq: sp.AsOfSeq, IncludeZero: sp.IncludeZero, Periods: make([]Span, len(starts))}
	for i, d := range starts {
		hd.Periods[i] = Span{Number: i + 1, From: d, To: sp.To}
		if i > 0 {
			prev, _ := time.Parse(ledger.DateLayout, d)
			hd.Periods[i-1].To = prev.AddDate(0, 0, -1).Format(ledger.DateLayout)
		}
	}
	x := &writer{w: w, h: sha256.New(), m: Manifest{Version: Version, Format: sp.Format, Kind: sp.Kind, From: sp.From, To: sp.To,
		AsOfSeq: sp.AsOfSeq, Periods: len(starts)}}
	n := 0 // periods written
	// next writes the header before the first period, then the period.
	next := func(closed bool, report any) error {
		if n == 0 {
			if err := x.header(&hd); err != nil {
				return err
			}
		}
		span := hd.Periods[n]
		p := Period{Number: span.Number, From: span.From, To: span.To, Closed: closed}
		n++
		if x.csv != nil {
			x.csvPeriod(p, report)
		} else if err := x.jsonPeriod(p, sp.Kind, report, n == len(starts)); err != nil {
			return err
		}
		return x.emit()
	}
	q := ledger.ReportQuery{From: sp.From, To: sp.To, Branch: sp.Branch, Currency: sp.Currency, AsOfSeq: sp.AsOfSeq, IncludeZero: sp.IncludeZero}
	switch sp.Kind {
	case TrialBalance:
		err = l.TrialBalances(q, starts, func(tb *ledger.TrialBalance) error { return next(tb.Closed, tb) })
	case BalanceSheet:
		err = l.BalanceSheets(q, starts, func(bs *ledger.BalanceSheet) error { return next(bs.Closed, bs) })
	default:
		err = l.IncomeStatements(q, starts, func(is *ledger.IncomeStatement) error { return next(is.Closed, is) })
	}
	if err != nil {
		return nil, err
	}
	if n != len(starts) {
		return nil, fmt.Errorf("reports: %d of %d periods reported", n, len(starts))
	}
	return x.close(s, now)
}

// header writes the header line and, in CSV, the column header.
func (x *writer) header(hd *Header) error {
	raw, err := json.Marshal(hd)
	if err != nil {
		return err
	}
	if x.m.Format == CSV {
		x.buf.WriteString(csvHeaderPrefix)
		x.buf.Write(raw)
		x.buf.WriteByte('\n')
		cols := StatementColumns
		if hd.Kind == TrialBalance {
			cols = TrialBalanceColumns
		}
		x.csv = csv.NewWriter(&x.buf)
		x.row = make([]string, len(cols))
		x.csv.Write(cols)
		x.csv.Flush()
	} else {
		x.buf.WriteString(jsonHeaderPrefix)
		x.buf.Write(raw)
		x.buf.WriteString(",\n")
		x.buf.WriteString(jsonPeriodsLine)
	}
	return x.emit()
}

// jsonPeriod writes one period line.
func (x *writer) jsonPeriod(p Period, kind Kind, report any, last bool) error {
	head, err := json.Marshal(p)
	if err != nil {
		return err
	}
	body, err := json.Marshal(report)
	if err != nil {
		return err
	}
	x.buf.WriteString(`{"period":`)
	x.buf.Write(head)
	x.buf.WriteString(`,"` + kind.key() + `":`)
	x.buf.Write(body)
	x.buf.WriteByte('}')
	if !last {
		x.buf.WriteByte(',')
	}
	x.buf.WriteByte('\n')
	x.m.Rows++
	return nil
}

func itoa(n int64) string { return strconv.FormatInt(n, 10) }

// start clears the row and fills in the period columns and the row kind.
func (x *writer) start(p Period, kind string) []string {
	r := x.row
	clear(r)
	r[0], r[1], r[2], r[3], r[4] = strconv.Itoa(p.Number), p.From, p.To, strconv.FormatBool(p.Closed), kind
	return r
}

func (x *writer) put(r []string) {
	x.csv.Write(r)
	x.m.Rows++
}

// account fills in an account's columns, from col on: account, code,
// type, parent, depth, normal_balance; currency and exponent at 5 and 6.
func account(r []string, col int, a *ledger.ReportAccount) {
	r[5], r[6] = a.Currency, strconv.Itoa(a.Exponent)
	r[col], r[col+1], r[col+2], r[col+3], r[col+4], r[col+5] = a.Account, a.Code, string(a.Type), a.Parent, strconv.Itoa(a.Depth), string(a.NormalBalance)
}

// csvPeriod writes a period's rows into the buffer.
func (x *writer) csvPeriod(p Period, report any) {
	x.put(x.start(p, rowPeriod))
	switch rep := report.(type) {
	case *ledger.TrialBalance:
		for i := range rep.Accounts {
			ln := &rep.Accounts[i]
			r := x.start(p, rowAccount)
			account(r, 7, &ln.ReportAccount)
			amts := func(col int, a ledger.ReportAmounts) {
				r[col], r[col+1], r[col+2] = itoa(a.Debits), itoa(a.Credits), itoa(a.Balance)
			}
			amts(13, ln.Opening)
			amts(16, ln.Period)
			amts(19, ln.Closing)
			r[22], r[23] = itoa(ln.DebitBalance), itoa(ln.CreditBalance)
			if ln.Rollup != nil {
				amts(24, *ln.Rollup)
			}
			x.put(r)
		}
		for i := range rep.Totals {
			t := &rep.Totals[i]
			r := x.start(p, rowTotal)
			r[5], r[6] = t.Currency, strconv.Itoa(t.Exponent)
			r[13], r[14], r[16], r[17] = itoa(t.OpeningDebits), itoa(t.OpeningCredits), itoa(t.PeriodDebits), itoa(t.PeriodCredits)
			r[22], r[23], r[27] = itoa(t.DebitBalances), itoa(t.CreditBalances), strconv.FormatBool(t.Balanced)
			x.put(r)
		}
	case *ledger.BalanceSheet:
		for i := range rep.Currencies {
			c := &rep.Currencies[i]
			x.section(p, c.Currency, c.Exponent, "assets", &c.Assets)
			x.section(p, c.Currency, c.Exponent, "liabilities", &c.Liabilities)
			x.section(p, c.Currency, c.Exponent, "equity", &c.Equity)
			x.line(p, c.Currency, c.Exponent, rowEarnings, itoa(c.Earnings))
			x.line(p, c.Currency, c.Exponent, rowUnclassified, itoa(c.Unclassified))
			x.line(p, c.Currency, c.Exponent, rowBalanced, strconv.FormatBool(c.Balanced))
		}
	case *ledger.IncomeStatement:
		for i := range rep.Currencies {
			c := &rep.Currencies[i]
			x.section(p, c.Currency, c.Exponent, "revenue", &c.Revenue)
			x.section(p, c.Currency, c.Exponent, "expenses", &c.Expenses)
			x.line(p, c.Currency, c.Exponent, rowNetIncome, itoa(c.NetIncome))
		}
	}
	x.csv.Flush()
}

// section writes a statement section: its accounts, then its total.
func (x *writer) section(p Period, cur string, exp int, name string, s *ledger.ReportSection) {
	for i := range s.Accounts {
		ln := &s.Accounts[i]
		r := x.start(p, rowAccount)
		r[7] = name
		account(r, 8, &ln.ReportAccount)
		r[14] = itoa(ln.Balance)
		if ln.Rollup != nil {
			r[15] = itoa(*ln.Rollup)
		}
		x.put(r)
	}
	r := x.start(p, rowTotal)
	r[5], r[6], r[7], r[14] = cur, strconv.Itoa(exp), name, itoa(s.Total)
	x.put(r)
}

// line writes one of a statement's own lines.
func (x *writer) line(p Period, cur string, exp int, kind, amount string) {
	r := x.start(p, kind)
	r[5], r[6], r[14] = cur, strconv.Itoa(exp), amount
	x.put(r)
}

// manifestLine is the JSON object on a CSV manifest line; in JSON its two
// fields end the document.
type manifestLine struct {
	Manifest  json.RawMessage `json:"manifest"`
	Signature string          `json:"signature"`
}

// close writes the JSON closing lines, then the signed manifest.
func (x *writer) close(s *export.Signer, now time.Time) (*Manifest, error) {
	if x.m.Format == JSON {
		x.buf.WriteString(jsonPeriodsEnd)
		if err := x.emit(); err != nil {
			return nil, err
		}
	}
	x.m.SHA256 = hex.EncodeToString(x.h.Sum(nil))
	x.m.CreatedAt = now.UTC()
	x.m.KeyID = s.KeyID()
	raw, err := json.Marshal(x.m)
	if err != nil {
		return nil, err
	}
	line, err := json.Marshal(manifestLine{Manifest: raw, Signature: export.EncodeKey(s.Sign(signatureContext, raw))})
	if err != nil {
		return nil, err
	}
	if x.m.Format == CSV {
		x.buf.WriteString(csvManifestPrefix)
		x.buf.Write(line)
	} else {
		// The object's fields without its opening brace, closing the document.
		x.buf.Write(line[1:])
	}
	x.buf.WriteByte('\n')
	if _, err := x.w.Write(x.buf.Bytes()); err != nil {
		return nil, err
	}
	x.buf.Reset()
	m := x.m
	return &m, nil
}
