package main

import (
	"flag"
	"fmt"
	"strings"
	"text/tabwriter"

	ledgerd "github.com/laiwf94/ledgerd/client/go"
)

var reportCommands = map[string]func(*env, []string) int{
	"trial-balance":    cmdTrialBalance,
	"balance-sheet":    cmdBalanceSheet,
	"income-statement": cmdIncomeStatement,
}

// reportFlags adds the flags every report takes; -from only where it
// applies.
func reportFlags(fs *flag.FlagSet, p *ledgerd.ReportParams, withFrom bool) {
	if withFrom {
		fs.StringVar(&p.From, "from", "", "the first value date, YYYY-MM-DD (default the ledger's beginning)")
	}
	fs.StringVar(&p.To, "to", "", "the last value date, YYYY-MM-DD (default today, UTC)")
	fs.StringVar(&p.Branch, "branch", "", "report on this account and its descendants only")
	fs.StringVar(&p.Currency, "currency", "", "report on this currency only")
	fs.Uint64Var(&p.AsOfSeq, "as-of-seq", 0, "read the ledger as it was at this journal entry")
	fs.BoolVar(&p.IncludeZero, "include-zero", false, "list accounts with nothing in the report too")
}

// reportHeaderRows describes what a report covers.
func reportHeaderRows(from string, h ledgerd.ReportHeader) [][2]string {
	return [][2]string{row("from", orDash(from)), row("to", h.To), row("branch", orDash(h.Branch)),
		row("as of seq", u(h.AsOfSeq)), row("closed", fmt.Sprint(h.Closed))}
}

// indent shows an account at its depth in the chart.
func indent(a ledgerd.ReportAccount) string { return strings.Repeat("  ", a.Depth) + a.Account }

func cmdTrialBalance(e *env, args []string) int {
	fs := e.flags("reports trial-balance")
	var p ledgerd.ReportParams
	reportFlags(fs, &p, true)
	if _, ok := e.parse(fs, args, 0, ""); !ok {
		return e.code
	}
	tb, err := e.client.TrialBalance(e.ctx, p)
	if err != nil {
		return e.fail(err)
	}
	return e.show(tb, func(w *tabwriter.Writer) {
		kvTable(w, reportHeaderRows(tb.From, tb.ReportHeader)...)
		fmt.Fprintln(w)
		fmt.Fprintln(w, "ACCOUNT\tCODE\tCURRENCY\tOPENING\tDEBITS\tCREDITS\tCLOSING\tDEBIT BALANCE\tCREDIT BALANCE")
		for _, ln := range tb.Accounts {
			fmt.Fprintf(w, "%s\t%s\t%s\t%d\t%d\t%d\t%d\t%d\t%d\n", indent(ln.ReportAccount), orDash(ln.Code), ln.Currency,
				ln.Opening.Balance, ln.Period.Debits, ln.Period.Credits, ln.Closing.Balance, ln.DebitBalance, ln.CreditBalance)
		}
		fmt.Fprintln(w)
		fmt.Fprintln(w, "CURRENCY\tDEBITS\tCREDITS\tDEBIT BALANCES\tCREDIT BALANCES\tBALANCED")
		for _, t := range tb.Totals {
			fmt.Fprintf(w, "%s\t%d\t%d\t%d\t%d\t%v\n", t.Currency, t.PeriodDebits, t.PeriodCredits, t.DebitBalances, t.CreditBalances, t.Balanced)
		}
	})
}

// section prints a statement section and its total.
func section(w *tabwriter.Writer, name string, s ledgerd.ReportSection) {
	fmt.Fprintf(w, "%s\t\t\n", strings.ToUpper(name))
	for _, ln := range s.Accounts {
		roll := ""
		if ln.Rollup != nil {
			roll = fmt.Sprint(*ln.Rollup)
		}
		fmt.Fprintf(w, "%s\t%d\t%s\n", indent(ln.ReportAccount), ln.Balance, roll)
	}
	fmt.Fprintf(w, "total %s\t%d\t\n", name, s.Total)
}

func cmdBalanceSheet(e *env, args []string) int {
	fs := e.flags("reports balance-sheet")
	var p ledgerd.ReportParams
	reportFlags(fs, &p, false)
	if _, ok := e.parse(fs, args, 0, ""); !ok {
		return e.code
	}
	bs, err := e.client.BalanceSheet(e.ctx, p)
	if err != nil {
		return e.fail(err)
	}
	return e.show(bs, func(w *tabwriter.Writer) {
		kvTable(w, reportHeaderRows("", bs.ReportHeader)...)
		for _, c := range bs.Currencies {
			fmt.Fprintln(w)
			fmt.Fprintf(w, "%s\tBALANCE\tROLL-UP\n", c.Currency)
			section(w, "assets", c.Assets)
			section(w, "liabilities", c.Liabilities)
			section(w, "equity", c.Equity)
			fmt.Fprintf(w, "earnings\t%d\t\n", c.Earnings)
			fmt.Fprintf(w, "unclassified\t%d\t\n", c.Unclassified)
			fmt.Fprintf(w, "balanced\t%v\t\n", c.Balanced)
		}
	})
}

func cmdIncomeStatement(e *env, args []string) int {
	fs := e.flags("reports income-statement")
	var p ledgerd.ReportParams
	reportFlags(fs, &p, true)
	if _, ok := e.parse(fs, args, 0, ""); !ok {
		return e.code
	}
	is, err := e.client.IncomeStatement(e.ctx, p)
	if err != nil {
		return e.fail(err)
	}
	return e.show(is, func(w *tabwriter.Writer) {
		kvTable(w, reportHeaderRows(is.From, is.ReportHeader)...)
		for _, c := range is.Currencies {
			fmt.Fprintln(w)
			fmt.Fprintf(w, "%s\tBALANCE\tROLL-UP\n", c.Currency)
			section(w, "revenue", c.Revenue)
			section(w, "expenses", c.Expenses)
			fmt.Fprintf(w, "net income\t%d\t\n", c.NetIncome)
		}
	})
}
