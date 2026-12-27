package main

import (
	"bytes"
	"context"
	"fmt"
	"strconv"
	"strings"
	"text/tabwriter"

	ledgerd "github.com/laiwf94/ledgerd/client/go"
)

var reconCommands = map[string]func(*env, []string) int{
	"run":     cmdReconRun,
	"list":    cmdReconList,
	"get":     cmdReconGet,
	"confirm": reconReview("confirm", (*ledgerd.Client).ConfirmMatches),
	"reopen":  reconReview("reopen", (*ledgerd.Client).ReopenMatches),
	"aging":   cmdReconAging,
}

func cmdReconRun(e *env, args []string) int {
	fs := e.flags("recon run")
	var p ledgerd.ReconcileParams
	file := fs.String("file", "", "the bank statement: CSV (external_id,date,amount,currency,reference) or camt.053 XML; - for standard input")
	camt := fs.Bool("camt", false, "the statement is camt.053 XML (the default for a .xml file)")
	fs.BoolVar(&p.Save, "save", false, "keep the run for review")
	fs.StringVar(&p.ID, "id", "", "the saved run's ID (generated when empty)")
	window := fs.Int("window-days", -1, "how many days apart a line and a movement may be and still match (the server's default when unset)")
	fs.StringVar(&p.From, "from", "", "the first day of the period, YYYY-MM-DD")
	fs.StringVar(&p.To, "to", "", "the last day of the period, YYYY-MM-DD")
	fs.StringVar(&p.Tolerance, "tolerance", "", "allow near matches this far apart, a decimal amount such as 0.50")
	fs.StringVar(&p.TolerancePct, "tolerance-pct", "", "allow near matches this many percent of the line apart")
	fs.StringVar(&p.StatementAccount, "statement-account", "", "the statement of a camt.053 file to use, by account")
	key := fs.String("key", "", "idempotency key (for a saved run)")
	pos, ok := e.parse(fs, args, 1, "an account ID")
	if !ok {
		return e.code
	}
	if *file == "" {
		return e.usageError("recon run needs -file")
	}
	if *window >= 0 {
		p.WindowDays = window
	}
	b, err := e.readInput(*file)
	if err != nil {
		return e.usageError("-file: %v", err)
	}
	if *camt || strings.HasSuffix(strings.ToLower(*file), ".xml") {
		p.ContentType = "application/xml"
	}
	rep, err := e.client.Reconcile(e.ctx, pos[0], bytes.NewReader(b), p, keyOpt(*key)...)
	if err != nil {
		return e.fail(err)
	}
	return e.show(rep, func(w *tabwriter.Writer) {
		s := rep.Summary
		rows := [][2]string{row("account", rep.Account), row("currency", rep.Currency),
			row("period", rep.From+" to "+rep.To), row("window days", strconv.Itoa(rep.WindowDays)),
			row("statement lines", strconv.Itoa(s.StatementLines)), row("ledger postings", strconv.Itoa(s.LedgerPostings)),
			row("matched", fmt.Sprintf("%d (%d batch, %d near)", s.Matched, s.BatchMatches, s.NearMatches)),
			row("amount mismatches", strconv.Itoa(s.AmountMismatches)),
			row("missing in ledger", strconv.Itoa(s.MissingInLedger)),
			row("missing in statement", strconv.Itoa(s.MissingInStatement))}
		if r := rep.Reconciliation; r != nil {
			rows = append(rows, row("saved as", fmt.Sprintf("%s (number %d)", r.ID, r.Number)))
		}
		kvTable(w, rows...)
		if len(rep.AmountMismatches)+len(rep.MissingInLedger)+len(rep.MissingInStatement) == 0 {
			return
		}
		fmt.Fprintln(w)
		fmt.Fprintln(w, "BREAK\tROW\tEXTERNAL ID\tTRANSFER\tSEQ\tDATE\tSTATEMENT\tLEDGER")
		for _, m := range rep.AmountMismatches {
			fmt.Fprintf(w, "amount_mismatch\t%d\t%s\t%s\t%d\t-\t%d\t%d\n", m.Row, m.ExternalID, m.TransferID, m.Seq, m.StatementAmount, m.LedgerAmount)
		}
		for _, l := range rep.MissingInLedger {
			fmt.Fprintf(w, "missing_in_ledger\t%d\t%s\t-\t-\t%s\t%d\t-\n", l.Row, l.ExternalID, l.Date, l.Amount)
		}
		for _, m := range rep.MissingInStatement {
			fmt.Fprintf(w, "missing_in_statement\t-\t-\t%s\t%d\t%s\t-\t%d\n", m.TransferID, m.Seq, m.Date, m.Amount)
		}
	})
}

func cmdReconList(e *env, args []string) int {
	fs := e.flags("recon list")
	var p ledgerd.ListReconciliationsParams
	fs.StringVar(&p.Account, "account", "", "only runs of this account")
	fs.Uint64Var(&p.After, "after", 0, "start after this run number (next_after of the previous page)")
	fs.IntVar(&p.Limit, "limit", 0, "runs per page (the server's default when 0)")
	all := fs.Bool("all", false, "read every page")
	if _, ok := e.parse(fs, args, 0, ""); !ok {
		return e.code
	}
	page, err := e.client.ListReconciliations(e.ctx, p)
	if err != nil {
		return e.fail(err)
	}
	for *all && page.HasMore {
		p.After = page.NextAfter
		next, err := e.client.ListReconciliations(e.ctx, p)
		if err != nil {
			return e.fail(err)
		}
		page.Reconciliations = append(page.Reconciliations, next.Reconciliations...)
		page.HasMore, page.NextAfter = next.HasMore, next.NextAfter
	}
	if page.Reconciliations == nil {
		page.Reconciliations = []ledgerd.Reconciliation{}
	}
	code := e.show(page, func(w *tabwriter.Writer) {
		fmt.Fprintln(w, "NUMBER\tID\tACCOUNT\tPERIOD\tLINES\tMATCHES\tPROPOSED\tCONFIRMED\tREOPENED\tBREAKS\tCREATED")
		for _, r := range page.Reconciliations {
			s := r.Summary
			fmt.Fprintf(w, "%d\t%s\t%s\t%s to %s\t%d\t%d\t%d\t%d\t%d\t%d\t%s\n", r.Number, r.ID, r.Account, r.From, r.To,
				s.StatementLines, s.Matches, s.Proposed, s.Confirmed, s.Reopened, s.Breaks, timeStr(r.CreatedAt))
		}
	})
	if page.HasMore {
		e.more("after", u(page.NextAfter))
	}
	return code
}

func cmdReconGet(e *env, args []string) int {
	fs := e.flags("recon get")
	pos, ok := e.parse(fs, args, 1, "a reconciliation ID")
	if !ok {
		return e.code
	}
	r, err := e.client.GetReconciliation(e.ctx, pos[0])
	if err != nil {
		return e.fail(err)
	}
	return e.showRecon(r)
}

func reconReview(name string, f func(*ledgerd.Client, context.Context, string, ledgerd.ReviewRequest, ...ledgerd.CallOption) (*ledgerd.ReviewResult, error)) func(*env, []string) int {
	return func(e *env, args []string) int {
		fs := e.flags("recon " + name)
		var matches list
		fs.Var(&matches, "match", "a match ID, or several separated by commas (repeatable)")
		all := fs.Bool("all", false, "every match")
		note := fs.String("note", "", "a note kept with the matches")
		key := fs.String("key", "", "idempotency key")
		pos, ok := e.parse(fs, args, 1, "a reconciliation ID")
		if !ok {
			return e.code
		}
		rv := ledgerd.ReviewRequest{All: *all, Note: *note}
		for _, m := range matches {
			for _, s := range strings.Split(m, ",") {
				id, err := strconv.ParseInt(strings.TrimSpace(s), 10, 64)
				if err != nil || id <= 0 {
					return e.usageError("-match %q: want positive match IDs", m)
				}
				rv.Matches = append(rv.Matches, id)
			}
		}
		if rv.All == (len(rv.Matches) > 0) {
			return e.usageError("recon %s needs -match or -all, not both", name)
		}
		res, err := f(e.client, e.ctx, pos[0], rv, keyOpt(*key)...)
		if err != nil {
			return e.fail(err)
		}
		if e.json() {
			return e.show(res, nil)
		}
		noun := "matches"
		if res.Changed == 1 {
			noun = "match"
		}
		fmt.Fprintf(e.stdout, "%sed %d %s\n\n", strings.TrimSuffix(name, "e"), res.Changed, noun)
		return e.showRecon(&res.Reconciliation)
	}
}

func cmdReconAging(e *env, args []string) int {
	fs := e.flags("recon aging")
	account := fs.String("account", "", "only breaks of this account")
	asOf := fs.String("as-of", "", "the day ages are counted to, YYYY-MM-DD (today in UTC by default)")
	if _, ok := e.parse(fs, args, 0, ""); !ok {
		return e.code
	}
	rep, err := e.client.BreakAging(e.ctx, *account, *asOf)
	if err != nil {
		return e.fail(err)
	}
	return e.show(rep, func(w *tabwriter.Writer) {
		kvTable(w, row("as of", rep.AsOf), row("account", orDash(rep.Account)), row("open breaks", strconv.Itoa(rep.OpenBreaks)))
		fmt.Fprintln(w)
		fmt.Fprintln(w, "BUCKET\tOPEN\tAMOUNT MISMATCHES\tMISSING IN LEDGER\tMISSING IN STATEMENT\tREOPENED\tAMOUNTS\tOLDEST")
		for _, b := range rep.Buckets {
			amounts := make([]string, len(b.Amounts))
			for n, a := range b.Amounts {
				amounts[n] = a.Amount + " " + a.Currency
			}
			fmt.Fprintf(w, "%s\t%d\t%d\t%d\t%d\t%d\t%s\t%s\n", b.Bucket, b.OpenBreaks, b.AmountMismatches, b.MissingInLedger,
				b.MissingInStatement, b.ReopenedMatches, orDash(strings.Join(amounts, ", ")), orDash(b.Oldest))
		}
	})
}

func (e *env) showRecon(r *ledgerd.Reconciliation) int {
	return e.show(r, func(w *tabwriter.Writer) {
		s := r.Summary
		kvTable(w, row("id", r.ID), row("number", u(r.Number)), row("account", r.Account), row("currency", r.Currency),
			row("period", r.From+" to "+r.To), row("as of seq", u(r.AsOfSeq)), row("created", timeStr(r.CreatedAt)),
			row("statement lines", strconv.Itoa(s.StatementLines)), row("ledger postings", strconv.Itoa(s.LedgerPostings)),
			row("matches", fmt.Sprintf("%d (%d proposed, %d confirmed, %d reopened, %d near)", s.Matches, s.Proposed, s.Confirmed, s.Reopened, s.NearMatches)),
			row("breaks", fmt.Sprintf("%d (%d amount mismatches, %d missing in ledger, %d missing in statement)", s.Breaks, s.AmountMismatches, s.MissingInLedger, s.MissingInStatement)))
		if len(r.Matches) > 0 {
			fmt.Fprintln(w)
			fmt.Fprintln(w, "MATCH\tSTATUS\tROW\tEXTERNAL ID\tDATE\tAMOUNT\tTRANSFERS\tBY\tNOTE")
			for _, m := range r.Matches {
				ids := make([]string, len(m.Postings))
				for n, p := range m.Postings {
					ids[n] = p.TransferID
				}
				fmt.Fprintf(w, "%d\t%s\t%d\t%s\t%s\t%d\t%s\t%s\t%s\n", m.ID, m.Status, m.Line.Row, m.Line.ExternalID, m.Line.Date,
					m.Line.Amount, orDash(strings.Join(ids, ", ")), m.MatchedBy, orDash(m.Note))
			}
		}
		if len(r.Breaks) > 0 {
			fmt.Fprintln(w)
			fmt.Fprintln(w, "BREAK\tKIND\tROW\tEXTERNAL ID\tTRANSFER\tDATE\tAMOUNT")
			for _, b := range r.Breaks {
				row, ext, tr, date, amount := "-", "-", "-", "-", "-"
				if l := b.Line; l != nil {
					row, ext, date, amount = strconv.Itoa(l.Row), l.ExternalID, l.Date, i(l.Amount)
				}
				if p := b.Posting; p != nil {
					tr, date = p.TransferID, p.Date
					if b.Line == nil {
						amount = i(p.Amount)
					}
				}
				fmt.Fprintf(w, "%d\t%s\t%s\t%s\t%s\t%s\t%s\n", b.ID, b.Kind, row, ext, tr, date, amount)
			}
		}
	})
}
