package main

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"text/tabwriter"

	ledgerd "github.com/laiwf94/ledgerd/client/go"
)

var accountCommands = map[string]func(*env, []string) int{
	"create":    cmdAccountCreate,
	"list":      cmdAccountList,
	"get":       cmdAccountGet,
	"statement": cmdStatement,
	"freeze":    accountStatus("freeze", (*ledgerd.Client).FreezeAccount),
	"unfreeze":  accountStatus("unfreeze", (*ledgerd.Client).UnfreezeAccount),
	"close":     accountStatus("close", (*ledgerd.Client).CloseAccount),
	"limits":    cmdLimits,
	"set-limit": cmdSetLimit,
}

// cmdStatus prints the server's health, role, head and epoch. A server
// that is not ready (fenced, catching up) is shown, not refused.
func cmdStatus(e *env, args []string) int {
	fs := e.flags("status")
	if _, ok := e.parse(fs, args, 0, ""); !ok {
		return e.code
	}
	type status struct {
		Ready    bool   `json:"ready"`
		Status   string `json:"status"`
		Role     string `json:"role"`
		Head     uint64 `json:"head"`
		Seq      uint64 `json:"seq"`
		Epoch    uint64 `json:"epoch"`
		FencedAt uint64 `json:"fenced_at,omitempty"`
		Message  string `json:"message,omitempty"`
	}
	var s status
	r, err := e.client.Ready(e.ctx)
	var ae *ledgerd.Error
	switch {
	case err == nil:
		s = status{Ready: true, Status: r.Status, Role: r.Role, Head: r.Head, Seq: r.Seq, Epoch: r.Epoch}
	case errors.As(err, &ae) && ae.Status == 503 && ae.Code != "":
		s = status{Status: ae.Code, Role: ae.Role, Head: ae.Head, Seq: ae.Seq, Epoch: ae.Epoch, FencedAt: ae.FencedAt, Message: ae.Message}
	default:
		return e.fail(err)
	}
	code := e.show(s, func(w *tabwriter.Writer) {
		rows := [][2]string{row("server", e.server), row("ready", strconv.FormatBool(s.Ready)), row("status", s.Status),
			row("role", orDash(s.Role)), row("head", u(s.Head)), row("seq", u(s.Seq)), row("epoch", u(s.Epoch))}
		if s.FencedAt != 0 {
			rows = append(rows, row("fenced at", u(s.FencedAt)))
		}
		if s.Message != "" {
			rows = append(rows, row("message", s.Message))
		}
		kvTable(w, rows...)
	})
	if code == exitOK && !s.Ready {
		return exitRefused
	}
	return code
}

func cmdAccountCreate(e *env, args []string) int {
	fs := e.flags("accounts create")
	var req ledgerd.AccountRequest
	md := kv{}
	fs.StringVar(&req.Currency, "currency", "", "currency code, such as USD")
	normal := fs.String("normal", "", "normal balance: debit or credit (implied by -type when left out)")
	typ := fs.String("type", "", "account type: asset, liability, equity, revenue or expense")
	fs.StringVar(&req.Code, "code", "", "account code, unique in the ledger, such as 1100")
	fs.StringVar(&req.Parent, "parent", "", "the account this one rolls up into")
	fs.BoolVar(&req.NonNegative, "non-negative", false, "refuse transfers that take the balance below zero")
	fs.BoolVar(&req.NonPositive, "non-positive", false, "refuse transfers that take the balance above zero")
	fs.BoolVar(&req.Exchange, "exchange", false, "an exchange account, which may take postings in any currency")
	fs.Var(md, "meta", "metadata key=value (repeatable)")
	key := fs.String("key", "", "idempotency key")
	pos, ok := e.parse(fs, args, 1, "an account ID")
	if !ok {
		return e.code
	}
	req.ID, req.NormalBalance, req.Type = pos[0], ledgerd.Direction(*normal), ledgerd.AccountType(*typ)
	if req.Currency == "" || (*normal != "debit" && *normal != "credit" && (*normal != "" || *typ == "" && req.Parent == "")) {
		return e.usageError("accounts create needs -currency and -normal debit or credit, or a -type or -parent that implies it")
	}
	if len(md) > 0 {
		req.Metadata = md
	}
	a, err := e.client.CreateAccount(e.ctx, req, keyOpt(*key)...)
	if err != nil {
		return e.fail(err)
	}
	return e.showAccount(a)
}

func cmdAccountList(e *env, args []string) int {
	fs := e.flags("accounts list")
	var p ledgerd.ListAccountsParams
	md := kv{}
	fs.StringVar(&p.Currency, "currency", "", "only accounts in this currency")
	fs.StringVar(&p.Prefix, "prefix", "", "only accounts whose ID starts with this")
	typ := fs.String("type", "", "only accounts of this type")
	fs.StringVar(&p.Parent, "parent", "", "only the children of this account")
	fs.StringVar(&p.Code, "code", "", "only the account with this code")
	fs.Var(md, "meta", "only accounts with metadata key=value (repeatable)")
	fs.IntVar(&p.Limit, "limit", 0, "accounts per page (the server's default when 0)")
	fs.StringVar(&p.Cursor, "cursor", "", "the next_cursor of the previous page")
	all := fs.Bool("all", false, "read every page")
	if _, ok := e.parse(fs, args, 0, ""); !ok {
		return e.code
	}
	p.Type = ledgerd.AccountType(*typ)
	if len(md) > 0 {
		p.Metadata = md
	}
	var page *ledgerd.AccountPage
	if *all {
		page = &ledgerd.AccountPage{Accounts: []ledgerd.Account{}}
		for a, err := range e.client.AllAccounts(e.ctx, p) {
			if err != nil {
				return e.fail(err)
			}
			page.Accounts = append(page.Accounts, a)
			page.AsOfSeq = max(page.AsOfSeq, a.AsOfSeq)
		}
	} else {
		var err error
		if page, err = e.client.ListAccounts(e.ctx, p); err != nil {
			return e.fail(err)
		}
	}
	code := e.show(page, func(w *tabwriter.Writer) { accountRows(w, page.Accounts) })
	e.more("cursor", page.NextCursor)
	return code
}

func cmdAccountGet(e *env, args []string) int {
	fs := e.flags("accounts get")
	asOf := fs.Uint64("as-of-seq", 0, "read the account as of this journal entry")
	var recorded, effective instant
	fs.Var(&recorded, "recorded-at", "read the account as the ledger held it at this time (RFC 3339, or a date)")
	fs.Var(&effective, "effective-at", "count only the entries effective by this time (RFC 3339, or a date)")
	pos, ok := e.parse(fs, args, 1, "an account ID")
	if !ok {
		return e.code
	}
	if *asOf != 0 && !recorded.t.IsZero() {
		return e.usageError("accounts get takes -as-of-seq or -recorded-at, not both")
	}
	var a *ledgerd.Account
	var err error
	switch {
	case !recorded.t.IsZero() || !effective.t.IsZero():
		a, err = e.client.GetAccountAt(e.ctx, pos[0], ledgerd.BalanceQuery{AsOfSeq: *asOf, RecordedAt: recorded.t, EffectiveAt: effective.t})
	case *asOf != 0:
		a, err = e.client.GetAccountAsOf(e.ctx, pos[0], *asOf)
	default:
		a, err = e.client.GetAccount(e.ctx, pos[0])
	}
	if err != nil {
		return e.fail(err)
	}
	return e.showAccount(a)
}

func accountStatus(name string, f func(*ledgerd.Client, context.Context, string, string, ...ledgerd.CallOption) (*ledgerd.Account, error)) func(*env, []string) int {
	return func(e *env, args []string) int {
		fs := e.flags("accounts " + name)
		reason := fs.String("reason", "", "why, kept with the account")
		key := fs.String("key", "", "idempotency key")
		pos, ok := e.parse(fs, args, 1, "an account ID")
		if !ok {
			return e.code
		}
		a, err := f(e.client, e.ctx, pos[0], *reason, keyOpt(*key)...)
		if err != nil {
			return e.fail(err)
		}
		return e.showAccount(a)
	}
}

func cmdLimits(e *env, args []string) int {
	fs := e.flags("accounts limits")
	pos, ok := e.parse(fs, args, 1, "an account ID")
	if !ok {
		return e.code
	}
	h, err := e.client.Limits(e.ctx, pos[0])
	if err != nil {
		return e.fail(err)
	}
	return e.show(h, func(w *tabwriter.Writer) {
		kvTable(w, row("account", h.Account), row("overdraft", limit(h.Limits.Overdraft)), row("credit", limit(h.Limits.Credit)))
		if len(h.Changes) > 0 {
			fmt.Fprintln(w)
			fmt.Fprintln(w, "KIND\tAMOUNT\tEFFECTIVE SEQ\tTIME\tREASON")
			for _, c := range h.Changes {
				fmt.Fprintf(w, "%s\t%s\t%d\t%s\t%s\n", c.Kind, limit(c.Amount), c.EffectiveSeq, timeStr(c.Time), orDash(c.Reason))
			}
		}
	})
}

func cmdSetLimit(e *env, args []string) int {
	fs := e.flags("accounts set-limit")
	var req ledgerd.LimitRequest
	fs.StringVar(&req.Kind, "kind", "", "overdraft or credit")
	amount := fs.Int64("amount", -1, "the limit, in minor units")
	fs.BoolVar(&req.Unlimited, "unlimited", false, "remove the limit")
	fs.StringVar(&req.Reason, "reason", "", "why, kept with the change")
	key := fs.String("key", "", "idempotency key")
	pos, ok := e.parse(fs, args, 1, "an account ID")
	if !ok {
		return e.code
	}
	if (req.Kind != "overdraft" && req.Kind != "credit") || (*amount < 0) == !req.Unlimited {
		return e.usageError("accounts set-limit needs -kind overdraft or credit and one of -amount N (N >= 0) or -unlimited")
	}
	if !req.Unlimited {
		req.Amount = amount
	}
	a, err := e.client.SetLimit(e.ctx, pos[0], req, keyOpt(*key)...)
	if err != nil {
		return e.fail(err)
	}
	return e.showAccount(a)
}

func cmdStatement(e *env, args []string) int {
	fs := e.flags("accounts statement")
	var p ledgerd.StatementParams
	fs.Uint64Var(&p.AfterSeq, "after-seq", 0, "start after this journal entry (next_after_seq of the previous page)")
	fs.IntVar(&p.Limit, "limit", 0, "lines per page (the server's default when 0)")
	all := fs.Bool("all", false, "read every page")
	pos, ok := e.parse(fs, args, 1, "an account ID")
	if !ok {
		return e.code
	}
	st, err := e.client.Statement(e.ctx, pos[0], p)
	if err != nil {
		return e.fail(err)
	}
	for *all && st.HasMore {
		p.AfterSeq = st.NextAfterSeq
		next, err := e.client.Statement(e.ctx, pos[0], p)
		if err != nil {
			return e.fail(err)
		}
		st.Lines = append(st.Lines, next.Lines...)
		st.HasMore, st.NextAfterSeq = next.HasMore, next.NextAfterSeq
	}
	if st.Lines == nil {
		st.Lines = []ledgerd.StatementLine{}
	}
	code := e.show(st, func(w *tabwriter.Writer) {
		fmt.Fprintln(w, "SEQ\tTIME\tKIND\tTRANSFER\tDIRECTION\tPOSTED CHANGE\tPENDING CHANGE\tPOSTED\tPENDING\tAVAILABLE")
		for _, l := range st.Lines {
			fmt.Fprintf(w, "%d\t%s\t%s\t%s\t%s\t%d\t%d\t%d\t%d\t%d\n", l.Seq, timeStr(l.Time), l.Kind, l.TransferID, l.Direction,
				l.PostedChange, l.PendingChange, l.Balance.Posted, l.Balance.Pending, l.Balance.Available)
		}
	})
	if st.HasMore {
		e.more("after-seq", u(st.NextAfterSeq))
	}
	return code
}

func (e *env) showAccount(a *ledgerd.Account) int {
	return e.show(a, func(w *tabwriter.Writer) {
		status := a.Status
		if a.StatusReason != "" {
			status += " (" + a.StatusReason + ")"
		}
		var flags []string
		if a.NonNegative {
			flags = append(flags, "non-negative")
		}
		if a.NonPositive {
			flags = append(flags, "non-positive")
		}
		if a.Exchange {
			flags = append(flags, "exchange")
		}
		rows := [][2]string{
			row("id", a.ID),
			row("currency", fmt.Sprintf("%s (exponent %d)", a.Currency, a.Exponent)),
			row("normal balance", string(a.NormalBalance)),
		}
		// The chart of accounts, shown only for accounts placed in it.
		if a.Type != "" {
			rows = append(rows, row("type", string(a.Type)))
		}
		if a.Code != "" {
			rows = append(rows, row("code", a.Code))
		}
		if a.Parent != "" {
			rows = append(rows, row("parent", a.Parent))
		}
		rows = append(rows,
			row("status", status),
			row("flags", orDash(strings.Join(flags, ", "))),
			row("posted", i(a.Balance.Posted)),
			row("pending", i(a.Balance.Pending)),
			row("available", i(a.Balance.Available)),
			row("debits posted / pending", i(a.Balance.DebitsPosted)+" / "+i(a.Balance.DebitsPending)),
			row("credits posted / pending", i(a.Balance.CreditsPosted)+" / "+i(a.Balance.CreditsPending)),
		)
		if a.Rollup != nil {
			rows = append(rows,
				row("children", strconv.Itoa(a.Children)),
				row("roll-up posted / pending / available", i(a.Rollup.Posted)+" / "+i(a.Rollup.Pending)+" / "+i(a.Rollup.Available)),
			)
		}
		rows = append(rows,
			row("overdraft limit", limit(a.Limits.Overdraft)),
			row("credit limit", limit(a.Limits.Credit)),
			row("metadata", meta(a.Metadata)),
			row("created", timeStr(a.CreatedAt)),
			row("version", u(a.Version)),
			row("as of seq", u(a.AsOfSeq)),
		)
		if a.EffectiveAt != nil {
			rows = append(rows, row("effective at", timePtr(a.EffectiveAt)))
		}
		kvTable(w, rows...)
	})
}

func accountRows(w *tabwriter.Writer, as []ledgerd.Account) {
	fmt.Fprintln(w, "ID\tCURRENCY\tNORMAL\tSTATUS\tPOSTED\tPENDING\tAVAILABLE\tMETADATA")
	for _, a := range as {
		fmt.Fprintf(w, "%s\t%s\t%s\t%s\t%d\t%d\t%d\t%s\n", a.ID, a.Currency, a.NormalBalance, a.Status,
			a.Balance.Posted, a.Balance.Pending, a.Balance.Available, meta(a.Metadata))
	}
}

func limit(v *int64) string {
	if v == nil {
		return "unlimited"
	}
	return i(*v)
}

func u(v uint64) string { return strconv.FormatUint(v, 10) }
func i(v int64) string  { return strconv.FormatInt(v, 10) }
