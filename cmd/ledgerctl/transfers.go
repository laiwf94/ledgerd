package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"strconv"
	"strings"
	"text/tabwriter"
	"time"

	ledgerd "github.com/laiwf94/ledgerd/client/go"
)

var transferCommands = map[string]func(*env, []string) int{
	"create":   cmdTransferCreate,
	"batch":    cmdTransferBatch,
	"list":     cmdTransferList,
	"get":      cmdTransferGet,
	"post":     cmdTransferPost,
	"void":     cmdTransferVoid,
	"increase": cmdTransferIncrease,
	"extend":   cmdTransferExtend,
	"reverse":  cmdTransferReverse,
}

// parsePosting reads account:debit|credit:amount[:currency].
func parsePosting(s string) (ledgerd.PostingRequest, error) {
	parts := strings.Split(s, ":")
	if len(parts) < 3 || len(parts) > 4 || parts[0] == "" {
		return ledgerd.PostingRequest{}, fmt.Errorf("-posting %q: want account:debit|credit:amount[:currency]", s)
	}
	d := ledgerd.Direction(parts[1])
	if d != ledgerd.Debit && d != ledgerd.Credit {
		return ledgerd.PostingRequest{}, fmt.Errorf("-posting %q: direction must be debit or credit", s)
	}
	n, err := strconv.ParseInt(parts[2], 10, 64)
	if err != nil || n <= 0 {
		return ledgerd.PostingRequest{}, fmt.Errorf("-posting %q: amount must be a positive integer in minor units", s)
	}
	p := ledgerd.PostingRequest{Account: parts[0], Direction: d, Amount: n}
	if len(parts) == 4 {
		p.Currency = parts[3]
	}
	return p, nil
}

// decodeStrict decodes JSON and refuses fields the request type lacks, so
// a misspelt field is an error rather than silently left out.
func decodeStrict(b []byte, v any) error {
	dec := json.NewDecoder(bytes.NewReader(b))
	dec.DisallowUnknownFields()
	if err := dec.Decode(v); err != nil {
		return err
	}
	if dec.More() {
		return errors.New("more than one JSON value")
	}
	return nil
}

func cmdTransferCreate(e *env, args []string) int {
	fs := e.flags("transfers create")
	tf := addTransferFlags(fs, "POST /v1/transfers body")
	key := fs.String("key", "", "idempotency key")
	if _, ok := e.parse(fs, args, 0, ""); !ok {
		return e.code
	}
	req, code, ok := tf.request(e, "transfers create")
	if !ok {
		return code
	}
	t, err := e.client.CreateTransfer(e.ctx, req, keyOpt(*key)...)
	if err != nil {
		return e.fail(err)
	}
	return e.showTransfer(t)
}

// transferFlags are the flags that describe a new transfer, for transfers
// create and schedules create.
type transferFlags struct {
	req      ledgerd.TransferRequest
	md       kv
	postings list
	file     *string
	from, to *string
	amount   *int64
	hold     *time.Duration
	dating   *datingFlags
}

func addTransferFlags(fs *flag.FlagSet, fileWhat string) *transferFlags {
	tf := &transferFlags{md: kv{}}
	tf.file = fs.String("file", "", "the transfer as JSON ("+fileWhat+"), - for standard input")
	tf.from = fs.String("from", "", "the account debited")
	tf.to = fs.String("to", "", "the account credited")
	tf.amount = fs.Int64("amount", 0, "the amount moved from -from to -to, in minor units")
	fs.Var(&tf.postings, "posting", "a posting account:debit|credit:amount[:currency] (repeatable)")
	fs.StringVar(&tf.req.Currency, "currency", "", "the transfer's currency")
	fs.BoolVar(&tf.req.Pending, "pending", false, "reserve the amounts (a hold) instead of posting them")
	tf.hold = fs.Duration("hold-timeout", 0, "how long a pending transfer is held before it expires (whole seconds)")
	fs.StringVar(&tf.req.Reference, "reference", "", "a reference, such as an invoice number")
	fs.Var(tf.md, "meta", "metadata key=value (repeatable)")
	fs.BoolVar(&tf.req.BalanceDebit, "balance-debit", false, "move at most what the debited account has available")
	fs.BoolVar(&tf.req.BalanceCredit, "balance-credit", false, "move at most what the credited account can take")
	tf.dating = addDatingFlags(fs, "the transfer")
	return tf
}

// request builds the transfer the flags describe, or reports a usage
// error and returns its exit code and false. cmd names the command in the messages.
func (tf *transferFlags) request(e *env, cmd string) (ledgerd.TransferRequest, int, bool) {
	req := tf.req
	simple := *tf.from != "" || *tf.to != "" || *tf.amount != 0
	ways := 0
	for _, b := range []bool{*tf.file != "", simple, len(tf.postings) > 0} {
		if b {
			ways++
		}
	}
	if ways != 1 {
		return req, e.usageError("%s needs exactly one of -from/-to/-amount, -posting or -file", cmd), false
	}
	switch {
	case *tf.file != "":
		b, err := e.readInput(*tf.file)
		if err != nil {
			return req, e.usageError("-file: %v", err), false
		}
		var fromFile ledgerd.TransferRequest
		if err := decodeStrict(b, &fromFile); err != nil {
			return req, e.usageError("-file %s: %v", *tf.file, err), false
		}
		// Flags given with -file override the file's fields.
		if req.Currency != "" {
			fromFile.Currency = req.Currency
		}
		fromFile.Pending = fromFile.Pending || req.Pending
		fromFile.BalanceDebit = fromFile.BalanceDebit || req.BalanceDebit
		fromFile.BalanceCredit = fromFile.BalanceCredit || req.BalanceCredit
		if req.Reference != "" {
			fromFile.Reference = req.Reference
		}
		req = fromFile
	case simple:
		if *tf.from == "" || *tf.to == "" || *tf.amount <= 0 {
			return req, e.usageError("%s needs -from, -to and a positive -amount together", cmd), false
		}
		req.Postings = []ledgerd.PostingRequest{{Account: *tf.from, Direction: ledgerd.Debit, Amount: *tf.amount},
			{Account: *tf.to, Direction: ledgerd.Credit, Amount: *tf.amount}}
	default:
		for _, s := range tf.postings {
			p, err := parsePosting(s)
			if err != nil {
				return req, e.usageError("%v", err), false
			}
			req.Postings = append(req.Postings, p)
		}
	}
	if *tf.hold != 0 {
		if *tf.hold < time.Second || *tf.hold%time.Second != 0 {
			return req, e.usageError("-hold-timeout %s: want whole seconds", *tf.hold), false
		}
		req.TimeoutSeconds = int64(*tf.hold / time.Second)
	}
	if len(tf.md) > 0 {
		if req.Metadata == nil {
			req.Metadata = map[string]string{}
		}
		for k, v := range tf.md {
			req.Metadata[k] = v
		}
	}
	tf.dating.apply(&req.Dating)
	if req.Currency == "" {
		return req, e.usageError("%s needs -currency (or currency in -file)", cmd), false
	}
	return req, exitOK, true
}

func cmdTransferBatch(e *env, args []string) int {
	fs := e.flags("transfers batch")
	file := fs.String("file", "", `the transfers as a JSON array, or {"transfers": [...]}; - for standard input`)
	key := fs.String("key", "", "idempotency key")
	if _, ok := e.parse(fs, args, 0, ""); !ok {
		return e.code
	}
	if *file == "" {
		return e.usageError("transfers batch needs -file")
	}
	b, err := e.readInput(*file)
	if err != nil {
		return e.usageError("-file: %v", err)
	}
	var ts []ledgerd.TransferRequest
	if trimmed := bytes.TrimSpace(b); len(trimmed) > 0 && trimmed[0] == '{' {
		var wrapped struct {
			Transfers []ledgerd.TransferRequest `json:"transfers"`
		}
		err = decodeStrict(b, &wrapped)
		ts = wrapped.Transfers
	} else {
		err = decodeStrict(b, &ts)
	}
	if err != nil {
		return e.usageError("-file %s: %v", *file, err)
	}
	if len(ts) == 0 {
		return e.usageError("-file %s holds no transfers", *file)
	}
	items, err := e.client.CreateTransferBatch(e.ctx, ts, keyOpt(*key)...)
	var ae *ledgerd.Error
	if err != nil && !(errors.As(err, &ae) && len(ae.Results) > 0) {
		return e.fail(err)
	}
	if err != nil {
		items = ae.Results
	}
	type batchOut struct {
		Results []ledgerd.BatchItem `json:"results"`
		Error   *ledgerd.Error      `json:"error,omitempty"`
	}
	code := e.show(batchOut{items, ae}, func(w *tabwriter.Writer) {
		fmt.Fprintln(w, "ITEM\tSTATUS\tTRANSFER\tSTATE\tERROR")
		for n, it := range items {
			id, state, msg := "-", "-", "-"
			if it.Transfer != nil {
				id, state = it.Transfer.ID, it.Transfer.State
			}
			if it.Error != nil {
				msg = it.Error.Code + ": " + it.Error.Message
			}
			fmt.Fprintf(w, "%d\t%s\t%s\t%s\t%s\n", n, it.Status, id, state, msg)
		}
	})
	if err != nil {
		fmt.Fprintln(e.stderr, "ledgerctl: the batch was refused; no transfer of it was made:", strings.TrimPrefix(err.Error(), "ledgerd: "))
		return exitRefused
	}
	return code
}

func cmdTransferList(e *env, args []string) int {
	fs := e.flags("transfers list")
	var p ledgerd.ListTransfersParams
	md := kv{}
	fs.StringVar(&p.Account, "account", "", "only transfers with a posting on this account")
	fs.StringVar(&p.State, "state", "", "only transfers in this state (pending, posted, voided, expired)")
	fs.StringVar(&p.Currency, "currency", "", "only transfers in this currency")
	fs.StringVar(&p.Reference, "reference", "", "only transfers with this reference")
	fs.Var(md, "meta", "only transfers with metadata key=value (repeatable)")
	desc := fs.Bool("desc", false, "newest first")
	fs.IntVar(&p.Limit, "limit", 0, "transfers per page (the server's default when 0)")
	fs.StringVar(&p.Cursor, "cursor", "", "the next_cursor of the previous page")
	all := fs.Bool("all", false, "read every page")
	if _, ok := e.parse(fs, args, 0, ""); !ok {
		return e.code
	}
	if *desc {
		p.Order = "desc"
	}
	if len(md) > 0 {
		p.Metadata = md
	}
	var page *ledgerd.TransferPage
	if *all {
		page = &ledgerd.TransferPage{Transfers: []ledgerd.Transfer{}}
		var info ledgerd.ResponseInfo
		for t, err := range e.client.AllTransfers(e.ctx, p, ledgerd.WithResponseInfo(&info)) {
			if err != nil {
				return e.fail(err)
			}
			page.Transfers = append(page.Transfers, t)
		}
		page.AsOfSeq = info.LedgerSeq
	} else {
		var err error
		if page, err = e.client.ListTransfers(e.ctx, p); err != nil {
			return e.fail(err)
		}
	}
	code := e.show(page, func(w *tabwriter.Writer) {
		fmt.Fprintln(w, "ID\tSTATE\tCURRENCY\tAMOUNT\tPOSTINGS\tREFERENCE\tCREATED")
		for _, t := range page.Transfers {
			fmt.Fprintf(w, "%s\t%s\t%s\t%d\t%s\t%s\t%s\n", t.ID, t.State, t.Currency, debits(t), postingSummary(t),
				orDash(t.Reference), timeStr(t.CreatedAt))
		}
	})
	e.more("cursor", page.NextCursor)
	return code
}

func cmdTransferGet(e *env, args []string) int {
	fs := e.flags("transfers get")
	pos, ok := e.parse(fs, args, 1, "a transfer ID")
	if !ok {
		return e.code
	}
	t, err := e.client.GetTransfer(e.ctx, pos[0])
	if err != nil {
		return e.fail(err)
	}
	return e.showTransfer(t)
}

// amountFlags are -amount and -part, which say how much of a transfer an
// operation takes: all of a two-posting transfer, or per posting.
type amountFlags struct {
	amount *int64
	parts  kv
}

func addAmountFlags(fs *flag.FlagSet, what string) amountFlags {
	a := amountFlags{parts: kv{}}
	a.amount = fs.Int64("amount", 0, what+" of a two-posting transfer, in minor units")
	fs.Var(a.parts, "part", what+" on one posting's account: account=amount (repeatable)")
	return a
}

// read returns the amounts given, nil when neither flag was.
func (a amountFlags) read() (*ledgerd.Amounts, error) {
	if *a.amount != 0 && len(a.parts) > 0 {
		return nil, errors.New("give -amount or -part, not both")
	}
	if *a.amount < 0 {
		return nil, errors.New("-amount must be positive")
	}
	if *a.amount > 0 {
		return &ledgerd.Amounts{Amount: *a.amount}, nil
	}
	if len(a.parts) == 0 {
		return nil, nil
	}
	am := &ledgerd.Amounts{}
	for _, acct := range sortedKeys(a.parts) {
		n, err := strconv.ParseInt(a.parts[acct], 10, 64)
		if err != nil || n <= 0 {
			return nil, fmt.Errorf("-part %s=%s: amount must be a positive integer in minor units", acct, a.parts[acct])
		}
		am.Postings = append(am.Postings, ledgerd.PartialAmount{Account: acct, Amount: n})
	}
	return am, nil
}

func cmdTransferPost(e *env, args []string) int {
	fs := e.flags("transfers post")
	am := addAmountFlags(fs, "the amount to post (the rest is released)")
	key := fs.String("key", "", "idempotency key")
	pos, ok := e.parse(fs, args, 1, "a transfer ID")
	if !ok {
		return e.code
	}
	amounts, err := am.read()
	if err != nil {
		return e.usageError("transfers post: %v", err)
	}
	t, err := e.client.PostTransfer(e.ctx, pos[0], amounts, keyOpt(*key)...)
	if err != nil {
		return e.fail(err)
	}
	return e.showTransfer(t)
}

func cmdTransferVoid(e *env, args []string) int {
	fs := e.flags("transfers void")
	key := fs.String("key", "", "idempotency key")
	pos, ok := e.parse(fs, args, 1, "a transfer ID")
	if !ok {
		return e.code
	}
	t, err := e.client.VoidTransfer(e.ctx, pos[0], keyOpt(*key)...)
	if err != nil {
		return e.fail(err)
	}
	return e.showTransfer(t)
}

func cmdTransferIncrease(e *env, args []string) int {
	fs := e.flags("transfers increase")
	am := addAmountFlags(fs, "how much more to reserve")
	key := fs.String("key", "", "idempotency key")
	pos, ok := e.parse(fs, args, 1, "a transfer ID")
	if !ok {
		return e.code
	}
	amounts, err := am.read()
	if err == nil && amounts == nil {
		err = errors.New("give -amount or -part")
	}
	if err != nil {
		return e.usageError("transfers increase: %v", err)
	}
	t, err := e.client.IncreaseTransfer(e.ctx, pos[0], *amounts, keyOpt(*key)...)
	if err != nil {
		return e.fail(err)
	}
	return e.showTransfer(t)
}

func cmdTransferExtend(e *env, args []string) int {
	fs := e.flags("transfers extend")
	secs := fs.Int64("seconds", 0, "the new timeout, in seconds from now")
	key := fs.String("key", "", "idempotency key")
	pos, ok := e.parse(fs, args, 1, "a transfer ID")
	if !ok {
		return e.code
	}
	if *secs <= 0 {
		return e.usageError("transfers extend needs a positive -seconds")
	}
	t, err := e.client.ExtendTransfer(e.ctx, pos[0], *secs, keyOpt(*key)...)
	if err != nil {
		return e.fail(err)
	}
	return e.showTransfer(t)
}

func cmdTransferReverse(e *env, args []string) int {
	fs := e.flags("transfers reverse")
	am := addAmountFlags(fs, "the amount to send back")
	reference := fs.String("reference", "", "the reversal's reference")
	md := kv{}
	fs.Var(md, "meta", "the reversal's metadata key=value (repeatable)")
	dating := addDatingFlags(fs, "the reversal")
	key := fs.String("key", "", "idempotency key")
	pos, ok := e.parse(fs, args, 1, "a transfer ID")
	if !ok {
		return e.code
	}
	amounts, err := am.read()
	if err != nil {
		return e.usageError("transfers reverse: %v", err)
	}
	var rev *ledgerd.ReverseRequest
	if amounts != nil || *reference != "" || len(md) > 0 || dating.set() {
		rev = &ledgerd.ReverseRequest{Reference: *reference}
		if amounts != nil {
			rev.Amount, rev.Postings = amounts.Amount, amounts.Postings
		}
		if len(md) > 0 {
			rev.Metadata = md
		}
		dating.apply(&rev.Dating)
	}
	t, err := e.client.ReverseTransfer(e.ctx, pos[0], rev, keyOpt(*key)...)
	if err != nil {
		return e.fail(err)
	}
	return e.showTransfer(t)
}

func (e *env) showTransfer(t *ledgerd.Transfer) int {
	return e.show(t, func(w *tabwriter.Writer) {
		rows := [][2]string{row("id", t.ID), row("state", t.State), row("currency", t.Currency),
			row("reference", orDash(t.Reference)), row("metadata", meta(t.Metadata)), row("created", timeStr(t.CreatedAt))}
		if t.ExpiresAt != nil {
			rows = append(rows, row("expires", timePtr(t.ExpiresAt)))
		}
		if t.Reverses != "" {
			rows = append(rows, row("reverses", t.Reverses))
		}
		if len(t.Reversals) > 0 {
			rows = append(rows, row("reversals", strings.Join(t.Reversals, ", ")))
		}
		if b := t.Balancing; b != nil {
			rows = append(rows, row("balancing", fmt.Sprintf("asked %d, moved %d", b.RequestedAmount, b.Amount)))
		}
		if fx := t.FX; fx != nil {
			rows = append(rows, row("fx", fmt.Sprintf("%s/%s at %s (%s, %s)", fx.Base, fx.Quote, fx.Rate, fx.Source, timeStr(fx.QuotedAt))))
		}
		rows = append(rows, datesRows(t.Dates)...)
		entries := make([]string, len(t.Entries))
		for n, en := range t.Entries {
			entries[n] = fmt.Sprintf("%d %s", en.Seq, en.Kind)
		}
		rows = append(rows, row("entries", orDash(strings.Join(entries, ", "))))
		kvTable(w, rows...)
		fmt.Fprintln(w)
		fmt.Fprintln(w, "ACCOUNT\tDIRECTION\tCURRENCY\tAMOUNT\tPOSTED\tREVERSED")
		for _, p := range t.Postings {
			cur := p.Currency
			if cur == "" {
				cur = t.Currency
			}
			fmt.Fprintf(w, "%s\t%s\t%s\t%d\t%d\t%d\n", p.Account, p.Direction, cur, p.Amount, p.Posted, p.Reversed)
		}
	})
}

// debits is the total of a transfer's debit postings: what it moves.
func debits(t ledgerd.Transfer) int64 {
	var n int64
	for _, p := range t.Postings {
		if p.Direction == ledgerd.Debit && (p.Currency == "" || p.Currency == t.Currency) {
			n += p.Amount
		}
	}
	return n
}

// postingSummary is "from -> to" for a two-posting transfer, else the
// number of postings.
func postingSummary(t ledgerd.Transfer) string {
	if len(t.Postings) == 2 {
		d, c := t.Postings[0], t.Postings[1]
		if d.Direction == ledgerd.Credit {
			d, c = c, d
		}
		if d.Direction == ledgerd.Debit && c.Direction == ledgerd.Credit {
			return d.Account + " -> " + c.Account
		}
	}
	return strconv.Itoa(len(t.Postings)) + " postings"
}
