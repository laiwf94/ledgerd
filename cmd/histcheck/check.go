package main

import (
	"fmt"
	"sort"

	ledgerd "github.com/laiwf94/ledgerd/client/go"
)

// Operation kinds. Move, hold and reverse each create a transfer that
// carries the operation's ID in its metadata; post and void change the
// state of the hold they settle.
const (
	kindMove    = "move"
	kindHold    = "hold"
	kindPost    = "post"
	kindVoid    = "void"
	kindReverse = "reverse"
)

// Outcomes of an operation, as the client saw them.
const (
	// acked: the server answered with success, so the operation must be in
	// the ledger exactly once.
	outcomeAcked = "acked"
	// refused: the server answered with an error that is final. The
	// workload only issues requests that should succeed, so a refusal is a
	// violation in itself, and the operation must not be in the ledger.
	outcomeRefused = "refused"
	// unknown: no answer, and the client gave up (or ran out of time). The
	// operation may be in the ledger, but at most once.
	outcomeUnknown = "unknown"
)

// metaOp is the metadata key carrying the ID of the operation that created
// a transfer.
const metaOp = "hc_op"

// currency is the currency of every account and transfer.
const currency = "EUR"

// Op is one operation a client issued and what came of it.
type Op struct {
	ID     string `json:"id"`
	Client int    `json:"client"`
	Kind   string `json:"kind"`
	From   string `json:"from"`
	To     string `json:"to"`
	Amount int64  `json:"amount"`
	// Parent is the ID of the hold a post or void settles, or of the move
	// a reverse sends back.
	Parent   string `json:"parent,omitempty"`
	Outcome  string `json:"outcome"`
	Transfer string `json:"transfer,omitempty"` // the transfer ID in the answer
	Replayed bool   `json:"replayed,omitempty"` // the answer was a stored result
	Attempts int    `json:"attempts"`
	Err      string `json:"error,omitempty"` // the last error
}

// creates reports whether the operation makes a transfer of its own.
func (o *Op) creates() bool {
	return o.Kind == kindMove || o.Kind == kindHold || o.Kind == kindReverse
}

// seen is the part of a transfer the check needs.
type seen struct {
	id       string
	state    string
	currency string
	reverses string
	postings []ledgerd.Posting
}

// checker compares the history the clients recorded with what the server
// holds. Transfers are fed to it one at a time, so a long run never needs
// every transfer in memory at once.
type checker struct {
	ops      map[string]*Op
	order    []*Op
	settle   map[string]*Op // hold op ID -> its post or void
	reversal map[string]*Op // move op ID -> its reverse
	byOp     map[string][]*seen
	phantoms []string
	totals   map[string]*ledgerd.Balance
	listed   int
}

func newChecker(ops []*Op) *checker {
	c := &checker{
		ops:      make(map[string]*Op, len(ops)),
		order:    ops,
		settle:   map[string]*Op{},
		reversal: map[string]*Op{},
		byOp:     make(map[string][]*seen, len(ops)),
		totals:   map[string]*ledgerd.Balance{},
	}
	for _, o := range ops {
		c.ops[o.ID] = o
		switch o.Kind {
		case kindPost, kindVoid:
			c.settle[o.Parent] = o
		case kindReverse:
			c.reversal[o.Parent] = o
		}
	}
	return c
}

// add takes one transfer the server listed.
func (c *checker) add(t ledgerd.Transfer) {
	c.listed++
	s := &seen{id: t.ID, state: t.State, currency: t.Currency, reverses: t.Reverses, postings: t.Postings}
	for _, p := range t.Postings {
		b := c.totals[p.Account]
		if b == nil {
			b = &ledgerd.Balance{}
			c.totals[p.Account] = b
		}
		switch {
		case t.State == "pending" && p.Direction == ledgerd.Debit:
			b.DebitsPending += p.Amount
		case t.State == "pending":
			b.CreditsPending += p.Amount
		case t.State == "posted" && p.Direction == ledgerd.Debit:
			b.DebitsPosted += p.Posted
		case t.State == "posted":
			b.CreditsPosted += p.Posted
		}
	}
	id := t.Metadata[metaOp]
	if o := c.ops[id]; o == nil || !o.creates() {
		c.phantoms = append(c.phantoms, t.ID)
		return
	}
	c.byOp[id] = append(c.byOp[id], s)
}

// Result is the verdict of a run.
type Result struct {
	OK         bool           `json:"ok"`
	Ops        int            `json:"ops"`
	Outcomes   map[string]int `json:"outcomes"`
	Kinds      map[string]int `json:"kinds"`
	Replayed   int            `json:"replayed"`   // acknowledged answers that were stored results
	Retried    int            `json:"retried"`    // operations that took more than one attempt
	UnknownIn  int            `json:"unknown_in"` // unknown operations the server holds
	Transfers  int            `json:"transfers"`  // transfers the server listed
	Accounts   int            `json:"accounts"`
	Violations []string       `json:"violations"`
}

// finish checks everything and returns the verdict. accounts are the
// accounts the server lists, want the IDs the run created, and inv the
// server's invariant check (nil when it could not be read).
func (c *checker) finish(want []string, accounts []ledgerd.Account, inv *ledgerd.Invariants) Result {
	r := Result{Outcomes: map[string]int{}, Kinds: map[string]int{}, Transfers: c.listed, Accounts: len(accounts), Violations: []string{}}
	bad := func(format string, args ...any) { r.Violations = append(r.Violations, fmt.Sprintf(format, args...)) }

	for _, o := range c.order {
		r.Ops++
		r.Outcomes[o.Outcome]++
		r.Kinds[o.Kind]++
		if o.Replayed {
			r.Replayed++
		}
		if o.Attempts > 1 {
			r.Retried++
		}
		if o.Outcome == outcomeRefused {
			bad("%s %s was refused: %s", o.Kind, o.ID, o.Err)
		}
		if !o.creates() {
			continue
		}
		found := c.byOp[o.ID]
		switch {
		case len(found) > 1:
			ids := make([]string, len(found))
			for i, s := range found {
				ids[i] = s.id
			}
			bad("%s %s (%s) is in the ledger %d times: %v", o.Kind, o.ID, o.Outcome, len(found), ids)
		case o.Outcome == outcomeAcked && len(found) == 0:
			bad("%s %s was acknowledged as transfer %s but the ledger does not have it", o.Kind, o.ID, o.Transfer)
		case o.Outcome == outcomeRefused && len(found) == 1:
			bad("%s %s was refused but the ledger has it as transfer %s", o.Kind, o.ID, found[0].id)
		}
		if len(found) != 1 {
			continue
		}
		s := found[0]
		if o.Outcome == outcomeUnknown {
			r.UnknownIn++
		}
		if o.Outcome == outcomeAcked && s.id != o.Transfer {
			bad("%s %s was acknowledged as transfer %s but the ledger has it as %s", o.Kind, o.ID, o.Transfer, s.id)
		}
		c.checkTransfer(o, s, bad)
	}
	for _, id := range c.phantoms {
		bad("transfer %s was made by no operation the clients issued", id)
	}

	// Balances: each account's four totals must be the sum of the
	// transfers listed, and every account the run made must be there.
	have := map[string]bool{}
	for _, a := range accounts {
		have[a.ID] = true
		got, want := a.Balance, ledgerd.Balance{}
		if b := c.totals[a.ID]; b != nil {
			want = *b
		}
		if got.DebitsPosted != want.DebitsPosted || got.CreditsPosted != want.CreditsPosted ||
			got.DebitsPending != want.DebitsPending || got.CreditsPending != want.CreditsPending {
			bad("account %s: balance debits %d/%d credits %d/%d (posted/pending), but its transfers add up to debits %d/%d credits %d/%d",
				a.ID, got.DebitsPosted, got.DebitsPending, got.CreditsPosted, got.CreditsPending,
				want.DebitsPosted, want.DebitsPending, want.CreditsPosted, want.CreditsPending)
		}
	}
	for _, id := range want {
		if !have[id] {
			bad("account %s is missing", id)
		}
	}
	extra := []string{}
	for id := range c.totals {
		if !have[id] {
			extra = append(extra, id)
		}
	}
	sort.Strings(extra)
	for _, id := range extra {
		bad("transfers post to account %s, which the server does not list", id)
	}

	switch {
	case inv == nil:
		bad("the server's invariant check could not be read")
	case !inv.OK:
		for _, v := range inv.Violations {
			bad("server invariant: %s", v)
		}
		if len(inv.Violations) == 0 {
			bad("the server's invariant check failed without naming a violation")
		}
	case inv.Stats.Transfers != uint64(c.listed):
		bad("the server counts %d transfers but lists %d", inv.Stats.Transfers, c.listed)
	}
	r.OK = len(r.Violations) == 0
	return r
}

// checkTransfer checks that the transfer an operation made has the shape
// and state its history calls for.
func (c *checker) checkTransfer(o *Op, s *seen, bad func(string, ...any)) {
	from, to := o.From, o.To
	if o.Kind == kindReverse {
		from, to = o.To, o.From
		if p := c.ops[o.Parent]; p != nil && p.Transfer != "" && s.reverses != p.Transfer {
			bad("reverse %s: transfer %s reverses %q, not the move's transfer %s", o.ID, s.id, s.reverses, p.Transfer)
		}
	}
	// A reversal keeps the order of the postings it sends back, so the
	// shape is compared without regard to order.
	debit, credit := 0, 0
	for _, p := range s.postings {
		switch {
		case p.Account == from && p.Direction == ledgerd.Debit && p.Amount == o.Amount:
			debit++
		case p.Account == to && p.Direction == ledgerd.Credit && p.Amount == o.Amount:
			credit++
		}
	}
	if s.currency != currency || len(s.postings) != 2 || debit != 1 || credit != 1 {
		bad("%s %s: transfer %s is %s %+v, want %d %s from %s to %s", o.Kind, o.ID, s.id, s.currency, s.postings, o.Amount, currency, from, to)
		return
	}

	// The states the transfer may be in, and how much of it is posted.
	allowed := []string{"posted"}
	if o.Kind == kindHold {
		allowed = []string{"pending"}
		if st := c.settle[o.ID]; st != nil {
			final := "posted"
			if st.Kind == kindVoid {
				final = "voided"
			}
			switch st.Outcome {
			case outcomeAcked:
				allowed = []string{final}
			case outcomeUnknown:
				allowed = []string{"pending", final}
			}
		}
	}
	ok := false
	for _, a := range allowed {
		ok = ok || s.state == a
	}
	if !ok {
		bad("%s %s: transfer %s is %s, want %v", o.Kind, o.ID, s.id, s.state, allowed)
		return
	}
	var posted int64
	if s.state == "posted" {
		posted = o.Amount
	}
	// A move's postings record what was sent back by its reversal.
	var reversed int64
	if o.Kind == kindMove {
		if rv := c.reversal[o.ID]; rv != nil && len(c.byOp[rv.ID]) == 1 {
			reversed = o.Amount
		}
	}
	for _, p := range s.postings {
		if p.Posted != posted || p.Reversed != reversed {
			bad("%s %s: transfer %s posting on %s has posted %d reversed %d, want %d and %d",
				o.Kind, o.ID, s.id, p.Account, p.Posted, p.Reversed, posted, reversed)
		}
	}
}
