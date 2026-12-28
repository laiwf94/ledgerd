package main

import (
	"io"
	"strings"
	"testing"

	ledgerd "github.com/laiwf94/ledgerd/client/go"
)

// history is a small run built by hand: what the clients recorded and what
// a correct server would hold for it.
type history struct {
	ops       []*Op
	transfers []ledgerd.Transfer
}

func move(id, from, to string, amount int64, outcome, tr string) *Op {
	return &Op{ID: id, Kind: kindMove, From: from, To: to, Amount: amount, Outcome: outcome, Transfer: tr, Attempts: 1}
}

func xfer(id, op, state, from, to string, amount, posted int64) ledgerd.Transfer {
	return ledgerd.Transfer{ID: id, State: state, Currency: currency, Metadata: map[string]string{metaOp: op}, Postings: []ledgerd.Posting{
		{Account: from, Direction: ledgerd.Debit, Amount: amount, Posted: posted},
		{Account: to, Direction: ledgerd.Credit, Amount: amount, Posted: posted},
	}}
}

// good is a history with every kind and outcome a correct server allows.
func good() history {
	h := history{}
	// An acknowledged move, reversed.
	h.ops = append(h.ops, move("c0-0", "a", "b", 100, outcomeAcked, "t0"))
	h.ops = append(h.ops, &Op{ID: "c0-1", Kind: kindReverse, From: "a", To: "b", Amount: 100, Parent: "c0-0", Outcome: outcomeAcked, Transfer: "t1"})
	t0 := xfer("t0", "c0-0", "posted", "a", "b", 100, 100)
	t0.Postings[0].Reversed, t0.Postings[1].Reversed = 100, 100
	t0.Reversals = []string{"t1"}
	t1 := xfer("t1", "c0-1", "posted", "b", "a", 100, 100)
	t1.Postings[0], t1.Postings[1] = t1.Postings[1], t1.Postings[0] // a reversal keeps the original order
	t1.Reverses = "t0"
	h.transfers = append(h.transfers, t0, t1)
	// A hold posted, a hold voided, a hold left open.
	h.ops = append(h.ops,
		&Op{ID: "c0-2", Kind: kindHold, From: "b", To: "c", Amount: 50, Outcome: outcomeAcked, Transfer: "t2"},
		&Op{ID: "c0-3", Kind: kindPost, From: "b", To: "c", Amount: 50, Parent: "c0-2", Outcome: outcomeAcked, Transfer: "t2"},
		&Op{ID: "c1-0", Kind: kindHold, From: "c", To: "a", Amount: 7, Outcome: outcomeAcked, Transfer: "t3"},
		&Op{ID: "c1-1", Kind: kindVoid, From: "c", To: "a", Amount: 7, Parent: "c1-0", Outcome: outcomeAcked, Transfer: "t3"},
		&Op{ID: "c1-2", Kind: kindHold, From: "a", To: "c", Amount: 9, Outcome: outcomeAcked, Transfer: "t4"},
	)
	h.transfers = append(h.transfers,
		xfer("t2", "c0-2", "posted", "b", "c", 50, 50),
		xfer("t3", "c1-0", "voided", "c", "a", 7, 0),
		xfer("t4", "c1-2", "pending", "a", "c", 9, 0),
	)
	// Unknown operations: one applied, one not, a post that may or may not
	// have happened.
	h.ops = append(h.ops,
		move("c1-3", "a", "b", 3, outcomeUnknown, ""),
		move("c1-4", "b", "a", 4, outcomeUnknown, ""),
		&Op{ID: "c1-5", Kind: kindHold, From: "c", To: "b", Amount: 11, Outcome: outcomeAcked, Transfer: "t6"},
		&Op{ID: "c1-6", Kind: kindPost, From: "c", To: "b", Amount: 11, Parent: "c1-5", Outcome: outcomeUnknown},
	)
	h.transfers = append(h.transfers,
		xfer("t5", "c1-3", "posted", "a", "b", 3, 3),
		xfer("t6", "c1-5", "pending", "c", "b", 11, 0),
	)
	return h
}

// run checks h against accounts whose balances are the sum of h's
// transfers, unless edit changes them.
func (h history) run(edit func(map[string]*ledgerd.Balance), inv *ledgerd.Invariants) Result {
	totals := map[string]*ledgerd.Balance{"a": {}, "b": {}, "c": {}}
	for _, t := range h.transfers {
		for _, p := range t.Postings {
			b := totals[p.Account]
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
	}
	if edit != nil {
		edit(totals)
	}
	var accounts []ledgerd.Account
	for _, id := range []string{"a", "b", "c"} {
		if b := totals[id]; b != nil {
			accounts = append(accounts, ledgerd.Account{ID: id, Balance: *b})
		}
	}
	if inv == nil {
		inv = &ledgerd.Invariants{OK: true, Stats: ledgerd.Stats{Transfers: uint64(len(h.transfers))}}
	}
	c := newChecker(h.ops)
	for _, t := range h.transfers {
		c.add(t)
	}
	return c.finish([]string{"a", "b", "c"}, accounts, inv)
}

func TestCheckGoodHistory(t *testing.T) {
	r := good().run(nil, nil)
	if !r.OK || len(r.Violations) != 0 {
		t.Fatalf("a correct history failed: %v", r.Violations)
	}
	if r.Ops != 11 || r.Outcomes[outcomeAcked] != 8 || r.Outcomes[outcomeUnknown] != 3 || r.UnknownIn != 1 || r.Transfers != 7 {
		t.Fatalf("counts: %+v", r)
	}
	if r.Kinds[kindMove] != 3 || r.Kinds[kindHold] != 4 || r.Kinds[kindPost] != 2 || r.Kinds[kindVoid] != 1 || r.Kinds[kindReverse] != 1 {
		t.Fatalf("kinds: %v", r.Kinds)
	}
}

// Each case breaks a correct history the way a faulty server would, and
// the check must name it.
func TestCheckFindsFaults(t *testing.T) {
	drop := func(h *history, id string) {
		for i, tr := range h.transfers {
			if tr.ID == id {
				h.transfers = append(h.transfers[:i], h.transfers[i+1:]...)
				return
			}
		}
		panic(id)
	}
	find := func(h *history, id string) *ledgerd.Transfer {
		for i := range h.transfers {
			if h.transfers[i].ID == id {
				return &h.transfers[i]
			}
		}
		panic(id)
	}
	cases := []struct {
		name   string
		break_ func(h *history)
		edit   func(map[string]*ledgerd.Balance)
		inv    *ledgerd.Invariants
		want   string
	}{
		{name: "lost acknowledged move", want: "move c0-0 was acknowledged as transfer t0 but the ledger does not have it",
			break_: func(h *history) {
				drop(h, "t0")
				drop(h, "t1")
			}},
		{name: "doubled acknowledged move", want: "move c0-0 (acked) is in the ledger 2 times: [t0 t9]",
			break_: func(h *history) {
				dup := xfer("t9", "c0-0", "posted", "a", "b", 100, 100)
				h.transfers = append(h.transfers, dup)
			}},
		{name: "doubled unknown move", want: "move c1-3 (unknown) is in the ledger 2 times",
			break_: func(h *history) { h.transfers = append(h.transfers, xfer("t9", "c1-3", "posted", "a", "b", 3, 3)) }},
		{name: "refused yet applied", want: "move c1-4 was refused but the ledger has it as transfer t9",
			break_: func(h *history) {
				h.ops[8].Outcome, h.ops[8].Err = outcomeRefused, "boom"
				h.transfers = append(h.transfers, xfer("t9", "c1-4", "posted", "b", "a", 4, 4))
			}},
		{name: "refusal", want: "move c1-4 was refused: account_not_found",
			break_: func(h *history) { h.ops[8].Outcome, h.ops[8].Err = outcomeRefused, "account_not_found" }},
		{name: "other transfer ID", want: "hold c1-2 was acknowledged as transfer t4 but the ledger has it as t4b",
			break_: func(h *history) { find(h, "t4").ID = "t4b" }},
		{name: "phantom transfer", want: "transfer t9 was made by no operation the clients issued",
			break_: func(h *history) { h.transfers = append(h.transfers, xfer("t9", "c9-9", "posted", "a", "b", 1, 1)) }},
		{name: "transfer of a post", want: "transfer t9 was made by no operation the clients issued",
			break_: func(h *history) { h.transfers = append(h.transfers, xfer("t9", "c0-3", "posted", "a", "b", 1, 1)) }},
		{name: "wrong amount", want: "move c1-3: transfer t5 is EUR",
			break_: func(h *history) { *find(h, "t5") = xfer("t5", "c1-3", "posted", "a", "b", 30, 30) }},
		{name: "wrong direction", want: "move c1-3: transfer t5 is EUR",
			break_: func(h *history) { *find(h, "t5") = xfer("t5", "c1-3", "posted", "b", "a", 3, 3) }},
		{name: "wrong currency", want: "move c1-3: transfer t5 is USD",
			break_: func(h *history) { find(h, "t5").Currency = "USD" }},
		{name: "post lost", want: "hold c0-2: transfer t2 is pending, want [posted]",
			break_: func(h *history) { *find(h, "t2") = xfer("t2", "c0-2", "pending", "b", "c", 50, 0) }},
		{name: "void lost", want: "hold c1-0: transfer t3 is pending, want [voided]",
			break_: func(h *history) { *find(h, "t3") = xfer("t3", "c1-0", "pending", "c", "a", 7, 0) }},
		{name: "hold posted unasked", want: "hold c1-2: transfer t4 is posted, want [pending]",
			break_: func(h *history) { *find(h, "t4") = xfer("t4", "c1-2", "posted", "a", "c", 9, 9) }},
		{name: "unknown post voided instead", want: "hold c1-5: transfer t6 is voided, want [pending posted]",
			break_: func(h *history) { *find(h, "t6") = xfer("t6", "c1-5", "voided", "c", "b", 11, 0) }},
		{name: "half posted", want: "hold c0-2: transfer t2 posting on b has posted 25 reversed 0, want 50 and 0",
			break_: func(h *history) { find(h, "t2").Postings[0].Posted = 25 }},
		{name: "reversal not recorded", want: "move c0-0: transfer t0 posting on a has posted 100 reversed 0, want 100 and 100",
			break_: func(h *history) { find(h, "t0").Postings[0].Reversed = 0 }},
		{name: "reversal of something else", want: `reverse c0-1: transfer t1 reverses "t5", not the move's transfer t0`,
			break_: func(h *history) { find(h, "t1").Reverses = "t5" }},
		{name: "balance off", want: "account b: balance debits 151/0 credits 103/11 (posted/pending), but its transfers add up to debits 150/0 credits 103/11",
			edit: func(m map[string]*ledgerd.Balance) { m["b"].DebitsPosted++ }},
		{name: "account missing", want: "account c is missing",
			edit: func(m map[string]*ledgerd.Balance) { delete(m, "c") }},
		{name: "invariant broken", want: "server invariant: entry 4 does not balance",
			inv: &ledgerd.Invariants{OK: false, Violations: []string{"entry 4 does not balance"}}},
		{name: "invariant check failed silently", want: "failed without naming a violation",
			inv: &ledgerd.Invariants{OK: false}},
		{name: "transfer count", want: "the server counts 8 transfers but lists 7",
			inv: &ledgerd.Invariants{OK: true, Stats: ledgerd.Stats{Transfers: 8}}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			h := good()
			if tc.break_ != nil {
				tc.break_(&h)
			}
			r := h.run(tc.edit, tc.inv)
			if r.OK {
				t.Fatal("the check passed")
			}
			for _, v := range r.Violations {
				if strings.Contains(v, tc.want) {
					return
				}
			}
			t.Fatalf("no violation says %q:\n%s", tc.want, strings.Join(r.Violations, "\n"))
		})
	}
}

func TestCheckUnlistedAccountAndNoInvariants(t *testing.T) {
	h := good()
	h.transfers = append(h.transfers, ledgerd.Transfer{ID: "t9", State: "posted", Currency: currency, Postings: []ledgerd.Posting{
		{Account: "zz", Direction: ledgerd.Debit, Amount: 1, Posted: 1}, {Account: "a", Direction: ledgerd.Credit, Amount: 1, Posted: 1},
	}})
	c := newChecker(h.ops)
	for _, tr := range h.transfers {
		c.add(tr)
	}
	r := c.finish([]string{"a"}, nil, nil)
	joined := strings.Join(r.Violations, "\n")
	for _, want := range []string{"transfers post to account zz, which the server does not list", "account a is missing",
		"invariant check could not be read", "transfer t9 was made by no operation"} {
		if !strings.Contains(joined, want) {
			t.Errorf("no violation says %q:\n%s", want, joined)
		}
	}
}

func TestFinal(t *testing.T) {
	cases := []struct {
		err  error
		want bool
	}{
		{&ledgerd.Error{Status: 404, Code: "not_found"}, true},
		{&ledgerd.Error{Status: 422, Code: "insufficient_funds"}, true},
		{&ledgerd.Error{Status: 409, Code: "invalid_state"}, true},
		{&ledgerd.Error{Status: 409, Code: "idempotency_in_progress"}, false},
		{&ledgerd.Error{Status: 429, Code: "rate_limited"}, false},
		{&ledgerd.Error{Status: 408}, false},
		{&ledgerd.Error{Status: 503}, false},
		{&ledgerd.Error{Status: 500}, false},
		{io.ErrUnexpectedEOF, false},
	}
	for _, tc := range cases {
		if got := final(tc.err); got != tc.want {
			t.Errorf("final(%v) = %v, want %v", tc.err, got, tc.want)
		}
	}
}
