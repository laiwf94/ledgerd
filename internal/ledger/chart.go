package ledger

// The chart of accounts. An account may name a type (asset, liability,
// equity, revenue or expense), a code that no other account has, and a
// parent: an account in the same currency, opened before it. Parents make a
// tree at most MaxAccountDepth levels deep, and every account in a tree,
// that is one with a parent or a child, keeps a roll-up balance: the four
// totals of the account and all its descendants together.
//
// Roll-ups are maintained incrementally where totals change, in txn.post:
// a line that moves an account in a tree moves the roll-up of the account
// and of each of its ancestors by the same amounts. A roll-up obeys the
// rule every balance does, each side's posted plus pending within an int64,
// so a posting that would push an ancestor's roll-up past it is refused
// with CodeOverflow. Accounts outside any tree pay nothing for this: post
// checks one field and moves on.
//
// An account's type, code and parent never change, so the tree only grows:
// a new account becomes a leaf, and its parent, if it had no child before,
// starts its roll-up from its own totals. Snapshots store each roll-up, and
// loading one checks it against the totals of the account's subtree.

import (
	"slices"
	"strconv"
)

// AccountType is the accounting class of an account.
type AccountType string

// Account types.
const (
	TypeAsset     AccountType = "asset"
	TypeLiability AccountType = "liability"
	TypeEquity    AccountType = "equity"
	TypeRevenue   AccountType = "revenue"
	TypeExpense   AccountType = "expense"
)

// Chart limits.
const (
	// MaxAccountDepth is how many levels a tree of accounts may have: a
	// root and up to MaxAccountDepth-1 generations below it. Each posting
	// to a leaf updates that many roll-ups at most.
	MaxAccountDepth = 8
	// MaxAccountCode is the longest account code.
	MaxAccountCode = 32
)

func (t AccountType) valid() bool {
	switch t {
	case TypeAsset, TypeLiability, TypeEquity, TypeRevenue, TypeExpense:
		return true
	}
	return false
}

// normal is the side an account of the type usually grows on: assets and
// expenses are debit accounts, the rest credit accounts. A contra account
// (accumulated depreciation, say) gives its normal balance explicitly.
func (t AccountType) normal() Direction {
	if t == TypeAsset || t == TypeExpense {
		return Debit
	}
	return Credit
}

// ValidAccountCode reports whether s can be an account code: 1 to
// MaxAccountCode letters, digits and _ . : -, starting with a letter or digit.
func ValidAccountCode(s string) bool { return len(s) <= MaxAccountCode && ValidID(s) }

// inTree reports whether the account keeps a roll-up.
func (a *account) inTree() bool { return a.Parent != "" || a.kids > 0 }

// rollup returns the account's roll-up totals: its own when it is outside
// any tree.
func (a *account) rollup() Balance {
	if a.inTree() {
		return a.roll
	}
	return a.bal
}

// placeAccount checks where a new account goes in the chart and fills in
// what it inherits: the type of its parent and the normal balance of its
// type. It changes nothing in the txn; adoptChild does once the account is
// accepted.
func (t *txn) placeAccount(s *AccountSpec, a *Account) (parent *account, err *Error) {
	if s.Code != "" {
		if id, taken := t.codeOwner(s.Code); taken {
			return nil, errf(CodeAlreadyExists, "account code %s is taken by account %s", s.Code, id)
		}
	}
	if s.Parent != "" {
		p, ok := t.account(s.Parent)
		if !ok {
			return nil, errf(CodeNotFound, "parent account %s does not exist", s.Parent)
		}
		if p.status() == StatusClosed {
			return nil, errf(CodeAccountClosed, "parent account %s is closed", s.Parent)
		}
		if p.Currency != a.Currency {
			return nil, errf(CodeCurrencyMismatch, "parent account %s holds %s, not %s", p.ID, p.Currency, a.Currency)
		}
		// The parent's level: 1 for a root. Walking up costs at most
		// MaxAccountDepth lookups, so the depth is not stored.
		level := 1
		for up := p.Parent; up != ""; level++ {
			anc, ok := t.account(up)
			if !ok {
				return nil, errf(CodeInvalidState, "account %s names parent %s, which does not exist", p.ID, up)
			}
			up = anc.Parent
		}
		if level >= MaxAccountDepth {
			return nil, errf(CodeInvalid, "parent account %s is %d levels deep; a chart of accounts has at most %d", p.ID, level, MaxAccountDepth)
		}
		switch {
		case a.Type == "":
			a.Type = p.Type
		case p.Type != "" && a.Type != p.Type:
			return nil, errf(CodeInvalid, "account type %s differs from its parent %s, which is %s", a.Type, p.ID, p.Type)
		}
		parent = p
	}
	if a.NormalBalance == "" {
		if a.Type == "" {
			return nil, errf(CodeInvalid, "normal_balance must be debit or credit, or give a type to imply it")
		}
		a.NormalBalance = a.Type.normal()
	}
	return parent, nil
}

// adoptChild records a new child of p, which the txn has copied. A parent
// that had no child before starts its roll-up from its own totals.
func (t *txn) adoptChild(p *account) {
	if !p.inTree() {
		p.roll = p.bal
	}
	p.kids++
}

// codeOwner returns the account that has code, if any, committed or new in
// the txn.
func (t *txn) codeOwner(code string) (string, bool) {
	if id, ok := t.codes[code]; ok {
		return id, true
	}
	id, ok := t.st.codes[code]
	return id, ok
}

// rollStage is a roll-up post is about to change: the account's txn copy and
// its new totals.
type rollStage struct {
	a    *account
	roll Balance
}

// stageRollups adds the roll-up changes a line on a makes, for a and each of
// its ancestors, to t.rolls. A roll-up two lines of one entry both reach is
// staged once and moved by both. Nothing is changed until applyRollups.
func (t *txn) stageRollups(a *account, ln Line) *Error {
	for cur := a; ; {
		k := slices.IndexFunc(t.rolls, func(r rollStage) bool { return r.a == cur })
		if k < 0 {
			t.rolls = append(t.rolls, rollStage{a: cur, roll: cur.roll})
			k = len(t.rolls) - 1
		}
		at := ln
		at.Account = cur.ID
		nr, err := t.rolls[k].roll.with(at)
		if err != nil {
			if cur != a {
				err = errf(err.Code, "account %s: the roll-up of its ancestor %s: %s total would leave the range of an int64", a.ID, cur.ID, ln.Direction)
			}
			return err
		}
		t.rolls[k].roll = nr
		if cur.Parent == "" {
			return nil
		}
		p, ok := t.account(cur.Parent)
		if !ok {
			return errf(CodeInvalidState, "account %s names parent %s, which does not exist", cur.ID, cur.Parent)
		}
		cur = p
	}
}

// applyRollups writes the staged roll-ups into the txn's account copies.
func (t *txn) applyRollups() {
	for _, r := range t.rolls {
		r.a.roll = r.roll
	}
	clear(t.rolls)
	t.rolls = t.rolls[:0]
}

// rollupAt returns the roll-up of a, which has children, as of journal entry
// asOf: the sum of the balances its subtree had then. The ledger's read lock
// is held. The totals fit: each was checked when the roll-up was kept.
func (s *state) rollupAt(a *account, asOf uint64) Balance {
	var sum Balance
	stack := []*account{a}
	for len(stack) > 0 {
		n := len(stack) - 1
		c := stack[n]
		stack = stack[:n]
		_, b := c.hist.search(asOf)
		sum.DebitsPosted += b.DebitsPosted
		sum.CreditsPosted += b.CreditsPosted
		sum.DebitsPending += b.DebitsPending
		sum.CreditsPending += b.CreditsPending
		for _, id := range s.kids[c.ID] {
			stack = append(stack, s.accounts[id])
		}
	}
	return sum
}

// treeProblem checks the chart of a loaded state, whose accounts addAccount
// has filed in the code and children indexes: every parent exists in the
// same currency and of the same type, depths stay within MaxAccountDepth,
// codes are unique, and each roll-up read (rolls, by account) equals the
// totals of the account's subtree. It sets each account's child count and
// roll-up, and returns "" when all is well.
func (s *state) treeProblem(rolls map[string]Balance) string {
	coded := 0
	for _, id := range s.order {
		a := s.accounts[id]
		if a.Code != "" {
			coded++
			if s.codes[a.Code] != a.ID {
				return "accounts " + s.codes[a.Code] + " and " + a.ID + " share code " + a.Code
			}
		}
		if a.Parent == "" {
			continue
		}
		p, ok := s.accounts[a.Parent]
		switch {
		case !ok:
			return "account " + a.ID + " names parent " + a.Parent + ", which does not exist"
		case p.Currency != a.Currency:
			return "account " + a.ID + " is not in its parent's currency"
		case p.Type != "" && a.Type != p.Type:
			return "account " + a.ID + " is not of its parent's type"
		}
		p.kids++
	}
	if coded != len(s.codes) {
		return "the code index does not match the accounts"
	}
	// Depths, walking down from the roots; an account never reached is on
	// a cycle.
	type node struct {
		a     *account
		depth int
	}
	depth := make(map[string]int, len(rolls))
	reached := 0
	stack := make([]node, 0, 64)
	for _, id := range s.order {
		if a := s.accounts[id]; a.Parent == "" {
			stack = append(stack, node{a, 0})
		}
	}
	for len(stack) > 0 {
		n := stack[len(stack)-1]
		stack = stack[:len(stack)-1]
		reached++
		for _, id := range s.kids[n.a.ID] {
			if n.depth+1 >= MaxAccountDepth {
				return "account " + id + " is more than " + strconv.Itoa(MaxAccountDepth) + " levels deep"
			}
			depth[id] = n.depth + 1
			stack = append(stack, node{s.accounts[id], n.depth + 1})
		}
	}
	if reached != len(s.order) {
		return "the parents of some accounts form a cycle"
	}
	// Roll-ups: each account's subtree totals, children before parents.
	sums := make(map[string]Balance, len(rolls))
	byDepth := make([]string, 0, len(rolls))
	for _, id := range s.order {
		a := s.accounts[id]
		_, has := rolls[id]
		if !a.inTree() {
			if has {
				return "account " + id + " is in no tree but has a roll-up"
			}
			continue
		}
		byDepth = append(byDepth, id)
	}
	slices.SortStableFunc(byDepth, func(x, y string) int { return depth[y] - depth[x] })
	for _, id := range byDepth {
		a := s.accounts[id]
		sum, ok := addBalances(sums[id], a.bal)
		if !ok {
			return "the subtree of account " + id + " overflows its totals"
		}
		if r, has := rolls[id]; !has || r != sum {
			return "the roll-up of account " + id + " is not the total of its subtree"
		}
		a.roll = sum
		if a.Parent != "" {
			ps, ok := addBalances(sums[a.Parent], sum)
			if !ok {
				return "the subtree of account " + a.Parent + " overflows its totals"
			}
			sums[a.Parent] = ps
		}
	}
	return ""
}

// addBalances adds two sets of totals, reporting false when a total, or a
// side's posted plus pending, would leave the range of an int64 or go below
// zero.
func addBalances(x, y Balance) (Balance, bool) {
	z := x
	for _, ln := range [2]Line{{Direction: Debit, Posted: y.DebitsPosted, Pending: y.DebitsPending}, {Direction: Credit, Posted: y.CreditsPosted, Pending: y.CreditsPending}} {
		var err *Error
		if z, err = z.with(ln); err != nil {
			return x, false
		}
	}
	return z, true
}
