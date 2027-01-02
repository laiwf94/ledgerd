package ledger

import (
	"context"
	"math"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/laiwf94/ledgerd/internal/wal"
)

// chartAcct opens an account in the chart: normal is left out when "", so
// the type or the parent implies it.
func chartAcct(id string, typ AccountType, code, parent string, normal Direction) Command {
	return Command{CreateAccount: &AccountSpec{ID: id, Currency: "USD", NormalBalance: normal, Type: typ, Code: code, Parent: parent}}
}

// openChart opens a small chart of accounts and a funding account outside
// it:
//
//	assets 1000 (asset)            revenue 4000 (revenue)
//	├── cash 1100                  └── sales 4100
//	│   ├── checking 1110
//	│   └── savings 1120
//	└── receivables 1200
func openChart(e *env) {
	e.t.Helper()
	e.do(chartAcct("assets", TypeAsset, "1000", "", ""))
	e.do(chartAcct("cash", "", "1100", "assets", ""))
	e.do(chartAcct("checking", "", "1110", "cash", ""))
	e.do(chartAcct("savings", "", "1120", "cash", ""))
	e.do(chartAcct("receivables", "", "1200", "assets", ""))
	e.do(chartAcct("revenue", TypeRevenue, "4000", "", ""))
	e.do(chartAcct("sales", "", "4100", "revenue", ""))
	e.do(openAcct("owner", "USD", Credit))
}

// wantRollup checks an account's roll-up posted and pending balances and
// its child count; a leaf has no roll-up.
func wantRollup(t testing.TB, a AccountState, children int, posted, pending int64) {
	t.Helper()
	if a.Children != children {
		t.Fatalf("%s: %d children, want %d", a.ID, a.Children, children)
	}
	if children == 0 {
		if a.Rollup != nil {
			t.Fatalf("%s: a leaf with roll-up %+v", a.ID, *a.Rollup)
		}
		return
	}
	if a.Rollup == nil || a.Rollup.Posted != posted || a.Rollup.Pending != pending {
		t.Fatalf("%s: roll-up %+v, want posted %d pending %d", a.ID, a.Rollup, posted, pending)
	}
}

func TestChartCommandsAreValidated(t *testing.T) {
	for name, s := range map[string]*AccountSpec{
		"no normal, type or parent": {ID: "a", Currency: "USD"},
		"bad type":                  {ID: "a", Currency: "USD", Type: "income"},
		"bad code":                  {ID: "a", Currency: "USD", Type: TypeAsset, Code: "10 00"},
		"long code":                 {ID: "a", Currency: "USD", Type: TypeAsset, Code: strings.Repeat("1", MaxAccountCode+1)},
		"code starts with a dash":   {ID: "a", Currency: "USD", Type: TypeAsset, Code: "-1"},
		"bad parent":                {ID: "a", Currency: "USD", Type: TypeAsset, Parent: "x y"},
		"own parent":                {ID: "a", Currency: "USD", Type: TypeAsset, Parent: "a"},
		"bad normal":                {ID: "a", Currency: "USD", Type: TypeAsset, NormalBalance: "up"},
	} {
		if err := (&Command{CreateAccount: s}).Validate(); err == nil || err.Code != CodeInvalid {
			t.Errorf("%s: %v", name, err)
		}
	}
	for _, s := range []*AccountSpec{
		{ID: "a", Currency: "USD", Type: TypeExpense},
		{ID: "a", Currency: "USD", Parent: "b"},
		{ID: "a", Currency: "USD", NormalBalance: Credit, Type: TypeAsset, Code: strings.Repeat("9", MaxAccountCode)},
	} {
		if err := (&Command{CreateAccount: s}).Validate(); err != nil {
			t.Errorf("%+v refused: %v", s, err)
		}
	}
}

// A type implies the normal balance, a child takes its parent's type, and
// codes, parents, currencies, types and depth are checked against the
// ledger, refusing without a trace.
func TestChartPlacement(t *testing.T) {
	e := newEnv(t, false)
	openChart(e)
	for id, want := range map[string]struct {
		typ    AccountType
		normal Direction
	}{"assets": {TypeAsset, Debit}, "checking": {TypeAsset, Debit}, "revenue": {TypeRevenue, Credit}, "sales": {TypeRevenue, Credit}} {
		if a := e.account(id); a.Type != want.typ || a.NormalBalance != want.normal {
			t.Fatalf("%s: type %q normal %q, want %q %q", id, a.Type, a.NormalBalance, want.typ, want.normal)
		}
	}
	for typ, normal := range map[AccountType]Direction{TypeLiability: Credit, TypeEquity: Credit, TypeExpense: Debit} {
		if a := e.do(chartAcct("t-"+string(typ), typ, "", "", "")).Account; a.NormalBalance != normal {
			t.Fatalf("%s: normal %s", typ, a.NormalBalance)
		}
	}
	// A contra account gives its normal balance: accumulated depreciation
	// is an asset account that grows on the credit side.
	if a := e.do(chartAcct("depreciation", "", "1900", "assets", Credit)).Account; a.Type != TypeAsset || a.NormalBalance != Credit {
		t.Fatalf("contra account: %+v", a.Account)
	}
	if a := e.account("assets"); a.Children != 3 {
		t.Fatalf("assets has %d children", a.Children)
	}

	before := fingerprint(t, e.l)
	e.fail(chartAcct("dup", "", "1100", "assets", ""), CodeAlreadyExists)
	e.fail(chartAcct("orphan", "", "", "nowhere", ""), CodeNotFound)
	e.fail(chartAcct("wrongtype", TypeExpense, "", "assets", ""), CodeInvalid)
	e.fail(Command{CreateAccount: &AccountSpec{ID: "eur", Currency: "EUR", Parent: "assets"}}, CodeCurrencyMismatch)
	// A parent without a type gives none to imply a normal balance from.
	e.fail(chartAcct("untyped", "", "", "owner", ""), CodeInvalid)
	if after := fingerprint(t, e.l); after != before {
		t.Fatalf("refused commands changed the ledger:\n%s\n%s", before, after)
	}
	e.do(closeCmd("receivables", "written off"))
	e.fail(chartAcct("late", "", "", "receivables", ""), CodeAccountClosed)

	// Eight levels: assets is level 1, so seven more fit below it.
	parent := "assets"
	for level := 2; level <= MaxAccountDepth; level++ {
		id := "deep" + string(rune('0'+level))
		e.do(chartAcct(id, "", "", parent, ""))
		parent = id
	}
	if err := e.fail(chartAcct("too-deep", "", "", parent, ""), CodeInvalid); !strings.Contains(err.Message, "levels deep") {
		t.Fatalf("depth message %q", err.Message)
	}
	// A code is unique within one group commit too.
	cmds := []Command{chartAcct("x1", TypeExpense, "7000", "", ""), chartAcct("x2", TypeExpense, "7000", "", "")}
	errs := doAll(e.l, cmds)
	if (errs[0] == nil) == (errs[1] == nil) {
		t.Fatalf("both or neither of two accounts with one code opened: %v", errs)
	}
	e.invariants()
}

// doAll runs commands concurrently, so they may share group commits.
func doAll(l *Ledger, cmds []Command) []error {
	errs := make([]error, len(cmds))
	done := make(chan int)
	for i := range cmds {
		go func() {
			_, errs[i] = l.Do(context.Background(), cmds[i], nil)
			done <- i
		}()
	}
	for range cmds {
		<-done
	}
	return errs
}

// Roll-ups follow every kind of entry on any account below, pending ones
// too, and an account that gets its first child starts from its own totals.
func TestRollupsFollowEntries(t *testing.T) {
	e := newEnv(t, true)
	openChart(e)
	e.do(move(dr("checking", 500), cr("owner", 500)))
	e.do(move(dr("savings", 200), cr("owner", 200)))
	e.do(move(dr("receivables", 300), cr("sales", 300)))
	// Money moving inside a subtree leaves its roll-up alone.
	e.do(move(dr("savings", 50), cr("checking", 50)))
	wantRollup(t, e.account("cash"), 2, 700, 0)
	wantRollup(t, e.account("assets"), 2, 1000, 0)
	wantRollup(t, e.account("revenue"), 1, 300, 0)
	wantRollup(t, e.account("checking"), 0, 0, 0)

	// Holds: pending amounts roll up, and posting, voiding or expiring
	// them moves the roll-ups with the balances.
	h := e.do(hold(60, dr("checking", 40), cr("owner", 40))).Transfer.ID
	wantRollup(t, e.account("assets"), 2, 1000, 40)
	e.do(postCmd(h, 30))
	wantRollup(t, e.account("assets"), 2, 1030, 0)
	h2 := e.do(hold(60, dr("owner", 25), cr("savings", 25))).Transfer.ID
	wantRollup(t, e.account("cash"), 2, 730, -25)
	e.do(voidCmd(h2))
	e.do(hold(1, dr("receivables", 9), cr("sales", 9)))
	wantRollup(t, e.account("revenue"), 1, 300, 9)
	e.clock.Advance(2e9)
	if n, err := e.l.ExpireDue(context.Background()); err != nil || n != 1 {
		t.Fatalf("expired %d, %v", n, err)
	}
	wantRollup(t, e.account("revenue"), 1, 300, 0)
	r := e.do(move(dr("sales", 100), cr("receivables", 100))).Transfer.ID
	e.do(reverseCmd(r, 0))
	wantRollup(t, e.account("assets"), 2, 1030, 0)

	// Posting to a parent itself counts in its roll-up, and a leaf with a
	// balance that gets its first child starts its roll-up from it.
	e.do(move(dr("assets", 5), cr("owner", 5)))
	wantRollup(t, e.account("assets"), 2, 1035, 0)
	e.do(chartAcct("petty", "", "", "checking", ""))
	wantRollup(t, e.account("checking"), 1, e.account("checking").Balance.Posted, 0)
	e.do(move(dr("petty", 7), cr("owner", 7)))
	wantRollup(t, e.account("checking"), 1, 500+30-50+7, 0)
	wantRollup(t, e.account("assets"), 2, 1042, 0)
	e.invariants()

	// Restarting from the snapshot and from the log alone gives the same
	// roll-ups.
	want := e.account("assets")
	e.restart()
	if got := e.account("assets"); *got.Rollup != *want.Rollup || got.Children != want.Children {
		t.Fatalf("after restart: %+v, want %+v", got.Rollup, want.Rollup)
	}
	e.l.Close()
	fromLog := openAt(t, copyDir(t, e.dir, false), e.clock, nil)
	e.open()
	sameState(t, "replayed from the log", e.l, fromLog)
	e.invariants()
}

// The roll-up as of an earlier entry sums the balances the subtree had
// then.
func TestRollupAsOf(t *testing.T) {
	e := newEnv(t, false)
	openChart(e)
	s1 := e.do(move(dr("checking", 10), cr("owner", 10))).Transfer.Entries[0].Seq
	e.do(move(dr("savings", 20), cr("owner", 20)))
	e.do(hold(60, dr("checking", 4), cr("owner", 4)))
	head := e.account("cash")
	for _, c := range []struct {
		seq             uint64
		posted, pending int64
	}{{s1, 10, 0}, {s1 + 1, 30, 0}, {s1 + 2, 30, 4}, {head.AsOfSeq, 30, 4}} {
		a, err := e.l.Account("cash", c.seq)
		if err != nil {
			t.Fatal(err)
		}
		wantRollup(t, a, 2, c.posted, c.pending)
	}
	if a, _ := e.l.Account("assets", s1); a.Rollup.Posted != 10 {
		t.Fatalf("assets as of %d: %+v", s1, a.Rollup)
	}
}

// A posting that would carry an ancestor's roll-up past the range of an
// int64 is refused and changes nothing, in a batch as well.
func TestRollupOverflowIsRefused(t *testing.T) {
	e := newEnv(t, false)
	openChart(e)
	e.do(move(dr("checking", math.MaxInt64), cr("owner", math.MaxInt64)))
	before := fingerprint(t, e.l)
	err := e.fail(move(dr("savings", 1), cr("owner", 1)), CodeOverflow)
	if !strings.Contains(err.Message, "cash") {
		t.Fatalf("message %q", err.Message)
	}
	// The batch's first transfer is fine on its own, the second overflows:
	// neither may leave a trace on any roll-up.
	e.fail(batchCmd(move(dr("receivables", 3), cr("sales", 3)), move(dr("savings", 1), cr("owner", 1))), CodeOverflow)
	if after := fingerprint(t, e.l); after != before {
		t.Fatalf("refused commands changed the ledger:\n%s\n%s", before, after)
	}
	// Credits still fit beside the full debit side.
	e.do(batchCmd(move(dr("sales", 3), cr("receivables", 3)), move(dr("owner", 1), cr("checking", 1))))
	wantRollup(t, e.account("assets"), 2, math.MaxInt64-1-3, 0)
	e.invariants()
}

// Listings select by type, parent and code; parent and code walk only their
// matches and page like any listing.
func TestListAccountsByChart(t *testing.T) {
	e := newEnv(t, false)
	openChart(e)
	ids := func(f AccountFilter, after string, limit int) ([]string, string) {
		t.Helper()
		p, err := e.l.ListAccounts(f, after, limit)
		if err != nil {
			t.Fatal(err)
		}
		var out []string
		for _, a := range p.Accounts {
			out = append(out, a.ID)
		}
		return out, p.Next
	}
	for _, c := range []struct {
		f    AccountFilter
		want []string
	}{
		{AccountFilter{Type: TypeAsset}, []string{"assets", "cash", "checking", "receivables", "savings"}},
		{AccountFilter{Type: TypeRevenue}, []string{"revenue", "sales"}},
		{AccountFilter{Parent: "assets"}, []string{"cash", "receivables"}},
		{AccountFilter{Parent: "cash", Prefix: "s"}, []string{"savings"}},
		{AccountFilter{Parent: "checking"}, nil},
		{AccountFilter{Code: "4100"}, []string{"sales"}},
		{AccountFilter{Code: "4100", Type: TypeAsset}, nil},
		{AccountFilter{Code: "9999"}, nil},
	} {
		if got, next := ids(c.f, "", 10); !slices.Equal(got, c.want) || next != "" {
			t.Errorf("%+v: %v next %q, want %v", c.f, got, next, c.want)
		}
	}
	got, next := ids(AccountFilter{Parent: "cash"}, "", 1)
	if !slices.Equal(got, []string{"checking"}) || next != "checking" {
		t.Fatalf("first page %v %q", got, next)
	}
	if got, next = ids(AccountFilter{Parent: "cash"}, next, 1); !slices.Equal(got, []string{"savings"}) || next != "" {
		t.Fatalf("second page %v %q", got, next)
	}
	for _, f := range []AccountFilter{{Type: "income"}, {Parent: "a b"}, {Code: "1 0"}} {
		if _, err := e.l.ListAccounts(f, "", 10); err == nil {
			t.Errorf("%+v accepted", f)
		}
	}
}

// Snapshots keep the chart; one whose roll-ups, parents or codes disagree
// with its accounts is refused.
func TestChartSnapshots(t *testing.T) {
	e := newEnv(t, true)
	openChart(e)
	e.do(move(dr("checking", 70), cr("sales", 70)))
	e.l.Close()
	nums := snapshotFiles(t, e.dir)
	path := filepath.Join(e.dir, snapName(nums[0]))
	s, st, err := readSnapshot(wal.OSFS{}, path)
	if err != nil {
		t.Fatal(err)
	}
	if a := st.accounts["cash"]; a.roll.DebitsPosted != 70 || a.kids != 2 || st.codes["1110"] != "checking" {
		t.Fatalf("loaded cash %+v kids %d", a.roll, a.kids)
	}
	e.open()
	for name, spoil := range map[string]func(s *snapshot){
		"roll-up":        func(s *snapshot) { find(s, "assets").roll.DebitsPosted++ },
		"leaf roll-up":   func(s *snapshot) { find(s, "checking").roll.CreditsPosted = 1 },
		"missing parent": func(s *snapshot) { find(s, "sales").Parent = "nowhere" },
		"cycle": func(s *snapshot) {
			find(s, "assets").Parent = "checking"
			find(s, "assets").inTree = true
		},
		"duplicate code":  func(s *snapshot) { find(s, "savings").Code = "1110" },
		"type":            func(s *snapshot) { find(s, "sales").Type = TypeExpense },
		"roll-up outside": func(s *snapshot) { a := find(s, "owner"); a.inTree, a.roll = true, Balance{} },
	} {
		e.l.mu.Lock()
		s2 := e.l.capture(1, e.clock.Now())
		e.l.mu.Unlock()
		spoil(s2)
		dir := t.TempDir()
		if _, err := writeSnapshot(wal.OSFS{}, dir, s2); err != nil {
			t.Fatal(err)
		}
		if _, _, err := readSnapshot(wal.OSFS{}, filepath.Join(dir, snapName(1))); err == nil || !strings.Contains(err.Error(), "chart of accounts") {
			t.Errorf("%s: %v", name, err)
		}
	}
	_ = s
}

// A keyed command that returned an account with children answers a retry
// with the same account, roll-up included, after a restart that loads the
// key from a snapshot (#104).
func TestKeyedAccountResultKeepsRollupAcrossSnapshots(t *testing.T) {
	e := newEnv(t, true)
	openChart(e)
	e.do(move(dr("checking", 70), cr("sales", 70)))
	v := int64(500)
	c := Command{SetLimit: &LimitSpec{AccountID: "cash", Kind: LimitOverdraft, Amount: &v}}
	o := newOp("limit-cash", c)
	keyed := func() Outcome {
		t.Helper()
		out, err := e.l.Do(context.Background(), o.command(), &Idem{Key: o.key, Hash: o.hash})
		if err != nil {
			t.Fatal(err)
		}
		return out
	}
	first := keyed()
	wantRollup(t, *first.Account, 2, 70, 0)
	e.restart() // Close takes a snapshot, which holds the key
	again := keyed()
	if !again.Replayed {
		t.Fatal("the retry ran again")
	}
	if got, want := accountState(again.Account), accountState(first.Account); got != want {
		t.Fatalf("after a restart the retry answered\n%s\nnot\n%s", got, want)
	}
	wantRollup(t, *again.Account, 2, 70, 0)
}

func find(s *snapshot, id string) *snapAccount {
	for i := range s.accounts {
		if s.accounts[i].ID == id {
			return &s.accounts[i]
		}
	}
	panic("no account " + id)
}

// The invariant checker recomputes every roll-up from the subtree.
func TestAuditChecksRollups(t *testing.T) {
	e := newEnv(t, false)
	openChart(e)
	e.do(move(dr("checking", 70), cr("sales", 70)))
	e.invariants()
	e.l.mu.Lock()
	e.l.st.accounts["cash"].roll.DebitsPosted = 69
	e.l.mu.Unlock()
	// Both cash and its parent disagree with their subtrees now.
	if v := e.l.CheckInvariants(); len(v) != 2 || !strings.Contains(v[0], "roll-up") || !strings.Contains(v[1], "roll-up") {
		t.Fatalf("violations %v", v)
	}
	e.l.mu.Lock()
	e.l.st.accounts["cash"].roll.DebitsPosted = 70
	e.l.st.accounts["revenue"].kids = 2
	e.l.mu.Unlock()
	if v := e.l.CheckInvariants(); len(v) != 1 || !strings.Contains(v[0], "children") {
		t.Fatalf("violations %v", v)
	}
}

// BenchmarkRollupPost measures a transfer from a leaf at the given depth of
// the chart of accounts (0: an account in no tree) to an account in none,
// in memory, one command at a time.
func BenchmarkRollupPost(b *testing.B) {
	for _, depth := range []int{0, 1, 4, MaxAccountDepth - 1} {
		b.Run("depth="+strconv.Itoa(depth), func(b *testing.B) {
			e := newEnv(b, false)
			e.do(openAcct("owner", "USD", Credit))
			leaf := "root"
			e.do(chartAcct(leaf, TypeAsset, "", "", ""))
			for d := 1; d <= depth; d++ {
				id := "level" + strconv.Itoa(d)
				e.do(chartAcct(id, "", "", leaf, ""))
				leaf = id
			}
			c := move(dr(leaf, 1), cr("owner", 1))
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				if _, err := e.l.Do(context.Background(), c, nil); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
