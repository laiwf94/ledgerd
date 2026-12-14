package ledger

import (
	"reflect"
	"slices"
	"testing"
	"time"
	"unsafe"
)

// editEntry changes committed entry seq in place, for tests that damage a
// ledger on purpose. The caller holds the write lock.
func editEntry(st *state, seq uint64, f func(e *Entry)) {
	j := st.journal()
	e := j.entry(seq)
	// The transfer the entry creates keeps what it said before the edit:
	// it is filed again afterwards, whole if it no longer matches the
	// entry, and as an odd one if the entry no longer names it.
	tr, created := st.transferAt(seq)
	if created {
		st.deleteTransfer(tr.ID)
	}
	f(&e)
	*st.entries.at(int(seq - 1)) = st.encodeEntry(&e)
	if created {
		st.putTransfer(tr)
	}
}

// committedEntry returns entry seq of the committed journal.
func committedEntry(st *state, seq uint64) Entry {
	j := st.journal()
	return j.entry(seq)
}

// Every kind of entry, with every optional field, reads back exactly as it
// was committed, and so does the journal a reader took before later
// commits.
func TestJournalRoundTrip(t *testing.T) {
	st := newState()
	for _, a := range []Account{{ID: "a", Currency: "USD"}, {ID: "b", Currency: "USD"}, {ID: "fx_usd", Currency: "USD", Exchange: true},
		{ID: "fx_eur", Currency: "EUR", Exchange: true}, {ID: "c", Currency: "EUR"}} {
		st.addAccount(&account{Account: a})
	}
	at := time.Date(2026, 12, 13, 2, 10, 0, 123456789, time.UTC)
	fx := &FX{Base: "USD", Quote: "EUR", Rate: "0.9234", Source: "ecb", QuotedAt: at}
	two := func(posted, pending int64) []Line {
		return []Line{{Account: "a", Direction: Debit, Posted: posted, Pending: pending},
			{Account: "b", Direction: Credit, Posted: posted, Pending: pending}}
	}
	want := []Entry{
		{Kind: KindPosted, TransferID: "t1", Currency: "USD", Time: at, Lines: two(100, 0)},
		{Kind: KindPending, TransferID: "t2", Currency: "USD", Time: at.Add(time.Nanosecond), Lines: two(0, 50)},
		{Kind: KindIncreasePending, TransferID: "t2", Currency: "USD", Time: at, Lines: two(0, 7)},
		{Kind: KindExtendPending, TransferID: "t2", Currency: "USD", Time: at, ExpiresAt: at.Add(time.Hour)},
		{Kind: KindPostPending, TransferID: "t2", Currency: "USD", Time: at, Lines: two(57, -57)},
		{Kind: KindVoidPending, TransferID: "t3", Currency: "USD", Time: at, Lines: two(0, -1)},
		{Kind: KindExpirePending, TransferID: "t4", Currency: "USD", Time: at, Lines: two(0, -1)},
		{Kind: KindReversal, TransferID: "t5", Currency: "USD", Time: at, Lines: two(-3, 0)},
		{Kind: KindPosted, TransferID: "t6", Currency: "USD", Time: at, FX: fx, Lines: []Line{
			{Account: "a", Direction: Debit, Posted: 10000}, {Account: "fx_usd", Direction: Credit, Posted: 10000},
			{Account: "fx_eur", Direction: Debit, Currency: "EUR", Posted: 9234}, {Account: "c", Direction: Credit, Currency: "EUR", Posted: 9234}}},
		// Times an int64 of nanoseconds cannot hold.
		{Kind: KindPosted, TransferID: "t7", Currency: "USD", Lines: two(1, 0)},
		{Kind: KindPosted, TransferID: "t8", Currency: "USD", Time: time.Date(3000, 1, 1, 0, 0, 0, 1, time.UTC), Lines: two(1, 0)},
		{Kind: KindPosted, TransferID: "t9", Currency: "EUR", Time: time.Date(1600, 1, 1, 0, 0, 0, 0, time.UTC),
			Lines: []Line{{Account: "fx_eur", Direction: Credit, Posted: 2}, {Account: "c", Direction: Debit, Posted: 2}}},
	}
	var before journal
	for i := range want {
		want[i].Seq = uint64(i + 1)
		e := want[i]
		e.Lines = slices.Clone(e.Lines)
		st.appendEntry(&e)
		if i == 4 {
			before = st.journal()
		}
	}
	j := st.journal()
	if j.head() != uint64(len(want)) || before.head() != 5 {
		t.Fatalf("heads %d and %d", j.head(), before.head())
	}
	var buf []Line
	for i, w := range want {
		seq := uint64(i + 1)
		if got := j.entry(seq); !reflect.DeepEqual(got, w) {
			t.Errorf("entry %d:\n got %+v\nwant %+v", seq, got, w)
		}
		var e Entry
		buf = j.read(seq, &e, buf)
		if len(e.Lines) != len(w.Lines) || e.Time != w.Time || e.Kind != w.Kind || e.Currency != w.Currency ||
			j.kind(seq) != w.Kind || !j.time(seq).Equal(w.Time) || j.transferID(seq) != w.TransferID || j.currency(seq) != w.Currency ||
			!j.expiresAt(seq).Equal(w.ExpiresAt) || j.fx(seq) != w.FX || j.lineCount(seq) != len(w.Lines) {
			t.Errorf("entry %d reads back field by field as %+v", seq, e)
		}
		for k := range w.Lines {
			if e.Lines[k] != w.Lines[k] || j.line(seq, k) != w.Lines[k] {
				t.Errorf("entry %d line %d: %+v", seq, k, e.Lines[k])
			}
		}
		if seq <= before.head() {
			if got := before.entry(seq); !reflect.DeepEqual(got, w) {
				t.Errorf("entry %d through the earlier journal: %+v", seq, got)
			}
		}
	}
	if got := j.entry(4).Lines; got != nil {
		t.Errorf("extend_pending has lines %v, want nil as replay leaves it", got)
	}
	// Entries share one copy of each currency and account ID.
	if len(st.curs) != 2 || len(st.acctIDs) != 5 {
		t.Errorf("currencies %v, accounts %v", st.curs, st.acctIDs)
	}
	if got := committedEntry(st, 9).Lines[2].Currency; unsafe.StringData(got) != unsafe.StringData(st.curs[1]) {
		t.Error("a line's currency is not the shared copy")
	}
}

// The compact entry is what makes a large journal fit; keep it that size.
func TestJournalEntrySize(t *testing.T) {
	if n := unsafe.Sizeof(jentry{}); n != 64 {
		t.Errorf("jentry is %d bytes, want 64", n)
	}
	if n := unsafe.Sizeof(jline{}); n != 24 {
		t.Errorf("jline is %d bytes, want 24", n)
	}
	st := newState()
	st.addAccount(&account{Account: Account{ID: "a", Currency: "USD"}})
	st.addAccount(&account{Account: Account{ID: "b", Currency: "USD"}})
	at := time.Unix(1_800_000_000, 0).UTC()
	e := Entry{Kind: KindPosted, TransferID: "t", Currency: "USD", Time: at,
		Lines: []Line{{Account: "a", Direction: Debit, Posted: 1}, {Account: "b", Direction: Credit, Posted: 1}}}
	// A single-phase entry costs nothing beyond its slot and its share of
	// the line slab.
	allocs := testing.AllocsPerRun(1000, func() {
		e.Seq = st.head() + 1
		st.appendEntry(&e)
	})
	if allocs > 0.1 {
		t.Errorf("%.2f allocations per entry, want amortized slab and chunk growth only", allocs)
	}
	if st.entries.at(0).more != nil {
		t.Error("a plain entry has overflow fields")
	}
}

// Journal lines number accounts in 32 bits, so the writer refuses the
// account that would not fit, whatever cap is set.
func TestAccountNumbersRunOut(t *testing.T) {
	tx := &txn{st: newState(), newAccounts: maxAccounts}
	if err := tx.roomForAccount(); err == nil || err.Code != CodeResourceExhausted {
		t.Fatalf("got %v", err)
	}
	tx.newAccounts = maxAccounts - 1
	if err := tx.roomForAccount(); err != nil {
		t.Fatalf("refused the last account that fits: %v", err)
	}
}

// mustTransfer returns committed transfer id, which must exist.
func mustTransfer(st *state, id string) *Transfer {
	tr, ok := st.transfer(id)
	if !ok {
		panic("no transfer " + id)
	}
	return tr
}
