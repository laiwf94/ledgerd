package ledger

import (
	"fmt"
	"math/rand"
	"reflect"
	"strings"
	"testing"

	"github.com/laiwf94/ledgerd/internal/wal"
)

// The index finds, adds and removes IDs exactly as a map does, across
// growth, wraparound and the backward shift that removal does instead of
// leaving tombstones.
func TestTransferIndexMatchesAMap(t *testing.T) {
	r := rand.New(rand.NewSource(7))
	var tids []string // tids[seq-1] is the ID entry seq names
	tid := func(seq uint64) string { return tids[seq-1] }
	x := xferIndex{seed: newXstore().ix.seed}
	model := map[string]uint64{}
	check := func(when string) {
		t.Helper()
		if x.n != len(model) {
			t.Fatalf("%s: index holds %d, model %d", when, x.n, len(model))
		}
		for id, seq := range model {
			if got, ok := x.find(id, tid); !ok || got != seq {
				t.Fatalf("%s: find(%s) = %d, %v; want %d", when, id, got, ok, seq)
			}
		}
		seen := 0
		for seq := range x.all() {
			if model[tid(seq)] != seq {
				t.Fatalf("%s: all yields entry %d (%s), which the model does not hold", when, seq, tid(seq))
			}
			seen++
		}
		if seen != len(model) {
			t.Fatalf("%s: all yields %d, want %d", when, seen, len(model))
		}
	}
	for round := 0; round < 4; round++ {
		for i := 0; i < 5000; i++ {
			id := fmt.Sprintf("tr_%d_%d", round, i)
			tids = append(tids, id)
			x.insert(id, uint64(len(tids)), tid)
			model[id] = uint64(len(tids))
		}
		check(fmt.Sprintf("round %d after inserts", round))
		for id, seq := range model {
			if r.Intn(2) == 0 {
				x.remove(id, seq, tid)
				delete(model, id)
			}
		}
		check(fmt.Sprintf("round %d after removals", round))
		for i := 0; i < 50; i++ {
			if _, ok := x.find(fmt.Sprintf("absent_%d_%d", round, i), tid); ok {
				t.Fatalf("found an ID that was never added")
			}
		}
	}
	// One shard, full to its limit, removing in every order wraps around
	// its end.
	var y xferIndex
	y.seed = x.seed
	tids = nil
	var ids []string
	for i := 0; len(ids) < 6; i++ {
		id := fmt.Sprintf("w%d", i)
		if y.hash(id)>>56 == 0 {
			tids = append(tids, id)
			ids = append(ids, id)
			y.insert(id, uint64(len(tids)), tid)
		}
	}
	removed := map[int]bool{}
	for _, k := range r.Perm(len(ids)) {
		y.remove(ids[k], uint64(k+1), tid)
		removed[k] = true
		for j, id := range ids {
			got, ok := y.find(id, tid)
			if ok == removed[j] || ok && got != uint64(j+1) {
				t.Fatalf("find(%s) = %d, %v after removing %v", id, got, ok, removed)
			}
		}
	}
	if y.n != 0 {
		t.Fatalf("%d left after removing all", y.n)
	}
}

// Plain transfers cost nothing beyond their index slot; the rest are kept
// whole or with their extras, and every one reads back as it was committed,
// live and after a restart, which loads a snapshot.
func TestTransfersStoredCompactly(t *testing.T) {
	e := newEnv(t, true)
	e.standard()
	plain := e.do(move(dr("equity", 500), cr("alice", 500))).Transfer
	tagged := e.do(Command{CreateTransfer: &TransferSpec{Currency: "USD", Reference: "inv-7", Metadata: map[string]string{"k": "v"},
		Postings: []PostingSpec{dr("alice", 20), cr("bob", 20)}}}).Transfer
	three := e.do(move(dr("equity", 30), cr("alice", 10), cr("bob", 20))).Transfer
	pending := e.do(hold(60, dr("alice", 5), cr("merchant", 5))).Transfer
	reversed := e.do(move(dr("alice", 7), cr("merchant", 7))).Transfer
	reversal := e.do(reverseCmd(reversed.ID, 7)).Transfer
	want := map[string]string{plain.ID: "plain", tagged.ID: "extras", three.ID: "plain", pending.ID: "whole", reversed.ID: "whole", reversal.ID: "whole"}
	check := func(when string) {
		t.Helper()
		e.l.mu.RLock()
		defer e.l.mu.RUnlock()
		st := e.l.st
		if st.transferCount() != len(want) || len(st.xs.odd) != 0 {
			t.Fatalf("%s: %d transfers (%d odd), want %d", when, st.transferCount(), len(st.xs.odd), len(want))
		}
		for id, how := range want {
			tr := mustTransfer(st, id)
			m := st.xs.more[createdAt(tr)]
			got := "plain"
			if m != nil && m.full != nil {
				got = "whole"
			} else if m != nil {
				got = "extras"
			}
			if got != how {
				t.Fatalf("%s: %s is kept %s, want %s", when, id, got, how)
			}
			if at, ok := st.transferAt(createdAt(tr)); !ok || !reflect.DeepEqual(at, tr) {
				t.Fatalf("%s: transferAt(%d) = %+v", when, createdAt(tr), at)
			}
			if ref, ok := st.transferReference(id); !ok || ref != tr.Reference {
				t.Fatalf("%s: reference of %s = %q, want %q", when, id, ref, tr.Reference)
			}
		}
		for _, out := range []*Transfer{plain, tagged, three} {
			if got := mustTransfer(st, out.ID); !reflect.DeepEqual(got, out) {
				t.Fatalf("%s: %s reads back as %+v, want %+v", when, out.ID, got, out)
			}
		}
		if _, ok := st.transfer("tr_nowhere"); ok || st.hasTransfer("tr_nowhere") {
			t.Fatalf("%s: found a transfer that does not exist", when)
		}
		if _, ok := st.transferAt(0); ok {
			t.Fatalf("%s: transferAt(0) found one", when)
		}
		if _, ok := st.transferAt(st.head() + 1); ok {
			t.Fatalf("%s: transferAt past the head found one", when)
		}
	}
	check("live")
	e.restart()
	check("after restart")
	e.invariants()
	// Posting the hold replaces it with a new whole version; a rebuilt read
	// is the caller's own, so changing it changes nothing committed.
	post := e.do(postCmd(pending.ID, 5)).Transfer
	if _, ok := e.l.st.transferAt(post.Entries[1].Seq); ok {
		t.Fatalf("transferAt found a transfer at its second entry")
	}
	got, _ := e.l.Transfer(plain.ID)
	got.Postings[0].Amount = 1
	if again, _ := e.l.Transfer(plain.ID); again.Postings[0].Amount != 500 {
		t.Fatalf("changing a read changed the ledger: %+v", again)
	}
	e.restart()
	if tr, _ := e.l.Transfer(pending.ID); tr.State != StatePosted {
		t.Fatalf("posted hold reads back %s", tr.State)
	}
	e.invariants()
}

// A snapshot whose plain transfer disagrees with the entry that created it
// is refused, since the transfer is not kept to compare later.
func TestSnapshotRefusesPlainTransferThatDisagreesWithItsEntry(t *testing.T) {
	for name, damage := range map[string]func(c *Transfer){
		"amount":    func(c *Transfer) { c.Postings[0].Amount++; c.Postings[0].Posted++ },
		"account":   func(c *Transfer) { c.Postings[1].Account = "bob" },
		"direction": func(c *Transfer) { c.Postings[0].Direction, c.Postings[1].Direction = Credit, Debit },
		"time":      func(c *Transfer) { c.CreatedAt = c.CreatedAt.Add(1) },
		"currency":  func(c *Transfer) { c.Currency = "EUR" },
		"postings":  func(c *Transfer) { c.Postings = c.Postings[:1] },
	} {
		t.Run(name, func(t *testing.T) {
			e := newEnv(t, true)
			e.standard()
			id := e.do(move(dr("bank", 100), cr("alice", 100))).Transfer.ID
			e.l.mu.Lock()
			c := mustTransfer(e.l.st, id).clone()
			damage(c)
			e.l.st.putTransfer(c)
			if !plainShaped(c) || e.l.st.xs.more[createdAt(c)] == nil {
				t.Fatalf("damaged transfer should look plain but be kept whole")
			}
			s := e.l.capture(99, e.clock.Now())
			e.l.mu.Unlock()
			dir := t.TempDir()
			if _, err := writeSnapshot(wal.OSFS{}, dir, s); err != nil {
				t.Fatal(err)
			}
			_, _, err := readSnapshot(wal.OSFS{}, dir+"/"+snapName(99))
			if err == nil || !strings.Contains(err.Error(), "does not match the entry that created it") {
				t.Fatalf("err = %v", err)
			}
		})
	}
}

// Transfers the index cannot hold (as only a damaged state has) still read,
// count, list, replace and delete like the rest.
func TestOddTransfers(t *testing.T) {
	e := newEnv(t, false)
	e.standard()
	id := e.do(move(dr("bank", 100), cr("alice", 100))).Transfer.ID
	st := e.l.st
	ghost := &Transfer{ID: "tr_ghost", State: StatePosted, Entries: []EntryRef{{Seq: 1}}}
	st.putTransfer(ghost)
	if len(st.xs.odd) != 1 || st.transferCount() != 2 {
		t.Fatalf("odd %d, count %d", len(st.xs.odd), st.transferCount())
	}
	if got, ok := st.transfer("tr_ghost"); !ok || got != ghost {
		t.Fatalf("ghost reads back %v %v", got, ok)
	}
	// Moving a real transfer's first entry out of the journal makes it odd;
	// moving it back makes it indexed again.
	tr := mustTransfer(st, id)
	c := tr.clone()
	c.Entries[0].Seq = 1 << 41
	st.putTransfer(c)
	if len(st.xs.odd) != 2 || st.xs.ix.n != 0 || st.transferCount() != 2 {
		t.Fatalf("odd %d, indexed %d", len(st.xs.odd), st.xs.ix.n)
	}
	st.putTransfer(tr)
	if len(st.xs.odd) != 1 || st.xs.ix.n != 1 || !reflect.DeepEqual(mustTransfer(st, id), tr) {
		t.Fatalf("odd %d, indexed %d", len(st.xs.odd), st.xs.ix.n)
	}
	n := 0
	for range st.transfers() {
		n++
	}
	if n != 2 {
		t.Fatalf("listed %d", n)
	}
	st.deleteTransfer("tr_ghost")
	st.deleteTransfer(id)
	if st.transferCount() != 0 || len(st.xs.more) != 0 {
		t.Fatalf("count %d after deleting all", st.transferCount())
	}
}

// Many plain transfers between few accounts add nothing to the extras, and
// a snapshot lists them in the order of their creating entries (by ID
// before format 14).
func TestManyPlainTransfers(t *testing.T) {
	e := newEnv(t, true)
	e.standard()
	const n = 3000
	specs := make([]TransferSpec, 0, 100)
	for i := 0; i < n; i += 100 {
		specs = specs[:0]
		for k := 0; k < 100; k++ {
			specs = append(specs, TransferSpec{Currency: "USD", Postings: []PostingSpec{dr("bank", int64(i+k+1)), cr("bob", int64(i+k+1))}})
		}
		e.do(Command{CreateBatch: &BatchSpec{Transfers: specs}})
	}
	e.l.mu.RLock()
	if len(e.l.st.xs.more) != 0 || e.l.st.transferCount() != n {
		t.Fatalf("%d extras for %d transfers", len(e.l.st.xs.more), e.l.st.transferCount())
	}
	s := e.l.capture(1, e.clock.Now())
	old := e.l.capture(1, e.clock.Now())
	e.l.mu.RUnlock()
	s.xfers.sort(snapVersion)
	old.xfers.sort(13)
	if len(s.xfers.seqs) != n || len(old.xfers.seqs) != n {
		t.Fatalf("%d and %d transfers listed, want %d", len(s.xfers.seqs), len(old.xfers.seqs), n)
	}
	for i := 1; i < n; i++ {
		if s.xfers.seqs[i-1] >= s.xfers.seqs[i] {
			t.Fatalf("snapshot transfers out of journal order at %d", i)
		}
		if old.xfers.id(old.xfers.seqs[i-1]) >= old.xfers.id(old.xfers.seqs[i]) {
			t.Fatalf("format 13 snapshot transfers out of ID order at %d", i)
		}
	}
	e.restart()
	e.invariants()
	e.l.mu.RLock()
	defer e.l.mu.RUnlock()
	if len(e.l.st.xs.more) != 0 || e.l.st.transferCount() != n {
		t.Fatalf("after restart: %d extras for %d transfers", len(e.l.st.xs.more), e.l.st.transferCount())
	}
}
