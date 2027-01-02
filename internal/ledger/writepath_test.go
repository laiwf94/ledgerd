package ledger

import (
	"bytes"
	"context"
	"fmt"
	"math/rand/v2"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/laiwf94/ledgerd/internal/wal"
)

// The writer encodes a batch's records into one reused buffer. Each must
// be byte for byte what encodeRecord gives, which is what older ledgers
// wrote, across batches and after a buffer too large to keep.
func TestRecordEncoderMatchesMarshal(t *testing.T) {
	now := time.Date(2026, 12, 7, 10, 30, 0, 123456789, time.UTC)
	idem := toIdemField(&Idem{Scope: "k1", Key: "order-<1>&", Hash: [32]byte{1, 2, 3}})
	big := strings.Repeat("x", MaxMetadataValue)
	meta := map[string]string{}
	for i := 0; i < MaxMetadataKeys; i++ {
		meta[fmt.Sprintf("k%02d", i)] = big
	}
	// 500 transfers with 10 KB of metadata each: a 5 MB record.
	large := make([]TransferSpec, 500)
	ids := make([]string, len(large))
	for i := range large {
		large[i] = TransferSpec{Currency: "USD", Metadata: meta, Postings: []PostingSpec{dr("a", 1), cr("b", 1)}}
		ids[i] = fmt.Sprintf("tr_b%d", i)
	}
	batches := [][]record{
		{
			{Type: recExpire, Time: now, Seq: 7, ID: "tr_1"},
			{Type: recCmd, Time: now, Seq: 8, ID: "tr_2", Cmd: &Command{CreateTransfer: &TransferSpec{Currency: "USD",
				Reference: "<script>&\u2028", Metadata: map[string]string{"b": "2", "a": "\"1\""},
				Postings: []PostingSpec{dr("a", 5), cr("b", 5)}}}, Idem: idem},
			{Type: recReject, Time: now, Idem: idem, Err: &Error{Code: CodeLimitExceeded, Message: "account a would go below 0"}},
		},
		{
			{Type: recCmd, Time: now.Add(time.Second), Seq: 9, IDs: []string{"tr_3", "tr_4"},
				Cmd: &Command{CreateBatch: &BatchSpec{Transfers: []TransferSpec{
					{Currency: "USD", Postings: []PostingSpec{dr("a", 1), cr("b", 1)}},
					{Currency: "EUR", Pending: true, TimeoutSeconds: 60, Postings: []PostingSpec{dr("c", 2), cr("d", 2)}}}}}},
		},
		// One record larger than the buffer the writer keeps.
		{{Type: recCmd, Time: now, Seq: 510, IDs: ids, Cmd: &Command{CreateBatch: &BatchSpec{Transfers: large}}}},
		{{Type: recCmd, Time: now, Seq: 11, ID: "tr_6", Cmd: &Command{Void: &VoidSpec{TransferID: "tr_2"}}}},
	}
	var enc recordEncoder
	var recs [][]byte
	for b, batch := range batches {
		enc.reset()
		for _, r := range batch {
			if err := enc.add(r); err != nil {
				t.Fatal(err)
			}
		}
		recs = enc.records(recs[:0])
		if len(recs) != len(batch) {
			t.Fatalf("batch %d: %d records, want %d", b, len(recs), len(batch))
		}
		for i, r := range batch {
			want, err := encodeRecord(r)
			if err != nil {
				t.Fatal(err)
			}
			if !bytes.Equal(recs[i], want) {
				t.Fatalf("batch %d record %d:\n got %s\nwant %s", b, i, recs[i], want)
			}
			if cap(recs[i]) != len(recs[i]) {
				t.Fatalf("batch %d record %d can be appended to in place", b, i)
			}
			if _, err := decodeRecord(recs[i]); err != nil {
				t.Fatal(err)
			}
		}
		if b == 2 && enc.buf.Cap() <= maxKeptRecordBuffer {
			t.Fatalf("the large record took only %d bytes of buffer; the test needs more than %d", enc.buf.Cap(), maxKeptRecordBuffer)
		}
	}
	if enc.buf.Cap() > maxKeptRecordBuffer {
		t.Fatalf("the encoder kept a %d byte buffer after the large batch", enc.buf.Cap())
	}
	if enc.rec.Cmd != nil || enc.rec.Idem != nil {
		t.Fatal("the encoder holds on to the last record")
	}
}

// A transfer between existing accounts allocates only what the ledger
// keeps (the transfer, its postings, journal lines and entry list, and its
// ID) plus the caller's outcome. Before the writer reused its scratch it
// made 26 allocations per transfer.
func TestWritePathAllocs(t *testing.T) {
	if raceEnabled {
		t.Skip("the race detector changes allocation counts")
	}
	l, err := Open(Options{SweepInterval: -1, SnapshotEvery: -1, Dir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	ctx := context.Background()
	for _, c := range []Command{openAcct("a", "USD", Debit), openAcct("b", "USD", Credit)} {
		if _, err := l.Do(ctx, c, nil); err != nil {
			t.Fatal(err)
		}
	}
	cmd := move(dr("a", 1), cr("b", 1))
	for i := 0; i < 100; i++ { // warm the pools and the writer's scratch
		if _, err := l.Do(ctx, cmd, nil); err != nil {
			t.Fatal(err)
		}
	}
	const limit = 6
	allocs := testing.AllocsPerRun(2000, func() {
		if _, err := l.Do(ctx, cmd, nil); err != nil {
			t.Fatal(err)
		}
	})
	if allocs > limit {
		t.Fatalf("%.2f allocations per transfer, want at most %d", allocs, limit)
	}
}

// Requests and their reply channels are reused. A caller that gives up
// must not have its request handed to someone else while the writer can
// still answer it, and no caller may get another's reply. Every caller
// sends a unique reference and amount and checks that the transfer it gets
// back is its own.
func TestPooledRequestsKeepRepliesApart(t *testing.T) {
	e := newEnv(t, true)
	e.do(openAcct("src", "USD", Debit))
	e.do(openAcct("dst", "USD", Credit))
	const workers, each = 32, 200
	var wg sync.WaitGroup
	var mu sync.Mutex
	var committed int64
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			rng := rand.New(rand.NewPCG(uint64(w), 1))
			for i := 0; i < each; i++ {
				amount := int64(w*each + i + 1)
				ref := fmt.Sprintf("w%d-%d", w, i)
				c := move(dr("src", amount), cr("dst", amount))
				c.CreateTransfer.Reference = ref
				ctx, cancel := context.Background(), context.CancelFunc(func() {})
				switch rng.IntN(4) {
				case 0: // gives up at some point while queued or in flight
					ctx, cancel = context.WithTimeout(ctx, time.Duration(rng.IntN(200))*time.Microsecond)
				case 1: // already gone
					ctx, cancel = context.WithCancel(ctx)
					cancel()
				}
				out, err := e.l.Do(ctx, c, nil)
				cancel()
				if err != nil {
					if ctx.Err() == nil {
						t.Errorf("%s: %v", ref, err)
					}
					continue
				}
				tr := out.Transfer
				if tr == nil || tr.Reference != ref || tr.Postings[0].Amount != amount {
					t.Errorf("%s for %d got back %+v", ref, amount, tr)
					return
				}
				mu.Lock()
				committed += amount
				mu.Unlock()
			}
		}()
	}
	wg.Wait()
	// A caller that gave up leaves its request to the writer, which may
	// still commit it. The writer takes requests in order, so once one
	// more command is answered, every request before it is settled.
	e.do(openAcct("barrier", "USD", Debit))
	// Callers that gave up may still have been committed, so the balance
	// is at least what the others saw committed.
	posted, _, _ := e.balance("dst")
	if posted < committed {
		t.Fatalf("dst holds %d, but callers saw %d committed", posted, committed)
	}
	e.invariants()
	e.restart()
	if p, _, _ := e.balance("dst"); p != posted {
		t.Fatalf("after a restart dst holds %d, before %d", p, posted)
	}
}

// The writer reuses one txn, and the copies of accounts it made, from one
// group commit to the next. Group commits that open accounts and use them
// at once, freeze and unfreeze them, set limits, and roll back a batch must
// leave the same state as the same commands one at a time, and replay must
// agree.
func TestReusedTxnAcrossGroupCommits(t *testing.T) {
	groups := [][]Command{
		{
			openAcct("x", "USD", Credit, "nonneg"),
			move(dr("equity", 50), cr("x", 50)),
			move(dr("equity", 20), cr("alice", 20)),
			{FreezeAccount: &StatusSpec{AccountID: "bob"}},
		},
		{
			move(dr("x", 10), cr("alice", 10)),
			batchCmd(move(dr("x", 5), cr("alice", 5)), move(dr("alice", 1_000), cr("merchant", 1_000))), // rolls back
			move(dr("equity", 1), cr("bob", 1)), // bob is frozen
			{UnfreezeAccount: &StatusSpec{AccountID: "bob"}},
			move(dr("x", 7), cr("bob", 7)),
		},
		{
			openAcct("y", "USD", Credit),
			move(dr("x", 33), cr("y", 33)),
			move(dr("x", 1), cr("y", 1)), // x is empty
			hold(30, dr("alice", 25), cr("y", 25)),
		},
	}
	grouped := newEnv(t, true)
	grouped.standard()
	var outs [][]error
	for _, g := range groups {
		outs = append(outs, groupCommit(t, grouped, g))
	}
	refused := map[[2]int]bool{{1, 1}: true, {1, 2}: true, {2, 2}: true}
	for gi := range outs {
		for i, err := range outs[gi] {
			if (err != nil) != refused[[2]int{gi, i}] {
				t.Fatalf("group %d command %d: %v", gi, i, err)
			}
		}
	}
	single := newEnv(t, false)
	single.standard()
	for gi, g := range groups {
		single.do(move(dr("bank", 1), cr("equity", 1))) // what groupCommit blocked the writer with
		for i, c := range g {
			_, err := single.l.Do(context.Background(), c, nil)
			if codeOf(err) != codeOf(outs[gi][i]) {
				t.Fatalf("group %d command %d: grouped %v, alone %v", gi, i, outs[gi][i], err)
			}
		}
	}
	for _, id := range []string{"alice", "bob", "merchant", "equity", "x", "y"} {
		g, err := grouped.l.Account(id, 0)
		if err != nil {
			t.Fatal(err)
		}
		s, err := single.l.Account(id, 0)
		if err != nil {
			t.Fatal(err)
		}
		if g.Balance != s.Balance || g.Version != s.Version || g.Status != s.Status {
			t.Fatalf("%s grouped %+v, alone %+v", id, g, s)
		}
	}
	grouped.wantBalance("x", 0, 0, 0)
	grouped.wantBalance("y", 33, 25, 33)
	grouped.invariants()
	grouped.l.Close()
	full := openAt(t, copyDir(t, grouped.dir, false), grouped.clock, nil)
	grouped.opts.WrapFile = nil
	grouped.open()
	sameState(t, "reused txn", full, grouped.l)
}

// groupCommit runs cmds as one group commit: it holds the writer in the
// fsync of a blocking transfer until all of them are queued behind it.
func groupCommit(t *testing.T, e *env, cmds []Command) []error {
	t.Helper()
	e.l.Close()
	g := &gate{ch: make(chan struct{})}
	e.opts.WrapFile = func(f wal.File) wal.File { return gatedFile{f, g} }
	e.open()
	ctx := context.Background()
	syncs := e.l.log.Syncs()
	g.armed.Store(true)
	blocker := make(chan error, 1)
	go func() { _, err := e.l.Do(ctx, move(dr("bank", 1), cr("equity", 1)), nil); blocker <- err }()
	time.Sleep(20 * time.Millisecond)
	for len(e.l.queue) > 0 {
		time.Sleep(time.Millisecond)
	}
	errs := make([]chan error, len(cmds))
	for i, c := range cmds {
		errs[i] = make(chan error, 1)
		go func() { _, err := e.l.Do(ctx, c, nil); errs[i] <- err }()
		for len(e.l.queue) < i+1 {
			time.Sleep(time.Millisecond) // keep the queue in command order
		}
	}
	g.armed.Store(false)
	close(g.ch)
	if err := <-blocker; err != nil {
		t.Fatal(err)
	}
	out := make([]error, len(cmds))
	for i := range cmds {
		out[i] = <-errs[i]
	}
	if got := e.l.log.Syncs() - syncs; got != 2 {
		t.Fatalf("%d fsyncs; the queued commands should share one", got)
	}
	return out
}
