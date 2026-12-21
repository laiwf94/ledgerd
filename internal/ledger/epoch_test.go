package ledger

import (
	"context"
	"errors"
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"
)

func wantCode(t testing.TB, what string, err error, code Code) {
	t.Helper()
	var le *Error
	if !errors.As(err, &le) || le.Code != code {
		t.Fatalf("%s: got %v, want %s", what, err, code)
	}
}

// A promoted follower appends an epoch record, takes commands from then
// on, and keeps its epoch across restarts, snapshots and segment drops; a
// follower of it learns the epoch from the shipped log and is promoted
// past it.
func TestPromoteFollower(t *testing.T) {
	clock := newClock()
	ctx := context.Background()
	small := func(o *Options) { o.SegmentBytes, o.SnapshotEvery = 4096, 60 }
	leader := openAt(t, t.TempDir(), clock, small)
	dirB := t.TempDir()
	b := openAt(t, dirB, clock, func(o *Options) { small(o); o.Follower = true })
	c := openAt(t, t.TempDir(), clock, func(o *Options) { small(o); o.Follower = true })
	r := rand.New(rand.NewSource(7))
	for round := 0; round < 12; round++ {
		randomWorkload(t, leader, clock, r, 5)
		ship(t, leader, b)
		ship(t, leader, c)
	}
	sameState(t, "before the promotion", leader, b)
	if leader.Epoch() != 0 || b.Epoch() != 0 {
		t.Fatalf("epochs before any promotion: %d and %d", leader.Epoch(), b.Epoch())
	}
	before := b.Position()
	e, err := b.Promote()
	if err != nil {
		t.Fatal(err)
	}
	if e != 1 || b.Epoch() != 1 || b.IsFollower() || b.Fenced() {
		t.Fatalf("after Promote: epoch %d (returned %d), follower %v, fenced %v", b.Epoch(), e, b.IsFollower(), b.Fenced())
	}
	if b.Position() != before+1 {
		t.Fatalf("the epoch record moved the position from %d to %d", before, b.Position())
	}
	if _, err := b.ApplyShipped(1, 0, nil); !errors.Is(err, ErrNotFollower) {
		t.Fatalf("ApplyShipped after promotion: %v", err)
	}
	if _, err := b.Promote(); !errors.Is(err, ErrAlreadyLeader) {
		t.Fatalf("promoting a leader: %v", err)
	}
	// The promoted ledger is a leader: commands, expiries and snapshots.
	// The other follower, at the same point of the old leader's log,
	// follows it and learns epoch 1 from the shipped log.
	for round := 0; round < 8; round++ {
		randomWorkload(t, b, clock, r, 5)
		ship(t, b, c)
	}
	if _, err := b.Do(ctx, openAcct("promoted", "USD", Debit), nil); err != nil {
		t.Fatal(err)
	}
	ship(t, b, c)
	sameState(t, "a follower of the promoted leader", b, c)
	if c.Epoch() != 1 {
		t.Fatalf("follower of an epoch-1 leader is at epoch %d", c.Epoch())
	}

	// Restarts keep the epoch, from the epoch record or, once its segment
	// is dropped, from the snapshot records.
	if err := b.Close(); err != nil {
		t.Fatal(err)
	}
	b = openAt(t, dirB, clock, small)
	if b.Epoch() != 1 || b.IsFollower() {
		t.Fatalf("after a restart: epoch %d, follower %v", b.Epoch(), b.IsFollower())
	}
	for round := 0; round < 16; round++ {
		randomWorkload(t, b, clock, r, 5)
		ship(t, b, c)
		waitSnapshots(b)
	}
	st, _ := b.LogStatus()
	if st.Segments[0].First == 1 {
		t.Fatal("the test needs the promoted leader to have dropped its first segment")
	}
	if err := b.Close(); err != nil {
		t.Fatal(err)
	}
	b = openAt(t, dirB, clock, small)
	if b.Epoch() != 1 {
		t.Fatalf("after its epoch record was dropped: epoch %d", b.Epoch())
	}
	ship(t, b, c)
	sameState(t, "a follower after the leader dropped its epoch record", b, c)
	if e, err := c.Promote(); err != nil || e != 2 {
		t.Fatalf("promoting the follower of an epoch-1 leader: epoch %d, %v", e, err)
	}
	// A clean shutdown of a promoted follower writes a snapshot at its epoch.
	dirC := c.opts.Dir
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}
	c = openAt(t, dirC, clock, nil)
	if c.Epoch() != 2 || c.IsFollower() {
		t.Fatalf("the epoch-2 leader restarted at epoch %d, follower %v", c.Epoch(), c.IsFollower())
	}
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}
	if res, err := Verify(dirC); err != nil || res.Status != StatusSound || res.Epoch != 2 || res.FencedAt != 0 {
		t.Fatalf("verify after two promotions: %v %+v", err, res)
	}
}

func TestPromoteRefuses(t *testing.T) {
	clock := newClock()
	leader := openAt(t, t.TempDir(), clock, nil)
	if _, err := leader.Promote(); !errors.Is(err, ErrAlreadyLeader) {
		t.Fatalf("promoting a leader: %v", err)
	}
	if err := leader.CanPromote(); !errors.Is(err, ErrAlreadyLeader) {
		t.Fatalf("CanPromote on a leader: %v", err)
	}
	empty := openFollower(t, t.TempDir(), clock, -1)
	_, err := empty.Promote()
	wantCode(t, "promoting a follower that copied nothing", err, CodeInvalidState)
	if !empty.IsFollower() {
		t.Fatal("a refused promotion changed the role")
	}
	f := openFollower(t, t.TempDir(), clock, -1)
	if _, err := leader.Do(context.Background(), openAcct("a", "USD", Debit), nil); err != nil {
		t.Fatal(err)
	}
	ship(t, leader, f)
	if err := f.CanPromote(); err != nil {
		t.Fatalf("CanPromote on a follower with a log: %v", err)
	}
	f.Close()
	if _, err := f.Promote(); !errors.Is(err, ErrClosed) {
		t.Fatalf("promoting a closed follower: %v", err)
	}
	mem := newEnv(t, false)
	if _, err := mem.l.Fence(3); !errors.Is(err, ErrNoLog) {
		t.Fatalf("fencing an in-memory ledger: %v", err)
	}
}

// A fenced leader appends nothing more, not commands, not expiries and not
// the snapshot record of a clean shutdown, and stays fenced across restarts
// while it keeps serving reads.
func TestFenceStopsAppends(t *testing.T) {
	clock := newClock()
	ctx := context.Background()
	dir := t.TempDir()
	l := openAt(t, dir, clock, func(o *Options) { o.SnapshotEvery = 1000 })
	for _, c := range []Command{openAcct("a", "USD", Debit), openAcct("b", "USD", Credit)} {
		if _, err := l.Do(ctx, c, nil); err != nil {
			t.Fatal(err)
		}
	}
	// A pending transfer that is due to expire.
	if _, err := l.Do(ctx, Command{CreateTransfer: &TransferSpec{Currency: "USD",
		Postings: []PostingSpec{dr("a", 1), cr("b", 1)}, Pending: true, TimeoutSeconds: 1}}, nil); err != nil {
		t.Fatal(err)
	}
	if ok, err := l.Fence(0); ok || err != nil {
		t.Fatalf("fencing at epoch 0, the ledger's own: %v %v", ok, err)
	}
	if _, err := os.Stat(filepath.Join(dir, fenceName)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("a fence at the ledger's own epoch wrote the file: %v", err)
	}
	next := l.log.NextIndex()
	if ok, err := l.Fence(3); !ok || err != nil {
		t.Fatalf("Fence(3): %v %v", ok, err)
	}
	if !l.Fenced() || l.FencedAt() != 3 || l.Epoch() != 0 {
		t.Fatalf("fenced %v at %d, epoch %d", l.Fenced(), l.FencedAt(), l.Epoch())
	}
	clock.Advance(time.Hour)
	_, err := l.Do(ctx, openAcct("c", "USD", Debit), nil)
	wantCode(t, "a command on a fenced leader", err, CodeFenced)
	_, err = l.Do(ctx, openAcct("c", "USD", Debit), &Idem{Scope: "s", Key: "k", Hash: [32]byte{1}})
	wantCode(t, "a keyed command on a fenced leader", err, CodeFenced)
	_, err = l.ExpireDue(ctx)
	wantCode(t, "an expiry sweep on a fenced leader", err, CodeFenced)
	if len(l.inflight) != 0 {
		t.Fatalf("%d keys left in flight", len(l.inflight))
	}
	if ok, err := l.Fence(2); !ok || err != nil || l.FencedAt() != 3 {
		t.Fatalf("a lower fence: %v %v, fenced at %d", ok, err, l.FencedAt())
	}
	if _, err := l.Account("a", 0); err != nil {
		t.Fatalf("a read on a fenced leader: %v", err)
	}
	if err := l.Close(); err != nil {
		t.Fatal(err)
	}
	l = openAt(t, dir, clock, func(o *Options) { o.SnapshotEvery = 1000 })
	if got := l.log.NextIndex(); got != next {
		t.Fatalf("the fenced leader appended %d records", got-next)
	}
	if !l.Fenced() || l.FencedAt() != 3 {
		t.Fatalf("after a restart: fenced %v at %d", l.Fenced(), l.FencedAt())
	}
	_, err = l.Do(ctx, openAcct("c", "USD", Debit), nil)
	wantCode(t, "a command after a restart", err, CodeFenced)
	if st := l.Stats(); st.OpenPending != 1 {
		t.Fatalf("the fenced leader expired its reservation: %d open", st.OpenPending)
	}
	l.Close()
	if res, err := Verify(dir); err != nil || res.Status != StatusSound || res.Epoch != 0 || res.FencedAt != 3 {
		t.Fatalf("verify of a fenced leader: %v %+v", err, res)
	}
}

// Once Fence returns nothing more reaches the log, however many writers
// are in flight, and every write that was acknowledged is in it.
func TestFenceRacesWriters(t *testing.T) {
	clock := newClock()
	ctx := context.Background()
	dir := t.TempDir()
	l := openAt(t, dir, clock, nil)
	var wg sync.WaitGroup
	var mu sync.Mutex
	var acked []string
	for w := 0; w < 8; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; ; i++ {
				id := fmt.Sprintf("w%d-%d", w, i)
				_, err := l.Do(ctx, openAcct(id, "USD", Debit), nil)
				if err != nil {
					wantCode(t, "a write racing the fence", err, CodeFenced)
					return
				}
				mu.Lock()
				acked = append(acked, id)
				mu.Unlock()
			}
		}()
	}
	for l.Position() < 200 {
		time.Sleep(time.Millisecond)
	}
	if _, err := l.Fence(1); err != nil {
		t.Fatal(err)
	}
	next := l.log.NextIndex()
	wg.Wait()
	if got := l.log.NextIndex(); got != next {
		t.Fatalf("%d records appended after Fence returned", got-next)
	}
	if err := l.Close(); err != nil {
		t.Fatal(err)
	}
	l = openAt(t, dir, clock, nil)
	for _, id := range acked {
		if _, err := l.Account(id, 0); err != nil {
			t.Fatalf("acknowledged account %s is gone: %v", id, err)
		}
	}
	if got := l.Stats().Accounts; got != len(acked) {
		t.Fatalf("%d accounts in the log, %d acknowledged", got, len(acked))
	}
}

// A follower that has seen a fence is promoted past it; promotion to a
// higher epoch than the fence ends the fence.
func TestPromotePastAFence(t *testing.T) {
	clock := newClock()
	leaderDir := t.TempDir()
	leader := openAt(t, leaderDir, clock, nil)
	if _, err := leader.Do(context.Background(), openAcct("a", "USD", Debit), nil); err != nil {
		t.Fatal(err)
	}
	f := openFollower(t, t.TempDir(), clock, -1)
	ship(t, leader, f)
	if ok, err := f.Fence(5); !ok || err != nil {
		t.Fatalf("fencing a follower: %v %v", ok, err)
	}
	e, err := f.Promote()
	if err != nil || e != 6 || f.Fenced() {
		t.Fatalf("promoting a follower fenced at 5: epoch %d, fenced %v, %v", e, f.Fenced(), err)
	}
	if _, err := f.Do(context.Background(), openAcct("b", "USD", Debit), nil); err != nil {
		t.Fatal(err)
	}

	// The old leader, fenced, rejoins as a follower of the new one when its
	// log is a prefix of the new leader's.
	if _, err := leader.Fence(e); err != nil {
		t.Fatal(err)
	}
	leader.Close()
	old := openFollower(t, leaderDir, clock, -1)
	if !old.Fenced() {
		t.Fatal("the old leader forgot its fence")
	}
	ship(t, f, old)
	sameState(t, "the old leader following the new one", f, old)
	if old.Epoch() != 6 || old.Fenced() {
		t.Fatalf("the old leader as a follower: epoch %d, fenced %v", old.Epoch(), old.Fenced())
	}
}

func TestFenceFile(t *testing.T) {
	for _, e := range []uint64{1, 7, 1 << 63} {
		got, err := parseFence(fenceFile(e))
		if err != nil || got != e {
			t.Fatalf("round trip of %d: %d %v", e, got, err)
		}
	}
	good := fenceFile(42)
	for name, b := range map[string][]byte{
		"empty":       nil,
		"truncated":   good[:len(good)-1],
		"flipped":     append([]byte{}, good[:16]...),
		"zero":        fenceFile(0),
		"extra line":  append(append([]byte{}, good...), "x\n"...),
		"other magic": []byte("ledgerd-fence 2\n42\ncrc 00000000\n"),
		"leading 0":   []byte("ledgerd-fence 1\n042\ncrc 00000000\n"),
	} {
		if _, err := parseFence(b); err == nil {
			t.Errorf("%s: parsed", name)
		}
	}
	flip := append([]byte{}, good...)
	flip[len(fenceMagic)+1] ^= 1 // "42" becomes "52"
	if _, err := parseFence(flip); err == nil {
		t.Error("a flipped digit parsed")
	}

	// A damaged fence file stops the ledger from opening: it cannot tell
	// whether it may write.
	clock := newClock()
	dir := t.TempDir()
	l := openAt(t, dir, clock, nil)
	if _, err := l.Fence(2); err != nil {
		t.Fatal(err)
	}
	l.Close()
	if err := os.WriteFile(filepath.Join(dir, fenceName), flip, 0o600); err != nil {
		t.Fatal(err)
	}
	if l, err := Open(Options{Dir: dir}); err == nil {
		l.Close()
		t.Fatal("a ledger with a damaged fence file opened")
	}
	if res, err := Verify(dir); err != nil || res.Status != StatusDamaged {
		t.Fatalf("verify with a damaged fence file: %v %+v", err, res)
	}
}

// Replay refuses epoch records that do not raise the epoch, and snapshot
// records whose epoch is not the log's.
func TestReplayChecksEpochs(t *testing.T) {
	l := newEnv(t, false).l
	enc := func(r record) []byte {
		p, err := encodeRecord(r)
		if err != nil {
			t.Fatal(err)
		}
		return p
	}
	if err := l.replay(enc(record{Type: recEpoch, Epoch: 0}), false); err == nil {
		t.Fatal("an epoch record at epoch 0 replayed")
	}
	if err := l.replay(enc(record{Type: recEpoch, Epoch: 2, Seq: 5}), false); err == nil {
		t.Fatal("an epoch record with the wrong head replayed")
	}
	if err := l.replay(enc(record{Type: recEpoch, Epoch: 2}), false); err != nil || l.Epoch() != 2 {
		t.Fatalf("epoch 2: %v, at %d", err, l.Epoch())
	}
	if err := l.replay(enc(record{Type: recEpoch, Epoch: 2}), false); err == nil {
		t.Fatal("a second epoch 2 record replayed")
	}
	if err := l.replay(enc(record{Type: recSnapshot, Snap: 1, Epoch: 1}), false); err == nil {
		t.Fatal("a snapshot record at an older epoch replayed")
	}
	if err := l.replay(enc(record{Type: recSnapshot, Snap: 1, Epoch: 2}), false); err != nil {
		t.Fatalf("a snapshot record at the log's epoch: %v", err)
	}
}
