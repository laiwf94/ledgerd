package ledger

import (
	"context"
	"errors"
	"io"
	"math/rand"
	"sync"
	"testing"
	"time"
)

// The position is the newest log record the state reflects: it moves with
// every record the writer appends, journal entries or not, and survives a
// restart.
func TestPositionFollowsTheLog(t *testing.T) {
	clock := newClock()
	dir := t.TempDir()
	l := openAt(t, dir, clock, nil)
	ctx := context.Background()
	check := func(what string) uint64 {
		t.Helper()
		st, err := l.LogStatus()
		if err != nil {
			t.Fatal(err)
		}
		if p := l.Position(); p != st.Next-1 {
			t.Fatalf("%s: position %d, the log's newest record is %d", what, p, st.Next-1)
		}
		return l.Position()
	}
	if p := check("a new ledger"); p != 1 {
		t.Fatalf("a new ledger holds only its header, position %d", p)
	}
	head := l.Head()
	if _, err := l.Do(ctx, openAcct("bank", "USD", Debit), nil); err != nil {
		t.Fatal(err)
	}
	if p := check("an account opened"); p != 2 || l.Head() != head {
		t.Fatalf("opening an account: position %d, head %d (was %d)", p, l.Head(), head)
	}
	if _, err := l.Do(ctx, openAcct("equity", "USD", Credit), nil); err != nil {
		t.Fatal(err)
	}
	if _, err := l.Do(ctx, move(dr("bank", 5), cr("equity", 5)), nil); err != nil {
		t.Fatal(err)
	}
	check("a transfer")
	// A rejection kept for its idempotency key is a record too; one without
	// a key is not.
	before := l.Position()
	if _, err := l.Do(ctx, move(dr("bank", 5), cr("nobody", 5)), nil); err == nil {
		t.Fatal("a transfer to a missing account was accepted")
	}
	if l.Position() != before {
		t.Fatal("a rejection without a key moved the position")
	}
	if _, err := l.Do(ctx, move(dr("bank", 5), cr("nobody", 5)), &Idem{Scope: "s", Key: "k", Hash: [32]byte{1}}); err == nil {
		t.Fatal("a transfer to a missing account was accepted")
	}
	if p := check("a rejection with a key"); p != before+1 {
		t.Fatalf("a rejection with a key: position %d, want %d", p, before+1)
	}
	// A snapshot marker is a record.
	l.Close()
	l = openAt(t, dir, clock, func(o *Options) { o.SnapshotEvery = 1 })
	// The writer may start with a snapshot of what recovery replayed; let
	// it settle before counting from here.
	if err := l.freshSnapshot(ctx); err != nil {
		t.Fatal(err)
	}
	at := check("reopened")
	if _, err := l.Do(ctx, openAcct("fees", "USD", Credit), nil); err != nil {
		t.Fatal(err)
	}
	// Do returns before the writer reaches maybeSnapshot, and waiting on
	// the idle token could make it skip. freshSnapshot marks the snapshot
	// only if the writer has not, so the command is followed by exactly one
	// marker, written before this returns.
	if err := l.freshSnapshot(ctx); err != nil {
		t.Fatal(err)
	}
	if p := check("a snapshot"); p != at+2 {
		t.Fatalf("a command and its snapshot marker: position %d, want %d", p, at+2)
	}
	l.Close()
	l = openAt(t, dir, clock, nil)
	check("recovered from the snapshot")

	// In memory there is no log; the position counts the records.
	mem := newEnv(t, false).l
	if mem.Position() != 0 {
		t.Fatalf("an empty in-memory ledger is at %d", mem.Position())
	}
	for i, id := range []string{"a", "b", "c"} {
		if _, err := mem.Do(ctx, openAcct(id, "USD", Debit), nil); err != nil {
			t.Fatal(err)
		}
		if mem.Position() != uint64(i+1) {
			t.Fatalf("in memory after %d commands: position %d", i+1, mem.Position())
		}
	}
}

func TestWaitPosition(t *testing.T) {
	l := newEnv(t, false).l
	ctx := context.Background()
	if err := l.WaitPosition(ctx, 0); err != nil {
		t.Fatal(err)
	}
	short, cancel := context.WithTimeout(ctx, 20*time.Millisecond)
	defer cancel()
	if err := l.WaitPosition(short, 1); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("waiting for a record never written: %v", err)
	}
	// Many waiters for different records, woken as the writer reaches each.
	const n = 20
	var wg sync.WaitGroup
	errs := make(chan error, 3*n)
	for round := 0; round < 3; round++ {
		for i := 1; i <= n; i++ {
			wg.Add(1)
			go func(want uint64) {
				defer wg.Done()
				wctx, cancel := context.WithTimeout(ctx, 10*time.Second)
				defer cancel()
				if err := l.WaitPosition(wctx, want); err != nil {
					errs <- err
				} else if p := l.Position(); p < want {
					errs <- errors.New("woken before the position was reached")
				}
			}(uint64(i))
		}
	}
	for i := 1; i <= n; i++ {
		if _, err := l.Do(ctx, openAcct("a"+string(rune('a'+i)), "USD", Debit), nil); err != nil {
			t.Fatal(err)
		}
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}
}

// A follower's position is the leader's once it has applied the same
// records, so a position read from the leader after a write tells a
// follower when it can answer with that write in its state: here an
// account, which adds no journal entry and so cannot be awaited by head.
func TestFollowerPositionReadsYourWrites(t *testing.T) {
	clock := newClock()
	leader := openAt(t, t.TempDir(), clock, func(o *Options) { o.SegmentBytes, o.SnapshotEvery = 4096, 150 })
	follower := openFollower(t, t.TempDir(), clock, 0)
	ctx := context.Background()
	r := rand.New(rand.NewSource(7))
	for round := 0; round < 12; round++ {
		randomWorkload(t, leader, clock, r, 10)
		id := "ryw-" + string(rune('a'+round))
		if _, err := leader.Do(ctx, openAcct(id, "USD", Debit), nil); err != nil {
			t.Fatal(err)
		}
		want := leader.Position()
		if follower.Position() >= want {
			t.Fatalf("round %d: the follower is at %d before anything was shipped, the leader at %d", round, follower.Position(), want)
		}
		done := make(chan error, 1)
		go func() {
			wctx, cancel := context.WithTimeout(ctx, 10*time.Second)
			defer cancel()
			if err := follower.WaitPosition(wctx, want); err != nil {
				done <- err
				return
			}
			_, err := follower.Account(id, 0)
			done <- err
		}()
		// Ship in small pieces, so the waiter sees the position move
		// through the records before its own.
		shipInPieces(t, leader, follower, 1+r.Intn(300))
		if err := <-done; err != nil {
			t.Fatalf("round %d: reading the write at %d on the follower: %v", round, want, err)
		}
		if follower.Position() != leader.Position() {
			t.Fatalf("round %d: follower at %d, leader at %d", round, follower.Position(), leader.Position())
		}
		sameState(t, "after a round", leader, follower)
	}
	// A restarted follower starts where its log ends.
	waitSnapshots(follower)
	dir := follower.opts.Dir
	follower.Close()
	follower = openFollower(t, dir, clock, 0)
	if follower.Position() != leader.Position() {
		t.Fatalf("restarted follower at %d, leader at %d", follower.Position(), leader.Position())
	}
}

// shipInPieces is ship with every response cut into whole lines of at most
// about max bytes, checking that the follower's position is the index of
// the newest record it applied.
func shipInPieces(t testing.TB, leader, follower *Ledger, max int) {
	t.Helper()
	for {
		tail, err := follower.LogTail()
		if err != nil {
			t.Fatal(err)
		}
		info, rc, err := leader.ReadLogSegment(tail.First, tail.Bytes)
		if err != nil {
			t.Fatal(err)
		}
		body, err := io.ReadAll(rc)
		rc.Close()
		if err != nil {
			t.Fatal(err)
		}
		if len(body) == 0 {
			if info.Sealed {
				t.Fatalf("segment %d is sealed but the follower has not moved past it", tail.First)
			}
			return
		}
		cut := 0
		for cut < len(body) && (cut == 0 || cut < max) {
			i := 0
			for body[cut+i] != '\n' {
				i++
			}
			cut += i + 1
		}
		if _, err := follower.ApplyShipped(tail.First, tail.Bytes, body[:cut]); err != nil {
			t.Fatal(err)
		}
		st, _ := follower.LogStatus()
		if follower.Position() != st.Next-1 {
			t.Fatalf("follower position %d, its log's newest record %d", follower.Position(), st.Next-1)
		}
	}
}
