package ledger

import (
	"context"
	"errors"
	"io"
	"math/rand"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/laiwf94/ledgerd/internal/wal"
)

// ship copies what the leader's log holds past the follower's tail into
// the follower, segment by segment, as the replication client does over
// HTTP, and returns the records applied.
func ship(t testing.TB, leader, follower *Ledger) int {
	t.Helper()
	total := 0
	for {
		tail, err := follower.LogTail()
		if err != nil {
			t.Fatal(err)
		}
		info, r, err := leader.ReadLogSegment(tail.First, tail.Bytes)
		if err != nil {
			t.Fatalf("leader segment %d at %d: %v", tail.First, tail.Bytes, err)
		}
		body, err := io.ReadAll(r)
		r.Close()
		if err != nil {
			t.Fatal(err)
		}
		if len(body) == 0 {
			if info.Sealed {
				t.Fatalf("segment %d is sealed but the follower has not moved past it", tail.First)
			}
			return total
		}
		n, err := follower.ApplyShipped(tail.First, tail.Bytes, body)
		if err != nil {
			t.Fatalf("applying %d bytes of segment %d at %d: %v", len(body), tail.First, tail.Bytes, err)
		}
		total += n
	}
}

func openFollower(t testing.TB, dir string, clock *fakeClock, snapshotEvery int) *Ledger {
	t.Helper()
	return openAt(t, dir, clock, func(o *Options) {
		o.Follower, o.SnapshotEvery = true, snapshotEvery
	})
}

// A follower fed the leader's log holds the leader's state at every point:
// across leader snapshots, segment rolls and drops, leader restarts and
// follower restarts, with readers running all the while.
func TestFollowerMatchesTheLeader(t *testing.T) {
	for seed := int64(1); seed <= 3; seed++ {
		t.Run("", func(t *testing.T) {
			clock := newClock()
			leaderDir, followerDir := t.TempDir(), t.TempDir()
			leaderOpts := func(o *Options) { o.SegmentBytes, o.SnapshotEvery = 4096, 60 }
			leader := openAt(t, leaderDir, clock, leaderOpts)
			follower := openFollower(t, followerDir, clock, 0)
			r := rand.New(rand.NewSource(seed))

			// Readers on the follower while it applies.
			var stop atomic.Bool
			var wg sync.WaitGroup
			reading := func(f *Ledger) {
				wg.Add(1)
				go func() {
					defer wg.Done()
					for !stop.Load() {
						f.Account("a", 0)
						f.Entries(EntryFilter{}, 0, 50)
						f.Stats()
						if v := f.CheckInvariants(); len(v) > 0 {
							t.Errorf("follower invariants: %v", v)
							return
						}
					}
				}()
			}
			reading(follower)
			// Small rounds: the leader keeps only the segments after its
			// second newest snapshot, and a follower must not fall further
			// behind than that.
			for round := 0; round < 48; round++ {
				randomWorkload(t, leader, clock, r, 10)
				ship(t, leader, follower)
				sameState(t, "after a round", leader, follower)
				if follower.Position() != leader.Position() {
					t.Fatalf("follower at position %d, leader at %d", follower.Position(), leader.Position())
				}
				switch round {
				case 16:
					stop.Store(true)
					wg.Wait()
					stop.Store(false)
					if err := follower.Close(); err != nil {
						t.Fatal(err)
					}
					follower = openFollower(t, followerDir, clock, 0)
					sameState(t, "after the follower restarted", leader, follower)
					reading(follower)
				case 30:
					if err := leader.Close(); err != nil { // writes a snapshot record
						t.Fatal(err)
					}
					leader = openAt(t, leaderDir, clock, leaderOpts)
				}
			}
			stop.Store(true)
			wg.Wait()
			waitSnapshots(leader)
			waitSnapshots(follower)

			ls, _ := leader.LogStatus()
			fs, _ := follower.LogStatus()
			if fs.Next != ls.Next || fs.Head != ls.Head {
				t.Fatalf("follower log ends at %d (%s), leader at %d (%s)", fs.Next, fs.Head, ls.Next, ls.Head)
			}
			// Same segments, apart from those the follower dropped behind
			// its own snapshots.
			for _, s := range fs.Segments {
				found := false
				for _, l := range ls.Segments {
					if l == s || (!s.Sealed && l.First == s.First) {
						found = true
					}
				}
				if !found && s.First >= ls.Segments[0].First {
					t.Fatalf("follower segment %+v is not the leader's", s)
				}
			}
			if fs.Segments[0].First == 1 {
				t.Fatal("the follower never dropped a segment behind its snapshots")
			}
			if len(snapshotFiles(t, followerDir)) == 0 {
				t.Fatal("the follower wrote no snapshots")
			}

			// The follower's snapshots and log recover the same state.
			follower.Close()
			follower = openFollower(t, followerDir, clock, 0)
			sameState(t, "follower recovered from its snapshot", leader, follower)
			if v := allChecks(follower); len(v) > 0 {
				t.Fatalf("follower: %v", v)
			}
		})
	}
}

func TestFollowerRefusesCommands(t *testing.T) {
	clock := newClock()
	f := openFollower(t, t.TempDir(), clock, -1)
	if !f.IsFollower() {
		t.Fatal("IsFollower is false")
	}
	ctx := context.Background()
	for _, err := range []error{
		func() error { _, err := f.Do(ctx, openAcct("a", "USD", Debit), nil); return err }(),
		func() error {
			_, err := f.Do(ctx, openAcct("a", "USD", Debit), &Idem{Scope: "s", Key: "k", Hash: [32]byte{1}})
			return err
		}(),
		func() error { _, err := f.ExpireDue(ctx); return err }(),
	} {
		var le *Error
		if !errors.As(err, &le) || le.Code != CodeReadOnly {
			t.Fatalf("command on a follower: %v", err)
		}
	}
	// A key refused on a follower is not left in flight.
	if len(f.inflight) != 0 {
		t.Fatalf("%d keys left in flight", len(f.inflight))
	}
	if st, _ := f.LogStatus(); st.Next != 1 {
		t.Fatalf("a follower that has applied nothing has %d records", st.Next-1)
	}

	if _, err := Open(Options{Follower: true}); err == nil {
		t.Fatal("a follower without a data directory opened")
	}
	leader := openAt(t, t.TempDir(), clock, nil)
	if _, err := leader.ApplyShipped(1, 0, nil); !errors.Is(err, ErrNotFollower) {
		t.Fatalf("ApplyShipped on a leader: %v", err)
	}
	mem := newEnv(t, false)
	if _, err := mem.l.LogTail(); !errors.Is(err, ErrNoLog) {
		t.Fatalf("LogTail in memory: %v", err)
	}
}

// Damaged or misplaced bytes change nothing; a record the state cannot
// apply stops the follower, which keeps serving reads.
func TestFollowerShippingErrors(t *testing.T) {
	clock := newClock()
	leader := openAt(t, t.TempDir(), clock, nil)
	ctx := context.Background()
	for _, c := range modelSetup() {
		leader.Do(ctx, c, nil)
	}
	f := openFollower(t, t.TempDir(), clock, -1)
	info, r, err := leader.ReadLogSegment(1, 0)
	if err != nil {
		t.Fatal(err)
	}
	body, _ := io.ReadAll(r)
	r.Close()

	damaged := append([]byte(nil), body...)
	damaged[len(damaged)/2] ^= 1
	if _, err := f.ApplyShipped(1, 0, damaged); !errors.Is(err, wal.ErrShipped) {
		t.Fatalf("damaged bytes: %v", err)
	}
	if _, err := f.ApplyShipped(1, 10, body); !errors.Is(err, wal.ErrNotTail) {
		t.Fatalf("wrong offset: %v", err)
	}
	if f.Head() != 0 || f.Err() != nil {
		t.Fatalf("refused bytes changed the follower: head %d, err %v", f.Head(), f.Err())
	}
	n, err := f.ApplyShipped(1, 0, body)
	if err != nil || uint64(n) != info.Records {
		t.Fatalf("applied %d of %d: %v", n, info.Records, err)
	}
	sameState(t, "shipped", leader, f)

	tail, _ := f.LogTail()
	bogus := wal.EncodeChained(nil, tail.Head, []byte(`{"t":"nonsense"}`))
	if _, err := f.ApplyShipped(tail.First, tail.Bytes, bogus); err == nil || f.Err() == nil {
		t.Fatalf("a record the state cannot apply: %v, Err %v", err, f.Err())
	}
	if _, err := f.ApplyShipped(tail.First, tail.Bytes+int64(len(bogus)), body[:0]); err == nil {
		t.Fatal("a stopped follower took more bytes")
	}
	if _, err := f.Account("a", 0); err != nil {
		t.Fatalf("reads on a stopped follower: %v", err)
	}
	f.Close()
	if _, err := f.ApplyShipped(1, 0, body); !errors.Is(err, ErrClosed) {
		t.Fatalf("after Close: %v", err)
	}
}
