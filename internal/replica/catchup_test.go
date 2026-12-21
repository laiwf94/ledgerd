package replica

import (
	"context"
	"errors"
	"math/rand"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/laiwf94/ledgerd/internal/ledger"
)

// writers run transfers on l from n goroutines until it refuses one, and
// collect the IDs of every transfer it acknowledged.
type writers struct {
	wg    sync.WaitGroup
	mu    sync.Mutex
	acked []string
	errs  []error
	count atomic.Int64
}

func startWriters(l *ledger.Ledger, n int) *writers {
	w := &writers{}
	for i := 0; i < n; i++ {
		w.wg.Add(1)
		go func() {
			defer w.wg.Done()
			for j := 0; ; j++ {
				out, err := l.Do(context.Background(), ledger.Command{CreateTransfer: &ledger.TransferSpec{Currency: "USD",
					Postings: []ledger.PostingSpec{{Account: "bank", Direction: ledger.Debit, Amount: int64(1 + j%97)},
						{Account: "alice", Direction: ledger.Credit, Amount: int64(1 + j%97)}}}}, nil)
				w.mu.Lock()
				if err != nil {
					var le *ledger.Error
					if !errors.As(err, &le) || le.Code != ledger.CodeFenced {
						w.errs = append(w.errs, err)
					}
					w.mu.Unlock()
					return
				}
				w.acked = append(w.acked, out.Transfer.ID)
				w.mu.Unlock()
				w.count.Add(1)
			}
		}()
	}
	return w
}

// A follower that stopped copying while its leader kept writing copies the
// rest of the log once the leader is fenced, through responses cut short,
// so every transfer the leader acknowledged is on the promoted follower,
// and the leader acknowledges nothing after the fence.
func TestCatchUpAfterTheFence(t *testing.T) {
	var broken atomic.Int64
	leader := newLeader(t, ledger.Options{SegmentBytes: 8192}, cutter(5, &broken))
	leader.transfers(40, rand.New(rand.NewSource(5)))
	b := newFollower(t, "")
	f := start(t, b, leader.srv.URL, nil)
	w := startWriters(leader.l, 8)
	for w.count.Load() < 200 {
		time.Sleep(time.Millisecond)
	}
	// The follower is lost from here on: what the leader writes now is
	// not copied until the promotion catches up.
	f.Close()
	for at := w.count.Load(); w.count.Load() < at+500; {
		time.Sleep(time.Millisecond)
	}
	behind, _ := b.LogTail()
	cfg := Config{Leader: leader.srv.URL, Key: key, Poll: time.Millisecond, MaxBackoff: 10 * time.Millisecond}
	ctx := context.Background()
	for {
		ok, err := Fence(ctx, cfg, 1)
		if ok {
			break
		}
		if leader.l.Fenced() {
			break // the answer was cut, but the fence was taken
		}
		t.Logf("fence: %v", err)
	}
	w.wg.Wait()
	if len(w.errs) > 0 {
		t.Fatalf("writers: %v", w.errs)
	}
	copied, err := CatchUp(ctx, b, cfg, 1)
	if err != nil {
		t.Fatalf("catch up: %v", err)
	}
	st, _ := leader.l.LogStatus()
	if behind.Next >= st.Next || copied != st.Next-behind.Next {
		t.Fatalf("copied %d records; the follower was at %d, the leader is at %d", copied, behind.Next, st.Next)
	}
	caughtUp(t, leader.l, b)
	if broken.Load() == 0 {
		t.Fatal("no response was cut; the test needs some")
	}
	if e, err := b.Promote(); err != nil || e != 1 {
		t.Fatalf("promote: %d %v", e, err)
	}
	for _, id := range w.acked {
		if _, err := b.Transfer(id); err != nil {
			t.Fatalf("transfer %s, acknowledged by the old leader, is not on the promoted follower: %v", id, err)
		}
	}
	if got, want := b.Stats().Transfers, leader.l.Stats().Transfers; got != want {
		t.Fatalf("the promoted follower has %d transfers, the old leader %d", got, want)
	}
	if after, _ := leader.l.LogStatus(); after.Next != st.Next {
		t.Fatalf("the fenced leader's log moved from %d to %d", st.Next, after.Next)
	}
	t.Logf("%d transfers acknowledged; %d records copied after the fence; %d responses broken", len(w.acked), copied, broken.Load())
}

// CatchUp's requests carry the new epoch, so a leader that was not fenced
// yet is fenced by the first one; a leader with another history, a refused
// key, a ledger that is not a follower and a leader that never answers end
// it with an error and copy nothing.
func TestCatchUpRefuses(t *testing.T) {
	leader := newLeader(t, ledger.Options{}, nil)
	leader.transfers(15, rand.New(rand.NewSource(6)))
	b := newFollower(t, "")
	cfg := Config{Leader: leader.srv.URL, Key: key, Poll: time.Millisecond, MaxBackoff: 10 * time.Millisecond}
	ctx := context.Background()
	if n, err := CatchUp(ctx, b, cfg, 1); err != nil || n == 0 {
		t.Fatalf("catch up: %d %v", n, err)
	}
	if !leader.l.Fenced() || leader.l.FencedAt() != 1 {
		t.Fatalf("the leader was not fenced by the catch-up: fenced %v at %d", leader.l.Fenced(), leader.l.FencedAt())
	}
	caughtUp(t, leader.l, b)
	if n, err := CatchUp(ctx, b, cfg, 1); err != nil || n != 0 {
		t.Fatalf("a second catch-up: %d %v", n, err)
	}

	other := newLeader(t, ledger.Options{}, nil)
	other.transfers(20, rand.New(rand.NewSource(7)))
	head := b.Head()
	if n, err := CatchUp(ctx, b, Config{Leader: other.srv.URL, Key: key}, 1); err == nil || n != 0 || b.Head() != head {
		t.Fatalf("catching up from another history: %d %v", n, err)
	}
	if _, err := CatchUp(ctx, b, Config{Leader: leader.srv.URL, Key: "wrong-key-0123456789"}, 1); err == nil {
		t.Fatal("a refused key was accepted")
	}
	if _, err := CatchUp(ctx, leader.l, cfg, 2); !errors.Is(err, ledger.ErrNotFollower) {
		t.Fatalf("catching up a leader: %v", err)
	}

	down := httptest.NewServer(http.NotFoundHandler())
	down.Close()
	tctx, cancel := context.WithTimeout(ctx, 100*time.Millisecond)
	defer cancel()
	start := time.Now()
	if _, err := CatchUp(tctx, b, Config{Leader: down.URL, Key: key, Poll: time.Millisecond}, 1); err == nil ||
		!errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("catching up from a leader that is down: %v", err)
	}
	if d := time.Since(start); d > 5*time.Second {
		t.Fatalf("the catch-up outlived its context by %s", d)
	}
}
