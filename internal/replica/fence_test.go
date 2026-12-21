package replica

import (
	"context"
	"math/rand"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/laiwf94/ledgerd/internal/ledger"
)

// A promoted follower tells its old leader of the new epoch, and the old
// leader refuses writes from then on.
func TestFenceTheOldLeader(t *testing.T) {
	leader := newLeader(t, ledger.Options{}, nil)
	leader.transfers(20, rand.New(rand.NewSource(1)))
	b := newFollower(t, "")
	f := start(t, b, leader.srv.URL, nil)
	caughtUp(t, leader.l, b)
	f.Close()
	epoch, err := b.Promote()
	if err != nil || epoch != 1 {
		t.Fatalf("promote: %d %v", epoch, err)
	}
	ctx := context.Background()
	cfg := Config{Leader: leader.srv.URL, Key: key}
	if _, err := Fence(ctx, Config{Leader: leader.srv.URL, Key: "wrong-key-0123456789"}, epoch); err == nil ||
		!strings.Contains(err.Error(), "401") || leader.l.Fenced() {
		t.Fatalf("a fence with the wrong key: %v, fenced %v", err, leader.l.Fenced())
	}
	if _, err := Fence(ctx, cfg, 0); err == nil || leader.l.Fenced() {
		t.Fatalf("a fence at epoch 0: %v", err)
	}
	if ok, err := Fence(ctx, cfg, epoch); !ok || err != nil {
		t.Fatalf("fence: %v %v", ok, err)
	}
	if !leader.l.Fenced() || leader.l.FencedAt() != 1 {
		t.Fatalf("the old leader: fenced %v at %d", leader.l.Fenced(), leader.l.FencedAt())
	}
	if _, err := leader.l.Do(ctx, ledger.Command{CreateAccount: &ledger.AccountSpec{ID: "x", Currency: "USD", NormalBalance: ledger.Debit}}, nil); err == nil {
		t.Fatal("the fenced leader took a write")
	}
	// The old leader at the new epoch is not fenced by it.
	if _, err := b.Fence(1); err != nil || b.Fenced() {
		t.Fatalf("the new leader fenced by its own epoch: %v %v", err, b.Fenced())
	}

	down := httptest.NewServer(http.NotFoundHandler())
	down.Close()
	if _, err := Fence(ctx, Config{Leader: down.URL, Key: key}, epoch); err == nil {
		t.Fatal("fencing a leader that is down succeeded")
	}
	if _, err := Fence(ctx, Config{Leader: "nope", Key: key}, epoch); err == nil {
		t.Fatal("a bad leader URL was accepted")
	}
}

// A follower's requests carry its epoch: a promoted server mistakenly
// pointed back at its old leader fences it with its first request, and
// cannot apply the old leader's log, which no longer continues its own.
func TestFollowerRequestsFenceAStaleLeader(t *testing.T) {
	leader := newLeader(t, ledger.Options{}, nil)
	leader.transfers(10, rand.New(rand.NewSource(2)))
	dir := t.TempDir()
	b := newFollower(t, dir)
	f := start(t, b, leader.srv.URL, nil)
	caughtUp(t, leader.l, b)
	f.Close()
	if _, err := b.Promote(); err != nil {
		t.Fatal(err)
	}
	b.Close()
	// The old leader goes on writing: those records are not in b's log.
	leader.transfers(3, rand.New(rand.NewSource(3)))
	b = newFollower(t, dir)
	if b.Epoch() != 1 {
		t.Fatalf("the promoted server reopened at epoch %d", b.Epoch())
	}
	head := b.Head()
	f = start(t, b, leader.srv.URL, nil)
	deadline := time.Now().Add(10 * time.Second)
	for !leader.l.Fenced() || f.Err() == nil {
		if time.Now().After(deadline) {
			t.Fatalf("the stale leader is not fenced (%v) or the follower took its log (%v)", leader.l.Fenced(), f.Err())
		}
		time.Sleep(5 * time.Millisecond)
	}
	if b.Head() != head {
		t.Fatal("the promoted server applied the stale leader's records")
	}
}
