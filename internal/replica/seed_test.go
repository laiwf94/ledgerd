package replica

import (
	"bytes"
	"context"
	"errors"
	"math/rand"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/laiwf94/ledgerd/internal/ledger"
	"github.com/laiwf94/ledgerd/internal/metrics"
)

func seedConfig(leader string, reg *metrics.Registry) Config {
	return Config{Leader: leader, Key: key, Poll: 2 * time.Millisecond, MaxBackoff: 20 * time.Millisecond, Metrics: reg}
}

// pastItsStart is a leader that has dropped the start of its log.
func pastItsStart(t *testing.T, wrap func(http.Handler) http.Handler, r *rand.Rand) *leaderNode {
	t.Helper()
	leader := newLeader(t, ledger.Options{SegmentBytes: 4096, SnapshotEvery: 20}, wrap)
	for {
		leader.transfers(40, r)
		if st, _ := leader.l.LogStatus(); st.Segments[0].First > 1 {
			return leader
		}
	}
}

func noStageLeft(t *testing.T, dir string) {
	t.Helper()
	if _, err := os.Stat(filepath.Join(dir, "seed")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("a staging directory was left behind: %v", err)
	}
}

// A new follower of a leader that dropped the start of its log is seeded
// from the leader's snapshot over HTTP and then follows it.
func TestSeedANewFollowerOverHTTP(t *testing.T) {
	r := rand.New(rand.NewSource(31))
	leader := pastItsStart(t, nil, r)
	dir := t.TempDir()
	reg := metrics.New()
	seeded, err := Seed(context.Background(), seedConfig(leader.srv.URL, reg), ledger.Options{Dir: dir})
	if err != nil || !seeded {
		t.Fatalf("Seed = %v, %v", seeded, err)
	}
	noStageLeft(t, dir)
	// Seeded once, it needs no second seed.
	if seeded, err := Seed(context.Background(), seedConfig(leader.srv.URL, reg), ledger.Options{Dir: dir}); err != nil || seeded {
		t.Fatalf("second Seed = %v, %v", seeded, err)
	}
	follower := newFollower(t, dir)
	start(t, follower, leader.srv.URL, nil)
	caughtUp(t, leader.l, follower)
	leader.transfers(40, r)
	caughtUp(t, leader.l, follower)

	var out bytes.Buffer
	reg.Write(&out)
	if !strings.Contains(out.String(), `ledgerd_follower_seeds_total{result="ok"} 1`+"\n") {
		t.Fatalf("the seed was not counted:\n%s", out.String())
	}
}

// A follower that fell behind while following stops and reports it; once
// its ledger is closed, Seed brings it back and it follows again.
func TestFollowerThatFellBehindIsSeededAgain(t *testing.T) {
	r := rand.New(rand.NewSource(32))
	leader := newLeader(t, ledger.Options{SegmentBytes: 4096, SnapshotEvery: 20}, nil)
	leader.transfers(10, r)
	dir := t.TempDir()
	follower := newFollower(t, dir)
	f := start(t, follower, leader.srv.URL, nil)
	caughtUp(t, leader.l, follower)
	f.Close()
	behind, _ := follower.LogTail()
	for {
		leader.transfers(40, r)
		if st, _ := leader.l.LogStatus(); st.Segments[0].First > behind.First {
			break
		}
	}
	f = start(t, follower, leader.srv.URL, nil)
	select {
	case <-f.Behind():
	case <-time.After(10 * time.Second):
		t.Fatalf("Behind never closed; Err = %v", f.Err())
	}
	if f.Err() == nil || !strings.Contains(f.Err().Error(), "must be seeded again") {
		t.Fatalf("Err = %v", f.Err())
	}
	f.Close()
	follower.Close()

	seeded, err := Seed(context.Background(), seedConfig(leader.srv.URL, nil), ledger.Options{Dir: dir})
	if err != nil || !seeded {
		t.Fatalf("Seed = %v, %v", seeded, err)
	}
	follower = newFollower(t, dir)
	start(t, follower, leader.srv.URL, nil)
	leader.transfers(20, r)
	caughtUp(t, leader.l, follower)
}

// Seeding goes on through broken responses, damaged snapshots and a log cut
// short, and never installs what did not check out.
func TestSeedRetriesUntilTheCopyChecksOut(t *testing.T) {
	r := rand.New(rand.NewSource(33))
	var broken atomic.Int64
	var damaged atomic.Int64
	cut := cutter(4, &broken)
	wrap := func(next http.Handler) http.Handler {
		inner := cut(next)
		return http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
			if req.URL.Path == "/v1/replication/snapshot" && damaged.Add(1) <= 2 {
				// Flip a byte in the body, keeping the headers.
				next.ServeHTTP(&flipWriter{ResponseWriter: w, at: 100}, req)
				return
			}
			inner.ServeHTTP(w, req)
		})
	}
	leader := pastItsStart(t, wrap, r)
	dir := t.TempDir()
	reg := metrics.New()
	seeded, err := Seed(context.Background(), seedConfig(leader.srv.URL, reg), ledger.Options{Dir: dir})
	if err != nil || !seeded {
		t.Fatalf("Seed = %v, %v", seeded, err)
	}
	noStageLeft(t, dir)
	var out bytes.Buffer
	reg.Write(&out)
	if strings.Contains(out.String(), `ledgerd_follower_seeds_total{result="failed"} 0`+"\n") ||
		!strings.Contains(out.String(), `ledgerd_follower_seeds_total{result="failed"}`) {
		t.Fatalf("the damaged snapshots were not counted as failed seeds:\n%s", out.String())
	}
	follower := newFollower(t, dir)
	start(t, follower, leader.srv.URL, nil)
	caughtUp(t, leader.l, follower)
}

// flipWriter changes one byte of the body at offset at.
type flipWriter struct {
	http.ResponseWriter
	at int
}

func (f *flipWriter) Write(p []byte) (int, error) {
	if f.at >= 0 && f.at < len(p) {
		q := bytes.Clone(p)
		q[f.at] ^= 0x01
		p = q
	}
	f.at -= len(p)
	return f.ResponseWriter.Write(p)
}

func TestSeedLeavesTheFollowerAloneWhenItCan(t *testing.T) {
	r := rand.New(rand.NewSource(34))

	t.Run("leader keeps segment 1", func(t *testing.T) {
		leader := newLeader(t, ledger.Options{}, nil)
		leader.transfers(5, r)
		dir := t.TempDir()
		if seeded, err := Seed(context.Background(), seedConfig(leader.srv.URL, nil), ledger.Options{Dir: dir}); err != nil || seeded {
			t.Fatalf("Seed = %v, %v", seeded, err)
		}
		if ents, _ := os.ReadDir(dir); len(ents) != 0 {
			t.Fatalf("Seed wrote into the data directory: %v", ents)
		}
	})

	t.Run("leader down", func(t *testing.T) {
		srv := httptest.NewServer(http.NotFoundHandler())
		url := srv.URL
		srv.Close()
		if seeded, err := Seed(context.Background(), seedConfig(url, nil), ledger.Options{Dir: t.TempDir()}); err != nil || seeded {
			t.Fatalf("Seed = %v, %v", seeded, err)
		}
	})

	t.Run("wrong key", func(t *testing.T) {
		leader := newLeader(t, ledger.Options{}, nil)
		cfg := seedConfig(leader.srv.URL, nil)
		cfg.Key = "not-the-key-0123456789"
		if seeded, err := Seed(context.Background(), cfg, ledger.Options{Dir: t.TempDir()}); err != nil || seeded {
			t.Fatalf("Seed = %v, %v", seeded, err)
		}
	})

	t.Run("bad config", func(t *testing.T) {
		if _, err := Seed(context.Background(), Config{Leader: "ftp://x", Key: key}, ledger.Options{Dir: t.TempDir()}); err == nil {
			t.Fatal("Seed took an ftp leader")
		}
	})
}

// A leader whose snapshot answers never check out keeps Seed retrying
// until its context ends, and the follower's data is left alone.
func TestSeedGivesUpWhenItsContextEnds(t *testing.T) {
	r := rand.New(rand.NewSource(35))
	for _, c := range []struct {
		name string
		edit func(w http.ResponseWriter)
	}{
		{"no description", func(w http.ResponseWriter) { w.Header().Del("Ledgerd-Snapshot-Record") }},
		{"record before its segment", func(w http.ResponseWriter) { w.Header().Set("Ledgerd-Snapshot-Segment", "999999") }},
		{"bad checksum", func(w http.ResponseWriter) { w.Header().Set("Ledgerd-Snapshot-Crc32c", "00000000") }},
	} {
		t.Run(c.name, func(t *testing.T) {
			wrap := func(next http.Handler) http.Handler {
				return http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
					if req.URL.Path == "/v1/replication/snapshot" {
						next.ServeHTTP(&headerEditor{ResponseWriter: w, edit: c.edit}, req)
						return
					}
					next.ServeHTTP(w, req)
				})
			}
			leader := pastItsStart(t, wrap, r)
			dir := t.TempDir()
			ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
			defer cancel()
			seeded, err := Seed(ctx, seedConfig(leader.srv.URL, nil), ledger.Options{Dir: dir})
			if seeded || !errors.Is(err, context.DeadlineExceeded) {
				t.Fatalf("Seed = %v, %v", seeded, err)
			}
			noStageLeft(t, dir)
			if start, _ := ledger.LogStart(ledger.Options{Dir: dir}); start != 1 {
				t.Fatalf("the follower's log now starts at %d", start)
			}
		})
	}
}

// headerEditor changes the response headers just before they are sent.
type headerEditor struct {
	http.ResponseWriter
	edit func(http.ResponseWriter)
	done bool
}

func (h *headerEditor) WriteHeader(code int) {
	if !h.done {
		h.done = true
		if code == http.StatusOK {
			h.edit(h.ResponseWriter)
		}
	}
	h.ResponseWriter.WriteHeader(code)
}

func (h *headerEditor) Write(p []byte) (int, error) {
	if !h.done {
		h.WriteHeader(http.StatusOK)
	}
	return h.ResponseWriter.Write(p)
}
