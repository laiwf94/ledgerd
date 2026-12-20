package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// lockedBuffer collects logs written while the test reads them.
type lockedBuffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (l *lockedBuffer) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.Write(p)
}

func (l *lockedBuffer) String() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.String()
}

// segmentsOf returns the first record of the oldest and the newest segment
// a server keeps.
func segmentsOf(t *testing.T, base string) (oldest, newest uint64) {
	t.Helper()
	code, body := call(t, "GET", base+"/v1/replication/segments", "")
	if code != 200 {
		t.Fatalf("segments: %d %s", code, body)
	}
	var st struct {
		First    uint64 `json:"first_index"`
		Segments []struct {
			First uint64 `json:"first"`
		} `json:"segments"`
	}
	if err := json.Unmarshal([]byte(body), &st); err != nil {
		t.Fatal(err)
	}
	return st.First, st.Segments[len(st.Segments)-1].First
}

// TestFollowerSeedsItselfFromTheLeadersSnapshot runs a leader that has
// dropped the start of its log and a new follower, which seeds itself from
// the leader's snapshot at start. Cut off from the leader while the leader
// drops the segment it was copying, the follower closes, seeds itself
// again and serves the leader's reads once more, all in one process.
func TestFollowerSeedsItselfFromTheLeadersSnapshot(t *testing.T) {
	leaderAddr, stopLeader, _ := start(t, map[string]string{"LEDGERD_ADDR": "127.0.0.1:0", "LEDGERD_API_KEYS": key,
		"LEDGERD_DATA_DIR": t.TempDir(), "LEDGERD_SNAPSHOT_EVERY": "20", "LEDGERD_SEGMENT_BYTES": "4096"})
	leader := "http://" + leaderAddr
	for _, a := range []string{
		`{"id":"bank","currency":"USD","normal_balance":"debit"}`,
		`{"id":"alice","currency":"USD","normal_balance":"credit","non_negative":true}`,
	} {
		if code, body := call(t, "POST", leader+"/v1/accounts", a); code != 201 {
			t.Fatalf("account: %d %s", code, body)
		}
	}
	n := 0
	writeUntil := func(done func() bool) {
		for !done() {
			for i := 0; i < 10; i++ {
				n++
				body := fmt.Sprintf(`{"currency":"USD","reference":"r-%d","metadata":{"pad":%q},"postings":[
					{"account":"bank","direction":"debit","amount":%d},{"account":"alice","direction":"credit","amount":%[3]d}]}`,
					n, strings.Repeat("p", n%200), n)
				if code, resp := call(t, "POST", leader+"/v1/transfers", body); code != 201 {
					t.Fatalf("transfer: %d %s", code, resp)
				}
			}
		}
	}
	writeUntil(func() bool { oldest, _ := segmentsOf(t, leader); return oldest > 1 })

	// The follower reaches the leader through a gate the test can close.
	target, _ := url.Parse(leader)
	var closed atomic.Bool
	proxy := httputil.NewSingleHostReverseProxy(target)
	gate := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if closed.Load() {
			http.Error(w, `{"error":{"code":"unavailable","message":"gate closed"}}`, http.StatusServiceUnavailable)
			return
		}
		proxy.ServeHTTP(w, r)
	}))
	defer gate.Close()

	ctx, cancel := context.WithCancel(context.Background())
	addrs := make(chan string, 4)
	done := make(chan error, 1)
	logs := &lockedBuffer{}
	go func() {
		done <- run(ctx, env(map[string]string{"LEDGERD_ADDR": "127.0.0.1:0", "LEDGERD_API_KEYS": key,
			"LEDGERD_DATA_DIR": t.TempDir(), "LEDGERD_SNAPSHOT_EVERY": "20", "LEDGERD_FOLLOW": gate.URL,
			"LEDGERD_FOLLOW_KEY": key, "LEDGERD_FOLLOW_POLL": "5ms"}), logs, func(a string) { addrs <- a })
	}()
	next := func() string {
		t.Helper()
		select {
		case a := <-addrs:
			return "http://" + a
		case err := <-done:
			t.Fatalf("the follower stopped: %v\n%s", err, logs.String())
		case <-time.After(30 * time.Second):
			t.Fatalf("the follower did not serve\n%s", logs.String())
		}
		return ""
	}
	follower := next()
	if !strings.Contains(logs.String(), `"msg":"seeded from the leader's snapshot"`) {
		t.Fatalf("the new follower was not seeded:\n%s", logs.String())
	}
	waitFor(t, leader, follower)
	sameReads(t, leader, follower)

	// Cut off, it falls behind the segments the leader keeps.
	closed.Store(true)
	_, copying := segmentsOf(t, leader)
	writeUntil(func() bool { oldest, _ := segmentsOf(t, leader); return oldest > copying })
	closed.Store(false)
	follower = next()
	if !strings.Contains(logs.String(), "fell behind the oldest segment its leader keeps") {
		t.Fatalf("falling behind was not logged:\n%s", logs.String())
	}
	writeUntil(func() bool { return n%40 == 0 })
	waitFor(t, leader, follower)
	sameReads(t, leader, follower)
	if c := strings.Count(logs.String(), `"msg":"seeded from the leader's snapshot"`); c < 2 {
		t.Fatalf("seeded %d times, want 2:\n%s", c, logs.String())
	}

	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(25 * time.Second):
		t.Fatal("the follower did not stop")
	}
	if err := stopLeader(); err != nil {
		t.Fatal(err)
	}
}
