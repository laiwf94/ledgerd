package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// readyHead returns a server's /readyz head and role.
func readyHead(t *testing.T, base string) (float64, string) {
	t.Helper()
	code, body := call(t, "GET", base+"/readyz", "")
	if code != 200 {
		t.Fatalf("readyz: %d %s", code, body)
	}
	var r struct {
		Head float64 `json:"head"`
		Role string  `json:"role"`
	}
	json.Unmarshal([]byte(body), &r)
	return r.Head, r.Role
}

// waitFor waits until the follower's journal head reaches the leader's.
func waitFor(t *testing.T, leader, follower string) float64 {
	t.Helper()
	want, _ := readyHead(t, leader)
	deadline := time.Now().Add(30 * time.Second)
	for {
		got, role := readyHead(t, follower)
		if role != "follower" {
			t.Fatalf("follower says it is a %q", role)
		}
		if got == want {
			return got
		}
		if time.Now().After(deadline) {
			t.Fatalf("follower at %v, leader at %v", got, want)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func sameReads(t *testing.T, leader, follower string) {
	t.Helper()
	for _, path := range []string{"/v1/accounts/bank", "/v1/accounts/alice/statement", "/v1/transfers?limit=100", "/v1/entries?limit=100"} {
		c1, b1 := call(t, "GET", leader+path, "")
		c2, b2 := call(t, "GET", follower+path, "")
		if c1 != 200 || c1 != c2 || b1 != b2 {
			t.Fatalf("GET %s: leader %d %s\nfollower %d %s", path, c1, b1, c2, b2)
		}
	}
	checkInvariants(t, follower)
}

// TestFollowerProcess runs a leader and a follower as real processes. The
// follower copies the log while writes land, serves the same reads,
// refuses writes, survives SIGKILL and catches up, writes a snapshot where
// the leader's log records one, and ends with a data directory that
// verifies and holds the leader's segments byte for byte.
func TestFollowerProcess(t *testing.T) {
	leaderDir, followerDir := t.TempDir(), t.TempDir()
	leader := spawn(t, leaderDir, "LEDGERD_SNAPSHOT_EVERY=40")
	for _, a := range []string{
		`{"id":"bank","currency":"USD","normal_balance":"debit"}`,
		`{"id":"alice","currency":"USD","normal_balance":"credit","non_negative":true}`,
	} {
		if code, body := call(t, "POST", leader.base+"/v1/accounts", a); code != 201 {
			t.Fatalf("account: %d %s", code, body)
		}
	}
	n := 0
	write := func(count int) {
		for i := 0; i < count; i++ {
			n++
			body := fmt.Sprintf(`{"currency":"USD","reference":"r-%d","metadata":{"pad":%q},"postings":[
				{"account":"bank","direction":"debit","amount":%d},{"account":"alice","direction":"credit","amount":%[3]d}]}`,
				n, strings.Repeat("p", n%200), n)
			if code, resp := call(t, "POST", leader.base+"/v1/transfers", body); code != 201 {
				t.Fatalf("transfer: %d %s", code, resp)
			}
		}
	}
	followEnv := []string{"LEDGERD_SNAPSHOT_EVERY=40", "LEDGERD_FOLLOW=" + leader.base, "LEDGERD_FOLLOW_KEY=" + key, "LEDGERD_FOLLOW_POLL=5ms"}
	follower := spawn(t, followerDir, followEnv...)
	write(60)
	waitFor(t, leader.base, follower.base)
	sameReads(t, leader.base, follower.base)

	code, body := call(t, "POST", follower.base+"/v1/transfers",
		`{"currency":"USD","postings":[{"account":"bank","direction":"debit","amount":1},{"account":"alice","direction":"credit","amount":1}]}`)
	if code != 421 || !strings.Contains(body, `"read_only"`) {
		t.Fatalf("write to the follower: %d %s", code, body)
	}

	// Killed, the follower restarts from its own log and catches up. It
	// misses fewer records than the leader writes between snapshots, so
	// the leader still holds the segment it stopped in.
	follower.kill(t)
	write(15)
	follower = spawn(t, followerDir, followEnv...)
	write(30)
	waitFor(t, leader.base, follower.base)
	sameReads(t, leader.base, follower.base)

	// The follower wrote a snapshot wherever the leader's log records one.
	if snaps, _ := files(followerDir); len(snaps) == 0 {
		t.Fatal("the follower wrote no snapshot")
	}
	follower.stop(t)

	if code, out := verifyDir(t, followerDir); code != 0 {
		t.Fatalf("verify of the follower's directory: %d %s", code, out)
	}
	// Both dropped the segments behind the same snapshots. The leader is
	// idle, so its files are as the follower last read them.
	_, segs := files(leaderDir)
	_, fsegs := files(followerDir)
	if strings.Join(segs, ",") != strings.Join(fsegs, ",") {
		t.Fatalf("segments: leader %v, follower %v", segs, fsegs)
	}
	if segs[0] == fmt.Sprintf("%020d.seg", 1) {
		t.Fatal("no segment was dropped behind a snapshot")
	}
	for _, s := range segs {
		a, _ := os.ReadFile(filepath.Join(leaderDir, "wal", s))
		b, _ := os.ReadFile(filepath.Join(followerDir, "wal", s))
		if !bytes.Equal(bytes.TrimRight(a, "\x00"), bytes.TrimRight(b, "\x00")) {
			t.Fatalf("segment %s differs", s)
		}
	}
	leader.stop(t)
}
