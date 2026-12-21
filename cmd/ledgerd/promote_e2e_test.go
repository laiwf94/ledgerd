package main

import (
	"encoding/json"
	"fmt"
	"strings"
	"testing"
)

// TestPromoteProcess runs a leader and a follower as processes and promotes
// the follower over POST /v1/admin/promote: it takes writes at epoch 1 and
// tells the old leader, which refuses writes from then on, also after a
// restart. The promoted server, restarted without LEDGERD_FOLLOW, is a
// leader at epoch 1 with every write it acknowledged.
func TestPromoteProcess(t *testing.T) {
	leaderDir, followerDir := t.TempDir(), t.TempDir()
	leader := spawn(t, leaderDir)
	for _, a := range []string{
		`{"id":"bank","currency":"USD","normal_balance":"debit"}`,
		`{"id":"alice","currency":"USD","normal_balance":"credit"}`,
	} {
		if code, body := call(t, "POST", leader.base+"/v1/accounts", a); code != 201 {
			t.Fatalf("account: %d %s", code, body)
		}
	}
	transfer := func(base string, n int) (int, string) {
		return call(t, "POST", base+"/v1/transfers", fmt.Sprintf(`{"currency":"USD","reference":"r-%d","postings":[
			{"account":"bank","direction":"debit","amount":%d},{"account":"alice","direction":"credit","amount":%[2]d}]}`, n, n))
	}
	for i := 1; i <= 20; i++ {
		if code, body := transfer(leader.base, i); code != 201 {
			t.Fatalf("transfer: %d %s", code, body)
		}
	}
	follower := spawn(t, followerDir, "LEDGERD_FOLLOW="+leader.base, "LEDGERD_FOLLOW_KEY="+key, "LEDGERD_FOLLOW_POLL=5ms")
	waitFor(t, leader.base, follower.base)

	// The API key is admin and the test talks over loopback, so it may use
	// /v1/admin without an admin token.
	code, body := call(t, "POST", follower.base+"/v1/admin/promote", "")
	if code != 200 {
		t.Fatalf("promote: %d %s", code, body)
	}
	var p struct {
		Role      string `json:"role"`
		Epoch     uint64 `json:"epoch"`
		OldLeader struct {
			URL      string `json:"url"`
			Fenced   bool   `json:"fenced"`
			CaughtUp bool   `json:"caught_up"`
			Error    string `json:"error"`
		} `json:"old_leader"`
	}
	if err := json.Unmarshal([]byte(body), &p); err != nil {
		t.Fatal(err)
	}
	if p.Role != "leader" || p.Epoch != 1 || p.OldLeader.URL != leader.base || !p.OldLeader.Fenced || !p.OldLeader.CaughtUp {
		t.Fatalf("promote: %s", body)
	}
	if code, body := call(t, "POST", follower.base+"/v1/admin/promote", ""); code != 409 {
		t.Fatalf("promoting twice: %d %s", code, body)
	}
	for i := 21; i <= 30; i++ {
		if code, body := transfer(follower.base, i); code != 201 {
			t.Fatalf("transfer on the promoted server: %d %s", code, body)
		}
	}
	if code, body := transfer(leader.base, 99); code != 421 || !strings.Contains(body, `"fenced"`) {
		t.Fatalf("transfer on the old leader: %d %s", code, body)
	}
	if code, body := call(t, "GET", leader.base+"/readyz", ""); code != 503 || !strings.Contains(body, `"fenced"`) {
		t.Fatalf("readyz of the old leader: %d %s", code, body)
	}

	// Restarts keep both sides where the promotion left them.
	leader.stop(t)
	leader = spawn(t, leaderDir)
	if code, body := transfer(leader.base, 99); code != 421 || !strings.Contains(body, `"fenced"`) {
		t.Fatalf("transfer on the restarted old leader: %d %s", code, body)
	}
	follower.stop(t)
	follower = spawn(t, followerDir)
	head, role := readyHead(t, follower.base)
	if role != "leader" || head != 30 {
		t.Fatalf("the promoted server restarted as %q at head %v", role, head)
	}
	if code, body := call(t, "GET", follower.base+"/readyz", ""); !strings.Contains(body, `"epoch":1`) {
		t.Fatalf("readyz of the promoted server: %d %s", code, body)
	}
	if code, body := transfer(follower.base, 31); code != 201 {
		t.Fatalf("transfer after the restart: %d %s", code, body)
	}
	checkInvariants(t, follower.base)
	follower.stop(t)
	leader.stop(t)
	for dir, want := range map[string]string{
		leaderDir:   "epoch: 0\nfenced: a leader at epoch 1 replaced this one",
		followerDir: "epoch: 1\nresult: sound",
	} {
		var out strings.Builder
		if code := verify([]string{dir}, func(string) string { return "" }, &out, &strings.Builder{}); code != 0 || !strings.Contains(out.String(), want) {
			t.Fatalf("verify %s: exit %d\n%s", dir, code, out.String())
		}
	}
}
