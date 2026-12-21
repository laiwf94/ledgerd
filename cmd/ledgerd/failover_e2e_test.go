package main

import (
	"encoding/json"
	"errors"
	"fmt"
	"math/rand/v2"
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

// switchProxy forwards to a target that can change, and can cut the path,
// as a network partition between a follower and its leader does.
type switchProxy struct {
	target atomic.Pointer[url.URL]
	cut    atomic.Bool
	srv    *httptest.Server
}

func newSwitchProxy(t *testing.T) *switchProxy {
	p := &switchProxy{}
	rp := &httputil.ReverseProxy{
		Rewrite:       func(r *httputil.ProxyRequest) { r.SetURL(p.target.Load()) },
		FlushInterval: -1,
		ErrorHandler: func(w http.ResponseWriter, r *http.Request, err error) {
			http.Error(w, "the leader is unreachable: "+err.Error(), http.StatusBadGateway)
		},
	}
	p.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if p.cut.Load() {
			http.Error(w, "partitioned", http.StatusBadGateway)
			return
		}
		rp.ServeHTTP(w, r)
	}))
	t.Cleanup(p.srv.Close)
	return p
}

func (p *switchProxy) point(t *testing.T, base string) {
	u, err := url.Parse(base)
	if err != nil {
		t.Fatal(err)
	}
	p.target.Store(u)
}

// readySeq returns a server's /readyz position, also when it is fenced.
func readySeq(t *testing.T, base string) (uint64, string) {
	t.Helper()
	_, body := call(t, "GET", base+"/readyz", "")
	var r struct {
		Seq   *uint64 `json:"seq"`
		Role  string  `json:"role"`
		Error struct {
			Seq  *uint64 `json:"seq"`
			Role string  `json:"role"`
		} `json:"error"`
	}
	if err := json.Unmarshal([]byte(body), &r); err != nil {
		t.Fatalf("readyz: %v %s", err, body)
	}
	switch {
	case r.Seq != nil:
		return *r.Seq, r.Role
	case r.Error.Seq != nil:
		return *r.Error.Seq, r.Error.Role
	}
	t.Fatalf("readyz without a seq: %s", body)
	return 0, ""
}

// isFenced reports whether err is a write refused with 421 fenced.
func isFenced(err error) bool {
	var he errHTTP
	return errors.As(err, &he) && strings.Contains(err.Error(), ": 421 ") && strings.Contains(err.Error(), `"fenced"`)
}

// drillSnapshots keeps the drill's whole log on the leader. With the
// end-to-end tests' snapshot every 500 records, the leader would drop the
// segments its cut-off follower still needs, and the follower would have to
// be seeded again from a snapshot rather than promoted, which is a
// different drill (a follower that far behind is not a candidate).
const drillSnapshots = "LEDGERD_SNAPSHOT_EVERY=1000000"

// TestFailoverDrill kills a leader with SIGKILL while eight clients write
// to it, so batches are in flight, and fails over to its follower. The old
// leader comes back on its own disk and clients that do not know of the
// failover go on writing to it, while its follower is cut off from it and
// falls behind. The follower is then promoted: it fences the old leader,
// copies the rest of its log and only then takes writes. The drill proves
// that
//
//   - no acknowledged write is lost: every request the old leader answered,
//     before the kill and after its restart, replays on the new leader with
//     its Idempotency-Key and the original transfer ID, and the new
//     leader's balances are exactly the acknowledged history;
//   - no stale leader write is accepted: from the fence on, the old leader
//     refuses every write with 421 fenced, also after a restart; its log
//     ends one record before the new leader's epoch record, so nothing it
//     wrote is missing from the new leader; and every request it refused
//     is new to the new leader.
func TestFailoverDrill(t *testing.T) {
	const nClients, beforeKill, afterRestart = 8, 1500, 400
	accounts := []string{"cash", "bank", "clearing", "fees", "alice", "bob", "carol", "dave"}
	clients := make([]*e2eClient, nClients)
	for i := range clients {
		clients[i] = &e2eClient{n: i, rng: rand.New(rand.NewPCG(uint64(i), 7)), accounts: accounts, reversed: map[int]bool{}}
	}
	refused := make([]int, nClients)            // the op the old leader refused, or -1
	var inflightKept, inflightLost atomic.Int64 // requests in flight at the kill, as the restarted leader found them
	leaderDir, followerDir := t.TempDir(), t.TempDir()
	proxy := newSwitchProxy(t)
	leader := spawn(t, leaderDir, drillSnapshots)
	proxy.point(t, leader.base)
	for i, a := range accounts {
		normal := []string{"debit", "credit"}[i%2]
		if _, err := send(leader.base, "POST", "/v1/accounts", fmt.Sprintf(`{"id":%q,"currency":"EUR","normal_balance":%q}`, a, normal), ""); err != nil {
			t.Fatal(err)
		}
	}
	follower := spawn(t, followerDir, drillSnapshots, "LEDGERD_FOLLOW="+proxy.srv.URL, "LEDGERD_FOLLOW_KEY="+key, "LEDGERD_FOLLOW_POLL=5ms")

	// write runs every client against base until stop says so or the
	// server stops answering, and counts what was acknowledged.
	write := func(base string, acked *atomic.Int64, gone *atomic.Bool) []error {
		var wg sync.WaitGroup
		var mu sync.Mutex
		var errs []error
		for _, c := range clients {
			refused[c.n] = -1
			wg.Add(1)
			go func() {
				defer wg.Done()
				for {
					if c.acked == len(c.ops) {
						c.next()
					}
					res, err := c.do(base, c.acked)
					switch {
					case err == nil:
						if c.inflight {
							if res.replayed {
								inflightKept.Add(1)
							} else {
								inflightLost.Add(1)
							}
						}
						c.ids[c.acked] = res.id
						c.acked++
						c.inflight = false
						acked.Add(1)
						continue
					case isFenced(err):
						if !c.inflight {
							refused[c.n] = c.acked // never written: the fence refuses a batch whole
						}
					case gone.Load():
						var he errHTTP
						if errors.As(err, &he) {
							mu.Lock()
							errs = append(errs, fmt.Errorf("client %d op %d: %v", c.n, c.acked, err))
							mu.Unlock()
						}
						c.inflight = true // sent, never answered
					default:
						mu.Lock()
						errs = append(errs, fmt.Errorf("client %d op %d (%s): %v", c.n, c.acked, c.ops[c.acked].kind, err))
						mu.Unlock()
					}
					return
				}
			}()
		}
		wg.Wait()
		return errs
	}
	waitAcked := func(what string, acked *atomic.Int64, n int64, done <-chan []error) {
		t.Helper()
		deadline := time.Now().Add(2 * time.Minute)
		for acked.Load() < n {
			select {
			case errs := <-done:
				t.Fatalf("%s: the clients stopped after %d writes: %v", what, acked.Load(), errs)
			default:
			}
			if time.Now().After(deadline) {
				t.Fatalf("%s: only %d writes acknowledged", what, acked.Load())
			}
			time.Sleep(5 * time.Millisecond)
		}
	}

	// 1. Kill the leader in the middle of its batches.
	var acked1 atomic.Int64
	var killed atomic.Bool
	done := make(chan []error, 1)
	go func() { done <- write(leader.base, &acked1, &killed) }()
	waitAcked("before the kill", &acked1, beforeKill, done)
	killed.Store(true)
	leader.kill(t)
	if errs := <-done; len(errs) > 0 {
		t.Fatalf("writes before the kill: %v", errs)
	}
	inflight := 0
	for _, c := range clients {
		if c.inflight {
			inflight++
		}
	}
	select {
	case err := <-follower.done:
		t.Fatalf("the follower exited: %v\n%s", err, follower.stderr)
	default:
	}
	followerSeq, _ := readySeq(t, follower.base)
	t.Logf("killed the leader after %d acknowledged writes with %d in flight; the follower had applied through record %d",
		acked1.Load(), inflight, followerSeq)

	// 2. The old leader restarts on its disk and stale clients go on
	// writing to it; its follower is cut off from it meanwhile.
	proxy.cut.Store(true)
	leader = spawn(t, leaderDir, drillSnapshots)
	proxy.point(t, leader.base)
	var acked2 atomic.Int64
	var never atomic.Bool
	go func() { done <- write(leader.base, &acked2, &never) }()
	waitAcked("after the restart", &acked2, afterRestart, done)
	behind, _ := readySeq(t, follower.base)
	t.Logf("the restarted leader found %d of the requests in flight at the kill written and %d not", inflightKept.Load(), inflightLost.Load())

	// 3. Promote the follower while the stale clients keep writing.
	proxy.cut.Store(false)
	code, body := call(t, "POST", follower.base+"/v1/admin/promote", "")
	if code != 200 {
		t.Fatalf("promote: %d %s", code, body)
	}
	var p struct {
		Epoch     uint64 `json:"epoch"`
		Seq       uint64 `json:"seq"`
		OldLeader struct {
			Fenced   bool   `json:"fenced"`
			CaughtUp bool   `json:"caught_up"`
			Copied   uint64 `json:"records_copied"`
			Error    string `json:"error"`
		} `json:"old_leader"`
	}
	if err := json.Unmarshal([]byte(body), &p); err != nil {
		t.Fatal(err)
	}
	if p.Epoch != 1 || !p.OldLeader.Fenced || !p.OldLeader.CaughtUp || p.OldLeader.Error != "" {
		t.Fatalf("promote: %s", body)
	}
	var errs []error
	select {
	case errs = <-done:
	case <-time.After(time.Minute):
		t.Fatal("the stale clients were not all refused by the fenced leader")
	}
	if len(errs) > 0 {
		t.Fatalf("stale writes: %v", errs)
	}
	nRefused := 0
	for _, c := range clients {
		if refused[c.n] >= 0 {
			nRefused++
		} else if !c.inflight {
			t.Fatalf("client %d stopped without being refused", c.n)
		}
	}
	oldSeq, role := readySeq(t, leader.base)
	if role != "fenced" || oldSeq+1 != p.Seq {
		t.Fatalf("the old leader is %q at record %d; the new leader's epoch record is %d", role, oldSeq, p.Seq)
	}
	// The follower may have copied a little in the instant between the
	// partition healing and the promotion stopping its client.
	if p.OldLeader.Copied > p.Seq-1-behind || p.OldLeader.Copied == 0 {
		t.Fatalf("the promotion copied %d records; the follower was at %d and the old leader ended at %d", p.OldLeader.Copied, behind, oldSeq)
	}
	t.Logf("promoted at epoch %d after %d writes to the restarted leader; the follower was at record %d and copied %d more; %d stale writes refused",
		p.Epoch, acked2.Load(), behind, p.OldLeader.Copied, nRefused)

	// 4. Nothing acknowledged is lost, nothing refused was written.
	for _, c := range clients {
		i := refused[c.n]
		if i < 0 {
			continue
		}
		res, err := c.do(follower.base, i)
		if err != nil || res.replayed {
			t.Fatalf("client %d op %d, refused by the old leader, on the new leader: replayed %v, %v", c.n, i, res.replayed, err)
		}
		c.ids[i] = res.id
		c.acked++
	}
	kept, lost := replayAcknowledged(t, follower.base, clients)
	if kept+lost > 0 {
		t.Logf("requests in flight at the kill, resolved on the new leader: %d found written, %d not", kept, lost)
	}
	compareBalances(t, follower.base, accounts, clients)
	checkInvariants(t, follower.base)

	// The old leader stays fenced, also after a restart.
	for range 2 {
		if _, err := send(leader.base, "POST", "/v1/transfers", `{"currency":"EUR","postings":[
			{"account":"cash","direction":"debit","amount":5},{"account":"bank","direction":"credit","amount":5}]}`, "late"); !isFenced(err) {
			t.Fatalf("a write to the old leader: %v", err)
		}
		leader.stop(t)
		leader = spawn(t, leaderDir, drillSnapshots)
	}
	if seq, _ := readySeq(t, leader.base); seq != oldSeq {
		t.Fatalf("the old leader moved from record %d to %d", oldSeq, seq)
	}
	leader.stop(t)
	follower.stop(t)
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
