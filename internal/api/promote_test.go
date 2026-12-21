package api

import (
	"context"
	"io"
	"net/http"
	"strings"
	"testing"

	"github.com/laiwf94/ledgerd/internal/ledger"
)

// shipAll copies what the leader's log holds past the follower's tail.
func shipAll(t *testing.T, leader, follower *fixture) {
	t.Helper()
	for {
		tail, _ := follower.l.LogTail()
		info, r, err := leader.l.ReadLogSegment(tail.First, tail.Bytes)
		if err != nil {
			t.Fatal(err)
		}
		body, _ := io.ReadAll(r)
		r.Close()
		if len(body) == 0 && !info.Sealed {
			return
		}
		if _, err := follower.l.ApplyShipped(tail.First, tail.Bytes, body); err != nil {
			t.Fatal(err)
		}
	}
}

const (
	openCash   = `{"id":"cash","currency":"USD","normal_balance":"debit"}`
	openWallet = `{"id":"wallet","currency":"USD","normal_balance":"credit"}`
)

// A follower promoted over the API takes writes at epoch 1; the old leader,
// told of epoch 1, refuses every write and leaves the load balancer's
// rotation.
func TestPromoteAndFenceOverHTTP(t *testing.T) {
	leader := newFixture(t, nil)
	leader.must(201, "POST", "/v1/accounts", openCash)
	leader.must(201, "POST", "/v1/accounts", openWallet)
	leader.transferN(5)
	fdir := t.TempDir()
	f := newFixture(t, func(o *ledger.Options, _ *Config) { o.Dir, o.Follower = fdir, true })
	shipAll(t, leader, f)
	pos := f.l.Position()

	if ready := f.must(200, "GET", "/readyz", ""); ready["role"] != "follower" || ready["epoch"].(float64) != 0 {
		t.Fatalf("follower readyz: %v", ready)
	}
	for _, c := range []struct{ query, body string }{{"?x=1", ""}, {"", `{"epoch":1}`}, {"", `[]`}} {
		if r := f.call("POST", "/v1/admin/promote"+c.query, c.body); r.status != 400 {
			t.Fatalf("promote with %q %q: %d %s", c.query, c.body, r.status, r.body)
		}
	}
	got := f.must(200, "POST", "/v1/admin/promote", "")
	if got["role"] != "leader" || got["epoch"].(float64) != 1 || uint64(got["seq"].(float64)) != pos+1 || got["old_leader"] != nil {
		t.Fatalf("promote: %v", got)
	}
	if !strings.Contains(f.logs.String(), `"msg":"promoted to leader"`) {
		t.Fatal("the promotion was not logged")
	}
	if r := f.call("POST", "/v1/admin/promote", ""); r.status != 409 || r.code() != "invalid_state" {
		t.Fatalf("promoting twice: %d %s", r.status, r.body)
	}
	if ready := f.must(200, "GET", "/readyz", ""); ready["role"] != "leader" || ready["epoch"].(float64) != 1 {
		t.Fatalf("promoted readyz: %v", ready)
	}
	f.must(201, "POST", "/v1/accounts", `{"id":"after","currency":"USD","normal_balance":"debit"}`)
	f.transferN(3)

	// Fencing the old leader.
	if r := leader.call("POST", "/v1/replication/fence", ""); r.status != 415 {
		t.Fatalf("fence without a body: %d %s", r.status, r.body)
	}
	for _, body := range []string{`{}`, `{"epoch":0}`, `{"epoch":-1}`, `{"epoch":"1"}`, `{"epoch":1,"x":1}`} {
		if r := leader.call("POST", "/v1/replication/fence", body); r.status != 400 {
			t.Fatalf("fence with %q: %d %s", body, r.status, r.body)
		}
	}
	if leader.l.Fenced() {
		t.Fatal("a refused fence request fenced the leader")
	}
	r := leader.call("POST", "/v1/replication/fence", `{"epoch":1}`)
	if r.status != 200 || r.header.Get(EpochHeader) != "0" {
		t.Fatalf("fence: %d %s %v", r.status, r.body, r.header)
	}
	if got := r.json(t); got["fenced"] != true || got["fenced_at"].(float64) != 1 || got["epoch"].(float64) != 0 {
		t.Fatalf("fence: %v", got)
	}
	head := leader.l.Head()
	for _, w := range []struct{ path, body string }{
		{"/v1/accounts", `{"id":"x","currency":"USD","normal_balance":"debit"}`},
		{"/v1/transfers", `{"currency":"USD","postings":[{"account":"cash","direction":"debit","amount":1},{"account":"wallet","direction":"credit","amount":1}]}`},
	} {
		r := leader.call("POST", w.path, w.body, "Idempotency-Key", "k-"+w.path)
		if r.status != http.StatusMisdirectedRequest || r.code() != "fenced" {
			t.Fatalf("POST %s on a fenced leader: %d %s", w.path, r.status, r.body)
		}
	}
	if leader.l.Head() != head {
		t.Fatal("a fenced leader wrote")
	}
	r = leader.call("GET", "/readyz", "")
	if r.status != 503 || r.code() != "fenced" {
		t.Fatalf("readyz of a fenced leader: %d %s", r.status, r.body)
	}
	leader.must200("/v1/accounts/wallet") // reads still work
	if m := string(leader.must200("/metrics")); !strings.Contains(m, "ledgerd_fenced 1") || !strings.Contains(m, "ledgerd_epoch 0") {
		t.Fatal("metrics do not show the fence")
	}
	if m := string(f.must200("/metrics")); !strings.Contains(m, "ledgerd_epoch 1") || !strings.Contains(m, "ledgerd_promotions_total 1") {
		t.Fatal("metrics do not show the promotion")
	}
}

// A replication request carrying a higher epoch fences the server it
// reaches; a lower or equal one changes nothing.
func TestReplicationRequestsCarryTheEpoch(t *testing.T) {
	f := newFixture(t, nil)
	f.must(201, "POST", "/v1/accounts", openCash)
	for _, h := range []string{"x", "-1", "1.5", "123456789012345678901"} {
		if r := f.call("GET", "/v1/replication/segments", "", EpochHeader, h); r.status != 400 {
			t.Fatalf("%s %q: %d %s", EpochHeader, h, r.status, r.body)
		}
	}
	r := f.call("GET", "/v1/replication/segments", "", EpochHeader, "0")
	if r.status != 200 || r.header.Get(EpochHeader) != "0" || f.l.Fenced() {
		t.Fatalf("an equal epoch: %d %v, fenced %v", r.status, r.header, f.l.Fenced())
	}
	f.must(201, "POST", "/v1/accounts", openWallet)
	r = f.call("GET", "/v1/replication/segments/1", "", EpochHeader, "4")
	if r.status != 200 || !f.l.Fenced() || f.l.FencedAt() != 4 {
		t.Fatalf("a higher epoch: %d, fenced %v at %d", r.status, f.l.Fenced(), f.l.FencedAt())
	}
	if r := f.call("POST", "/v1/accounts", `{"id":"x","currency":"USD","normal_balance":"debit"}`); r.code() != "fenced" {
		t.Fatalf("a write after the fence: %d %s", r.status, r.body)
	}
	// The fenced server still ships its log, so a follower can copy all of it.
	if r := f.call("GET", "/v1/replication/snapshot", "", EpochHeader, "2"); r.status != 404 || f.l.FencedAt() != 4 {
		t.Fatalf("snapshot with a lower epoch: %d %s, fenced at %d", r.status, r.body, f.l.FencedAt())
	}
	mem := newFixture(t, func(o *ledger.Options, _ *Config) { o.Dir = "" })
	if r := mem.call("POST", "/v1/replication/fence", `{"epoch":1}`); r.status != 404 {
		t.Fatalf("fencing an in-memory ledger: %d %s", r.status, r.body)
	}
}

// Config.Promote replaces the built-in promotion and reports the old
// leader.
func TestPromoteHook(t *testing.T) {
	var calls int
	var res Promotion
	var err error
	f := newFixture(t, func(_ *ledger.Options, c *Config) {
		c.Promote = func(ctx context.Context) (Promotion, error) {
			calls++
			return res, err
		}
	})
	res = Promotion{Epoch: 3, OldLeader: "http://old:8080", OldLeaderError: "connection refused"}
	got := f.must(200, "POST", "/v1/admin/promote", "")
	ol, _ := got["old_leader"].(map[string]any)
	if got["epoch"].(float64) != 3 || ol["url"] != "http://old:8080" || ol["fenced"] != false || ol["caught_up"] != false ||
		ol["records_copied"] != 0.0 || ol["error"] != "connection refused" {
		t.Fatalf("promote: %v", got)
	}
	res = Promotion{Epoch: 4, OldLeader: "http://old:8080", OldLeaderFenced: true, CaughtUp: true, Copied: 17}
	got = f.must(200, "POST", "/v1/admin/promote", "")
	ol, _ = got["old_leader"].(map[string]any)
	if ol["fenced"] != true || ol["caught_up"] != true || ol["records_copied"] != 17.0 || ol["error"] != nil {
		t.Fatalf("promote after catching up: %v", got)
	}
	res, err = Promotion{}, ledger.ErrAlreadyLeader
	if r := f.call("POST", "/v1/admin/promote", ""); r.status != 409 || r.code() != "invalid_state" {
		t.Fatalf("a refused promotion: %d %s", r.status, r.body)
	}
	if calls != 3 {
		t.Fatalf("the hook ran %d times", calls)
	}
	// Without a hook, a leader refuses.
	g := newFixture(t, nil)
	if r := g.call("POST", "/v1/admin/promote", ""); r.status != 409 || r.code() != "invalid_state" {
		t.Fatalf("promoting a leader: %d %s", r.status, r.body)
	}
}
