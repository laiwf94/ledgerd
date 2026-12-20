package api

import (
	"io"
	"net/http"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/laiwf94/ledgerd/internal/ledger"
)

// seqOf returns a response's Ledger-Seq header, failing when it is absent.
func seqOf(t testing.TB, r resp) uint64 {
	t.Helper()
	v := r.header.Get(seqHeader)
	n, err := strconv.ParseUint(v, 10, 64)
	if err != nil {
		t.Fatalf("Ledger-Seq %q: %v (%d %s)", v, err, r.status, r.body)
	}
	return n
}

func withMinSeq(path string, n uint64) string {
	sep := "?"
	if strings.Contains(path, "?") {
		sep = "&"
	}
	return path + sep + "min_seq=" + strconv.FormatUint(n, 10)
}

// Every response to an admitted request tells the ledger's position. A
// write's is at or after its own log record, so it moves with writes that
// add no journal entry; a read's is the position it was served at.
func TestLedgerSeqHeader(t *testing.T) {
	f := newFixture(t, nil)
	r := f.call("POST", "/v1/accounts", `{"id":"cash","currency":"USD","normal_balance":"debit"}`)
	if r.status != 201 {
		t.Fatalf("%d %s", r.status, r.body)
	}
	opened := seqOf(t, r)
	if opened != f.l.Position() || opened < 2 || f.l.Head() != 0 {
		t.Fatalf("opening an account: Ledger-Seq %d, position %d, head %d", opened, f.l.Position(), f.l.Head())
	}
	f.must(201, "POST", "/v1/accounts", `{"id":"wallet","currency":"USD","normal_balance":"credit"}`)
	r = f.call("POST", "/v1/transfers", `{"currency":"USD","postings":[{"account":"cash","direction":"debit","amount":3},{"account":"wallet","direction":"credit","amount":3}]}`,
		"Idempotency-Key", "t-1")
	moved := seqOf(t, r)
	if r.status != 201 || moved != opened+2 {
		t.Fatalf("a transfer: %d, Ledger-Seq %d after %d", r.status, moved, opened)
	}
	// A replay writes nothing and answers at the position then.
	r = f.call("POST", "/v1/transfers", `{"currency":"USD","postings":[{"account":"cash","direction":"debit","amount":3},{"account":"wallet","direction":"credit","amount":3}]}`,
		"Idempotency-Key", "t-1")
	if r.status != 201 || r.header.Get(replayedHeader) != "true" || seqOf(t, r) != moved {
		t.Fatalf("a replay: %d, Ledger-Seq %s", r.status, r.header.Get(seqHeader))
	}
	// Errors from the ledger and the handlers carry it too.
	if r = f.call("POST", "/v1/accounts", `{"id":"cash","currency":"USD","normal_balance":"debit"}`); r.status != 409 || seqOf(t, r) != moved {
		t.Fatalf("a refused write: %d, Ledger-Seq %s", r.status, r.header.Get(seqHeader))
	}
	for _, p := range []string{"/v1/accounts/wallet", "/v1/accounts/nobody", "/v1/entries?limit=1", "/v1/transfers?bogus=1"} {
		if r = f.call("GET", p, ""); seqOf(t, r) != moved {
			t.Fatalf("GET %s: %d, Ledger-Seq %s, want %d", p, r.status, r.header.Get(seqHeader), moved)
		}
	}
	if ready := f.must(200, "GET", "/readyz", ""); ready["seq"].(float64) != float64(moved) {
		t.Fatalf("readyz: %v", ready)
	}
	// Requests the router does not admit learn nothing of the ledger.
	for _, r := range []resp{
		f.call("GET", "/v1/accounts/wallet", "", "Authorization", "Bearer not-a-key-0123456789"),
		f.call("GET", "/healthz", ""),
		f.call("GET", "/nowhere", ""),
	} {
		if v := r.header.Get(seqHeader); v != "" {
			t.Fatalf("%d %s carries Ledger-Seq %s", r.status, r.body, v)
		}
	}
}

// min_seq works on every read: the handlers never see it, a server at the
// position answers as without it, and one behind answers 503 lagging.
func TestMinSeqOnEveryRead(t *testing.T) {
	f := newFixture(t, func(_ *ledger.Options, c *Config) { c.ReadWait = -1 })
	f.must(201, "POST", "/v1/accounts", `{"id":"t1:a","currency":"USD","normal_balance":"debit"}`)
	pos := f.l.Position()
	reads := 0
	for _, rc := range routeCalls {
		method := rc.pattern[:strings.IndexByte(rc.pattern, ' ')]
		if method != "GET" {
			continue
		}
		reads++
		plain := f.call("GET", rc.path, "")
		for _, at := range []uint64{0, 1, pos} {
			r := f.call("GET", withMinSeq(rc.path, at), "")
			if r.status != plain.status || r.code() != plain.code() || seqOf(t, r) != pos {
				t.Errorf("%s with min_seq=%d: %d %s; without: %d %s", rc.pattern, at, r.status, r.body, plain.status, plain.body)
			}
		}
		r := f.call("GET", withMinSeq(rc.path, pos+5), "")
		e := r.json(t)["error"].(map[string]any)
		if r.status != 503 || e["code"] != "lagging" || e["seq"].(float64) != float64(pos) || e["min_seq"].(float64) != float64(pos+5) ||
			e["lag_records"].(float64) != 5 || r.header.Get("Retry-After") != "1" || seqOf(t, r) != pos || e["request_id"] == "" {
			t.Errorf("%s ahead of the ledger: %d %s", rc.pattern, r.status, r.body)
		}
	}
	if reads < 20 {
		t.Fatalf("only %d read routes", reads)
	}
	// The unauthenticated probes take no part.
	if r := f.call("GET", withMinSeq("/readyz", pos+5), ""); r.status != 200 {
		t.Fatalf("readyz with min_seq: %d %s", r.status, r.body)
	}
	// Writes ignore it: they always run on the newest state.
	if r := f.call("POST", withMinSeq("/v1/accounts", pos+50), `{"id":"t1:b","currency":"USD","normal_balance":"debit"}`); r.status != 201 {
		t.Fatalf("a write with min_seq: %d %s", r.status, r.body)
	}
	if got := f.api.m.Counter("ledgerd_read_lagging_total", "", "").Value(); got == 0 {
		t.Fatal("ledgerd_read_lagging_total did not count")
	}
}

func TestMinSeqParsing(t *testing.T) {
	f := newFixture(t, func(_ *ledger.Options, c *Config) { c.ReadWait = -1 })
	f.must(201, "POST", "/v1/accounts", `{"id":"cash","currency":"USD","normal_balance":"debit"}`)
	f.must(201, "POST", "/v1/accounts", `{"id":"wallet","currency":"USD","normal_balance":"credit"}`)
	pos := strconv.FormatUint(f.l.Position(), 10)
	for _, q := range []string{"min_seq=abc", "min_seq=-1", "min_seq=1.5", "min_seq=", "min_seq=1&min_seq=1", "min_seq=1&min%5Fseq=1",
		"min_seq=9223372036854775809", "min_seq=" + strings.Repeat("0", 65) + "1", "min_seq=%zz"} {
		r := f.call("GET", "/v1/accounts?"+q, "")
		if r.status != 400 || r.code() != "invalid_argument" || !strings.Contains(string(r.body), "min_seq") {
			t.Errorf("%s: %d %s", q, r.status, r.body)
		}
	}
	// The rest of the query reaches the handler as sent, wherever min_seq is.
	for _, q := range []string{"limit=1&min_seq=" + pos, "min_seq=" + pos + "&limit=1", "prefix=w&min%5Fseq=" + pos + "&limit=1", "min_seq=" + pos + "&limit=1&"} {
		page := f.must(200, "GET", "/v1/accounts?"+q, "")
		if n := len(page["accounts"].([]any)); n != 1 {
			t.Errorf("%s: %d accounts", q, n)
		}
	}
	if r := f.call("GET", "/v1/accounts?min_seq="+pos+"&bogus=1", ""); r.status != 400 || !strings.Contains(string(r.body), `\"bogus\"`) {
		t.Errorf("an unknown parameter beside min_seq: %d %s", r.status, r.body)
	}
	// A cursor from a page read without min_seq works with it, and back.
	first := f.must(200, "GET", "/v1/accounts?limit=1", "")
	next := f.must(200, "GET", "/v1/accounts?limit=1&cursor="+first["next_cursor"].(string)+"&min_seq="+pos, "")
	if next["accounts"].([]any)[0].(map[string]any)["id"] != "wallet" {
		t.Errorf("second page with min_seq: %v", next)
	}
	// A parameter that merely contains the name is not it.
	if r := f.call("GET", "/v1/accounts?xmin_seq=1", ""); r.status != 400 || !strings.Contains(string(r.body), "xmin_seq") {
		t.Errorf("xmin_seq: %d %s", r.status, r.body)
	}

	if _, err := New(Config{Ledger: f.l, APIKeys: []string{apiKey}, ReadWait: MaxReadWait + time.Second}); err == nil {
		t.Fatal("a read wait over the cap was accepted")
	}
}

// A client that writes to the leader and reads from a follower with the
// write's Ledger-Seq as min_seq reads its own write: the follower holds the
// read until it has applied that record, or answers 503 with the lag.
func TestFollowerReadYourWrites(t *testing.T) {
	leader := newFixture(t, func(o *ledger.Options, _ *Config) { o.SegmentBytes = 2048 })
	leader.must(201, "POST", "/v1/accounts", `{"id":"cash","currency":"USD","normal_balance":"debit"}`)
	leader.must(201, "POST", "/v1/accounts", `{"id":"wallet","currency":"USD","normal_balance":"credit"}`)
	leader.transferN(10)
	fdir := t.TempDir()
	f := newFixture(t, func(o *ledger.Options, c *Config) { o.Dir, o.Follower = fdir, true; c.ReadWait = 10 * time.Second })
	shipAll := func() {
		for {
			tail, _ := f.l.LogTail()
			info, r, err := leader.l.ReadLogSegment(tail.First, tail.Bytes)
			if err != nil {
				t.Error(err)
				return
			}
			body, _ := io.ReadAll(r)
			r.Close()
			if len(body) == 0 && !info.Sealed {
				return
			}
			if _, err := f.l.ApplyShipped(tail.First, tail.Bytes, body); err != nil {
				t.Error(err)
				return
			}
		}
	}
	shipAll()
	if a, b := seqOf(t, f.call("GET", "/v1/accounts/wallet", "")), seqOf(t, leader.call("GET", "/v1/accounts/wallet", "")); a != b {
		t.Fatalf("caught up: follower at %d, leader at %d", a, b)
	}

	for round := 0; round < 5; round++ {
		// A write that adds no journal entry: only the position shows it.
		id := "acct-" + strconv.Itoa(round)
		w := leader.call("POST", "/v1/accounts", `{"id":"`+id+`","currency":"USD","normal_balance":"debit"}`)
		seq := seqOf(t, w)
		if r := f.call("GET", "/v1/accounts/"+id, ""); r.status != 404 {
			t.Fatalf("the follower has the account before it was shipped: %d", r.status)
		}
		done := make(chan resp, 1)
		go func() { done <- f.call("GET", withMinSeq("/v1/accounts/"+id, seq), "") }()
		time.Sleep(time.Duration(round*10) * time.Millisecond)
		shipAll()
		r := <-done
		if r.status != 200 || r.json(t)["id"] != id || seqOf(t, r) < seq {
			t.Fatalf("round %d: read at min_seq %d: %d %s, Ledger-Seq %s", round, seq, r.status, r.body, r.header.Get(seqHeader))
		}
	}
	if f.api.m.Counter("ledgerd_read_waits_total", "", "").Value() == 0 {
		t.Fatal("no read waited")
	}

	// Behind for longer than the wait: 503 with the lag, after the wait.
	slow := newFixture(t, func(o *ledger.Options, c *Config) {
		o.Dir, o.Follower = t.TempDir(), true
		c.ReadWait = 50 * time.Millisecond
	})
	seq := seqOf(t, leader.call("POST", "/v1/accounts", `{"id":"late","currency":"USD","normal_balance":"debit"}`))
	start := time.Now()
	r := slow.call("GET", withMinSeq("/v1/accounts/late", seq), "")
	if waited := time.Since(start); waited < 50*time.Millisecond {
		t.Fatalf("answered after %s, before the read wait", waited)
	}
	e := r.json(t)["error"].(map[string]any)
	if r.status != http.StatusServiceUnavailable || e["code"] != "lagging" || e["lag_records"].(float64) != float64(seq) ||
		!strings.Contains(e["message"].(string), "after waiting") {
		t.Fatalf("a follower that never catches up: %d %s", r.status, r.body)
	}
}
