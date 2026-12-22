package replica

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"math/rand"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/laiwf94/ledgerd/internal/api"
	"github.com/laiwf94/ledgerd/internal/ledger"
	"github.com/laiwf94/ledgerd/internal/metrics"
	"github.com/laiwf94/ledgerd/internal/wal"
)

const key = "replication-key-0123456789"

type leaderNode struct {
	t   *testing.T
	l   *ledger.Ledger
	srv *httptest.Server
	n   int
}

// newLeader serves a ledger in dir over HTTP. wrap, when set, stands
// between the network and the API, to break responses.
func newLeader(t *testing.T, opts ledger.Options, wrap func(http.Handler) http.Handler) *leaderNode {
	t.Helper()
	return newLeaderWithMetrics(t, opts, wrap, nil)
}

// newLeaderWithMetrics is newLeader with the API's metrics in reg.
func newLeaderWithMetrics(t *testing.T, opts ledger.Options, wrap func(http.Handler) http.Handler, reg *metrics.Registry) *leaderNode {
	t.Helper()
	if opts.Dir == "" {
		opts.Dir = t.TempDir()
	}
	opts.SweepInterval = -1
	l, err := ledger.Open(opts)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { l.Close() })
	s, err := api.New(api.Config{Ledger: l, APIKeys: []string{key}, Metrics: reg})
	if err != nil {
		t.Fatal(err)
	}
	var h http.Handler = s
	if wrap != nil {
		h = wrap(s)
	}
	srv := httptest.NewServer(h)
	t.Cleanup(srv.Close)
	ln := &leaderNode{t: t, l: l, srv: srv}
	for _, a := range []string{
		`{"id":"bank","currency":"USD","normal_balance":"debit"}`,
		`{"id":"alice","currency":"USD","normal_balance":"credit","non_negative":true}`,
		`{"id":"bob","currency":"USD","normal_balance":"credit","non_negative":true}`,
	} {
		ln.post("/v1/accounts", a)
	}
	return ln
}

func (n *leaderNode) post(path, body string) {
	n.t.Helper()
	req, _ := http.NewRequest("POST", n.srv.URL+path, strings.NewReader(body))
	req.Header.Set("Authorization", "Bearer "+key)
	req.Header.Set("Content-Type", "application/json")
	resp, err := n.srv.Client().Do(req)
	if err != nil {
		n.t.Fatal(err)
	}
	b, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode != 201 {
		n.t.Fatalf("POST %s: %d %s", path, resp.StatusCode, b)
	}
}

// transfers writes n transfers, some pending, some with large metadata so
// segments fill quickly.
func (n *leaderNode) transfers(count int, r *rand.Rand) {
	n.t.Helper()
	for i := 0; i < count; i++ {
		n.n++
		pad := strings.Repeat("m", r.Intn(300))
		to := []string{"alice", "bob"}[r.Intn(2)]
		pending := ""
		if r.Intn(4) == 0 {
			pending = `"pending":true,"timeout_seconds":3600,`
		}
		n.post("/v1/transfers", fmt.Sprintf(`{"currency":"USD",%s"reference":"r-%d","metadata":{"pad":%q},"postings":[
			{"account":"bank","direction":"debit","amount":%d},{"account":%q,"direction":"credit","amount":%[4]d}]}`,
			pending, n.n, pad, 1+r.Intn(1000), to))
	}
}

func newFollower(t *testing.T, dir string) *ledger.Ledger {
	t.Helper()
	if dir == "" {
		dir = t.TempDir()
	}
	l, err := ledger.Open(ledger.Options{Dir: dir, Follower: true})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { l.Close() })
	return l
}

func start(t *testing.T, l *ledger.Ledger, leader string, edit func(*Config)) *Follower {
	t.Helper()
	cfg := Config{Leader: leader, Key: key, Poll: 2 * time.Millisecond, MaxBackoff: 20 * time.Millisecond}
	if edit != nil {
		edit(&cfg)
	}
	f, err := Start(l, cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(f.Close)
	return f
}

// caughtUp waits until the follower's log ends where the leader's does.
func caughtUp(t *testing.T, leader, follower *ledger.Ledger) {
	t.Helper()
	want, _ := leader.LogStatus()
	deadline := time.Now().Add(20 * time.Second)
	for {
		// The log moves first, then the state applies what it took; the
		// position covers records that add no journal entry.
		got, _ := follower.LogTail()
		if got.Next == want.Next && got.Head == want.Head && follower.Head() == leader.Head() &&
			follower.Position() == leader.Position() {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("follower at %d (%s), leader at %d (%s)", got.Next, got.Head, want.Next, want.Head)
		}
		time.Sleep(time.Millisecond)
	}
	if leader.Stats().Head != follower.Stats().Head {
		t.Fatalf("journal heads %d and %d", leader.Stats().Head, follower.Stats().Head)
	}
	for _, id := range []string{"bank", "alice", "bob"} {
		a, err1 := leader.Account(id, 0)
		b, err2 := follower.Account(id, 0)
		if err1 != nil || err2 != nil || a.Balance != b.Balance || a.Version != b.Version {
			t.Fatalf("account %s: leader %+v (%v), follower %+v (%v)", id, a, err1, b, err2)
		}
	}
	if _, v := follower.Audit(); len(v) > 0 {
		t.Fatalf("follower invariants: %v", v)
	}
}

func TestFollowerKeepsUpOverHTTP(t *testing.T) {
	leader := newLeader(t, ledger.Options{SegmentBytes: 8192}, nil)
	dir := t.TempDir()
	follower := newFollower(t, dir)
	reg := metrics.New()
	f := start(t, follower, leader.srv.URL+"/", func(c *Config) { c.Metrics = reg })
	r := rand.New(rand.NewSource(1))
	for round := 0; round < 6; round++ {
		leader.transfers(40, r)
		caughtUp(t, leader.l, follower)
	}
	if st, _ := leader.l.LogStatus(); len(st.Segments) < 5 {
		t.Fatalf("only %d segments; the test needs rolls", len(st.Segments))
	}
	if f.Err() != nil {
		t.Fatalf("Err after catching up: %v", f.Err())
	}

	// Stopped and started again, the follower resumes from its own log.
	f.Close()
	follower.Close()
	leader.transfers(30, r)
	follower = newFollower(t, dir)
	start(t, follower, leader.srv.URL, nil)
	leader.transfers(30, r)
	caughtUp(t, leader.l, follower)

	var out bytes.Buffer
	reg.Write(&out)
	for _, m := range []string{"ledgerd_follower_fetches_total{result=\"ok\"}", "ledgerd_follower_records_applied_total", "ledgerd_follower_bytes_applied_total"} {
		if !strings.Contains(out.String(), m+" ") || strings.Contains(out.String(), m+" 0\n") {
			t.Fatalf("metric %s missing or zero:\n%s", m, out.String())
		}
	}
}

// cutter breaks responses: some fail outright, and segment bodies stop
// after a random number of bytes, as a dropped connection does.
func cutter(seed int64, broken *atomic.Int64) func(http.Handler) http.Handler {
	var mu sync.Mutex
	r := rand.New(rand.NewSource(seed))
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
			if !strings.HasPrefix(req.URL.Path, "/v1/replication/") {
				next.ServeHTTP(w, req)
				return
			}
			mu.Lock()
			roll, limit := r.Intn(10), r.Intn(3000)
			mu.Unlock()
			switch {
			case roll == 0:
				broken.Add(1)
				http.Error(w, `{"error":{"code":"unavailable","message":"injected"}}`, http.StatusServiceUnavailable)
			case roll < 5:
				broken.Add(1)
				next.ServeHTTP(&cutWriter{ResponseWriter: w, left: limit}, req)
			default:
				next.ServeHTTP(w, req)
			}
		})
	}
}

type cutWriter struct {
	http.ResponseWriter
	left int
}

func (c *cutWriter) Write(p []byte) (int, error) {
	if len(p) > c.left {
		c.ResponseWriter.Write(p[:c.left])
		c.left = 0
		panic(http.ErrAbortHandler) // drops the connection mid-body
	}
	c.left -= len(p)
	return c.ResponseWriter.Write(p)
}

func TestFollowerResumesAfterBrokenResponses(t *testing.T) {
	var broken atomic.Int64
	leader := newLeader(t, ledger.Options{SegmentBytes: 8192}, cutter(2, &broken))
	follower := newFollower(t, "")
	reg := metrics.New()
	start(t, follower, leader.srv.URL, func(c *Config) { c.Metrics = reg })
	r := rand.New(rand.NewSource(2))
	for round := 0; round < 5; round++ {
		leader.transfers(40, r)
		caughtUp(t, leader.l, follower)
	}
	if broken.Load() == 0 {
		t.Fatal("no response was broken")
	}
	var out bytes.Buffer
	reg.Write(&out)
	if strings.Contains(out.String(), `ledgerd_follower_fetches_total{result="failed"} 0`+"\n") {
		t.Fatal("broken responses were not counted as failed fetches")
	}
}

func TestFollowerReportsWhatItCannotGetPast(t *testing.T) {
	r := rand.New(rand.NewSource(3))
	waitErr := func(t *testing.T, f *Follower, want string) {
		t.Helper()
		deadline := time.Now().Add(10 * time.Second)
		for f.Err() == nil || !strings.Contains(f.Err().Error(), want) {
			if time.Now().After(deadline) {
				t.Fatalf("Err = %v, want one containing %q", f.Err(), want)
			}
			time.Sleep(time.Millisecond)
		}
	}

	t.Run("another history", func(t *testing.T) {
		a := newLeader(t, ledger.Options{}, nil)
		a.transfers(5, r)
		follower := newFollower(t, "")
		f := start(t, follower, a.srv.URL, nil)
		caughtUp(t, a.l, follower)
		f.Close()
		before, _ := follower.LogTail()

		b := newLeader(t, ledger.Options{}, nil)
		b.transfers(20, r)
		f = start(t, follower, b.srv.URL, nil)
		waitErr(t, f, "shipped bytes cannot be appended") // lands inside a line or breaks the chain
		if after, _ := follower.LogTail(); after != before || follower.Err() != nil {
			t.Fatalf("the follower changed: %+v to %+v, Err %v", before, after, follower.Err())
		}
	})

	t.Run("leader behind the follower", func(t *testing.T) {
		a := newLeader(t, ledger.Options{}, nil)
		a.transfers(20, r)
		follower := newFollower(t, "")
		f := start(t, follower, a.srv.URL, nil)
		caughtUp(t, a.l, follower)
		f.Close()
		b := newLeader(t, ledger.Options{}, nil)
		f = start(t, follower, b.srv.URL, nil)
		waitErr(t, f, "out_of_range")
	})

	t.Run("segment dropped by the leader", func(t *testing.T) {
		a := newLeader(t, ledger.Options{SegmentBytes: 4096, SnapshotEvery: 20}, nil)
		a.transfers(120, r)
		if st, _ := a.l.LogStatus(); st.Segments[0].First == 1 {
			t.Fatal("the leader kept its first segment")
		}
		f := start(t, newFollower(t, ""), a.srv.URL, nil)
		waitErr(t, f, "must be seeded again")
	})

	t.Run("wrong key", func(t *testing.T) {
		a := newLeader(t, ledger.Options{}, nil)
		f := start(t, newFollower(t, ""), a.srv.URL, func(c *Config) { c.Key = "not-the-key-0123456789" })
		waitErr(t, f, "401 unauthenticated")
	})

	t.Run("leader that is down", func(t *testing.T) {
		srv := httptest.NewServer(http.NotFoundHandler())
		url := srv.URL
		srv.Close()
		f := start(t, newFollower(t, ""), url, nil)
		waitErr(t, f, "asking the leader for segment 1 at 0")
	})
}

// fakeLeader serves segment 1 as body, with the headers a leader sends.
func fakeLeader(t *testing.T, body []byte, edit func(http.Header), stall chan struct{}) string {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		off, _ := strconv.ParseInt(r.URL.Query().Get("offset"), 10, 64)
		h := w.Header()
		h.Set(hFirst, "1")
		h.Set(hOffset, strconv.FormatInt(off, 10))
		h.Set(hEnd, strconv.Itoa(len(body)))
		h.Set(hSealed, "false")
		h.Set(hCRC, fmt.Sprintf("%08x", wal.CRC32C(0, body)))
		if edit != nil {
			edit(h)
		}
		w.WriteHeader(200)
		if stall != nil {
			w.(http.Flusher).Flush()
			select {
			case <-stall:
			case <-r.Context().Done():
			}
			return
		}
		if off <= int64(len(body)) {
			w.Write(body[off:])
		}
	}))
	t.Cleanup(srv.Close)
	return srv.URL
}

func TestFollowerChecksTheLeadersAnswer(t *testing.T) {
	header, _ := wal.EncodeChained(nil, wal.Hash{}, []byte(`{"t":"header","v":1}`)), 0
	waitErr := func(t *testing.T, f *Follower, want string) {
		t.Helper()
		deadline := time.Now().Add(10 * time.Second)
		for f.Err() == nil || !strings.Contains(f.Err().Error(), want) {
			if time.Now().After(deadline) {
				t.Fatalf("Err = %v, want one containing %q", f.Err(), want)
			}
			time.Sleep(time.Millisecond)
		}
	}

	t.Run("a record the state cannot apply stops the follower", func(t *testing.T) {
		bogus := wal.EncodeChained(nil, wal.Hash{}, []byte(`{"t":"nonsense"}`))
		l := newFollower(t, "")
		f := start(t, l, fakeLeader(t, bogus, nil, nil), nil)
		done := make(chan struct{})
		go func() { <-f.done; close(done) }()
		select {
		case <-done:
		case <-time.After(10 * time.Second):
			t.Fatal("the client kept running after the follower stopped")
		}
		if l.Err() == nil || f.Err() == nil {
			t.Fatalf("ledger Err %v, client Err %v", l.Err(), f.Err())
		}
	})

	t.Run("a checksum that disagrees", func(t *testing.T) {
		l := newFollower(t, "")
		url := fakeLeader(t, header, func(h http.Header) { h.Set(hCRC, "00000000") }, nil)
		f := start(t, l, url, nil)
		waitErr(t, f, "the logs have diverged")
		if l.Err() != nil {
			t.Fatalf("a checksum mismatch stopped the ledger: %v", l.Err())
		}
	})

	t.Run("headers for another segment", func(t *testing.T) {
		url := fakeLeader(t, header, func(h http.Header) { h.Set(hFirst, "7") }, nil)
		waitErr(t, start(t, newFollower(t, ""), url, nil), "got segment 7")
	})

	t.Run("no segment description", func(t *testing.T) {
		url := fakeLeader(t, header, func(h http.Header) { h.Del(hCRC) }, nil)
		waitErr(t, start(t, newFollower(t, ""), url, nil), "lacks a valid segment description")
	})

	t.Run("a body shorter than promised", func(t *testing.T) {
		url := fakeLeader(t, header, func(h http.Header) { h.Set(hEnd, strconv.Itoa(len(header)+10)) }, nil)
		waitErr(t, start(t, newFollower(t, ""), url, nil), "the leader sent")
	})

	t.Run("a stalled response", func(t *testing.T) {
		stall := make(chan struct{})
		defer close(stall)
		url := fakeLeader(t, header, nil, stall)
		f := start(t, newFollower(t, ""), url, func(c *Config) { c.IdleTimeout = 30 * time.Millisecond })
		waitErr(t, f, "context canceled")
	})

	t.Run("a line longer than any record", func(t *testing.T) {
		long := bytes.Repeat([]byte("a"), maxLine+10)
		url := fakeLeader(t, long, nil, nil)
		waitErr(t, start(t, newFollower(t, ""), url, nil), "longer than any record")
	})
}

func TestStartAndParseLeader(t *testing.T) {
	for _, c := range []struct{ in, want string }{
		{"http://leader:8080", "http://leader:8080"},
		{"https://leader/", "https://leader"},
		{"http://leader:8080/ledger/", "http://leader:8080/ledger"},
	} {
		if got, err := ParseLeader(c.in); err != nil || got != c.want {
			t.Fatalf("ParseLeader(%q) = %q, %v", c.in, got, err)
		}
	}
	for _, bad := range []string{"", "leader:8080", "ftp://leader", "http://", "http://u:p@leader", "http://leader?x=1", "http://leader#f", "http://[::1"} {
		if _, err := ParseLeader(bad); err == nil {
			t.Fatalf("ParseLeader(%q) accepted", bad)
		}
	}
	l := newFollower(t, "")
	if _, err := Start(l, Config{Leader: "nope", Key: key}); err == nil {
		t.Fatal("a bad leader URL started")
	}
	if _, err := Start(l, Config{Leader: "http://leader"}); err == nil {
		t.Fatal("no key started")
	}
	leader, err := ledger.Open(ledger.Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer leader.Close()
	if _, err := Start(leader, Config{Leader: "http://leader", Key: key}); !errors.Is(err, ledger.ErrNotFollower) {
		t.Fatalf("a leader started following: %v", err)
	}
}
