package replica

import (
	"bufio"
	"bytes"
	"context"
	"net/http"
	"net/http/httptest"
	"os"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/laiwf94/ledgerd/internal/api"
	"github.com/laiwf94/ledgerd/internal/ledger"
	"github.com/laiwf94/ledgerd/internal/metrics"
)

// staller holds back the bodies of segment reads while paused. Headers go
// out at once, so the follower learns the leader's position but cannot
// apply anything.
type staller struct {
	mu   sync.Mutex
	gate chan struct{} // nil while open
}

func (s *staller) pause() {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.gate == nil {
		s.gate = make(chan struct{})
	}
}

func (s *staller) resume() {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.gate != nil {
		close(s.gate)
		s.gate = nil
	}
}

func (s *staller) wait() {
	s.mu.Lock()
	g := s.gate
	s.mu.Unlock()
	if g != nil {
		<-g
	}
}

func (s *staller) wrap(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasPrefix(r.URL.Path, "/v1/replication/segments/") {
			w = &stallWriter{ResponseWriter: w, s: s}
		}
		next.ServeHTTP(w, r)
	})
}

type stallWriter struct {
	http.ResponseWriter
	s *staller
}

func (w *stallWriter) WriteHeader(code int) {
	w.ResponseWriter.WriteHeader(code)
	if f, ok := w.ResponseWriter.(http.Flusher); ok {
		f.Flush()
	}
}

func (w *stallWriter) Write(p []byte) (int, error) {
	if len(p) > 0 {
		w.s.wait()
	}
	return w.ResponseWriter.Write(p)
}

func (w *stallWriter) Unwrap() http.ResponseWriter { return w.ResponseWriter }

func transfer(t *testing.T, l *ledger.Ledger, amount int64) {
	t.Helper()
	if _, err := l.Do(context.Background(), ledger.Command{CreateTransfer: &ledger.TransferSpec{Currency: "USD",
		Postings: []ledger.PostingSpec{{Account: "bank", Direction: ledger.Debit, Amount: amount},
			{Account: "alice", Direction: ledger.Credit, Amount: amount}}}}, nil); err != nil {
		t.Fatal(err)
	}
}

func waitLag(t *testing.T, f *Follower, what string, ok func(Lag) bool) Lag {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for {
		lag := f.Lag()
		if ok(lag) {
			return lag
		}
		if time.Now().After(deadline) {
			t.Fatalf("%s: lag %+v", what, lag)
		}
		time.Sleep(time.Millisecond)
	}
}

// gauge reads one unlabelled series from reg, and whether it is there.
func gauge(reg *metrics.Registry, name string) (float64, bool) {
	var out bytes.Buffer
	reg.Write(&out)
	for _, line := range strings.Split(out.String(), "\n") {
		if v, ok := strings.CutPrefix(line, name+" "); ok {
			f, err := strconv.ParseFloat(v, 64)
			return f, err == nil
		}
	}
	return 0, false
}

// The follower's lag is measured against the position the leader reports
// on every answer: it stays within a bound while the leader writes as fast
// as it can, shows exactly the records held back and a growing staleness
// while the leader's bodies are stalled, and returns to nothing once they
// flow again.
func TestReplicationLagIsMeasuredAndBounded(t *testing.T) {
	stall := &staller{}
	lreg := metrics.New()
	leader := newLeaderWithMetrics(t, ledger.Options{SegmentBytes: 64 << 10}, stall.wrap, lreg)
	t.Cleanup(stall.resume) // before the server closes, which waits for stalled handlers
	follower := newFollower(t, "")
	freg := metrics.New()
	// The follower's own API, for the read metrics the rules use.
	if _, err := api.New(api.Config{Ledger: follower, APIKeys: []string{key}, Metrics: freg}); err != nil {
		t.Fatal(err)
	}
	f := start(t, follower, leader.srv.URL, func(c *Config) { c.Metrics = freg })
	caughtUp(t, leader.l, follower)
	waitLag(t, f, "after catching up", func(l Lag) bool {
		return l.Records == 0 && l.LeaderSeq == leader.l.Position() && l.Behind < 250*time.Millisecond
	})

	// Under a steady write load, about 2,000 transfers a second from four
	// clients, the follower stays within the bound. (Flat out, the race
	// detector slows the follower's one-record-at-a-time apply more than
	// the leader's batches, so an unpaced load measures the detector.)
	const bound = time.Second
	var stop atomic.Bool
	var wg sync.WaitGroup
	var written atomic.Int64
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			tick := time.NewTicker(2 * time.Millisecond)
			defer tick.Stop()
			for j := int64(1); !stop.Load(); j++ {
				<-tick.C
				if _, err := leader.l.Do(context.Background(), ledger.Command{CreateTransfer: &ledger.TransferSpec{Currency: "USD",
					Postings: []ledger.PostingSpec{{Account: "bank", Direction: ledger.Debit, Amount: j},
						{Account: "alice", Direction: ledger.Credit, Amount: j}}}}, nil); err != nil {
					t.Error(err)
					return
				}
				written.Add(1)
			}
		}()
	}
	var worst Lag
	var behindSamples int
	for end := time.Now().Add(1500 * time.Millisecond); time.Now().Before(end); time.Sleep(2 * time.Millisecond) {
		lag := f.Lag()
		worst.Behind = max(worst.Behind, lag.Behind)
		worst.Records = max(worst.Records, lag.Records)
		if lag.Records > 0 {
			behindSamples++
		}
	}
	stop.Store(true)
	wg.Wait()
	t.Logf("%d writes; worst lag %d records, %v; behind in %d samples", written.Load(), worst.Records, worst.Behind, behindSamples)
	if written.Load() < 500 {
		t.Fatalf("only %d writes; the load is too light to measure", written.Load())
	}
	if worst.Behind > bound {
		t.Fatalf("the follower was %v behind under load, over the %v bound", worst.Behind, bound)
	}
	caughtUp(t, leader.l, follower)
	waitLag(t, f, "after the load", func(l Lag) bool {
		return l.Records == 0 && l.LeaderSeq == leader.l.Position() && l.Behind < 250*time.Millisecond
	})

	// Bodies held back: the answers' headers still give the leader's
	// position, so the follower counts exactly what it is short, and the
	// time since it last held everything grows.
	before := follower.Position()
	stall.pause()
	for i := 0; i < 50; i++ {
		transfer(t, leader.l, 7)
	}
	// The follower waits on the first answer whose body is held back,
	// which may have come while the transfers were still being written.
	lag := waitLag(t, f, "while stalled", func(l Lag) bool { return l.LeaderSeq > before })
	seen := lag.LeaderSeq
	if follower.Position() != before || lag.Records != seen-before || seen > leader.l.Position() {
		t.Fatalf("stalled at %d (was %d), leader at %d: lag %+v", follower.Position(), before, leader.l.Position(), lag)
	}
	if v, ok := gauge(freg, "ledgerd_follower_lag_records"); !ok || v != float64(seen-before) {
		t.Fatalf("ledgerd_follower_lag_records = %v (%v), want %d", v, ok, seen-before)
	}
	time.Sleep(300 * time.Millisecond)
	s1, ok := gauge(freg, "ledgerd_follower_lag_seconds")
	if !ok || s1 < 0.3 {
		t.Fatalf("ledgerd_follower_lag_seconds = %v (%v) after a 300ms stall", s1, ok)
	}
	time.Sleep(50 * time.Millisecond)
	if s2, _ := gauge(freg, "ledgerd_follower_lag_seconds"); s2 <= s1 {
		t.Fatalf("ledgerd_follower_lag_seconds went from %v to %v while stalled", s1, s2)
	}
	if v, _ := gauge(freg, "ledgerd_follower_leader_seq"); v != float64(seen) {
		t.Fatalf("ledgerd_follower_leader_seq = %v, want %d", v, seen)
	}
	stall.resume()
	caughtUp(t, leader.l, follower)
	waitLag(t, f, "after the stall", func(l Lag) bool {
		return l.Records == 0 && l.LeaderSeq == leader.l.Position() && l.Behind < 250*time.Millisecond
	})
	if v, _ := gauge(freg, "ledgerd_follower_apply_seconds_count"); v == 0 {
		t.Fatal("no apply times observed")
	}

	checkRules(t, "../../deploy/monitoring/prometheus/replication.rules.yml", freg, lreg)

	// A closed follower, such as a promoted one, has no lag to report.
	f.Close()
	for _, name := range []string{"ledgerd_follower_lag_records", "ledgerd_follower_lag_seconds", "ledgerd_follower_leader_seq"} {
		if v, ok := gauge(freg, name); ok {
			t.Fatalf("%s = %v after Close", name, v)
		}
	}
}

// checkRules checks that every metric the rules file names is exposed by
// one of the registries, and every recording rule it uses is defined.
func checkRules(t *testing.T, path string, regs ...*metrics.Registry) {
	t.Helper()
	exposed := map[string]bool{}
	for _, reg := range regs {
		var out bytes.Buffer
		reg.Write(&out)
		sc := bufio.NewScanner(&out)
		for sc.Scan() {
			line := sc.Text()
			if line == "" || line[0] == '#' {
				continue
			}
			exposed[line[:strings.IndexAny(line, "{ ")]] = true
		}
	}
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	defined := map[string]bool{}
	for _, m := range regexp.MustCompile(`(?m)^\s*- record: (\S+)$`).FindAllSubmatch(b, -1) {
		defined[string(m[1])] = true
	}
	names := map[string]bool{}
	for _, m := range regexp.MustCompile(`\bledgerd_[a-z0-9_]+`).FindAll(b, -1) {
		names[string(m)] = true
	}
	if len(names) < 8 || len(defined) < 4 {
		t.Fatalf("the rules name %d metrics and define %d recording rules; the file is not what this test expects", len(names), len(defined))
	}
	for name := range names {
		if !exposed[name] {
			t.Errorf("the rules use %s, which neither the leader nor the follower exposes", name)
		}
	}
	for _, m := range regexp.MustCompile(`\bledgerd:[a-z0-9_:]+`).FindAll(b, -1) {
		if !defined[string(m)] {
			t.Errorf("the rules use the recording rule %s, which they do not define", m)
		}
	}
	if !bytes.Contains(b, []byte("alert: LedgerdFollowerLagging")) {
		t.Error("the rules lack the lag alert")
	}
}

// Before the leader has answered, the follower counts its staleness from
// its start, so a follower that never reaches its leader shows a growing lag.
func TestLagGrowsWhileTheLeaderDoesNotAnswer(t *testing.T) {
	srv := fakeDown(t)
	follower := newFollower(t, "")
	reg := metrics.New()
	f := start(t, follower, srv, func(c *Config) { c.Metrics = reg })
	time.Sleep(60 * time.Millisecond)
	lag := f.Lag()
	if lag.Records != 0 || lag.LeaderSeq != 0 || lag.Behind < 60*time.Millisecond {
		t.Fatalf("lag %+v before any answer", lag)
	}
	time.Sleep(20 * time.Millisecond)
	if later := f.Lag(); later.Behind <= lag.Behind {
		t.Fatalf("lag went from %v to %v", lag.Behind, later.Behind)
	}
	if f.Err() == nil {
		t.Fatal("no error from a leader that refuses every read")
	}
	if v, ok := gauge(reg, "ledgerd_follower_lag_seconds"); !ok || v < 0.08 {
		t.Fatalf("ledgerd_follower_lag_seconds = %v (%v)", v, ok)
	}
}

// fakeDown is a leader that answers every request 503.
func fakeDown(t *testing.T) string {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, `{"error":{"code":"unavailable","message":"down"}}`, http.StatusServiceUnavailable)
	}))
	t.Cleanup(srv.Close)
	return srv.URL
}
