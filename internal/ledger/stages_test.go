package ledger

import (
	"context"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/laiwf94/ledgerd/internal/metrics"
	"github.com/laiwf94/ledgerd/internal/trace"
	"github.com/laiwf94/ledgerd/internal/wal"
)

// heldSync is a log file whose Sync, once armed, says it has started and
// then waits to be released, so a test controls how long an fsync takes.
type heldSync struct {
	wal.File
	armed   *atomic.Bool
	started chan struct{}
	release chan struct{}
}

func (h heldSync) Sync() error {
	if h.armed.Load() {
		h.started <- struct{}{}
		<-h.release
	}
	return h.File.Sync()
}

func scrapeOM(t *testing.T, m *metrics.Registry) string {
	t.Helper()
	var b strings.Builder
	if err := m.WriteOpenMetrics(&b); err != nil {
		t.Fatal(err)
	}
	return b.String()
}

func stageCount(t *testing.T, out string, stage trace.Stage) string {
	t.Helper()
	prefix := `ledgerd_write_stage_seconds_count{stage="` + stage.String() + `"} `
	for _, line := range strings.Split(out, "\n") {
		if strings.HasPrefix(line, prefix) {
			return strings.TrimPrefix(line, prefix)
		}
	}
	t.Fatalf("no %s count in:\n%s", stage, out)
	return ""
}

// A slow write is attributed to the stage that was slow: a held fsync
// shows in the fsync stage of the write being synced, and as queueing in
// the write that waited behind it, and the stages of a write account for
// its whole time in Do.
func TestWriteStagesAttributeASlowWrite(t *testing.T) {
	var armed atomic.Bool
	started, release := make(chan struct{}), make(chan struct{})
	m := metrics.New()
	l, err := Open(Options{SweepInterval: -1, SnapshotEvery: -1, Dir: t.TempDir(), Metrics: m,
		WrapFile: func(f wal.File) wal.File { return heldSync{f, &armed, started, release} }})
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	ctx := context.Background()
	for _, c := range []Command{openAcct("a", "USD", Debit), openAcct("b", "USD", Credit)} {
		if _, err := l.Do(ctx, c, nil); err != nil {
			t.Fatal(err)
		}
	}
	first := trace.Start("00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01", "", time.Now())
	second := trace.Start("", "", time.Now()) // unsampled
	type done struct {
		took time.Duration
		err  error
	}
	run := func(sp *trace.Span, ch chan<- done) {
		start := time.Now()
		_, err := l.Do(trace.NewContext(ctx, sp), move(dr("a", 1), cr("b", 1)), nil)
		ch <- done{time.Since(start), err}
	}
	const hold = 40 * time.Millisecond
	armed.Store(true)
	firstDone, secondDone := make(chan done, 1), make(chan done, 1)
	go run(&first, firstDone)
	<-started // the first write's batch is in its fsync
	go run(&second, secondDone)
	time.Sleep(hold) // the second write waits in the queue all this time
	armed.Store(false)
	release <- struct{}{}
	a, b := <-firstDone, <-secondDone
	if a.err != nil || b.err != nil {
		t.Fatal(a.err, b.err)
	}
	for _, c := range []struct {
		name string
		sp   *trace.Span
		took time.Duration
	}{{"first", &first, a.took}, {"second", &second, b.took}} {
		if !c.sp.Wrote || !c.sp.Write.Synced {
			t.Fatalf("%s write: no stages recorded: %+v", c.name, c.sp.Write)
		}
		var sum time.Duration
		for _, d := range c.sp.Write.D {
			if d < 0 {
				t.Fatalf("%s write: negative stage in %v", c.name, c.sp.Write.D)
			}
			sum += d
		}
		if sum > c.took {
			t.Fatalf("%s write: stages add up to %v, more than the %v Do took", c.name, sum, c.took)
		}
		if c.took-sum > 10*time.Millisecond {
			t.Fatalf("%s write: stages add up to %v of the %v Do took", c.name, sum, c.took)
		}
	}
	if d := first.Write.D[trace.StageFsync]; d < hold {
		t.Fatalf("held fsync measured as %v, want at least %v", d, hold)
	}
	if d := second.Write.D[trace.StageQueue]; d < hold {
		t.Fatalf("the write behind the held fsync queued for %v, want at least %v", d, hold)
	}
	if d := second.Write.D[trace.StageFsync]; d >= hold {
		t.Fatalf("the second write's own fsync took %v although it was not held", d)
	}

	out := scrapeOM(t, m)
	// Every write so far (two accounts and two transfers) counts in every stage.
	for st := range trace.NumStages {
		if got := stageCount(t, out, st); got != "4" {
			t.Errorf("stage %s counted %s writes, want 4", st, got)
		}
	}
	// The sampled write is the exemplar of the slow fsync bucket; the
	// unsampled one is no exemplar anywhere.
	var fsyncEx string
	for _, line := range strings.Split(out, "\n") {
		if strings.HasPrefix(line, `ledgerd_write_stage_seconds_bucket{stage="fsync"`) && strings.Contains(line, "# {") {
			fsyncEx = line
		}
	}
	if !strings.Contains(fsyncEx, `trace_id="4bf92f3577b34da6a3ce929d0e0e4736",span_id="`+first.SpanID.String()+`"`) {
		t.Fatalf("the fsync stage has no exemplar for the sampled write:\n%s", out)
	}
	if strings.Contains(out, second.TraceID.String()) {
		t.Fatal("an unsampled write became an exemplar")
	}
}

// A ledger without a log has no fsync stage, and every other stage counts
// each write, including one the state machine refused. A command refused
// before it is queued has no stages.
func TestWriteStagesInMemory(t *testing.T) {
	m := metrics.New()
	l, err := Open(Options{SweepInterval: -1, SnapshotEvery: -1, Metrics: m})
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	ctx := context.Background()
	for _, c := range []Command{openAcct("a", "USD", Debit), openAcct("b", "USD", Credit, "nonneg")} {
		if _, err := l.Do(ctx, c, nil); err != nil {
			t.Fatal(err)
		}
	}
	var sp trace.Span
	if _, err := l.Do(trace.NewContext(ctx, &sp), move(dr("b", 5), cr("a", 5)), nil); err == nil {
		t.Fatal("an overdraft was accepted")
	}
	if !sp.Wrote || sp.Write.Synced || sp.Write.D[trace.StageFsync] != 0 {
		t.Fatalf("refused write in memory: %+v", sp.Write)
	}
	var invalid trace.Span
	if _, err := l.Do(trace.NewContext(ctx, &invalid), move(dr("a", 5)), nil); err == nil {
		t.Fatal("an unbalanced transfer was accepted")
	}
	if invalid.Wrote {
		t.Fatal("a command refused before the writer has stages")
	}
	out := scrapeOM(t, m)
	for st, want := range map[trace.Stage]string{trace.StageQueue: "3", trace.StageApply: "3", trace.StageFsync: "0", trace.StageRespond: "3"} {
		if got := stageCount(t, out, st); got != want {
			t.Errorf("stage %s counted %s writes, want %s", st, got, want)
		}
	}
}
