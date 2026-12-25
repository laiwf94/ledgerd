package trace

import (
	"context"
	"math"
	"strings"
	"testing"
	"time"
)

func TestParse(t *testing.T) {
	const tid, sid = "4bf92f3577b34da6a3ce929d0e0e4736", "00f067aa0ba902b7"
	valid := []struct {
		h     string
		flags byte
	}{
		{"00-" + tid + "-" + sid + "-01", 1},
		{"00-" + tid + "-" + sid + "-00", 0},
		{"00-" + tid + "-" + sid + "-09", 9}, // unknown flags are kept
		// A later version may add fields after a dash.
		{"01-" + tid + "-" + sid + "-01-what-follows", 1},
		{"cc-" + tid + "-" + sid + "-01", 1},
	}
	for _, c := range valid {
		gotT, gotS, flags, ok := Parse(c.h)
		if !ok || gotT.String() != tid || gotS.String() != sid || flags != c.flags {
			t.Errorf("Parse(%q) = %s %s %x %v", c.h, gotT, gotS, flags, ok)
		}
	}
	invalid := []string{
		"",
		"garbage",
		"ff-" + tid + "-" + sid + "-01",       // version ff is invalid
		"00-" + tid + "-" + sid + "-01-extra", // version 00 is exactly 55 characters
		"01-" + tid + "-" + sid + "-01x",      // a later version needs a dash after the flags
		"00-" + strings.ToUpper(tid) + "-" + sid + "-01",             // uppercase hex
		"00-00000000000000000000000000000000-" + sid + "-01",         // zero trace ID
		"00-" + tid + "-0000000000000000-01",                         // zero parent ID
		"00-" + tid[:31] + "g-" + sid + "-01",                        // not hex
		"00-" + tid + "-" + sid + "-0g",                              // flags not hex
		"0g-" + tid + "-" + sid + "-01",                              // version not hex
		"00_" + tid + "-" + sid + "-01",                              // wrong separator
		"00-" + tid + "-" + sid + "_01",                              // wrong separator
		"00-" + tid + sid + "-01-00",                                 // fields run together
		"00-" + tid + "-" + sid + "-1",                               // short
		"00-" + tid + "-" + sid[:15] + "-01" + "0",                   // misplaced dash
		"00-" + tid + "-" + sid + "-01" + strings.Repeat(" ", 1),     // trailing space
		" 00-" + tid + "-" + sid + "-01"[:3],                         // leading space
		"00-" + tid[:16] + "-" + tid[16:] + "-" + sid[:14] + "-0001", // dashes in the wrong places
	}
	for _, h := range invalid {
		if _, _, _, ok := Parse(h); ok {
			t.Errorf("Parse(%q) accepted an invalid traceparent", h)
		}
	}
}

func TestStartContinuesATrace(t *testing.T) {
	now := time.Unix(1700000000, 0)
	h := "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"
	sp := Start(h, "vendor=x", now)
	if sp.TraceID.String() != "4bf92f3577b34da6a3ce929d0e0e4736" || sp.Parent.String() != "00f067aa0ba902b7" {
		t.Fatalf("span %+v did not join the caller's trace", sp)
	}
	if !sp.SpanID.IsValid() || sp.SpanID == sp.Parent {
		t.Fatalf("span ID %s is not a new span", sp.SpanID)
	}
	if !sp.Sampled() || sp.State != "vendor=x" || !sp.Start.Equal(now) {
		t.Fatalf("span %+v lost the caller's flags, state or start", sp)
	}
	// The span passes the trace on with itself as the parent, at version 00.
	tid, parent, flags, ok := Parse(sp.Traceparent())
	if !ok || tid != sp.TraceID || parent != sp.SpanID || flags != FlagSampled {
		t.Fatalf("Traceparent() = %q does not name this span", sp.Traceparent())
	}
	if got := Start("01-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-00-x", "", now); got.Sampled() ||
		!strings.HasPrefix(got.Traceparent(), "00-4bf92f3577b34da6a3ce929d0e0e4736-") {
		t.Fatalf("a later version's trace was not continued at version 00 unsampled: %q", got.Traceparent())
	}
	if long := Start(h, strings.Repeat("a", 513), now); long.State != "" {
		t.Fatal("a tracestate over 512 characters was kept")
	}
}

func TestStartBeginsATrace(t *testing.T) {
	seen := map[TraceID]bool{}
	for _, h := range []string{"", "nonsense", "00-00000000000000000000000000000000-00f067aa0ba902b7-01"} {
		sp := Start(h, "vendor=x", time.Now())
		if !sp.TraceID.IsValid() || !sp.SpanID.IsValid() || sp.Parent.IsValid() {
			t.Fatalf("Start(%q) = %+v", h, sp)
		}
		if sp.Sampled() || sp.State != "" {
			t.Fatalf("a trace begun here is unsampled and has no state, got %+v", sp)
		}
		if seen[sp.TraceID] {
			t.Fatal("two new traces share an ID")
		}
		seen[sp.TraceID] = true
		if _, _, _, ok := Parse(sp.Traceparent()); !ok {
			t.Fatalf("Traceparent() = %q does not parse", sp.Traceparent())
		}
	}
}

func TestRandomIDNeverZero(t *testing.T) {
	b := make([]byte, 8)
	randomID(b)
	if (SpanID{}).IsValid() || (TraceID{}).IsValid() {
		t.Fatal("a zero ID is valid")
	}
	var s SpanID
	copy(s[:], b)
	if !s.IsValid() {
		t.Fatal("randomID gave zeros")
	}
}

func TestContext(t *testing.T) {
	if FromContext(context.Background()) != nil {
		t.Fatal("a span from an empty context")
	}
	sp := &Span{Flags: FlagSampled}
	if FromContext(NewContext(context.Background(), sp)) != sp {
		t.Fatal("the span put in the context is not the one taken out")
	}
	var none *Span
	if none.Sampled() {
		t.Fatal("a nil span is sampled")
	}
}

func TestStageNames(t *testing.T) {
	want := []string{"queue", "apply", "fsync", "respond"}
	for s := range NumStages {
		if s.String() != want[s] {
			t.Errorf("stage %d is %q, want %q", s, s.String(), want[s])
		}
	}
	if Stage(-1).String() != "unknown" || NumStages.String() != "unknown" {
		t.Error("an out-of-range stage has a name")
	}
}

// The sampler keeps the fraction of root traces asked for, decides from
// the trace ID alone, and never overrides a caller's decision.
func TestSampler(t *testing.T) {
	for _, bad := range []float64{-0.1, 1.01, math.NaN(), math.Inf(1)} {
		if _, err := NewSampler(bad); err == nil {
			t.Errorf("ratio %v accepted", bad)
		}
	}
	none, _ := NewSampler(0)
	all, _ := NewSampler(1)
	quarter, _ := NewSampler(0.25)
	half, _ := NewSampler(0.5)
	var top TraceID
	for i := range top {
		top[i] = 0xff
	}
	if none.Sample(top) || !all.Sample(top) || (Sampler{}).Sample(TraceID{15: 1}) {
		t.Fatal("ratio 0 or 1 did not sample none or all")
	}
	const n = 200000
	var q, h int
	for range n {
		sp := Start("", "", time.Now())
		qs, hs := quarter.Sample(sp.TraceID), half.Sample(sp.TraceID)
		if qs && !hs {
			t.Fatal("a trace the lower ratio samples is not sampled by the higher")
		}
		if qs != quarter.Sample(sp.TraceID) {
			t.Fatal("the decision is not a function of the trace ID")
		}
		if qs {
			q++
		}
		if hs {
			h++
		}
	}
	// Binomial standard deviations are about 194 and 224; allow 5.
	if d := q - n/4; d < -1000 || d > 1000 {
		t.Errorf("ratio 0.25 sampled %d of %d", q, n)
	}
	if d := h - n/2; d < -1200 || d > 1200 {
		t.Errorf("ratio 0.5 sampled %d of %d", h, n)
	}

	// Root marks a root span the sampler picks, and leaves a continued one.
	root := Start("", "", time.Now())
	all.Root(&root)
	if !root.Sampled() || root.Traceparent()[53:] != "01" {
		t.Fatal("a root span the sampler picked is not sampled")
	}
	cont := Start("00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-00", "", time.Now())
	all.Root(&cont)
	if cont.Sampled() {
		t.Fatal("the sampler overrode the caller's decision not to sample")
	}
	cont = Start("00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01", "", time.Now())
	none.Root(&cont)
	if !cont.Sampled() {
		t.Fatal("the sampler overrode the caller's decision to sample")
	}
}

// The stages run back to back and end at End.
func TestStageStart(t *testing.T) {
	end := time.Unix(1000, 0)
	s := Stages{End: end, Synced: true}
	s.D = [NumStages]time.Duration{4 * time.Millisecond, time.Millisecond, 3 * time.Millisecond, 2 * time.Millisecond}
	want := []time.Time{end.Add(-10 * time.Millisecond), end.Add(-6 * time.Millisecond), end.Add(-5 * time.Millisecond), end.Add(-2 * time.Millisecond)}
	for st := range NumStages {
		if got := s.StageStart(st); !got.Equal(want[st]) {
			t.Errorf("%s starts at %v, want %v", st, got, want[st])
		}
	}
}
