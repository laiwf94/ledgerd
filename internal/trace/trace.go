// Package trace carries W3C Trace Context (https://www.w3.org/TR/trace-context/)
// through a request: it parses the traceparent header a client sends, starts
// the server's own span under it, and records how long a write spent in each
// stage of the writer, so a log line or a metric exemplar can name the trace
// a slow write belongs to.
package trace

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"time"
)

// TraceID and SpanID are the identifiers of W3C Trace Context. An ID of all
// zero bytes is invalid.
type (
	TraceID [16]byte
	SpanID  [8]byte
)

// IsValid reports whether the ID is not all zeros.
func (t TraceID) IsValid() bool { return t != TraceID{} }

// IsValid reports whether the ID is not all zeros.
func (s SpanID) IsValid() bool { return s != SpanID{} }

// String is the ID in lowercase hex, as traceparent writes it.
func (t TraceID) String() string { return hex.EncodeToString(t[:]) }

// String is the ID in lowercase hex, as traceparent writes it.
func (s SpanID) String() string { return hex.EncodeToString(s[:]) }

// FlagSampled is the sampled bit of trace-flags: the caller may have
// recorded its span, so this one should be recorded too.
const FlagSampled byte = 0x01

// Stage is one stage of a write in the writer.
type Stage int

// The stages a write passes through, in order. Queue is the wait from
// submitting the command until the writer takes its batch; Apply runs the
// batch's commands against the state and encodes its log records; Fsync
// writes and syncs them; Respond publishes the batch to readers and hands
// the reply back to the caller.
const (
	StageQueue Stage = iota
	StageApply
	StageFsync
	StageRespond
	NumStages
)

var stageNames = [NumStages]string{"queue", "apply", "fsync", "respond"}

// String is the stage's name, as metrics and logs label it.
func (s Stage) String() string {
	if s < 0 || s >= NumStages {
		return "unknown"
	}
	return stageNames[s]
}

// Stages holds how long a write spent in each stage.
type Stages struct {
	D [NumStages]time.Duration
	// Synced is set when the write's batch reached the log, so Fsync was
	// measured; a ledger without a log, or a batch with nothing to write,
	// has no fsync stage.
	Synced bool
}

// Span is the server's span for one request: its place in the caller's
// trace and what the request's write cost. Its fields are written by the
// goroutine serving the request only.
type Span struct {
	TraceID TraceID
	SpanID  SpanID // this server's span
	Parent  SpanID // the caller's span; zero when the trace started here
	Flags   byte
	// State is the caller's tracestate header, kept as sent.
	State string
	// Start is when the span began.
	Start time.Time
	// Write is what the request's last write through the ledger cost;
	// Wrote reports there was one.
	Write Stages
	Wrote bool
}

// Sampled reports whether the span is to be recorded.
func (s *Span) Sampled() bool { return s != nil && s.Flags&FlagSampled != 0 }

// TraceSpan lets a *Span stand for itself as a Carrier.
func (s *Span) TraceSpan() *Span { return s }

// Traceparent is the span's traceparent header value, naming this server's
// span as the parent, for a call this server makes on the request's behalf.
func (s *Span) Traceparent() string {
	var b [55]byte
	b[0], b[1], b[2] = '0', '0', '-'
	hex.Encode(b[3:35], s.TraceID[:])
	b[35] = '-'
	hex.Encode(b[36:52], s.SpanID[:])
	b[52] = '-'
	hex.Encode(b[53:55], []byte{s.Flags})
	return string(b[:])
}

// Start begins the server's span for a request carrying the given
// traceparent and tracestate headers. A valid traceparent is continued: the
// span joins its trace under its parent and keeps its flags. Without one, or
// with one that does not parse, a new trace starts here, unsampled. Either
// way the server's span gets a fresh random ID.
func Start(traceparent, tracestate string, now time.Time) Span {
	sp := Span{Start: now}
	if tid, parent, flags, ok := Parse(traceparent); ok {
		sp.TraceID, sp.Parent, sp.Flags = tid, parent, flags
		if len(tracestate) <= maxTracestate {
			sp.State = tracestate
		}
		randomID(sp.SpanID[:])
		return sp
	}
	var b [24]byte
	randomID(b[:])
	copy(sp.TraceID[:], b[:16])
	copy(sp.SpanID[:], b[16:])
	if !sp.TraceID.IsValid() || !sp.SpanID.IsValid() {
		// 2^-64 at worst, but an all-zero ID is invalid by definition.
		sp.TraceID[15], sp.SpanID[7] = 1, 1
	}
	return sp
}

// maxTracestate is the longest tracestate kept: the specification lets a
// receiver drop one longer than 512 characters.
const maxTracestate = 512

func randomID(b []byte) {
	_, _ = rand.Read(b) // crypto/rand.Read never fails on supported platforms
	for _, c := range b {
		if c != 0 {
			return
		}
	}
	b[len(b)-1] = 1
}

// Parse reads a traceparent header value. It follows the specification's
// rules for a receiver: version ff is invalid; version 00 is exactly 55
// characters; a later version may be longer, and is read as far as the
// fields of version 00 when the next character is a dash; every field is
// lowercase hex; and neither ID may be all zeros.
func Parse(h string) (TraceID, SpanID, byte, bool) {
	var tid TraceID
	var sid SpanID
	if len(h) < 55 || h[2] != '-' || h[35] != '-' || h[52] != '-' {
		return tid, sid, 0, false
	}
	var v [1]byte
	if !lowerHex(v[:], h[0:2]) || v[0] == 0xff {
		return tid, sid, 0, false
	}
	switch {
	case v[0] == 0 && len(h) != 55:
		return tid, sid, 0, false
	case v[0] > 0 && len(h) > 55 && h[55] != '-':
		return tid, sid, 0, false
	}
	var f [1]byte
	if !lowerHex(tid[:], h[3:35]) || !lowerHex(sid[:], h[36:52]) || !lowerHex(f[:], h[53:55]) {
		return TraceID{}, SpanID{}, 0, false
	}
	if !tid.IsValid() || !sid.IsValid() {
		return TraceID{}, SpanID{}, 0, false
	}
	return tid, sid, f[0], true
}

// lowerHex decodes s into dst, refusing uppercase hex, which traceparent
// does not allow.
func lowerHex(dst []byte, s string) bool {
	if len(s) != 2*len(dst) {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		if (c < '0' || c > '9') && (c < 'a' || c > 'f') {
			return false
		}
	}
	_, err := hex.Decode(dst, []byte(s))
	return err == nil
}

// Carrier is a value in a context that holds a request's span. The HTTP
// router keeps its per-request state, span included, in the context once,
// and that state is a Carrier, so the span costs no context of its own.
type Carrier interface{ TraceSpan() *Span }

type ctxKey struct{}

// ContextKey is the context key a Carrier is stored under.
var ContextKey any = ctxKey{}

// NewContext returns ctx carrying c.
func NewContext(ctx context.Context, c Carrier) context.Context {
	return context.WithValue(ctx, ContextKey, c)
}

// FromContext returns the span ctx carries, or nil.
func FromContext(ctx context.Context) *Span {
	if c, ok := ctx.Value(ContextKey).(Carrier); ok {
		return c.TraceSpan()
	}
	return nil
}
