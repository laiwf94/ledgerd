package replica

import (
	"net/http"
	"strconv"
	"time"

	"github.com/laiwf94/ledgerd/internal/metrics"
)

// Replication lag. A follower's position (the index of the newest log
// record its state reflects) names the same record on the leader, since its
// log is the leader's byte for byte, and every segment read the leader
// answers says how far the leader is: its position in Ledger-Seq, and the
// records of the segment read up to the end it sends. So a follower knows,
// as of the most recent answer, how many records it is short, and when it
// last held everything its leader had:
//
//   - Records behind is the leader's position in the newest answer (the
//     larger of Ledger-Seq and the last record the answer's segment holds)
//     less the follower's position now. It goes down as the follower
//     applies what that answer carried, and up with the next answer.
//   - Seconds behind is how long ago the follower last held every record
//     its leader had: the time the newest request was sent whose answer
//     was for the leader's newest segment and whose position the follower
//     has since reached. The leader reads the segment after the request
//     was sent, and its state never runs ahead of its log, so the follower
//     then held at least what the leader's state had when the request was
//     sent: the figure is never less than the true staleness of the
//     follower's state. A follower that keeps up reads about one poll
//     interval plus a round trip; one whose leader stopped answering, or
//     that stopped itself, reads more with every second, which is what an
//     alert needs to see. Before the first answer it counts from Start.
//     An answer for a sealed segment says nothing of what came after it,
//     so it never counts as caught up.
//
// The leader's position is only learnt from answers, so while the leader
// does not answer the records figure stays at what the last answer showed;
// the seconds figure is the one to alert on.

// Lag is how far a follower is behind its leader.
type Lag struct {
	// Records is how many log records the follower is short of the
	// leader's position in the newest answer.
	Records uint64
	// Behind is how long ago the follower last held every record its
	// leader had.
	Behind time.Duration
	// LeaderSeq is the leader's position in the newest answer, 0 before
	// the first.
	LeaderSeq uint64
}

// answer is what a segment read's headers say of the leader.
type answer struct {
	// seq is the leader's position as far as the answer shows it.
	seq uint64
	// newest is set for the leader's newest segment: nothing came after
	// what the answer covers.
	newest bool
}

// readAnswer reads the leader's position from a segment read's headers,
// already checked by segmentHeaders but for the two read here, which are
// optional: a leader without them only gives less to measure.
func readAnswer(h http.Header, first uint64, sealed bool) answer {
	a := answer{newest: !sealed}
	if seq, err := strconv.ParseUint(h.Get(seqHeader), 10, 64); err == nil {
		a.seq = seq
	}
	if n, err := strconv.ParseUint(h.Get(hCount), 10, 64); err == nil && n > 0 && first+n-1 > a.seq {
		a.seq = first + n - 1
	}
	return a
}

// lagState is guarded by Follower.mu.
type lagState struct {
	leaderSeq uint64
	// target and asked are the newest answer for the leader's newest
	// segment: once the follower reaches target it held all the leader had
	// at asked, when that request was sent.
	target uint64
	asked  time.Time
	synced time.Time // when the follower last held all the leader had
	closed bool
}

// leaderAnswered records what a segment read's headers say. Reads are made
// one at a time, so each answer is newer than the one before.
func (f *Follower) leaderAnswered(sent time.Time, a answer) {
	f.mu.Lock()
	f.lag.leaderSeq = a.seq
	if a.newest {
		f.lag.target, f.lag.asked = a.seq, sent
	}
	f.mu.Unlock()
	f.Lag() // an answer showing the follower already there syncs it now
}

// Lag returns how far the follower is behind its leader now.
func (f *Follower) Lag() Lag {
	pos := f.l.Position()
	now := time.Now()
	f.mu.Lock()
	defer f.mu.Unlock()
	st := &f.lag
	if pos >= st.target && st.asked.After(st.synced) {
		st.synced = st.asked
	}
	lag := Lag{Behind: now.Sub(st.synced), LeaderSeq: st.leaderSeq}
	if st.leaderSeq > pos {
		lag.Records = st.leaderSeq - pos
	}
	return lag
}

// registerLag exposes the follower's lag. The series are there while the
// follower runs or has stopped on an error, and gone once it is closed, as
// on promotion, so a server that is no longer a follower raises no lag
// alert.
func (f *Follower) registerLag(m *metrics.Registry) {
	sample := func(v func(Lag) float64) func() []metrics.Sample {
		return func() []metrics.Sample {
			f.mu.Lock()
			closed := f.lag.closed
			f.mu.Unlock()
			if closed {
				return nil
			}
			return []metrics.Sample{{Value: v(f.Lag())}}
		}
	}
	m.GaugeFamily("ledgerd_follower_lag_records",
		"Log records the follower is short of its leader's position in the newest answer.",
		sample(func(l Lag) float64 { return float64(l.Records) }))
	m.GaugeFamily("ledgerd_follower_lag_seconds",
		"Seconds since the follower last held every record its leader had; about one poll interval when keeping up.",
		sample(func(l Lag) float64 { return l.Behind.Seconds() }))
	m.GaugeFamily("ledgerd_follower_leader_seq",
		"The leader's position (Ledger-Seq) in the newest answer the follower had.",
		sample(func(l Lag) float64 { return float64(l.LeaderSeq) }))
}
