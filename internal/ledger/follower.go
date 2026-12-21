package ledger

import (
	"bytes"
	"errors"
	"fmt"

	"github.com/laiwf94/ledgerd/internal/wal"
)

// A follower (Options.Follower) is a read-only copy of a leader. Its log is
// the leader's, byte for byte: the leader ships segments
// (Ledger.ReadLogSegment), and the follower appends what arrives with
// ApplyShipped, which checks each record's checksum and chain link, makes
// the bytes durable and then applies the records to the state exactly as
// recovery replays them. Readers are served throughout, under the same
// lock the leader's writer commits under, so a follower answers every read
// the leader does, as of the records it has applied.
//
// A follower takes no commands and runs no expiry sweep: reservations
// expire when the leader's expiry records arrive, so both sides expire the
// same transfers at the same entries. It writes a snapshot wherever the
// leader's log records one, from its own state at that record, so a
// restart replays no more than the leader's would, and it drops the
// segments that snapshot makes redundant from its own copy. Nothing it
// does adds a byte to its log, so it can resume from its tail after any
// restart and its head always names a record the leader wrote.

// ErrReadOnly refuses a command sent to a follower.
var ErrReadOnly = &Error{Code: CodeReadOnly, Message: "this server is a read-only follower; send writes to the leader"}

// ErrNotFollower is returned by ApplyShipped on a ledger that is not a follower.
var ErrNotFollower = errors.New("the ledger is not a follower")

// IsFollower reports whether the ledger is a follower: it was opened as one
// and has not been promoted.
func (l *Ledger) IsFollower() bool { return l.follower.Load() }

// LogTail returns where the ledger's log ends: its newest segment, that
// segment's length and checksum, the next record's index and the head. A
// follower asks its leader for the bytes of that segment from that length.
func (l *Ledger) LogTail() (wal.Tail, error) {
	if l.log == nil {
		return wal.Tail{}, ErrNoLog
	}
	return l.log.Tail(), nil
}

// ApplyShipped appends bytes the leader shipped from its segment first,
// starting at offset, which must be where this ledger's log ends (LogTail),
// and applies the records in them. b must be whole lines. It returns the
// number of records applied.
//
// Bytes that are damaged or do not continue the log (wal.ErrShipped,
// wal.ErrNotTail) change nothing, and the caller may fetch them again. A
// storage failure, or a record the state cannot apply, stops the follower
// as a failed write stops a leader: Err reports it and a restart recovers
// from what is on disk.
func (l *Ledger) ApplyShipped(first uint64, offset int64, b []byte) (int, error) {
	l.followMu.Lock()
	defer l.followMu.Unlock()
	if !l.follower.Load() {
		return 0, ErrNotFollower
	}
	l.closeMu.RLock()
	closed := l.closed
	l.closeMu.RUnlock()
	if closed {
		return 0, ErrClosed
	}
	if err := l.Err(); err != nil {
		return 0, fmt.Errorf("the follower stopped: %w", err)
	}
	recs, err := l.log.Mirror(first, offset, b)
	if errors.Is(err, wal.ErrBroken) {
		l.halt(err)
	}
	// Records Mirror returns are durable even when it also failed (a seal
	// written but the next segment not started), so the state takes them.
	head, hooks := l.st.head(), l.st.hookGen
	applied := 0
	for _, rec := range recs {
		if aerr := l.applyShipped(rec); aerr != nil {
			aerr = fmt.Errorf("applying the leader's record %d: %w", rec.Index, aerr)
			l.halt(aerr)
			err = aerr
			break
		}
		applied++
		l.setPosition(rec.Index)
	}
	if l.st.head() != head {
		l.wakeEntryWaiters()
	}
	if l.st.hookGen != hooks {
		l.wakeWebhookWaiters()
	}
	if applied > 0 {
		l.pruneIdem()
	}
	return applied, err
}

// applyShipped applies one record of the leader's log.
func (l *Ledger) applyShipped(rec wal.Record) error {
	if !bytes.HasPrefix(rec.Payload, snapRecordPrefix) {
		return l.replay(rec.Payload, rec.Index == 1)
	}
	r, err := decodeRecord(rec.Payload)
	if err != nil {
		return err
	}
	if err := l.replay(rec.Payload, rec.Index == 1); err != nil {
		return err
	}
	l.noteSnapIndex(r.Snap, rec.Index)
	l.followerSnapshot(r, rec.Hash)
	return nil
}

// followerSnapshot writes the state as of the leader's snapshot record r,
// whose line hashes to h, in the background. The state is the leader's at
// that record and the time is the record's, so the snapshot holds what the
// leader's does. If the previous one is still being written this one is
// skipped; the leader's next snapshot record brings another chance.
func (l *Ledger) followerSnapshot(r record, h wal.Hash) {
	if l.opts.SnapshotEvery < 0 {
		return
	}
	select {
	case <-l.snapIdle:
	default:
		l.opts.Logger.Info("skipping a snapshot: the previous one is still being written", "snapshot", r.Snap)
		return
	}
	s := l.capture(r.Snap, r.Time)
	s.chain, s.chained = h, true
	go func() {
		l.saveSnapshot(s)
		l.snapIdle <- struct{}{}
	}()
}
