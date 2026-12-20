package ledger

import (
	"context"
)

// The position is the index of the newest log record the state reflects.
// Every committed write adds a record (a command, a rejection kept for its
// idempotency key, an expiry or a snapshot marker), so the position moves on
// with every change, including those that add no journal entry, such as
// opening an account. A follower's log is the leader's byte for byte, so a
// position names the same state on both: a client that wrote on the leader
// and read the position back can ask a follower for a read that reflects at
// least that write (WaitPosition).
//
// It is not the journal's sequence (Head): that counts entries, and changes
// to accounts, limits, monitors and webhooks add none.

// Position returns the index of the newest log record the state reflects. A
// read that starts after Position returned p sees every change up to p.
// For an in-memory ledger it counts the records the writer has made.
func (l *Ledger) Position() uint64 { return l.pos.Load() }

// setPosition publishes p as the position, after the state it describes was
// committed, and wakes anyone waiting for it.
func (l *Ledger) setPosition(p uint64) {
	l.pos.Store(p)
	// Paired with WaitPosition, which sets posWait before it loads the
	// position: either it sees p, or this load sees it waiting.
	if l.posWait.Load() {
		l.posMu.Lock()
		if l.posCh != nil {
			close(l.posCh)
			l.posCh = nil
		}
		l.posWait.Store(false)
		l.posMu.Unlock()
	}
}

// WaitPosition returns once the state reflects log record min, or ctx's
// error once ctx ends first. A follower reaches a record when it has
// applied it; a leader once it has committed it.
func (l *Ledger) WaitPosition(ctx context.Context, min uint64) error {
	for {
		if l.pos.Load() >= min {
			return nil
		}
		l.posMu.Lock()
		if l.posCh == nil {
			l.posCh = make(chan struct{})
		}
		ch := l.posCh
		l.posWait.Store(true)
		l.posMu.Unlock()
		if l.pos.Load() >= min {
			return nil
		}
		select {
		case <-ch:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}
