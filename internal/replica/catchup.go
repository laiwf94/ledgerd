package replica

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/laiwf94/ledgerd/internal/ledger"
)

// CatchUp copies the rest of a fenced leader's log into the follower l: it
// asks for what follows l's log, as the following client does, until a
// read brings nothing new, and returns the number of records copied.
//
// A promotion calls it after the old leader confirmed it is fenced at
// epoch (Fence), with the follower's own client stopped. A fenced leader
// appends nothing more, so the first read that brings nothing new ends
// its log, and every write it acknowledged is then in l. Each request
// carries epoch in the Ledger-Epoch header, so a leader that has not been
// fenced yet is fenced by the first one before it answers.
//
// A read cut short is retried with a delay doubling from cfg.Poll to
// cfg.MaxBackoff until ctx ends; a failure that asking again cannot cure
// (a diverged log, a refused key, a segment the leader dropped) or a
// stopped ledger ends it at once. What was copied before an error stays.
func CatchUp(ctx context.Context, l *ledger.Ledger, cfg Config, epoch uint64) (uint64, error) {
	if !l.IsFollower() {
		return 0, ledger.ErrNotFollower
	}
	cfg, err := normalize(cfg)
	if err != nil {
		return 0, err
	}
	c := newClient(cfg)
	c.epoch = func() uint64 { return epoch }
	start := l.Position()
	copied := func() uint64 { return l.Position() - start }
	backoff := time.Duration(0)
	for {
		if err := l.Err(); err != nil {
			return copied(), err
		}
		tail, err := l.LogTail()
		if err != nil {
			return copied(), err
		}
		more, err := c.fetch(ctx, tail, l.ApplyShipped)
		if err == nil {
			if !more {
				return copied(), nil
			}
			backoff = 0
			continue
		}
		var stuck errStuck
		var behind errBehind
		if errors.As(err, &stuck) || errors.As(err, &behind) || l.Err() != nil {
			return copied(), err
		}
		if ctx.Err() != nil {
			return copied(), fmt.Errorf("copying the rest of the old leader's log: %w (last error: %v)", ctx.Err(), err)
		}
		backoff = min(max(2*backoff, cfg.Poll), cfg.MaxBackoff)
		cfg.Logger.Warn("copying the rest of the old leader's log failed; retrying", "error", err.Error(), "retry_in_ms", backoff.Milliseconds())
		t := time.NewTimer(backoff)
		select {
		case <-t.C:
		case <-ctx.Done():
			t.Stop()
			return copied(), fmt.Errorf("copying the rest of the old leader's log: %w (last error: %v)", ctx.Err(), err)
		}
	}
}
