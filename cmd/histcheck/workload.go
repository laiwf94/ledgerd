package main

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"net/http"
	"time"

	ledgerd "github.com/laiwf94/ledgerd/client/go"
)

// attemptTimeout bounds one attempt of an operation, the client's own
// retries included.
const attemptTimeout = 5 * time.Second

// worker is one client: it issues operations one at a time, each with its
// own Idempotency-Key, and records what came of every one.
type worker struct {
	n        int
	rng      *rand.Rand
	c        *ledgerd.Client
	accounts []string
	abandon  float64 // chance of giving up on an operation after no answer
	pace     <-chan time.Time

	ops   []*Op
	moves []*Op // acknowledged moves not yet reversed
	holds []*Op // acknowledged holds not yet settled
}

// next makes the worker's next operation.
func (w *worker) next() *Op {
	i := w.rng.IntN(len(w.accounts))
	j := (i + 1 + w.rng.IntN(len(w.accounts)-1)) % len(w.accounts)
	o := &Op{
		ID:     fmt.Sprintf("c%d-%d", w.n, len(w.ops)),
		Client: w.n,
		Kind:   kindMove,
		From:   w.accounts[i],
		To:     w.accounts[j],
		Amount: 1 + w.rng.Int64N(10_000),
	}
	switch r := w.rng.IntN(10); {
	case r < 5:
	case r < 7:
		o.Kind = kindHold
	case r < 9:
		if len(w.holds) > 0 {
			k := w.rng.IntN(len(w.holds))
			h := w.holds[k]
			w.holds = append(w.holds[:k], w.holds[k+1:]...)
			o.Kind, o.Parent, o.From, o.To, o.Amount = kindPost, h.ID, h.From, h.To, h.Amount
			if r == 8 {
				o.Kind = kindVoid
			}
		}
	default:
		if len(w.moves) > 0 {
			k := w.rng.IntN(len(w.moves))
			m := w.moves[k]
			w.moves = append(w.moves[:k], w.moves[k+1:]...)
			o.Kind, o.Parent, o.From, o.To, o.Amount = kindReverse, m.ID, m.From, m.To, m.Amount
		}
	}
	w.ops = append(w.ops, o)
	return o
}

// run issues operations until ctx ends. Each operation is driven to an
// answer until drain ends; one still without an answer then is unknown.
func (w *worker) run(ctx, drain context.Context) {
	parents := map[string]string{} // op ID -> its acknowledged transfer
	for ctx.Err() == nil {
		if w.pace != nil {
			select {
			case <-w.pace:
			case <-ctx.Done():
				return
			}
		}
		o := w.next()
		w.exec(drain, o, parents[o.Parent])
		if o.Outcome != outcomeAcked {
			continue
		}
		parents[o.ID] = o.Transfer
		switch o.Kind {
		case kindMove:
			w.moves = append(w.moves, o)
		case kindHold:
			w.holds = append(w.holds, o)
		}
	}
}

// final reports whether an error from the server settles the operation:
// a refusal that a retry with the same key would only repeat.
func final(err error) bool {
	var e *ledgerd.Error
	if !errors.As(err, &e) || e.Status < 400 || e.Status >= 500 {
		return false
	}
	switch e.Status {
	case http.StatusRequestTimeout, http.StatusTooEarly, http.StatusTooManyRequests, 499:
		return false
	case http.StatusConflict:
		return e.Code != "idempotency_in_progress"
	}
	return true
}

// exec drives one operation to an outcome. Every attempt sends the same
// Idempotency-Key, so an attempt after a lost answer gets the stored result
// instead of moving money again.
func (w *worker) exec(ctx context.Context, o *Op, parent string) {
	key := "hc-" + o.ID
	backoff := 50 * time.Millisecond
	for {
		o.Attempts++
		actx, cancel := context.WithTimeout(ctx, attemptTimeout)
		var info ledgerd.ResponseInfo
		tr, err := w.call(actx, o, parent, ledgerd.WithIdempotencyKey(key), ledgerd.WithResponseInfo(&info))
		cancel()
		o.Replayed = info.Replayed
		switch {
		case err == nil:
			o.Outcome, o.Transfer, o.Err = outcomeAcked, tr.ID, ""
			return
		case final(err):
			o.Outcome, o.Err = outcomeRefused, err.Error()
			return
		}
		o.Err = err.Error()
		if ctx.Err() != nil || w.rng.Float64() < w.abandon {
			o.Outcome = outcomeUnknown
			return
		}
		t := time.NewTimer(backoff/2 + time.Duration(w.rng.Int64N(int64(backoff/2)+1)))
		select {
		case <-t.C:
		case <-ctx.Done():
			t.Stop()
		}
		backoff = min(2*backoff, time.Second)
	}
}

func (w *worker) call(ctx context.Context, o *Op, parent string, opts ...ledgerd.CallOption) (*ledgerd.Transfer, error) {
	meta := map[string]string{metaOp: o.ID}
	switch o.Kind {
	case kindMove:
		t := ledgerd.Move(currency, o.From, o.To, o.Amount)
		t.Metadata = meta
		return w.c.CreateTransfer(ctx, t, opts...)
	case kindHold:
		t := ledgerd.Move(currency, o.From, o.To, o.Amount)
		t.Pending, t.TimeoutSeconds, t.Metadata = true, 7*24*3600, meta
		return w.c.CreateTransfer(ctx, t, opts...)
	case kindPost:
		return w.c.PostTransfer(ctx, parent, nil, opts...)
	case kindVoid:
		return w.c.VoidTransfer(ctx, parent, opts...)
	case kindReverse:
		return w.c.ReverseTransfer(ctx, parent, &ledgerd.ReverseRequest{Metadata: meta}, opts...)
	}
	return nil, fmt.Errorf("unknown operation kind %q", o.Kind)
}
