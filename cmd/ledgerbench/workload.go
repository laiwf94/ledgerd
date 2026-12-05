package main

import (
	"context"
	"fmt"
	"math/rand/v2"
	"strconv"
	"time"
)

// Target is a ledger under test, reduced to the operations every workload
// needs, so the same workload can drive any ledger that can do them.
// Amounts are in minor units of one currency, and every account is
// created without limits, so no transfer a workload makes is refused for
// funds. Implementations must be safe for concurrent use.
type Target interface {
	// Name identifies the target in reports.
	Name() string
	// CreateAccounts opens the accounts with these IDs.
	CreateAccounts(ctx context.Context, ids []string) error
	// Transfer moves amount from debit to credit at once.
	Transfer(ctx context.Context, debit, credit string, amount int64) error
	// Reserve makes a pending (two-phase) transfer and returns its ID.
	Reserve(ctx context.Context, debit, credit string, amount int64) (string, error)
	// Post captures a pending transfer in full.
	Post(ctx context.Context, id string) error
	// Void releases a pending transfer.
	Void(ctx context.Context, id string) error
	// Balance reads an account's balance.
	Balance(ctx context.Context, id string) error
}

// Kinds of request, as reports name them.
const (
	opTransfer = "transfer"
	opReserve  = "reserve"
	opPost     = "post"
	opVoid     = "void"
	opRead     = "read"
)

// Workload is a kind of traffic.
type Workload interface {
	Name() string
	// Accounts are the account IDs the workload needs opened first.
	Accounts() []string
	// Arrival does one unit of work, which was due at due, and records
	// each request it makes. The first request's latency runs from due;
	// a request that had to wait for an earlier one runs from when it
	// could start.
	Arrival(ctx context.Context, t Target, rng *rand.Rand, rec *Recorder, due time.Time)
}

// Workload names accepted by -workload.
var workloadNames = []string{"transfers", "two-phase", "hot", "reads"}

// WorkloadConfig shapes the traffic.
type WorkloadConfig struct {
	// Accounts is how many accounts transfers pick from.
	Accounts int
	// Prefix starts every account ID, so runs against one ledger do not
	// collide.
	Prefix string
	// Hot is how many of the accounts are hot, and HotShare the fraction
	// of transfers in the hot workload that touch one of them.
	Hot      int
	HotShare float64
	// VoidShare is the fraction of two-phase transfers voided rather than
	// posted.
	VoidShare float64
	// MaxAmount bounds each transfer's amount, drawn from 1 to MaxAmount.
	MaxAmount int64
}

// NewWorkload returns the named workload.
func NewWorkload(name string, c WorkloadConfig) (Workload, error) {
	if c.Accounts < 2 {
		return nil, fmt.Errorf("need at least 2 accounts, have %d", c.Accounts)
	}
	if c.MaxAmount < 1 {
		return nil, fmt.Errorf("max amount must be at least 1")
	}
	ids := make([]string, c.Accounts)
	for i := range ids {
		ids[i] = c.Prefix + strconv.Itoa(i)
	}
	base := pairs{ids: ids, max: c.MaxAmount}
	switch name {
	case "transfers":
		return &transfers{base}, nil
	case "two-phase":
		if c.VoidShare < 0 || c.VoidShare > 1 {
			return nil, fmt.Errorf("void share must be from 0 to 1, have %g", c.VoidShare)
		}
		return &twoPhase{pairs: base, voidShare: c.VoidShare}, nil
	case "hot":
		if c.Hot < 1 || c.Hot >= c.Accounts {
			return nil, fmt.Errorf("hot accounts must be at least 1 and fewer than the %d accounts, have %d", c.Accounts, c.Hot)
		}
		if c.HotShare < 0 || c.HotShare > 1 {
			return nil, fmt.Errorf("hot share must be from 0 to 1, have %g", c.HotShare)
		}
		return &hot{pairs: base, hot: c.Hot, share: c.HotShare}, nil
	case "reads":
		return &reads{base}, nil
	}
	return nil, fmt.Errorf("unknown workload %q (want one of %v)", name, workloadNames)
}

// pairs picks accounts and amounts uniformly.
type pairs struct {
	ids []string
	max int64
}

func (p *pairs) Accounts() []string { return p.ids }

// pick returns two distinct accounts chosen uniformly.
func (p *pairs) pick(rng *rand.Rand) (string, string) {
	a := rng.IntN(len(p.ids))
	b := rng.IntN(len(p.ids) - 1)
	if b >= a {
		b++
	}
	return p.ids[a], p.ids[b]
}

func (p *pairs) amount(rng *rand.Rand) int64 { return 1 + rng.Int64N(p.max) }

// transfers moves money between two uniformly chosen accounts.
type transfers struct{ pairs }

func (*transfers) Name() string { return "transfers" }

func (w *transfers) Arrival(ctx context.Context, t Target, rng *rand.Rand, rec *Recorder, due time.Time) {
	d, c := w.pick(rng)
	rec.Observe(opTransfer, due, t.Transfer(ctx, d, c, w.amount(rng)))
}

// twoPhase reserves an amount between two accounts and then posts the
// reservation, or voids it for a share of them, as card payments do.
type twoPhase struct {
	pairs
	voidShare float64
}

func (*twoPhase) Name() string { return "two-phase" }

func (w *twoPhase) Arrival(ctx context.Context, t Target, rng *rand.Rand, rec *Recorder, due time.Time) {
	d, c := w.pick(rng)
	id, err := t.Reserve(ctx, d, c, w.amount(rng))
	rec.Observe(opReserve, due, err)
	if err != nil {
		return
	}
	op, finish := opPost, t.Post
	if rng.Float64() < w.voidShare {
		op, finish = opVoid, t.Void
	}
	start := time.Now()
	rec.Observe(op, start, finish(ctx, id))
}

// hot sends a share of transfers through a few hot accounts, as fees,
// settlement and float accounts take a share of every payment, which is
// where ledgers that lock accounts contend.
type hot struct {
	pairs
	hot   int
	share float64
}

func (*hot) Name() string { return "hot" }

func (w *hot) Arrival(ctx context.Context, t Target, rng *rand.Rand, rec *Recorder, due time.Time) {
	var d, c string
	if rng.Float64() < w.share {
		h := w.ids[rng.IntN(w.hot)]
		o := w.ids[w.hot+rng.IntN(len(w.ids)-w.hot)]
		d, c = o, h
		if rng.IntN(2) == 0 {
			d, c = h, o
		}
	} else {
		d, c = w.pick(rng)
	}
	rec.Observe(opTransfer, due, t.Transfer(ctx, d, c, w.amount(rng)))
}

// reads looks up the balance of a uniformly chosen account.
type reads struct{ pairs }

func (*reads) Name() string { return "reads" }

func (w *reads) Arrival(ctx context.Context, t Target, rng *rand.Rand, rec *Recorder, due time.Time) {
	rec.Observe(opRead, due, t.Balance(ctx, w.ids[rng.IntN(len(w.ids))]))
}
