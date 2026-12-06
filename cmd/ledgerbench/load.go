package main

import (
	"context"
	"errors"
	"math/rand/v2"
	"sort"
	"sync"
	"time"
)

// RunConfig says how hard and how long to drive a workload.
type RunConfig struct {
	// Rate is the arrivals a second to offer. Arrivals are scheduled on a
	// fixed timetable whether or not earlier ones have finished (an open
	// loop), and each latency runs from the time its arrival was due, so a
	// stalled server is charged for every arrival that waited behind the
	// stall instead of for the one request that saw it. Zero runs a closed
	// loop: Workers arrivals back to back, as fast as the target answers,
	// which measures the most it can take but understates latency.
	Rate float64
	// Poisson spaces arrivals by exponential gaps averaging 1/Rate instead
	// of evenly, as independent clients would.
	Poisson bool
	// Warmup runs the workload before measuring; nothing done in it counts.
	Warmup time.Duration
	// Duration is the measured part of the run.
	Duration time.Duration
	// Workers is the most arrivals in flight at once. In an open loop an
	// arrival that finds every worker busy waits, and its wait counts.
	Workers int
	// Drain is how long arrivals still queued or running at the end of the
	// run may take to finish before they are cancelled.
	Drain time.Duration
	// Seed makes the choices of accounts and amounts repeatable.
	Seed uint64
}

// Error classes for failures that are not answers from the target.
const (
	errCancelled = "cancelled" // still queued or running when the drain ran out
	errTransport = "transport" // no answer: connection refused, reset, timed out
)

// Recorder collects what one worker saw. Workloads call Observe once per
// request; a worker's recorder is used by that worker only.
type Recorder struct {
	measure bool
	ops     map[string]*OpStats
	ok      bool // whether every request of the current arrival succeeded
}

// OpStats are the results of one kind of request.
type OpStats struct {
	Latency Histogram
	OK      uint64
	Errors  map[string]uint64
}

func newRecorder() *Recorder { return &Recorder{ops: map[string]*OpStats{}} }

func (r *Recorder) op(name string) *OpStats {
	s := r.ops[name]
	if s == nil {
		s = &OpStats{Errors: map[string]uint64{}}
		r.ops[name] = s
	}
	return s
}

// Observe records one request of kind op that was due at from and has just
// finished with err. Only successful requests enter the latency histogram;
// failures are counted by class.
func (r *Recorder) Observe(op string, from time.Time, err error) {
	d := time.Since(from)
	if err != nil {
		r.ok = false
	}
	if !r.measure {
		return
	}
	s := r.op(op)
	if err != nil {
		s.Errors[errorClass(err)]++
		return
	}
	s.OK++
	s.Latency.Record(d)
}

// errorClass names a failure for the report: the target's status and
// code, cancelled, or transport.
func errorClass(err error) string {
	var c interface{ Class() string }
	switch {
	case errors.As(err, &c):
		return c.Class()
	case errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded):
		return errCancelled
	default:
		return errTransport
	}
}

// Result is what a run measured.
type Result struct {
	Config RunConfig
	// Offered is the arrivals due inside the measured window.
	Offered uint64
	// Completed and Failed split the offered arrivals that ran: an arrival
	// fails if any of its requests did. Unsent arrivals were due but never
	// reached a worker before the drain ran out.
	Completed, Failed, Unsent uint64
	// Arrival is the latency of whole arrivals that completed, from the
	// time each was due to the end of its last request.
	Arrival Histogram
	// Ops are the results by kind of request.
	Ops map[string]*OpStats
	// Span runs from the start of the measured window to the last measured
	// arrival's completion, the time the target took to serve them.
	Span time.Duration
}

// Throughput is completed arrivals a second over the time it took to
// serve them, which is the offered rate when the target keeps up and less
// when a backlog had to drain after the window closed.
func (r *Result) Throughput() float64 {
	if r.Span <= 0 {
		return 0
	}
	return float64(r.Completed) / r.Span.Seconds()
}

// OpNames are the kinds of request seen, sorted.
func (r *Result) OpNames() []string {
	names := make([]string, 0, len(r.Ops))
	for n := range r.Ops {
		names = append(names, n)
	}
	sort.Strings(names)
	return names
}

type arrival struct {
	due     time.Time
	measure bool
}

type workerOut struct {
	rec                       *Recorder
	arrival                   Histogram
	completed, failed, unsent uint64
	last                      time.Time
}

// Run drives wl against t as cfg says and returns what it measured. The
// workload must already be set up. Run returns early, with what it has,
// if ctx is cancelled.
func Run(ctx context.Context, cfg RunConfig, t Target, wl Workload) (*Result, error) {
	if cfg.Workers < 1 {
		return nil, errors.New("workers must be at least 1")
	}
	if cfg.Duration <= 0 {
		return nil, errors.New("duration must be positive")
	}
	if cfg.Rate < 0 {
		return nil, errors.New("rate must not be negative")
	}
	start := time.Now()
	from := start.Add(cfg.Warmup)
	end := from.Add(cfg.Duration)
	runCtx, cancel := context.WithDeadline(ctx, end.Add(cfg.Drain))
	defer cancel()

	outs := make([]*workerOut, cfg.Workers)
	var wg sync.WaitGroup
	var queue chan arrival
	offered := uint64(0)
	if cfg.Rate > 0 {
		queue = make(chan arrival, 1<<16)
	}
	for w := range outs {
		out := &workerOut{rec: newRecorder()}
		outs[w] = out
		rng := rand.New(rand.NewPCG(cfg.Seed, uint64(w)))
		wg.Add(1)
		go func() {
			defer wg.Done()
			one := func(a arrival) {
				out.rec.measure = a.measure
				if runCtx.Err() != nil {
					if a.measure {
						out.unsent++
					}
					return
				}
				out.rec.ok = true
				wl.Arrival(runCtx, t, rng, out.rec, a.due)
				if !a.measure {
					return
				}
				done := time.Now()
				if done.After(out.last) {
					out.last = done
				}
				if out.rec.ok {
					out.completed++
					out.arrival.Record(done.Sub(a.due))
				} else {
					out.failed++
				}
			}
			if queue != nil {
				for a := range queue {
					one(a)
				}
				return
			}
			for {
				now := time.Now()
				if !now.Before(end) || runCtx.Err() != nil {
					return
				}
				one(arrival{due: now, measure: !now.Before(from)})
			}
		}()
	}

	if queue != nil {
		offered = dispatch(runCtx, cfg, start, from, end, queue)
		close(queue)
	}
	wg.Wait()

	res := &Result{Config: cfg, Ops: map[string]*OpStats{}}
	var last time.Time
	for _, o := range outs {
		res.Completed += o.completed
		res.Failed += o.failed
		res.Unsent += o.unsent
		res.Arrival.Merge(&o.arrival)
		if o.last.After(last) {
			last = o.last
		}
		for name, s := range o.rec.ops {
			m := res.Ops[name]
			if m == nil {
				m = &OpStats{Errors: map[string]uint64{}}
				res.Ops[name] = m
			}
			m.OK += s.OK
			m.Latency.Merge(&s.Latency)
			for k, v := range s.Errors {
				m.Errors[k] += v
			}
		}
	}
	if queue != nil {
		res.Offered = offered
		// Arrivals the dispatcher never queued because the drain ran out.
		res.Unsent += offered - min(offered, res.Completed+res.Failed+res.Unsent)
	} else {
		res.Offered = res.Completed + res.Failed
	}
	if !last.IsZero() {
		res.Span = last.Sub(from)
		if res.Span < cfg.Duration && queue != nil {
			// Open loop: the arrivals were spread over the whole window
			// however quickly each was served.
			res.Span = cfg.Duration
		}
	}
	return res, ctx.Err()
}

// dispatch queues every arrival due before end at its due time and
// returns how many fell in the measured window, queued or not, up to the
// time ctx ended.
func dispatch(ctx context.Context, cfg RunConfig, start, from, end time.Time, queue chan<- arrival) uint64 {
	rng := rand.New(rand.NewPCG(cfg.Seed, ^uint64(0)))
	gap := func() time.Duration {
		mean := float64(time.Second) / cfg.Rate
		if cfg.Poisson {
			return time.Duration(rng.ExpFloat64() * mean)
		}
		return time.Duration(mean)
	}
	// Due times are computed from the arrival count, not by adding gaps,
	// so an even schedule does not drift by rounding.
	var n uint64
	due := start
	next := func() {
		n++
		if cfg.Poisson {
			due = due.Add(gap())
			return
		}
		due = start.Add(time.Duration(float64(n) * float64(time.Second) / cfg.Rate))
	}
	var offered uint64
	timer := time.NewTimer(time.Hour)
	defer timer.Stop()
	// ctx ends before end only when the caller cancels the run (the drain
	// deadline is later than every due time); arrivals not yet due then
	// are not offered.
	for ; due.Before(end); next() {
		if wait := time.Until(due); wait > 0 {
			timer.Reset(wait)
			select {
			case <-timer.C:
			case <-ctx.Done():
				return offered
			}
		}
		measure := !due.Before(from)
		if measure {
			offered++
		}
		select {
		case queue <- arrival{due: due, measure: measure}:
		case <-ctx.Done():
			return offered
		}
	}
	return offered
}
