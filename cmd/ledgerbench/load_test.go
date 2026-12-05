package main

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// fakeTarget is an in-memory ledger whose requests can be slowed or made
// to fail, to check what the runner measures.
type fakeTarget struct {
	mu       sync.Mutex
	balances map[string]int64
	pending  map[string][3]any // debit, credit, amount
	nextID   int
	calls    map[string]int
	touched  map[string]int

	delay func(op string) time.Duration // how long a request takes
	fail  func(op string) error
}

func newFake() *fakeTarget {
	return &fakeTarget{balances: map[string]int64{}, pending: map[string][3]any{}, calls: map[string]int{}, touched: map[string]int{}}
}

func (f *fakeTarget) Name() string { return "fake" }

func (f *fakeTarget) wait(ctx context.Context, op string) error {
	f.mu.Lock()
	f.calls[op]++
	f.mu.Unlock()
	if f.delay != nil {
		if d := f.delay(op); d > 0 {
			select {
			case <-time.After(d):
			case <-ctx.Done():
				return ctx.Err()
			}
		}
	}
	if f.fail != nil {
		return f.fail(op)
	}
	return nil
}

func (f *fakeTarget) CreateAccounts(ctx context.Context, ids []string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, id := range ids {
		if _, ok := f.balances[id]; ok {
			return fmt.Errorf("account %s exists", id)
		}
		f.balances[id] = 0
	}
	return nil
}

func (f *fakeTarget) move(debit, credit string, amount int64) error {
	if debit == credit {
		return errors.New("same account on both sides")
	}
	if _, ok := f.balances[debit]; !ok {
		return fmt.Errorf("no account %s", debit)
	}
	if _, ok := f.balances[credit]; !ok {
		return fmt.Errorf("no account %s", credit)
	}
	f.balances[debit] -= amount
	f.balances[credit] += amount
	f.touched[debit]++
	f.touched[credit]++
	return nil
}

func (f *fakeTarget) Transfer(ctx context.Context, debit, credit string, amount int64) error {
	if err := f.wait(ctx, opTransfer); err != nil {
		return err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.move(debit, credit, amount)
}

func (f *fakeTarget) Reserve(ctx context.Context, debit, credit string, amount int64) (string, error) {
	if err := f.wait(ctx, opReserve); err != nil {
		return "", err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.nextID++
	id := fmt.Sprintf("p%d", f.nextID)
	f.pending[id] = [3]any{debit, credit, amount}
	return id, nil
}

func (f *fakeTarget) settle(ctx context.Context, op, id string) error {
	if err := f.wait(ctx, op); err != nil {
		return err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	p, ok := f.pending[id]
	if !ok {
		return fmt.Errorf("no pending transfer %s", id)
	}
	delete(f.pending, id)
	if op == opPost {
		return f.move(p[0].(string), p[1].(string), p[2].(int64))
	}
	return nil
}

func (f *fakeTarget) Post(ctx context.Context, id string) error { return f.settle(ctx, opPost, id) }
func (f *fakeTarget) Void(ctx context.Context, id string) error { return f.settle(ctx, opVoid, id) }

func (f *fakeTarget) Balance(ctx context.Context, id string) error {
	if err := f.wait(ctx, opRead); err != nil {
		return err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if _, ok := f.balances[id]; !ok {
		return fmt.Errorf("no account %s", id)
	}
	return nil
}

func setUp(t *testing.T, f *fakeTarget, name string, c WorkloadConfig) Workload {
	t.Helper()
	if c.Accounts == 0 {
		c.Accounts = 100
	}
	if c.MaxAmount == 0 {
		c.MaxAmount = 1000
	}
	if c.Prefix == "" {
		c.Prefix = "a"
	}
	wl, err := NewWorkload(name, c)
	if err != nil {
		t.Fatal(err)
	}
	if err := f.CreateAccounts(context.Background(), wl.Accounts()); err != nil {
		t.Fatal(err)
	}
	return wl
}

func TestOpenLoopOffersTheRate(t *testing.T) {
	f := newFake()
	wl := setUp(t, f, "transfers", WorkloadConfig{})
	cfg := RunConfig{Rate: 2000, Warmup: 100 * time.Millisecond, Duration: 500 * time.Millisecond, Workers: 8, Drain: 5 * time.Second, Seed: 1}
	res, err := Run(context.Background(), cfg, f, wl)
	if err != nil {
		t.Fatal(err)
	}
	// Due times are exact multiples of 1/rate: 200 in the warmup, 1,000
	// in the window.
	if res.Offered != 1000 || res.Completed != 1000 || res.Failed != 0 || res.Unsent != 0 {
		t.Fatalf("offered %d completed %d failed %d unsent %d, want 1000 completed", res.Offered, res.Completed, res.Failed, res.Unsent)
	}
	if f.calls[opTransfer] != 1200 {
		t.Fatalf("%d transfers sent, want 1200 with the warmup", f.calls[opTransfer])
	}
	if got := res.Ops[opTransfer]; got.OK != 1000 || got.Latency.Count() != 1000 || res.Arrival.Count() != 1000 {
		t.Fatalf("recorded %d ok, %d latencies, %d arrivals", got.OK, got.Latency.Count(), res.Arrival.Count())
	}
	// A target that keeps up is credited with the offered rate.
	if tp := res.Throughput(); tp < 1900 || tp > 2000 {
		t.Fatalf("throughput %.0f/s, want about 2000", tp)
	}
	var sum int64
	for _, b := range f.balances {
		sum += b
	}
	if sum != 0 {
		t.Fatalf("balances sum to %d", sum)
	}
}

func TestPoissonArrivalsAverageTheRate(t *testing.T) {
	f := newFake()
	wl := setUp(t, f, "reads", WorkloadConfig{})
	cfg := RunConfig{Rate: 5000, Poisson: true, Duration: time.Second, Workers: 8, Drain: 5 * time.Second, Seed: 9}
	res, err := Run(context.Background(), cfg, f, wl)
	if err != nil {
		t.Fatal(err)
	}
	if res.Offered < 4700 || res.Offered > 5300 {
		t.Fatalf("offered %d in 1s at 5000/s", res.Offered)
	}
	if res.Completed != res.Offered {
		t.Fatalf("completed %d of %d", res.Completed, res.Offered)
	}
}

// TestStallIsChargedToEveryWaitingArrival is the point of an open loop: a
// 300 ms stall with one worker at 1,000 arrivals a second delays about 300
// arrivals, and each is charged its wait. A closed loop would record one
// slow request and 999 fast ones.
func TestStallIsChargedToEveryWaitingArrival(t *testing.T) {
	f := newFake()
	var n atomic.Int64
	f.delay = func(string) time.Duration {
		if n.Add(1) == 100 {
			return 300 * time.Millisecond
		}
		return 0
	}
	wl := setUp(t, f, "transfers", WorkloadConfig{})
	cfg := RunConfig{Rate: 1000, Duration: time.Second, Workers: 1, Drain: 5 * time.Second, Seed: 1}
	res, err := Run(context.Background(), cfg, f, wl)
	if err != nil {
		t.Fatal(err)
	}
	if res.Completed != 1000 {
		t.Fatalf("completed %d", res.Completed)
	}
	h := &res.Arrival
	if h.Max() < 290*time.Millisecond {
		t.Fatalf("max %v, want the 300 ms stall", h.Max())
	}
	// About 300 arrivals waited, from 300 ms down to nothing: a quarter
	// of all arrivals waited over 20 ms.
	if p := h.Quantile(0.75); p < 20*time.Millisecond {
		t.Fatalf("p75 %v: the arrivals queued behind the stall were not charged for it", p)
	}

	// The same stall in a closed loop shows up in one request only.
	f2 := newFake()
	var n2 atomic.Int64
	f2.delay = func(string) time.Duration {
		if n2.Add(1) == 100 {
			return 300 * time.Millisecond
		}
		return 50 * time.Microsecond
	}
	wl2 := setUp(t, f2, "transfers", WorkloadConfig{})
	res2, err := Run(context.Background(), RunConfig{Duration: time.Second, Workers: 1, Drain: time.Second, Seed: 1}, f2, wl2)
	if err != nil {
		t.Fatal(err)
	}
	if res2.Arrival.Max() < 290*time.Millisecond || res2.Arrival.Quantile(0.75) > 20*time.Millisecond {
		t.Fatalf("closed loop: max %v p75 %v", res2.Arrival.Max(), res2.Arrival.Quantile(0.75))
	}
}

func TestWarmupIsNotMeasured(t *testing.T) {
	f := newFake()
	var n atomic.Int64
	f.fail = func(string) error {
		if n.Add(1) <= 50 {
			return &StatusError{Status: 503, Code: "unavailable"}
		}
		return nil
	}
	wl := setUp(t, f, "transfers", WorkloadConfig{})
	// 100 arrivals in the warmup, the first 50 failing; none counts.
	cfg := RunConfig{Rate: 1000, Warmup: 100 * time.Millisecond, Duration: 200 * time.Millisecond, Workers: 4, Drain: time.Second}
	res, err := Run(context.Background(), cfg, f, wl)
	if err != nil {
		t.Fatal(err)
	}
	if res.Offered != 200 || res.Completed != 200 || res.Failed != 0 || len(res.Ops[opTransfer].Errors) != 0 {
		t.Fatalf("offered %d completed %d failed %d errors %v", res.Offered, res.Completed, res.Failed, res.Ops[opTransfer].Errors)
	}
}

func TestFailuresAreCountedByClass(t *testing.T) {
	f := newFake()
	var n atomic.Int64
	f.fail = func(op string) error {
		switch n.Add(1) % 10 {
		case 0:
			return &StatusError{Status: 422, Code: "limit_exceeded"}
		case 5:
			return &StatusError{Status: 502}
		case 7:
			return errors.New("connection reset by peer")
		}
		return nil
	}
	wl := setUp(t, f, "transfers", WorkloadConfig{})
	res, err := Run(context.Background(), RunConfig{Rate: 1000, Duration: 500 * time.Millisecond, Workers: 4, Drain: time.Second}, f, wl)
	if err != nil {
		t.Fatal(err)
	}
	errs := res.Ops[opTransfer].Errors
	if errs["422 limit_exceeded"] != 50 || errs["502"] != 50 || errs[errTransport] != 50 {
		t.Fatalf("errors %v, want 50 of each class", errs)
	}
	if res.Failed != 150 || res.Completed != 350 || res.Ops[opTransfer].Latency.Count() != 350 {
		t.Fatalf("failed %d completed %d latencies %d", res.Failed, res.Completed, res.Ops[opTransfer].Latency.Count())
	}
}

// TestDrainCancelsAStuckTarget checks that a target that never answers
// cannot hang the run, and that every arrival is accounted for.
func TestDrainCancelsAStuckTarget(t *testing.T) {
	f := newFake()
	f.delay = func(string) time.Duration { return time.Hour }
	wl := setUp(t, f, "transfers", WorkloadConfig{})
	cfg := RunConfig{Rate: 500, Duration: 200 * time.Millisecond, Workers: 2, Drain: 100 * time.Millisecond}
	began := time.Now()
	res, err := Run(context.Background(), cfg, f, wl)
	if err != nil {
		t.Fatal(err)
	}
	if took := time.Since(began); took > 2*time.Second {
		t.Fatalf("run took %v", took)
	}
	if res.Offered != 100 || res.Completed != 0 || res.Failed+res.Unsent != 100 || res.Failed != 2 {
		t.Fatalf("offered %d completed %d failed %d unsent %d, want 2 failed (the workers' requests) and 98 unsent", res.Offered, res.Completed, res.Failed, res.Unsent)
	}
	if res.Ops[opTransfer].Errors[errCancelled] != 2 {
		t.Fatalf("errors %v", res.Ops[opTransfer].Errors)
	}
}

func TestRunStopsWithItsContext(t *testing.T) {
	f := newFake()
	wl := setUp(t, f, "transfers", WorkloadConfig{})
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	began := time.Now()
	_, err := Run(ctx, RunConfig{Rate: 1000, Duration: time.Hour, Workers: 2}, f, wl)
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("err %v", err)
	}
	if took := time.Since(began); took > 2*time.Second {
		t.Fatalf("run took %v", took)
	}
}

func TestClosedLoop(t *testing.T) {
	f := newFake()
	f.delay = func(string) time.Duration { return time.Millisecond }
	wl := setUp(t, f, "transfers", WorkloadConfig{})
	res, err := Run(context.Background(), RunConfig{Duration: 300 * time.Millisecond, Workers: 4, Drain: time.Second}, f, wl)
	if err != nil {
		t.Fatal(err)
	}
	// Four workers at about 1 ms a request: well under 4 × 300.
	if res.Completed < 100 || res.Completed > 1200 || res.Offered != res.Completed || res.Failed != 0 || res.Unsent != 0 {
		t.Fatalf("offered %d completed %d unsent %d", res.Offered, res.Completed, res.Unsent)
	}
	if tp := res.Throughput(); tp < 300 || tp > 4000 {
		t.Fatalf("throughput %.0f/s", tp)
	}
}

func TestRunRejectsBadConfig(t *testing.T) {
	f := newFake()
	wl := setUp(t, f, "transfers", WorkloadConfig{})
	for _, cfg := range []RunConfig{
		{Duration: time.Second},
		{Duration: 0, Workers: 1},
		{Duration: time.Second, Workers: 1, Rate: -1},
	} {
		if _, err := Run(context.Background(), cfg, f, wl); err == nil {
			t.Fatalf("%+v accepted", cfg)
		}
	}
}

func TestTwoPhaseWorkload(t *testing.T) {
	f := newFake()
	wl := setUp(t, f, "two-phase", WorkloadConfig{VoidShare: 0.25})
	res, err := Run(context.Background(), RunConfig{Rate: 2000, Duration: time.Second, Workers: 8, Drain: 5 * time.Second, Seed: 3}, f, wl)
	if err != nil {
		t.Fatal(err)
	}
	if res.Completed != 2000 || len(f.pending) != 0 {
		t.Fatalf("completed %d, %d still pending", res.Completed, len(f.pending))
	}
	r, p, v := res.Ops[opReserve].OK, res.Ops[opPost].OK, res.Ops[opVoid].OK
	if r != 2000 || p+v != 2000 {
		t.Fatalf("reserve %d post %d void %d", r, p, v)
	}
	if share := float64(v) / 2000; share < 0.2 || share > 0.3 {
		t.Fatalf("void share %.3f, want about 0.25", share)
	}
}

func TestHotWorkloadConcentrates(t *testing.T) {
	f := newFake()
	wl := setUp(t, f, "hot", WorkloadConfig{Accounts: 1000, Hot: 5, HotShare: 0.9})
	res, err := Run(context.Background(), RunConfig{Rate: 4000, Duration: time.Second, Workers: 8, Drain: 5 * time.Second, Seed: 4}, f, wl)
	if err != nil {
		t.Fatal(err)
	}
	var hotTouches int
	for i := range 5 {
		hotTouches += f.touched[fmt.Sprintf("a%d", i)]
	}
	// 90% of transfers touch a hot account by design, and a few of the
	// uniform rest by chance.
	share := float64(hotTouches) / float64(res.Completed)
	if share < 0.87 || share > 0.93 {
		t.Fatalf("%.3f of transfers touched a hot account, want about 0.9", share)
	}
}

func TestReadsWorkloadOnlyReads(t *testing.T) {
	f := newFake()
	wl := setUp(t, f, "reads", WorkloadConfig{})
	res, err := Run(context.Background(), RunConfig{Rate: 1000, Duration: 200 * time.Millisecond, Workers: 2, Drain: time.Second}, f, wl)
	if err != nil {
		t.Fatal(err)
	}
	if res.Ops[opRead].OK != 200 || f.calls[opTransfer] != 0 || len(res.Ops) != 1 {
		t.Fatalf("ops %v calls %v", res.OpNames(), f.calls)
	}
}

func TestNewWorkloadValidates(t *testing.T) {
	ok := WorkloadConfig{Accounts: 10, MaxAmount: 10, Hot: 2, HotShare: 0.5, VoidShare: 0.1}
	for _, name := range workloadNames {
		if _, err := NewWorkload(name, ok); err != nil {
			t.Fatalf("%s: %v", name, err)
		}
	}
	bad := []struct {
		name string
		mod  func(*WorkloadConfig)
		want string
	}{
		{"transfers", func(c *WorkloadConfig) { c.Accounts = 1 }, "at least 2 accounts"},
		{"transfers", func(c *WorkloadConfig) { c.MaxAmount = 0 }, "max amount"},
		{"hot", func(c *WorkloadConfig) { c.Hot = 0 }, "hot accounts"},
		{"hot", func(c *WorkloadConfig) { c.Hot = 10 }, "hot accounts"},
		{"hot", func(c *WorkloadConfig) { c.HotShare = 1.5 }, "hot share"},
		{"two-phase", func(c *WorkloadConfig) { c.VoidShare = -0.1 }, "void share"},
		{"mixed", func(*WorkloadConfig) {}, "unknown workload"},
	}
	for _, b := range bad {
		c := ok
		b.mod(&c)
		if _, err := NewWorkload(b.name, c); err == nil || !strings.Contains(err.Error(), b.want) {
			t.Fatalf("%s %+v: err %v, want %q", b.name, c, err, b.want)
		}
	}
}

func TestPickNeverRepeatsAnAccount(t *testing.T) {
	p := pairs{ids: []string{"x", "y"}, max: 5}
	rng := rand.New(rand.NewPCG(1, 1))
	seen := map[[2]string]int{}
	for range 1000 {
		a, b := p.pick(rng)
		if a == b {
			t.Fatal("same account twice")
		}
		seen[[2]string{a, b}]++
		if amt := p.amount(rng); amt < 1 || amt > 5 {
			t.Fatalf("amount %d", amt)
		}
	}
	if len(seen) != 2 {
		t.Fatalf("pairs %v", seen)
	}
}
