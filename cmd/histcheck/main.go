// Command histcheck is a black-box history checker for ledgerd. It runs a
// real ledgerd binary as a child process, drives it over HTTP with
// concurrent clients, kills it with SIGKILL at random moments and starts it
// again on the same data directory, and then checks the history the clients
// recorded against what the server holds:
//
//   - every acknowledged transfer exists exactly once, with the ID it was
//     acknowledged with, its amounts and the state its history calls for
//     (a hold posted or voided only if that was asked for);
//   - an operation that never got an answer exists at most once, and one
//     the server refused does not exist;
//   - no transfer exists that no client asked for;
//   - every account's balance is the sum of its transfers, and the server's
//     own invariant check passes;
//   - after a final SIGKILL and restart the above still holds, and once the
//     server is stopped cleanly, "ledgerd verify" finds its directory sound.
//
// Each client issues one operation at a time with its own Idempotency-Key
// and, when the answer is lost, sends it again with the same key, so a
// retry across a crash must be answered with the stored result instead of
// moving money twice. A fraction of unanswered operations (-abandon) is
// given up instead, which leaves writes the server may or may not have
// made.
//
// Usage:
//
//	histcheck -ledgerd path/to/ledgerd [flags]
//
// Flags:
//
//	-ledgerd PATH        the ledgerd binary (required)
//	-duration d          how long to run the load (default 1m)
//	-clients N           concurrent clients (default 8)
//	-accounts N          accounts the money moves between (default 10)
//	-rate N              operations a second across all clients, 0 for no limit (default 200)
//	-kill-min d          shortest time between kills (default 500ms)
//	-kill-max d          longest time between kills (default 3s)
//	-abandon F           chance of giving up on an unanswered operation (default 0.2)
//	-drain d             how long unanswered operations are retried after the load ends (default 1m)
//	-seed N              seed of the workload and the kill times (default: the clock)
//	-dir DIR             data directory (default a new temporary one, removed when the run passes)
//	-snapshot-every N    LEDGERD_SNAPSHOT_EVERY (default 2000)
//	-segment-bytes N     LEDGERD_SEGMENT_BYTES (default 1048576)
//	-env KEY=VALUE       another variable for ledgerd; may be repeated, and wins over the above
//	-history FILE        write every operation and its outcome as JSON lines
//	-json                print the result as JSON
//
// Exit status: 0 the history checks out; 1 a check failed; 2 bad usage;
// 3 the run could not be completed (ledgerd would not start, or exited by
// itself).
package main

import (
	"bufio"
	"context"
	crand "crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"math/rand/v2"
	"net"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	ledgerd "github.com/laiwf94/ledgerd/client/go"
)

// Exit codes.
const (
	exitOK     = 0
	exitFailed = 1
	exitUsage  = 2
	exitError  = 3
)

type envFlags []string

func (e *envFlags) String() string { return strings.Join(*e, ",") }

func (e *envFlags) Set(v string) error {
	if k, _, ok := strings.Cut(v, "="); !ok || k == "" {
		return fmt.Errorf("want KEY=VALUE, got %q", v)
	}
	*e = append(*e, v)
	return nil
}

type config struct {
	bin           string
	duration      time.Duration
	clients       int
	accounts      int
	rate          int
	killMin       time.Duration
	killMax       time.Duration
	abandon       float64
	drain         time.Duration
	seed          uint64
	dir           string
	snapshotEvery int
	segmentBytes  int
	env           envFlags
	history       string
	json          bool
}

func parse(args []string, stderr io.Writer) (config, error) {
	var c config
	fs := flag.NewFlagSet("histcheck", flag.ContinueOnError)
	fs.SetOutput(stderr)
	fs.StringVar(&c.bin, "ledgerd", "", "the ledgerd binary")
	fs.DurationVar(&c.duration, "duration", time.Minute, "how long to run the load")
	fs.IntVar(&c.clients, "clients", 8, "concurrent clients")
	fs.IntVar(&c.accounts, "accounts", 10, "accounts the money moves between")
	fs.IntVar(&c.rate, "rate", 200, "operations a second across all clients, 0 for no limit")
	fs.DurationVar(&c.killMin, "kill-min", 500*time.Millisecond, "shortest time between kills")
	fs.DurationVar(&c.killMax, "kill-max", 3*time.Second, "longest time between kills")
	fs.Float64Var(&c.abandon, "abandon", 0.2, "chance of giving up on an unanswered operation")
	fs.DurationVar(&c.drain, "drain", time.Minute, "how long unanswered operations are retried after the load ends")
	seed := fs.String("seed", "", "seed of the workload and the kill times (default: the clock)")
	fs.StringVar(&c.dir, "dir", "", "data directory (default a new temporary one)")
	fs.IntVar(&c.snapshotEvery, "snapshot-every", 2000, "LEDGERD_SNAPSHOT_EVERY")
	fs.IntVar(&c.segmentBytes, "segment-bytes", 1<<20, "LEDGERD_SEGMENT_BYTES")
	fs.Var(&c.env, "env", "another KEY=VALUE for ledgerd (repeatable)")
	fs.StringVar(&c.history, "history", "", "write every operation as JSON lines to this file")
	fs.BoolVar(&c.json, "json", false, "print the result as JSON")
	if err := fs.Parse(args); err != nil {
		return c, err
	}
	switch {
	case fs.NArg() > 0:
		return c, fmt.Errorf("unexpected argument %q", fs.Arg(0))
	case c.bin == "":
		return c, errors.New("-ledgerd is required")
	case c.duration <= 0:
		return c, errors.New("-duration must be positive")
	case c.clients < 1:
		return c, errors.New("-clients must be at least 1")
	case c.accounts < 2:
		return c, errors.New("-accounts must be at least 2")
	case c.rate < 0:
		return c, errors.New("-rate must not be negative")
	case c.killMin <= 0 || c.killMax < c.killMin:
		return c, errors.New("-kill-min must be positive and at most -kill-max")
	case c.abandon < 0 || c.abandon > 1:
		return c, errors.New("-abandon must be between 0 and 1")
	case c.drain <= 0:
		return c, errors.New("-drain must be positive")
	}
	c.seed = uint64(time.Now().UnixNano())
	if *seed != "" {
		n, err := strconv.ParseUint(*seed, 10, 64)
		if err != nil {
			return c, fmt.Errorf("-seed: %v", err)
		}
		c.seed = n
	}
	return c, nil
}

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	code := run(ctx, os.Args[1:], os.Stdout, os.Stderr)
	stop()
	os.Exit(code)
}

// report is what a run prints.
type report struct {
	Result
	Seed           uint64  `json:"seed"`
	Duration       string  `json:"duration"`
	Kills          int     `json:"kills"`
	MaxRecoveryMS  float64 `json:"max_recovery_ms"`
	VerifySound    bool    `json:"verify_sound"`
	DataDir        string  `json:"data_dir,omitempty"` // kept when the run fails
	HistoryWritten string  `json:"history,omitempty"`
}

func run(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	cfg, err := parse(args, stderr)
	if errors.Is(err, flag.ErrHelp) {
		return exitOK
	}
	if err != nil {
		fmt.Fprintln(stderr, "histcheck:", err)
		return exitUsage
	}
	rep, err := check(ctx, cfg, stderr)
	if err != nil {
		fmt.Fprintln(stderr, "histcheck:", err)
		if rep != nil && rep.DataDir != "" {
			fmt.Fprintln(stderr, "histcheck: data directory kept at", rep.DataDir)
		}
		return exitError
	}
	if cfg.json {
		enc := json.NewEncoder(stdout)
		enc.SetIndent("", "  ")
		enc.Encode(rep)
	} else {
		printReport(stdout, rep)
	}
	if !rep.OK {
		return exitFailed
	}
	return exitOK
}

func printReport(w io.Writer, r *report) {
	verdict := "PASS"
	if !r.OK {
		verdict = "FAIL"
	}
	fmt.Fprintf(w, "%s: %d operations by seed %d over %s, %d kills (longest recovery %.0f ms)\n",
		verdict, r.Ops, r.Seed, r.Duration, r.Kills, r.MaxRecoveryMS)
	fmt.Fprintf(w, "  outcomes: %d acked, %d unknown (%d of them applied), %d refused; %d retried, %d answered by replay\n",
		r.Outcomes[outcomeAcked], r.Outcomes[outcomeUnknown], r.UnknownIn, r.Outcomes[outcomeRefused], r.Retried, r.Replayed)
	fmt.Fprintf(w, "  kinds: %d move, %d hold, %d post, %d void, %d reverse\n",
		r.Kinds[kindMove], r.Kinds[kindHold], r.Kinds[kindPost], r.Kinds[kindVoid], r.Kinds[kindReverse])
	fmt.Fprintf(w, "  server: %d transfers on %d accounts; ledgerd verify after a clean stop: %v\n", r.Transfers, r.Accounts, r.VerifySound)
	const show = 50
	for i, v := range r.Violations {
		if i == show {
			fmt.Fprintf(w, "  ... and %d more\n", len(r.Violations)-show)
			break
		}
		fmt.Fprintln(w, "  violation:", v)
	}
	if r.DataDir != "" {
		fmt.Fprintln(w, "  data directory kept at", r.DataDir)
	}
	if r.HistoryWritten != "" {
		fmt.Fprintln(w, "  history written to", r.HistoryWritten)
	}
}

// freeAddr returns a loopback address with a port nothing listens on.
func freeAddr() (string, error) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return "", err
	}
	defer ln.Close()
	return ln.Addr().String(), nil
}

// check does the run: load under kills, a final kill and restart, the
// check of the history, a clean stop and ledgerd verify. The data
// directory is kept when the run fails or cannot finish, and a temporary
// one is removed when it passes.
func check(ctx context.Context, cfg config, logw io.Writer) (*report, error) {
	dir, temp := cfg.dir, false
	if dir == "" {
		d, err := os.MkdirTemp("", "histcheck-")
		if err != nil {
			return nil, err
		}
		dir, temp = d, true
	}
	rep, err := checkIn(ctx, cfg, dir, logw)
	switch {
	case err != nil:
		return &report{DataDir: dir}, err
	case !rep.OK:
		rep.DataDir = dir
	case temp:
		os.RemoveAll(dir)
	}
	return rep, nil
}

func checkIn(ctx context.Context, cfg config, dir string, logw io.Writer) (*report, error) {
	began := time.Now()
	rng := rand.New(rand.NewPCG(cfg.seed, 0x6869737463686b))
	addr, err := freeAddr()
	if err != nil {
		return nil, err
	}
	var kb [16]byte
	crand.Read(kb[:])
	srv := &server{bin: cfg.bin, dir: dir, addr: addr, key: hex.EncodeToString(kb[:]), env: append([]string{
		"LEDGERD_SNAPSHOT_EVERY=" + strconv.Itoa(cfg.snapshotEvery),
		"LEDGERD_SEGMENT_BYTES=" + strconv.Itoa(cfg.segmentBytes),
	}, cfg.env...)}
	if err := srv.start(); err != nil {
		return nil, err
	}
	defer srv.kill() // only when a step below fails; a finished run stops it first

	c, err := ledgerd.New("http://"+addr, ledgerd.WithToken(srv.key), ledgerd.WithUserAgent("histcheck/1"),
		ledgerd.WithRetry(ledgerd.RetryPolicy{MaxAttempts: 3, BaseDelay: 50 * time.Millisecond, MaxDelay: 500 * time.Millisecond}),
		ledgerd.WithTimeout(attemptTimeout))
	if err != nil {
		return nil, err
	}
	accounts := make([]string, cfg.accounts)
	for i := range accounts {
		accounts[i] = fmt.Sprintf("hc-%03d", i)
		normal := ledgerd.Debit
		if i%2 == 1 {
			normal = ledgerd.Credit
		}
		if _, err := c.CreateAccount(ctx, ledgerd.AccountRequest{ID: accounts[i], Currency: currency, NormalBalance: normal},
			ledgerd.WithIdempotencyKey("hc-account-"+accounts[i])); err != nil {
			return nil, fmt.Errorf("create account %s: %w", accounts[i], err)
		}
	}

	// The load: workers until the duration ends, a killer alongside.
	loadCtx, endLoad := context.WithTimeout(ctx, cfg.duration)
	defer endLoad()
	drainCtx, endDrain := context.WithCancel(ctx)
	defer endDrain()
	var pace <-chan time.Time
	if cfg.rate > 0 {
		tk := time.NewTicker(time.Second / time.Duration(cfg.rate))
		defer tk.Stop()
		pace = tk.C
	}
	workers := make([]*worker, cfg.clients)
	var wg sync.WaitGroup
	for i := range workers {
		w := &worker{n: i, rng: rand.New(rand.NewPCG(cfg.seed, uint64(i)+1)), c: c, accounts: accounts, abandon: cfg.abandon, pace: pace}
		workers[i] = w
		wg.Add(1)
		go func() {
			defer wg.Done()
			w.run(loadCtx, drainCtx)
		}()
	}
	killErr := make(chan error, 1)
	go func() { killErr <- killLoop(loadCtx, srv, rng, cfg.killMin, cfg.killMax) }()
	err = <-killErr
	if err != nil {
		endDrain()
		wg.Wait()
		return nil, err
	}
	drainTimer := time.AfterFunc(cfg.drain, endDrain)
	wg.Wait()
	drainTimer.Stop()
	if ctx.Err() != nil {
		return nil, ctx.Err()
	}

	// One more crash, so the state checked is the state recovered.
	if err := srv.kill(); err != nil {
		return nil, err
	}
	if err := srv.start(); err != nil {
		return nil, err
	}
	var ops []*Op
	for _, w := range workers {
		ops = append(ops, w.ops...)
	}
	chk := newChecker(ops)
	readCtx, cancelRead := context.WithTimeout(ctx, 10*time.Minute)
	defer cancelRead()
	inv, err := c.Invariants(readCtx)
	if err != nil {
		fmt.Fprintln(logw, "histcheck: invariants:", err)
		inv = nil
	}
	var listed []ledgerd.Account
	for a, err := range c.AllAccounts(readCtx, ledgerd.ListAccountsParams{Limit: 1000}) {
		if err != nil {
			return nil, fmt.Errorf("list accounts: %w", err)
		}
		listed = append(listed, a)
	}
	for t, err := range c.AllTransfers(readCtx, ledgerd.ListTransfersParams{Limit: 1000}) {
		if err != nil {
			return nil, fmt.Errorf("list transfers: %w", err)
		}
		chk.add(t)
	}
	res := chk.finish(accounts, listed, inv)

	if err := srv.stop(); err != nil {
		return nil, err
	}
	sound, out, err := srv.verify()
	if err != nil {
		return nil, err
	}
	if !sound {
		res.Violations = append(res.Violations, "ledgerd verify after a clean stop: "+strings.TrimSpace(out))
		res.OK = false
	}

	rep := &report{Result: res, Seed: cfg.seed, Duration: time.Since(began).Round(time.Millisecond).String(),
		Kills: srv.kills, VerifySound: sound}
	for _, d := range srv.recovers {
		rep.MaxRecoveryMS = max(rep.MaxRecoveryMS, float64(d.Microseconds())/1000)
	}
	if cfg.history != "" {
		if err := writeHistory(cfg.history, ops); err != nil {
			return nil, err
		}
		rep.HistoryWritten = cfg.history
	}
	return rep, nil
}

// killLoop kills the server at random moments and starts it again, until
// ctx ends; the server is running when it returns without error.
func killLoop(ctx context.Context, srv *server, rng *rand.Rand, lo, hi time.Duration) error {
	for {
		wait := lo + time.Duration(rng.Int64N(int64(hi-lo)+1))
		t := time.NewTimer(wait)
		select {
		case <-ctx.Done():
			t.Stop()
			return nil
		case <-t.C:
		}
		if gone, err := srv.exited(); gone {
			srv.mu.Lock()
			tl := srv.tail
			srv.mu.Unlock()
			return fmt.Errorf("ledgerd exited by itself (%v):\n%s", err, tl)
		}
		if err := srv.kill(); err != nil {
			return err
		}
		if err := srv.start(); err != nil {
			return err
		}
	}
}

func writeHistory(path string, ops []*Op) error {
	f, err := os.Create(path)
	if err != nil {
		return err
	}
	w := bufio.NewWriter(f)
	enc := json.NewEncoder(w)
	for _, o := range ops {
		if err := enc.Encode(o); err != nil {
			f.Close()
			return err
		}
	}
	if err := w.Flush(); err != nil {
		f.Close()
		return err
	}
	return f.Close()
}
