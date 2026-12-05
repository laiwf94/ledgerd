// Command ledgerbench drives a running ledger over HTTP and reports the
// throughput and latency it saw.
//
//	ledgerbench -url http://localhost:8080 -key $KEY -workload transfers -rate 5000 -duration 30s
//
// Arrivals are offered on a fixed timetable (-rate a second, evenly or with
// -arrival poisson) whether or not earlier ones have finished, and every
// latency runs from the time its arrival was due, so queueing behind a
// stall is measured rather than hidden. -rate 0 runs a closed loop instead:
// -workers arrivals back to back, which finds the most the target can take.
// Latencies go into HdrHistogram-style histograms (within 0.79% from a
// nanosecond up) and are reported as p50, p90, p99, p99.9 and max for whole
// arrivals and for each kind of request, with the raw buckets in -json.
//
// Workloads (-workload):
//
//	transfers  a transfer between two accounts chosen uniformly
//	two-phase  a pending transfer, then posting it (or voiding it, -void-share of them)
//	hot        transfers of which -hot-share touch one of -hot hot accounts
//	reads      a balance lookup of an account chosen uniformly
//
// Every run first opens -accounts accounts named -prefix<n>, without
// limits, so no transfer is refused for funds; the prefix is new each run
// unless given. -pid samples the resident memory of the server's process
// (Linux) during the run. The exit status is 1 when setup fails or any
// measured arrival failed or was never sent, 2 for bad flags.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"maps"
	"os"
	"os/signal"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"time"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()
	os.Exit(run(ctx, os.Args[1:], os.Stdout, os.Stderr))
}

// options are the parsed flags.
type options struct {
	target   string
	url      string
	key      string
	workload string
	wl       WorkloadConfig
	run      RunConfig
	arrival  string
	timeout  time.Duration
	pid      int
	jsonOut  string
}

func parseFlags(args []string, stderr io.Writer) (*options, error) {
	o := &options{}
	fs := flag.NewFlagSet("ledgerbench", flag.ContinueOnError)
	fs.SetOutput(stderr)
	fs.StringVar(&o.target, "target", "ledgerd", "ledger under test: ledgerd")
	fs.StringVar(&o.url, "url", "http://localhost:8080", "base URL of the target")
	fs.StringVar(&o.key, "key", os.Getenv("LEDGERD_API_KEY"), "API key with read and write permission (default $LEDGERD_API_KEY)")
	fs.StringVar(&o.workload, "workload", "transfers", "traffic: "+strings.Join(workloadNames, ", "))
	fs.Float64Var(&o.run.Rate, "rate", 1000, "arrivals offered a second; 0 runs a closed loop as fast as the target answers")
	fs.StringVar(&o.arrival, "arrival", "uniform", "spacing of arrivals: uniform or poisson")
	fs.DurationVar(&o.run.Duration, "duration", 30*time.Second, "measured time")
	fs.DurationVar(&o.run.Warmup, "warmup", 5*time.Second, "time run first and not measured")
	fs.DurationVar(&o.run.Drain, "drain", 10*time.Second, "time arrivals still queued at the end may take before they are cancelled")
	fs.IntVar(&o.run.Workers, "workers", 64, "most arrivals in flight at once (and HTTP connections)")
	fs.Uint64Var(&o.run.Seed, "seed", 1, "seed for choosing accounts and amounts")
	fs.IntVar(&o.wl.Accounts, "accounts", 10_000, "accounts to open and pick from")
	fs.StringVar(&o.wl.Prefix, "prefix", "", "start of every account ID (default lb-<time>-)")
	fs.IntVar(&o.wl.Hot, "hot", 10, "hot accounts, for -workload hot")
	fs.Float64Var(&o.wl.HotShare, "hot-share", 0.9, "share of transfers touching a hot account, for -workload hot")
	fs.Float64Var(&o.wl.VoidShare, "void-share", 0.1, "share of pending transfers voided, for -workload two-phase")
	fs.Int64Var(&o.wl.MaxAmount, "max-amount", 10_000, "largest amount of a transfer, in minor units")
	fs.DurationVar(&o.timeout, "timeout", 10*time.Second, "longest one request may take")
	fs.IntVar(&o.pid, "pid", 0, "process ID of the server, to sample its resident memory (Linux)")
	fs.StringVar(&o.jsonOut, "json", "", "write the full report as JSON to this file; - writes it to standard output and the summary to standard error")
	if err := fs.Parse(args); err != nil {
		return nil, err
	}
	if fs.NArg() > 0 {
		return nil, fmt.Errorf("unexpected argument %q", fs.Arg(0))
	}
	switch {
	case o.target != "ledgerd":
		return nil, fmt.Errorf("unknown target %q (want ledgerd)", o.target)
	case o.key == "":
		return nil, errors.New("no API key: give -key or set LEDGERD_API_KEY")
	case o.run.Rate < 0:
		return nil, errors.New("-rate must not be negative")
	case o.run.Duration <= 0:
		return nil, errors.New("-duration must be positive")
	case o.run.Warmup < 0 || o.run.Drain < 0:
		return nil, errors.New("-warmup and -drain must not be negative")
	case o.run.Workers < 1:
		return nil, errors.New("-workers must be at least 1")
	case o.timeout <= 0:
		return nil, errors.New("-timeout must be positive")
	case o.pid < 0:
		return nil, errors.New("-pid must not be negative")
	}
	switch o.arrival {
	case "uniform":
	case "poisson":
		o.run.Poisson = true
	default:
		return nil, fmt.Errorf("unknown -arrival %q (want uniform or poisson)", o.arrival)
	}
	if o.wl.Prefix == "" {
		o.wl.Prefix = "lb-" + strconv.FormatInt(time.Now().UnixNano(), 36) + "-"
	}
	return o, nil
}

func run(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	o, err := parseFlags(args, stderr)
	if errors.Is(err, flag.ErrHelp) {
		return 0
	}
	if err != nil {
		fmt.Fprintln(stderr, "ledgerbench:", err)
		return 2
	}
	wl, err := NewWorkload(o.workload, o.wl)
	if err != nil {
		fmt.Fprintln(stderr, "ledgerbench:", err)
		return 2
	}
	t, err := newLedgerdTarget(o.url, o.key, o.run.Workers, o.timeout)
	if err != nil {
		fmt.Fprintln(stderr, "ledgerbench:", err)
		return 2
	}
	rep, err := bench(ctx, o, t, wl, stderr)
	if err != nil {
		fmt.Fprintln(stderr, "ledgerbench:", err)
		return 1
	}
	text := stdout
	if o.jsonOut == "-" {
		text = stderr
	}
	rep.WriteText(text)
	if o.jsonOut != "" {
		if err := writeJSON(o.jsonOut, rep, stdout); err != nil {
			fmt.Fprintln(stderr, "ledgerbench:", err)
			return 1
		}
	}
	if rep.Failed > 0 || rep.Unsent > 0 {
		return 1
	}
	return 0
}

// bench sets the workload up on t, runs it and builds the report.
func bench(ctx context.Context, o *options, t Target, wl Workload, log io.Writer) (*Report, error) {
	ids := wl.Accounts()
	fmt.Fprintf(log, "opening %d accounts on %s\n", len(ids), t.Name())
	began := time.Now()
	if err := t.CreateAccounts(ctx, ids); err != nil {
		return nil, err
	}
	setup := time.Since(began)
	var rss *RSSSampler
	if o.pid > 0 {
		var err error
		if rss, err = StartRSS(o.pid, 100*time.Millisecond); err != nil {
			return nil, err
		}
	}
	mode := "open loop at " + strconv.FormatFloat(o.run.Rate, 'f', -1, 64) + "/s (" + o.arrival + ")"
	if o.run.Rate == 0 {
		mode = "closed loop"
	}
	fmt.Fprintf(log, "running %s for %s after %s of warmup, %s, %d workers\n", wl.Name(), o.run.Duration, o.run.Warmup, mode, o.run.Workers)
	res, err := Run(ctx, o.run, t, wl)
	if err != nil {
		return nil, err
	}
	rep := NewReport(t.Name(), wl.Name(), o.arrival, res)
	rep.SetupSeconds = setup.Seconds()
	rep.Accounts = len(ids)
	if rss != nil {
		peak, end, hwm, err := rss.Stop()
		rep.RSS = &RSSReport{PID: o.pid, PeakBytes: peak, EndBytes: end, HighWaterBytes: hwm}
		if err != nil {
			rep.RSS.Error = err.Error()
		}
	}
	return rep, nil
}

// Report is a run's results as written to -json.
type Report struct {
	Target   string `json:"target"`
	Workload string `json:"workload"`
	// Mode is "open" or "closed".
	Mode            string  `json:"mode"`
	Arrival         string  `json:"arrival,omitempty"`
	OfferedRate     float64 `json:"offered_rate"`
	Workers         int     `json:"workers"`
	Accounts        int     `json:"accounts"`
	WarmupSeconds   float64 `json:"warmup_seconds"`
	DurationSeconds float64 `json:"duration_seconds"`
	SetupSeconds    float64 `json:"setup_seconds"`
	Seed            uint64  `json:"seed"`

	Offered    uint64  `json:"offered"`
	Completed  uint64  `json:"completed"`
	Failed     uint64  `json:"failed"`
	Unsent     uint64  `json:"unsent"`
	Throughput float64 `json:"throughput"`
	// Latency is of whole arrivals, from when each was due.
	Latency Latency              `json:"latency"`
	Ops     map[string]*OpReport `json:"ops"`
	RSS     *RSSReport           `json:"rss,omitempty"`
	Host    Host                 `json:"host"`
}

// Latency summarizes a histogram in microseconds, with its raw buckets as
// [largest value in ns, count] pairs.
type Latency struct {
	Count   uint64      `json:"count"`
	MinUS   float64     `json:"min_us"`
	MeanUS  float64     `json:"mean_us"`
	P50US   float64     `json:"p50_us"`
	P90US   float64     `json:"p90_us"`
	P99US   float64     `json:"p99_us"`
	P999US  float64     `json:"p99_9_us"`
	MaxUS   float64     `json:"max_us"`
	Buckets [][2]uint64 `json:"buckets_ns"`
}

// OpReport is one kind of request.
type OpReport struct {
	OK      uint64            `json:"ok"`
	Errors  map[string]uint64 `json:"errors"`
	Latency Latency           `json:"latency"`
}

// RSSReport is the server's resident memory during the run.
type RSSReport struct {
	PID            int    `json:"pid"`
	PeakBytes      uint64 `json:"peak_bytes"`
	EndBytes       uint64 `json:"end_bytes"`
	HighWaterBytes uint64 `json:"high_water_bytes"`
	Error          string `json:"error,omitempty"`
}

// Host is the machine the generator ran on.
type Host struct {
	OS        string `json:"os"`
	Arch      string `json:"arch"`
	CPUs      int    `json:"cpus"`
	GoVersion string `json:"go_version"`
}

func us(d time.Duration) float64 { return float64(d) / float64(time.Microsecond) }

func summarize(h *Histogram) Latency {
	l := Latency{
		Count:   h.Count(),
		MinUS:   us(h.Min()),
		MeanUS:  us(h.Mean()),
		P50US:   us(h.Quantile(0.50)),
		P90US:   us(h.Quantile(0.90)),
		P99US:   us(h.Quantile(0.99)),
		P999US:  us(h.Quantile(0.999)),
		MaxUS:   us(h.Max()),
		Buckets: [][2]uint64{},
	}
	h.Buckets(func(upTo time.Duration, n uint64) { l.Buckets = append(l.Buckets, [2]uint64{uint64(upTo), n}) })
	return l
}

// NewReport turns a result into a report.
func NewReport(target, workload, arrival string, r *Result) *Report {
	rep := &Report{
		Target:          target,
		Workload:        workload,
		Mode:            "open",
		Arrival:         arrival,
		OfferedRate:     r.Config.Rate,
		Workers:         r.Config.Workers,
		WarmupSeconds:   r.Config.Warmup.Seconds(),
		DurationSeconds: r.Config.Duration.Seconds(),
		Seed:            r.Config.Seed,
		Offered:         r.Offered,
		Completed:       r.Completed,
		Failed:          r.Failed,
		Unsent:          r.Unsent,
		Throughput:      r.Throughput(),
		Latency:         summarize(&r.Arrival),
		Ops:             map[string]*OpReport{},
		Host:            Host{OS: runtime.GOOS, Arch: runtime.GOARCH, CPUs: runtime.NumCPU(), GoVersion: runtime.Version()},
	}
	if r.Config.Rate == 0 {
		rep.Mode, rep.Arrival = "closed", ""
	}
	for _, name := range r.OpNames() {
		s := r.Ops[name]
		rep.Ops[name] = &OpReport{OK: s.OK, Errors: s.Errors, Latency: summarize(&s.Latency)}
	}
	return rep
}

// WriteText prints the report for a person.
func (r *Report) WriteText(w io.Writer) {
	fmt.Fprintf(w, "%s %s, %s loop", r.Target, r.Workload, r.Mode)
	if r.Mode == "open" {
		fmt.Fprintf(w, " at %g/s (%s)", r.OfferedRate, r.Arrival)
	}
	fmt.Fprintf(w, ", %d workers, %gs measured\n", r.Workers, r.DurationSeconds)
	fmt.Fprintf(w, "arrivals   offered %d  completed %d  failed %d  unsent %d\n", r.Offered, r.Completed, r.Failed, r.Unsent)
	fmt.Fprintf(w, "throughput %.0f/s\n", r.Throughput)
	fmt.Fprintf(w, "%-10s %10s %10s %10s %10s %10s %10s\n", "latency", "count", "p50", "p90", "p99", "p99.9", "max")
	row := func(name string, l Latency) {
		fmt.Fprintf(w, "%-10s %10d %10s %10s %10s %10s %10s\n", name, l.Count,
			fmtUS(l.P50US), fmtUS(l.P90US), fmtUS(l.P99US), fmtUS(l.P999US), fmtUS(l.MaxUS))
	}
	row("arrival", r.Latency)
	names := slices.Sorted(maps.Keys(r.Ops))
	for _, n := range names {
		row(n, r.Ops[n].Latency)
	}
	for _, n := range names {
		for _, class := range slices.Sorted(maps.Keys(r.Ops[n].Errors)) {
			fmt.Fprintf(w, "errors     %s: %d × %s\n", n, r.Ops[n].Errors[class], class)
		}
	}
	if r.RSS != nil {
		fmt.Fprintf(w, "server rss peak %.1f MiB, at end %.1f MiB, high-water %.1f MiB", mib(r.RSS.PeakBytes), mib(r.RSS.EndBytes), mib(r.RSS.HighWaterBytes))
		if r.RSS.Error != "" {
			fmt.Fprintf(w, " (sampling stopped: %s)", r.RSS.Error)
		}
		fmt.Fprintln(w)
	}
}

func mib(b uint64) float64 { return float64(b) / (1 << 20) }

// fmtUS prints microseconds at a readable scale.
func fmtUS(v float64) string {
	switch {
	case v >= 1e6:
		return strconv.FormatFloat(v/1e6, 'f', 2, 64) + "s"
	case v >= 1e3:
		return strconv.FormatFloat(v/1e3, 'f', 2, 64) + "ms"
	default:
		return strconv.FormatFloat(v, 'f', 0, 64) + "µs"
	}
}

func writeJSON(path string, rep *Report, stdout io.Writer) error {
	b, err := json.MarshalIndent(rep, "", "  ")
	if err != nil {
		return err
	}
	b = append(b, '\n')
	if path == "-" {
		_, err = stdout.Write(b)
		return err
	}
	return os.WriteFile(path, b, 0o644)
}
