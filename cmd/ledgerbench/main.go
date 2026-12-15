// Command ledgerbench drives a running ledger over HTTP (or TigerBeetle's
// own protocol) and reports the throughput and latency it saw.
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
// (Linux) during the run.
//
// Targets (-target):
//
//	ledgerd      ledgerd's API, with -key
//	formance     Formance Ledger's v2 API, in the ledger named -ledger
//	tigerbeetle  a TigerBeetle 0.18 replica at -url tcp://host:port (default
//	             tcp://127.0.0.1:3000), over its binary protocol, on ledger
//	             -tb-ledger of cluster -tb-cluster, as client release -tb-release,
//	             with at most -tb-sessions sessions (32, as many connections
//	             as a 0.18 replica accepts; more workers share them)
//
// -docker IMAGE runs the target in a container on this machine first:
// docker run with each -docker-flag before the image and each -docker-arg
// after it, publishing container port -docker-port on a free local port
// that replaces the port of -url. The report then adds the image's size,
// the time from docker run, and from the process starting, to the
// target's first ready answer (its cold start), and the resident memory
// of the container's main process; the container is removed at the end.
//
// ledgerbench compare BASE_DIR HEAD_DIR judges the -json reports of two
// builds against each other and exits 1 when the second is more than
// -threshold percent (5) worse in throughput, p99 or peak memory; see
// compare.go. bench/gate.sh runs it in CI.
//
// The exit status is 1 when setup fails or any measured arrival failed or
// was never sent, 2 for bad flags.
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
	ledger   string

	tbCluster uint64
	tbRelease string
	tbLedger  uint
	// tbSessions caps the client sessions, each on its own connection.
	tbSessions int

	docker       ContainerSpec
	readyTimeout time.Duration
}

// stringList is a flag that may be given more than once.
type stringList []string

func (l *stringList) String() string     { return strings.Join(*l, " ") }
func (l *stringList) Set(v string) error { *l = append(*l, v); return nil }

func parseFlags(args []string, stderr io.Writer) (*options, error) {
	o := &options{}
	fs := flag.NewFlagSet("ledgerbench", flag.ContinueOnError)
	fs.SetOutput(stderr)
	fs.StringVar(&o.target, "target", "ledgerd", "ledger under test: ledgerd, formance or tigerbeetle")
	fs.StringVar(&o.url, "url", "http://localhost:8080", "base URL of the target; tcp://host:port for tigerbeetle (default tcp://127.0.0.1:3000)")
	fs.StringVar(&o.key, "key", os.Getenv("LEDGERD_API_KEY"), "API key with read and write permission (default $LEDGERD_API_KEY); for formance, a bearer token if it needs one")
	fs.StringVar(&o.ledger, "ledger", "ledgerbench", "ledger to use on a formance target, created if missing")
	fs.Uint64Var(&o.tbCluster, "tb-cluster", 0, "cluster ID of a tigerbeetle target")
	fs.StringVar(&o.tbRelease, "tb-release", "0.18.0", "client release to present to a tigerbeetle target, which must accept it")
	fs.UintVar(&o.tbLedger, "tb-ledger", 1, "ledger number for tigerbeetle accounts and transfers")
	fs.IntVar(&o.tbSessions, "tb-sessions", tbConnectionsMax, "most client sessions on a tigerbeetle target, each its own connection; workers beyond it wait for a free session")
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
	fs.StringVar(&o.docker.Image, "docker", "", "image to run the target from in Docker on this machine, removed after the run")
	fs.Var((*stringList)(&o.docker.Flags), "docker-flag", "argument to docker run before the image, such as --env=K=V (repeatable)")
	fs.Var((*stringList)(&o.docker.Args), "docker-arg", "argument after the image, to its entry point (repeatable)")
	fs.IntVar(&o.docker.Port, "docker-port", 0, "container port to publish on a free port of 127.0.0.1, which replaces the port of -url; 0 uses -url as given")
	fs.DurationVar(&o.readyTimeout, "ready-timeout", time.Minute, "longest a -docker target may take to answer ready")
	fs.StringVar(&o.jsonOut, "json", "", "write the full report as JSON to this file; - writes it to standard output and the summary to standard error")
	if err := fs.Parse(args); err != nil {
		return nil, err
	}
	if fs.NArg() > 0 {
		return nil, fmt.Errorf("unexpected argument %q", fs.Arg(0))
	}
	urlSet := false
	fs.Visit(func(f *flag.Flag) { urlSet = urlSet || f.Name == "url" })
	if o.target == "tigerbeetle" && !urlSet {
		o.url = "tcp://127.0.0.1:3000"
	}
	switch {
	case o.target != "ledgerd" && o.target != "formance" && o.target != "tigerbeetle":
		return nil, fmt.Errorf("unknown target %q (want ledgerd, formance or tigerbeetle)", o.target)
	case o.target == "ledgerd" && o.key == "":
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
	case o.docker.Image != "" && o.pid != 0:
		return nil, errors.New("-pid and -docker cannot be used together: a -docker run samples the container's process")
	case o.docker.Image == "" && (len(o.docker.Flags) > 0 || len(o.docker.Args) > 0 || o.docker.Port != 0):
		return nil, errors.New("-docker-flag, -docker-arg and -docker-port need -docker")
	case o.docker.Port < 0 || o.docker.Port > 65535:
		return nil, errors.New("-docker-port must be from 0 to 65535")
	case o.readyTimeout <= 0:
		return nil, errors.New("-ready-timeout must be positive")
	}
	if o.target == "tigerbeetle" {
		if _, err := tbAddress(o.url); err != nil {
			return nil, err
		}
		if _, err := parseTBRelease(o.tbRelease); err != nil {
			return nil, fmt.Errorf("-tb-release: %w", err)
		}
		if o.tbLedger == 0 || o.tbLedger > 1<<32-1 {
			return nil, errors.New("-tb-ledger must be from 1 to 4294967295")
		}
		if o.tbSessions < 1 {
			return nil, errors.New("-tb-sessions must be at least 1")
		}
	} else if err := checkBaseURL(o.url); err != nil {
		return nil, err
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
	if len(args) > 0 && args[0] == "compare" {
		return runCompare(args[1:], stdout, stderr)
	}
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
	t, err := newTarget(o, o.url)
	if err != nil {
		fmt.Fprintln(stderr, "ledgerbench:", err)
		return 2
	}
	var rep *Report
	if o.docker.Image != "" {
		rep, err = benchContainer(ctx, o, newDockerCLI(), wl, stderr)
	} else {
		rep, err = bench(ctx, o, t, wl, stderr)
	}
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

// newTarget returns the target -target names, at base.
func newTarget(o *options, base string) (Target, error) {
	switch o.target {
	case "formance":
		return newFormanceTarget(base, o.ledger, o.key, o.run.Workers, o.timeout)
	case "tigerbeetle":
		return newTigerbeetleTarget(base, o.tbCluster, o.tbRelease, uint32(o.tbLedger), min(o.run.Workers, o.tbSessions), o.timeout)
	}
	return newLedgerdTarget(base, o.key, o.run.Workers, o.timeout)
}

// benchContainer starts the target in Docker, times its cold start, runs
// the benchmark against it while sampling the container's process, and
// removes the container, whether or not the run worked.
func benchContainer(ctx context.Context, o *options, d *dockerCLI, wl Workload, log io.Writer) (*Report, error) {
	fmt.Fprintf(log, "starting %s in Docker\n", o.docker.Image)
	c, err := d.Start(ctx, o.docker)
	if err != nil {
		return nil, err
	}
	defer func() {
		if err := d.Remove(context.WithoutCancel(ctx), c.ID); err != nil {
			fmt.Fprintf(log, "ledgerbench: removing container %s: %v\n", short(c.ID), err)
		}
	}()
	base := o.url
	if c.HostPort != 0 {
		if base, err = withPort(o.url, c.HostPort); err != nil {
			return nil, err
		}
	}
	t, err := newTarget(o, base)
	if err != nil {
		return nil, err
	}
	r, ok := t.(Readier)
	if !ok {
		return nil, fmt.Errorf("target %s cannot say when it is ready", t.Name())
	}
	ready, err := WaitReady(ctx, r, 2*time.Millisecond, o.readyTimeout)
	if err != nil {
		if logs := d.Logs(context.WithoutCancel(ctx), c.ID); logs != "" {
			err = fmt.Errorf("%w; container output ends:\n%s", err, logs)
		}
		return nil, err
	}
	cr := &ContainerReport{
		Image:                c.Image,
		ImageID:              c.ImageID,
		ImageBytes:           c.ImageBytes,
		LaunchToReadySeconds: ready.Sub(c.Launched).Seconds(),
		StartToReadySeconds:  ready.Sub(c.Started).Seconds(),
		PID:                  c.PID,
	}
	fmt.Fprintf(log, "container %s ready %.0f ms after docker run, %.0f ms after its process started\n",
		short(c.ID), cr.LaunchToReadySeconds*1e3, cr.StartToReadySeconds*1e3)
	run := *o
	run.pid = c.PID
	rep, err := bench(ctx, &run, t, wl, log)
	if err != nil {
		return nil, err
	}
	rep.Container = cr
	return rep, nil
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
	// Container is set when the run started the target in Docker.
	Container *ContainerReport `json:"container,omitempty"`
	Host      Host             `json:"host"`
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
	if c := r.Container; c != nil {
		fmt.Fprintf(w, "container  image %s %.1f MiB, ready %s after docker run, %s after its process started\n",
			c.Image, mib(uint64(c.ImageBytes)), fmtUS(c.LaunchToReadySeconds*1e6), fmtUS(c.StartToReadySeconds*1e6))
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
