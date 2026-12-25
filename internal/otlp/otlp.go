// Package otlp sends the server's sampled spans to an OpenTelemetry
// collector over OTLP/HTTP with JSON bodies
// (https://opentelemetry.io/docs/specs/otlp/#otlphttp), on net/http and
// encoding/json alone.
//
// A request hands its finished span to the exporter without blocking: the
// span is copied into a bounded queue, or dropped and counted when the
// queue is full, so a slow or absent collector never slows a request. One
// goroutine batches the queue and posts each batch, retrying the failures
// the specification calls retryable with backoff and honouring
// Retry-After.
package otlp

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/laiwf94/ledgerd/internal/metrics"
	"github.com/laiwf94/ledgerd/internal/trace"
)

// Defaults for Config's zero values.
const (
	DefaultInterval    = time.Second
	DefaultMaxBatch    = 512
	DefaultQueueSize   = 4096
	DefaultTimeout     = 10 * time.Second
	DefaultBackoff     = 500 * time.Millisecond
	DefaultMaxBackoff  = 10 * time.Second
	DefaultMaxAttempts = 5
)

// maxResponseBytes bounds how much of a collector's reply is read.
const maxResponseBytes = 64 << 10

// Config configures an Exporter.
type Config struct {
	// Endpoint is the collector's OTLP/HTTP traces URL, such as
	// http://collector:4318/v1/traces. It is used as given.
	Endpoint string
	// Header is sent with every export, such as an Authorization header.
	Header http.Header
	// Resource attributes: service.name (default "ledgerd"),
	// service.version and service.instance.id when set.
	ServiceName, ServiceVersion, InstanceID string
	// Interval is the longest a span waits in the queue before its batch
	// is sent (DefaultInterval); a batch is also sent once MaxBatch spans
	// are waiting (DefaultMaxBatch).
	Interval time.Duration
	MaxBatch int
	// QueueSize is the most spans waiting to be sent; spans beyond it are
	// dropped (DefaultQueueSize).
	QueueSize int
	// Timeout bounds each export request (DefaultTimeout).
	Timeout time.Duration
	// A batch the collector refuses with a retryable status (429, 502,
	// 503, 504) or that cannot reach it is tried MaxAttempts times in all
	// (DefaultMaxAttempts), waiting Backoff after the first failure and
	// doubling up to MaxBackoff (DefaultBackoff, DefaultMaxBackoff), or as
	// long as a Retry-After header asks, at most MaxBackoff.
	Backoff, MaxBackoff time.Duration
	MaxAttempts         int
	// Client sends the exports; a client of its own when nil.
	Client  *http.Client
	Logger  *slog.Logger
	Metrics *metrics.Registry
}

// Exporter batches finished spans and posts them to a collector. It
// implements trace.Sink.
type Exporter struct {
	cfg      Config
	endpoint string
	queue    chan trace.Record
	flushc   chan chan struct{}
	stop     chan struct{}
	done     chan struct{}
	stopOnce sync.Once
	// stopCtx is cancelled when Close's context ends, ending any export
	// or wait in progress.
	stopCtx    context.Context
	stopCancel context.CancelFunc

	mExported, mBatches                    *metrics.Counter
	mDropQueue, mDropFailed, mDropRejected *metrics.Counter
	mExportFailures                        *metrics.Counter
	mExportSeconds                         *metrics.Histogram
	buf                                    bytes.Buffer
	scopeVersion                           string
	resource                               resource
	spans                                  []span // reused between batches
	sleep                                  func(ctx context.Context, d time.Duration) bool
}

// New starts an exporter. Close it to send what is queued and stop.
func New(cfg Config) (*Exporter, error) {
	u, err := url.Parse(cfg.Endpoint)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		return nil, errors.New("otlp: the endpoint must be an http or https URL")
	}
	if u.User != nil {
		return nil, errors.New("otlp: the endpoint must not carry credentials; send them in a header")
	}
	if cfg.ServiceName == "" {
		cfg.ServiceName = "ledgerd"
	}
	if cfg.Interval <= 0 {
		cfg.Interval = DefaultInterval
	}
	if cfg.MaxBatch <= 0 {
		cfg.MaxBatch = DefaultMaxBatch
	}
	if cfg.QueueSize <= 0 {
		cfg.QueueSize = DefaultQueueSize
	}
	if cfg.Timeout <= 0 {
		cfg.Timeout = DefaultTimeout
	}
	if cfg.Backoff <= 0 {
		cfg.Backoff = DefaultBackoff
	}
	if cfg.MaxBackoff <= 0 {
		cfg.MaxBackoff = DefaultMaxBackoff
	}
	if cfg.MaxAttempts <= 0 {
		cfg.MaxAttempts = DefaultMaxAttempts
	}
	if cfg.Client == nil {
		cfg.Client = &http.Client{}
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.New(slog.NewJSONHandler(io.Discard, nil))
	}
	if cfg.Metrics == nil {
		cfg.Metrics = metrics.New()
	}
	m := cfg.Metrics
	const dropHelp = "Sampled spans not delivered to the OTLP collector, by reason: queue_full (the queue was full), export_failed (the collector could not be reached or refused the batch) or rejected (the collector reported them rejected)."
	e := &Exporter{cfg: cfg, endpoint: u.String(),
		queue: make(chan trace.Record, cfg.QueueSize), flushc: make(chan chan struct{}),
		stop: make(chan struct{}), done: make(chan struct{}),
		mExported:       m.Counter("ledgerd_otlp_spans_exported_total", "", "Spans the OTLP collector accepted."),
		mBatches:        m.Counter("ledgerd_otlp_exports_total", "", "Batches of spans the OTLP collector accepted."),
		mDropQueue:      m.Counter("ledgerd_otlp_spans_dropped_total", `reason="queue_full"`, dropHelp),
		mDropFailed:     m.Counter("ledgerd_otlp_spans_dropped_total", `reason="export_failed"`, dropHelp),
		mDropRejected:   m.Counter("ledgerd_otlp_spans_dropped_total", `reason="rejected"`, dropHelp),
		mExportFailures: m.Counter("ledgerd_otlp_export_failures_total", "", "Export requests that failed, each retry counted."),
		mExportSeconds:  m.Histogram("ledgerd_otlp_export_duration_seconds", "", "Time to send one batch of spans to the OTLP collector, retries included."),
		sleep:           sleepCtx,
	}
	e.stopCtx, e.stopCancel = context.WithCancel(context.Background())
	e.resource = resource{Attributes: []attr{strAttr("service.name", cfg.ServiceName)}}
	if cfg.ServiceVersion != "" {
		e.resource.Attributes = append(e.resource.Attributes, strAttr("service.version", cfg.ServiceVersion))
		e.scopeVersion = cfg.ServiceVersion
	}
	if cfg.InstanceID != "" {
		e.resource.Attributes = append(e.resource.Attributes, strAttr("service.instance.id", cfg.InstanceID))
	}
	go e.run()
	return e, nil
}

// Export queues a finished span. It never blocks: when the queue is full
// the span is dropped and counted. Spans exported after Close are dropped.
func (e *Exporter) Export(r trace.Record) {
	select {
	case <-e.stop:
		e.mDropQueue.Inc()
		return
	default:
	}
	select {
	case e.queue <- r:
	default:
		e.mDropQueue.Inc()
	}
}

// Flush sends every span queued before it was called and waits until that
// batch has been delivered, dropped, or ctx ends.
func (e *Exporter) Flush(ctx context.Context) error {
	ack := make(chan struct{})
	select {
	case e.flushc <- ack:
	case <-e.done:
		return errors.New("otlp: the exporter is closed")
	case <-ctx.Done():
		return ctx.Err()
	}
	select {
	case <-ack:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Close stops taking spans, sends the ones queued, and returns once they
// are delivered or dropped. When ctx ends first, the export in progress is
// abandoned and the rest are dropped.
func (e *Exporter) Close(ctx context.Context) error {
	e.stopOnce.Do(func() { close(e.stop) })
	select {
	case <-e.done:
		return nil
	case <-ctx.Done():
		e.stopCancel()
		<-e.done
		return ctx.Err()
	}
}

func (e *Exporter) run() {
	defer close(e.done)
	defer e.stopCancel()
	batch := make([]trace.Record, 0, e.cfg.MaxBatch)
	tick := time.NewTicker(e.cfg.Interval)
	defer tick.Stop()
	send := func() {
		for len(batch) > 0 {
			n := min(len(batch), e.cfg.MaxBatch)
			e.send(batch[:n])
			batch = append(batch[:0], batch[n:]...)
		}
	}
	// drain moves what is queued now into the batch, sending each full one.
	drain := func() {
		for {
			select {
			case r := <-e.queue:
				batch = append(batch, r)
				if len(batch) >= e.cfg.MaxBatch {
					send()
				}
			default:
				return
			}
		}
	}
	for {
		select {
		case r := <-e.queue:
			batch = append(batch, r)
			if len(batch) >= e.cfg.MaxBatch {
				send()
			}
		case <-tick.C:
			send()
		case ack := <-e.flushc:
			drain()
			send()
			close(ack)
		case <-e.stop:
			drain()
			send()
			return
		}
	}
}

// send posts one batch, retrying as Config says, and counts the outcome.
func (e *Exporter) send(recs []trace.Record) {
	start := time.Now()
	defer func() { e.mExportSeconds.Observe(time.Since(start)) }()
	body, nspans, err := e.encode(recs)
	if err != nil { // only a bug can get here: every value is a string or number
		e.cfg.Logger.Error("otlp: encoding spans", "error", err.Error())
		e.mDropFailed.Add(uint64(nspans))
		return
	}
	backoff := e.cfg.Backoff
	for attempt := 1; ; attempt++ {
		rejected, retryAfter, err := e.post(body)
		if err == nil {
			e.mBatches.Inc()
			e.mExported.Add(uint64(nspans - rejected))
			if rejected > 0 {
				e.mDropRejected.Add(uint64(rejected))
			}
			return
		}
		e.mExportFailures.Inc()
		var perm permanentError
		if errors.As(err, &perm) || attempt >= e.cfg.MaxAttempts || e.stopCtx.Err() != nil {
			e.cfg.Logger.Warn("otlp: spans dropped", "spans", nspans, "attempts", attempt, "error", err.Error())
			e.mDropFailed.Add(uint64(nspans))
			return
		}
		wait := backoff
		if retryAfter > 0 {
			wait = retryAfter
		}
		wait = min(wait, e.cfg.MaxBackoff)
		backoff = min(2*backoff, e.cfg.MaxBackoff)
		if !e.sleep(e.stopCtx, wait) {
			e.cfg.Logger.Warn("otlp: spans dropped at shutdown", "spans", nspans, "attempts", attempt, "error", err.Error())
			e.mDropFailed.Add(uint64(nspans))
			return
		}
	}
}

// permanentError is a refusal that trying again will not change.
type permanentError struct{ error }

// post sends one encoded batch. It returns how many spans the collector
// reported rejected, and on a retryable failure how long a Retry-After
// header asked to wait.
func (e *Exporter) post(body []byte) (rejected int, retryAfter time.Duration, err error) {
	ctx, cancel := context.WithTimeout(e.stopCtx, e.cfg.Timeout)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, e.endpoint, bytes.NewReader(body))
	if err != nil {
		return 0, 0, permanentError{err}
	}
	for k, v := range e.cfg.Header {
		req.Header[k] = v
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := e.cfg.Client.Do(req)
	if err != nil {
		return 0, 0, err // the network: retryable
	}
	defer resp.Body.Close()
	reply, _ := io.ReadAll(io.LimitReader(resp.Body, maxResponseBytes))
	switch {
	case resp.StatusCode >= 200 && resp.StatusCode < 300:
		var ok exportResponse
		if len(bytes.TrimSpace(reply)) > 0 && json.Unmarshal(reply, &ok) == nil && ok.PartialSuccess != nil {
			n, _ := strconv.Atoi(string(ok.PartialSuccess.RejectedSpans))
			if n > 0 {
				e.cfg.Logger.Warn("otlp: the collector rejected spans", "rejected", n, "message", ok.PartialSuccess.ErrorMessage)
			}
			return max(n, 0), 0, nil
		}
		return 0, 0, nil
	case resp.StatusCode == http.StatusTooManyRequests, resp.StatusCode == http.StatusBadGateway,
		resp.StatusCode == http.StatusServiceUnavailable, resp.StatusCode == http.StatusGatewayTimeout:
		return 0, parseRetryAfter(resp.Header.Get("Retry-After"), time.Now()), fmt.Errorf("otlp: the collector answered %d%s", resp.StatusCode, statusMessage(reply))
	default:
		return 0, 0, permanentError{fmt.Errorf("otlp: the collector answered %d%s", resp.StatusCode, statusMessage(reply))}
	}
}

// statusMessage is the message of the google.rpc.Status a collector sends
// with a failure, if it sent one.
func statusMessage(reply []byte) string {
	var st struct {
		Message string `json:"message"`
	}
	if json.Unmarshal(reply, &st) == nil && st.Message != "" {
		return ": " + st.Message
	}
	return ""
}

// parseRetryAfter reads a Retry-After header: a number of seconds or an
// HTTP date. Zero means none, or one that has passed.
func parseRetryAfter(h string, now time.Time) time.Duration {
	h = strings.TrimSpace(h)
	if h == "" {
		return 0
	}
	if n, err := strconv.ParseInt(h, 10, 64); err == nil {
		if n <= 0 {
			return 0
		}
		return time.Duration(min(n, 24*3600)) * time.Second
	}
	if t, err := http.ParseTime(h); err == nil && t.After(now) {
		return t.Sub(now)
	}
	return 0
}

func sleepCtx(ctx context.Context, d time.Duration) bool {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C:
		return true
	case <-ctx.Done():
		return false
	}
}
