// Package api serves the ledger over HTTP with JSON bodies.
package api

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/laiwf94/ledgerd/internal/backup"
	"github.com/laiwf94/ledgerd/internal/export"
	"github.com/laiwf94/ledgerd/internal/ledger"
	"github.com/laiwf94/ledgerd/internal/metrics"
	"github.com/laiwf94/ledgerd/internal/recon"
	"github.com/laiwf94/ledgerd/internal/trace"
)

// Request limits.
const (
	MaxBodyBytes = 1 << 20
	// MaxBatchBodyBytes caps a batch request. The ledger checks separately
	// that the batch fits in one log record.
	MaxBatchBodyBytes  = ledger.MaxBatchBytes
	DefaultTimeout     = 5 * time.Second
	DefaultWindowDays  = 3
	MaxReconcileDays   = 366
	defaultLimit       = 100
	requestIDHeader    = "X-Request-Id"
	idempotencyHeader  = "Idempotency-Key"
	replayedHeader     = "Idempotent-Replayed"
	minSecretLength    = 16
	dateLayout         = "2006-01-02"
	maxQueryValueBytes = 64
	// MaxConcurrentReconciles bounds the memory reconciliation can use: each
	// one holds a statement of up to 4 MiB and up to 100,000 movements.
	MaxConcurrentReconciles = 4
)

// Config configures a Server.
type Config struct {
	Ledger *ledger.Ledger
	// APIKeys are bearer tokens with every permission over every account,
	// named env-1, env-2 and so on (see EnvKeys).
	APIKeys []string
	// Keys are scoped API keys, usually from a key file (see ParseKeyFile).
	// APIKeys and Keys together must not be empty.
	Keys []KeySpec
	// LoadKeys, when set, reads the scoped keys again for ReloadKeys and
	// POST /v1/admin/keys/reload, usually from the key file. APIKeys stay
	// as they are across reloads.
	LoadKeys func() ([]KeySpec, error)
	// AdminToken guards /v1/admin. When empty, admin endpoints answer only
	// requests from a loopback address that carry a valid API key with the
	// admin permission.
	AdminToken string
	Logger     *slog.Logger
	Metrics    *metrics.Registry
	Timeout    time.Duration
	// CursorSecret signs listing cursors. When empty the signing key is
	// derived from the API key secrets at start, so cursors survive restarts
	// but stop working when the key set changes; a reload keeps the key the
	// server started with, so cursors outlive a reload.
	CursorSecret string
	// StreamHeartbeat is how long an idle entry stream waits before it
	// sends a heartbeat; DefaultStreamHeartbeat when zero.
	StreamHeartbeat time.Duration
	// StreamWriteTimeout is how long a write to an entry stream may take
	// before the consumer counts as too slow and is disconnected;
	// DefaultStreamWriteTimeout when zero.
	StreamWriteTimeout time.Duration
	// MaxStreams caps the open entry streams; DefaultMaxStreams when zero.
	MaxStreams int
	// RateLimit is the token bucket of every key without a rate_limit of
	// its own, LEDGERD_API_KEYS keys included; the zero value means none.
	// Reloads keep it.
	RateLimit RateLimit
	// Clock tells the rate limiter the time; time.Now when nil.
	Clock func() time.Time
	// ReadWait is the longest a read with min_seq waits for the ledger to
	// reach that position before it answers 503 lagging; DefaultReadWait
	// when zero, no wait at all when negative, at most MaxReadWait.
	ReadWait time.Duration
	// ExportSigner signs export manifests. When nil the server makes a
	// random key that lasts until it stops, which only suits tests and
	// in-memory ledgers: files exported before a restart can no longer be
	// checked against GET /v1/export/key.
	ExportSigner *export.Signer
	// Promote, when set, serves POST /v1/admin/promote: it stops the
	// replication client, fences the old leader and copies the rest of its
	// log (replica.Fence, replica.CatchUp), promotes the ledger
	// (ledger.Ledger.Promote) and starts what only a leader runs. When nil
	// the endpoint promotes the ledger alone.
	Promote PromoteFunc
	// BackupDir is where POST /v1/admin/backup writes backups, each in a
	// directory of its own (backup.FSTarget), when BackupTarget is nil.
	BackupDir string
	// BackupTarget is where backups are kept; when it and BackupDir are
	// both unset the endpoint is refused.
	BackupTarget backup.Target
	// TraceSampler picks which traces that start at this server are
	// recorded; a request continuing a caller's trace keeps the caller's
	// sampled flag. The zero value samples none of them.
	TraceSampler trace.Sampler
	// Spans, when set, gets every sampled request's span once its reply is
	// written, such as an OTLP exporter (otlp.Exporter).
	Spans trace.Sink
}

// Server is the HTTP API.
type Server struct {
	l       *ledger.Ledger
	keys    atomic.Pointer[keyset]
	rl      *limiter
	reload  keyReloader
	admin   *[sha256.Size]byte
	log     *slog.Logger
	m       *metrics.Registry
	timeout time.Duration
	mux     *http.ServeMux
	recon   chan struct{}
	cursors cursorCodec
	streams *streams
	exports chan struct{}
	signer  *export.Signer
	// routes are the patterns registered, with the permission each needs
	// ("" for none), so tests can check every route.
	routes map[string]Permission

	mExports, mExportFailed, mExportEntries, mExportBytes *metrics.Counter

	readWait                 time.Duration
	mReadWaits, mReadLagging *metrics.Counter
	// mReplays counts requests answered from the idempotency store. It is
	// registered at start, so a rate over it exists before the first replay.
	mReplays *metrics.Counter

	promoteFn PromoteFunc
	backups   backups

	shipments                          chan struct{}
	mShipReads, mShipBytes, mShipSnaps *metrics.Counter

	sampler trace.Sampler
	spans   trace.Sink

	// observe, when set, is told of every JSON body a route decodes and
	// every JSON response it writes. Only tests set it: the OpenAPI test
	// checks the fields of each value against api/openapi.yaml.
	observe observer
}

// observer receives a value a route decoded from a request body (request
// true, status 0) or wrote as a JSON response with its status. pattern is
// the route's pattern, as in Server.routes.
type observer func(pattern string, request bool, status int, v any)

// CheckSecrets reports whether the API keys, scoped keys and admin token
// are acceptable to New. Callers can run it before opening storage so a bad
// configuration fails without touching the data directory.
func CheckSecrets(apiKeys []string, keys []KeySpec, adminToken string) error {
	return CheckKeys(append(EnvKeys(apiKeys), keys...), adminToken)
}

// New builds a server. It returns an error for unsafe configuration.
func New(cfg Config) (*Server, error) {
	if cfg.Ledger == nil {
		return nil, errors.New("api: a ledger is required")
	}
	keys := append(EnvKeys(cfg.APIKeys), cfg.Keys...)
	if err := CheckKeys(keys, cfg.AdminToken); err != nil {
		return nil, err
	}
	if err := cfg.RateLimit.Check(); err != nil {
		return nil, fmt.Errorf("api: the default rate limit: %w", err)
	}
	if cfg.CursorSecret != "" && len(cfg.CursorSecret) < minSecretLength {
		return nil, fmt.Errorf("api: the cursor secret must be at least %d characters", minSecretLength)
	}
	s := &Server{l: cfg.Ledger, log: cfg.Logger, m: cfg.Metrics, timeout: cfg.Timeout, recon: make(chan struct{}, MaxConcurrentReconciles),
		cursors: newCursorCodec(cfg.CursorSecret, secretsOf(keys)), sampler: cfg.TraceSampler, spans: cfg.Spans}
	clock := cfg.Clock
	if clock == nil {
		clock = time.Now
	}
	s.rl = newLimiter(cfg.RateLimit, clock)
	first := newKeyset(keys, 1, s.rl.def)
	s.rl.attach(first)
	s.keys.Store(first)
	s.reload = keyReloader{env: EnvKeys(cfg.APIKeys), load: cfg.LoadKeys, adminToken: cfg.AdminToken}
	if cfg.AdminToken != "" {
		sum := sha256.Sum256([]byte(cfg.AdminToken))
		s.admin = &sum
	}
	if s.log == nil {
		s.log = slog.New(slog.NewJSONHandler(io.Discard, nil))
	}
	if s.m == nil {
		s.m = metrics.New()
	}
	if s.timeout <= 0 {
		s.timeout = DefaultTimeout
	}
	switch {
	case cfg.ReadWait > MaxReadWait:
		return nil, fmt.Errorf("api: the read wait must be at most %s", MaxReadWait)
	case cfg.ReadWait < 0:
		s.readWait = 0
	case cfg.ReadWait == 0:
		s.readWait = DefaultReadWait
	default:
		s.readWait = cfg.ReadWait
	}
	s.mReadWaits = s.m.Counter("ledgerd_read_waits_total", "", "Reads with min_seq that waited for the ledger to reach it.")
	s.mReadLagging = s.m.Counter("ledgerd_read_lagging_total", "", "Reads with min_seq answered 503 lagging because the ledger did not reach it in time.")
	s.mReplays = s.m.Counter("ledgerd_idempotent_replays_total", "", "Requests answered from the idempotency store.")
	s.streams = newStreams(cfg, s.m)
	s.exports = make(chan struct{}, MaxConcurrentExports)
	s.shipments = make(chan struct{}, MaxConcurrentShipments)
	s.signer = cfg.ExportSigner
	s.promoteFn = cfg.Promote
	if s.signer == nil {
		seed := make([]byte, export.SeedSize)
		_, _ = rand.Read(seed)
		s.signer, _ = export.NewSigner(seed)
	}
	s.initBackups(cfg)
	s.initReloadMetrics()
	s.initRateMetrics()
	s.warnExpired(first)
	s.mExports = s.m.Counter("ledgerd_exports_total", "", "Journal exports completed with a manifest.")
	s.mExportFailed = s.m.Counter("ledgerd_exports_failed_total", "", "Journal exports that ended before their manifest.")
	s.mExportEntries = s.m.Counter("ledgerd_export_entries_total", "", "Entries written by completed journal exports.")
	s.mExportBytes = s.m.Counter("ledgerd_export_bytes_total", "", "Bytes written by completed journal exports, manifests excluded.")

	s.mShipReads = s.m.Counter("ledgerd_replication_segment_reads_total", "", "Log segment reads served to followers in full.")
	s.mShipBytes = s.m.Counter("ledgerd_replication_shipped_bytes_total", "", "Log and snapshot bytes sent to followers.")
	s.mShipSnaps = s.m.Counter("ledgerd_replication_snapshot_reads_total", "", "Snapshot files served to followers being seeded, in full.")

	s.mux = http.NewServeMux()
	s.route("GET /healthz", s.healthz, authNone)
	s.route("GET /readyz", s.readyz, authNone)
	s.route("GET /metrics", wholeLedger(s.metricsHandler), authRead)
	s.route("POST /v1/accounts", s.createAccount, authWrite)
	s.route("GET /v1/accounts", s.listAccounts, authRead)
	s.route("GET /v1/accounts/{id}", s.getAccount, authRead)
	s.route("GET /v1/accounts/{id}/statement", s.statement, authRead)
	s.route("POST /v1/accounts/{id}/reconcile", s.reconcile, authReconcile, recon.MaxBytes)
	s.route("POST /v1/accounts/{id}/freeze", s.accountStatus(func(c *ledger.Command, sp *ledger.StatusSpec) { c.FreezeAccount = sp }), authWrite)
	s.route("POST /v1/accounts/{id}/unfreeze", s.accountStatus(func(c *ledger.Command, sp *ledger.StatusSpec) { c.UnfreezeAccount = sp }), authWrite)
	s.route("POST /v1/accounts/{id}/close", s.accountStatus(func(c *ledger.Command, sp *ledger.StatusSpec) { c.CloseAccount = sp }), authWrite)
	s.route("POST /v1/accounts/{id}/limits", s.setLimit, authWrite)
	s.route("GET /v1/accounts/{id}/limits", s.limits, authRead)
	s.route("POST /v1/transfers", s.createTransfer, authWrite)
	s.route("POST /v1/transfers/batch", s.createBatch, authWrite, MaxBatchBodyBytes)
	s.route("GET /v1/transfers", s.listTransfers, authRead)
	s.route("GET /v1/transfers/{id}", s.getTransfer, authRead)
	s.route("POST /v1/scheduled-transfers", s.createSchedule, authWrite)
	s.route("GET /v1/scheduled-transfers", s.listSchedules, authRead)
	s.route("GET /v1/scheduled-transfers/{id}", s.getSchedule, authRead)
	s.route("POST /v1/scheduled-transfers/{id}/cancel", s.cancelSchedule, authWrite)
	s.route("GET /v1/entries", s.listEntries, authRead)
	s.route("GET /v1/entries/stream", s.streamEntries, authRead)
	s.route("POST /v1/transfers/{id}/post", s.postTransfer, authWrite)
	s.route("POST /v1/transfers/{id}/void", s.voidTransfer, authWrite)
	s.route("POST /v1/transfers/{id}/increase", s.increaseTransfer, authWrite)
	s.route("POST /v1/transfers/{id}/extend", s.extendTransfer, authWrite)
	s.route("POST /v1/transfers/{id}/reverse", s.reverseTransfer, authWrite)
	s.route("GET /v1/export", wholeLedger(s.exportJournal), authRead)
	s.route("GET /v1/export/key", s.exportKey, authRead)
	s.route("POST /v1/webhooks", wholeLedger(s.createWebhook), authAdmin)
	s.route("GET /v1/webhooks", wholeLedger(s.listWebhooks), authAdmin)
	s.route("GET /v1/webhooks/{id}", wholeLedger(s.getWebhook), authAdmin)
	s.route("DELETE /v1/webhooks/{id}", wholeLedger(s.deleteWebhook), authAdmin)
	s.route("POST /v1/webhooks/{id}/replay", wholeLedger(s.replayWebhook), authAdmin)
	s.route("POST /v1/balance-monitors", s.createMonitor, authWrite)
	s.route("GET /v1/balance-monitors", s.listMonitors, authRead)
	s.route("GET /v1/balance-monitors/{id}", s.getMonitor, authRead)
	s.route("DELETE /v1/balance-monitors/{id}", s.deleteMonitor, authWrite)
	s.route("GET /v1/balance-alerts", s.listAlerts, authRead)
	s.route("POST /v1/periods/close", wholeLedger(s.closePeriod), authAdmin)
	s.route("GET /v1/periods", s.listPeriods, authRead)
	s.route("GET /v1/reports/trial-balance", wholeLedger(s.trialBalance), authRead)
	s.route("GET /v1/reports/balance-sheet", wholeLedger(s.balanceSheet), authRead)
	s.route("GET /v1/reports/income-statement", wholeLedger(s.incomeStatement), authRead)
	s.route("GET /v1/reconciliations", s.listRecons, authRead)
	s.route("GET /v1/reconciliations/{id}", s.getRecon, authRead)
	s.route("GET /v1/reconciliations/breaks/aging", s.reconAging, authRead)
	s.route("POST /v1/reconciliations/{id}/confirm", s.reviewRecon(false), authReconcile)
	s.route("POST /v1/reconciliations/{id}/reopen", s.reviewRecon(true), authReconcile)
	s.route("GET /v1/replication/segments", wholeLedger(s.epochAware(s.listSegments)), authAdmin)
	s.route("GET /v1/replication/segments/{first}", wholeLedger(s.epochAware(s.shipSegment)), authAdmin)
	s.route("GET /v1/replication/snapshot", wholeLedger(s.epochAware(s.shipSnapshot)), authAdmin)
	s.route("POST /v1/replication/fence", wholeLedger(s.fence), authAdmin)
	s.route("POST /v1/admin/promote", s.promote, authOperator)
	s.route("POST /v1/admin/backup", s.backup, authOperator)
	s.route("GET /v1/admin/invariants", s.invariants, authOperator)
	s.route("POST /v1/admin/keys/reload", s.reloadKeys, authOperator)
	s.route("/", func(http.ResponseWriter, *http.Request) error {
		return &apiError{http.StatusNotFound, "not_found", "no such endpoint"}
	}, authNone)
	return s, nil
}

// ServeHTTP implements http.Handler.
func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) { s.mux.ServeHTTP(w, r) }

type handler func(w http.ResponseWriter, r *http.Request) error

type authMode int

// The modes. Each key mode needs a valid API key holding its permission;
// authOperator is /v1/admin, which takes the admin token when one is set.
const (
	authNone authMode = iota
	authRead
	authWrite
	authReconcile
	authAdmin
	authOperator
)

// permission is the key permission a mode needs.
func (m authMode) permission() Permission {
	switch m {
	case authRead:
		return PermRead
	case authWrite:
		return PermWrite
	case authReconcile:
		return PermReconcile
	}
	return PermAdmin
}

// reqInfo is what the router learns about a request before its handler
// runs, kept in the request's context under trace.ContextKey: it carries
// the request's span, so the ledger finds the span where the router put
// everything else, at no cost of a context of its own.
type reqInfo struct {
	id   string     // the request ID
	p    *principal // the API key that made it, once authenticated
	span trace.Span // the server's span, under the caller's traceparent
	// obs and pattern are set only while a test observes the server.
	obs     observer
	pattern string
}

// TraceSpan makes a *reqInfo a trace.Carrier.
func (i *reqInfo) TraceSpan() *trace.Span { return &i.span }

func infoOf(r *http.Request) *reqInfo {
	i, _ := r.Context().Value(trace.ContextKey).(*reqInfo)
	return i
}

// requestIDOf returns the request's ID, or "" outside the router.
func requestIDOf(r *http.Request) string {
	if i := infoOf(r); i != nil {
		return i.id
	}
	return ""
}

// Header values the router sets on every response. They are shared by
// every response and never modified: a later Set replaces the slice, and
// an Add, finding no spare capacity, copies it.
var (
	noStoreValue = []string{"no-store"}
	nosniffValue = []string{"nosniff"}
	jsonValue    = []string{"application/json"}
)

var requestIDRe = regexp.MustCompile(`^[A-Za-z0-9._:-]{1,128}$`)

func requestID(r *http.Request) string {
	if id := r.Header.Get(requestIDHeader); requestIDRe.MatchString(id) {
		return id
	}
	var b [12]byte
	_, _ = rand.Read(b[:])
	return hex.EncodeToString(b[:])
}

// statusWriter remembers the response code for logs and metrics. It also
// holds the request's reqInfo and the value of its X-Request-Id header, so
// the router makes one allocation for all three.
type statusWriter struct {
	http.ResponseWriter
	code  int
	info  reqInfo
	idHdr [1]string
	// l gives the Ledger-Seq header its position (consistency.go): seq
	// when seqFixed, otherwise the ledger's position as the response starts.
	l        positioner
	seq      uint64
	seqFixed bool
	seqHdr   [1]string
}

// positioner is the part of the ledger a response's Ledger-Seq comes from.
type positioner interface{ Position() uint64 }

func (w *statusWriter) WriteHeader(code int) {
	if w.code == 0 {
		w.code = code
		w.setSeq()
	}
	w.ResponseWriter.WriteHeader(code)
}

// Unwrap lets http.ResponseController reach the connection's writer, for
// flushing and deadlines.
func (w *statusWriter) Unwrap() http.ResponseWriter { return w.ResponseWriter }

func (w *statusWriter) Write(b []byte) (int, error) {
	if w.code == 0 {
		w.code = http.StatusOK
		w.setSeq()
	}
	return w.ResponseWriter.Write(b)
}

// route registers a handler. POST bodies are capped at bodyLimit bytes
// (MaxBodyBytes when zero) before anything reads them.
func (s *Server) route(pattern string, h handler, mode authMode, bodyLimit ...int64) {
	limit := int64(MaxBodyBytes)
	if len(bodyLimit) > 0 {
		limit = bodyLimit[0]
	}
	path := pattern[strings.IndexByte(pattern, ' ')+1:]
	if s.routes == nil {
		s.routes = map[string]Permission{}
	}
	if mode == authNone {
		s.routes[pattern] = ""
	} else {
		s.routes[pattern] = mode.permission()
	}
	latency := s.m.Histogram("ledgerd_http_request_duration_seconds", `route="`+path+`"`, "HTTP request latency.")
	requests := &routeCounters{m: s.m, path: path}
	s.mux.HandleFunc(pattern, func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		id := requestID(r)
		sw := &statusWriter{ResponseWriter: w, info: reqInfo{id: id,
			span: trace.Start(r.Header.Get("Traceparent"), r.Header.Get("Tracestate"), start)}}
		s.sampler.Root(&sw.info.span)
		if s.observe != nil {
			sw.info.obs, sw.info.pattern = s.observe, pattern
		}
		sw.idHdr[0] = id
		hdr := sw.Header()
		hdr[requestIDHeader] = sw.idHdr[:]
		hdr["Cache-Control"] = noStoreValue
		hdr["X-Content-Type-Options"] = nosniffValue
		ctx := context.WithValue(r.Context(), trace.ContextKey, &sw.info)
		r = r.WithContext(ctx)
		var keyID string // logged, so every request names the key that made it
		defer func() {
			if p := recover(); p != nil {
				s.log.Error("panic", "request_id", id, "route", path, "panic", fmt.Sprint(p),
					"trace_id", sw.info.span.TraceID.String(), "span_id", sw.info.span.SpanID.String())
				if sw.code == 0 {
					writeError(sw, r, http.StatusInternalServerError, "internal", "internal error")
				}
			}
			code := sw.code
			if code == 0 {
				code = http.StatusOK
			}
			sp := &sw.info.span
			end := time.Now()
			if sp.Sampled() {
				latency.ObserveExemplar(end.Sub(start), metrics.Exemplar{TraceID: sp.TraceID, SpanID: sp.SpanID}, end)
			} else {
				latency.Observe(end.Sub(start))
			}
			requests.get(code).Inc()
			lvl := slog.LevelInfo
			if code >= 500 {
				lvl = slog.LevelError
			}
			if s.log.Enabled(ctx, lvl) {
				s.logRequest(ctx, lvl, r.Method, path, keyID, code, sw, end.Sub(start))
			}
			if s.spans != nil && sp.Sampled() {
				s.spans.Export(trace.Record{Span: *sp, Method: r.Method, Route: path, Status: code, RequestID: id, End: end})
			}
		}()
		switch mode {
		case authNone:
		case authOperator:
			p, err := s.adminAllowed(r)
			if p != nil {
				keyID = p.id
			}
			if err != nil {
				s.fail(sw, r, err)
				return
			}
			if p != nil {
				if err := s.admit(sw, p); err != nil {
					s.fail(sw, r, err)
					return
				}
				sw.info.p = p
			}
		default:
			p, err := s.authorized(r)
			if p != nil {
				keyID = p.id
			}
			if err != nil {
				sw.Header().Set("WWW-Authenticate", `Bearer realm="ledgerd"`)
				s.fail(sw, r, err)
				return
			}
			if err := s.admit(sw, p); err != nil {
				s.fail(sw, r, err)
				return
			}
			if perm := mode.permission(); !p.has(perm) {
				s.fail(sw, r, errPermission(p, perm))
				return
			}
			sw.info.p = p
		}
		if r.Method == http.MethodPost {
			r.Body = http.MaxBytesReader(sw, r.Body, limit)
		}
		if mode != authNone {
			// Admitted: the response tells the ledger's position.
			sw.l = s.l
			if r.Method == http.MethodGet || r.Method == http.MethodHead {
				if err := s.awaitMinSeq(r); err != nil {
					s.fail(sw, r, err)
					return
				}
				// A read reflects at least the position before it starts.
				sw.seq, sw.seqFixed = s.l.Position(), true
			}
		}
		if err := h(sw, r); err != nil {
			s.fail(sw, r, err)
		}
	})
}

// logRequest writes a request's log line. It names the request's trace and
// the server's span in it, and for a request that wrote through the ledger,
// how long its last write spent in each stage of the writer, so a slow
// write can be told apart: waiting behind other batches, applying, the
// disk, or handing the reply back.
func (s *Server) logRequest(ctx context.Context, lvl slog.Level, method, path, keyID string, code int, sw *statusWriter, d time.Duration) {
	sp := &sw.info.span
	var attrs [14]slog.Attr
	a := append(attrs[:0], slog.String("request_id", sw.info.id), slog.String("method", method),
		slog.String("route", path), slog.String("key", keyID), slog.Int("status", code),
		slog.Bool("replayed", sw.Header().Get(replayedHeader) == "true"),
		slog.Float64("duration_ms", ms(d)),
		slog.String("trace_id", sp.TraceID.String()), slog.String("span_id", sp.SpanID.String()))
	if sp.Parent.IsValid() {
		a = append(a, slog.String("parent_span_id", sp.Parent.String()))
	}
	if sp.Wrote {
		a = append(a, slog.Float64("queue_ms", ms(sp.Write.D[trace.StageQueue])),
			slog.Float64("apply_ms", ms(sp.Write.D[trace.StageApply])))
		if sp.Write.Synced {
			a = append(a, slog.Float64("fsync_ms", ms(sp.Write.D[trace.StageFsync])))
		}
		a = append(a, slog.Float64("respond_ms", ms(sp.Write.D[trace.StageRespond])))
	}
	s.log.LogAttrs(ctx, lvl, "request", a...)
}

// ms is d in milliseconds to the microsecond, as request logs give times.
func ms(d time.Duration) float64 { return float64(d.Microseconds()) / 1000 }

// routeCounters holds a route's ledgerd_http_requests_total counter for
// each status code it has answered with, so counting a request costs a map
// lookup rather than formatting its labels. The map is replaced, never
// changed, when a new code appears.
type routeCounters struct {
	m     *metrics.Registry
	path  string
	mu    sync.Mutex
	codes atomic.Pointer[map[int]*metrics.Counter]
}

func (rc *routeCounters) get(code int) *metrics.Counter {
	if m := rc.codes.Load(); m != nil {
		if c, ok := (*m)[code]; ok {
			return c
		}
	}
	rc.mu.Lock()
	defer rc.mu.Unlock()
	next := map[int]*metrics.Counter{}
	if m := rc.codes.Load(); m != nil {
		if c, ok := (*m)[code]; ok {
			return c
		}
		for k, v := range *m {
			next[k] = v
		}
	}
	c := rc.m.Counter("ledgerd_http_requests_total", fmt.Sprintf(`route=%q,code="%d"`, rc.path, code), "HTTP requests.")
	next[code] = c
	rc.codes.Store(&next)
	return c
}

// authorized returns the key the bearer token belongs to. The token is
// compared with every key in constant time. A token matching no key is
// refused with 401 unauthenticated; one matching an expired key returns the
// key, so the request log names it, and 401 key_expired.
func (s *Server) authorized(r *http.Request) (*principal, error) {
	tok, ok := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
	var p *principal
	if ok && tok != "" {
		p = s.keys.Load().lookup(tok)
	}
	if p == nil {
		return nil, errUnauthenticated
	}
	if p.expired(s.rl.now()) {
		return p, errExpired(p)
	}
	return p, nil
}

// errUnauthenticated is the 401 for a request without a valid API key.
var errUnauthenticated = &apiError{http.StatusUnauthorized, "unauthenticated", "missing or invalid API key"}

// adminAllowed admits a request to /v1/admin: with the admin token when one
// is set, otherwise from loopback with an API key holding the admin
// permission, which it returns.
func (s *Server) adminAllowed(r *http.Request) (*principal, error) {
	if s.admin != nil {
		tok, _ := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
		sum := sha256.Sum256([]byte(tok))
		if subtle.ConstantTimeCompare(sum[:], s.admin[:]) != 1 {
			return nil, &apiError{http.StatusUnauthorized, "unauthenticated", "missing or invalid admin token"}
		}
		return nil, nil
	}
	p, err := s.authorized(r)
	if err != nil {
		return p, err
	}
	host, _, err := net.SplitHostPort(r.RemoteAddr)
	if ip := net.ParseIP(host); err != nil || ip == nil || !ip.IsLoopback() {
		return p, &apiError{http.StatusForbidden, "permission_denied", "admin endpoints are served only on loopback unless LEDGERD_ADMIN_TOKEN is set"}
	}
	if !p.has(PermAdmin) {
		return p, errPermission(p, PermAdmin)
	}
	// The admin endpoints cover the whole ledger (invariant violations name
	// any account) and every key (a reload), so a scoped key cannot use them.
	if !p.unscoped() {
		return p, &apiError{http.StatusForbidden, "permission_denied",
			fmt.Sprintf("API key %s is limited to %s and this endpoint covers every account", p.id, p.scopeText())}
	}
	return p, nil
}

// apiError carries an HTTP status and stable code.
type apiError struct {
	status int
	code   string
	msg    string
}

func (e *apiError) Error() string { return e.msg }

func badRequest(format string, args ...any) error {
	return &apiError{http.StatusBadRequest, "invalid_argument", fmt.Sprintf(format, args...)}
}

// statusOf maps ledger error codes to HTTP statuses. A replayed error gets
// the same status as the original, because the mapping is fixed.
func statusOf(c ledger.Code) int {
	switch c {
	case ledger.CodeInvalid:
		return http.StatusBadRequest
	case ledger.CodeNotFound:
		return http.StatusNotFound
	case ledger.CodeAlreadyExists, ledger.CodeInvalidState, ledger.CodeExpired, ledger.CodeInProgress,
		ledger.CodeAccountFrozen, ledger.CodeAccountClosed, ledger.CodePeriodClosed:
		return http.StatusConflict
	case ledger.CodePrecondition:
		return http.StatusPreconditionFailed
	case ledger.CodeCurrencyMismatch, ledger.CodeLimitExceeded, ledger.CodeOverflow, ledger.CodeKeyReused:
		return http.StatusUnprocessableEntity
	case ledger.CodeUnavailable:
		return http.StatusServiceUnavailable
	case ledger.CodeResourceExhausted:
		return http.StatusTooManyRequests
	case ledger.CodeReadOnly, ledger.CodeFenced:
		// A follower, or a leader that has been replaced: the request
		// belongs on another server, the leader.
		return http.StatusMisdirectedRequest
	}
	return http.StatusInternalServerError
}

func (s *Server) fail(w http.ResponseWriter, r *http.Request, err error) {
	var ae *apiError
	var le *ledger.Error
	var mbe *http.MaxBytesError
	var lag *errLagging
	switch {
	case errors.As(err, &lag):
		lag.write(w, r)
	case errors.As(err, &ae):
		writeError(w, r, ae.status, ae.code, ae.msg)
	case errors.As(err, &mbe):
		writeError(w, r, http.StatusRequestEntityTooLarge, "invalid_argument", fmt.Sprintf("request body is larger than %d bytes", mbe.Limit))
	case errors.As(err, &le):
		status := statusOf(le.Code)
		if status >= 500 {
			s.log.Error("ledger error", "request_id", requestIDOf(r), "code", string(le.Code), "error", le.Message)
		}
		writeError(w, r, status, string(le.Code), le.Message)
	case errors.Is(err, context.DeadlineExceeded):
		writeError(w, r, http.StatusGatewayTimeout, "deadline_exceeded", "the request took too long; retry with the same Idempotency-Key to learn its outcome")
	case errors.Is(err, context.Canceled):
		writeError(w, r, 499, "canceled", "the client went away")
	default:
		s.log.Error("internal error", "request_id", requestIDOf(r), "error", err.Error())
		writeError(w, r, http.StatusInternalServerError, "internal", "internal error")
	}
}

func writeError(w http.ResponseWriter, r *http.Request, status int, code, msg string) {
	id := requestIDOf(r)
	writeJSON(w, status, map[string]any{"error": map[string]string{"code": code, "message": msg, "request_id": id}})
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	if sw, ok := w.(*statusWriter); ok && sw.info.obs != nil {
		sw.info.obs(sw.info.pattern, false, status, v)
	}
	w.Header()["Content-Type"] = jsonValue
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

// camtSummary describes the statements of a camt.053 file in a
// reconciliation's response.
type camtSummary struct {
	Statements []recon.CamtStatement `json:"statements"`
	Skipped    int                   `json:"skipped_entries"`
}

// statementType reports whether a reconcile body is camt.053 XML
// (application/xml or text/xml) rather than CSV (text/csv).
func statementType(r *http.Request) (camt bool, err error) {
	ct := r.Header.Get("Content-Type")
	if i := strings.IndexByte(ct, ';'); i >= 0 {
		ct = ct[:i]
	}
	switch strings.ToLower(strings.TrimSpace(ct)) {
	case "text/csv":
		return false, nil
	case "application/xml", "text/xml":
		return true, nil
	}
	return false, &apiError{http.StatusUnsupportedMediaType, "invalid_argument", "Content-Type must be text/csv, or application/xml for a camt.053 statement"}
}

func requireType(r *http.Request, want string) error {
	ct := r.Header.Get("Content-Type")
	if i := strings.IndexByte(ct, ';'); i >= 0 {
		ct = ct[:i]
	}
	if !strings.EqualFold(strings.TrimSpace(ct), want) {
		return &apiError{http.StatusUnsupportedMediaType, "invalid_argument", "Content-Type must be " + want}
	}
	return nil
}

// bodyBuf is a reusable buffer for reading a request body. Decoding copies
// everything it keeps out of the body, so the buffer is free again once
// decode returns.
type bodyBuf struct {
	buf bytes.Buffer
	rd  bytes.Reader
}

var bodyBufs = sync.Pool{New: func() any { return new(bodyBuf) }}

// maxPooledBody is the largest body buffer put back for reuse, so a rare
// large batch doesn't pin its buffer.
const maxPooledBody = 64 << 10

func (bb *bodyBuf) put() {
	if bb.buf.Cap() > maxPooledBody {
		return
	}
	bb.buf.Reset()
	bb.rd.Reset(nil)
	bodyBufs.Put(bb)
}

// decode reads a strict JSON body: one object, no unknown fields, nothing
// after it. With optional set, an empty body counts as {}.
func decode(r *http.Request, v any, optional bool) error {
	if i := infoOf(r); i != nil && i.obs != nil {
		i.obs(i.pattern, true, 0, v)
	}
	bb := bodyBufs.Get().(*bodyBuf)
	defer bb.put()
	_, err := bb.buf.ReadFrom(r.Body)
	body := bb.buf.Bytes()
	if err != nil {
		var mbe *http.MaxBytesError
		if errors.As(err, &mbe) {
			return err
		}
		return badRequest("reading the request body: %v", err)
	}
	if optional && len(bytes.TrimSpace(body)) == 0 {
		return nil
	}
	if err := requireType(r, "application/json"); err != nil {
		return err
	}
	bb.rd.Reset(body)
	dec := json.NewDecoder(&bb.rd)
	dec.DisallowUnknownFields()
	if err := dec.Decode(v); err != nil {
		return badRequest("invalid JSON body: %v", err)
	}
	if _, err := dec.Token(); !errors.Is(err, io.EOF) {
		return badRequest("request body must be a single JSON object")
	}
	return nil
}

// idem builds the idempotency identity for a request: the caller's scope,
// the key, and a digest of the operation and its decoded parameters, so
// whitespace or field order don't matter but any real difference does.
func idem(r *http.Request, params any) (*ledger.Idem, error) {
	k := r.Header.Get(idempotencyHeader)
	if k == "" {
		return nil, nil
	}
	canon, err := json.Marshal(params)
	if err != nil {
		return nil, err
	}
	h := sha256.New()
	fmt.Fprintf(h, "%s %s\n", r.Method, r.URL.Path)
	h.Write(canon)
	i := &ledger.Idem{Key: k}
	if p := caller(r); p != nil {
		i.Scope = p.scope
	}
	copy(i.Hash[:], h.Sum(nil))
	return i, nil
}

// do runs a command with the request's idempotency key, marking replays.
func (s *Server) do(w http.ResponseWriter, r *http.Request, cmd ledger.Command, params any) (ledger.Outcome, error) {
	if err := s.authorizeCommand(r, &cmd); err != nil {
		return ledger.Outcome{}, err
	}
	id, err := idem(r, params)
	if err != nil {
		return ledger.Outcome{}, err
	}
	ctx, cancel := context.WithTimeout(r.Context(), s.timeout)
	defer cancel()
	out, err := s.l.Do(ctx, cmd, id)
	if out.Replayed {
		w.Header().Set(replayedHeader, "true")
		s.mReplays.Inc()
	}
	return out, err
}

// execute runs a command and writes its result, marking replays.
func (s *Server) execute(w http.ResponseWriter, r *http.Request, cmd ledger.Command, params any, status int) error {
	out, err := s.do(w, r, cmd, params)
	if err != nil {
		return err
	}
	switch {
	case out.Transfer != nil:
		writeJSON(w, status, out.Transfer)
	default:
		writeJSON(w, status, out.Account)
	}
	return nil
}

func pathID(r *http.Request) (string, error) {
	id := r.PathValue("id")
	if !ledger.ValidID(id) {
		return "", badRequest("%q is not a valid id", id)
	}
	return id, nil
}

func queryUint(r *http.Request, name string, def, max uint64) (uint64, error) {
	v := r.URL.Query().Get(name)
	if v == "" {
		return def, nil
	}
	n, err := strconv.ParseUint(v, 10, 64)
	if err != nil || len(v) > maxQueryValueBytes || n > max {
		return 0, badRequest("%s must be a whole number up to %d", name, max)
	}
	return n, nil
}

func queryDate(r *http.Request, name string) (time.Time, bool, error) {
	v := r.URL.Query().Get(name)
	if v == "" {
		return time.Time{}, false, nil
	}
	d, err := time.Parse(dateLayout, v)
	if err != nil {
		return time.Time{}, false, badRequest("%s must be a date YYYY-MM-DD", name)
	}
	return d, true, nil
}

func (s *Server) healthz(w http.ResponseWriter, r *http.Request) error {
	writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
	return nil
}

func (s *Server) readyz(w http.ResponseWriter, r *http.Request) error {
	if s.l.Err() != nil {
		if s.l.IsFollower() {
			return &apiError{http.StatusServiceUnavailable, "unavailable", "the follower stopped applying the leader's log after an error; restart to recover"}
		}
		return &apiError{http.StatusServiceUnavailable, "unavailable", "the ledger stopped accepting writes after a storage error; restart to recover"}
	}
	role := "leader"
	switch {
	case s.l.IsFollower():
		role = "follower"
	case s.l.Fenced():
		// Out of a load balancer's rotation: it would refuse every write.
		writeJSON(w, http.StatusServiceUnavailable, map[string]any{"error": map[string]any{
			"code": string(ledger.CodeFenced), "message": ledger.ErrFenced.Message, "request_id": requestIDOf(r),
			"role": "fenced", "head": s.l.Head(), "seq": s.l.Position(), "epoch": s.l.Epoch(), "fenced_at": s.l.FencedAt()}})
		return nil
	}
	writeJSON(w, http.StatusOK, map[string]any{"status": "ready", "head": s.l.Head(), "seq": s.l.Position(), "role": role, "epoch": s.l.Epoch()})
	return nil
}

func (s *Server) metricsHandler(w http.ResponseWriter, r *http.Request) error {
	w.Header().Set("Vary", "Accept")
	if metrics.Negotiate(r.Header.Get("Accept")) {
		w.Header().Set("Content-Type", metrics.OpenMetricsContentType)
		return s.m.WriteOpenMetrics(w)
	}
	w.Header().Set("Content-Type", metrics.TextContentType)
	return s.m.Write(w)
}

func (s *Server) createAccount(w http.ResponseWriter, r *http.Request) error {
	var body ledger.AccountSpec
	if err := decode(r, &body, false); err != nil {
		return err
	}
	return s.execute(w, r, ledger.Command{CreateAccount: &body}, body, http.StatusCreated)
}

func (s *Server) getAccount(w http.ResponseWriter, r *http.Request) error {
	id, err := pathID(r)
	if err != nil {
		return err
	}
	if err := requireAccount(r, id); err != nil {
		return err
	}
	q, err := balanceQuery(r)
	if err != nil {
		return err
	}
	a, err := s.l.AccountAt(id, q)
	if err != nil {
		return err
	}
	writeJSON(w, http.StatusOK, a)
	return nil
}

// accountStatus handles freeze, unfreeze and close. The body is optional
// and may give a reason, which is kept with the change.
func (s *Server) accountStatus(set func(*ledger.Command, *ledger.StatusSpec)) handler {
	return func(w http.ResponseWriter, r *http.Request) error {
		id, err := pathID(r)
		if err != nil {
			return err
		}
		var body struct {
			Reason string `json:"reason,omitempty"`
		}
		if err := decode(r, &body, true); err != nil {
			return err
		}
		var cmd ledger.Command
		set(&cmd, &ledger.StatusSpec{AccountID: id, Reason: body.Reason})
		return s.execute(w, r, cmd, body, http.StatusOK)
	}
}

// setLimit sets or removes one of an account's balance limits.
func (s *Server) setLimit(w http.ResponseWriter, r *http.Request) error {
	id, err := pathID(r)
	if err != nil {
		return err
	}
	var body struct {
		Kind      ledger.LimitKind `json:"kind"`
		Amount    *int64           `json:"amount,omitempty"`
		Unlimited bool             `json:"unlimited,omitempty"`
		Reason    string           `json:"reason,omitempty"`
	}
	if err := decode(r, &body, false); err != nil {
		return err
	}
	cmd := ledger.Command{SetLimit: &ledger.LimitSpec{AccountID: id, Kind: body.Kind, Amount: body.Amount,
		Unlimited: body.Unlimited, Reason: body.Reason}}
	return s.execute(w, r, cmd, body, http.StatusOK)
}

// limits returns an account's limits and every change made to them.
func (s *Server) limits(w http.ResponseWriter, r *http.Request) error {
	id, err := pathID(r)
	if err != nil {
		return err
	}
	if err := requireAccount(r, id); err != nil {
		return err
	}
	cur, changes, err := s.l.LimitHistory(id)
	if err != nil {
		return err
	}
	writeJSON(w, http.StatusOK, map[string]any{"account": id, "limits": cur, "changes": changes})
	return nil
}

func (s *Server) statement(w http.ResponseWriter, r *http.Request) error {
	id, err := pathID(r)
	if err != nil {
		return err
	}
	if err := requireAccount(r, id); err != nil {
		return err
	}
	after, err := queryUint(r, "after_seq", 0, 1<<63)
	if err != nil {
		return err
	}
	limit, err := queryUint(r, "limit", defaultLimit, ledger.MaxStatementLimit)
	if err != nil {
		return err
	}
	if limit == 0 {
		return badRequest("limit must be between 1 and %d", ledger.MaxStatementLimit)
	}
	lines, next, err := s.l.Statement(id, after, int(limit))
	if err != nil {
		return err
	}
	resp := map[string]any{"account": id, "lines": lines, "has_more": next != 0}
	if next != 0 {
		resp["next_after_seq"] = next
	}
	writeJSON(w, http.StatusOK, resp)
	return nil
}

func (s *Server) createTransfer(w http.ResponseWriter, r *http.Request) error {
	var body ledger.TransferSpec
	if err := decode(r, &body, false); err != nil {
		return err
	}
	return s.execute(w, r, ledger.Command{CreateTransfer: &body}, body, http.StatusCreated)
}

// Statuses of the items in a batch response.
const (
	itemCreated    = "created"     // the transfer was created
	itemFailed     = "failed"      // this transfer was refused, so the batch was
	itemNotApplied = "not_applied" // another transfer was refused, so this one did not happen
)

type batchItem struct {
	Status   string           `json:"status"`
	Transfer *ledger.Transfer `json:"transfer,omitempty"`
	Error    *ledger.Error    `json:"error,omitempty"`
}

// createBatch creates up to MaxBatchTransfers linked transfers atomically.
// The response has one result per transfer, in request order. When one is
// refused, the response status and error are that transfer's, the error's
// item names it, and every other result is not_applied.
func (s *Server) createBatch(w http.ResponseWriter, r *http.Request) error {
	var body ledger.BatchSpec
	if err := decode(r, &body, false); err != nil {
		return err
	}
	if err := s.charge(w, r, len(body.Transfers)-1); err != nil {
		return err
	}
	out, err := s.do(w, r, ledger.Command{CreateBatch: &body}, body)
	var le *ledger.Error
	if errors.As(err, &le) && le.Item != nil {
		items := make([]batchItem, len(body.Transfers))
		for i := range items {
			items[i].Status = itemNotApplied
		}
		if *le.Item < len(items) {
			items[*le.Item] = batchItem{Status: itemFailed, Error: &ledger.Error{Code: le.Code, Message: le.Message}}
		}
		id := requestIDOf(r)
		writeJSON(w, statusOf(le.Code), map[string]any{
			"error":   map[string]any{"code": le.Code, "message": le.Message, "item": *le.Item, "request_id": id},
			"results": items})
		return nil
	}
	if err != nil {
		return err
	}
	items := make([]batchItem, len(out.Transfers))
	for i, tr := range out.Transfers {
		items[i] = batchItem{Status: itemCreated, Transfer: tr}
	}
	writeJSON(w, http.StatusCreated, map[string]any{"results": items})
	return nil
}

func (s *Server) getTransfer(w http.ResponseWriter, r *http.Request) error {
	id, err := pathID(r)
	if err != nil {
		return err
	}
	if err := s.requireTransfer(r, id); err != nil {
		return err
	}
	tr, err := s.l.Transfer(id)
	if err != nil {
		return err
	}
	writeJSON(w, http.StatusOK, tr)
	return nil
}

func (s *Server) postTransfer(w http.ResponseWriter, r *http.Request) error {
	id, err := pathID(r)
	if err != nil {
		return err
	}
	var body ledger.Amounts
	if err := decode(r, &body, true); err != nil {
		return err
	}
	return s.execute(w, r, ledger.Command{Post: &ledger.PostSpec{TransferID: id, Amounts: body}}, body, http.StatusOK)
}

func (s *Server) voidTransfer(w http.ResponseWriter, r *http.Request) error {
	id, err := pathID(r)
	if err != nil {
		return err
	}
	var body struct{}
	if err := decode(r, &body, true); err != nil {
		return err
	}
	return s.execute(w, r, ledger.Command{Void: &ledger.VoidSpec{TransferID: id}}, body, http.StatusOK)
}

// increaseTransfer reserves more on a pending transfer. The body says how
// much more, like the body of a partial post.
func (s *Server) increaseTransfer(w http.ResponseWriter, r *http.Request) error {
	id, err := pathID(r)
	if err != nil {
		return err
	}
	var body ledger.Amounts
	if err := decode(r, &body, false); err != nil {
		return err
	}
	return s.execute(w, r, ledger.Command{IncreasePending: &ledger.IncreaseSpec{TransferID: id, Amounts: body}}, body, http.StatusOK)
}

// extendTransfer moves a pending transfer's timeout to timeout_seconds from
// now.
func (s *Server) extendTransfer(w http.ResponseWriter, r *http.Request) error {
	id, err := pathID(r)
	if err != nil {
		return err
	}
	var body struct {
		TimeoutSeconds int64 `json:"timeout_seconds"`
	}
	if err := decode(r, &body, false); err != nil {
		return err
	}
	return s.execute(w, r, ledger.Command{ExtendPending: &ledger.ExtendSpec{TransferID: id, TimeoutSeconds: body.TimeoutSeconds}}, body, http.StatusOK)
}

func (s *Server) reverseTransfer(w http.ResponseWriter, r *http.Request) error {
	id, err := pathID(r)
	if err != nil {
		return err
	}
	var body struct {
		ledger.Amounts
		Reference string            `json:"reference,omitempty"`
		Metadata  map[string]string `json:"metadata,omitempty"`
		ledger.DateSpec
	}
	if err := decode(r, &body, true); err != nil {
		return err
	}
	cmd := ledger.Command{Reverse: &ledger.ReverseSpec{TransferID: id, Amounts: body.Amounts, Reference: body.Reference, Metadata: body.Metadata,
		DateSpec: body.DateSpec}}
	return s.execute(w, r, cmd, body, http.StatusCreated)
}

// reconcile matches a statement, CSV or ISO 20022 camt.053 XML, against the
// account's posted movements. With save=true the result is stored as a reconciliation run (see
// recons.go); otherwise nothing is stored.
func (s *Server) reconcile(w http.ResponseWriter, r *http.Request) error {
	id, err := pathID(r)
	if err != nil {
		return err
	}
	if err := requireAccount(r, id); err != nil {
		return err
	}
	camt, err := statementType(r)
	if err != nil {
		return err
	}
	stmtAcct := r.URL.Query().Get("statement_account")
	if stmtAcct != "" && !camt {
		return badRequest("statement_account chooses a statement of a camt.053 file; a CSV statement has none")
	}
	save, runID, err := saveParams(r)
	if err != nil {
		return err
	}
	window, err := queryUint(r, "window_days", DefaultWindowDays, recon.MaxWindowDays)
	if err != nil {
		return err
	}
	from, hasFrom, err := queryDate(r, "from")
	if err != nil {
		return err
	}
	to, hasTo, err := queryDate(r, "to")
	if err != nil {
		return err
	}
	acct, err := s.l.Account(id, 0)
	if err != nil {
		return err
	}
	opt, err := toleranceParams(r, acct.Currency)
	if err != nil {
		return err
	}
	opt.WindowDays = int(window)
	select {
	case s.recon <- struct{}{}:
		defer func() { <-s.recon }()
	default:
		w.Header().Set("Retry-After", "1")
		return &apiError{http.StatusTooManyRequests, "resource_exhausted", fmt.Sprintf("at most %d reconciliations run at once; retry shortly", MaxConcurrentReconciles)}
	}
	var lines []recon.Line
	var camtRes *recon.CamtResult
	if camt {
		if camtRes, err = recon.ParseCamt053(r.Body, recon.CamtOptions{Account: stmtAcct}); err == nil {
			lines = camtRes.Lines
		}
	} else {
		lines, err = recon.Parse(r.Body)
	}
	var mbe *http.MaxBytesError
	switch {
	case errors.As(err, &mbe), errors.Is(err, recon.ErrTooLarge):
		return &apiError{http.StatusRequestEntityTooLarge, "invalid_argument", recon.ErrTooLarge.Error()}
	case err != nil:
		return badRequest("statement: %v", err)
	}
	for _, ln := range lines {
		if ln.Currency != acct.Currency {
			where := fmt.Sprintf("row %d", ln.Row)
			if camt {
				where = fmt.Sprintf("entry %d", ln.Row-1)
			}
			return &apiError{http.StatusUnprocessableEntity, string(ledger.CodeCurrencyMismatch),
				fmt.Sprintf("statement %s is in %s but account %s holds %s", where, ln.Currency, id, acct.Currency)}
		}
	}
	lo, hi, ok := recon.Period(lines)
	if hasFrom {
		lo = from
	}
	if hasTo {
		hi = to
	}
	if !ok && !(hasFrom && hasTo) {
		return badRequest("the statement has no lines; give from and to to list unmatched ledger movements")
	}
	if hi.Before(lo) || hi.Sub(lo) > MaxReconcileDays*24*time.Hour {
		return badRequest("the period must run forwards and cover at most %d days", MaxReconcileDays)
	}
	pad := time.Duration(window) * 24 * time.Hour
	_, movements, head, err := s.l.Movements(id, lo.Add(-pad), hi.Add(24*time.Hour+pad))
	if err != nil {
		return err
	}
	postings := make([]recon.Posting, len(movements))
	for i, m := range movements {
		postings[i] = recon.Posting{Seq: m.Seq, Time: m.Time, TransferID: m.TransferID, Reference: m.Reference, Amount: m.Amount}
	}
	rep := recon.ReconcileWith(lines, postings, lo, hi, opt)
	resp := struct {
		Account  string `json:"account"`
		Currency string `json:"currency"`
		recon.Report
		Camt *camtSummary     `json:"camt053,omitempty"`
		Run  *ledger.ReconRun `json:"reconciliation,omitempty"`
	}{Account: id, Currency: acct.Currency, Report: rep}
	if camtRes != nil {
		resp.Camt = &camtSummary{Statements: camtRes.Statements, Skipped: camtRes.Skipped}
	}
	if save {
		params := struct {
			ID          string       `json:"id,omitempty"`
			From        string       `json:"from"`
			To          string       `json:"to"`
			WindowDays  uint64       `json:"window_days"`
			Tolerance   int64        `json:"tolerance,omitempty"`
			ToleranceBP int64        `json:"tolerance_bp,omitempty"`
			Lines       []recon.Line `json:"lines"`
		}{runID, rep.From, rep.To, window, rep.Tolerance, rep.ToleranceBP, lines}
		if runID == "" {
			runID = newRunID()
		}
		spec := reconSpec(runID, id, rep, lines, postings, head)
		out, err := s.do(w, r, ledger.Command{SaveRecon: &spec}, params)
		if err != nil {
			return err
		}
		if resp.Run, err = s.l.Recon(out.Recon.Run); err != nil {
			return err
		}
		resp.Run.Matches, resp.Run.Breaks = nil, nil
		writeJSON(w, http.StatusCreated, resp)
		return nil
	}
	writeJSON(w, http.StatusOK, resp)
	return nil
}

func (s *Server) invariants(w http.ResponseWriter, r *http.Request) error {
	start := time.Now()
	head, v := s.l.Audit()
	if len(v) > 0 {
		s.log.Error("ledger invariants violated", "request_id", requestIDOf(r), "count", len(v), "first", v[0])
	}
	if v == nil {
		v = []string{}
	}
	writeJSON(w, http.StatusOK, map[string]any{"ok": len(v) == 0, "violations": v, "checked_through_seq": head,
		"stats": s.l.Stats(), "duration_ms": float64(time.Since(start).Microseconds()) / 1000})
	return nil
}
