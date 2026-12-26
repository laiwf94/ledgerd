// Command ledgerd runs the double-entry ledger service.
//
//	ledgerd                  serve the HTTP API
//	ledgerd verify [dir]     check a data directory offline (see ledgerd verify -h)
//	ledgerd verify-export f  check an exported journal file (see ledgerd verify-export -h)
//	ledgerd restore b dir    build a data directory from a backup, to a record or time (see ledgerd restore -h)
//	ledgerd key-hash [-new]  print the SHA-256 of an API key secret for the key file (see ledgerd key-hash -h)
//
// Configuration comes from the environment:
//
//	LEDGERD_ADDR             listen address (default ":8080")
//	LEDGERD_DATA_DIR         directory for the log; empty keeps data in memory only
//	LEDGERD_API_KEYS         comma-separated bearer keys, each at least 16 characters, with every permission;
//	                         an entry sha256:<hex> is a key given by the SHA-256 of its secret
//	LEDGERD_KEY_FILE         JSON file of scoped API keys with permissions, account prefixes, secrets or their
//	                         SHA-256 and optional expiry times (see README);
//	                         LEDGERD_API_KEYS, LEDGERD_KEY_FILE or both must give at least one key;
//	                         SIGHUP or POST /v1/admin/keys/reload reads the key file again without a restart
//	LEDGERD_RATE_LIMIT       requests a second each API key may make on average (default 0: no limit); a key's
//	                         "rate_limit" in the key file overrides it
//	LEDGERD_RATE_BURST       requests a key may make at once after being idle (default LEDGERD_RATE_LIMIT, rounded up)
//	LEDGERD_ADMIN_TOKEN      bearer token for /v1/admin; when unset, admin endpoints answer loopback clients only
//	LEDGERD_CURSOR_SECRET    signs listing cursors, at least 16 characters; when unset the key is derived from the API keys
//	LEDGERD_IDEMPOTENCY_TTL  how long idempotency keys are kept, e.g. 24h (default 24h, at most 720h)
//	LEDGERD_MAX_BATCH        most commands sharing one fsync (default 1024; 1 disables group commit)
//	LEDGERD_SNAPSHOT_EVERY   log records between snapshots (default 100000; 0 disables snapshots)
//	LEDGERD_SEGMENT_BYTES    size at which a log segment is sealed (default 67108864; 4096 to 4294967296)
//	LEDGERD_MAX_ACCOUNTS          most accounts the ledger holds (default 0: no cap)
//	LEDGERD_MAX_OPEN_TRANSFERS    most pending transfers open at once (default 0: no cap)
//	LEDGERD_MAX_IDEMPOTENCY_KEYS  most idempotency keys kept, in flight included (default 0: no cap);
//	                              a request past a cap gets 429 resource_exhausted, is not logged and does not
//	                              spend its idempotency key
//	LEDGERD_WEBHOOK_TIMEOUT       time one webhook delivery attempt may take (default 10s, 1s to 5m)
//	LEDGERD_WEBHOOK_BACKOFF       delay after a delivery's first failed attempt, doubling after each (default 1s)
//	LEDGERD_WEBHOOK_BACKOFF_MAX   longest delay between attempts (default 1h)
//	LEDGERD_WEBHOOK_MAX_ATTEMPTS  attempts before a delivery becomes a dead letter (default 20, 1 to 1000)
//	LEDGERD_EXPORT_KEY       Ed25519 seed signing export manifests, 32 bytes of base64; when unset the key is
//	                         <data dir>/export.key, made on first start, or a key that lasts until exit without a data dir
//	LEDGERD_FOLLOW           the leader's base URL, such as http://leader:8080: run as a read-only follower that
//	                         copies the leader's log, serves every read and refuses writes (421 read_only);
//	                         needs LEDGERD_DATA_DIR. A follower whose copy continues in a segment the leader has
//	                         dropped (a new one, or one stopped or behind for long) seeds itself from the
//	                         leader's newest snapshot, at start or by closing and serving again.
//	                         POST /v1/admin/promote fences the old leader, copies the rest of its log and makes
//	                         this server the leader at a new epoch; remove LEDGERD_FOLLOW before restarting a
//	                         promoted server
//	LEDGERD_FOLLOW_KEY       API key the leader accepts with the admin permission and no account prefixes
//	                         (required with LEDGERD_FOLLOW)
//	LEDGERD_FOLLOW_POLL      how long a follower waits before asking again when the leader had nothing new
//	                         (default 100ms, 1ms to 1m)
//	LEDGERD_READ_WAIT        longest a read with min_seq waits for this server to reach that log position
//	                         before it answers 503 lagging (default 2s, 0 to 1m; 0 answers at once)
//	LEDGERD_BACKUP_DIR       absolute directory, outside the data dir, where POST /v1/admin/backup writes each
//	                         backup in a directory of its own while the server keeps serving; needs
//	                         LEDGERD_DATA_DIR, and is created at start if missing. When unset the endpoint is refused
//	LEDGERD_BACKUP_URL       http or https base URL: each backup is staged under LEDGERD_BACKUP_DIR, then every
//	                         file is uploaded with PUT to <url>/<name>/<path>, backup.json last, with SHA-256
//	                         digests, retries and resumable chunked uploads, and the staged copy removed
//	LEDGERD_BACKUP_TOKEN     bearer token sent with every upload (https, or http to a loopback address)
//	LEDGERD_BACKUP_CHUNK     bytes per upload request; larger files are uploaded resumably (default 8388608,
//	                         65536 to 1073741824; 0 sends each file in one PUT, for servers without ranges)
//	LEDGERD_TRACE_SAMPLE     fraction of the traces that start at this server to record, 0 to 1 (default 0); a
//	                         request with a traceparent keeps its caller's sampled flag. Sampled requests are
//	                         the exemplars on /metrics and the spans sent to LEDGERD_OTLP_ENDPOINT
//	LEDGERD_OTLP_ENDPOINT    OTLP/HTTP traces URL of an OpenTelemetry collector, such as
//	                         http://collector:4318/v1/traces: sampled requests and their write stages are
//	                         sent there as JSON in batches; when unset no spans are sent
//	LEDGERD_OTLP_HEADERS     headers sent with every export, as name=value pairs separated by commas, values
//	                         percent-encoded, such as Authorization=Bearer%20abc (https, or http to a loopback
//	                         address)
//	LEDGERD_LOG_LEVEL        debug, info, warn or error (default info)
package main

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"path/filepath"
	"runtime/debug"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/laiwf94/ledgerd/internal/api"
	"github.com/laiwf94/ledgerd/internal/backup"
	"github.com/laiwf94/ledgerd/internal/export"
	"github.com/laiwf94/ledgerd/internal/ledger"
	"github.com/laiwf94/ledgerd/internal/metrics"
	"github.com/laiwf94/ledgerd/internal/otlp"
	"github.com/laiwf94/ledgerd/internal/replica"
	"github.com/laiwf94/ledgerd/internal/trace"
	"github.com/laiwf94/ledgerd/internal/webhook"
)

func main() {
	if len(os.Args) > 1 && os.Args[1] == "verify" {
		os.Exit(verify(os.Args[2:], os.Getenv, os.Stdout, os.Stderr))
	}
	if len(os.Args) > 1 && os.Args[1] == "verify-export" {
		os.Exit(verifyExport(os.Args[2:], os.Stdin, os.Stdout, os.Stderr))
	}
	if len(os.Args) > 1 && os.Args[1] == "restore" {
		os.Exit(restore(os.Args[2:], os.Stdout, os.Stderr))
	}
	if len(os.Args) > 1 && os.Args[1] == "key-hash" {
		os.Exit(keyHash(os.Args[2:], os.Stdin, os.Stdout, os.Stderr))
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx, os.Getenv, os.Stdout, nil); err != nil {
		fmt.Fprintln(os.Stderr, "ledgerd:", err)
		os.Exit(1)
	}
}

type config struct {
	addr       string
	dataDir    string
	apiKeys    []string
	keys       []api.KeySpec
	keyFile    string
	rateLimit  api.RateLimit
	adminToken string
	cursorKey  string
	exportSeed []byte
	idemTTL    time.Duration
	maxBatch   int
	snapEvery  int
	segBytes   int64
	logLevel   slog.Level
	// Caps on what the ledger holds; 0 is none.
	maxAccounts, maxOpen, maxKeys int

	hookTimeout, hookBackoff, hookBackoffMax time.Duration
	hookAttempts                             int

	// A follower's leader, the key it presents and its poll interval.
	follow, followKey string
	followPoll        time.Duration

	// readWait bounds how long a read with min_seq waits; 0 not at all.
	readWait time.Duration
	// backupDir is where online backups are written; empty refuses them.
	// With backupURL it is where they are staged before being uploaded
	// there, with backupToken as a bearer token, in chunks of backupChunk.
	backupDir, backupURL, backupToken string
	backupChunk                       int64

	// sampler picks the traces started here that are recorded; with
	// otlpEndpoint their spans are sent there, with otlpHeader.
	sampler      trace.Sampler
	otlpEndpoint string
	otlpHeader   http.Header
}

// processStart is when the process started, for process_start_time_seconds.
var processStart = time.Now()

const maxIdempotencyTTL = 30 * 24 * time.Hour

// maxCap is the largest value LEDGERD_MAX_ACCOUNTS and the other caps take.
const maxCap = 1 << 40

func loadConfig(getenv func(string) string) (config, error) {
	c := config{addr: ":8080", idemTTL: ledger.DefaultIdempotencyTTL, maxBatch: ledger.DefaultMaxBatch,
		snapEvery: ledger.DefaultSnapshotEvery, segBytes: ledger.DefaultSegmentBytes,
		hookTimeout: webhook.DefaultTimeout, hookBackoff: webhook.DefaultBackoffBase, hookBackoffMax: webhook.DefaultBackoffMax,
		hookAttempts: webhook.DefaultMaxAttempts, followPoll: replica.DefaultPoll, readWait: api.DefaultReadWait}
	if v := getenv("LEDGERD_ADDR"); v != "" {
		c.addr = v
	}
	c.dataDir = getenv("LEDGERD_DATA_DIR")
	for _, k := range strings.Split(getenv("LEDGERD_API_KEYS"), ",") {
		if k = strings.TrimSpace(k); k != "" {
			c.apiKeys = append(c.apiKeys, k)
		}
	}
	if path := getenv("LEDGERD_KEY_FILE"); path != "" {
		keys, err := api.LoadKeyFile(path)
		if err != nil {
			return c, fmt.Errorf("LEDGERD_KEY_FILE: %w", err)
		}
		c.keys, c.keyFile = keys, path
	}
	if len(c.apiKeys) == 0 && len(c.keys) == 0 {
		return c, errors.New("LEDGERD_API_KEYS or LEDGERD_KEY_FILE is required (comma-separated keys of at least 16 characters, or a JSON key file)")
	}
	if v := getenv("LEDGERD_RATE_LIMIT"); v != "" {
		f, err := strconv.ParseFloat(v, 64)
		if err != nil || !(f >= 0 && f <= api.MaxRatePerSecond) {
			return c, fmt.Errorf("LEDGERD_RATE_LIMIT must be a number of requests a second between 0 (no limit) and %d", api.MaxRatePerSecond)
		}
		c.rateLimit.PerSecond = f
	}
	if v := getenv("LEDGERD_RATE_BURST"); v != "" {
		n, err := strconv.Atoi(v)
		if err != nil || n < 1 || n > api.MaxRateBurst {
			return c, fmt.Errorf("LEDGERD_RATE_BURST must be between 1 and %d", api.MaxRateBurst)
		}
		if c.rateLimit.PerSecond == 0 {
			return c, errors.New("LEDGERD_RATE_BURST needs LEDGERD_RATE_LIMIT above 0")
		}
		c.rateLimit.Burst = n
	}
	c.adminToken = getenv("LEDGERD_ADMIN_TOKEN")
	c.cursorKey = getenv("LEDGERD_CURSOR_SECRET")
	if c.cursorKey != "" && len(c.cursorKey) < 16 {
		return c, errors.New("LEDGERD_CURSOR_SECRET must be at least 16 characters")
	}
	if v := getenv("LEDGERD_EXPORT_KEY"); v != "" {
		seed, err := export.ParseSeed(v)
		if err != nil {
			return c, errors.New("LEDGERD_EXPORT_KEY must be a 32-byte Ed25519 seed in base64")
		}
		c.exportSeed = seed
	}
	if v := getenv("LEDGERD_IDEMPOTENCY_TTL"); v != "" {
		d, err := time.ParseDuration(v)
		if err != nil || d < time.Minute || d > maxIdempotencyTTL {
			return c, errors.New("LEDGERD_IDEMPOTENCY_TTL must be a duration between 1m and 720h")
		}
		c.idemTTL = d
	}
	if v := getenv("LEDGERD_MAX_BATCH"); v != "" {
		n, err := strconv.Atoi(v)
		if err != nil || n < 1 || n > 65536 {
			return c, errors.New("LEDGERD_MAX_BATCH must be between 1 and 65536")
		}
		c.maxBatch = n
	}
	if v := getenv("LEDGERD_SNAPSHOT_EVERY"); v != "" {
		n, err := strconv.Atoi(v)
		if err != nil || n < 0 || n > 100_000_000 {
			return c, errors.New("LEDGERD_SNAPSHOT_EVERY must be between 0 (off) and 100000000")
		}
		c.snapEvery = n
		if n == 0 {
			c.snapEvery = -1
		}
	}
	if v := getenv("LEDGERD_SEGMENT_BYTES"); v != "" {
		n, err := strconv.ParseInt(v, 10, 64)
		if err != nil || n < 4096 || n > 1<<32 {
			return c, errors.New("LEDGERD_SEGMENT_BYTES must be between 4096 and 4294967296")
		}
		c.segBytes = n
	}
	for _, cp := range []struct {
		name string
		dst  *int
	}{
		{"LEDGERD_MAX_ACCOUNTS", &c.maxAccounts},
		{"LEDGERD_MAX_OPEN_TRANSFERS", &c.maxOpen},
		{"LEDGERD_MAX_IDEMPOTENCY_KEYS", &c.maxKeys},
	} {
		if v := getenv(cp.name); v != "" {
			n, err := strconv.ParseInt(v, 10, 64)
			if err != nil || n < 0 || n > maxCap {
				return c, fmt.Errorf("%s must be between 0 (no cap) and %d", cp.name, int64(maxCap))
			}
			*cp.dst = int(n)
		}
	}
	for _, d := range []struct {
		name     string
		dst      *time.Duration
		min, max time.Duration
	}{
		{"LEDGERD_WEBHOOK_TIMEOUT", &c.hookTimeout, time.Second, 5 * time.Minute},
		{"LEDGERD_WEBHOOK_BACKOFF", &c.hookBackoff, time.Millisecond, time.Hour},
		{"LEDGERD_WEBHOOK_BACKOFF_MAX", &c.hookBackoffMax, time.Millisecond, 24 * time.Hour},
	} {
		if v := getenv(d.name); v != "" {
			n, err := time.ParseDuration(v)
			if err != nil || n < d.min || n > d.max {
				return c, fmt.Errorf("%s must be a duration between %s and %s", d.name, d.min, d.max)
			}
			*d.dst = n
		}
	}
	if c.hookBackoffMax < c.hookBackoff {
		return c, errors.New("LEDGERD_WEBHOOK_BACKOFF_MAX must not be shorter than LEDGERD_WEBHOOK_BACKOFF")
	}
	if v := getenv("LEDGERD_WEBHOOK_MAX_ATTEMPTS"); v != "" {
		n, err := strconv.Atoi(v)
		if err != nil || n < 1 || n > 1000 {
			return c, errors.New("LEDGERD_WEBHOOK_MAX_ATTEMPTS must be between 1 and 1000")
		}
		c.hookAttempts = n
	}
	if v := getenv("LEDGERD_FOLLOW"); v != "" {
		leader, err := replica.ParseLeader(v)
		if err != nil {
			return c, fmt.Errorf("LEDGERD_FOLLOW: %v", err)
		}
		if c.dataDir == "" {
			return c, errors.New("LEDGERD_FOLLOW needs LEDGERD_DATA_DIR: a follower keeps a copy of the leader's log")
		}
		c.follow = leader
		c.followKey = getenv("LEDGERD_FOLLOW_KEY")
		if len(c.followKey) < 16 {
			return c, errors.New("LEDGERD_FOLLOW_KEY must be the leader's API key with the admin permission, at least 16 characters")
		}
	} else if getenv("LEDGERD_FOLLOW_KEY") != "" || getenv("LEDGERD_FOLLOW_POLL") != "" {
		return c, errors.New("LEDGERD_FOLLOW_KEY and LEDGERD_FOLLOW_POLL need LEDGERD_FOLLOW")
	}
	if v := getenv("LEDGERD_FOLLOW_POLL"); v != "" {
		d, err := time.ParseDuration(v)
		if err != nil || d < time.Millisecond || d > time.Minute {
			return c, errors.New("LEDGERD_FOLLOW_POLL must be a duration between 1ms and 1m")
		}
		c.followPoll = d
	}
	if v := getenv("LEDGERD_READ_WAIT"); v != "" {
		d, err := time.ParseDuration(v)
		if err != nil || d < 0 || d > api.MaxReadWait {
			return c, fmt.Errorf("LEDGERD_READ_WAIT must be a duration between 0 and %s", api.MaxReadWait)
		}
		c.readWait = d
	}
	if v := getenv("LEDGERD_BACKUP_DIR"); v != "" {
		if err := checkBackupDir(v, c.dataDir); err != nil {
			return c, err
		}
		c.backupDir = filepath.Clean(v)
	}
	if err := backupUpload(&c, getenv); err != nil {
		return c, err
	}
	if err := tracing(&c, getenv); err != nil {
		return c, err
	}
	if v := getenv("LEDGERD_LOG_LEVEL"); v != "" {
		if err := c.logLevel.UnmarshalText([]byte(v)); err != nil {
			return c, fmt.Errorf("LEDGERD_LOG_LEVEL: %v", err)
		}
	}
	return c, nil
}

// checkBackupDir refuses a backup directory that is relative, or that is
// the data directory or inside it, where a backup would sit beside what it
// is a copy of.
func checkBackupDir(dir, dataDir string) error {
	if !filepath.IsAbs(dir) {
		return errors.New("LEDGERD_BACKUP_DIR must be an absolute path")
	}
	if dataDir == "" {
		return errors.New("LEDGERD_BACKUP_DIR needs LEDGERD_DATA_DIR: a ledger in memory has nothing to back up")
	}
	data, err := filepath.Abs(dataDir)
	if err != nil {
		return fmt.Errorf("LEDGERD_DATA_DIR: %w", err)
	}
	if rel, err := filepath.Rel(data, filepath.Clean(dir)); err == nil && (rel == "." || filepath.IsLocal(rel)) {
		return errors.New("LEDGERD_BACKUP_DIR must be outside LEDGERD_DATA_DIR")
	}
	return nil
}

// backupUpload reads LEDGERD_BACKUP_URL, LEDGERD_BACKUP_TOKEN and
// LEDGERD_BACKUP_CHUNK.
func backupUpload(c *config, getenv func(string) string) error {
	c.backupURL, c.backupToken = getenv("LEDGERD_BACKUP_URL"), getenv("LEDGERD_BACKUP_TOKEN")
	chunk := getenv("LEDGERD_BACKUP_CHUNK")
	if c.backupURL == "" {
		if c.backupToken != "" || chunk != "" {
			return errors.New("LEDGERD_BACKUP_TOKEN and LEDGERD_BACKUP_CHUNK need LEDGERD_BACKUP_URL")
		}
		return nil
	}
	if c.backupDir == "" {
		return errors.New("LEDGERD_BACKUP_URL needs LEDGERD_BACKUP_DIR, where each backup is staged before it is uploaded")
	}
	t, err := backup.NewHTTPTarget(c.backupURL, c.backupDir)
	if err != nil {
		return fmt.Errorf("LEDGERD_BACKUP_URL: %v", err)
	}
	if u, _ := url.Parse(c.backupURL); c.backupToken != "" && u.Scheme != "https" && !loopbackHost(u.Hostname()) {
		return errors.New("LEDGERD_BACKUP_TOKEN is sent only over https, or plain http to a loopback address")
	}
	c.backupChunk = t.ChunkBytes
	if chunk != "" {
		n, err := strconv.ParseInt(chunk, 10, 64)
		if err != nil || (n != 0 && (n < 64<<10 || n > 1<<30)) {
			return errors.New("LEDGERD_BACKUP_CHUNK must be 0 (one request per file) or a number of bytes from 65536 to 1073741824")
		}
		c.backupChunk = n
	}
	return nil
}

// tracing reads LEDGERD_TRACE_SAMPLE, LEDGERD_OTLP_ENDPOINT and
// LEDGERD_OTLP_HEADERS.
func tracing(c *config, getenv func(string) string) error {
	if v := getenv("LEDGERD_TRACE_SAMPLE"); v != "" {
		f, err := strconv.ParseFloat(v, 64)
		if err == nil {
			c.sampler, err = trace.NewSampler(f)
		}
		if err != nil {
			return errors.New("LEDGERD_TRACE_SAMPLE must be a fraction from 0 to 1")
		}
	}
	c.otlpEndpoint = getenv("LEDGERD_OTLP_ENDPOINT")
	headers := getenv("LEDGERD_OTLP_HEADERS")
	if c.otlpEndpoint == "" {
		if headers != "" {
			return errors.New("LEDGERD_OTLP_HEADERS needs LEDGERD_OTLP_ENDPOINT")
		}
		return nil
	}
	u, err := url.Parse(c.otlpEndpoint)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" || u.User != nil {
		return errors.New("LEDGERD_OTLP_ENDPOINT must be an http or https URL without credentials, such as http://collector:4318/v1/traces")
	}
	if headers == "" {
		return nil
	}
	if c.otlpHeader, err = parseHeaders(headers); err != nil {
		return fmt.Errorf("LEDGERD_OTLP_HEADERS: %v", err)
	}
	if u.Scheme != "https" && !loopbackHost(u.Hostname()) {
		return errors.New("LEDGERD_OTLP_HEADERS are sent only over https, or plain http to a loopback address")
	}
	return nil
}

// parseHeaders reads name=value pairs separated by commas, each value
// percent-encoded, as OpenTelemetry's OTEL_EXPORTER_OTLP_HEADERS has them.
func parseHeaders(s string) (http.Header, error) {
	h := http.Header{}
	for _, pair := range strings.Split(s, ",") {
		if strings.TrimSpace(pair) == "" {
			continue
		}
		name, value, ok := strings.Cut(pair, "=")
		name = strings.TrimSpace(name)
		if !ok || !headerToken(name) {
			return nil, fmt.Errorf("%q is not name=value with a valid header name", strings.TrimSpace(pair))
		}
		v, err := url.PathUnescape(strings.TrimSpace(value))
		if err != nil {
			return nil, fmt.Errorf("the value of %s is not percent-encoded", name)
		}
		for i := 0; i < len(v); i++ {
			if b := v[i]; (b < 0x20 && b != '\t') || b == 0x7f {
				return nil, fmt.Errorf("the value of %s has a control character", name)
			}
		}
		if k := http.CanonicalHeaderKey(name); k == "Content-Type" || k == "Content-Length" || k == "Host" {
			return nil, fmt.Errorf("%s is set by the exporter", k)
		}
		h.Add(name, v)
	}
	if len(h) == 0 {
		return nil, errors.New("no headers")
	}
	return h, nil
}

// headerToken reports whether s is an HTTP field name (RFC 9110 token).
func headerToken(s string) bool {
	if s == "" {
		return false
	}
	for i := 0; i < len(s); i++ {
		b := s[i]
		if !('a' <= b && b <= 'z' || 'A' <= b && b <= 'Z' || '0' <= b && b <= '9' || strings.IndexByte("!#$%&'*+-.^_`|~", b) >= 0) {
			return false
		}
	}
	return true
}

// spanExporter starts the OTLP exporter LEDGERD_OTLP_ENDPOINT asks for, or
// returns nil without one.
func spanExporter(cfg config, log *slog.Logger, reg *metrics.Registry) (*otlp.Exporter, error) {
	if cfg.otlpEndpoint == "" {
		return nil, nil
	}
	host, _ := os.Hostname()
	version := ""
	if bi, ok := debug.ReadBuildInfo(); ok && bi.Main.Version != "(devel)" {
		version = bi.Main.Version
	}
	e, err := otlp.New(otlp.Config{Endpoint: cfg.otlpEndpoint, Header: cfg.otlpHeader, ServiceVersion: version,
		InstanceID: host, Logger: log, Metrics: reg})
	if err != nil {
		return nil, err
	}
	log.Info("exporting spans", "endpoint", cfg.otlpEndpoint)
	return e, nil
}

func loopbackHost(h string) bool {
	if h == "localhost" {
		return true
	}
	ip := net.ParseIP(h)
	return ip != nil && ip.IsLoopback()
}

// backupTarget is where POST /v1/admin/backup keeps backups: uploaded to
// LEDGERD_BACKUP_URL when it is set, else under LEDGERD_BACKUP_DIR; nil
// refuses backups. LEDGERD_BACKUP_DIR is created if it does not exist, so
// a directory that cannot be made stops the server at start rather than
// failing the first backup.
func backupTarget(cfg config, log *slog.Logger) (backup.Target, error) {
	if cfg.backupDir != "" {
		if err := os.MkdirAll(cfg.backupDir, 0o700); err != nil {
			return nil, fmt.Errorf("LEDGERD_BACKUP_DIR: %w", err)
		}
	}
	switch {
	case cfg.backupURL != "":
		t, err := backup.NewHTTPTarget(cfg.backupURL, cfg.backupDir)
		if err != nil {
			return nil, err
		}
		t.ChunkBytes, t.Log = cfg.backupChunk, log
		if cfg.backupToken != "" {
			t.Header = http.Header{"Authorization": {"Bearer " + cfg.backupToken}}
		}
		return t, nil
	case cfg.backupDir != "":
		return backup.NewFSTarget(cfg.backupDir), nil
	}
	return nil, nil
}

// readWait turns LEDGERD_READ_WAIT into api.Config.ReadWait, where zero
// means the default and a negative wait none.
func readWait(d time.Duration) time.Duration {
	if d == 0 {
		return -1
	}
	return d
}

// exportSigner picks the key that signs export manifests: LEDGERD_EXPORT_KEY,
// else the data directory's export.key (made on first start), else a key
// that lasts until exit.
func exportSigner(cfg config, log *slog.Logger) (*export.Signer, error) {
	var s *export.Signer
	var err error
	source := "LEDGERD_EXPORT_KEY"
	switch {
	case cfg.exportSeed != nil:
		s, err = export.NewSigner(cfg.exportSeed)
	case cfg.dataDir != "":
		var created bool
		path := filepath.Join(cfg.dataDir, export.KeyFile)
		s, created, err = export.LoadOrCreateKey(path)
		source = path
		if created {
			source += " (new)"
		}
	default:
		seed := make([]byte, export.SeedSize)
		_, _ = rand.Read(seed)
		s, err = export.NewSigner(seed)
		source = "random until exit"
	}
	if err != nil {
		return nil, fmt.Errorf("export signing key: %w", err)
	}
	log.Info("export signing key", "key_id", s.KeyID(), "public_key", export.EncodeKey(s.PublicKey()), "source", source)
	return s, nil
}

// utcTime logs timestamps in UTC, like every time the ledger stores.
func utcTime(groups []string, a slog.Attr) slog.Attr {
	if a.Key == slog.TimeKey && len(groups) == 0 {
		a.Value = slog.TimeValue(a.Value.Time().UTC())
	}
	return a
}

// fenceTimeout bounds telling the old leader of a promotion, and
// catchUpTimeout copying the rest of its log once it is fenced. Both fit
// well inside the server's write timeout, since the operator waits for the
// answer.
const (
	fenceTimeout   = 5 * time.Second
	catchUpTimeout = 10 * time.Second
)

// promoteFollower makes the follower the leader. It stops copying the old
// leader's log and fences the old leader at the new epoch first; when the
// old leader confirms, it appends nothing more, so the follower then copies
// the rest of its log, every write the old leader acknowledged included,
// and only then appends the epoch record and starts delivering webhooks.
// An old leader that cannot be reached (it is often down, which is why it
// is being replaced) is reported, not fatal: the follower is promoted with
// what it has, and the old leader fences itself when the first replication
// request at the new epoch reaches it. The promotion goes on if the
// operator's request goes away, so it is never left half done.
func promoteFollower(ctx context.Context, l *ledger.Ledger, fol *replica.Follower, rcfg replica.Config,
	startHooks func() error, log *slog.Logger) (api.Promotion, error) {
	if err := l.CanPromote(); err != nil {
		return api.Promotion{}, err
	}
	fol.Close()
	ctx = context.WithoutCancel(ctx)
	epoch := max(l.Epoch(), l.FencedAt()) + 1
	p := api.Promotion{OldLeader: rcfg.Leader}
	fctx, cancel := context.WithTimeout(ctx, fenceTimeout)
	fenced, err := replica.Fence(fctx, rcfg, epoch)
	cancel()
	if err != nil {
		p.OldLeaderError = err.Error()
		log.Warn("the old leader could not be told of the new epoch; promoting with the log copied so far. It fences itself when a replication request at the new epoch reaches it, or with POST /v1/replication/fence",
			"old_leader", rcfg.Leader, "epoch", epoch, "error", err.Error())
	} else if fenced {
		p.OldLeaderFenced = true
		cctx, cancel := context.WithTimeout(ctx, catchUpTimeout)
		p.Copied, err = replica.CatchUp(cctx, l, rcfg, epoch)
		cancel()
		if err != nil {
			p.OldLeaderError = err.Error()
			log.Error("the old leader is fenced but the rest of its log could not be copied; promoting with the log copied so far, so writes it acknowledged after the last record copied are not on the new leader",
				"old_leader", rcfg.Leader, "epoch", epoch, "copied", p.Copied, "error", err.Error())
		} else {
			p.CaughtUp = true
		}
	}
	p.Epoch, err = l.Promote()
	if err != nil {
		return api.Promotion{}, err
	}
	if err := startHooks(); err != nil {
		log.Error("starting webhook delivery after the promotion failed; restart to deliver", "error", err.Error())
	}
	return p, nil
}

// errReseed ends one round of serving when a follower has fallen behind
// the oldest segment its leader keeps and must be seeded again.
var errReseed = errors.New("the follower must be seeded again from its leader's snapshot")

// run serves until ctx ends. ready, when set, receives the bound address,
// again each time a follower that fell behind its leader has been seeded
// again and serves anew.
func run(ctx context.Context, getenv func(string) string, logOut io.Writer, ready func(addr string)) error {
	for {
		if err := serve(ctx, getenv, logOut, ready); !errors.Is(err, errReseed) {
			return err
		}
	}
}

// serve opens the ledger and serves it until ctx ends, or until a follower
// falls behind its leader (errReseed).
func serve(ctx context.Context, getenv func(string) string, logOut io.Writer, ready func(addr string)) error {
	cfg, err := loadConfig(getenv)
	if err != nil {
		return err
	}
	// Reject bad secrets before opening storage, which can take seconds to recover.
	if err := api.CheckSecrets(cfg.apiKeys, cfg.keys, cfg.adminToken); err != nil {
		return err
	}
	log := slog.New(slog.NewJSONHandler(logOut, &slog.HandlerOptions{Level: cfg.logLevel, ReplaceAttr: utcTime}))
	if cfg.dataDir == "" {
		log.Warn("LEDGERD_DATA_DIR not set; the ledger lives in memory and is lost on exit")
	}
	reg := metrics.New()
	reg.RegisterProcess(processStart)
	start := time.Now()
	lopts := ledger.Options{Dir: cfg.dataDir, IdempotencyTTL: cfg.idemTTL, MaxBatch: cfg.maxBatch,
		SnapshotEvery: cfg.snapEvery, SegmentBytes: cfg.segBytes, MaxAccounts: cfg.maxAccounts, MaxOpenTransfers: cfg.maxOpen,
		MaxIdempotencyKeys: cfg.maxKeys, Follower: cfg.follow != "", Logger: log, Metrics: reg}
	rcfg := replica.Config{Leader: cfg.follow, Key: cfg.followKey, Poll: cfg.followPoll, Logger: log, Metrics: reg}
	if cfg.follow != "" {
		// A follower whose copy continues in a segment the leader has
		// dropped starts from the leader's newest snapshot instead.
		if _, err := replica.Seed(ctx, rcfg, lopts); err != nil {
			if ctx.Err() != nil {
				return nil
			}
			return fmt.Errorf("seeding the follower: %w", err)
		}
	}
	l, err := ledger.Open(lopts)
	if err != nil {
		return fmt.Errorf("opening ledger: %w", err)
	}
	defer l.Close()
	var behind <-chan struct{} // closed when a follower falls behind; nil on a leader
	var fol *replica.Follower
	if cfg.follow != "" {
		fol, err = replica.Start(l, rcfg)
		if err != nil {
			return err
		}
		defer fol.Close() // before the ledger closes
		behind = fol.Behind()
	}
	stats := l.Stats()
	log.Info("recovered", "head", stats.Head, "accounts", stats.Accounts, "transfers", stats.Transfers,
		"open_pending", stats.OpenPending, "log_bytes", stats.LogBytes, "log_segments", stats.LogSegments, "duration_ms", time.Since(start).Milliseconds())

	signer, err := exportSigner(cfg, log)
	if err != nil {
		return err
	}

	// Only the leader delivers webhooks; a follower holds the endpoints and
	// their progress as the leader's log records them, and starts
	// delivering once it is promoted.
	var leaderMu sync.Mutex // guards hooks; serializes promotions
	var hooks *webhook.Dispatcher
	startHooks := func() error {
		var err error
		hooks, err = webhook.Start(webhook.Options{Ledger: l, Timeout: cfg.hookTimeout, BackoffBase: cfg.hookBackoff,
			BackoffMax: cfg.hookBackoffMax, MaxAttempts: cfg.hookAttempts, Logger: log, Metrics: reg})
		return err
	}
	defer func() { // before the ledger closes: a delivery in flight is sent again on the next start
		leaderMu.Lock()
		defer leaderMu.Unlock()
		if hooks != nil {
			hooks.Close()
		}
	}()
	if cfg.follow == "" {
		if err := startHooks(); err != nil {
			return err
		}
	}
	var promote api.PromoteFunc
	if fol != nil {
		promote = func(ctx context.Context) (api.Promotion, error) {
			leaderMu.Lock()
			defer leaderMu.Unlock()
			return promoteFollower(ctx, l, fol, rcfg, startHooks, log)
		}
	}

	var loadKeys func() ([]api.KeySpec, error)
	if cfg.keyFile != "" {
		loadKeys = func() ([]api.KeySpec, error) { return api.LoadKeyFile(cfg.keyFile) }
	}
	target, err := backupTarget(cfg, log)
	if err != nil {
		return err
	}
	spans, err := spanExporter(cfg, log, reg)
	if err != nil {
		return err
	}
	acfg := api.Config{Ledger: l, APIKeys: cfg.apiKeys, Keys: cfg.keys, LoadKeys: loadKeys, AdminToken: cfg.adminToken,
		RateLimit: cfg.rateLimit, CursorSecret: cfg.cursorKey, ExportSigner: signer, Logger: log, Metrics: reg, ReadWait: readWait(cfg.readWait),
		BackupTarget: target, Promote: promote, TraceSampler: cfg.sampler}
	if spans != nil {
		acfg.Spans = spans
		defer func() { // after the server stops: the last requests' spans go too
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			if err := spans.Close(ctx); err != nil {
				log.Warn("otlp: spans still queued at exit were dropped", "error", err.Error())
			}
		}()
	}
	srv, err := api.New(acfg)
	if err != nil {
		return err
	}
	// SIGHUP reads the key file again. A bad file is logged and the keys in
	// use stay; requests are served throughout.
	hup := make(chan os.Signal, 1)
	signal.Notify(hup, syscall.SIGHUP)
	defer signal.Stop(hup)
	hupDone := make(chan struct{})
	defer close(hupDone)
	go func() {
		for {
			select {
			case <-hup:
				_, _ = srv.ReloadKeys(api.ReloadBySignal, "signal")
			case <-hupDone:
				return
			}
		}
	}()
	hs := &http.Server{
		Addr:              cfg.addr,
		Handler:           srv,
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       15 * time.Second,
		WriteTimeout:      api.DefaultTimeout + 15*time.Second,
		IdleTimeout:       120 * time.Second,
		MaxHeaderBytes:    16 << 10,
	}
	// Shutdown waits for handlers; live entry streams end so it can finish.
	hs.RegisterOnShutdown(srv.CloseStreams)
	ln, err := net.Listen("tcp", cfg.addr)
	if err != nil {
		return err
	}
	log.Info("listening", "addr", ln.Addr().String(), "persistent", cfg.dataDir != "", "admin_token", cfg.adminToken != "",
		"follower", cfg.follow != "")
	if ready != nil {
		ready(ln.Addr().String())
	}
	errc := make(chan error, 1)
	go func() { errc <- hs.Serve(ln) }()
	reseed := false
	select {
	case err := <-errc:
		return err
	case <-ctx.Done():
		log.Info("shutting down")
	case <-behind:
		log.Warn("the follower fell behind the oldest segment its leader keeps; closing it to seed it again from the leader's snapshot")
		reseed = true
	}
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	// Stop taking requests first, then let the ledger finish queued commands.
	err = hs.Shutdown(shutdownCtx)
	if reseed && err == nil {
		return errReseed
	}
	return err
}
