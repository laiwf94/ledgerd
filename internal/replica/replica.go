// Package replica keeps a follower's ledger up to date with its leader's.
//
// A follower's log is a byte-for-byte copy of the leader's. The client asks
// the leader for the segment the follower's log ends in, from the length it
// already has:
//
//	GET <leader>/v1/replication/segments/<first>?offset=<bytes>
//
// and hands the body, in pieces cut at line ends, to
// ledger.ApplyShipped, which checks every record's checksum and hash-chain
// link, makes the bytes durable and applies the records. When the body is
// complete the CRC-32C the follower has carried over its own copy must equal
// the one the leader reports for the segment up to the same length. A
// sealed segment ends in its seal; the follower's copy is then sealed too
// and the client moves on to the next segment. A body cut short by the
// network is not an error the follower has to repair: every whole line
// already applied stays, and the next request starts after it.
//
// When the leader has nothing new the client waits Config.Poll and asks
// again. Failures are retried with a doubling delay up to
// Config.MaxBackoff, so a leader that restarts is picked up again on its
// own. A failure the follower cannot get past by asking again (its log
// diverged from the leader's, or the leader refuses the key) is retried at
// the longest delay and logged at error level each time. A segment the
// leader has dropped stops the follower and closes Behind: its ledger must
// be closed and the directory seeded again from the leader's snapshot
// (Seed, seed.go). A storage error, or a record the follower's state cannot
// apply, stops the follower: its ledger reports the error and a restart
// recovers.
package replica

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

	"github.com/laiwf94/ledgerd/internal/ledger"
	"github.com/laiwf94/ledgerd/internal/metrics"
	"github.com/laiwf94/ledgerd/internal/wal"
)

// Defaults for Config.
const (
	DefaultPoll        = 100 * time.Millisecond
	DefaultMaxBackoff  = 5 * time.Second
	DefaultIdleTimeout = 30 * time.Second
	// applyBytes is how much of a body is gathered before it is applied:
	// each ApplyShipped is one fsync.
	applyBytes = 1 << 20
	// maxLine is the longest line a segment holds: the largest record with
	// its checksum and chain link.
	maxLine = wal.MaxRecord + 2*wal.HashSize + 64
)

// The response headers of a segment read; see the api package.
const (
	hFirst  = "Ledgerd-Segment-First"
	hOffset = "Ledgerd-Segment-Offset"
	hEnd    = "Ledgerd-Segment-End"
	hSealed = "Ledgerd-Segment-Sealed"
	hCRC    = "Ledgerd-Segment-Crc32c"
	hCount  = "Ledgerd-Segment-Records"

	epochHeader = "Ledger-Epoch"
	seqHeader   = "Ledger-Seq"
)

// Config configures a follower's replication client.
type Config struct {
	// Leader is the leader's base URL, such as http://leader:8080.
	Leader string
	// Key is an API key the leader accepts with the admin permission and
	// no account prefixes, which the replication endpoints require.
	Key string
	// Client sends the requests. Default: a client with no overall
	// timeout, since a segment can take a while to stream; IdleTimeout
	// bounds a stalled read instead.
	Client *http.Client
	// Poll is how long to wait before asking again when the leader had
	// nothing new. Default DefaultPoll.
	Poll time.Duration
	// MaxBackoff is the longest wait between attempts after failures.
	// Default DefaultMaxBackoff.
	MaxBackoff time.Duration
	// IdleTimeout ends a request whose response sends nothing for this
	// long. Default DefaultIdleTimeout.
	IdleTimeout time.Duration
	Logger      *slog.Logger
	Metrics     *metrics.Registry
}

// ParseLeader checks a leader URL: http or https, a host, and nothing
// after the path. It returns the URL without a trailing slash.
func ParseLeader(s string) (string, error) {
	u, err := url.Parse(s)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" || u.User != nil ||
		u.RawQuery != "" || u.Fragment != "" {
		return "", errors.New("the leader must be an http or https URL with a host, such as http://leader:8080, and no user, query or fragment")
	}
	return strings.TrimRight(u.String(), "/"), nil
}

// client asks the leader for log segments and snapshots.
type client struct {
	cfg Config
	buf []byte
	// epoch, when set, gives the epoch sent in the Ledger-Epoch header: a
	// leader behind it fences itself.
	epoch func() uint64

	// answered, when set, is told what each segment read's headers say of
	// the leader (lag.go), with the time the request was sent.
	answered func(sent time.Time, a answer)

	mRecords, mBytes *metrics.Counter
	mApply           *metrics.Histogram
}

func newClient(cfg Config) *client {
	m := cfg.Metrics
	return &client{cfg: cfg,
		mRecords: m.Counter("ledgerd_follower_records_applied_total", "", "Records of the leader's log a follower applied."),
		mBytes:   m.Counter("ledgerd_follower_bytes_applied_total", "", "Bytes of the leader's log a follower appended to its own."),
		mApply: m.Histogram("ledgerd_follower_apply_seconds", "",
			"Time a follower took to make one piece of shipped log durable and apply its records (one fsync each)."),
	}
}

// putFunc appends bytes of the leader's segment first, from offset, to a
// copy of its log and returns the records appended.
type putFunc func(first uint64, offset int64, b []byte) (int, error)

// Follower runs the replication client of one ledger.
type Follower struct {
	*client
	l      *ledger.Ledger
	ctx    context.Context
	cancel context.CancelFunc
	done   chan struct{}
	behind chan struct{}

	mu      sync.Mutex
	lastErr error
	lag     lagState

	mOK, mFailed *metrics.Counter
}

// normalize checks cfg and fills in its defaults.
func normalize(cfg Config) (Config, error) {
	leader, err := ParseLeader(cfg.Leader)
	if err != nil {
		return cfg, err
	}
	cfg.Leader = leader
	if cfg.Key == "" {
		return cfg, errors.New("replica: the leader needs an API key")
	}
	if cfg.Client == nil {
		cfg.Client = &http.Client{}
	}
	if cfg.Poll <= 0 {
		cfg.Poll = DefaultPoll
	}
	if cfg.MaxBackoff <= 0 {
		cfg.MaxBackoff = DefaultMaxBackoff
	}
	if cfg.IdleTimeout <= 0 {
		cfg.IdleTimeout = DefaultIdleTimeout
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.New(slog.NewJSONHandler(io.Discard, nil))
	}
	if cfg.Metrics == nil {
		cfg.Metrics = metrics.New()
	}
	return cfg, nil
}

// Start begins following. l must be a follower (ledger.Options.Follower).
func Start(l *ledger.Ledger, cfg Config) (*Follower, error) {
	if !l.IsFollower() {
		return nil, ledger.ErrNotFollower
	}
	cfg, err := normalize(cfg)
	if err != nil {
		return nil, err
	}
	m := cfg.Metrics
	const fetchHelp = "Segment reads a follower made from its leader, by outcome."
	f := &Follower{client: newClient(cfg), l: l, done: make(chan struct{}), behind: make(chan struct{}),
		mOK:     m.Counter("ledgerd_follower_fetches_total", `result="ok"`, fetchHelp),
		mFailed: m.Counter("ledgerd_follower_fetches_total", `result="failed"`, fetchHelp),
	}
	f.epoch = l.Epoch
	f.lag.synced = time.Now()
	f.answered = f.leaderAnswered
	f.registerLag(m)
	f.ctx, f.cancel = context.WithCancel(context.Background())
	cfg.Logger.Info("following", "leader", cfg.Leader)
	go f.run()
	return f, nil
}

// Close stops following and waits for the client to finish. The ledger
// stays open.
func (f *Follower) Close() {
	f.cancel()
	<-f.done
	f.mu.Lock()
	f.lag.closed = true
	f.mu.Unlock()
}

// Behind is closed when the leader no longer holds the segment the
// follower's log continues in: it dropped it after a snapshot while the
// follower was behind. The follower then stops; its ledger has to be closed
// and the data directory seeded again (Seed) before it can follow again.
func (f *Follower) Behind() <-chan struct{} { return f.behind }

// Err returns the error of the most recent attempt, or nil if it succeeded.
func (f *Follower) Err() error {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.lastErr
}

func (f *Follower) setErr(err error) {
	f.mu.Lock()
	f.lastErr = err
	f.mu.Unlock()
}

// errStuck marks a failure that asking again does not cure by itself.
type errStuck struct{ error }

func (e errStuck) Unwrap() error { return e.error }

// errBehind marks a segment the leader has dropped: only seeding the
// follower again from the leader's snapshot gets past it.
type errBehind struct{ error }

func (e errBehind) Unwrap() error { return e.error }

func (f *Follower) run() {
	defer close(f.done)
	backoff := time.Duration(0)
	for {
		if err := f.l.Err(); err != nil {
			f.setErr(err)
			f.cfg.Logger.Error("the follower stopped; restart it to recover", "error", err.Error())
			return
		}
		more, err := f.fetchNext()
		f.Lag() // note a catch-up the answer showed, even if nobody scrapes
		if f.ctx.Err() != nil {
			return
		}
		var wait time.Duration
		var behind errBehind
		switch {
		case errors.As(err, &behind):
			f.mFailed.Inc()
			f.setErr(err)
			f.cfg.Logger.Error("the follower fell behind the oldest segment its leader keeps; it stops and must be seeded again from the leader's snapshot",
				"error", err.Error())
			close(f.behind)
			return
		case err != nil:
			f.mFailed.Inc()
			f.setErr(err)
			var stuck errStuck
			if errors.As(err, &stuck) {
				backoff = f.cfg.MaxBackoff
				f.cfg.Logger.Error("following the leader failed", "error", err.Error())
			} else {
				backoff = min(max(2*backoff, f.cfg.Poll), f.cfg.MaxBackoff)
				f.cfg.Logger.Warn("following the leader failed; retrying", "error", err.Error(), "retry_in_ms", backoff.Milliseconds())
			}
			wait = backoff
		case more:
			f.mOK.Inc()
			f.setErr(nil)
			backoff = 0
			continue
		default:
			f.mOK.Inc()
			f.setErr(nil)
			backoff = 0
			wait = f.cfg.Poll
		}
		t := time.NewTimer(wait)
		select {
		case <-t.C:
		case <-f.ctx.Done():
			t.Stop()
			return
		}
	}
}

// fetchNext asks the leader for what follows the ledger's log tail and
// applies it.
func (f *Follower) fetchNext() (more bool, err error) {
	tail, err := f.l.LogTail()
	if err != nil {
		return false, err
	}
	return f.fetch(f.ctx, tail, f.l.ApplyShipped)
}

// fetch asks the leader for what follows tail and hands it to put. It
// reports whether there may be more to fetch at once: something arrived,
// or the segment was sealed.
func (c *client) fetch(parent context.Context, tail wal.Tail, put putFunc) (more bool, err error) {
	ctx, cancel := context.WithCancel(parent)
	defer cancel()
	u := fmt.Sprintf("%s/v1/replication/segments/%d?offset=%d", c.cfg.Leader, tail.First, tail.Bytes)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u, nil)
	if err != nil {
		return false, err
	}
	req.Header.Set("Authorization", "Bearer "+c.cfg.Key)
	if c.epoch != nil {
		req.Header.Set(epochHeader, strconv.FormatUint(c.epoch(), 10))
	}
	watch := newWatchdog(c.cfg.IdleTimeout, cancel)
	defer watch.stop()
	sent := time.Now()
	resp, err := c.cfg.Client.Do(req)
	if err != nil {
		return false, fmt.Errorf("asking the leader for segment %d at %d: %w", tail.First, tail.Bytes, err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return false, leaderError(resp, tail)
	}
	end, sealed, crc, err := segmentHeaders(resp.Header, tail)
	if err != nil {
		return false, errStuck{err}
	}
	if c.answered != nil {
		c.answered(sent, readAnswer(resp.Header, tail.First, sealed))
	}
	body := &idleReader{r: io.LimitReader(resp.Body, end-tail.Bytes), w: watch}
	got, err := c.apply(tail, body, put)
	if got.offset == end && err == nil && got.crc != crc {
		// Every record linked up, so only unchained records (written
		// before the chain) or a seal could differ; either way the copy
		// is not the leader's.
		return false, errStuck{fmt.Errorf("segment %d: the follower's copy has CRC-32C %08x through byte %d, the leader's %08x: the logs have diverged",
			tail.First, got.crc, end, crc)}
	}
	if err != nil {
		return false, err
	}
	if got.offset < end {
		return false, fmt.Errorf("segment %d: the leader sent %d of %d bytes", tail.First, got.offset-tail.Bytes, end-tail.Bytes)
	}
	return got.offset > tail.Bytes || sealed, nil
}

type position struct {
	offset int64
	crc    uint32
}

// apply reads body and applies it in pieces of whole lines. It returns how
// far the follower's copy got and its checksum through there.
func (c *client) apply(tail wal.Tail, body io.Reader, put putFunc) (position, error) {
	pos := position{offset: tail.Bytes, crc: tail.CRC}
	if c.buf == nil {
		c.buf = make([]byte, 0, applyBytes)
	}
	buf := c.buf[:0]
	defer func() {
		if cap(buf) <= 4*applyBytes {
			c.buf = buf[:0]
		} else {
			c.buf = nil // a long record grew it; do not keep that much
		}
	}()
	flush := func() error {
		cut := bytes.LastIndexByte(buf, '\n') + 1
		if cut == 0 {
			return nil
		}
		start := time.Now()
		n, err := put(tail.First, pos.offset, buf[:cut])
		c.mApply.Observe(time.Since(start))
		c.mRecords.Add(uint64(n))
		if err != nil {
			if errors.Is(err, wal.ErrShipped) {
				return errStuck{err}
			}
			return err
		}
		c.mBytes.Add(uint64(cut))
		pos.crc = wal.CRC32C(pos.crc, buf[:cut])
		pos.offset += int64(cut)
		buf = buf[:copy(buf, buf[cut:])]
		return nil
	}
	for {
		if len(buf) == cap(buf) {
			if bytes.IndexByte(buf, '\n') < 0 {
				if len(buf) >= maxLine {
					return pos, errStuck{fmt.Errorf("segment %d: a line at offset %d is longer than any record", tail.First, pos.offset)}
				}
				buf = append(buf, 0)[:len(buf)] // grow for a long record
			} else if err := flush(); err != nil {
				return pos, err
			}
		}
		n, rerr := body.Read(buf[len(buf):cap(buf)])
		buf = buf[:len(buf)+n]
		if rerr != nil {
			if err := flush(); err != nil {
				return pos, err
			}
			if len(buf) > maxLine {
				return pos, errStuck{fmt.Errorf("segment %d: a line at offset %d is longer than any record", tail.First, pos.offset)}
			}
			if errors.Is(rerr, io.EOF) {
				return pos, nil
			}
			return pos, fmt.Errorf("reading segment %d from the leader: %w", tail.First, rerr)
		}
	}
}

// segmentHeaders reads the description of a segment read and checks that
// it answers the request.
func segmentHeaders(h http.Header, tail wal.Tail) (end int64, sealed bool, crc uint32, err error) {
	first, err1 := strconv.ParseUint(h.Get(hFirst), 10, 64)
	offset, err2 := strconv.ParseInt(h.Get(hOffset), 10, 64)
	end, err3 := strconv.ParseInt(h.Get(hEnd), 10, 64)
	sealed, err4 := strconv.ParseBool(h.Get(hSealed))
	c, err5 := strconv.ParseUint(h.Get(hCRC), 16, 32)
	if err := errors.Join(err1, err2, err3, err4, err5); err != nil || len(h.Get(hCRC)) != 8 {
		return 0, false, 0, fmt.Errorf("the leader's answer for segment %d lacks a valid segment description", tail.First)
	}
	if first != tail.First || offset != tail.Bytes || end < offset {
		return 0, false, 0, fmt.Errorf("asked the leader for segment %d from %d, got segment %d from %d to %d",
			tail.First, tail.Bytes, first, offset, end)
	}
	return end, sealed, uint32(c), nil
}

// leaderError describes a refused segment read.
func leaderError(resp *http.Response, tail wal.Tail) error {
	var body struct {
		Error struct {
			Code    string `json:"code"`
			Message string `json:"message"`
		} `json:"error"`
	}
	_ = json.NewDecoder(io.LimitReader(resp.Body, 64<<10)).Decode(&body)
	err := fmt.Errorf("the leader answered %d %s for segment %d at %d: %s", resp.StatusCode, body.Error.Code,
		tail.First, tail.Bytes, body.Error.Message)
	switch resp.StatusCode {
	case http.StatusGone:
		return errBehind{fmt.Errorf("%w; the follower is behind the oldest segment the leader keeps and must be seeded again", err)}
	case http.StatusNotFound, http.StatusRequestedRangeNotSatisfiable, http.StatusUnauthorized, http.StatusForbidden:
		// The leader holds a different log, or does not accept the key.
		return errStuck{err}
	}
	return err
}

// watchdog cancels a request when no bytes arrive for a while.
type watchdog struct {
	t       *time.Timer
	timeout time.Duration
}

func newWatchdog(d time.Duration, cancel context.CancelFunc) *watchdog {
	return &watchdog{t: time.AfterFunc(d, cancel), timeout: d}
}

func (w *watchdog) kick() { w.t.Reset(w.timeout) }
func (w *watchdog) stop() { w.t.Stop() }

// idleReader kicks the watchdog whenever bytes arrive.
type idleReader struct {
	r io.Reader
	w *watchdog
}

func (r *idleReader) Read(p []byte) (int, error) {
	n, err := r.r.Read(p)
	if n > 0 {
		r.w.kick()
	}
	return n, err
}
