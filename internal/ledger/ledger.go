// Package ledger is a double-entry ledger: accounts with balances, balanced
// journal entries, two-phase transfers, reversals, idempotent commands and a
// durable command log with group commit.
//
// All state changes go through one writer goroutine, in the style of
// TigerBeetle's single-threaded state machine. The writer takes every command
// that is waiting, applies them in order to a transaction on top of the
// committed state, writes all their log records with one fsync, and only then
// makes the results visible and replies. Readers never see a change that is
// not yet on disk, and many concurrent transfers share one disk flush.
package ledger

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"path/filepath"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/laiwf94/ledgerd/internal/metrics"
	"github.com/laiwf94/ledgerd/internal/trace"
	"github.com/laiwf94/ledgerd/internal/wal"
)

// Defaults for Options.
const (
	DefaultIdempotencyTTL = 24 * time.Hour
	DefaultMaxBatch       = 1024
	DefaultSweepInterval  = time.Second
	DefaultSnapshotEvery  = 100_000
	DefaultSegmentBytes   = wal.DefaultSegmentBytes
	walDir                = "wal"
	legacyLogName         = "ledger.wal" // the single-file log of earlier versions
)

// ErrClosed is returned for commands sent after Close.
var ErrClosed = &Error{Code: CodeUnavailable, Message: "the ledger is shutting down"}

// Options configures a Ledger.
type Options struct {
	// Dir holds the log. Empty keeps everything in memory, which is only
	// useful for tests and demos.
	Dir string
	// Clock returns the current time. It decides when pending transfers
	// expire and when idempotency keys are forgotten. Default time.Now.
	Clock func() time.Time
	// IdempotencyTTL is how long a key's result is kept. Default 24h, as
	// Stripe documents for its keys.
	IdempotencyTTL time.Duration
	// MaxBatch caps how many commands share one fsync. 1 turns group commit
	// off (the benchmark baseline). Default 1024.
	MaxBatch int
	// SweepInterval is how often due reservations are expired in the
	// background. Commands also expire due reservations before they run.
	// Negative disables the background sweep. Default 1s.
	SweepInterval time.Duration
	// SnapshotEvery is how many log records the writer appends between
	// snapshots. Restart time is proportional to the records written since
	// the newest snapshot. Close also takes one when anything changed since
	// the last. Negative stops the ledger writing snapshots (existing ones are
	// still loaded). Default 100,000.
	SnapshotEvery int
	// SegmentBytes is the size at which a log segment is sealed and a new
	// one started. Segments older than the oldest kept snapshot are
	// deleted, so disk use follows the snapshot interval rather than the
	// ledger's age. Default DefaultSegmentBytes.
	SegmentBytes int64
	// NewID generates transfer IDs. Default "tr_" plus 24 random hex digits.
	NewID func() string
	// WrapFile wraps every log file opened for writing; tests use it to
	// inject I/O failures.
	WrapFile func(wal.File) wal.File
	// FS is the file system Dir is on. Default wal.OSFS; the power-loss
	// tests use faultfs.
	FS wal.FS
	// MaxAccounts, MaxOpenTransfers and MaxIdempotencyKeys bound what the
	// ledger holds in memory: accounts, pending transfers not yet posted,
	// voided or expired, and idempotency keys kept for retries. A command
	// that would go past one is refused with CodeResourceExhausted before
	// it runs, so it writes nothing to the log and its idempotency key, if
	// any, is not kept: the same request succeeds once there is room. Caps
	// apply to new commands only. Recovery replays the log whatever they
	// are, so lowering a cap below what a ledger already holds refuses new
	// work until it falls back under. Zero or less means no cap.
	MaxAccounts        int
	MaxOpenTransfers   int
	MaxIdempotencyKeys int
	// Follower opens the ledger as a read-only copy of a leader's: it takes
	// no commands (they fail with CodeReadOnly), runs no expiry sweep and
	// writes no log records of its own. Its log grows only by the leader's
	// bytes, given to ApplyShipped, and it writes a snapshot wherever the
	// leader's log records one. Dir is required.
	Follower bool
	Logger   *slog.Logger
	Metrics  *metrics.Registry
}

// Ledger is an open ledger. It is safe for concurrent use.
type Ledger struct {
	opts Options
	log  *wal.Log

	mu sync.RWMutex // guards st for readers; the writer holds it only to commit
	st *state

	auditMu   sync.Mutex        // one invariant check at a time
	auditStep func(step string) // tests: called while the checker holds no lock
	feedHook  func(seq uint64)  // tests: called before the feed examines an entry, holding no lock

	// grown is closed when a commit appends journal entries; nil while no
	// one waits, so a commit with no waiting stream allocates nothing.
	growMu sync.Mutex
	grown  chan struct{}
	// hookCh is closed when a commit changes a webhook endpoint, the same way.
	hookMu sync.Mutex
	hookCh chan struct{}
	// pos is the position (position.go); posCh is closed when it moves
	// while posWait says someone waits for it.
	pos     atomic.Uint64
	posWait atomic.Bool
	posMu   sync.Mutex
	posCh   chan struct{}

	queue   chan *request
	quit    chan struct{}
	done    chan struct{}
	closeMu sync.RWMutex
	closed  bool
	fatal   atomic.Pointer[error]

	idemMu   sync.Mutex
	idem     map[string]*idemEntry
	idemFIFO []idemAt
	inflight map[string]*flight

	// Snapshot bookkeeping. lastSnap and sinceSnap belong to the writer;
	// snapIdle holds a token while no snapshot is being written.
	lastSnap  uint64
	sinceSnap int
	snapIdle  chan struct{}
	snapMu    sync.Mutex
	snapIndex map[uint64]uint64    // snapshot number to the log index of its record
	aging     agingCache           // open reconciliation breaks; see aging.go
	dropMu    sync.Mutex           // serializes segment drops; tests hold it to keep segments in place
	pins      map[*logPin]struct{} // backups under way, each keeping its segments; guarded by dropMu
	// snapReq asks the writer to mark a snapshot now, between batches; a
	// backup sends it holding the snapIdle token (backup.go).
	snapReq  chan chan *snapshot
	followMu sync.Mutex // a follower: held while shipped records are applied
	// follower is set while the ledger is a follower: from Open until Promote.
	follower atomic.Bool
	// epoch is the log's epoch and fence the highest epoch the ledger was
	// fenced at (epoch.go). appendMu is held across the fence check and
	// every append, so nothing is appended once Fence returns.
	epoch, fence atomic.Uint64
	appendMu     sync.Mutex

	// Scratch the writer keeps between batches; see process.
	w writerScratch

	mCommitted, mRejected, mBatches, mRecords *metrics.Counter
	refused                                   refusals
	mSnapOK, mSnapFailed, mSegDropped         *metrics.Counter
	mCommit                                   *metrics.Histogram
	mStage                                    [trace.NumStages]*metrics.Histogram
	mPromotions                               *metrics.Counter
}

type request struct {
	ctx  context.Context
	cmd  *Command // nil asks for an expiry sweep only
	idem *Idem
	resp chan response
	// enq is when the command was submitted, which starts its queue stage.
	enq time.Time
	// sp is the request's span, if its context carries one: a sampled
	// span becomes the exemplar of the stages the writer observes.
	sp *trace.Span
	// cmdv holds the command Do was given, so cmd can point at it without
	// a separate allocation.
	cmdv Command
}

// requests recycles requests and their reply channels. A request goes back
// only after its caller has received the reply, so the writer, which never
// touches a request after sending it one, can't see it reused.
var requests = sync.Pool{New: func() any { return &request{resp: make(chan response, 1)} }}

// writerScratch is what the writer reuses from one batch to the next. Only
// the writer goroutine touches it.
type writerScratch struct {
	batch   []*request
	results []result
	recs    [][]byte
	enc     recordEncoder
	txn     *txn
}

type response struct {
	out Outcome
	err error
	st  batchTimes
}

// batchTimes are the moments a batch moved from one stage to the next, as
// the writer saw them: it took the batch (ending each request's queue
// stage), finished applying and encoding it, and had its records synced.
// start is zero for a batch that failed before it was applied, whose
// requests then have no stages to report.
type batchTimes struct {
	start, applied, synced time.Time
	wrote                  bool // the batch wrote the log, so synced ends an fsync
}

type idemEntry struct {
	hash [32]byte
	out  Outcome
	err  *Error
	at   time.Time
}

type idemAt struct {
	id string
	at time.Time
}

type flight struct {
	hash [32]byte
	done chan struct{}
}

// Open recovers the ledger from its log (if Dir is set) and starts the writer.
func Open(opts Options) (*Ledger, error) {
	if opts.Clock == nil {
		opts.Clock = time.Now
	}
	if opts.IdempotencyTTL <= 0 {
		opts.IdempotencyTTL = DefaultIdempotencyTTL
	}
	if opts.MaxBatch <= 0 {
		opts.MaxBatch = DefaultMaxBatch
	}
	if opts.SweepInterval == 0 {
		opts.SweepInterval = DefaultSweepInterval
	}
	if opts.NewID == nil {
		opts.NewID = randomID
	}
	if opts.SnapshotEvery == 0 {
		opts.SnapshotEvery = DefaultSnapshotEvery
	}
	if opts.Logger == nil {
		opts.Logger = slog.New(slog.NewJSONHandler(io.Discard, nil))
	}
	if opts.Metrics == nil {
		opts.Metrics = metrics.New()
	}
	if opts.FS == nil {
		opts.FS = wal.OSFS{}
	}
	l := &Ledger{opts: opts, st: newState(), queue: make(chan *request, 4*opts.MaxBatch),
		quit: make(chan struct{}), done: make(chan struct{}),
		idem: map[string]*idemEntry{}, inflight: map[string]*flight{}, snapIdle: make(chan struct{}, 1),
		snapIndex: map[uint64]uint64{}, pins: map[*logPin]struct{}{}, snapReq: make(chan chan *snapshot)}
	l.snapIdle <- struct{}{}
	l.follower.Store(opts.Follower)
	if opts.Follower && opts.Dir == "" {
		return nil, errors.New("a follower needs a data directory to copy the leader's log into")
	}

	if opts.Dir != "" {
		if err := l.recover(); err != nil {
			return nil, err
		}
		f, err := readFence(opts.FS, opts.Dir)
		if err != nil {
			l.log.Close()
			return nil, err
		}
		l.fence.Store(f)
		if l.Fenced() && !opts.Follower {
			opts.Logger.Warn("this server was fenced by a leader at a higher epoch: it serves reads and refuses every write",
				"epoch", l.epoch.Load(), "fenced_at", f)
		}
	}
	if l.log != nil {
		l.pos.Store(l.log.NextIndex() - 1)
	}
	l.pruneIdem()
	if v := l.CheckInvariants(); len(v) > 0 {
		if l.log != nil {
			l.log.Close()
		}
		return nil, fmt.Errorf("%w: recovered state breaks %d invariants, first: %s", wal.ErrCorrupt, len(v), v[0])
	}
	l.registerMetrics()
	if l.log != nil {
		// A crash may have come between writing a snapshot and dropping the
		// segments it made redundant.
		l.dropSegments()
	}
	if opts.Follower {
		close(l.done) // no writer: ApplyShipped is the only thing that changes the state
		return l, nil
	}
	go l.run()
	return l, nil
}

var snapRecordPrefix = []byte(`{"t":"` + recSnapshot + `"`)

// recover rebuilds the state from the newest valid snapshot and the log
// records after it, or from the whole log when there is no snapshot. Once
// segments before a snapshot have been dropped, the log no longer starts at
// record 1, and only a snapshot can stand in for what is gone.
func (l *Ledger) recover() error {
	// A follower being seeded from its leader's snapshot may have been
	// stopped part way through installing the copy (seed.go).
	if err := finishSeed(l.opts.FS, l.opts.Dir); err != nil {
		return err
	}
	first := true
	var skipTo uint64 // the snapshot whose log record replay is looking for
	var base struct { // the chain head of the snapshot recovery started from
		chain   wal.Hash
		chained bool
	}
	var lineHash wal.Hash // hash of the line of the record being applied
	opts := wal.Options{SegmentBytes: l.opts.SegmentBytes, Legacy: filepath.Join(l.opts.Dir, legacyLogName),
		WrapFile: l.opts.WrapFile, FS: l.opts.FS, Hashes: func(_ uint64, h wal.Hash) { lineHash = h }}
	lg, err := wal.Open(filepath.Join(l.opts.Dir, walDir), opts, func(index uint64, p []byte) error {
		if first {
			first = false
			if index == 1 {
				if err := l.replay(p, true); err != nil {
					return err
				}
			}
			// The log is locked from here, so no other process is writing
			// snapshots into the directory.
			n, s, err := l.loadSnapshot()
			if err != nil {
				return err
			}
			if s != nil {
				base.chain, base.chained = s.chain, s.chained
			}
			if index == 1 {
				skipTo = n
				return nil
			}
			if n == 0 {
				return fmt.Errorf("the log starts at record %d and no snapshot holds the records before it", index)
			}
			skipTo = n
		}
		if skipTo == 0 {
			l.sinceSnap++ // records a snapshot would save the next start from replaying
			if bytes.HasPrefix(p, snapRecordPrefix) {
				l.sinceSnap = 0
				return l.replaySnapshotRecord(index, p)
			}
			return l.replay(p, false)
		}
		// Records before the snapshot are already in it. They passed their
		// checksums; only snapshot markers need decoding.
		if !bytes.HasPrefix(p, snapRecordPrefix) {
			return nil
		}
		r, err := decodeRecord(p)
		if err != nil {
			return err
		}
		if r.Type != recSnapshot {
			return fmt.Errorf("record of type %q looks like a snapshot record", r.Type)
		}
		l.noteSnapIndex(r.Snap, index)
		if r.Snap == skipTo {
			if r.Seq != l.st.head() {
				return fmt.Errorf("snapshot %d holds head %d but its log record says %d", skipTo, l.st.head(), r.Seq)
			}
			// The records before it, epoch records included, are skipped
			// or gone; the snapshot record tells the epoch.
			l.epoch.Store(r.Epoch)
			if base.chained && base.chain != lineHash {
				return fmt.Errorf("snapshot %d holds chain head %s but its log record hashes to %s", skipTo, base.chain, lineHash)
			}
			skipTo = 0
		}
		return nil
	})
	if err != nil {
		return err
	}
	l.log = lg
	fail := func(err error) error {
		lg.Close()
		return err
	}
	if skipTo != 0 {
		return fail(fmt.Errorf("%w: snapshot %d has no record in the log", wal.ErrCorrupt, skipTo))
	}
	if lg.NextIndex() == 1 {
		if nums, err := listSnapshots(l.opts.FS, l.opts.Dir); err != nil || len(nums) > 0 {
			return fail(fmt.Errorf("%w: the log is empty but the directory holds snapshots", wal.ErrCorrupt))
		}
		if l.follower.Load() {
			return nil // its first record will be the leader's header
		}
		p, _ := encodeRecord(record{Type: recHeader, Version: logVersion})
		if err := lg.Append(p); err != nil {
			return fail(err)
		}
	}
	return nil
}

// replaySnapshotRecord checks a snapshot marker met during replay and
// remembers where it is in the log.
func (l *Ledger) replaySnapshotRecord(index uint64, p []byte) error {
	if err := l.replay(p, false); err != nil {
		return err
	}
	l.noteSnapIndex(l.lastSnap, index)
	return nil
}

func (l *Ledger) noteSnapIndex(num, index uint64) {
	l.snapMu.Lock()
	l.snapIndex[num] = index
	l.snapMu.Unlock()
}

// dropSegments deletes the log segments that hold only records before the
// oldest snapshot kept on disk. Recovery starts from a snapshot at or after
// that one, so it never reads them. Failing to drop costs disk space only.
func (l *Ledger) dropSegments() {
	l.dropMu.Lock()
	defer l.dropMu.Unlock()
	nums, err := listSnapshots(l.opts.FS, l.opts.Dir)
	if err != nil || len(nums) == 0 {
		return
	}
	oldest := nums[len(nums)-1]
	l.snapMu.Lock()
	index, ok := l.snapIndex[oldest]
	for n := range l.snapIndex {
		if n < oldest {
			delete(l.snapIndex, n)
		}
	}
	l.snapMu.Unlock()
	if !ok {
		return
	}
	for p := range l.pins {
		index = min(index, p.at)
	}
	n, err := l.log.DropBefore(index)
	if err != nil {
		l.opts.Logger.Warn("dropping old log segments failed", "error", err.Error())
	}
	if n > 0 {
		l.mSegDropped.Add(uint64(n))
		l.opts.Logger.Info("dropped log segments", "segments", n, "before_record", index)
	}
}

// loadSnapshot installs the newest snapshot that reads back intact and
// returns its number and the snapshot, or 0 when there is none. A damaged
// snapshot is skipped: the log still holds everything it summarised.
func (l *Ledger) loadSnapshot() (uint64, *snapshot, error) {
	nums, err := listSnapshots(l.opts.FS, l.opts.Dir)
	if err != nil {
		return 0, nil, err
	}
	for _, n := range nums {
		s, st, err := readSnapshot(l.opts.FS, filepath.Join(l.opts.Dir, snapName(n)))
		if err != nil {
			l.opts.Logger.Warn("skipping unreadable snapshot", "snapshot", n, "error", err.Error())
			continue
		}
		if s.num != n {
			l.opts.Logger.Warn("skipping snapshot with the wrong number", "snapshot", n, "holds", s.num)
			continue
		}
		l.install(s, st)
		l.opts.Logger.Info("loaded snapshot", "snapshot", n, "head", s.head)
		return n, s, nil
	}
	return 0, nil, nil
}

// install makes a snapshot read back from disk the ledger's state.
func (l *Ledger) install(s *snapshot, st *state) {
	l.st = st
	for _, q := range s.idem {
		e := q.e
		l.idem[q.id] = &e
		l.idemFIFO = append(l.idemFIFO, idemAt{id: q.id, at: e.at})
	}
	l.lastSnap = s.num
}

// replay applies one log record during recovery.
func (l *Ledger) replay(p []byte, first bool) error {
	r, err := decodeRecord(p)
	if err != nil {
		return err
	}
	if first != (r.Type == recHeader) {
		return errors.New("the log must start with exactly one header")
	}
	var idem *Idem
	if r.Idem != nil {
		if idem, err = r.Idem.idem(); err != nil {
			return err
		}
	}
	switch r.Type {
	case recHeader:
		if r.Version != logVersion {
			return fmt.Errorf("log format version %d is not supported", r.Version)
		}
		return nil
	case recReject:
		if idem == nil || r.Err == nil {
			return errors.New("reject record without key or error")
		}
		l.replayIdem(idem, &idemEntry{hash: idem.Hash, err: r.Err, at: r.Time})
		return nil
	case recSnapshot:
		if r.Seq != l.st.head() {
			return fmt.Errorf("snapshot %d record says head %d, journal is at %d", r.Snap, r.Seq, l.st.head())
		}
		if r.Snap <= l.lastSnap {
			return fmt.Errorf("snapshot %d recorded after snapshot %d", r.Snap, l.lastSnap)
		}
		if r.Epoch != l.epoch.Load() {
			return fmt.Errorf("snapshot %d record says epoch %d, the log is at epoch %d", r.Snap, r.Epoch, l.epoch.Load())
		}
		l.lastSnap, l.sinceSnap = r.Snap, 0
		return nil
	case recEpoch:
		return l.replayEpoch(r)
	case recCmd, recExpire, recExecute:
		// Recovery runs before the writer starts, so it can use the
		// writer's txn.
		t := l.w.txn
		if t == nil {
			t = newTxn(l.st, r.Time)
			l.w.txn = t
		} else {
			t.reset(l.st, r.Time)
		}
		t.caps = caps{} // the log holds only commands that fit when they ran
		var out Outcome
		var aerr *Error
		switch r.Type {
		case recExpire:
			out, aerr = t.release(r.ID, KindExpirePending, StateExpired)
		case recExecute:
			sc, err := t.runSchedule(r.ID)
			if err != nil {
				return fmt.Errorf("replaying execute record: %v", err)
			}
			var ran *Error
			if sc.Error != nil {
				ran = &Error{Code: sc.Error.Code, Message: sc.Error.Message}
			}
			if (ran == nil) != (r.Err == nil) || (r.Err != nil && r.Err.Code != ran.Code) {
				return fmt.Errorf("scheduled transfer %s ran to %s, the log says %s", r.ID, scheduleResult(ran), scheduleResult(r.Err))
			}
		default:
			if r.Cmd == nil {
				return errors.New("command record without a command")
			}
			if verr := r.Cmd.Validate(); verr != nil {
				return verr
			}
			out, aerr = t.exec(r.Cmd, r.ID, r.IDs)
		}
		if aerr != nil {
			return fmt.Errorf("replaying %s record: %v", r.Type, aerr)
		}
		var seq uint64
		if len(t.entries) > 0 {
			seq = t.entries[len(t.entries)-1].Seq
		}
		if seq != r.Seq {
			return fmt.Errorf("record produced entry %d, log says %d", seq, r.Seq)
		}
		if l.follower.Load() {
			// Readers are served while a follower applies the leader's records.
			l.mu.Lock()
			t.commit()
			l.mu.Unlock()
		} else {
			t.commit()
		}
		if idem != nil {
			l.replayIdem(idem, &idemEntry{hash: idem.Hash, out: out, at: r.Time})
		}
		return nil
	}
	return fmt.Errorf("unknown record type %q", r.Type)
}

// replayIdem keeps a key met in the log. Recovery is alone with the state;
// a follower is not.
func (l *Ledger) replayIdem(i *Idem, e *idemEntry) {
	if l.follower.Load() {
		l.idemMu.Lock()
		defer l.idemMu.Unlock()
	}
	l.storeIdem(i, e)
}

func randomID() string {
	var b [12]byte
	_, _ = rand.Read(b[:])
	var id [3 + 2*len(b)]byte // built in place, so the string is the only allocation
	copy(id[:], "tr_")
	hex.Encode(id[3:], b[:])
	return string(id[:])
}

func (l *Ledger) now() time.Time { return l.opts.Clock().UTC().Round(0) }

func (l *Ledger) registerMetrics() {
	m := l.opts.Metrics
	l.mCommitted = m.Counter("ledgerd_commands_total", `result="committed"`, "Commands executed by the writer.")
	l.mRejected = m.Counter("ledgerd_commands_total", `result="rejected"`, "Commands executed by the writer.")
	const refusedHelp = "Commands refused because the ledger held its configured maximum of something."
	l.refused = refusals{accounts: m.Counter("ledgerd_capacity_refusals_total", `cap="accounts"`, refusedHelp),
		open: m.Counter("ledgerd_capacity_refusals_total", `cap="open_transfers"`, refusedHelp),
		keys: m.Counter("ledgerd_capacity_refusals_total", `cap="idempotency_keys"`, refusedHelp)}
	l.mBatches = m.Counter("ledgerd_log_batches_total", "", "Group commits: batches written with one fsync.")
	l.mRecords = m.Counter("ledgerd_log_records_total", "", "Records written to the log.")
	l.mSnapOK = m.Counter("ledgerd_snapshots_total", `result="written"`, "Snapshots the ledger tried to write.")
	l.mSnapFailed = m.Counter("ledgerd_snapshots_total", `result="failed"`, "Snapshots the ledger tried to write.")
	l.mSegDropped = m.Counter("ledgerd_log_segments_dropped_total", "", "Log segments deleted because a snapshot holds their records.")
	if l.log != nil {
		m.Gauge("ledgerd_log_segments", "Log segments on disk, sealed and active.", func() float64 { return float64(l.log.Segments()) })
	}
	l.mPromotions = m.Counter("ledgerd_promotions_total", "", "Times this server was promoted from follower to leader.")
	m.Gauge("ledgerd_epoch", "Epoch of the newest record in the log: raised by one each time a follower is promoted.", func() float64 { return float64(l.Epoch()) })
	m.Gauge("ledgerd_fenced", "1 when a leader at a higher epoch has fenced this server, which then refuses every write.", func() float64 {
		if l.Fenced() {
			return 1
		}
		return 0
	})
	l.mCommit = m.Histogram("ledgerd_commit_duration_seconds", "", "Time to write and fsync one batch.")
	for st := range trace.NumStages {
		l.mStage[st] = m.Histogram("ledgerd_write_stage_seconds", `stage="`+st.String()+`"`,
			"Time one write spent in each stage of the writer: queue, apply, fsync and respond. Counted once per write, so a batch's apply and fsync count for each write in it.")
	}
	m.Gauge("ledgerd_journal_head", "Sequence number of the newest journal entry.", func() float64 { return float64(l.Head()) })
	m.Gauge("ledgerd_pending_transfers", "Open pending transfers.", func() float64 { return float64(l.Stats().OpenPending) })
	m.Gauge("ledgerd_balance_monitors", "Balance monitors.", func() float64 {
		l.mu.RLock()
		defer l.mu.RUnlock()
		return float64(len(l.st.monitors))
	})
	for i, b := range AgingBuckets {
		m.LabeledGauge("ledgerd_recon_open_breaks", `bucket="`+b.Label+`"`,
			"Open reconciliation breaks of saved runs, by days since the item's date.",
			func() float64 { return float64(l.openBreaksByBucket()[i]) })
	}
	m.Gauge("ledgerd_balance_alerts", "Sequence number of the newest balance alert.", func() float64 { return float64(l.AlertHead()) })
}

// Do validates and executes one command. With idem set, it follows Stripe's
// idempotency-key semantics: the first request with a key executes, and its
// result (success or error) is returned to every later request with the same
// key and the same request hash. A different request with the same key is
// rejected with CodeKeyReused. A request that arrives while the first is
// still executing waits for it, or gets CodeInProgress if ctx ends first.
func (l *Ledger) Do(ctx context.Context, cmd Command, idem *Idem) (Outcome, error) {
	if err := cmd.Validate(); err != nil {
		return Outcome{}, err
	}
	if idem == nil {
		return l.submit(ctx, &cmd, nil)
	}
	if err := idem.validate(); err != nil {
		return Outcome{}, err
	}
	id := idem.id()
	for {
		l.idemMu.Lock()
		if e, ok := l.idem[id]; ok && l.now().Before(e.at.Add(l.opts.IdempotencyTTL)) {
			l.idemMu.Unlock()
			if e.hash != idem.Hash {
				return Outcome{}, errf(CodeKeyReused, "this idempotency key was already used for a different request")
			}
			out := e.out
			out.Replayed = true
			if e.err != nil {
				return out, e.err
			}
			return out, nil
		}
		if f, ok := l.inflight[id]; ok {
			l.idemMu.Unlock()
			if f.hash != idem.Hash {
				return Outcome{}, errf(CodeKeyReused, "this idempotency key is in use by a different request")
			}
			select {
			case <-f.done:
				continue
			case <-ctx.Done():
				return Outcome{}, errf(CodeInProgress, "a request with this idempotency key is still in progress; retry later")
			}
		}
		if max := l.opts.MaxIdempotencyKeys; max > 0 && len(l.idem)+len(l.inflight) >= max {
			l.pruneIdemLocked()
			if len(l.idem)+len(l.inflight) >= max {
				l.idemMu.Unlock()
				l.refused.keys.Inc()
				return Outcome{}, errf(CodeResourceExhausted,
					"the ledger is keeping its maximum of %d idempotency keys; retry once older keys expire, or send the request without one", max)
			}
		}
		l.inflight[id] = &flight{hash: idem.Hash, done: make(chan struct{})}
		l.idemMu.Unlock()
		return l.submit(ctx, &cmd, idem)
	}
}

// ExpireDue releases every pending transfer whose timeout has passed and
// runs every scheduled transfer that is due, and returns how many
// reservations it released. The background sweep calls the same code.
func (l *Ledger) ExpireDue(ctx context.Context) (int, error) {
	out, err := l.submit(ctx, nil, nil)
	return out.Expired, err
}

// RunDue is ExpireDue that returns both counts: reservations released and
// scheduled transfers run.
func (l *Ledger) RunDue(ctx context.Context) (expired, executed int, err error) {
	out, err := l.submit(ctx, nil, nil)
	return out.Expired, out.Executed, err
}

// scheduleResult describes how a scheduled transfer's run ended, for
// errors.
func scheduleResult(e *Error) string {
	if e == nil {
		return "a transfer"
	}
	return "a refusal (" + string(e.Code) + ")"
}

func (l *Ledger) submit(ctx context.Context, cmd *Command, idem *Idem) (Outcome, error) {
	req := requests.Get().(*request)
	req.ctx, req.idem = ctx, idem
	req.enq = time.Now()
	req.sp = trace.FromContext(ctx)
	if cmd != nil {
		req.cmdv = *cmd
		req.cmd = &req.cmdv
	}
	if err := l.enqueue(req); err != nil {
		l.finishFlight(idem, nil)
		recycle(req)
		return Outcome{}, err
	}
	// From here the writer owns the request, including the idempotency
	// flight: it completes even if this caller stops waiting.
	select {
	case r := <-req.resp:
		enq, sp := req.enq, req.sp
		recycle(req)
		if !r.st.start.IsZero() {
			l.observeRespond(sp, enq, &r.st)
		}
		return r.out, r.err
	case <-ctx.Done():
		// The writer may still reply, so the request is left to the
		// garbage collector rather than reused.
		return Outcome{}, ctx.Err()
	}
}

// observeRespond ends a write's respond stage, the one stage only its
// caller can time, and records it in its histogram; the writer has
// recorded the others (observeBatch). The request's span, if it has one,
// gets all four.
func (l *Ledger) observeRespond(sp *trace.Span, enq time.Time, bt *batchTimes) {
	now := time.Now()
	d := now.Sub(bt.synced)
	if sp.Sampled() {
		l.mStage[trace.StageRespond].ObserveExemplar(d, metrics.Exemplar{TraceID: sp.TraceID, SpanID: sp.SpanID}, now)
	} else {
		l.mStage[trace.StageRespond].Observe(d)
	}
	if sp == nil {
		return
	}
	st := trace.Stages{Synced: bt.wrote}
	st.D[trace.StageQueue] = bt.start.Sub(enq)
	st.D[trace.StageApply] = bt.applied.Sub(bt.start)
	if bt.wrote {
		st.D[trace.StageFsync] = bt.synced.Sub(bt.applied)
	}
	st.D[trace.StageRespond] = d
	st.End = now
	sp.Write, sp.Wrote = st, true
}

// observeBatch records the queue, apply and fsync stages of every request
// in a batch the writer completed. Apply and fsync are the batch's, the
// same for every request in it, so each is one observation counted once
// per request; the first sampled request in the batch is their exemplar.
// The writer alone observes these, so their counters see no contention
// from the callers.
func (l *Ledger) observeBatch(batch []*request, bt *batchTimes) {
	var ex *trace.Span
	for _, req := range batch {
		d := bt.start.Sub(req.enq)
		if sp := req.sp; sp.Sampled() {
			l.mStage[trace.StageQueue].ObserveExemplar(d, metrics.Exemplar{TraceID: sp.TraceID, SpanID: sp.SpanID}, bt.synced)
			if ex == nil {
				ex = sp
			}
		} else {
			l.mStage[trace.StageQueue].Observe(d)
		}
	}
	n := uint64(len(batch))
	observe := func(st trace.Stage, d time.Duration) {
		if ex == nil {
			l.mStage[st].ObserveN(d, n)
			return
		}
		l.mStage[st].ObserveN(d, n-1)
		l.mStage[st].ObserveExemplar(d, metrics.Exemplar{TraceID: ex.TraceID, SpanID: ex.SpanID}, bt.synced)
	}
	observe(trace.StageApply, bt.applied.Sub(bt.start))
	if bt.wrote {
		observe(trace.StageFsync, bt.synced.Sub(bt.applied))
	}
}

func recycle(req *request) {
	*req = request{resp: req.resp}
	requests.Put(req)
}

func (l *Ledger) enqueue(req *request) error {
	l.closeMu.RLock()
	defer l.closeMu.RUnlock()
	if l.closed {
		return ErrClosed
	}
	if l.follower.Load() {
		return ErrReadOnly
	}
	if err := l.unavailable(); err != nil {
		return err
	}
	if l.Fenced() {
		return ErrFenced
	}
	select {
	case l.queue <- req:
		return nil
	case <-req.ctx.Done():
		return req.ctx.Err()
	}
}

// unavailable returns the error that stopped the writer, if any.
func (l *Ledger) unavailable() error {
	if p := l.fatal.Load(); p != nil {
		return &Error{Code: CodeUnavailable, Message: "the ledger stopped accepting writes after a storage error; restart to recover"}
	}
	return nil
}

// Err returns the storage error that stopped the writer, or nil.
func (l *Ledger) Err() error {
	if p := l.fatal.Load(); p != nil {
		return *p
	}
	return nil
}

func (l *Ledger) halt(err error) {
	if l.fatal.CompareAndSwap(nil, &err) {
		l.opts.Logger.Error("ledger stopped accepting writes", "error", err.Error())
	}
}

func (l *Ledger) storeIdem(i *Idem, e *idemEntry) {
	id := i.id()
	l.idem[id] = e
	l.idemFIFO = append(l.idemFIFO, idemAt{id: id, at: e.at})
}

// finishFlight records a result (when there is one) and wakes requests
// waiting on the same key.
func (l *Ledger) finishFlight(i *Idem, e *idemEntry) {
	if i == nil {
		return
	}
	l.idemMu.Lock()
	defer l.idemMu.Unlock()
	if e != nil {
		l.storeIdem(i, e)
	}
	id := i.id()
	if f, ok := l.inflight[id]; ok {
		delete(l.inflight, id)
		close(f.done)
	}
}

// pruneIdem forgets keys older than the retention window. Keys arrive in
// time order, so the oldest are at the front.
func (l *Ledger) pruneIdem() {
	l.idemMu.Lock()
	defer l.idemMu.Unlock()
	l.pruneIdemLocked()
}

// pruneIdemLocked is pruneIdem for a caller holding idemMu.
func (l *Ledger) pruneIdemLocked() {
	cutoff := l.now().Add(-l.opts.IdempotencyTTL)
	n := 0
	for n < len(l.idemFIFO) && !l.idemFIFO[n].at.After(cutoff) {
		q := l.idemFIFO[n]
		if e, ok := l.idem[q.id]; ok && e.at.Equal(q.at) {
			delete(l.idem, q.id)
		}
		n++
	}
	l.idemFIFO = append(l.idemFIFO[:0:0], l.idemFIFO[n:]...)
}

// run is the writer loop.
func (l *Ledger) run() {
	defer close(l.done)
	l.maybeSnapshot() // recovery may have replayed enough to be worth saving
	var tick <-chan time.Time
	if l.opts.SweepInterval > 0 {
		t := time.NewTicker(l.opts.SweepInterval)
		defer t.Stop()
		tick = t.C
	}
	for {
		select {
		case req := <-l.queue:
			l.process(l.drain(req))
			l.maybeSnapshot()
		case reply := <-l.snapReq:
			reply <- l.backupSnapshot()
		case <-tick:
			l.pruneIdem()
			if l.dueExpiries() || l.dueSchedules() {
				l.process(nil)
				l.maybeSnapshot()
			}
		case <-l.quit:
			// Close stopped new submissions; finish what was queued.
			for {
				select {
				case req := <-l.queue:
					l.process(l.drain(req))
				default:
					return
				}
			}
		}
	}
}

// drain collects every request already waiting, up to MaxBatch. This is the
// whole group-commit mechanism: while one batch is being fsynced, the next
// one queues up behind it.
func (l *Ledger) drain(first *request) []*request {
	batch := append(l.w.batch[:0], first)
	for len(batch) < l.opts.MaxBatch {
		select {
		case req := <-l.queue:
			batch = append(batch, req)
		default:
			l.w.batch = batch
			return batch
		}
	}
	l.w.batch = batch
	return batch
}

func (l *Ledger) dueExpiries() bool {
	h := l.st.expiries // only the writer touches the heap
	return len(h) > 0 && !h[0].at.After(l.now())
}

type result struct {
	out  Outcome
	err  error
	idem *idemEntry
}

// process applies a batch, makes it durable with one fsync, publishes it to
// readers and replies.
//
// Everything it needs only for the batch (the txn, results, log records and
// their bytes) is kept in l.w and reused by the next batch, so what a batch
// allocates is what it hands to the state, its callers or the log.
func (l *Ledger) process(batch []*request) {
	results := slices.Grow(l.w.results[:0], len(batch))[:len(batch)]
	l.w.results = results
	var bt batchTimes // set once the batch is synced; zero for a failed batch
	reply := func() {
		for i, req := range batch {
			l.finishFlight(req.idem, results[i].idem)
			req.resp <- response{out: results[i].out, err: results[i].err, st: bt}
			batch[i] = nil // the caller may now reuse the request
		}
		clear(results)
	}
	failAll := func(err error) {
		for i := range results {
			results[i] = result{err: err}
		}
		reply()
	}
	if err := l.unavailable(); err != nil {
		failAll(err)
		return
	}
	if l.Fenced() {
		failAll(ErrFenced)
		return
	}
	start := time.Now()
	now := l.now()
	t := l.w.txn
	if t == nil {
		t = newTxn(l.st, now)
		l.w.txn = t
	} else {
		t.reset(l.st, now)
	}
	t.caps = caps{accounts: l.opts.MaxAccounts, open: l.opts.MaxOpenTransfers, refused: &l.refused}
	enc := &l.w.enc
	enc.reset()
	recs := l.w.recs[:0]
	defer func() {
		clear(recs)
		l.w.recs = recs[:0]
	}()
	expired, err := t.sweep()
	if err != nil {
		l.halt(err)
		failAll(l.unavailable())
		return
	}
	for _, tr := range expired {
		if err := enc.add(record{Type: recExpire, Time: now, Seq: tr.Entries[len(tr.Entries)-1].Seq, ID: tr.ID}); err != nil {
			l.halt(fmt.Errorf("encoding a log record: %w", err))
			failAll(l.unavailable())
			return
		}
	}
	ran, err := t.runDue()
	if err != nil {
		l.halt(err)
		failAll(l.unavailable())
		return
	}
	for _, sc := range ran {
		rec := record{Type: recExecute, Time: now, Seq: sc.Seq, ID: sc.ID}
		if sc.Error != nil {
			rec.Err = &Error{Code: sc.Error.Code, Message: sc.Error.Message}
		}
		if err := enc.add(rec); err != nil {
			l.halt(fmt.Errorf("encoding a log record: %w", err))
			failAll(l.unavailable())
			return
		}
	}
	committed, rejected := 0, 0
	for i, req := range batch {
		if req.cmd == nil {
			results[i].out = Outcome{Expired: len(expired), Executed: len(ran)}
			continue
		}
		if err := req.ctx.Err(); err != nil {
			results[i].err = err // never executed; a retry runs it fresh
			continue
		}
		var id string
		var ids []string
		switch {
		case req.cmd.CreateTransfer != nil || req.cmd.Reverse != nil || req.cmd.ScheduleTransfer != nil:
			id = l.opts.NewID()
		case req.cmd.CreateBatch != nil:
			ids = make([]string, len(req.cmd.CreateBatch.Transfers))
			for j := range ids {
				ids[j] = l.opts.NewID()
			}
		}
		before := t.nextSeq()
		out, aerr := t.exec(req.cmd, id, ids)
		rec := record{Time: now, Idem: toIdemField(req.idem)}
		if aerr != nil {
			rejected++
			results[i].err = aerr
			if req.idem == nil || aerr.Code == CodeResourceExhausted {
				// A refusal at a cap is not the command's result: it
				// ran out of room, not into a rule, so it is neither
				// logged nor kept for the key, and a retry runs fresh.
				continue
			}
			rec.Type, rec.Err = recReject, aerr
		} else {
			committed++
			results[i].out = out
			rec.Type, rec.Cmd, rec.ID, rec.IDs = recCmd, req.cmd, id, ids
			if t.nextSeq() != before {
				rec.Seq = t.nextSeq() - 1
			}
		}
		if req.idem != nil {
			results[i].idem = &idemEntry{hash: req.idem.Hash, out: out, err: aerr, at: now}
		}
		if err := enc.add(rec); err != nil {
			l.halt(fmt.Errorf("encoding a log record: %w", err))
			failAll(l.unavailable())
			return
		}
	}
	recs = enc.records(recs)
	applied := time.Now()
	synced, wrote := applied, false
	if len(recs) > 0 && l.log != nil {
		l.appendMu.Lock()
		if l.Fenced() {
			// Fenced while the batch ran: none of it reaches the log.
			l.appendMu.Unlock()
			failAll(ErrFenced)
			return
		}
		err := l.log.Append(recs...)
		l.appendMu.Unlock()
		if err != nil {
			l.halt(err)
			failAll(l.unavailable())
			return
		}
		synced, wrote = time.Now(), true
		l.mCommit.Observe(synced.Sub(applied))
		l.mBatches.Inc()
		l.mRecords.Add(uint64(len(recs)))
		l.sinceSnap += len(recs)
	}
	hooks := t.hooks != nil
	l.mu.Lock()
	t.commit()
	l.mu.Unlock()
	if len(recs) > 0 {
		if l.log != nil {
			l.setPosition(l.log.NextIndex() - 1)
		} else {
			l.setPosition(l.pos.Load() + uint64(len(recs)))
		}
	}
	if len(t.entries) > 0 {
		l.wakeEntryWaiters()
	}
	if hooks {
		l.wakeWebhookWaiters()
	}
	l.mCommitted.Add(uint64(committed))
	l.mRejected.Add(uint64(rejected))
	bt = batchTimes{start: start, applied: applied, synced: synced, wrote: wrote}
	if len(batch) > 0 {
		l.observeBatch(batch, &bt)
	}
	reply()
}

// Close stops accepting commands, finishes the queued ones and closes the log.
func (l *Ledger) Close() error {
	l.closeMu.Lock()
	if l.closed {
		l.closeMu.Unlock()
		return nil
	}
	l.closed = true
	l.closeMu.Unlock()
	close(l.quit)
	<-l.done
	l.followMu.Lock() // wait for records being applied
	defer l.followMu.Unlock()
	<-l.snapIdle // wait for a snapshot still being written
	if l.log == nil {
		return nil
	}
	if l.follower.Load() {
		// Its log must stay the leader's: it snapshots only where the
		// leader did.
		return l.log.Close()
	}
	// A clean shutdown leaves a snapshot of everything, so the next start
	// replays nothing.
	if l.opts.SnapshotEvery >= 0 && l.sinceSnap > 0 {
		if s := l.markSnapshot(); s != nil {
			l.saveSnapshot(s)
		}
	}
	return l.log.Close()
}

// maybeSnapshot starts a snapshot once enough records have been written
// since the last one and no other snapshot is being written. The writer
// calls it between batches, when the committed state is exactly what the log
// holds.
func (l *Ledger) maybeSnapshot() {
	if l.log == nil || l.opts.SnapshotEvery < 0 || l.sinceSnap < l.opts.SnapshotEvery {
		return
	}
	select {
	case <-l.snapIdle:
	default:
		return // the previous one is still being written; try after the next batch
	}
	s := l.markSnapshot()
	if s == nil {
		l.snapIdle <- struct{}{}
		return
	}
	go func() {
		l.saveSnapshot(s)
		l.snapIdle <- struct{}{}
	}()
}

// markSnapshot appends the snapshot's log record and copies the state as of
// that record. It returns nil if the log is unavailable.
func (l *Ledger) markSnapshot() *snapshot {
	if l.unavailable() != nil {
		return nil
	}
	now := l.now()
	num := l.lastSnap + 1
	l.appendMu.Lock()
	if l.Fenced() {
		l.appendMu.Unlock()
		return nil
	}
	p, _ := encodeRecord(record{Type: recSnapshot, Time: now, Seq: l.st.head(), Snap: num, Epoch: l.epoch.Load()})
	index := l.log.NextIndex() // the writer is the only appender
	err := l.log.Append(p)
	l.appendMu.Unlock()
	if err != nil {
		l.halt(err)
		return nil
	}
	l.lastSnap, l.sinceSnap = num, 0
	l.noteSnapIndex(num, index)
	l.setPosition(index)
	s := l.capture(num, now)
	s.chain, s.chained = l.log.Head(), true // the snapshot record just appended
	return s
}

// saveSnapshot writes s to disk. Failure is not fatal: the log still holds
// everything, so the next start only replays more of it.
func (l *Ledger) saveSnapshot(s *snapshot) {
	start := time.Now()
	size, err := writeSnapshot(l.opts.FS, l.opts.Dir, s)
	if err != nil {
		l.mSnapFailed.Inc()
		l.opts.Logger.Warn("writing a snapshot failed; recovery will replay more of the log", "snapshot", s.num, "error", err.Error())
		return
	}
	l.mSnapOK.Inc()
	l.opts.Logger.Info("snapshot written", "snapshot", s.num, "head", s.head, "bytes", size,
		"duration_ms", time.Since(start).Milliseconds())
	l.dropSegments()
}
