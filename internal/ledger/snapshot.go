package ledger

// Snapshots make restarts fast. A snapshot is the whole committed state at
// one point in the log: accounts with their totals and versions, every
// transfer, the journal, and the idempotency keys still being kept. Open
// loads the newest valid snapshot and replays only the log records written
// after it, instead of re-running every command ever accepted.
//
// The log says where each snapshot belongs. When the writer decides to take
// one, it first appends a "snapshot" record carrying the snapshot's number
// and the journal head, fsynced like any other record, then copies the state
// as of that record and writes the copy in the background. Recovery skips the
// log up to the matching record and replays from there. A snapshot whose
// record is missing from the log is never trusted.
//
// A snapshot file is written to a temporary name, fsynced, renamed into place
// and the directory fsynced, so a crash leaves either the complete file or no
// file. The format is binary:
//
//	"LDGSNAP1"
//	frame*                        each: uint32 length, uint32 crc32c, payload (big endian)
//
// Frame payloads hold a sequence of items, each a tag byte and its fields
// (unsigned and signed varints, length-prefixed strings). Items never span
// frames. The first item is the header (format version, snapshot number,
// journal head, time, and the number of accounts, transfers, entries and keys
// that follow, then the number of webhook endpoints and the newest webhook
// version, then the number of balance monitors and balance alerts, then the
// number of saved reconciliation runs); then come the accounts, transfers,
// entries, keys, webhook endpoints, monitors, alerts and reconciliation
// runs, each run followed by its matches and breaks, and last a footer with
// the number of frames before it.
// Anything else, including bytes after the footer, makes the file invalid.

import (
	"bufio"
	"container/heap"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/laiwf94/ledgerd/internal/wal"

	"github.com/laiwf94/ledgerd/internal/money"
)

const (
	snapMagic = "LDGSNAP1"
	// snapVersion is the format written. Version 1, which lacks account
	// status, and version 2, which lacks limit changes, are still read:
	// every account in them is open with the limits it was created with.
	// Version 3 lacks batch results, which no ledger could hold when it was
	// written, and version 4 lacks balancing records for the same reason.
	// Version 6 adds hold increases and extensions: entries carry the new
	// timeout of an extend_pending entry, which has no lines. Older
	// versions may hold neither kind. Version 7 adds multi-currency
	// transfers: an account's exchange flag, a currency on each posting
	// and line, and the rate on transfers and their creating entries.
	// Older versions hold single-currency transfers only. Version 8 adds
	// webhook endpoints, with their positions and dead letters, and the
	// endpoint a keyed webhook command returned. Older versions hold none.
	// Version 9 adds balance monitors and the balance alerts raised so far,
	// and the monitor a keyed monitor command returned. Version 10 adds a
	// webhook endpoint's alert subscription; older endpoints have none.
	// Version 11 adds saved reconciliation runs, with their matches,
	// breaks and match statuses, and the run a keyed reconciliation
	// command returned. Older versions hold none. Version 12 adds a run's
	// tolerances for near-matches; older runs have none and so no
	// near-matches. Version 13 adds the hash of the snapshot's log record
	// line, the head of the log's hash chain at the snapshot, which
	// recovery and verify compare with the log; older files carry none and
	// are not compared. Version 14 lists transfers in the order of the
	// entries that created them instead of by ID, so writing one sorts
	// nothing and loading one reads the journal in order; readers never
	// relied on the order, so the items are the same. Version 15 adds the
	// chart of accounts: an account's type, code and parent, and the
	// roll-up of each account in a tree. Older accounts have none. Version
	// 16 adds accounting periods: the closes, the dates of entries and
	// transfers that are not the defaults, and the close a keyed
	// close_period command returned. Older ledgers have neither. Version
	// 17 adds scheduled transfers, each as the JSON of its current
	// version, and the schedule a keyed schedule command returned. Older
	// ledgers have none. Version 18 keeps, in the account a keyed command
	// returned, its count of children and its roll-up, which older files
	// dropped, so a retry after a restart answered without them.
	snapVersion    = 18
	snapPrefix     = "snapshot-"
	snapSuffix     = ".snap"
	snapTmpSuffix  = ".tmp"
	snapFrameSize  = 64 << 10 // target payload per frame
	snapMaxFrame   = 4 << 20  // largest frame a reader accepts
	snapKeep       = 2        // snapshots kept on disk; older ones are removed
	snapItemHeader = 'H'
	snapItemAcct   = 'A'
	snapItemXfer   = 'T'
	snapItemEntry  = 'E'
	snapItemIdem   = 'I'
	snapItemBatch  = 'B' // one transfer of a batch result; follows its key
	snapItemHook   = 'W'
	snapItemMonDef = 'D'
	snapItemMon    = 'M'
	snapItemAlert  = 'L'
	snapItemRecon  = 'R' // a reconciliation run; its matches and breaks follow
	snapItemMatch  = 'Q'
	snapItemBreak  = 'K'
	snapItemPeriod = 'P'
	snapItemSched  = 'S'
	snapItemFooter = 'Z'
)

var snapCRC = crc32.MakeTable(crc32.Castagnoli)

// snapWriteVersion is the format writeSnapshot produces. Tests set it to 1 to
// prove older files still load.
var snapWriteVersion uint64 = snapVersion

// errSnapshot marks a snapshot file that cannot be used.
var errSnapshot = errors.New("invalid snapshot")

// snapAccount is an account's definition and running totals. Its history rows
// are not stored: they are rebuilt from the journal.
type snapAccount struct {
	Account
	bal     Balance
	version uint64
	life    []statusChange
	limits  []limitChange
	inTree  bool
	roll    Balance
}

type snapIdem struct {
	id string
	e  idemEntry
}

// snapshot is a copy of the committed state as of one log record.
type snapshot struct {
	num      uint64
	head     uint64
	time     time.Time
	accounts []snapAccount
	xfers    snapXfers  // the transfers as of head; see xfers.go
	entries  journal    // a prefix of the journal, which is append-only
	idem     []snapIdem // in the order they were stored
	hooks    []*Webhook // committed endpoints are immutable, so these are shared
	hookGen  uint64
	monitors []monState           // copies: commit changes monitors in place
	alerts   []alertRec           // a prefix of the alert list, which is append-only
	recons   []*reconRun          // a copy: reviews replace runs in place; runs themselves never change
	periods  []Period             // a prefix of the closes, which are append-only
	scheds   []*ScheduledTransfer // a copy: changes replace elements; versions themselves never change
	// chain is the hash of the snapshot's log record line, when chained is
	// set: the head of the log's hash chain as of the snapshot.
	chain   wal.Hash
	chained bool
}

func snapName(num uint64) string { return fmt.Sprintf("%s%020d%s", snapPrefix, num, snapSuffix) }

// capture copies the state the writer has committed. Only the writer (or
// Close, after the writer has stopped) may call it. The copy costs one pass
// over accounts, transfers and keys; journal entries are shared. Expired
// idempotency keys are not copied.
func (l *Ledger) capture(num uint64, now time.Time) *snapshot {
	st := l.st
	s := &snapshot{num: num, head: st.head(), time: now,
		accounts: make([]snapAccount, 0, len(st.accounts)),
		xfers:    st.captureTransfers(),
		entries:  st.journal()}
	for _, a := range st.accounts {
		s.accounts = append(s.accounts, snapAccount{Account: a.Account, bal: a.bal, version: a.version, life: a.life, limits: a.limits,
			inTree: a.inTree(), roll: a.roll})
	}
	s.hookGen = st.hookGen
	for _, h := range st.hooks {
		s.hooks = append(s.hooks, h)
	}
	s.monitors = make([]monState, 0, len(st.monitors))
	for _, m := range st.monitors {
		s.monitors = append(s.monitors, *m)
	}
	s.alerts = st.alerts[:len(st.alerts):len(st.alerts)]
	s.recons = slices.Clone(st.recons)
	s.periods = st.periods[:len(st.periods):len(st.periods)]
	s.scheds = slices.Clone(st.scheds)
	// Keys past their retention are left out: once the segments before the
	// snapshot are dropped, nothing on disk holds them any more.
	cutoff := now.Add(-l.opts.IdempotencyTTL)
	l.idemMu.Lock()
	s.idem = make([]snapIdem, 0, len(l.idem))
	for _, q := range l.idemFIFO {
		if !q.at.After(cutoff) {
			continue
		}
		if e, ok := l.idem[q.id]; ok && e.at.Equal(q.at) {
			s.idem = append(s.idem, snapIdem{id: q.id, e: *e})
		}
	}
	l.idemMu.Unlock()
	return s
}

// writeSnapshot stores s in dir and removes snapshots older than the newest
// snapKeep. It returns the size of the file.
func writeSnapshot(fsys wal.FS, dir string, s *snapshot) (int64, error) {
	sort.Slice(s.accounts, func(i, j int) bool { return s.accounts[i].ID < s.accounts[j].ID })
	s.xfers.sort(snapWriteVersion)
	sort.Slice(s.hooks, func(i, j int) bool { return s.hooks[i].ID < s.hooks[j].ID })
	sort.Slice(s.monitors, func(i, j int) bool { return s.monitors[i].def.id < s.monitors[j].def.id })
	final := filepath.Join(dir, snapName(s.num))
	tmp := final + snapTmpSuffix
	f, err := fsys.OpenFile(tmp, os.O_RDWR|os.O_CREATE|os.O_TRUNC, 0o600)
	if err != nil {
		return 0, err
	}
	fail := func(err error) (int64, error) {
		f.Close()
		fsys.Remove(tmp)
		return 0, err
	}
	w := &snapWriter{ver: snapWriteVersion, w: bufio.NewWriterSize(f, 1<<20)}
	if _, err := w.w.WriteString(snapMagic); err != nil {
		return fail(err)
	}
	w.size = int64(len(snapMagic))
	if err := w.encode(s); err != nil {
		return fail(err)
	}
	if err := f.Sync(); err != nil {
		return fail(err)
	}
	if err := f.Close(); err != nil {
		fsys.Remove(tmp)
		return 0, err
	}
	if err := fsys.Rename(tmp, final); err != nil {
		fsys.Remove(tmp)
		return 0, err
	}
	if err := fsys.SyncDir(dir); err != nil {
		return 0, err
	}
	nums, err := listSnapshots(fsys, dir)
	if err != nil {
		return w.size, err
	}
	for _, n := range nums {
		if n < s.num && countNewer(nums, n) >= snapKeep {
			if err := fsys.Remove(filepath.Join(dir, snapName(n))); err != nil {
				return w.size, err
			}
		}
	}
	return w.size, nil
}

func countNewer(nums []uint64, n uint64) int {
	c := 0
	for _, m := range nums {
		if m > n {
			c++
		}
	}
	return c
}

// listSnapshots returns the numbers of the snapshot files in dir, newest
// first, and removes leftover temporary files.
func listSnapshots(fsys wal.FS, dir string) ([]uint64, error) {
	nums, tmps, err := scanSnapshots(fsys, dir)
	for _, name := range tmps {
		fsys.Remove(filepath.Join(dir, name)) // an interrupted write; never renamed, so never used
	}
	return nums, err
}

// scanSnapshots returns the numbers of the snapshot files in dir, newest
// first, and the names of temporary files left by interrupted writes. It
// changes nothing.
func scanSnapshots(fsys wal.FS, dir string) (nums []uint64, tmps []string, err error) {
	ents, err := fsys.ReadDir(dir)
	if err != nil {
		return nil, nil, err
	}
	for _, e := range ents {
		name := e.Name()
		if !strings.HasPrefix(name, snapPrefix) {
			continue
		}
		if strings.HasSuffix(name, snapSuffix+snapTmpSuffix) {
			tmps = append(tmps, name)
			continue
		}
		digits, ok := strings.CutSuffix(strings.TrimPrefix(name, snapPrefix), snapSuffix)
		if !ok || len(digits) != 20 {
			continue
		}
		n, err := strconv.ParseUint(digits, 10, 64)
		if err != nil {
			continue
		}
		nums = append(nums, n)
	}
	sort.Slice(nums, func(i, j int) bool { return nums[i] > nums[j] })
	return nums, tmps, nil
}

// snapWriter frames items as they are encoded.
type snapWriter struct {
	ver    uint64 // format version to write
	w      *bufio.Writer
	buf    []byte
	frames uint64
	size   int64
	err    error
}

func (w *snapWriter) flush() {
	if w.err != nil || len(w.buf) == 0 {
		return
	}
	var hdr [8]byte
	binary.BigEndian.PutUint32(hdr[:4], uint32(len(w.buf)))
	binary.BigEndian.PutUint32(hdr[4:], crc32.Checksum(w.buf, snapCRC))
	if _, err := w.w.Write(hdr[:]); err != nil {
		w.err = err
		return
	}
	if _, err := w.w.Write(w.buf); err != nil {
		w.err = err
		return
	}
	w.size += int64(len(hdr) + len(w.buf))
	w.frames++
	w.buf = w.buf[:0]
}

// item ends an item, starting a new frame once the current one is full.
func (w *snapWriter) item() {
	if len(w.buf) >= snapFrameSize {
		w.flush()
	}
}

func (w *snapWriter) u(v uint64)   { w.buf = binary.AppendUvarint(w.buf, v) }
func (w *snapWriter) i(v int64)    { w.buf = binary.AppendVarint(w.buf, v) }
func (w *snapWriter) tag(t byte)   { w.buf = append(w.buf, t) }
func (w *snapWriter) str(s string) { w.u(uint64(len(s))); w.buf = append(w.buf, s...) }
func (w *snapWriter) flag(b bool)  { w.buf = append(w.buf, boolByte(b)) }
func (w *snapWriter) when(t time.Time) {
	if t.IsZero() {
		w.flag(false)
		return
	}
	w.flag(true)
	w.i(t.Unix())
	w.u(uint64(t.Nanosecond()))
}

// limit writes a limit amount, -1 for none.
func (w *snapWriter) limit(p *int64) {
	if p == nil {
		w.i(noLimit)
	} else {
		w.i(*p)
	}
}

func boolByte(b bool) byte {
	if b {
		return 1
	}
	return 0
}

func (w *snapWriter) meta(m map[string]string) {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	w.u(uint64(len(keys)))
	for _, k := range keys {
		w.str(k)
		w.str(m[k])
	}
}

func (w *snapWriter) balance(b Balance) {
	w.i(b.DebitsPosted)
	w.i(b.CreditsPosted)
	w.i(b.DebitsPending)
	w.i(b.CreditsPending)
}

func (w *snapWriter) account(a *Account) {
	w.str(a.ID)
	w.str(a.Currency)
	w.i(int64(a.Exponent))
	w.str(string(a.NormalBalance))
	w.flag(a.NonNegative)
	w.flag(a.NonPositive)
	if w.ver >= 7 {
		w.flag(a.Exchange)
	}
	if w.ver >= 15 {
		w.str(string(a.Type))
		w.str(a.Code)
		w.str(a.Parent)
	}
	w.meta(a.Metadata)
	w.when(a.CreatedAt)
}

func (w *snapWriter) transfer(t *Transfer) {
	w.str(t.ID)
	w.str(string(t.State))
	w.str(t.Currency)
	w.u(uint64(len(t.Postings)))
	for _, p := range t.Postings {
		w.str(p.Account)
		w.str(string(p.Direction))
		w.i(p.Amount)
		w.i(p.Posted)
		w.i(p.Reversed)
		if w.ver >= 7 {
			w.str(p.Currency)
		}
	}
	w.str(t.Reference)
	w.meta(t.Metadata)
	w.when(t.CreatedAt)
	w.when(t.ExpiresAt)
	w.str(t.Reverses)
	w.u(uint64(len(t.Reversals)))
	for _, r := range t.Reversals {
		w.str(r)
	}
	w.u(uint64(len(t.Entries)))
	for _, e := range t.Entries {
		w.u(e.Seq)
		w.str(string(e.Kind))
	}
	if w.ver >= 5 {
		w.balancing(t.Balancing)
	}
	if w.ver >= 7 {
		w.fx(t.FX)
	}
	if w.ver >= 16 {
		w.dates(t.Dates)
	}
}

// dates writes an entry's or transfer's dates: a flag, then the effective
// time, the value date and the date it was adjusted from.
func (w *snapWriter) dates(d *Dates) {
	w.flag(d != nil)
	if d == nil {
		return
	}
	w.when(d.EffectiveAt)
	w.str(d.ValueDate)
	w.str(d.AdjustedFrom)
}

// hook writes a webhook endpoint: its definition, version and position,
// then its dead letters.
func (w *snapWriter) hook(h *Webhook) {
	w.str(h.ID)
	w.str(h.URL)
	w.str(h.Secret)
	w.str(h.Account)
	w.u(uint64(len(h.Kinds)))
	for _, k := range h.Kinds {
		w.str(string(k))
	}
	w.str(h.Currency)
	if w.ver >= 10 {
		w.str(string(h.Alerts))
		w.str(h.AlertMonitor)
		w.str(h.AlertAccount)
	}
	w.u(uint64(h.MaxBatch))
	w.when(h.CreatedAt)
	w.u(h.Version)
	w.u(h.Cursor)
	w.u(h.NextDeadLetter)
	w.u(uint64(len(h.DeadLetters)))
	for _, d := range h.DeadLetters {
		w.u(d.ID)
		w.u(d.AfterSeq)
		w.u(d.ThroughSeq)
		w.u(uint64(d.Entries))
		w.u(uint64(d.Attempts))
		w.str(d.Error)
		w.when(d.FailedAt)
		w.flag(d.Replaying)
	}
}

// monitorDefs numbers the monitor definitions the snapshot refers to:
// the live monitors' in ID order, then those of deleted monitors in the
// order their first alert appears.
func monitorDefs(s *snapshot) ([]*monitorDef, map[*monitorDef]uint64) {
	var defs []*monitorDef
	index := map[*monitorDef]uint64{}
	add := func(d *monitorDef) {
		if _, ok := index[d]; !ok {
			index[d] = uint64(len(defs))
			defs = append(defs, d)
		}
	}
	for i := range s.monitors {
		add(s.monitors[i].def)
	}
	for i := range s.alerts {
		add(s.alerts[i].def)
	}
	return defs, index
}

func (w *snapWriter) monitorDef(d *monitorDef) {
	w.str(d.id)
	w.str(d.account)
	w.condition(d.cond)
	w.str(d.desc)
	w.when(d.created)
	w.u(d.from)
}

// monitorState writes what changes about a monitor.
func (w *snapWriter) monitorState(met bool, last, count uint64) {
	w.flag(met)
	w.u(last)
	w.u(count)
}

func (w *snapWriter) condition(c Condition) {
	w.str(string(c.Field))
	w.str(string(c.Operator))
	w.i(c.Value)
}

// recon writes a reconciliation run as items: the run, then each match
// with its status, then each break.
func (w *snapWriter) recon(r *reconRun) {
	d := r.def
	sp := &d.spec
	w.tag(snapItemRecon)
	w.str(sp.ID)
	w.str(sp.Account)
	w.str(d.currency)
	w.str(sp.From)
	w.str(sp.To)
	w.u(uint64(sp.WindowDays))
	if w.ver >= 12 {
		w.i(sp.Tolerance)
		w.i(sp.ToleranceBP)
	}
	w.u(sp.AsOfSeq)
	w.when(d.created)
	w.u(uint64(len(sp.Matches)))
	w.u(uint64(len(sp.Breaks)))
	w.flag(r.status != nil)
	w.item()
	for i := range sp.Matches {
		m := &sp.Matches[i]
		w.tag(snapItemMatch)
		w.reconLine(&m.Line)
		w.u(uint64(len(m.Postings)))
		for k := range m.Postings {
			w.reconPosting(&m.Postings[k])
		}
		w.str(string(m.By))
		if r.status != nil {
			st := r.status[i]
			w.str(string(st.status))
			w.when(st.at)
			w.str(st.note)
		}
		w.item()
	}
	for i := range sp.Breaks {
		b := &sp.Breaks[i]
		w.tag(snapItemBreak)
		w.str(string(b.Kind))
		w.flag(b.Line != nil)
		if b.Line != nil {
			w.reconLine(b.Line)
		}
		w.flag(b.Posting != nil)
		if b.Posting != nil {
			w.reconPosting(b.Posting)
		}
		w.item()
	}
}

func (w *snapWriter) reconLine(ln *ReconLine) {
	w.u(uint64(ln.Row))
	w.str(ln.ExternalID)
	w.str(ln.Date)
	w.i(ln.Amount)
	w.str(ln.Reference)
}

func (w *snapWriter) reconPosting(p *ReconPosting) {
	w.u(p.Seq)
	w.str(p.TransferID)
	w.str(p.Date)
	w.i(p.Amount)
}

// fx writes a rate: a flag, then base, quote, rate, source and quote time.
func (w *snapWriter) fx(f *FX) {
	w.flag(f != nil)
	if f == nil {
		return
	}
	w.str(f.Base)
	w.str(f.Quote)
	w.str(f.Rate)
	w.str(f.Source)
	w.when(f.QuotedAt)
}

// balancing writes a transfer's balancing record: one byte with bit 0 for
// balance_debit and bit 1 for balance_credit, 0 for none, then the requested
// and resulting amounts.
func (w *snapWriter) balancing(b *Balancing) {
	if b == nil {
		w.tag(0)
		return
	}
	var bits byte
	if b.Debit {
		bits |= 1
	}
	if b.Credit {
		bits |= 2
	}
	w.tag(bits)
	w.i(b.Requested)
	w.i(b.Amount)
}

// period writes a close.
func (w *snapWriter) period(p *Period) {
	w.str(p.Through)
	w.str(p.Reason)
	w.when(p.ClosedAt)
	w.u(p.Seq)
}

func (w *snapWriter) encode(s *snapshot) error {
	w.tag(snapItemHeader)
	w.u(w.ver)
	w.u(s.num)
	w.u(s.head)
	w.when(s.time)
	w.u(uint64(len(s.accounts)))
	w.u(uint64(s.xfers.len()))
	w.u(s.entries.head())
	w.u(uint64(len(s.idem)))
	if w.ver >= 8 {
		w.u(uint64(len(s.hooks)))
		w.u(s.hookGen)
	}
	var defs []*monitorDef
	var defIndex map[*monitorDef]uint64
	if w.ver >= 9 {
		defs, defIndex = monitorDefs(s)
		w.u(uint64(len(defs)))
		w.u(uint64(len(s.monitors)))
		w.u(uint64(len(s.alerts)))
	}
	if w.ver >= 11 {
		w.u(uint64(len(s.recons)))
	}
	if w.ver >= 13 {
		w.flag(s.chained)
		if s.chained {
			w.buf = append(w.buf, s.chain[:]...)
		}
	}
	if w.ver >= 16 {
		w.u(uint64(len(s.periods)))
	}
	if w.ver >= 17 {
		w.u(uint64(len(s.scheds)))
	}
	w.item()
	if w.ver >= 16 {
		for i := range s.periods {
			w.tag(snapItemPeriod)
			w.period(&s.periods[i])
			w.item()
		}
	}
	if w.ver >= 17 {
		for _, sc := range s.scheds {
			w.tag(snapItemSched)
			w.str(encodeSchedule(sc))
			w.item()
		}
	}
	for i := range s.accounts {
		a := &s.accounts[i]
		w.tag(snapItemAcct)
		w.account(&a.Account)
		w.balance(a.bal)
		w.u(a.version)
		if w.ver >= 2 {
			w.u(uint64(len(a.life)))
			for _, c := range a.life {
				w.u(c.seq)
				w.when(c.at)
				w.str(string(c.status))
				w.str(c.reason)
			}
		}
		if w.ver >= 3 {
			w.u(uint64(len(a.limits)))
			for _, c := range a.limits {
				w.u(c.seq)
				w.when(c.at)
				w.str(string(c.kind))
				w.i(c.amount)
				w.str(c.reason)
			}
		}
		if w.ver >= 15 {
			w.flag(a.inTree)
			if a.inTree {
				w.balance(a.roll)
			}
		}
		w.item()
	}
	var box plainBox
	for _, k := range s.xfers.seqs {
		w.tag(snapItemXfer)
		w.transfer(s.xfers.at(k, &box))
		w.item()
	}
	var ent Entry
	var lineBuf []Line
	for seq := uint64(1); seq <= s.entries.head(); seq++ {
		lineBuf = s.entries.read(seq, &ent, lineBuf)
		e := &ent
		w.tag(snapItemEntry)
		w.u(e.Seq)
		w.when(e.Time)
		w.str(string(e.Kind))
		w.str(e.TransferID)
		w.str(e.Currency)
		w.u(uint64(len(e.Lines)))
		for _, ln := range e.Lines {
			w.str(ln.Account)
			w.str(string(ln.Direction))
			w.i(ln.Posted)
			w.i(ln.Pending)
			if w.ver >= 7 {
				w.str(ln.Currency)
			}
		}
		if w.ver >= 6 {
			w.when(e.ExpiresAt)
		}
		if w.ver >= 7 {
			w.fx(e.FX)
		}
		if w.ver >= 16 {
			w.dates(e.Dates)
		}
		w.item()
	}
	for _, q := range s.idem {
		w.tag(snapItemIdem)
		w.str(q.id)
		w.buf = append(w.buf, q.e.hash[:]...)
		w.when(q.e.at)
		var flags byte
		if q.e.err != nil {
			flags |= 1
		}
		if q.e.out.Account != nil {
			flags |= 2
		}
		if q.e.out.Transfer != nil {
			flags |= 4
		}
		if w.ver >= 4 && q.e.out.Transfers != nil {
			flags |= 8
		}
		if w.ver >= 4 && q.e.err != nil && q.e.err.Item != nil {
			flags |= 16
		}
		if w.ver >= 8 && q.e.out.Webhook != nil {
			flags |= 32
		}
		if w.ver >= 9 && q.e.out.Monitor != nil {
			flags |= 64
		}
		if w.ver >= 11 && q.e.out.Recon != nil {
			flags |= 128
		}
		w.buf = append(w.buf, flags)
		if w.ver >= 16 {
			var more byte
			if q.e.out.Period != nil {
				more |= 1
			}
			if w.ver >= 17 && q.e.out.Schedule != nil {
				more |= 2
			}
			w.buf = append(w.buf, more)
		}
		if q.e.err != nil {
			w.str(string(q.e.err.Code))
			w.str(q.e.err.Message)
			if flags&16 != 0 {
				w.u(uint64(*q.e.err.Item))
			}
		}
		if a := q.e.out.Account; a != nil {
			w.account(&a.Account)
			w.u(a.Version)
			w.balance(a.Balance.Balance)
			w.u(a.AsOfSeq)
			if w.ver >= 2 {
				w.str(string(a.Status))
				w.str(a.StatusReason)
				w.when(a.StatusChangedAt)
			}
			if w.ver >= 3 {
				w.limit(a.Limits.Overdraft)
				w.limit(a.Limits.Credit)
				w.u(a.Limits.EffectiveSeq)
			}
			if w.ver >= 18 {
				w.u(uint64(a.Children))
				if a.Children > 0 {
					w.balance(a.Rollup.Balance)
				}
			}
		}
		if t := q.e.out.Transfer; t != nil {
			w.transfer(t)
		}
		w.i(int64(q.e.out.Expired))
		if flags&8 != 0 {
			w.u(uint64(len(q.e.out.Transfers)))
		}
		if flags&32 != 0 {
			w.hook(q.e.out.Webhook)
		}
		if m := q.e.out.Monitor; flags&64 != 0 {
			w.monitorDef(&monitorDef{id: m.ID, account: m.Account, cond: m.Condition, desc: m.Description, created: m.CreatedAt, from: m.FromSeq})
			w.monitorState(m.Met, m.LastAlert, m.Alerts)
		}
		if o := q.e.out.Recon; flags&128 != 0 {
			w.str(o.Run)
			w.u(o.Number)
			w.u(uint64(o.Changed))
		}
		if p := q.e.out.Period; w.ver >= 16 && p != nil {
			w.period(p)
		}
		if sc := q.e.out.Schedule; w.ver >= 17 && sc != nil {
			w.str(encodeSchedule(sc))
		}
		w.item()
		// A batch result can hold thousands of transfers, more than one
		// frame takes, so each is an item of its own.
		if flags&8 != 0 {
			for _, t := range q.e.out.Transfers {
				w.tag(snapItemBatch)
				w.transfer(t)
				w.item()
			}
		}
	}
	if w.ver >= 8 {
		for _, h := range s.hooks {
			w.tag(snapItemHook)
			w.hook(h)
			w.item()
		}
	}
	if w.ver >= 9 {
		for _, d := range defs {
			w.tag(snapItemMonDef)
			w.monitorDef(d)
			w.item()
		}
		for _, m := range s.monitors {
			w.tag(snapItemMon)
			w.u(defIndex[m.def])
			w.monitorState(m.met, m.last, m.count)
			w.item()
		}
		for i := range s.alerts {
			a := &s.alerts[i]
			w.tag(snapItemAlert)
			w.u(defIndex[a.def])
			w.u(a.entry)
			w.u(uint64(a.line))
			w.flag(a.up)
			w.item()
		}
	}
	if w.ver >= 11 {
		for _, r := range s.recons {
			w.recon(r)
		}
	}
	w.flush()
	w.tag(snapItemFooter)
	w.u(w.frames)
	w.flush()
	if w.err != nil {
		return w.err
	}
	return w.w.Flush()
}

// snapReader decodes one frame at a time. Every read is bounds-checked, so
// a damaged file is an error, never a panic or a huge allocation.
type snapReader struct {
	r      *bufio.Reader
	frame  []byte
	p      []byte // unread part of frame
	frames uint64
	err    error
	ver    uint64            // format version from the header
	ids    map[string]string // interned account IDs
	syms   map[string]string // interned currency codes

	// Slabs the transfers' postings and entry references are carved from:
	// a million transfers cost a few hundred allocations instead of a
	// million. The journal's lines go into the state's own slab.
	lines    []Line // one entry's lines, reused for the next
	postings []Posting
	refs     []EntryRef
	// A transfer's postings and entry references while the loader decides
	// whether to keep it whole; reused for the next.
	scratchPosts []Posting
	scratchRefs  []EntryRef
}

const snapSlab = 4096

func carve[T any](slab *[]T, n int) []T {
	if cap(*slab)-len(*slab) < n {
		*slab = make([]T, 0, max(snapSlab, n))
	}
	s := (*slab)[len(*slab) : len(*slab)+n : len(*slab)+n]
	*slab = (*slab)[:len(*slab)+n]
	return s
}

func (r *snapReader) fail(format string, args ...any) {
	if r.err == nil {
		r.err = fmt.Errorf("%w: %s", errSnapshot, fmt.Sprintf(format, args...))
	}
}

// next loads the next frame once the current one is used up. It reports
// false at a clean end of file.
func (r *snapReader) next() bool {
	if r.err != nil {
		return false
	}
	if len(r.p) > 0 {
		return true
	}
	var hdr [8]byte
	if _, err := io.ReadFull(r.r, hdr[:]); err != nil {
		if !errors.Is(err, io.EOF) {
			r.fail("truncated frame header")
		}
		return false
	}
	n := binary.BigEndian.Uint32(hdr[:4])
	if n == 0 || n > snapMaxFrame {
		r.fail("frame %d has length %d", r.frames, n)
		return false
	}
	if cap(r.frame) < int(n) {
		r.frame = make([]byte, n)
	}
	r.frame = r.frame[:n]
	if _, err := io.ReadFull(r.r, r.frame); err != nil {
		r.fail("truncated frame %d", r.frames)
		return false
	}
	if crc32.Checksum(r.frame, snapCRC) != binary.BigEndian.Uint32(hdr[4:]) {
		r.fail("frame %d checksum mismatch", r.frames)
		return false
	}
	r.p = r.frame
	r.frames++
	return true
}

func (r *snapReader) byte1() byte {
	if r.err != nil || len(r.p) == 0 {
		r.fail("item cut short")
		return 0
	}
	b := r.p[0]
	r.p = r.p[1:]
	return b
}

func (r *snapReader) u() uint64 {
	if r.err != nil {
		return 0
	}
	v, n := binary.Uvarint(r.p)
	if n <= 0 {
		r.fail("bad unsigned varint")
		return 0
	}
	r.p = r.p[n:]
	return v
}

func (r *snapReader) i() int64 {
	if r.err != nil {
		return 0
	}
	v, n := binary.Varint(r.p)
	if n <= 0 {
		r.fail("bad varint")
		return 0
	}
	r.p = r.p[n:]
	return v
}

// count reads a length that must fit in what is left of the frame, given
// each element takes at least min bytes.
func (r *snapReader) count(min int) int {
	n := r.u()
	if n > uint64(len(r.p)/min) {
		r.fail("count %d is larger than the frame", n)
		return 0
	}
	return int(n)
}

func (r *snapReader) raw() []byte {
	n := r.count(1)
	if r.err != nil {
		return nil
	}
	b := r.p[:n]
	r.p = r.p[n:]
	return b
}

func (r *snapReader) str() string { return string(r.raw()) }

// acct reads an account ID that must name a known account, and returns the
// shared copy of the string so the journal holds one copy per account.
func (r *snapReader) acct() string {
	b := r.raw()
	if s, ok := r.ids[string(b)]; ok {
		return s
	}
	r.fail("unknown account %q", b)
	return ""
}

func (r *snapReader) flag() bool {
	switch r.byte1() {
	case 0:
		return false
	case 1:
		return true
	}
	r.fail("bad flag")
	return false
}

func (r *snapReader) when() time.Time {
	if !r.flag() {
		return time.Time{}
	}
	sec := r.i()
	ns := r.u()
	if ns >= 1e9 {
		r.fail("bad nanoseconds")
	}
	return time.Unix(sec, int64(ns)).UTC()
}

// The enumerations decode to the package's own constants, so a million
// entries do not carry a million copies of "debit".

func (r *snapReader) dir() Direction {
	switch b := r.raw(); string(b) {
	case string(Debit):
		return Debit
	case string(Credit):
		return Credit
	default:
		r.fail("bad direction %q", b)
		return ""
	}
}

var (
	snapKinds  = []EntryKind{KindPosted, KindPending, KindPostPending, KindVoidPending, KindExpirePending, KindReversal, KindIncreasePending, KindExtendPending}
	snapStates = []TransferState{StatePending, StatePosted, StateVoided, StateExpired}
)

func (r *snapReader) kind() EntryKind {
	b := r.raw()
	for _, k := range snapKinds {
		if string(b) == string(k) {
			if r.ver < 6 && (k == KindIncreasePending || k == KindExtendPending) {
				break
			}
			return k
		}
	}
	r.fail("bad entry kind %q", b)
	return ""
}

var snapStatuses = []AccountStatus{StatusOpen, StatusFrozen, StatusClosed}

func (r *snapReader) status() AccountStatus {
	b := r.raw()
	for _, s := range snapStatuses {
		if string(b) == string(s) {
			return s
		}
	}
	r.fail("bad account status %q", b)
	return ""
}

// life reads an account's status changes, which must follow the life-cycle
// rules in journal order and lie within the snapshot.
func (r *snapReader) life(id string, head uint64) []statusChange {
	if r.ver < 2 {
		return nil
	}
	n := r.count(4)
	if n == 0 {
		return nil
	}
	out := make([]statusChange, n)
	from := StatusOpen
	var seq uint64
	for j := range out {
		c := statusChange{seq: r.u(), at: r.when(), status: r.status(), reason: r.str()}
		if r.err != nil {
			return nil
		}
		if c.seq < seq || c.seq > head || !transitionAllowed(from, c.status) {
			r.fail("account %s has a status history that breaks the life-cycle rules", id)
			return nil
		}
		out[j], from, seq = c, c.status, c.seq
	}
	return out
}

// limits reads an account's limit changes, which must be in journal order
// within the snapshot, with known kinds and amounts.
func (r *snapReader) limits(id string, head uint64) []limitChange {
	if r.ver < 3 {
		return nil
	}
	n := r.count(5)
	if n == 0 {
		return nil
	}
	out := make([]limitChange, n)
	for j := range out {
		out[j] = limitChange{seq: r.u(), at: r.when(), kind: LimitKind(r.sym()), amount: r.i(), reason: r.str()}
		if r.err != nil {
			return nil
		}
	}
	if limitHistoryProblem(out, head) {
		r.fail("account %s has a limit history out of order or with a bad kind or amount", id)
		return nil
	}
	return out
}

// limit reads a limit amount written by snapWriter.limit.
func (r *snapReader) limit() *int64 {
	v := r.i()
	if v < noLimit {
		r.fail("bad limit amount %d", v)
	}
	return limitPtr(v)
}

func (r *snapReader) state() TransferState {
	b := r.raw()
	for _, s := range snapStates {
		if string(b) == string(s) {
			return s
		}
	}
	r.fail("bad transfer state %q", b)
	return ""
}

// sym reads a short string that repeats, such as a currency code, keeping
// one copy of each value.
func (r *snapReader) sym() string {
	b := r.raw()
	if s, ok := r.syms[string(b)]; ok {
		return s
	}
	if len(r.syms) >= 1024 {
		return string(b)
	}
	s := string(b)
	r.syms[s] = s
	return s
}

func (r *snapReader) meta() map[string]string {
	n := r.count(2)
	if n == 0 {
		return nil
	}
	m := make(map[string]string, n)
	for j := 0; j < n && r.err == nil; j++ {
		k := r.str()
		m[k] = r.str()
	}
	if len(m) != n {
		r.fail("duplicate metadata key")
	}
	return m
}

func (r *snapReader) balance() Balance {
	return Balance{DebitsPosted: r.i(), CreditsPosted: r.i(), DebitsPending: r.i(), CreditsPending: r.i()}
}

func (r *snapReader) account() Account {
	a := Account{ID: r.str(), Currency: r.sym(), Exponent: int(r.i()), NormalBalance: r.dir(),
		NonNegative: r.flag(), NonPositive: r.flag()}
	if r.ver >= 7 {
		a.Exchange = r.flag()
	}
	if r.ver >= 15 {
		a.Type, a.Code, a.Parent = AccountType(r.sym()), r.str(), r.str()
	}
	a.Metadata, a.CreatedAt = r.meta(), r.when()
	if r.err == nil {
		if c, ok := money.Lookup(a.Currency); !ok || c.Exponent != a.Exponent || !ValidID(a.ID) ||
			a.Type != "" && !a.Type.valid() || a.Code != "" && !ValidAccountCode(a.Code) ||
			a.Parent != "" && (!ValidID(a.Parent) || a.Parent == a.ID) {
			r.fail("bad account %q", a.ID)
		}
	}
	return a
}

func (r *snapReader) transfer() *Transfer {
	t := new(Transfer)
	r.readTransfer(t, false)
	return t
}

// readTransfer reads a transfer into t. With scratch set, its postings and
// entry references go in buffers the next call reuses, for a caller that
// keeps them only by copying them out.
func (r *snapReader) readTransfer(t *Transfer, scratch bool) {
	*t = Transfer{ID: r.str(), State: r.state(), Currency: r.sym()}
	if n := r.count(5); n > 0 {
		if scratch {
			r.scratchPosts = slices.Grow(r.scratchPosts[:0], n)[:n]
			t.Postings = r.scratchPosts
		} else {
			t.Postings = carve(&r.postings, n)
		}
		for j := range t.Postings {
			t.Postings[j] = Posting{Account: r.acct(), Direction: r.dir(), Amount: r.i(), Posted: r.i(), Reversed: r.i()}
			if r.ver >= 7 {
				if t.Postings[j].Currency = r.currency(); t.Postings[j].Currency == t.Currency && r.err == nil {
					r.fail("transfer %s spells out its own currency on a posting", t.ID)
				}
			}
		}
	}
	t.Reference = r.str()
	t.Metadata = r.meta()
	t.CreatedAt = r.when()
	t.ExpiresAt = r.when()
	t.Reverses = r.str()
	if n := r.count(1); n > 0 {
		t.Reversals = make([]string, n)
		for j := range t.Reversals {
			t.Reversals[j] = r.str()
		}
	}
	if n := r.count(2); n > 0 {
		if scratch {
			r.scratchRefs = slices.Grow(r.scratchRefs[:0], n)[:n]
			t.Entries = r.scratchRefs
		} else {
			t.Entries = carve(&r.refs, n)
		}
		for j := range t.Entries {
			t.Entries[j] = EntryRef{Seq: r.u(), Kind: r.kind()}
		}
	}
	if r.ver >= 5 {
		t.Balancing = r.balancing()
	}
	if r.ver >= 7 {
		t.FX = r.fx()
	}
	if r.ver >= 16 {
		t.Dates = r.dates()
	}
	if r.err == nil && (t.FX != nil) != (len(currenciesOf(t.Postings)) == 2) {
		r.fail("transfer %s has postings in other currencies without a rate, or a rate without them", t.ID)
	}
}

// keep copies a transfer readTransfer put in scratch buffers into the
// slabs, for a loader that holds it whole.
func (r *snapReader) keep(t *Transfer) *Transfer {
	c := *t
	if len(t.Postings) > 0 {
		c.Postings = carve(&r.postings, len(t.Postings))
		copy(c.Postings, t.Postings)
	}
	if len(t.Entries) > 0 {
		c.Entries = carve(&r.refs, len(t.Entries))
		copy(c.Entries, t.Entries)
	}
	return &c
}

// currency reads a posting's or line's currency: empty, or a known code
// other than the one around it, which the caller checks.
func (r *snapReader) currency() string {
	c := r.sym()
	if _, ok := money.Lookup(c); c != "" && !ok && r.err == nil {
		r.fail("bad currency %q", c)
	}
	return c
}

// fx reads what snapWriter.fx wrote, refusing a rate ledgerd would not
// have accepted.
func (r *snapReader) fx() *FX {
	if !r.flag() || r.err != nil {
		return nil
	}
	f := &FX{Base: r.sym(), Quote: r.sym(), Rate: r.str(), Source: r.str(), QuotedAt: r.when()}
	if r.err != nil {
		return nil
	}
	_, ok1 := money.Lookup(f.Base)
	_, ok2 := money.Lookup(f.Quote)
	if _, err := money.ParseRate(f.Rate); err != nil || !ok1 || !ok2 || f.Base == f.Quote || f.QuotedAt.IsZero() {
		r.fail("bad rate %s %s %q", f.Base, f.Quote, f.Rate)
		return nil
	}
	return f
}

// dates reads what snapWriter.dates wrote, refusing dates ledgerd would
// not have given.
func (r *snapReader) dates() *Dates {
	if !r.flag() || r.err != nil {
		return nil
	}
	d := &Dates{EffectiveAt: r.when(), ValueDate: r.str(), AdjustedFrom: r.str()}
	if r.err != nil {
		return nil
	}
	if y := d.EffectiveAt.Year(); d.EffectiveAt.IsZero() || y < 1970 || y > 9999 || !validDay(d.ValueDate) ||
		d.AdjustedFrom != "" && !validDay(d.AdjustedFrom) {
		r.fail("bad dates %s %q %q", d.EffectiveAt.Format(time.RFC3339Nano), d.ValueDate, d.AdjustedFrom)
		return nil
	}
	return d
}

// schedule reads a scheduled transfer written as JSON.
func (r *snapReader) schedule() *ScheduledTransfer {
	s := r.str()
	if r.err != nil {
		return nil
	}
	sc, err := decodeSchedule(s)
	if err != nil {
		r.fail("bad scheduled transfer: %v", err)
		return nil
	}
	return sc
}

// period reads what snapWriter.period wrote.
func (r *snapReader) period() Period {
	p := Period{Through: r.str(), Reason: r.str(), ClosedAt: r.when(), Seq: r.u()}
	if r.err == nil && (!validDay(p.Through) || !validText(p.Reason, MaxReason) || p.ClosedAt.IsZero()) {
		r.fail("bad period close %q", p.Through)
	}
	return p
}

// balancing reads what snapWriter.balancing wrote: a zero byte is no record,
// and flags other than the two sides are refused.
func (r *snapReader) balancing() *Balancing {
	bits := r.byte1()
	if bits == 0 || r.err != nil {
		return nil
	}
	if bits > 3 {
		r.fail("bad balancing flags %#x", bits)
		return nil
	}
	return &Balancing{Debit: bits&1 != 0, Credit: bits&2 != 0, Requested: r.i(), Amount: r.i()}
}

// itemTag starts the next item, loading a new frame if needed.
func (r *snapReader) itemTag() byte {
	if !r.next() {
		r.fail("file ends before the footer")
		return 0
	}
	return r.byte1()
}

func (r *snapReader) expect(tag byte) {
	if got := r.itemTag(); got != tag && r.err == nil {
		r.fail("found item %q where %q belongs", got, tag)
	}
}

// entryIndex finds seq in a transfer's entry references, which are few.
// hook reads a webhook endpoint and checks it as create_webhook and
// webhook_progress would have: a valid definition, a version no newer than
// gen, a position and dead letters within head, and dead letter IDs that
// increase and stay below the next one. A returned endpoint in an
// idempotency record passes ^0 as head, since it may be older than the
// journal holds now but never newer.
func (r *snapReader) hook(gen, head uint64) *Webhook {
	h := &Webhook{ID: r.str(), URL: r.str(), Secret: r.str(), Account: r.str()}
	n := r.count(1)
	if n > MaxFeedKinds && r.err == nil {
		r.fail("webhook %s filters on %d kinds", h.ID, n)
	}
	for j := 0; j < n && r.err == nil; j++ {
		h.Kinds = append(h.Kinds, r.kind())
	}
	h.Currency = r.str()
	if r.ver >= 10 {
		h.Alerts, h.AlertMonitor, h.AlertAccount = AlertMode(r.str()), r.str(), r.str()
	}
	h.MaxBatch = int(min(r.u(), MaxWebhookBatch+1))
	h.CreatedAt = r.when()
	h.Version, h.Cursor, h.NextDeadLetter = r.u(), r.u(), r.u()
	nd := r.count(8)
	if nd > MaxDeadLetters && r.err == nil {
		r.fail("webhook %s holds %d dead letters", h.ID, nd)
	}
	if r.err != nil {
		return nil
	}
	h.DeadLetters = make([]DeadLetter, 0, nd)
	var last uint64
	for j := 0; j < nd && r.err == nil; j++ {
		d := DeadLetter{ID: r.u(), AfterSeq: r.u(), ThroughSeq: r.u(), Entries: int(min(r.u(), MaxWebhookBatch+1)),
			Attempts: int(min(r.u(), 1<<31)), Error: r.str(), FailedAt: r.when(), Replaying: r.flag()}
		if r.err == nil && (d.ID <= last || d.ID >= h.NextDeadLetter || d.ThroughSeq <= d.AfterSeq || d.ThroughSeq > head ||
			d.Entries < 1 || d.Entries > MaxWebhookBatch || d.Attempts < 1 || !validWebhookError(d.Error)) {
			r.fail("webhook %s has a malformed dead letter", h.ID)
		}
		last = d.ID
		h.DeadLetters = append(h.DeadLetters, d)
	}
	if r.err != nil {
		return nil
	}
	spec := WebhookSpec{ID: h.ID, URL: h.URL, Secret: h.Secret, Account: h.Account, Kinds: h.Kinds, Currency: h.Currency,
		Alerts: h.Alerts, AlertMonitor: h.AlertMonitor, AlertAccount: h.AlertAccount, MaxBatch: h.MaxBatch}
	switch {
	case h.MaxBatch < 1:
		r.fail("webhook %s has max_batch %d", h.ID, h.MaxBatch)
	case spec.validate() != nil:
		r.fail("webhook %s is not a valid endpoint: %v", h.ID, spec.validate())
	case h.Version == 0 || h.Version > gen:
		r.fail("webhook %s has version %d, outside 1 to %d", h.ID, h.Version, gen)
	case h.Cursor > head:
		r.fail("webhook %s is at position %d, past the head %d", h.ID, h.Cursor, head)
	case h.NextDeadLetter == 0:
		r.fail("webhook %s has no next dead letter id", h.ID)
	}
	if r.err != nil {
		return nil
	}
	return h
}

// condition reads a monitor's condition and checks it.
func (r *snapReader) condition() Condition {
	c := Condition{Field: BalanceField(r.sym()), Operator: MonitorOperator(r.sym()), Value: r.i()}
	if r.err == nil && c.validate() != nil {
		r.fail("bad monitor condition %s %s", c.Field, c.Operator)
	}
	return c
}

// monitorDef reads a monitor definition and checks it as create_monitor
// would have: a valid ID and condition on a known account, watching from no
// later than head+1. A definition in an idempotency record passes ^0 as
// head, since it may be older than the state.
func (r *snapReader) monitorDef(head uint64) *monitorDef {
	d := &monitorDef{id: r.str(), account: r.acct(), cond: r.condition(), desc: r.str(), created: r.when(), from: r.u()}
	if r.err == nil && (!ValidID(d.id) || !validText(d.desc, MaxMonitorDescription) || d.from == 0 || d.from-1 > head) {
		r.fail("monitor %q is not valid or watches from entry %d, past the head %d", d.id, d.from, head)
	}
	return d
}

// monitorState reads what changes about a monitor and checks it names no
// more alerts than the snapshot holds (^0 in an idempotency record).
func (r *snapReader) monitorState(d *monitorDef, alerts uint64) *monState {
	m := &monState{def: d, met: r.flag(), last: r.u(), count: r.u()}
	if r.err == nil && (m.last > alerts || m.count > alerts || (m.last == 0) != (m.count == 0)) {
		r.fail("monitor %s names alerts the snapshot does not hold", d.id)
	}
	return m
}

func (r *snapReader) defIndex(n int) int {
	k := r.u()
	if k >= uint64(n) && r.err == nil {
		r.fail("monitor definition %d of %d", k, n)
	}
	return int(k)
}

// recon reads a reconciliation run, its matches and its breaks, and checks
// it against the journal as save_reconciliation did, with the statuses
// review commands could have given its matches.
func (r *snapReader) recon(number uint64, j reconJournal) *reconRun {
	r.expect(snapItemRecon)
	sp := ReconSpec{ID: r.str(), Account: r.str()}
	currency := r.sym()
	sp.From, sp.To = r.str(), r.str()
	sp.WindowDays = int(min(r.u(), MaxReconWindow+1))
	if r.ver >= 12 {
		sp.Tolerance, sp.ToleranceBP = r.i(), r.i()
	}
	sp.AsOfSeq = r.u()
	created := r.when()
	nm, nb := r.u(), r.u()
	reviewed := r.flag()
	if r.err == nil && (nm > MaxReconLines || nb > MaxReconLines+MaxMovements) {
		r.fail("reconciliation %s holds %d matches and %d breaks", sp.ID, nm, nb)
	}
	if r.err != nil {
		return nil
	}
	sp.Matches = make([]ReconMatchSpec, nm)
	var status []matchState
	if reviewed {
		status = make([]matchState, nm)
	}
	for i := range sp.Matches {
		r.expect(snapItemMatch)
		m := &sp.Matches[i]
		m.Line = r.reconLine()
		n := r.count(4)
		if n > MaxMatchPostings && r.err == nil {
			r.fail("a match of %d movements", n)
		}
		if r.err != nil {
			return nil
		}
		m.Postings = make([]ReconPosting, n)
		for k := range m.Postings {
			m.Postings[k] = r.reconPosting()
		}
		m.By = MatchedBy(r.sym())
		if reviewed {
			status[i] = matchState{status: MatchStatus(r.sym()), at: r.when(), note: r.str()}
		}
		if r.err != nil {
			return nil
		}
	}
	sp.Breaks = make([]ReconBreakSpec, nb)
	for i := range sp.Breaks {
		r.expect(snapItemBreak)
		b := &sp.Breaks[i]
		b.Kind = BreakKind(r.sym())
		if r.flag() {
			ln := r.reconLine()
			b.Line = &ln
		}
		if r.flag() {
			p := r.reconPosting()
			b.Posting = &p
		}
		if r.err != nil {
			return nil
		}
	}
	run := &reconRun{def: newReconDef(&sp, number, created, currency), status: status}
	var problems []string
	reconRunProblems(run, j, func(f string, args ...any) {
		problems = append(problems, fmt.Sprintf(f, args...))
	})
	if len(problems) > 0 {
		r.fail("%s", problems[0])
		return nil
	}
	return run
}

func (r *snapReader) reconLine() ReconLine {
	return ReconLine{Row: int(min(r.u(), 1<<31)), ExternalID: r.str(), Date: r.str(), Amount: r.i(), Reference: r.str()}
}

func (r *snapReader) reconPosting() ReconPosting {
	return ReconPosting{Seq: r.u(), TransferID: r.str(), Date: r.str(), Amount: r.i()}
}

// readSnapshot decodes and checks a snapshot file and builds the state it
// holds, including each account's history rows. The idempotency keys are
// returned in the order they were stored.
func readSnapshot(fsys wal.FS, path string) (*snapshot, *state, error) {
	f, err := fsys.OpenFile(path, os.O_RDONLY, 0)
	if err != nil {
		return nil, nil, err
	}
	defer f.Close()
	// A small snapshot gets a small buffer: allocating and clearing a
	// megabyte would cost more than reading it.
	bufSize := 1 << 20
	if fi, err := f.Stat(); err == nil && fi.Size() < int64(bufSize) {
		bufSize = max(int(fi.Size()), 16)
	}
	r := &snapReader{r: bufio.NewReaderSize(f, bufSize), ids: map[string]string{}, syms: map[string]string{}}
	var magic [len(snapMagic)]byte
	if _, err := io.ReadFull(r.r, magic[:]); err != nil || string(magic[:]) != snapMagic {
		return nil, nil, fmt.Errorf("%w: not a snapshot file", errSnapshot)
	}

	s := &snapshot{}
	r.expect(snapItemHeader)
	if r.ver = r.u(); (r.ver < 1 || r.ver > snapVersion) && r.err == nil {
		r.fail("format version %d is not supported", r.ver)
	}
	s.num, s.head, s.time = r.u(), r.u(), r.when()
	nAccounts, nTransfers, nEntries, nIdem := r.u(), r.u(), r.u(), r.u()
	var nHooks, hookGen uint64
	if r.ver >= 8 {
		nHooks, hookGen = r.u(), r.u()
		if nHooks > MaxWebhooks && r.err == nil {
			r.fail("%d webhook endpoints", nHooks)
		}
	}
	var nDefs, nMonitors, nAlerts uint64
	if r.ver >= 9 {
		nDefs, nMonitors, nAlerts = r.u(), r.u(), r.u()
		if (nMonitors > MaxMonitors || nDefs > nMonitors+nAlerts) && r.err == nil {
			r.fail("%d balance monitors and %d definitions", nMonitors, nDefs)
		}
	}
	var nRecons uint64
	if r.ver >= 11 {
		if nRecons = r.u(); nRecons > MaxReconRuns && r.err == nil {
			r.fail("%d reconciliation runs", nRecons)
		}
	}
	if r.ver >= 13 {
		if s.chained = r.flag(); s.chained && r.err == nil {
			if len(r.p) < len(s.chain) {
				r.fail("chain head cut short")
			} else {
				copy(s.chain[:], r.p)
				r.p = r.p[len(s.chain):]
			}
		}
	}
	var nPeriods, nScheds uint64
	if r.ver >= 16 {
		nPeriods = r.u()
	}
	if r.ver >= 17 {
		nScheds = r.u()
	}
	if r.err == nil && nEntries != s.head {
		r.fail("head %d but %d entries", s.head, nEntries)
	}
	// Every item takes several bytes, so the file's size bounds the counts
	// and a damaged count cannot make the reader allocate without limit.
	if fi, err := f.Stat(); err == nil && r.err == nil && max(nAccounts, nTransfers, nEntries, nIdem, nDefs, nAlerts, nPeriods, nScheds) > uint64(fi.Size()) {
		r.fail("counts exceed the file size")
	}
	if r.err != nil {
		return nil, nil, r.err
	}

	st := newState()
	for k := uint64(0); k < nPeriods && r.err == nil; k++ {
		r.expect(snapItemPeriod)
		st.periods = append(st.periods, r.period())
	}
	for k := uint64(0); k < nScheds && r.err == nil; k++ {
		r.expect(snapItemSched)
		if sc := r.schedule(); r.err == nil {
			st.scheds = append(st.scheds, sc)
		}
	}
	// The journal's slots are made now, so that reading the transfers can
	// mark each entry with the transfer that lists it (its ID and the kind
	// it lists), which the entry must match when it is read. A plain
	// transfer (see xfers.go) is not kept: its slot holds a fingerprint of
	// what its creating entry must say instead, until that entry is read.
	// created marks the entries that create a transfer.
	st.entries.resize(int(nEntries))
	created := make([]uint64, (nEntries+63)/64)
	st.xs.ix.presize(int(nTransfers))
	var scratch Transfer
	rolls := map[string]Balance{}
	for k := uint64(0); k < nAccounts && r.err == nil; k++ {
		r.expect(snapItemAcct)
		a := &account{Account: r.account(), bal: r.balance(), version: r.u()}
		a.life = r.life(a.ID, s.head)
		a.limits = r.limits(a.ID, s.head)
		if r.ver >= 15 && r.flag() {
			rolls[a.ID] = r.balance()
		}
		if r.err != nil {
			break
		}
		if _, dup := st.accounts[a.ID]; dup {
			r.fail("account %s appears twice", a.ID)
			break
		}
		st.addAccount(a)
		r.ids[a.ID] = a.ID
	}
	for k := uint64(0); k < nTransfers && r.err == nil; k++ {
		r.expect(snapItemXfer)
		t := &scratch
		r.readTransfer(t, true)
		if r.err != nil {
			break
		}
		if !ValidID(t.ID) || st.hasTransfer(t.ID) {
			r.fail("transfer %q appears twice or is not a valid ID", t.ID)
			break
		}
		if len(t.Entries) == 0 {
			r.fail("transfer %s lists no entries", t.ID)
			break
		}
		for _, ref := range t.Entries {
			if ref.Seq == 0 || ref.Seq > nEntries || st.entries.at(int(ref.Seq-1)).kind&loadOwned != 0 {
				r.fail("transfer %s lists entry %d, which is out of range or listed twice", t.ID, ref.Seq)
				break
			}
			*st.entries.at(int(ref.Seq - 1)) = jentry{tid: t.ID, kind: kindCode(ref.Kind) | loadOwned}
		}
		if r.err != nil {
			break
		}
		first := t.Entries[0].Seq
		if first > maxTransferAt {
			r.fail("transfer %s is created by entry %d, past the most the index numbers", t.ID, first)
			break
		}
		created[(first-1)/64] |= 1 << ((first - 1) % 64)
		if plainShaped(t) {
			je := st.entries.at(int(first - 1))
			je.ns, je.kind = int64(st.xs.ix.transferPrint(t)), je.kind|loadPlain
			if t.Reference != "" || t.Metadata != nil {
				st.xs.more[first] = &xmore{ref: t.Reference, meta: t.Metadata}
			}
		} else {
			st.xs.more[first] = &xmore{full: r.keep(t)}
		}
		st.xs.ix.insert(t.ID, first, st.tidAt)
		if t.State == StatePending {
			st.open++
			st.expiries = append(st.expiries, expiry{at: t.ExpiresAt, id: t.ID})
		}
	}
	heap.Init(&st.expiries)
	isCreated := func(k uint64) bool { return created[k/64]&(1<<(k%64)) != 0 }

	// The journal. Each account's history and totals are rebuilt by folding
	// its entries, and must come out equal to what the snapshot recorded.
	folded := make(map[string]*Balance, len(st.accounts))
	for k := uint64(0); k < nEntries && r.err == nil; k++ {
		r.expect(snapItemEntry)
		e := Entry{Seq: r.u(), Time: r.when(), Kind: r.kind()}
		tid := r.raw()
		e.Currency = r.sym()
		if r.err != nil {
			break
		}
		mark := *st.entries.at(int(k))
		if e.Seq != k+1 || mark.kind&loadOwned == 0 || string(tid) != mark.tid || entryKinds[mark.kind&kindMask] != e.Kind {
			r.fail("entry %d does not match the transfer that lists it", k+1)
			break
		}
		e.TransferID = mark.tid
		n := r.count(4)
		if r.err == nil && (n == 0) != (e.Kind == KindExtendPending) {
			r.fail("entry %d (%s) has %d lines", e.Seq, e.Kind, n)
		}
		if n > 0 {
			r.lines = slices.Grow(r.lines[:0], n)[:n]
			e.Lines = r.lines // an extension has none, and keeps nil as replay does
		}
		for j := range e.Lines {
			ln := Line{Account: r.acct(), Direction: r.dir(), Posted: r.i(), Pending: r.i()}
			if r.ver >= 7 {
				if ln.Currency = r.currency(); ln.Currency == e.Currency && r.err == nil {
					r.fail("entry %d spells out its own currency on a line", e.Seq)
				}
			}
			if r.err != nil {
				break
			}
			e.Lines[j] = ln
			b := folded[ln.Account]
			if b == nil {
				b = &Balance{}
				folded[ln.Account] = b
			}
			nb, ferr := b.with(ln)
			if ferr != nil {
				r.fail("entry %d: %v", e.Seq, ferr)
				break
			}
			*b = nb
			a := st.accounts[ln.Account]
			a.hist.push(row{seq: e.Seq, line: j, balance: nb})
		}
		if r.ver >= 6 {
			if e.ExpiresAt = r.when(); r.err == nil && e.ExpiresAt.IsZero() == (e.Kind == KindExtendPending) {
				r.fail("entry %d (%s) has a timeout only an extend_pending entry may have", e.Seq, e.Kind)
			}
		}
		if r.ver >= 7 {
			// Only the entry that creates a transfer carries its rate, and
			// only a transfer kept whole has one.
			var fx *FX
			if m := st.xs.more[e.Seq]; isCreated(k) && m != nil && m.full != nil {
				fx = m.full.FX
			}
			if e.FX = r.fx(); e.FX != nil && r.err == nil && (e.FX.Base != e.Currency || !sameFX(e.FX, fx) || !isCreated(k)) {
				r.fail("entry %d has a rate that is not its transfer's, or does not create it", e.Seq)
			}
			if e.FX != nil {
				e.FX = fx // one copy, shared as replay shares it
			}
		}
		if r.ver >= 16 {
			// The entry that creates a transfer kept whole has its
			// dates; any other entry may have dates of its own only
			// when it was moved into the open period.
			var full *Transfer
			if m := st.xs.more[e.Seq]; isCreated(k) && m != nil {
				full = m.full
			}
			e.Dates = r.dates()
			switch {
			case r.err != nil:
			case full != nil && !sameDates(e.Dates, full.Dates):
				r.fail("entry %d has dates that are not its transfer's", e.Seq)
			case full != nil:
				e.Dates = full.Dates // one copy, shared as replay shares it
			case isCreated(k) && e.Dates != nil && mark.kind&loadPlain == 0:
				r.fail("entry %d has dates its transfer does not", e.Seq)
			case !isCreated(k) && e.Dates != nil && e.Dates.AdjustedFrom == "":
				r.fail("entry %d is dated, which only an entry that creates a transfer or one moved into the open period can be", e.Seq)
			}
		}
		if r.err == nil && mark.kind&loadPlain != 0 && !st.xs.ix.entryPrints(&e, uint64(mark.ns)) {
			r.fail("transfer %s does not match the entry that created it", e.TransferID)
		}
		if r.err == nil {
			*st.entries.at(int(k)) = st.encodeEntry(&e)
			st.noteEntry(&e)
		}
	}
	if r.err == nil {
		// The indexes, rebuilt in order: the accounts went in as they were
		// read, sorted by ID; transfers go in by the entry that created them.
		v := st.xview()
		st.ix.addTransfers(func(fill func(*Transfer)) {
			var box plainBox
			for k := uint64(0); k < nEntries; k++ {
				if isCreated(k) {
					fill(v.at(k+1, &box))
				}
			}
		})
		for id, a := range st.accounts {
			var f Balance
			if b := folded[id]; b != nil {
				f = *b
			}
			if f != a.bal || a.version != uint64(a.hist.len()) {
				r.fail("account %s totals or version do not match its journal entries", id)
				break
			}
		}
		if r.err == nil {
			if msg := st.treeProblem(rolls); msg != "" {
				r.fail("chart of accounts: %s", msg)
			}
		}
		if r.err == nil {
			if msg := st.periodProblem(); msg != "" {
				r.fail("periods: %s", msg)
			}
		}
		if r.err == nil {
			st.loadSchedules()
			if msg := scheduleProblem(st.scheds, st.schedOpen, st.head(), st.transfer); msg != "" {
				r.fail("scheduled transfers: %s", msg)
			}
		}
	}

	s.idem = make([]snapIdem, 0, min(nIdem, 1<<20))
	for k := uint64(0); k < nIdem && r.err == nil; k++ {
		r.expect(snapItemIdem)
		var q snapIdem
		q.id = r.str()
		if r.err == nil && len(r.p) < len(q.e.hash) {
			r.fail("idempotency key cut short")
			break
		}
		copy(q.e.hash[:], r.p)
		r.p = r.p[len(q.e.hash):]
		q.e.at = r.when()
		flags := r.byte1()
		known := byte(7)
		if r.ver >= 4 {
			known = 31
		}
		if r.ver >= 8 {
			known = 63
		}
		if r.ver >= 9 {
			known = 127
		}
		if r.ver >= 11 {
			known = 255
		}
		var more byte
		if r.ver >= 16 {
			more = r.byte1()
		}
		knownMore := byte(1)
		if r.ver >= 17 {
			knownMore = 3
		}
		if flags&^known != 0 || flags&16 != 0 && flags&1 == 0 || more&^knownMore != 0 {
			r.fail("bad idempotency flags")
			break
		}
		if flags&1 != 0 {
			q.e.err = &Error{Code: Code(r.sym()), Message: r.str()}
			if flags&16 != 0 {
				item := r.u()
				if item >= MaxBatchTransfers && r.err == nil {
					r.fail("batch item %d is out of range", item)
				}
				n := int(item)
				q.e.err.Item = &n
			}
		}
		if flags&2 != 0 {
			as := &AccountState{Account: r.account()}
			as.Version = r.u()
			b := r.balance()
			as.Balance = b.View(as.NormalBalance)
			as.AsOfSeq = r.u()
			as.Status = StatusOpen
			if r.ver >= 2 {
				as.Status, as.StatusReason, as.StatusChangedAt = r.status(), r.str(), r.when()
			}
			if r.ver >= 3 {
				as.Limits = Limits{Overdraft: r.limit(), Credit: r.limit(), EffectiveSeq: r.u()}
			} else {
				as.Limits = limitsView(&as.Account, nil, 0)
			}
			if r.ver >= 18 {
				if kids := r.u(); kids > 0 && r.err == nil {
					if kids > 1<<31-1 {
						r.fail("an account result with %d children", kids)
					}
					v := r.balance().View(as.NormalBalance)
					as.Children, as.Rollup = int(kids), &v
				}
			}
			q.e.out.Account = as
		}
		if flags&4 != 0 {
			q.e.out.Transfer = r.transfer()
		}
		q.e.out.Expired = int(r.i())
		if flags&8 != 0 {
			n := r.u()
			if (n == 0 || n > MaxBatchTransfers) && r.err == nil {
				r.fail("a batch result of %d transfers", n)
			}
			q.e.out.Transfers = make([]*Transfer, 0, min(n, MaxBatchTransfers))
			for j := uint64(0); j < n && r.err == nil; j++ {
				r.expect(snapItemBatch)
				q.e.out.Transfers = append(q.e.out.Transfers, r.transfer())
			}
		}
		if flags&32 != 0 {
			q.e.out.Webhook = r.hook(hookGen, ^uint64(0))
		}
		if flags&64 != 0 {
			if m := r.monitorState(r.monitorDef(^uint64(0)), ^uint64(0)); r.err == nil {
				q.e.out.Monitor = m.view()
			}
		}
		if flags&128 != 0 {
			o := &ReconOutcome{Run: r.str(), Number: r.u(), Changed: int(min(r.u(), MaxReconLines+1))}
			if r.err == nil && (!ValidID(o.Run) || o.Number == 0 || o.Number > MaxReconRuns || o.Changed > MaxReconLines) {
				r.fail("bad reconciliation result for %q", o.Run)
			}
			q.e.out.Recon = o
		}
		if more&1 != 0 {
			p := r.period()
			q.e.out.Period = &p
		}
		if more&2 != 0 {
			q.e.out.Schedule = r.schedule()
		}
		s.idem = append(s.idem, q)
	}

	st.hookGen = hookGen
	for k := uint64(0); k < nHooks && r.err == nil; k++ {
		r.expect(snapItemHook)
		h := r.hook(hookGen, s.head)
		if r.err != nil {
			break
		}
		if _, dup := st.hooks[h.ID]; dup {
			r.fail("webhook %s appears twice", h.ID)
			break
		}
		st.hooks[h.ID] = h
	}

	defs := make([]*monitorDef, 0, nDefs)
	for k := uint64(0); k < nDefs && r.err == nil; k++ {
		r.expect(snapItemMonDef)
		defs = append(defs, r.monitorDef(s.head))
	}
	used := make([]bool, len(defs))
	for k := uint64(0); k < nMonitors && r.err == nil; k++ {
		r.expect(snapItemMon)
		i := r.defIndex(len(defs))
		if r.err != nil {
			break
		}
		m := r.monitorState(defs[i], nAlerts)
		switch {
		case r.err != nil:
		case used[i]:
			r.fail("two monitors share definition %d", i)
		case st.monitors[m.def.id] != nil:
			r.fail("monitor %s appears twice", m.def.id)
		case len(st.byAccount[m.def.account]) >= MaxMonitorsPerAccount:
			r.fail("account %s has more than %d monitors", m.def.account, MaxMonitorsPerAccount)
		}
		if r.err != nil {
			break
		}
		used[i] = true
		st.addMonitor(m)
	}
	jn := st.journal()
	if nAlerts > 0 && r.err == nil {
		st.alerts = make([]alertRec, 0, nAlerts)
	}
	var prevEntry uint64
	for k := uint64(0); k < nAlerts && r.err == nil; k++ {
		r.expect(snapItemAlert)
		i := r.defIndex(len(defs))
		a := alertRec{entry: r.u()}
		line := r.u()
		a.up = r.flag()
		if r.err != nil {
			break
		}
		a.def, a.line = defs[i], uint32(min(line, 1<<31))
		if a.entry == 0 || a.entry > s.head || a.entry < prevEntry || a.entry < a.def.from ||
			line >= uint64(jn.lineCount(a.entry)) || jn.line(a.entry, int(line)).Account != a.def.account {
			r.fail("balance alert %d is out of journal order or not on its monitor's account", k+1)
			break
		}
		prevEntry = a.entry
		st.alerts = append(st.alerts, a)
	}

	j := reconJournal{j: jn, account: func(id string) *Account {
		if a := st.accounts[id]; a != nil {
			return &a.Account
		}
		return nil
	}, reference: st.transferReference}
	for k := uint64(0); k < nRecons && r.err == nil; k++ {
		run := r.recon(uint64(len(st.recons))+1, j)
		if r.err != nil {
			break
		}
		if _, dup := st.reconByID[run.def.spec.ID]; dup {
			r.fail("reconciliation %s appears twice", run.def.spec.ID)
			break
		}
		if st.reconItems += run.def.items(); st.reconItems > MaxReconItems {
			r.fail("reconciliation runs hold more than %d items", MaxReconItems)
			break
		}
		st.recons = append(st.recons, run)
		st.reconByID[run.def.spec.ID] = run.def.number
	}

	r.expect(snapItemFooter)
	frames := r.frames - 1 // the footer's own frame
	if got := r.u(); r.err == nil && got != frames {
		r.fail("footer counts %d frames, file has %d", got, frames)
	}
	if r.err == nil && len(r.p) > 0 {
		r.fail("trailing data in the footer")
	}
	if r.err == nil {
		if _, err := r.r.ReadByte(); err != io.EOF {
			r.fail("data after the footer")
		}
	}
	if r.err != nil {
		return nil, nil, r.err
	}
	return s, st, nil
}
