package ledger

import (
	"fmt"
	"math"
	"time"
)

// The journal is what most of a large ledger is made of, so committed
// entries are not kept as Entry values. An Entry costs 128 bytes and each
// of its lines 64 more, almost all of it string headers: the account ID,
// the direction and the currency of every line, the kind, the transfer ID
// and the currency of every entry. A jentry is 64 bytes and a jline 24:
// accounts and currencies are numbered, kinds and directions are small
// integers, the time is one integer, and what only some entries have (a
// timeout, a rate, lines in a second currency) sits behind one pointer that
// is nil for the rest. A single-phase transfer's entry costs 112 bytes
// instead of 256.
//
// Entries are still read as Entry values: journal.entry builds one, and
// journal.read fills one in place for loops that look at every entry. Both
// give back exactly what was committed, so nothing outside this file can
// tell the difference, and the snapshot format is unchanged.

// jentry is a committed journal entry. Its sequence number is its position
// in the journal plus one.
type jentry struct {
	ns    int64   // Time as Unix nanoseconds, unless kind has kindTimeMore
	tid   string  // the transfer's ID, sharing the transfer's copy
	lines []jline // nil for extend_pending, as replay leaves it
	more  *jmore  // nil unless the entry needs one of its fields
	cur   uint32  // the entry's currency, numbered in journal.curs
	kind  uint8   // index into entryKinds, plus kindTimeMore
}

// jline is one line of a committed entry.
type jline struct {
	posted  int64
	pending int64
	acct    uint32 // the account, numbered in journal.accts
	credit  bool
}

// jmore holds what few entries have.
type jmore struct {
	time      time.Time // the entry's time, when it does not fit in ns
	expiresAt time.Time // an extend_pending entry's new timeout
	fx        *FX       // the rate, on the entry that creates a multi-currency transfer
	lineCur   []string  // each line's own currency, "" where it is the entry's; nil when every line is in the entry's
	dates     *Dates    // the entry's dates when not the defaults; see period.go
}

// entryKinds numbers the entry kinds for jentry.kind.
var entryKinds = [...]EntryKind{KindPosted, KindPending, KindPostPending, KindVoidPending, KindExpirePending,
	KindReversal, KindIncreasePending, KindExtendPending}

const (
	kindMask     = 0x0f
	kindTimeMore = 0x10 // the entry's time is in more.time
)

func kindCode(k EntryKind) uint8 {
	for i, kk := range entryKinds {
		if kk == k {
			return uint8(i)
		}
	}
	panic(fmt.Sprintf("ledger: unknown entry kind %q", k))
}

// minNano and maxNano bound the times whose Unix nanoseconds fit an int64.
var (
	minNano = time.Unix(0, math.MinInt64).UTC()
	maxNano = time.Unix(0, math.MaxInt64).UTC()
)

// journal is the committed journal as of one head, with the tables its
// entries number accounts and currencies in. All three are append-only
// prefixes of the state's, so a journal stays valid, and unchanged, after
// the lock it was taken under is released. The entries are held in chunks
// (see chunked.go), so the journal never copies itself to grow.
type journal struct {
	ents  chunked[jentry]
	accts []string // account IDs by number
	curs  []string // currencies by number
}

// journal returns the committed journal. The caller holds the lock, or is
// the writer.
func (s *state) journal() journal {
	return journal{ents: s.entries.prefix(), accts: s.acctIDs[:len(s.acctIDs):len(s.acctIDs)],
		curs: s.curs[:len(s.curs):len(s.curs)]}
}

func (j *journal) head() uint64 { return uint64(j.ents.len()) }

func (j *journal) at(seq uint64) *jentry { return j.ents.at(int(seq - 1)) }

// kind, time, transferID, currency, lineCount and line read one field of
// entry seq without building the whole entry.
func (j *journal) kind(seq uint64) EntryKind { return entryKinds[j.ents.at(int(seq-1)).kind&kindMask] }

func (j *journal) time(seq uint64) time.Time { return j.ents.at(int(seq - 1)).time() }

func (j *journal) transferID(seq uint64) string { return j.ents.at(int(seq - 1)).tid }

func (j *journal) currency(seq uint64) string { return j.curs[j.ents.at(int(seq-1)).cur] }

func (j *journal) expiresAt(seq uint64) time.Time {
	if m := j.ents.at(int(seq - 1)).more; m != nil {
		return m.expiresAt
	}
	return time.Time{}
}

func (j *journal) fx(seq uint64) *FX {
	if m := j.ents.at(int(seq - 1)).more; m != nil {
		return m.fx
	}
	return nil
}

func (j *journal) lineCount(seq uint64) int { return len(j.ents.at(int(seq - 1)).lines) }

func (j *journal) line(seq uint64, i int) Line { return j.lineOf(j.ents.at(int(seq-1)), i) }

func (j *journal) lineOf(e *jentry, i int) Line {
	jl := &e.lines[i]
	ln := Line{Account: j.accts[jl.acct], Direction: Debit, Posted: jl.posted, Pending: jl.pending}
	if jl.credit {
		ln.Direction = Credit
	}
	if e.more != nil && e.more.lineCur != nil {
		ln.Currency = e.more.lineCur[i]
	}
	return ln
}

func (e *jentry) time() time.Time {
	if e.kind&kindTimeMore != 0 {
		return e.more.time
	}
	return time.Unix(0, e.ns).UTC()
}

// entry returns entry seq as a new Entry.
func (j *journal) entry(seq uint64) Entry {
	var e Entry
	j.read(seq, &e, nil)
	if len(e.Lines) == 0 {
		e.Lines = nil
	}
	return e
}

// read fills e with entry seq, putting its lines in buf's backing array,
// and returns that array for the next call. e is good until then; an
// extend_pending entry gets an empty, non-nil Lines when buf has room.
func (j *journal) read(seq uint64, e *Entry, buf []Line) []Line {
	je := j.ents.at(int(seq - 1))
	*e = Entry{Seq: seq, Time: je.time(), Kind: entryKinds[je.kind&kindMask], TransferID: je.tid, Currency: j.curs[je.cur]}
	if m := je.more; m != nil {
		e.ExpiresAt, e.FX, e.Dates = m.expiresAt, m.fx, m.dates
	}
	buf = buf[:0]
	for i := range je.lines {
		buf = append(buf, j.lineOf(je, i))
	}
	e.Lines = buf
	return buf
}

// appendEntry commits e, which the writer built, to the journal. Every
// account its lines name is already committed.
func (s *state) appendEntry(e *Entry) {
	if e.Seq != s.head()+1 {
		panic(fmt.Sprintf("ledger: entry %d appended at head %d", e.Seq, s.head()))
	}
	s.entries.push(s.encodeEntry(e))
	s.noteEntry(e)
}

// encodeEntry builds the jentry that holds e.
func (s *state) encodeEntry(e *Entry) jentry {
	je := jentry{tid: e.TransferID, cur: s.currencyNum(e.Currency), kind: kindCode(e.Kind)}
	var m jmore
	if e.Time.Before(minNano) || e.Time.After(maxNano) {
		je.kind |= kindTimeMore
		m.time = e.Time
	} else {
		je.ns = e.Time.UnixNano()
	}
	m.expiresAt, m.fx, m.dates = e.ExpiresAt, e.FX, e.Dates
	if len(e.Lines) > 0 {
		je.lines = carve(&s.lineSlab, len(e.Lines))
		for i := range e.Lines {
			ln := &e.Lines[i]
			je.lines[i] = jline{posted: ln.Posted, pending: ln.Pending, acct: s.accounts[ln.Account].num, credit: ln.Direction == Credit}
			if ln.Currency != "" {
				if m.lineCur == nil {
					m.lineCur = make([]string, len(e.Lines))
				}
				m.lineCur[i] = s.curs[s.currencyNum(ln.Currency)]
			}
		}
	}
	if je.kind&kindTimeMore != 0 || !m.expiresAt.IsZero() || m.fx != nil || m.lineCur != nil || m.dates != nil {
		je.more = new(m) // only now, so entries that need none cost no allocation
	}
	return je
}

// currencyNum returns the number of currency cur, numbering it if it is
// new.
func (s *state) currencyNum(cur string) uint32 {
	if len(s.curs) > 0 && s.curs[s.lastCur] == cur {
		return s.lastCur
	}
	n, ok := s.curNum[cur]
	if !ok {
		if len(s.curs) == math.MaxUint32 {
			panic("ledger: too many currencies")
		}
		n = uint32(len(s.curs))
		s.curs = append(s.curs, cur)
		s.curNum[cur] = n
	}
	s.lastCur = n
	return n
}
