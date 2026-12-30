package ledger

import (
	"encoding/binary"
	"hash/maphash"
	"iter"
	"maps"
	"math/bits"
	"slices"
	"strings"
	"time"
)

// Transfers are the other half of what a large ledger is made of, and most
// of them say nothing their journal entry does not: a single-phase transfer
// is posted, has the entry's currency, time and lines as its postings, and
// lists that one entry. Holding it as a Transfer cost about 450 bytes: the
// struct, the postings, the entry reference, a map slot and the map's
// share of the ID. So committed transfers are not kept as Transfer values.
//
//   - The transfers are found by ID through xferIndex, a hash table of the
//     sequence numbers of the entries that created them. The ID is not
//     stored again: a probe compares against the creating entry's transfer
//     ID, which the journal keeps anyway. A slot is 8 bytes.
//   - A plain transfer (one plainAt can rebuild from its creating entry) is
//     nothing more. One with a reference or metadata has those in an xmore
//     filed under its creating entry.
//   - Any other transfer (pending, two-phase, reversed, a reversal, a
//     balancing or multi-currency one) is kept whole in an xmore. Its
//     *Transfer is never modified, as before: a change files a new one.
//
// Readers get *Transfer values as before: state.transfer rebuilds a plain
// one, so nothing outside this file can tell the difference, and the
// snapshot format is unchanged.

// xmore is what a committed transfer has beyond its creating entry. Each
// one is immutable; a change files a new one.
type xmore struct {
	full *Transfer         // the whole transfer when it is not plain
	ref  string            // a plain transfer's reference
	meta map[string]string // a plain transfer's metadata
}

// xferShards splits the index so that growing it moves at most 1/256 of
// the slots at once: a ledger of 50 million transfers never stops a commit
// to rehash all of them.
const (
	xferShards    = 256
	xferSeqBits   = 40 // a slot holds a sequence number below 2^40 ...
	xferSeqMask   = 1<<xferSeqBits - 1
	xferMinShard  = 8
	maxTransferAt = xferSeqMask // ... and the transfer index refuses to number past it
)

// xferIndex maps transfer IDs to the sequence numbers of the entries that
// created them. A slot is 0 when empty, or the sequence number in the low
// 40 bits with 24 bits of the ID's hash above it, so most probes that miss
// never touch the journal. Slots use linear probing; each shard keeps its
// load at most 3/4.
type xferIndex struct {
	seed   maphash.Seed
	shards [xferShards]xshard
	n      int
}

type xshard struct {
	slots []uint64
	n     int
}

// xstore is the committed transfers.
type xstore struct {
	ix   xferIndex
	more map[uint64]*xmore // by creating entry; only transfers that are not plain, or have a reference or metadata
	// odd holds transfers the index cannot: ones whose first entry is not
	// in the journal or names another transfer. Committed commands never
	// make one; only a state damaged on purpose, as tests do, has any.
	odd map[string]*Transfer
}

func newXstore() xstore {
	return xstore{ix: xferIndex{seed: maphash.MakeSeed()}, more: map[uint64]*xmore{}}
}

func (x *xferIndex) hash(id string) uint64 { return maphash.String(x.seed, id) }

func (x *xferIndex) shard(h uint64) *xshard { return &x.shards[h>>56] }

func slotTag(h uint64) uint64 { return (h >> 32) & 0xffffff }

// find returns the creating entry of transfer id. tid reads an entry's
// transfer ID.
func (x *xferIndex) find(id string, tid func(uint64) string) (uint64, bool) {
	h := x.hash(id)
	sh := x.shard(h)
	if sh.n == 0 {
		return 0, false
	}
	tag, mask := slotTag(h), uint64(len(sh.slots)-1)
	for i := h & mask; ; i = (i + 1) & mask {
		v := sh.slots[i]
		if v == 0 {
			return 0, false
		}
		if v>>xferSeqBits == tag && tid(v&xferSeqMask) == id {
			return v & xferSeqMask, true
		}
	}
}

// insert adds transfer id, created by entry seq, which must not be there
// yet.
func (x *xferIndex) insert(id string, seq uint64, tid func(uint64) string) {
	h := x.hash(id)
	sh := x.shard(h)
	if (sh.n+1)*4 > len(sh.slots)*3 {
		x.grow(sh, tid)
	}
	sh.put(h, seq)
	sh.n++
	x.n++
}

func (sh *xshard) put(h, seq uint64) {
	mask := uint64(len(sh.slots) - 1)
	i := h & mask
	for sh.slots[i] != 0 {
		i = (i + 1) & mask
	}
	sh.slots[i] = seq | slotTag(h)<<xferSeqBits
}

// grow doubles a shard, rehashing its IDs, which the journal holds.
func (x *xferIndex) grow(sh *xshard, tid func(uint64) string) {
	old := sh.slots
	sh.slots = make([]uint64, max(xferMinShard, 2*len(old)))
	for _, v := range old {
		if v != 0 {
			seq := v & xferSeqMask
			sh.put(x.hash(tid(seq)), seq)
		}
	}
}

// remove takes transfer id, created by entry seq, out of the index. It
// shifts back the slots after it that probed past it, so no tombstones are
// needed.
func (x *xferIndex) remove(id string, seq uint64, tid func(uint64) string) {
	h := x.hash(id)
	sh := x.shard(h)
	mask := uint64(len(sh.slots) - 1)
	i := h & mask
	for sh.slots[i]&xferSeqMask != seq {
		i = (i + 1) & mask
	}
	for j := (i + 1) & mask; sh.slots[j] != 0; j = (j + 1) & mask {
		v := sh.slots[j]
		home := x.hash(tid(v&xferSeqMask)) & mask
		// The slot at j may move to i when its home is not cyclically in
		// (i, j].
		if (j > i && (home <= i || home > j)) || (j < i && home <= i && home > j) {
			sh.slots[i] = v
			i = j
		}
	}
	sh.slots[i] = 0
	sh.n--
	x.n--
}

// all yields the creating entry of every indexed transfer, in no
// particular order.
func (x *xferIndex) all() iter.Seq[uint64] {
	return func(yield func(uint64) bool) {
		for k := range x.shards {
			for _, v := range x.shards[k].slots {
				if v != 0 && !yield(v&xferSeqMask) {
					return
				}
			}
		}
	}
}

// presize makes room for n transfers spread evenly, for a snapshot load
// that knows its count. Shards are sized for the mean, not for the fullest
// one: sizes are powers of two, so a margin would often double them all,
// and the few shards that end up past 3/4 grow on their own.
func (x *xferIndex) presize(n int) {
	per := n/xferShards + 1
	if per*4 <= xferMinShard*3 {
		return // a small ledger: shards are made as transfers reach them
	}
	size := xferMinShard
	for size*3 < per*4 {
		size *= 2
	}
	for k := range x.shards {
		if len(x.shards[k].slots) < size && x.shards[k].n == 0 {
			x.shards[k].slots = make([]uint64, size)
		}
	}
}

// tidAt returns the transfer ID of entry seq.
func (s *state) tidAt(seq uint64) string { return s.entries.at(int(seq - 1)).tid }

// firstSeq returns the entry that created tr, or 0 when it lists none.
func firstSeq(tr *Transfer) uint64 {
	if len(tr.Entries) == 0 {
		return 0
	}
	return tr.Entries[0].Seq
}

// transfer returns the committed transfer id. The caller holds the lock, or
// is the writer. A plain transfer is rebuilt, so the result is the caller's;
// it must still not be modified, since others are shared.
func (s *state) transfer(id string) (*Transfer, bool) { return s.transferIn(id, nil) }

// transferIn is transfer building a plain transfer in box; see xview.at.
func (s *state) transferIn(id string, box *plainBox) (*Transfer, bool) {
	if len(s.xs.odd) > 0 {
		if tr, ok := s.xs.odd[id]; ok {
			return tr, true
		}
	}
	seq, ok := s.xs.ix.find(id, s.tidAt)
	if !ok {
		return nil, false
	}
	return s.xview().at(seq, box), true
}

// hasTransfer reports whether transfer id exists, without building it.
func (s *state) hasTransfer(id string) bool {
	if _, ok := s.xs.odd[id]; ok {
		return true
	}
	_, ok := s.xs.ix.find(id, s.tidAt)
	return ok
}

// transferCount returns how many transfers the ledger holds.
func (s *state) transferCount() int { return s.xs.ix.n + len(s.xs.odd) }

// transferAt returns the transfer created by the journal entry at seq.
func (st *state) transferAt(seq uint64) (*Transfer, bool) {
	if seq == 0 || seq > st.head() {
		return nil, false
	}
	if got, ok := st.xs.ix.find(st.tidAt(seq), st.tidAt); !ok || got != seq {
		if tr, ok := st.xs.odd[st.tidAt(seq)]; ok && firstSeq(tr) == seq {
			return tr, true
		}
		return nil, false
	}
	return st.xview().at(seq, nil), true
}

// transferReference returns transfer id's reference without building it.
func (s *state) transferReference(id string) (string, bool) {
	if tr, ok := s.xs.odd[id]; ok {
		return tr.Reference, true
	}
	seq, ok := s.xs.ix.find(id, s.tidAt)
	if !ok {
		return "", false
	}
	if m := s.xs.more[seq]; m != nil {
		if m.full != nil {
			return m.full.Reference, true
		}
		return m.ref, true
	}
	return "", true
}

// transferFX returns transfer id's rate, nil for a transfer in one currency
// or one that does not exist. Plain transfers have none.
func (s *state) transferFX(id string) *FX {
	if tr, ok := s.xs.odd[id]; ok {
		return tr.FX
	}
	seq, ok := s.xs.ix.find(id, s.tidAt)
	if !ok {
		return nil
	}
	if m := s.xs.more[seq]; m != nil && m.full != nil {
		return m.full.FX
	}
	return nil
}

// transfers yields every transfer, in no particular order, each built as
// transfer builds it. The caller holds the lock, or is the writer.
func (s *state) transfers() iter.Seq[*Transfer] { return s.transfersIn(nil) }

// transfersIn is transfers building each plain transfer in box, when it is
// not nil, so a yielded transfer is good only until the next one.
func (s *state) transfersIn(box *plainBox) iter.Seq[*Transfer] {
	return func(yield func(*Transfer) bool) {
		v := s.xview()
		for seq := range s.xs.ix.all() {
			if !yield(v.at(seq, box)) {
				return
			}
		}
		for _, tr := range s.xs.odd {
			if !yield(tr) {
				return
			}
		}
	}
}

// putTransfer files tr as the committed version of its transfer, new or
// not. The entry that created it is already in the journal.
func (s *state) putTransfer(tr *Transfer) {
	xs := &s.xs
	seq := firstSeq(tr)
	if _, ok := xs.odd[tr.ID]; ok {
		delete(xs.odd, tr.ID)
	} else if old, ok := xs.ix.find(tr.ID, s.tidAt); ok && old != seq {
		xs.ix.remove(tr.ID, old, s.tidAt)
		delete(xs.more, old)
	} else if ok {
		s.fileMore(seq, tr)
		return
	}
	if seq == 0 || seq > s.head() || s.tidAt(seq) != tr.ID || seq > maxTransferAt {
		if xs.odd == nil {
			xs.odd = map[string]*Transfer{}
		}
		xs.odd[tr.ID] = tr
		return
	}
	xs.ix.insert(tr.ID, seq, s.tidAt)
	s.fileMore(seq, tr)
}

// fileMore records what tr, created by entry seq, has beyond that entry.
func (s *state) fileMore(seq uint64, tr *Transfer) {
	j := s.journal()
	switch {
	case !plainAt(&j, seq, tr):
		s.xs.more[seq] = &xmore{full: tr}
	case tr.Reference != "" || tr.Metadata != nil:
		s.xs.more[seq] = &xmore{ref: tr.Reference, meta: tr.Metadata}
	default:
		delete(s.xs.more, seq)
	}
}

// deleteTransfer removes transfer id. Commands never remove a transfer;
// tests that damage a state on purpose do.
func (s *state) deleteTransfer(id string) {
	if _, ok := s.xs.odd[id]; ok {
		delete(s.xs.odd, id)
		return
	}
	if seq, ok := s.xs.ix.find(id, s.tidAt); ok {
		s.xs.ix.remove(id, seq, s.tidAt)
		delete(s.xs.more, seq)
	}
}

// plainAt reports whether tr is exactly what plainAt's rebuild gives from
// entry seq: a single-phase transfer, posted by that one entry, in its
// currency and at its time, whose postings are its lines.
func plainAt(j *journal, seq uint64, tr *Transfer) bool {
	if tr.State != StatePosted || len(tr.Entries) != 1 || tr.Entries[0] != (EntryRef{Seq: seq, Kind: KindPosted}) ||
		tr.ExpiresAt != (time.Time{}) || tr.Reverses != "" || tr.Reversals != nil || tr.Balancing != nil || tr.FX != nil || tr.Dates != nil {
		return false
	}
	e := j.at(seq)
	if entryKinds[e.kind&kindMask] != KindPosted || e.tid != tr.ID || j.curs[e.cur] != tr.Currency || e.time() != tr.CreatedAt ||
		e.more != nil && (e.more.fx != nil || e.more.lineCur != nil || !e.more.expiresAt.IsZero() || e.more.dates != nil) ||
		len(e.lines) == 0 || len(e.lines) != len(tr.Postings) {
		return false
	}
	for i := range tr.Postings {
		p, l := &tr.Postings[i], &e.lines[i]
		dir := Debit
		if l.credit {
			dir = Credit
		}
		if p.Account != j.accts[l.acct] || p.Direction != dir || p.Currency != "" || p.Amount != l.posted ||
			p.Posted != l.posted || p.Reversed != 0 || l.pending != 0 {
			return false
		}
	}
	return true
}

// xview is what rebuilding a committed transfer needs: the journal and the
// extras. A snapshot keeps one as of its head.
type xview struct {
	j    journal
	more map[uint64]*xmore
}

func (s *state) xview() xview { return xview{j: s.journal(), more: s.xs.more} }

// plainBox holds a rebuilt plain transfer in one allocation when it has
// at most two postings, as almost all do.
type plainBox struct {
	tr   Transfer
	ref  [1]EntryRef
	post [2]Posting
}

// at returns the transfer created by entry seq. A plain one is built in box
// when it is not nil, reusing its storage, or in a new one.
func (v xview) at(seq uint64, box *plainBox) *Transfer {
	m := v.more[seq]
	if m != nil && m.full != nil {
		return m.full
	}
	if box == nil {
		box = new(plainBox)
	}
	e := v.j.at(seq)
	box.ref[0] = EntryRef{Seq: seq, Kind: KindPosted}
	var posts []Posting
	if n := len(e.lines); n <= len(box.post) {
		posts = box.post[:n:n]
	} else {
		posts = make([]Posting, n)
	}
	for i := range e.lines {
		l := &e.lines[i]
		posts[i] = Posting{Account: v.j.accts[l.acct], Direction: Debit, Amount: l.posted, Posted: l.posted}
		if l.credit {
			posts[i].Direction = Credit
		}
	}
	box.tr = Transfer{ID: e.tid, State: StatePosted, Currency: v.j.curs[e.cur], Postings: posts, CreatedAt: e.time(),
		Entries: box.ref[:]}
	if m != nil {
		box.tr.Reference, box.tr.Metadata = m.ref, m.meta
	}
	return &box.tr
}

// snapXfers is the transfers as of a snapshot: the creating entry of each
// indexed one, and the extras and odd transfers as they were.
type snapXfers struct {
	v      xview
	seqs   []uint64
	odd    []*Transfer
	sorted bool // seqs lists the odd transfers too
}

func (s *state) captureTransfers() snapXfers {
	x := snapXfers{v: xview{j: s.journal(), more: maps.Clone(s.xs.more)}, seqs: make([]uint64, 0, s.xs.ix.n)}
	for seq := range s.xs.ix.all() {
		x.seqs = append(x.seqs, seq)
	}
	for _, tr := range s.xs.odd {
		x.odd = append(x.odd, tr)
	}
	return x
}

func (x *snapXfers) len() int {
	if x.sorted {
		return len(x.seqs)
	}
	return len(x.seqs) + len(x.odd)
}

// oddItem marks an item of snapXfers.seqs that is an index into odd rather
// than a sequence number.
const oddItem = 1 << 63

// sort puts the transfers in the order a snapshot lists them, folding the
// odd ones into seqs. After it, seqs lists every transfer. From format 14
// that is the order of their creating entries, then the odd transfers by
// ID: the indexed ones are ordered by a bitmap of the journal, in linear
// time, and loading them reads and writes the journal in order. Older
// formats list every transfer by ID, which costs a sort of the IDs, with a
// random journal read for each comparison.
func (x *snapXfers) sort(ver uint64) {
	if x.sorted {
		return
	}
	x.sorted = true
	if ver < 14 {
		for i := range x.odd {
			x.seqs = append(x.seqs, oddItem|uint64(i))
		}
		x.odd = x.odd[:len(x.odd):len(x.odd)]
		slices.SortFunc(x.seqs, func(a, b uint64) int { return strings.Compare(x.id(a), x.id(b)) })
		return
	}
	marks := make([]uint64, (x.v.j.head()+63)/64)
	for _, seq := range x.seqs {
		marks[(seq-1)/64] |= 1 << ((seq - 1) % 64)
	}
	x.seqs = x.seqs[:0]
	for w, m := range marks {
		for m != 0 {
			x.seqs = append(x.seqs, uint64(w)*64+uint64(bits.TrailingZeros64(m))+1)
			m &= m - 1
		}
	}
	slices.SortFunc(x.odd, func(a, b *Transfer) int { return strings.Compare(a.ID, b.ID) })
	for i := range x.odd {
		x.seqs = append(x.seqs, oddItem|uint64(i))
	}
	x.odd = x.odd[:len(x.odd):len(x.odd)]
}

func (x *snapXfers) id(k uint64) string {
	if k&oddItem != 0 {
		return x.odd[k&^oddItem].ID
	}
	return x.v.j.at(k).tid
}

// at returns item k of seqs, built in box when it is plain.
func (x *snapXfers) at(k uint64, box *plainBox) *Transfer {
	if k&oddItem != 0 {
		return x.odd[k&^oddItem]
	}
	return x.v.at(k, box)
}

// While a snapshot loads, an entry's slot is first marked by the transfer
// that lists it, with these bits in kind; see readSnapshot.
const (
	loadOwned = 0x80 // a transfer lists the entry
	loadPlain = 0x40 // the entry creates a plain transfer, whose fingerprint is in ns
)

// plainShaped reports whether tr looks plain from what it says on its own:
// whether it is plain is up to its creating entry, which a loader reads
// after it.
func plainShaped(tr *Transfer) bool {
	if tr.State != StatePosted || len(tr.Entries) != 1 || tr.Entries[0].Kind != KindPosted || !tr.ExpiresAt.IsZero() ||
		tr.Reverses != "" || tr.Reversals != nil || tr.Balancing != nil || tr.FX != nil || tr.Dates != nil || len(tr.Postings) == 0 {
		return false
	}
	for i := range tr.Postings {
		p := &tr.Postings[i]
		if p.Currency != "" || p.Amount != p.Posted || p.Reversed != 0 {
			return false
		}
	}
	return true
}

// transferPrint and entryPrints fingerprint what a plain transfer and the
// entry that creates it must agree on: the ID, the currency, the time, and
// each posting's account, direction and amount as the entry's lines. The
// seed is the process's own, so a file cannot be made to collide.
func (x *xferIndex) transferPrint(tr *Transfer) uint64 {
	var h maphash.Hash
	h.SetSeed(x.seed)
	printHead(&h, tr.ID, tr.Currency, tr.CreatedAt, len(tr.Postings))
	for i := range tr.Postings {
		p := &tr.Postings[i]
		printLine(&h, p.Account, p.Direction, p.Amount)
	}
	return h.Sum64()
}

// entryPrints reports whether e is a posted entry in one currency whose
// fingerprint is print.
func (x *xferIndex) entryPrints(e *Entry, print uint64) bool {
	if e.Kind != KindPosted || e.FX != nil || !e.ExpiresAt.IsZero() || e.Dates != nil || len(e.Lines) == 0 {
		return false
	}
	var h maphash.Hash
	h.SetSeed(x.seed)
	printHead(&h, e.TransferID, e.Currency, e.Time, len(e.Lines))
	for i := range e.Lines {
		l := &e.Lines[i]
		if l.Pending != 0 || l.Currency != "" {
			return false
		}
		printLine(&h, l.Account, l.Direction, l.Posted)
	}
	return h.Sum64() == print
}

func printHead(h *maphash.Hash, id, cur string, at time.Time, n int) {
	printStr(h, id)
	printStr(h, cur)
	printInt(h, at.Unix())
	printInt(h, int64(at.Nanosecond()))
	printInt(h, int64(n))
}

func printLine(h *maphash.Hash, acct string, dir Direction, amount int64) {
	printStr(h, acct)
	printStr(h, string(dir))
	printInt(h, amount)
}

// printStr writes s with its length, so adjacent strings cannot run into
// each other.
func printStr(h *maphash.Hash, s string) {
	printInt(h, int64(len(s)))
	h.WriteString(s)
}

func printInt(h *maphash.Hash, v int64) {
	var b [8]byte
	binary.LittleEndian.PutUint64(b[:], uint64(v))
	h.Write(b[:])
}
