package ledger

import (
	"encoding/binary"
	"sort"
)

// histBlock is how many rows share one mark. A random read decodes at most
// this many rows after a binary search over the marks.
const histBlock = 32

// history is an account's rows, oldest first, kept compactly: each row is
// stored as its difference from the row before it, so a row costs a few
// bytes instead of the 48 a row value takes. Every histBlock rows a mark
// holds the full sequence and balance the next block starts from and where
// its bytes begin, so a balance as of entry n is a binary search over the
// marks and the decoding of at most one block.
//
// A row is encoded as:
//
//	header  1 byte: bits 0-3 say which of the four totals changed (debits
//	        posted, credits posted, debits pending, credits pending), bits
//	        4-7 hold the line, or 15 when the line is 15 or more
//	line-15 uvarint, only when the header's line is 15
//	seq     uvarint, the sequence minus the previous row's
//	totals  for each changed total in that order, a zig-zag varint of the
//	        new value minus the old, computed with wrapping arithmetic so
//	        every pair of int64 values round-trips
//
// A history is append-only and a copy of one is a consistent prefix: push
// writes only past the copy's length in data and marks (or into new arrays
// once they grow), so readers may keep a copy taken under the read lock and
// read it without the lock while the writer appends, as they could with a
// slice of rows.
type history struct {
	data  []byte
	marks []histMark // marks[b] is the state before row b*histBlock
	n     int
	last  row // the newest row; zero while n is 0
}

// histMark is the row before a block (zero for the first block) and the
// offset of the block's first byte.
type histMark struct {
	off int
	seq uint64
	bal Balance
}

// len returns the number of rows.
func (h *history) len() int { return h.n }

// push appends a row. Rows must come in sequence order.
func (h *history) push(r row) {
	if h.n%histBlock == 0 {
		h.marks = append(h.marks, histMark{off: len(h.data), seq: h.last.seq, bal: h.last.balance})
	}
	p := &h.last.balance
	d := [4]int64{r.balance.DebitsPosted - p.DebitsPosted, r.balance.CreditsPosted - p.CreditsPosted,
		r.balance.DebitsPending - p.DebitsPending, r.balance.CreditsPending - p.CreditsPending}
	var hdr byte
	for i, v := range d {
		if v != 0 {
			hdr |= 1 << i
		}
	}
	line := min(r.line, 15)
	hdr |= byte(line) << 4
	h.data = append(h.data, hdr)
	if line == 15 {
		h.data = binary.AppendUvarint(h.data, uint64(r.line-15))
	}
	h.data = binary.AppendUvarint(h.data, r.seq-h.last.seq)
	for _, v := range d {
		if v != 0 {
			h.data = binary.AppendVarint(h.data, v)
		}
	}
	h.last = r
	h.n++
}

// histCursor reads a history's rows in order from some position.
type histCursor struct {
	data []byte
	off  int
	i, n int
	r    row // the row last read, or the row before the first
}

// next returns the next row, or false after the last.
func (c *histCursor) next() (row, bool) {
	if c.i >= c.n {
		return row{}, false
	}
	hdr := c.data[c.off]
	c.off++
	line := int(hdr >> 4)
	if line == 15 {
		line += int(c.uvarint())
	}
	c.r.seq += c.uvarint()
	c.r.line = line
	if hdr&1 != 0 {
		c.r.balance.DebitsPosted += c.varint()
	}
	if hdr&2 != 0 {
		c.r.balance.CreditsPosted += c.varint()
	}
	if hdr&4 != 0 {
		c.r.balance.DebitsPending += c.varint()
	}
	if hdr&8 != 0 {
		c.r.balance.CreditsPending += c.varint()
	}
	c.i++
	return c.r, true
}

// uvarint reads an unsigned varint. Most are one byte: a sequence step
// under 128, or a line.
func (c *histCursor) uvarint() uint64 {
	if b := c.data[c.off]; b < 0x80 {
		c.off++
		return uint64(b)
	}
	v, k := binary.Uvarint(c.data[c.off:])
	c.off += k
	return v
}

// varint reads a zig-zag varint.
func (c *histCursor) varint() int64 {
	u := c.uvarint()
	return int64(u>>1) ^ -int64(u&1)
}

// from returns a cursor whose next row is row i (none when i >= len).
func (h *history) from(i int) histCursor {
	if i >= h.n {
		return histCursor{i: h.n, n: h.n}
	}
	b := i / histBlock
	m := h.marks[b]
	c := histCursor{data: h.data, off: m.off, i: b * histBlock, n: h.n, r: row{seq: m.seq, balance: m.bal}}
	for c.i < i {
		c.next()
	}
	return c
}

// search returns how many rows have a sequence of at most seq, which is the
// index of the first row after it, and the balance after the last such row
// (zero if none).
func (h *history) search(seq uint64) (int, Balance) {
	if h.n == 0 {
		return 0, Balance{}
	}
	if h.last.seq <= seq {
		return h.n, h.last.balance
	}
	// The last block whose previous row is not after seq; the first block's
	// previous row has sequence 0, so there is one. Its next block's
	// previous row is after seq, so the answer is inside this block.
	b := sort.Search(len(h.marks), func(b int) bool { return h.marks[b].seq > seq }) - 1
	m := h.marks[b]
	c := histCursor{data: h.data, off: m.off, i: b * histBlock, n: h.n, r: row{seq: m.seq, balance: m.bal}}
	bal := m.bal
	for {
		i := c.i
		r, ok := c.next()
		if !ok || r.seq > seq {
			return i, bal
		}
		bal = r.balance
	}
}

// at returns row i, which must exist.
func (h *history) at(i int) row {
	if i == h.n-1 {
		return h.last
	}
	c := h.from(i)
	r, _ := c.next()
	return r
}

// footprint returns the bytes the history's arrays take, capacity
// included: what it costs on top of the account itself.
func (h *history) footprint() int {
	const markSize = 8 + 8 + 4*8
	return cap(h.data) + cap(h.marks)*markSize
}
