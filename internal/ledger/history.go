package ledger

import (
	"encoding/binary"
	"sort"
	"unsafe"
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
// A history's first histChunk or so bytes, and its first chunkLen marks,
// are slices that grow by append, as any small history needs. Past them,
// an account that every entry touches (a fee or settlement account, with
// tens of millions of rows) goes on in fixed-size chunks held by more, so
// it never copies its history to grow it. A block never spans two chunks:
// one starts a new chunk when the chunk it would start in has less than
// histBlockMax bytes left. The many accounts with a handful of rows pay
// for this with two words and nothing else.
//
// A history is append-only and a copy of one is a consistent prefix: push
// writes only past the copy's rows (into the slices' spare capacity, or
// into chunks), and a new chunk goes into a new histMore, so readers may
// keep a copy taken under the read lock and read it without the lock while
// the writer appends, as they could with a slice of rows.
type history struct {
	data  []byte     // the first chunk's bytes; block marks call it chunk 0
	marks []histMark // marks[b] is the state before row b*histBlock, for the first chunkLen blocks
	more  *histMore  // the chunks past those; nil until one is needed, and replaced, never changed, to add one
	end   int        // the bytes used in more's last byte chunk
	n     int
	last  row // the newest row; zero while n is 0
}

// histMore is a history's chunks past its first slices.
type histMore struct {
	data  [][]byte     // byte chunks 1 and on, each histChunk long
	marks [][]histMark // marks from block chunkLen on, chunkLen to a chunk
}

const (
	histChunk    = 64 << 10                    // the size of a byte chunk
	histRowMax   = 1 + 6*binary.MaxVarintLen64 // the header, then varints for the line, the seq and four totals
	histBlockMax = histBlock * histRowMax
)

// histMark is the row before a block (zero for the first block) and where
// the block's first byte is.
type histMark struct {
	off   uint32 // in the chunk
	chunk uint32 // 0 for data, k for more.data[k-1]
	seq   uint64
	bal   Balance
}

// len returns the number of rows.
func (h *history) len() int { return h.n }

// mark returns block b's mark.
func (h *history) mark(b int) *histMark { return markOf(h.marks, h.more, b) }

func markOf(first []histMark, more *histMore, b int) *histMark {
	if b < chunkLen {
		return &first[b]
	}
	b -= chunkLen
	return &more.marks[b>>chunkShift][b&chunkMask]
}

// grown returns a copy of more (empty when nil) for push to add a chunk to.
func (h *history) grown() *histMore {
	if h.more == nil {
		return &histMore{}
	}
	m := *h.more
	return &m
}

// push appends a row. Rows must come in sequence order.
func (h *history) push(r row) {
	var buf [histRowMax]byte
	n := h.encode(&buf, r)
	if h.n%histBlock == 0 {
		b := h.n / histBlock
		chunk := 0
		switch {
		case h.more == nil && len(h.data)+histBlockMax <= histChunk:
			// The block starts in the first chunk.
		case h.more != nil && len(h.more.data) > 0 && histChunk-h.end >= histBlockMax:
			chunk = len(h.more.data)
		default:
			m := h.grown()
			m.data = append(m.data, make([]byte, histChunk))
			h.more, h.end = m, 0
			chunk = len(m.data)
		}
		off := len(h.data)
		if chunk > 0 {
			off = h.end
		}
		mk := histMark{off: uint32(off), chunk: uint32(chunk), seq: h.last.seq, bal: h.last.balance}
		if b < chunkLen {
			h.marks = append(h.marks, mk)
		} else {
			if (b-chunkLen)&chunkMask == 0 {
				m := h.grown()
				m.marks = append(m.marks, make([]histMark, chunkLen))
				h.more = m
			}
			*h.mark(b) = mk
		}
	}
	if h.more == nil || len(h.more.data) == 0 {
		h.data = append(h.data, buf[:n]...)
	} else {
		h.end += copy(h.more.data[len(h.more.data)-1][h.end:], buf[:n])
	}
	h.last = r
	h.n++
}

// encode writes row r, as it follows the newest row, into buf and returns
// its length.
func (h *history) encode(buf *[histRowMax]byte, r row) int {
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
	buf[0] = hdr
	o := 1
	if line == 15 {
		o += binary.PutUvarint(buf[o:], uint64(r.line-15))
	}
	o += binary.PutUvarint(buf[o:], r.seq-h.last.seq)
	for _, v := range d {
		if v != 0 {
			o += binary.PutVarint(buf[o:], v)
		}
	}
	return o
}

// histCursor reads a history's rows in order from some position.
type histCursor struct {
	first []byte     // the history's slices and chunks, as of when the cursor was made
	marks []histMark //
	more  *histMore  //
	data  []byte     // the chunk the current block is in
	off   int
	i, n  int
	r     row // the row last read, or the row before the first
}

// next returns the next row, or false after the last.
func (c *histCursor) next() (row, bool) {
	if c.i >= c.n {
		return row{}, false
	}
	if c.i%histBlock == 0 {
		c.seek(c.i / histBlock)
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
	c := h.block(i / histBlock)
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
	b := sort.Search((h.n+histBlock-1)/histBlock, func(b int) bool { return h.mark(b).seq > seq }) - 1
	c := h.block(b)
	bal := c.r.balance
	for {
		i := c.i
		r, ok := c.next()
		if !ok || r.seq > seq {
			return i, bal
		}
		bal = r.balance
	}
}

// block returns a cursor at the start of block b, which must exist.
func (h *history) block(b int) histCursor {
	m := h.mark(b)
	c := histCursor{first: h.data, marks: h.marks, more: h.more, i: b * histBlock, n: h.n, r: row{seq: m.seq, balance: m.bal}}
	c.seek(b)
	return c
}

// seek moves the cursor to the first byte of block b.
func (c *histCursor) seek(b int) {
	m := markOf(c.marks, c.more, b)
	c.data, c.off = c.first, int(m.off)
	if m.chunk > 0 {
		c.data = c.more.data[m.chunk-1]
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
	const markSize = 4 + 4 + 8 + 4*8
	b := cap(h.data) + cap(h.marks)*markSize
	if m := h.more; m != nil {
		b += int(unsafe.Sizeof(*m)) + (cap(m.data)+cap(m.marks))*24 + len(m.data)*histChunk + len(m.marks)*chunkLen*markSize
	}
	return b
}
