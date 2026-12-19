package wal

// Mirroring: a follower's log is a byte-for-byte copy of its leader's. The
// follower asks for the leader's segment that matches its own newest one,
// from the length it already holds (Tail), and hands what arrives to
// Mirror, which checks it the way Open checks a segment and appends it with
// one write and one fsync. When the leader's segment ends in its seal, the
// copy is sealed the same way and the next segment started, so the two
// logs have the same segments, the same bytes and the same head, and the
// follower's log can be shipped, verified or promoted like any other.

import (
	"bytes"
	"errors"
	"fmt"
	"hash/crc32"
)

var (
	// ErrNotTail means shipped bytes were offered for a place other than
	// the end of the newest segment.
	ErrNotTail = errors.New("shipped bytes do not continue the newest segment")
	// ErrShipped means shipped bytes are damaged, cut inside a line, or do
	// not continue this log's hash chain: the two logs have diverged.
	ErrShipped = errors.New("shipped bytes cannot be appended")
)

// Tail is where the newest segment ends, which is where a follower's copy
// continues.
type Tail struct {
	First uint64 // the newest segment's first record
	Bytes int64  // its length
	CRC   uint32 // the CRC-32C of those bytes
	Next  uint64 // the index the next record will take
	Head  Hash   // the hash of the newest record's line
}

// Tail returns the newest segment's first record, length and checksum.
func (l *Log) Tail() Tail {
	l.mu.Lock()
	defer l.mu.Unlock()
	s := l.segs[len(l.segs)-1]
	return Tail{First: s.first, Bytes: s.size, CRC: s.crc, Next: s.first + s.count, Head: l.head}
}

// Record is one record Mirror appended. Payload points into the bytes
// Mirror was given.
type Record struct {
	Index   uint64
	Payload []byte
	Hash    Hash // the hash of the record's line
}

// Mirror appends b, bytes read from another log's segment that starts at
// record first, from offset on. first and offset must be this log's newest
// segment and its length (Tail). b must be whole lines: records, and at
// most one seal, last. Each record's checksum and link to the one before
// it are checked, and a seal must describe the segment exactly; nothing is
// written unless all of b passes. A seal closes the newest segment and
// starts the next one. It returns the records appended, in order.
//
// Bad bytes are ErrShipped and a wrong place ErrNotTail; the log is
// unchanged by either. A failed write or fsync breaks the log as it does
// for Append (ErrBroken).
func (l *Log) Mirror(first uint64, offset int64, b []byte) ([]Record, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.broken != nil {
		return nil, fmt.Errorf("%w: %v", ErrBroken, l.broken)
	}
	active := &l.segs[len(l.segs)-1]
	if first != active.first || offset != active.size {
		return nil, fmt.Errorf("%w: offered segment %d at %d, the log ends in segment %d at %d",
			ErrNotTail, first, offset, active.first, active.size)
	}
	if len(b) == 0 {
		return nil, nil
	}
	recs, recBytes, sealed, c, err := l.checkShipped(active, b)
	if err != nil {
		return nil, err
	}
	end := active.size + int64(len(b))
	if sealed {
		if _, err := l.f.Write(b); err != nil {
			l.broken = fmt.Errorf("write: %w", err)
			return nil, fmt.Errorf("%w: %v", ErrBroken, l.broken)
		}
		if l.resv > end {
			// As in roll: a sealed segment ends at its seal.
			if err := l.raw.Truncate(end); err != nil {
				l.broken = fmt.Errorf("truncate: %w", err)
				return nil, fmt.Errorf("%w: %v", ErrBroken, l.broken)
			}
		}
	} else {
		l.reserve(end)
		if _, err := l.f.Write(b); err != nil {
			l.broken = fmt.Errorf("write: %w", err)
			return nil, fmt.Errorf("%w: %v", ErrBroken, l.broken)
		}
	}
	if err := l.f.Sync(); err != nil {
		l.broken = fmt.Errorf("fsync: %w", err)
		return nil, fmt.Errorf("%w: %v", ErrBroken, l.broken)
	}
	active.count += uint64(len(recs))
	active.size = end
	l.crc = crc32.Update(l.crc, crcTable, b[:recBytes])
	active.crc = crc32.Update(l.crc, crcTable, b[recBytes:])
	l.head, l.known, l.chainF = c.head, c.known, c.chained
	l.size += int64(len(b))
	l.syncs++
	if sealed {
		if err := l.startSegment(active.first + active.count); err != nil {
			l.broken = fmt.Errorf("starting a new segment: %w", err)
			return recs, fmt.Errorf("%w: %v", ErrBroken, l.broken)
		}
	}
	return recs, nil
}

// checkShipped reads b as lines continuing the newest segment and returns
// its records, the length of the part before any seal, whether it ends in
// a seal, and the chain past its last record.
func (l *Log) checkShipped(active *segment, b []byte) (recs []Record, recBytes int, sealed bool, c chain, err error) {
	c = chain{known: l.known, head: l.head, chained: l.chainF}
	count, good, crc := active.count, active.size, l.crc
	for pos := 0; pos < len(b); {
		at := active.size + int64(pos)
		nl := bytes.IndexByte(b[pos:], '\n')
		if nl < 0 {
			return nil, 0, false, c, fmt.Errorf("%w: the bytes end inside a line at offset %d", ErrShipped, at)
		}
		line := b[pos : pos+nl+1]
		if len(line) > maxLine {
			return nil, 0, false, c, fmt.Errorf("%w: line at offset %d is longer than the largest record", ErrShipped, at)
		}
		pos += len(line)
		if bytes.HasPrefix(line, []byte(sealPrefix)) {
			f, ferr := decodeFooter(line)
			if ferr != nil {
				return nil, 0, false, c, fmt.Errorf("%w: seal at offset %d: %v", ErrShipped, at, ferr)
			}
			if f.first != active.first || f.count != count || f.bytes != good || f.crc != crc {
				return nil, 0, false, c, fmt.Errorf("%w: seal says records %d+%d in %d bytes (crc %08x), the copy holds %d+%d in %d bytes (crc %08x)",
					ErrShipped, f.first, f.count, f.bytes, f.crc, active.first, count, good, crc)
			}
			if pos != len(b) {
				return nil, 0, false, c, fmt.Errorf("%w: data after the seal at offset %d", ErrShipped, at)
			}
			return recs, int(good - active.size), true, c, nil
		}
		payload, prev, chained, derr := decode(line[:len(line)-1])
		if derr != nil {
			return nil, 0, false, c, fmt.Errorf("%w: record %d at offset %d: %v", ErrShipped, active.first+count, at, derr)
		}
		h, cerr := c.follow(active.first+count, line, prev, chained)
		if cerr != nil {
			return nil, 0, false, c, fmt.Errorf("%w: record %d at offset %d: %w", ErrShipped, active.first+count, at, cerr)
		}
		recs = append(recs, Record{Index: active.first + count, Payload: payload, Hash: h})
		count++
		good += int64(len(line))
		crc = crc32.Update(crc, crcTable, line)
	}
	return recs, len(b), false, c, nil
}
