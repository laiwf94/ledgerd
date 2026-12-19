package wal

// Log shipping: reading segments while the log is open, so a follower can
// copy them byte for byte. A segment's bytes never change once written: a
// sealed segment is immutable, and the newest one only grows, by whole
// batches, after each batch's fsync. So a reader that takes the newest
// segment's length under the log's lock and reads no further than that sees
// only durable, complete records, however many appends follow. A segment
// dropped after it is opened stays readable through the open file.

import (
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
)

var (
	// ErrSegmentDropped means the segment held records older than the
	// oldest one the log still keeps: it was dropped after a snapshot.
	ErrSegmentDropped = errors.New("segment was dropped from the log")
	// ErrNoSegment means no segment starts at the record asked for.
	ErrNoSegment = errors.New("no segment starts at that record")
	// ErrOffset means the offset is negative or past the segment's end.
	ErrOffset = errors.New("offset is outside the segment")
)

// SegmentInfo describes a segment as it stood when it was read.
type SegmentInfo struct {
	// First is the index of the segment's first record, which names it.
	First uint64
	// Records is the number of records in it.
	Records uint64
	// Bytes is its length: whole records, and the seal once sealed. The
	// newest segment's reserved space is not counted.
	Bytes int64
	// CRC is the CRC-32C (Castagnoli) of its first Bytes bytes, seal
	// included. A reader that holds a prefix of the segment continues its
	// own checksum over the rest and compares.
	CRC uint32
	// Sealed is true for every segment but the newest, which takes appends.
	Sealed bool
}

func (l *Log) info(i int) SegmentInfo {
	s := l.segs[i]
	return SegmentInfo{First: s.first, Records: s.count, Bytes: s.size, CRC: s.crc, Sealed: i < len(l.segs)-1}
}

// SegmentInfos lists the segments, oldest first.
func (l *Log) SegmentInfos() []SegmentInfo { return l.Status().Segments }

// Status is the log at one instant, for a follower deciding what to copy.
type Status struct {
	Segments []SegmentInfo // oldest first; the last is the newest
	Next     uint64        // the index the next record will take
	Head     Hash          // the hash of the newest record's line
}

// Status returns the segments, next index and head, all as of one instant.
func (l *Log) Status() Status {
	l.mu.Lock()
	defer l.mu.Unlock()
	st := Status{Segments: make([]SegmentInfo, len(l.segs)), Head: l.head}
	for i := range l.segs {
		st.Segments[i] = l.info(i)
	}
	last := l.segs[len(l.segs)-1]
	st.Next = last.first + last.count
	return st
}

// ReadSegment opens the segment whose first record is first and returns it
// as it stands now, with a reader of its bytes from offset to info.Bytes.
// Appends made after the call are not in the reader; a follower asks again
// from where it stopped. The caller must close the reader.
//
// A segment the log has dropped is ErrSegmentDropped, a record that starts
// no segment ErrNoSegment, and an offset past info.Bytes ErrOffset.
func (l *Log) ReadSegment(first uint64, offset int64) (SegmentInfo, io.ReadCloser, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.broken != nil {
		return SegmentInfo{}, nil, fmt.Errorf("%w: %v", ErrBroken, l.broken)
	}
	if first < l.segs[0].first {
		return SegmentInfo{}, nil, fmt.Errorf("%w: segment %d, oldest kept %d", ErrSegmentDropped, first, l.segs[0].first)
	}
	i := -1
	for k := range l.segs {
		if l.segs[k].first == first {
			i = k
			break
		}
	}
	if i < 0 {
		return SegmentInfo{}, nil, fmt.Errorf("%w: %d", ErrNoSegment, first)
	}
	info := l.info(i)
	if offset < 0 || offset > info.Bytes {
		return SegmentInfo{}, nil, fmt.Errorf("%w: offset %d, segment %d is %d bytes", ErrOffset, offset, first, info.Bytes)
	}
	// Opened under the lock, so DropBefore cannot remove it first.
	f, err := l.fs.OpenFile(filepath.Join(l.dir, segName(first)), os.O_RDONLY, 0)
	if err != nil {
		return SegmentInfo{}, nil, err
	}
	if _, err := f.Seek(offset, io.SeekStart); err != nil {
		f.Close()
		return SegmentInfo{}, nil, err
	}
	return info, &segmentReader{r: io.LimitReader(f, info.Bytes-offset), f: f, left: info.Bytes - offset}, nil
}

// segmentReader reads a range of a segment and reports a file that ends
// before it as an error rather than a clean end.
type segmentReader struct {
	r    io.Reader
	f    FSFile
	left int64
}

func (s *segmentReader) Read(p []byte) (int, error) {
	n, err := s.r.Read(p)
	s.left -= int64(n)
	if errors.Is(err, io.EOF) && s.left > 0 {
		return n, fmt.Errorf("%w: segment ended %d bytes early", ErrCorrupt, s.left)
	}
	return n, err
}

func (s *segmentReader) Close() error { return s.f.Close() }

// CRC32C returns the CRC-32C (Castagnoli) of b continued from crc, the
// checksum the log uses everywhere. Followers use it to check shipped bytes.
func CRC32C(crc uint32, b []byte) uint32 { return crc32Update(crc, b) }
