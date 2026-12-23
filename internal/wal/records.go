package wal

import (
	"bytes"
	"errors"
	"fmt"
	"io"
)

// ScanRecords reads one segment, whose first record has index first, from
// r and calls fn for each intact record in order with its index, its payload
// (valid only during the call) and the offset just past its line: a copy of
// the segment's first end bytes is a segment holding exactly the records up
// to that one, which is how a restore cuts a log at a chosen record. The scan
// stops without error once fn returns false.
//
// Records are checked as recovery checks them: each line's checksum, the
// hash chain from one record to the next within the segment (and from zero
// when first is 1), and the seal against the records before it. A torn final
// line ends the scan as it ends recovery; any other damage is ErrCorrupt, as
// is data after the seal.
func ScanRecords(r io.Reader, first uint64, fn func(index uint64, payload []byte, end int64) (more bool, err error)) error {
	br := getReader(r)
	defer putReader(br)
	c := startChain(first)
	var count uint64
	var good int64
	var crc uint32
	for {
		line, err := readLine(br)
		if errors.Is(err, io.EOF) {
			return nil // nothing, or a torn final line
		}
		if errors.Is(err, errLineTooLong) {
			return fmt.Errorf("%w: record at offset %d is longer than %d bytes", ErrCorrupt, good, MaxRecord)
		}
		if err != nil {
			return err
		}
		if bytes.HasPrefix(line, []byte(sealPrefix)) {
			f, ferr := decodeFooter(line)
			if ferr != nil {
				return fmt.Errorf("%w: seal at offset %d: %v", ErrCorrupt, good, ferr)
			}
			if f.first != first || f.count != count || f.bytes != good || f.crc != crc {
				return fmt.Errorf("%w: seal says records %d+%d in %d bytes, segment holds %d+%d in %d bytes",
					ErrCorrupt, f.first, f.count, f.bytes, first, count, good)
			}
			if _, err := br.Peek(1); !errors.Is(err, io.EOF) {
				return fmt.Errorf("%w: data after the seal at offset %d", ErrCorrupt, good)
			}
			return nil
		}
		payload, prev, chained, derr := decode(line[:len(line)-1])
		if derr != nil {
			if _, err := br.Peek(1); errors.Is(err, io.EOF) {
				return nil // a damaged final line is a torn write
			}
			return fmt.Errorf("%w: record at offset %d: %v", ErrCorrupt, good, derr)
		}
		if _, err := c.follow(first+count, line, prev, chained); err != nil {
			return fmt.Errorf("%w: record at offset %d: %v", ErrCorrupt, good, err)
		}
		good += int64(len(line))
		crc = crc32Update(crc, line)
		more, err := fn(first+count, payload, good)
		count++
		if err != nil || !more {
			return err
		}
	}
}
