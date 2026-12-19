package ledger

import (
	"errors"
	"io"

	"github.com/laiwf94/ledgerd/internal/wal"
)

// ErrNoLog means the ledger runs in memory and has no log to ship.
var ErrNoLog = errors.New("the ledger has no log: it runs in memory")

// LogStatus describes the log's segments, oldest first, with the index the
// next record will take and the hash of the newest record's line, all as of
// one instant. A follower uses it to find what to copy.
func (l *Ledger) LogStatus() (wal.Status, error) {
	if l.log == nil {
		return wal.Status{}, ErrNoLog
	}
	return l.log.Status(), nil
}

// ReadLogSegment opens the log segment whose first record is first and reads
// it from offset up to its length now (wal.Log.ReadSegment). It never holds
// the state lock or waits for the writer.
func (l *Ledger) ReadLogSegment(first uint64, offset int64) (wal.SegmentInfo, io.ReadCloser, error) {
	if l.log == nil {
		return wal.SegmentInfo{}, nil, ErrNoLog
	}
	return l.log.ReadSegment(first, offset)
}
