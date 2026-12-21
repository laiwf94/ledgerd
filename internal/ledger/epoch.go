package ledger

import (
	"bytes"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"strconv"
	"strings"

	"github.com/laiwf94/ledgerd/internal/wal"
)

// Epochs fence a leader that has been replaced.
//
// Every leader writes at an epoch, a number that only grows along a log. A
// log starts at epoch 0; promoting a follower (Promote) appends an epoch
// record that raises it by one past anything the follower has seen, and the
// promoted ledger is a leader from that record on. Every snapshot record
// carries the epoch of the log at that point, so recovery knows it even
// after the segment holding the epoch record has been dropped.
//
// The old leader learns of the new epoch from whoever reaches it next with
// it (Fence): the promoting server, or any replication request that carries
// a higher epoch. It then writes the epoch to FENCE in its data directory,
// durably, and from then on appends nothing: no command, no expiry and no
// snapshot record, not even after a restart, since Open reads FENCE back.
// It still serves reads. The check and every append happen under one lock,
// so once Fence returns no batch can reach the log.

// fenceName is the file in the data directory holding the highest epoch
// the ledger has been fenced at.
const fenceName = "FENCE"

// fenceMagic starts the fence file.
const fenceMagic = "ledgerd-fence 1"

// ErrFenced refuses a write on a leader that a leader at a higher epoch has
// replaced.
var ErrFenced = &Error{Code: CodeFenced, Message: "this server was fenced: a follower was promoted to leader at a higher epoch; send writes to the new leader"}

// ErrAlreadyLeader is returned by Promote on a ledger that is not a follower.
var ErrAlreadyLeader = &Error{Code: CodeInvalidState, Message: "this server is already the leader"}

// errNothingCopied is returned by Promote on a follower that holds no log yet.
var errNothingCopied = &Error{Code: CodeInvalidState, Message: "this follower has copied nothing from its leader yet, so there is nothing to promote"}

// Epoch returns the epoch of the newest record the ledger holds: 0 until a
// promotion wrote an epoch record.
func (l *Ledger) Epoch() uint64 { return l.epoch.Load() }

// FencedAt returns the highest epoch the ledger has been fenced at, or 0.
// It is fenced, refusing every write, while that is above Epoch.
func (l *Ledger) FencedAt() uint64 { return l.fence.Load() }

// Fenced reports whether a leader at a higher epoch has replaced this one.
func (l *Ledger) Fenced() bool { return l.fence.Load() > l.epoch.Load() }

// Fence records that a leader at epoch e exists. When e is above the
// ledger's epoch the ledger is fenced: it writes e to its FENCE file, and
// from the moment Fence returns it appends nothing more, now or after a
// restart. A lower or equal e changes nothing. It reports whether the
// ledger is fenced. Should writing the file fail, the ledger is fenced
// all the same until it stops, and the error is returned.
func (l *Ledger) Fence(e uint64) (bool, error) {
	if l.log == nil {
		return false, ErrNoLog
	}
	l.appendMu.Lock()
	defer l.appendMu.Unlock()
	if e <= l.fence.Load() || e <= l.epoch.Load() {
		return l.Fenced(), nil
	}
	l.fence.Store(e)
	l.opts.Logger.Warn("fenced: a leader at a higher epoch exists; this server refuses every write from now on",
		"epoch", l.epoch.Load(), "fenced_at", e)
	if err := writeFence(l.opts.FS, l.opts.Dir, e); err != nil {
		return true, fmt.Errorf("recording the fence: %w", err)
	}
	return true, nil
}

// Promote makes a follower the leader: it appends an epoch record one past
// the highest epoch the follower has seen in its log or in a fence, and
// starts taking commands. The caller must have stopped feeding it the old
// leader's log. It returns the new epoch.
func (l *Ledger) Promote() (uint64, error) {
	l.followMu.Lock()
	defer l.followMu.Unlock()
	l.closeMu.Lock()
	defer l.closeMu.Unlock()
	if err := l.promotable(); err != nil {
		return 0, err
	}
	l.appendMu.Lock()
	defer l.appendMu.Unlock()
	e := max(l.epoch.Load(), l.fence.Load()) + 1
	p, err := encodeRecord(record{Type: recEpoch, Time: l.now(), Seq: l.st.head(), Epoch: e})
	if err != nil {
		return 0, err
	}
	index := l.log.NextIndex()
	if err := l.log.Append(p); err != nil {
		l.halt(err)
		return 0, l.unavailable()
	}
	l.epoch.Store(e)
	l.sinceSnap++ // a clean shutdown now leaves a snapshot
	l.setPosition(index)
	l.follower.Store(false)
	l.done = make(chan struct{})
	go l.run()
	l.mPromotions.Inc()
	l.opts.Logger.Warn("promoted to leader", "epoch", e, "record", index)
	return e, nil
}

// CanPromote reports why Promote would refuse, or nil.
func (l *Ledger) CanPromote() error {
	l.closeMu.RLock()
	defer l.closeMu.RUnlock()
	return l.promotable()
}

// promotable is CanPromote for a caller holding closeMu.
func (l *Ledger) promotable() error {
	switch {
	case l.closed:
		return ErrClosed
	case !l.follower.Load():
		return ErrAlreadyLeader
	case l.unavailable() != nil:
		return &Error{Code: CodeUnavailable, Message: "the follower stopped applying the leader's log after an error; restart it before promoting it"}
	case l.log.NextIndex() == 1:
		return errNothingCopied
	}
	return nil
}

// replayEpoch applies an epoch record met in the log.
func (l *Ledger) replayEpoch(r record) error {
	if r.Seq != l.st.head() {
		return fmt.Errorf("epoch %d record says head %d, journal is at %d", r.Epoch, r.Seq, l.st.head())
	}
	if r.Epoch <= l.epoch.Load() {
		return fmt.Errorf("epoch %d recorded after epoch %d", r.Epoch, l.epoch.Load())
	}
	l.epoch.Store(r.Epoch)
	return nil
}

// fenceFile is the encoded fence file for epoch e: the magic line, the
// epoch and a CRC-32C of both lines.
func fenceFile(e uint64) []byte {
	body := fenceMagic + "\n" + strconv.FormatUint(e, 10) + "\n"
	return fmt.Appendf([]byte(body), "crc %08x\n", crc32.Checksum([]byte(body), snapCRC))
}

// writeFence replaces dir/FENCE with epoch e durably: a temporary file,
// fsync, rename and a directory fsync.
func writeFence(fsys wal.FS, dir string, e uint64) error {
	tmp := filepath.Join(dir, fenceName+".tmp")
	f, err := fsys.OpenFile(tmp, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o600)
	if err != nil {
		return err
	}
	if _, err := f.Write(fenceFile(e)); err != nil {
		f.Close()
		return err
	}
	if err := f.Sync(); err != nil {
		f.Close()
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	if err := fsys.Rename(tmp, filepath.Join(dir, fenceName)); err != nil {
		return err
	}
	return fsys.SyncDir(dir)
}

// readFence returns the epoch in dir/FENCE, or 0 when there is none. A
// damaged file is an error: the ledger cannot tell whether it was fenced,
// so it must not start.
func readFence(fsys wal.FS, dir string) (uint64, error) {
	f, err := fsys.OpenFile(filepath.Join(dir, fenceName), os.O_RDONLY, 0)
	if errors.Is(err, fs.ErrNotExist) {
		return 0, nil
	}
	if err != nil {
		return 0, err
	}
	defer f.Close()
	b, err := io.ReadAll(io.LimitReader(f, 256))
	if err != nil {
		return 0, err
	}
	e, err := parseFence(b)
	if err != nil {
		return 0, fmt.Errorf("the fence file %s is damaged (%v); it records the epoch of a newer leader, so this server will not start until it is repaired or the directory is seeded again",
			filepath.Join(dir, fenceName), err)
	}
	return e, nil
}

func parseFence(b []byte) (uint64, error) {
	lines := strings.Split(string(b), "\n")
	if len(lines) != 4 || lines[3] != "" || lines[0] != fenceMagic {
		return 0, errors.New("not a fence file")
	}
	body := lines[0] + "\n" + lines[1] + "\n"
	want, ok := strings.CutPrefix(lines[2], "crc ")
	if !ok || want != fmt.Sprintf("%08x", crc32.Checksum([]byte(body), snapCRC)) {
		return 0, errors.New("bad checksum")
	}
	e, err := strconv.ParseUint(lines[1], 10, 64)
	if err != nil || e == 0 || lines[1] != strconv.FormatUint(e, 10) {
		return 0, errors.New("bad epoch")
	}
	if !bytes.Equal(fenceFile(e), b) {
		return 0, errors.New("not in canonical form")
	}
	return e, nil
}
