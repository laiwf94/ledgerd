package ledger

// Seeding a follower from its leader's snapshot. A leader drops the log
// segments that its oldest kept snapshot makes redundant, so a new
// follower, or one that was stopped for long enough, can no longer copy
// the log from where its own copy ends. Instead it takes the leader's
// newest snapshot and the log from the segment that holds that snapshot's
// record on, which is exactly what the leader itself would recover from.
//
// The copy is staged beside the follower's data, in <dir>/seed:
//
//	seed/snapshot-<n>.snap    the leader's snapshot file, byte for byte
//	seed/wal/                 a log that starts at the segment holding record n's index
//
// so the staging directory is itself a data directory. Once its log holds
// the snapshot's record, Install opens it as a follower would, which runs
// the full recovery checks (the snapshot reads back, its record is in the
// log with the same journal head and chain hash, and the recovered state
// keeps every invariant), and only then replaces the follower's own log and
// snapshots with it:
//
//  1. seed/READY is written and synced: from here the staged copy wins.
//  2. The old log (wal/, and the single-file log of earlier versions) and
//     the old snapshots are removed, and seed/wal is renamed to wal/.
//  3. The staged snapshot is renamed into the data directory.
//  4. seed/ is removed.
//
// Opening a ledger first finishes an install that a crash interrupted:
// with seed/READY present it redoes whatever of steps 2 to 4 is left, and
// without it it removes seed/, leaving the old copy as it was. Every step
// can be redone, so a crash at any point leaves either the old copy or the
// new one, never a mix.

import (
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"strings"

	"github.com/laiwf94/ledgerd/internal/metrics"
	"github.com/laiwf94/ledgerd/internal/wal"
)

const (
	seedDirName   = "seed"
	seedReadyName = "READY"
)

// ErrNoSnapshot means the ledger has no snapshot on disk to ship.
var ErrNoSnapshot = errors.New("the ledger has no snapshot on disk")

// SnapshotInfo describes a snapshot file as it is shipped to a follower.
type SnapshotInfo struct {
	// Number is the snapshot's number, which names its file and its log record.
	Number uint64
	// Record is the index of the snapshot's record in the log.
	Record uint64
	// Segment is the first record of the log segment that holds Record. A
	// follower seeded from the snapshot starts its log there.
	Segment uint64
	// Bytes is the file's length.
	Bytes int64
	// CRC is the CRC-32C (Castagnoli) of the whole file.
	CRC uint32
}

// OpenSnapshot opens the newest snapshot file whose record the log still
// holds and returns it with a reader of its bytes. Snapshot files never
// change once written, and one removed after it is opened stays readable
// through the open file. The caller must close the reader.
func (l *Ledger) OpenSnapshot() (SnapshotInfo, io.ReadCloser, error) {
	if l.log == nil {
		return SnapshotInfo{}, nil, ErrNoLog
	}
	nums, _, err := scanSnapshots(l.opts.FS, l.opts.Dir)
	if err != nil {
		return SnapshotInfo{}, nil, err
	}
	for _, n := range nums {
		l.snapMu.Lock()
		index, ok := l.snapIndex[n]
		l.snapMu.Unlock()
		if !ok {
			continue // written by an earlier run past what this log holds; never trusted
		}
		f, err := l.opts.FS.OpenFile(filepath.Join(l.opts.Dir, snapName(n)), os.O_RDONLY, 0)
		if errors.Is(err, fs.ErrNotExist) {
			continue // replaced by a newer one since it was listed
		}
		if err != nil {
			return SnapshotInfo{}, nil, err
		}
		seg := uint64(0)
		for _, s := range l.log.SegmentInfos() {
			if s.First <= index && index < s.First+s.Records {
				seg = s.First
			}
		}
		if seg == 0 {
			f.Close()
			continue
		}
		info := SnapshotInfo{Number: n, Record: index, Segment: seg}
		h := crc32.New(snapCRC)
		if info.Bytes, err = io.Copy(h, f); err == nil {
			_, err = f.Seek(0, io.SeekStart)
		}
		if err != nil {
			f.Close()
			return SnapshotInfo{}, nil, err
		}
		info.CRC = h.Sum32()
		return info, f, nil
	}
	return SnapshotInfo{}, nil, ErrNoSnapshot
}

// LogStart returns the first record of the newest segment of the log in a
// data directory, which is where a follower's copy continues: 1 when the
// directory holds no log yet. It finishes or discards a seed that a crash
// interrupted first, as Open does. The directory must not be open.
func LogStart(opts Options) (uint64, error) {
	if opts.FS == nil {
		opts.FS = wal.OSFS{}
	}
	if err := finishSeed(opts.FS, opts.Dir); err != nil {
		return 0, err
	}
	first, ok, err := wal.NewestSegment(opts.FS, filepath.Join(opts.Dir, walDir))
	if err != nil || !ok {
		return 1, err
	}
	return first, nil
}

// Seed is a copy of a leader's state being staged in a follower's data
// directory. Only the follower's process may use the directory meanwhile,
// and the follower's ledger must not be open.
type Seed struct {
	opts  Options
	stage string
	info  SnapshotInfo
	log   *wal.Log
}

// NewSeed starts staging a copy of the leader's state in opts.Dir: it
// writes the snapshot file read from snap, which must hold info.Bytes bytes
// and fail at its end if they do not match what was sent, and creates an
// empty log starting at info.Segment. Anything staged before is discarded.
// The follower's own log and snapshots are left alone until Install.
func NewSeed(opts Options, info SnapshotInfo, snap io.Reader) (*Seed, error) {
	if opts.FS == nil {
		opts.FS = wal.OSFS{}
	}
	if info.Number == 0 || info.Segment == 0 || info.Record < info.Segment {
		return nil, fmt.Errorf("snapshot %d has its record %d outside segment %d", info.Number, info.Record, info.Segment)
	}
	if err := finishSeed(opts.FS, opts.Dir); err != nil {
		return nil, err
	}
	s := &Seed{opts: opts, stage: filepath.Join(opts.Dir, seedDirName), info: info}
	if err := wal.MkdirAll(opts.FS, s.stage); err != nil {
		return nil, err
	}
	if err := s.writeSnapshot(snap); err != nil {
		s.Abort()
		return nil, err
	}
	wopts := wal.Options{SegmentBytes: opts.SegmentBytes, WrapFile: opts.WrapFile, FS: opts.FS}
	logDir := filepath.Join(s.stage, walDir)
	err := wal.Create(logDir, wopts, info.Segment)
	if err == nil {
		s.log, err = wal.Open(logDir, wopts, func(uint64, []byte) error { return nil })
	}
	if err != nil {
		s.Abort()
		return nil, err
	}
	return s, nil
}

func (s *Seed) writeSnapshot(snap io.Reader) error {
	final := filepath.Join(s.stage, snapName(s.info.Number))
	tmp := final + snapTmpSuffix
	f, err := s.opts.FS.OpenFile(tmp, os.O_RDWR|os.O_CREATE|os.O_TRUNC, 0o600)
	if err != nil {
		return err
	}
	n, err := io.Copy(f, snap)
	if err == nil && n != s.info.Bytes {
		err = fmt.Errorf("snapshot %d: got %d bytes, want %d", s.info.Number, n, s.info.Bytes)
	}
	if err == nil {
		err = f.Sync()
	}
	if cerr := f.Close(); err == nil {
		err = cerr
	}
	if err == nil {
		err = s.opts.FS.Rename(tmp, final)
	}
	if err == nil {
		err = s.opts.FS.SyncDir(s.stage)
	}
	return err
}

// Info describes the snapshot being seeded from.
func (s *Seed) Info() SnapshotInfo { return s.info }

// Tail returns where the staged log ends; the leader's bytes continue there.
func (s *Seed) Tail() wal.Tail { return s.log.Tail() }

// Mirror appends bytes of the leader's segment first from offset, as
// wal.Log.Mirror does, and returns the number of records appended.
func (s *Seed) Mirror(first uint64, offset int64, b []byte) (int, error) {
	recs, err := s.log.Mirror(first, offset, b)
	return len(recs), err
}

// Ready reports whether the staged log holds the snapshot's record, so the
// copy can be installed.
func (s *Seed) Ready() bool { return s.log.NextIndex() > s.info.Record }

// Install checks the staged copy by recovering a follower from it, and
// then makes it the follower's data in place of its old log and snapshots.
// A copy that fails the checks is discarded and the old data left as it
// was. The Seed cannot be used afterwards.
func (s *Seed) Install() error {
	if !s.Ready() {
		next := s.log.NextIndex()
		s.Abort()
		return fmt.Errorf("the staged log ends before record %d, snapshot %d's record %d",
			next, s.info.Number, s.info.Record)
	}
	if err := s.log.Close(); err != nil {
		s.Abort()
		return err
	}
	s.log = nil
	topts := s.opts
	topts.Dir, topts.Follower, topts.SnapshotEvery, topts.Metrics = s.stage, true, -1, metrics.New()
	trial, err := Open(topts)
	if err != nil {
		s.Abort()
		return fmt.Errorf("the staged copy does not recover: %w", err)
	}
	snap := trial.lastSnap
	trial.Close()
	if snap != s.info.Number {
		s.Abort()
		return fmt.Errorf("the staged copy recovered from snapshot %d, not %d", snap, s.info.Number)
	}
	ready := filepath.Join(s.stage, seedReadyName)
	f, err := s.opts.FS.OpenFile(ready, os.O_RDWR|os.O_CREATE|os.O_TRUNC, 0o600)
	if err == nil {
		err = f.Sync()
		if cerr := f.Close(); err == nil {
			err = cerr
		}
	}
	if err == nil {
		err = s.opts.FS.SyncDir(s.stage)
	}
	if err != nil {
		s.Abort()
		return err
	}
	// Should this fail, READY is durable: the next Open or LogStart
	// finishes the install.
	return finishSeed(s.opts.FS, s.opts.Dir)
}

// Abort discards the staged copy. The follower's own data is untouched.
func (s *Seed) Abort() {
	if s.log != nil {
		s.log.Close()
		s.log = nil
	}
	removeTree(s.opts.FS, s.stage)
	s.opts.FS.SyncDir(s.opts.Dir)
}

// finishSeed completes an install whose READY marker is durable, or removes
// a staging directory without one. See the top of this file.
func finishSeed(fsys wal.FS, dir string) error {
	stage := filepath.Join(dir, seedDirName)
	if _, err := fsys.Stat(stage); errors.Is(err, fs.ErrNotExist) {
		return nil
	} else if err != nil {
		return err
	}
	if _, err := fsys.Stat(filepath.Join(stage, seedReadyName)); errors.Is(err, fs.ErrNotExist) {
		if err := removeTree(fsys, stage); err != nil {
			return err
		}
		return fsys.SyncDir(dir)
	} else if err != nil {
		return err
	}
	stagedLog := filepath.Join(stage, walDir)
	if _, err := fsys.Stat(stagedLog); err == nil {
		// The old copy goes first; until the rename below the staged log
		// is still in seed/, so redoing this never removes the new one.
		if err := removeTree(fsys, filepath.Join(dir, walDir)); err != nil {
			return err
		}
		if err := removeIfExists(fsys, filepath.Join(dir, legacyLogName)); err != nil {
			return err
		}
		nums, tmps, err := scanSnapshots(fsys, dir)
		if err != nil {
			return err
		}
		for _, n := range nums {
			tmps = append(tmps, snapName(n))
		}
		for _, name := range tmps {
			if err := removeIfExists(fsys, filepath.Join(dir, name)); err != nil {
				return err
			}
		}
		if err := fsys.SyncDir(dir); err != nil {
			return err
		}
		if err := fsys.Rename(stagedLog, filepath.Join(dir, walDir)); err != nil {
			return err
		}
		if err := fsys.SyncDir(dir); err != nil {
			return err
		}
	} else if !errors.Is(err, fs.ErrNotExist) {
		return err
	}
	ents, err := fsys.ReadDir(stage)
	if err != nil {
		return err
	}
	for _, e := range ents {
		if strings.HasPrefix(e.Name(), snapPrefix) && strings.HasSuffix(e.Name(), snapSuffix) {
			if err := fsys.Rename(filepath.Join(stage, e.Name()), filepath.Join(dir, e.Name())); err != nil {
				return err
			}
		}
	}
	if err := fsys.SyncDir(dir); err != nil {
		return err
	}
	if err := removeTree(fsys, stage); err != nil {
		return err
	}
	return fsys.SyncDir(dir)
}

func removeIfExists(fsys wal.FS, name string) error {
	if err := fsys.Remove(name); err != nil && !errors.Is(err, fs.ErrNotExist) {
		return err
	}
	return nil
}

// removeTree removes name and, if it is a directory, everything in it. A
// name that does not exist is not an error.
func removeTree(fsys wal.FS, name string) error {
	st, err := fsys.Stat(name)
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	if st.IsDir() {
		ents, err := fsys.ReadDir(name)
		if err != nil {
			return err
		}
		for _, e := range ents {
			if err := removeTree(fsys, filepath.Join(name, e.Name())); err != nil {
				return err
			}
		}
	}
	return removeIfExists(fsys, name)
}
