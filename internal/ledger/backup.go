package ledger

// Online backups. A backup is what recovery needs and nothing more: the
// newest snapshot file and the log segments from the one holding that
// snapshot's record to the end of the log as it stood when each was read,
// copied byte for byte, plus a manifest that lists every file with its
// length and checksums. The copy is laid out as a data directory:
//
//	<dir>/snapshot-<n>.snap     the snapshot, as the ledger wrote it
//	<dir>/wal/MANIFEST          the log's own manifest, naming the segments copied
//	<dir>/wal/<first>.seg       each segment, sealed ones whole, the newest up to its length
//	<dir>/backup.json           what was copied (BackupManifest), written last
//
// so `ledgerd verify` and Open accept it as they accept the ledger's own
// directory, and recovery from it starts at that snapshot exactly as the
// ledger itself would.
//
// Nothing waits for the backup. Segment files never change once sealed and
// the newest one only grows by whole, durable batches, so a copy bounded by
// a segment's length when it was opened holds whole records (wal.ReadSegment);
// snapshot files never change once written. The only thing that could pull
// a file out from under the copy is the drop of segments behind the oldest
// kept snapshot, so a backup pins the log first: while it runs, no segment
// holding records from the copy's start on is dropped. A leader first asks
// the writer for a fresh snapshot, so the copy's log tail is short and a
// restore replays little; the writer marks it between two batches, as it
// marks every snapshot, and the backup writes the file itself.

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"hash"
	"hash/crc32"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"time"

	"github.com/laiwf94/ledgerd/internal/wal"
)

// BackupFormat names the layout of a backup directory and its manifest.
const BackupFormat = "ledgerd-backup 1"

// BackupManifestName is the manifest's file name in a backup directory.
const BackupManifestName = "backup.json"

// ErrBackupTarget means the directory given for a backup already exists.
var ErrBackupTarget = errors.New("the backup directory already exists")

// BackupFile is one file of a backup, with its length and checksums.
type BackupFile struct {
	// Path is the file's path in the backup directory, with forward slashes.
	Path   string `json:"path"`
	Bytes  int64  `json:"bytes"`
	CRC32C string `json:"crc32c"`
	SHA256 string `json:"sha256"`
}

// BackupSnapshot is the snapshot a backup holds.
type BackupSnapshot struct {
	BackupFile
	// Number is the snapshot's number; Record the index of its log record.
	Number uint64 `json:"number"`
	Record uint64 `json:"record"`
}

// BackupSegment is one log segment a backup holds.
type BackupSegment struct {
	BackupFile
	// First is the index of the segment's first record and Records how many
	// it holds; Sealed is false for the last, which was still taking appends.
	First   uint64 `json:"first"`
	Records uint64 `json:"records"`
	Sealed  bool   `json:"sealed"`
}

// BackupManifest describes a backup: written last, as backup.json, so a
// directory without one is not a finished backup.
type BackupManifest struct {
	Format string    `json:"format"`
	Start  time.Time `json:"started_at"`
	End    time.Time `json:"finished_at"`
	// Snapshot is nil when the ledger had none (snapshots turned off, or
	// none written yet): the log then starts at record 1.
	Snapshot *BackupSnapshot `json:"snapshot"`
	// FirstRecord and LastRecord are the first and last log records the
	// backup holds; a restore can reach any record from the snapshot's on.
	FirstRecord uint64          `json:"first_record"`
	LastRecord  uint64          `json:"last_record"`
	Segments    []BackupSegment `json:"segments"`
	// Epoch is the ledger's epoch when the backup started.
	Epoch uint64 `json:"epoch"`
	// Bytes is the total of every file's length.
	Bytes int64 `json:"bytes"`
}

// logPin keeps segments holding records from at on in place.
type logPin struct{ at uint64 }

// pinLog stops segment drops from removing any segment that holds records
// from at on, until release.
func (l *Ledger) pinLog(at uint64) (p *logPin, release func()) {
	l.dropMu.Lock()
	p = &logPin{at: at}
	l.pins[p] = struct{}{}
	l.dropMu.Unlock()
	return p, func() {
		l.dropMu.Lock()
		delete(l.pins, p)
		l.dropMu.Unlock()
	}
}

func (l *Ledger) movePin(p *logPin, at uint64) {
	l.dropMu.Lock()
	p.at = at
	l.dropMu.Unlock()
}

// backupSnapshot marks a snapshot for a backup. Only the writer calls it,
// between batches; the caller holds the snapIdle token. It returns nil when
// the newest snapshot already covers every record, or none can be written.
func (l *Ledger) backupSnapshot() *snapshot {
	if l.sinceSnap == 0 && l.lastSnap > 0 {
		return nil
	}
	return l.markSnapshot()
}

// freshSnapshot has the writer mark a snapshot and writes it. A follower
// writes snapshots only where its leader's log has them, and a ledger with
// snapshots turned off writes none, so for those it does nothing.
func (l *Ledger) freshSnapshot(ctx context.Context) error {
	if l.follower.Load() || l.opts.SnapshotEvery < 0 {
		return nil
	}
	select {
	case <-l.snapIdle:
	case <-ctx.Done():
		return ctx.Err()
	case <-l.done:
		return ErrClosed
	}
	defer func() { l.snapIdle <- struct{}{} }()
	reply := make(chan *snapshot, 1)
	select {
	case l.snapReq <- reply:
	case <-ctx.Done():
		return ctx.Err()
	case <-l.done:
		return ErrClosed
	}
	if s := <-reply; s != nil {
		l.saveSnapshot(s)
	}
	return nil
}

// Backup copies the ledger into dir, which must not exist yet (its parent
// must), while the ledger keeps serving reads and writes, and returns the
// manifest it wrote last. Every file and directory is synced before the
// manifest is written, and the manifest is synced before Backup returns.
// On failure, dir is removed.
func (l *Ledger) Backup(ctx context.Context, dir string) (*BackupManifest, error) {
	if l.log == nil {
		return nil, ErrNoLog
	}
	if err := l.unavailable(); err != nil {
		return nil, err
	}
	if err := os.Mkdir(dir, 0o700); err != nil {
		if errors.Is(err, fs.ErrExist) {
			return nil, fmt.Errorf("%w: %s", ErrBackupTarget, dir)
		}
		return nil, err
	}
	m, err := l.backup(ctx, dir)
	if err != nil {
		os.RemoveAll(dir)
		return nil, err
	}
	return m, nil
}

func (l *Ledger) backup(ctx context.Context, dir string) (*BackupManifest, error) {
	m := &BackupManifest{Format: BackupFormat, Start: time.Now().UTC(), Epoch: l.epoch.Load()}
	// Nothing from the oldest segment on is dropped while the backup runs;
	// the pin moves up to the snapshot's segment once it is chosen.
	pin, release := l.pinLog(l.log.FirstIndex())
	defer release()
	if err := l.freshSnapshot(ctx); err != nil {
		return nil, err
	}
	first := l.log.FirstIndex()
	info, snap, err := l.OpenSnapshot()
	switch {
	case err == nil:
		defer snap.Close()
		first = info.Segment
		l.movePin(pin, first)
		f, err := copyBackupFile(ctx, dir, snapName(info.Number), snap)
		if err != nil {
			return nil, err
		}
		if f.Bytes != info.Bytes || f.crc != info.CRC {
			return nil, fmt.Errorf("snapshot %d changed while it was copied: %d bytes, crc32c %08x, expected %d and %08x",
				info.Number, f.Bytes, f.crc, info.Bytes, info.CRC)
		}
		m.Snapshot = &BackupSnapshot{BackupFile: f.BackupFile, Number: info.Number, Record: info.Record}
		m.Bytes += f.Bytes
	case errors.Is(err, ErrNoSnapshot):
		if first != 1 {
			return nil, fmt.Errorf("the log starts at record %d and no snapshot covers the records before it", first)
		}
	default:
		return nil, err
	}

	walPath := filepath.Join(dir, walDir)
	if err := os.Mkdir(walPath, 0o700); err != nil {
		return nil, err
	}
	var firsts []uint64
	for {
		si, body, err := l.log.ReadSegment(first, 0)
		if err != nil {
			return nil, fmt.Errorf("reading log segment %d: %w", first, err)
		}
		f, err := copyBackupFile(ctx, walPath, wal.SegmentName(first), body)
		body.Close()
		if err != nil {
			return nil, err
		}
		if f.Bytes != si.Bytes || f.crc != si.CRC {
			return nil, fmt.Errorf("log segment %d does not match the log: %d bytes, crc32c %08x, expected %d and %08x",
				first, f.Bytes, f.crc, si.Bytes, si.CRC)
		}
		f.Path = walDir + "/" + f.Path
		m.Segments = append(m.Segments, BackupSegment{BackupFile: f.BackupFile, First: si.First, Records: si.Records, Sealed: si.Sealed})
		m.Bytes += f.Bytes
		firsts = append(firsts, si.First)
		if !si.Sealed {
			break
		}
		// Sealed since it was listed: the log goes on in the next segment.
		first = si.First + si.Records
	}
	if err := writeSynced(filepath.Join(walPath, wal.ManifestName), wal.EncodeManifest(firsts)); err != nil {
		return nil, err
	}
	if err := syncDir(walPath); err != nil {
		return nil, err
	}
	last := m.Segments[len(m.Segments)-1]
	m.FirstRecord = m.Segments[0].First
	m.LastRecord = last.First + last.Records - 1
	if m.Snapshot != nil && m.LastRecord < m.Snapshot.Record {
		return nil, fmt.Errorf("the log copied ends at record %d, before snapshot %d's record %d", m.LastRecord, m.Snapshot.Number, m.Snapshot.Record)
	}
	m.End = time.Now().UTC()
	b, err := json.MarshalIndent(m, "", "  ")
	if err != nil {
		return nil, err
	}
	if err := writeSynced(filepath.Join(dir, BackupManifestName), append(b, '\n')); err != nil {
		return nil, err
	}
	if err := syncDir(dir); err != nil {
		return nil, err
	}
	return m, nil
}

// copied is a file copied into a backup.
type copied struct {
	BackupFile
	crc uint32
}

// copyBackupFile writes r to dir/name (which must not exist), syncs it and returns
// its length and checksums. It stops when ctx is done.
func copyBackupFile(ctx context.Context, dir, name string, r io.Reader) (copied, error) {
	f, err := os.OpenFile(filepath.Join(dir, name), os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return copied{}, err
	}
	c := crc32.New(snapCRC)
	s := sha256.New()
	n, err := io.CopyBuffer(io.MultiWriter(f, c, s), ctxReader{ctx, r}, make([]byte, 256<<10))
	if err == nil {
		err = f.Sync()
	}
	if cerr := f.Close(); err == nil {
		err = cerr
	}
	if err != nil {
		return copied{}, fmt.Errorf("copying %s: %w", name, err)
	}
	return copied{BackupFile: BackupFile{Path: name, Bytes: n, CRC32C: fmt.Sprintf("%08x", c.Sum32()), SHA256: hexSum(s)}, crc: c.Sum32()}, nil
}

func hexSum(h hash.Hash) string { return hex.EncodeToString(h.Sum(nil)) }

// ctxReader fails reads once ctx is done.
type ctxReader struct {
	ctx context.Context
	r   io.Reader
}

func (c ctxReader) Read(p []byte) (int, error) {
	if err := c.ctx.Err(); err != nil {
		return 0, err
	}
	return c.r.Read(p)
}

func writeSynced(path string, b []byte) error {
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return err
	}
	_, err = f.Write(b)
	if err == nil {
		err = f.Sync()
	}
	if cerr := f.Close(); err == nil {
		err = cerr
	}
	return err
}

func syncDir(dir string) error { return wal.OSFS{}.SyncDir(dir) }
