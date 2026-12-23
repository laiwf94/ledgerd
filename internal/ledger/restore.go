package ledger

// Point-in-time restore. A backup (backup.go) holds a snapshot and the log
// from the segment holding the snapshot's record to the backup's last
// record, so it can rebuild the ledger as it stood at any record from the
// snapshot's on: the snapshot, then the log replayed up to that record.
// Every prefix of the log that ends on a record boundary is a state the
// ledger was in, because each record is one whole command applied at once,
// and recovery already rebuilds the state from exactly such a prefix after
// a crash.
//
// Restore builds that prefix as a new data directory: the backup's files
// checked against its manifest, the snapshot copied as it is, the segments
// before the chosen record copied whole and the one holding it cut just
// after its line, without its seal, so it becomes the newest segment and
// takes appends again. Nothing is re-encoded, so the hash chain, the
// snapshot's link to its record and every checksum stay as the ledger wrote
// them. The new directory is then checked by Verify, and kept only when it
// is sound and ends at the chosen record.
//
// A target is a log record (the seq a response's Ledger-Seq header and
// /readyz report) or a time: the ledger as of a time keeps every record up
// to the first one written after it. Records carry the time the writer gave
// them, so the cut is exact when the backup holds a record written after
// that time; when it does not, the backup ends first and the restore
// reaches the backup's last record and says so (RestoreResult.Exact).
//
// The source is one backup directory or a directory of backups of the same
// ledger, such as LEDGERD_BACKUP_DIR; from a directory of backups Restore
// takes the one that reaches furthest towards the target and, of those, the
// one with the least log to replay.

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"sort"
	"time"

	"github.com/laiwf94/ledgerd/internal/wal"
)

var (
	// ErrBackupDamaged means a backup's manifest or files are not what its
	// manifest says.
	ErrBackupDamaged = errors.New("the backup is damaged")
	// ErrNoBackup means the source holds no finished backup.
	ErrNoBackup = errors.New("no backup found")
	// ErrRestoreUnreachable means no backup reaches the target.
	ErrRestoreUnreachable = errors.New("no backup reaches the restore target")
	// ErrRestoreDir means the directory to restore into already exists.
	ErrRestoreDir = errors.New("the restore directory already exists")
	// ErrRestoreUnsound means the restored directory did not verify as sound;
	// the directory was removed and the report is in the result.
	ErrRestoreUnsound = errors.New("the restored directory does not verify")
)

// RestoreTarget is the point a restore rebuilds. The zero value is the
// newest point the backups hold.
type RestoreTarget struct {
	// Seq, when not 0, is the last log record to restore.
	Seq uint64
	// Time, when not zero, restores every record written at or before it,
	// up to the first written after it.
	Time time.Time
}

// RestoreResult describes a finished restore.
type RestoreResult struct {
	Dir    string `json:"dir"`
	Backup string `json:"backup"` // the backup directory restored from
	// Record is the last log record restored: the restored ledger's position.
	// RecordTime is the time it was written (zero for the log's header).
	Record     uint64    `json:"record"`
	RecordTime time.Time `json:"record_time,omitzero"`
	// Exact is false only for a time target the backup ends before: the
	// restore reached the backup's last record, and records written after it
	// and before the target time, if there were any, are not in the backup.
	Exact bool `json:"exact"`
	// From and To are the records the backup can be restored to.
	From uint64 `json:"from"`
	To   uint64 `json:"to"`
	// Snapshot is the number of the snapshot restored, 0 when replay starts
	// at the first record.
	Snapshot uint64 `json:"snapshot,omitempty"`
	Segments int    `json:"segments"`
	Bytes    int64  `json:"bytes"`
	// Skipped lists the backups in a directory of backups that could not be
	// read, with why.
	Skipped []string      `json:"skipped,omitempty"`
	Verify  *VerifyReport `json:"verify"`
}

// candidate is one backup a restore could start from.
type candidate struct {
	dir string
	m   *BackupManifest
	// cut is the record the restore would end at, and exact whether the
	// backup shows that it is the target's record.
	cut   uint64
	exact bool
}

// from is the first record the backup can be restored to.
func (c *candidate) from() uint64 {
	if c.m.Snapshot != nil {
		return c.m.Snapshot.Record
	}
	return 1
}

// Restore builds a data directory in dir, which must not exist yet (its
// parent must), holding the ledger as it stood at the target, from the
// backup in src or the best of the backups in the directory src, then
// verifies it. On failure dir is removed; when the failure is the verify
// itself, the error is ErrRestoreUnsound and the result carries the report.
func Restore(src, dir string, to RestoreTarget) (*RestoreResult, error) {
	if to.Seq != 0 && !to.Time.IsZero() {
		return nil, errors.New("restore to a record or to a time, not both")
	}
	cands, skipped, err := findBackups(src)
	if err != nil {
		return nil, err
	}
	best, err := chooseBackup(cands, to)
	if err != nil {
		return nil, err
	}
	if err := checkBackup(best.dir, best.m); err != nil {
		return nil, err
	}
	if err := os.Mkdir(dir, 0o700); err != nil {
		if errors.Is(err, fs.ErrExist) {
			return nil, fmt.Errorf("%w: %s", ErrRestoreDir, dir)
		}
		return nil, err
	}
	res := &RestoreResult{Dir: dir, Backup: best.dir, Record: best.cut, Exact: best.exact,
		From: best.from(), To: best.m.LastRecord, Skipped: skipped}
	if err := restoreFiles(best, dir, res); err != nil {
		os.RemoveAll(dir)
		return nil, err
	}
	rep, err := Verify(dir)
	if err != nil {
		os.RemoveAll(dir)
		return nil, fmt.Errorf("verifying %s: %w", dir, err)
	}
	res.Verify = rep
	if rep.Status != StatusSound {
		os.RemoveAll(dir)
		return res, fmt.Errorf("%w: %s", ErrRestoreUnsound, rep.Status)
	}
	if end := rep.Log.NextIndex; rep.Log.Empty || end != best.cut+1 {
		os.RemoveAll(dir)
		return res, fmt.Errorf("%w: its log ends before record %d, the restore cut it after record %d", ErrRestoreUnsound, end, best.cut)
	}
	return res, nil
}

// findBackups reads the backup in src, or every backup in the directories
// directly inside src. A directory without a manifest is an unfinished
// backup and is passed over; one whose manifest is bad is named in skipped.
func findBackups(src string) (cands []*candidate, skipped []string, err error) {
	m, err := readBackupManifest(src)
	switch {
	case err == nil:
		return []*candidate{{dir: src, m: m}}, nil, nil
	case !errors.Is(err, fs.ErrNotExist):
		return nil, nil, err
	}
	entries, err := os.ReadDir(src)
	if err != nil {
		return nil, nil, err
	}
	for _, e := range entries {
		if !e.IsDir() {
			continue
		}
		dir := filepath.Join(src, e.Name())
		m, err := readBackupManifest(dir)
		switch {
		case err == nil:
			cands = append(cands, &candidate{dir: dir, m: m})
		case errors.Is(err, fs.ErrNotExist):
		default:
			skipped = append(skipped, err.Error())
		}
	}
	if len(cands) == 0 {
		return nil, skipped, fmt.Errorf("%w in %s", ErrNoBackup, src)
	}
	return cands, skipped, nil
}

// readBackupManifest reads dir's backup.json and checks that it describes a
// backup Restore can use: a log that follows on from segment to segment and
// holds the snapshot's record, with every file where the layout puts it.
func readBackupManifest(dir string) (*BackupManifest, error) {
	raw, err := os.ReadFile(filepath.Join(dir, BackupManifestName))
	if err != nil {
		return nil, err
	}
	bad := func(format string, args ...any) error {
		return fmt.Errorf("%w: %s: %s", ErrBackupDamaged, dir, fmt.Sprintf(format, args...))
	}
	var m BackupManifest
	if err := json.Unmarshal(raw, &m); err != nil {
		return nil, bad("%s: %v", BackupManifestName, err)
	}
	if m.Format != BackupFormat {
		return nil, bad("format %q, this version reads %q", m.Format, BackupFormat)
	}
	if len(m.Segments) == 0 {
		return nil, bad("no log segments")
	}
	for i, s := range m.Segments {
		if want := walDir + "/" + wal.SegmentName(s.First); s.Path != want {
			return nil, bad("segment %d is at %q, not %q", s.First, s.Path, want)
		}
		if i < len(m.Segments)-1 && !s.Sealed {
			return nil, bad("segment %d is not sealed but the log goes on after it", s.First)
		}
		if i > 0 {
			if p := m.Segments[i-1]; s.First != p.First+p.Records {
				return nil, bad("segment %d does not follow segment %d of %d records", s.First, p.First, p.Records)
			}
		}
	}
	last := m.Segments[len(m.Segments)-1]
	if m.FirstRecord != m.Segments[0].First || m.LastRecord != last.First+last.Records-1 || m.LastRecord < m.FirstRecord {
		return nil, bad("records %d to %d, the segments hold %d to %d", m.FirstRecord, m.LastRecord, m.Segments[0].First, last.First+last.Records-1)
	}
	if s := m.Snapshot; s != nil {
		if s.Number == 0 || s.Path != snapName(s.Number) {
			return nil, bad("snapshot %d is at %q", s.Number, s.Path)
		}
		if s.Record < m.FirstRecord || s.Record > m.LastRecord {
			return nil, bad("snapshot %d's record %d is outside records %d to %d", s.Number, s.Record, m.FirstRecord, m.LastRecord)
		}
	} else if m.FirstRecord != 1 {
		return nil, bad("no snapshot, and the log starts at record %d", m.FirstRecord)
	}
	return &m, nil
}

// chooseBackup works out where each backup would cut the log and returns
// the one that gets furthest, preferring of those the one with the least log
// to replay.
func chooseBackup(cands []*candidate, to RestoreTarget) (*candidate, error) {
	// Newest first, so a time target is scanned in the backups most likely
	// to reach it, and older ones that cannot do better are not read.
	sort.Slice(cands, func(i, j int) bool {
		a, b := cands[i].m, cands[j].m
		if a.LastRecord != b.LastRecord {
			return a.LastRecord > b.LastRecord
		}
		return cands[i].from() > cands[j].from()
	})
	var best *candidate
	for _, c := range cands {
		if best != nil && c.m.LastRecord < best.cut {
			break
		}
		switch {
		case to.Seq != 0:
			if to.Seq < c.from() || to.Seq > c.m.LastRecord {
				continue
			}
			c.cut, c.exact = to.Seq, true
		case !to.Time.IsZero():
			cut, exact, err := timeCut(c, to.Time)
			if err != nil {
				return nil, err
			}
			if cut == 0 {
				continue
			}
			c.cut, c.exact = cut, exact
		default:
			c.cut, c.exact = c.m.LastRecord, true
		}
		if best == nil || c.cut > best.cut || (c.cut == best.cut && c.from() > best.from()) {
			best = c
		}
	}
	if best != nil {
		return best, nil
	}
	held := ""
	for i, c := range cands {
		if i > 0 {
			held += ", "
		}
		held += fmt.Sprintf("%s holds records %d to %d", filepath.Base(c.dir), c.from(), c.m.LastRecord)
	}
	if to.Seq != 0 {
		return nil, fmt.Errorf("%w: record %d (%s)", ErrRestoreUnreachable, to.Seq, held)
	}
	return nil, fmt.Errorf("%w: every backup starts after %s (%s)", ErrRestoreUnreachable, to.Time.Format(time.RFC3339Nano), held)
}

// recordTime is the part of a log record a time target needs.
type recordTime struct {
	Time time.Time `json:"time"`
}

// timeCut scans a backup's log from the first record it can be restored to
// and returns the last record before the first one written after t, and
// whether such a record exists in the backup (exact). It returns 0 when no
// record written at or before t is one the backup can be restored to.
func timeCut(c *candidate, t time.Time) (cut uint64, exact bool, err error) {
	start := c.from()
	for _, s := range c.m.Segments {
		if s.First+s.Records <= start {
			continue
		}
		f, err := os.Open(filepath.Join(c.dir, filepath.FromSlash(s.Path)))
		if err != nil {
			return 0, false, err
		}
		err = wal.ScanRecords(f, s.First, func(index uint64, p []byte, _ int64) (bool, error) {
			if index < start {
				return true, nil
			}
			var r recordTime
			if err := json.Unmarshal(p, &r); err != nil {
				return false, fmt.Errorf("record %d: %v", index, err)
			}
			if r.Time.After(t) {
				exact = true
				return false, nil
			}
			// The log's header carries no time: a time before every
			// command is not a point the backup shows, rather than an
			// empty ledger.
			if !r.Time.IsZero() {
				cut = index
			}
			return true, nil
		})
		f.Close()
		if err != nil {
			return 0, false, fmt.Errorf("%w: %s: segment %d: %v", ErrBackupDamaged, c.dir, s.First, err)
		}
		if exact {
			return cut, true, nil
		}
	}
	return cut, false, nil
}

// checkBackup reads every file the manifest lists and compares its length
// and both checksums.
func checkBackup(dir string, m *BackupManifest) error {
	var files []BackupFile
	if m.Snapshot != nil {
		files = append(files, m.Snapshot.BackupFile)
	}
	for _, s := range m.Segments {
		files = append(files, s.BackupFile)
	}
	var total int64
	for _, bf := range files {
		f, err := os.Open(filepath.Join(dir, filepath.FromSlash(bf.Path)))
		if err != nil {
			return fmt.Errorf("%w: %v", ErrBackupDamaged, err)
		}
		c := crc32.New(snapCRC)
		s := sha256.New()
		n, err := io.CopyBuffer(io.MultiWriter(c, s), f, make([]byte, 256<<10))
		f.Close()
		if err != nil {
			return fmt.Errorf("reading %s: %w", bf.Path, err)
		}
		if n != bf.Bytes || fmt.Sprintf("%08x", c.Sum32()) != bf.CRC32C || hexSum(s) != bf.SHA256 {
			return fmt.Errorf("%w: %s: %s is %d bytes with crc32c %08x, the manifest says %d bytes with crc32c %s",
				ErrBackupDamaged, dir, bf.Path, n, c.Sum32(), bf.Bytes, bf.CRC32C)
		}
		total += n
	}
	if total != m.Bytes {
		return fmt.Errorf("%w: %s: the files hold %d bytes, the manifest says %d", ErrBackupDamaged, dir, total, m.Bytes)
	}
	return nil
}

// restoreFiles lays the backup out in dir up to c.cut: the snapshot, the
// segments before the one holding c.cut whole, and that one cut after it.
func restoreFiles(c *candidate, dir string, res *RestoreResult) error {
	ctx := context.Background()
	if s := c.m.Snapshot; s != nil {
		f, err := os.Open(filepath.Join(c.dir, s.Path))
		if err != nil {
			return err
		}
		_, err = copyBackupFile(ctx, dir, s.Path, f)
		f.Close()
		if err != nil {
			return err
		}
		res.Snapshot, res.Bytes = s.Number, s.Bytes
	}
	walPath := filepath.Join(dir, walDir)
	if err := os.Mkdir(walPath, 0o700); err != nil {
		return err
	}
	var firsts []uint64
	for _, s := range c.m.Segments {
		f, err := os.Open(filepath.Join(c.dir, filepath.FromSlash(s.Path)))
		if err != nil {
			return err
		}
		name := wal.SegmentName(s.First)
		var r io.Reader = f
		last := c.cut < s.First+s.Records
		if last {
			end, at, err := recordEnd(f, s.First, c.cut)
			if err == nil {
				_, err = f.Seek(0, io.SeekStart)
			}
			if err != nil {
				f.Close()
				return fmt.Errorf("%w: %s: segment %d: %v", ErrBackupDamaged, c.dir, s.First, err)
			}
			r, res.RecordTime = io.LimitReader(f, end), at
		}
		cp, err := copyBackupFile(ctx, walPath, name, r)
		f.Close()
		if err != nil {
			return err
		}
		firsts = append(firsts, s.First)
		res.Segments++
		res.Bytes += cp.Bytes
		if last {
			break
		}
	}
	if err := writeSynced(filepath.Join(walPath, wal.ManifestName), wal.EncodeManifest(firsts)); err != nil {
		return err
	}
	if err := syncDir(walPath); err != nil {
		return err
	}
	return syncDir(dir)
}

// recordEnd returns the offset just past record index in the segment f,
// whose first record is first, and the time the record was written.
func recordEnd(f io.Reader, first, index uint64) (end int64, at time.Time, err error) {
	end = -1
	err = wal.ScanRecords(f, first, func(i uint64, p []byte, e int64) (bool, error) {
		if i < index {
			return true, nil
		}
		var r recordTime
		if err := json.Unmarshal(p, &r); err != nil {
			return false, fmt.Errorf("record %d: %v", i, err)
		}
		end, at = e, r.Time
		return false, nil
	})
	if err == nil && end < 0 {
		err = fmt.Errorf("record %d is not in the segment", index)
	}
	return end, at, err
}
