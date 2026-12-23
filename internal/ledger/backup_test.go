package ledger

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"hash/crc32"
	"io/fs"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// checkBackupFiles reads every file a manifest lists and compares its
// length and checksums, and checks the manifest on disk is the one returned.
func checkBackupFiles(t *testing.T, dir string, m *BackupManifest) {
	t.Helper()
	files := []BackupFile{}
	if m.Snapshot != nil {
		files = append(files, m.Snapshot.BackupFile)
	}
	for _, s := range m.Segments {
		files = append(files, s.BackupFile)
	}
	var total int64
	for _, f := range files {
		b, err := os.ReadFile(filepath.Join(dir, filepath.FromSlash(f.Path)))
		if err != nil {
			t.Fatal(err)
		}
		sum := sha256.Sum256(b)
		if int64(len(b)) != f.Bytes || fmt.Sprintf("%08x", crc32.Checksum(b, snapCRC)) != f.CRC32C || hex.EncodeToString(sum[:]) != f.SHA256 {
			t.Fatalf("%s does not match the manifest: %d bytes", f.Path, len(b))
		}
		total += f.Bytes
	}
	if total != m.Bytes {
		t.Fatalf("manifest says %d bytes, files hold %d", m.Bytes, total)
	}
	raw, err := os.ReadFile(filepath.Join(dir, BackupManifestName))
	if err != nil {
		t.Fatal(err)
	}
	var disk BackupManifest
	if err := json.Unmarshal(raw, &disk); err != nil {
		t.Fatal(err)
	}
	if disk.Format != BackupFormat || disk.LastRecord != m.LastRecord || len(disk.Segments) != len(m.Segments) {
		t.Fatalf("the manifest on disk differs: %+v", disk)
	}
	for i := 1; i < len(m.Segments); i++ {
		if !m.Segments[i-1].Sealed || m.Segments[i].First != m.Segments[i-1].First+m.Segments[i-1].Records {
			t.Fatalf("segments do not follow each other: %+v", m.Segments)
		}
	}
}

// verifiedBackup checks a backup with Verify and opens it: the ledger it
// holds must be sound, at the manifest's last record, and keep every invariant.
func verifiedBackup(t *testing.T, dir string, m *BackupManifest) *Ledger {
	t.Helper()
	checkBackupFiles(t, dir, m)
	rep, err := Verify(dir)
	if err != nil {
		t.Fatal(err)
	}
	if rep.Status != StatusSound {
		t.Fatalf("backup verifies as %s: %v %v", rep.Status, rep.Damage, rep.Repairable)
	}
	// Verify replays from record 1 when the log still has it, otherwise
	// from the backup's snapshot.
	if m.FirstRecord > 1 && rep.ReplayFrom != m.Snapshot.Number {
		t.Fatalf("verify replayed from snapshot %d, the backup holds %d", rep.ReplayFrom, m.Snapshot.Number)
	}
	l, err := Open(Options{Dir: dir, SweepInterval: -1, SnapshotEvery: -1})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { l.Close() })
	if got := l.Position(); got != m.LastRecord {
		t.Fatalf("the backup opens at record %d, its manifest says %d", got, m.LastRecord)
	}
	if v := allChecks(l); len(v) > 0 {
		t.Fatalf("invariants broken in the backup: %v", v)
	}
	return l
}

// A backup taken while writers keep committing is a consistent prefix of
// the log: every writer's transfers are in it up to some point and none
// after, while snapshots and segment drops go on underneath it.
func TestBackupUnderLoad(t *testing.T) {
	e := newEnv(t, true)
	e.opts.SegmentBytes, e.opts.SnapshotEvery = 4096, 25
	e.restart()
	e.standard()
	const writers = 4
	for w := 0; w < writers; w++ {
		e.do(openAcct(fmt.Sprintf("w%d", w), "USD", Credit))
	}
	var stop atomic.Bool
	// Writers commit while each backup is taken, but hold while a finished
	// one is verified and reopened: otherwise the ledger, and with it every
	// snapshot taken each 25 records, grows for as long as the checks take,
	// which on a slow machine runs away.
	var gate sync.RWMutex
	// started counts transfers sent, done those acknowledged.
	var started, done [writers]atomic.Int64
	var wg sync.WaitGroup
	for w := 0; w < writers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			acct := fmt.Sprintf("w%d", w)
			for !stop.Load() {
				gate.RLock()
				started[w].Add(1)
				_, err := e.l.Do(context.Background(), move(dr("bank", 1), cr(acct, 1)), nil)
				if err == nil {
					done[w].Add(1)
				}
				gate.RUnlock()
				if err != nil {
					t.Error(err)
					return
				}
			}
		}()
	}
	t.Cleanup(func() { stop.Store(true); wg.Wait() })
	base := t.TempDir()
	prev := make([]int64, writers)
	dropped := false
	for i := 0; i < 6; i++ {
		// Let the writers get ahead, so each backup has new records and the
		// log rolls and drops segments between and during backups.
		for want := done[0].Load() + 60; done[0].Load() < want; {
			time.Sleep(time.Millisecond)
		}
		acked := make([]int64, writers)
		for w := range acked {
			acked[w] = done[w].Load()
		}
		dir := filepath.Join(base, fmt.Sprintf("b%d", i))
		m, err := e.l.Backup(context.Background(), dir)
		if err != nil {
			t.Fatal(err)
		}
		if m.Snapshot == nil || m.Snapshot.Record < m.FirstRecord || m.LastRecord < m.Snapshot.Record {
			t.Fatalf("backup %d: snapshot %+v outside records %d to %d", i, m.Snapshot, m.FirstRecord, m.LastRecord)
		}
		sent := make([]int64, writers)
		for w := range sent {
			sent[w] = started[w].Load()
		}
		if m.FirstRecord > 1 {
			dropped = true
		}
		func() {
			gate.Lock()
			defer gate.Unlock()
			b := verifiedBackup(t, dir, m)
			for w := 0; w < writers; w++ {
				a, err := b.Account(fmt.Sprintf("w%d", w), 0)
				if err != nil {
					t.Fatal(err)
				}
				got := a.Balance.Posted
				// Everything acknowledged before the backup started, at least
				// what the previous backup held, and nothing not yet sent when
				// it finished.
				if got < acked[w] || got < prev[w] || got > sent[w] {
					t.Fatalf("backup %d: writer %d has %d transfers; acknowledged before it %d, previous backup %d, sent by its end %d",
						i, w, got, acked[w], prev[w], sent[w])
				}
				prev[w] = got
			}
			b.Close()
		}()
	}
	if !dropped {
		t.Fatal("no backup started past a dropped segment; the test does not exercise drops")
	}
	stop.Store(true)
	wg.Wait()
	e.invariants()
}

// While a backup holds its pin, snapshots go on but no segment it needs is
// dropped; once it is released the next snapshot drops them.
func TestBackupPinKeepsSegments(t *testing.T) {
	e := newEnv(t, true)
	e.opts.SegmentBytes, e.opts.SnapshotEvery = 2048, 20
	e.restart()
	e.standard()
	first := e.l.log.FirstIndex()
	_, release := e.l.pinLog(first)
	for i := 0; i < 300; i++ {
		e.do(move(dr("bank", 1), cr("alice", 1)))
	}
	waitSnapshots(e.l)
	if got := e.l.log.FirstIndex(); got != first {
		t.Fatalf("pinned at %d, the log now starts at %d", first, got)
	}
	release()
	for i := 0; i < 60; i++ {
		e.do(move(dr("bank", 1), cr("alice", 1)))
	}
	waitSnapshots(e.l)
	if got := e.l.log.FirstIndex(); got == first {
		t.Fatalf("released, but the log still starts at %d", got)
	}
}

// A leader asks for a fresh snapshot, so the backup's snapshot is at the
// end of the log; a second backup with nothing written since takes none.
func TestBackupTakesFreshSnapshot(t *testing.T) {
	e := newEnv(t, true)
	e.opts.SnapshotEvery = 1_000_000
	e.restart()
	e.standard()
	for i := 0; i < 50; i++ {
		e.do(move(dr("bank", 1), cr("alice", 1)))
	}
	base := t.TempDir()
	m1, err := e.l.Backup(context.Background(), filepath.Join(base, "one"))
	if err != nil {
		t.Fatal(err)
	}
	if m1.Snapshot == nil || m1.Snapshot.Record != m1.LastRecord {
		t.Fatalf("the snapshot is not at the end of the backup's log: %+v, last record %d", m1.Snapshot, m1.LastRecord)
	}
	m2, err := e.l.Backup(context.Background(), filepath.Join(base, "two"))
	if err != nil {
		t.Fatal(err)
	}
	if m2.Snapshot.Number != m1.Snapshot.Number || m2.LastRecord != m1.LastRecord {
		t.Fatalf("nothing was written, yet the second backup has snapshot %d at %d, the first %d at %d",
			m2.Snapshot.Number, m2.LastRecord, m1.Snapshot.Number, m1.LastRecord)
	}
	b := verifiedBackup(t, filepath.Join(base, "two"), m2)
	a, _ := b.Account("alice", 0)
	if a.Balance.Posted != 50 {
		t.Fatalf("alice has %d in the backup, want 50", a.Balance.Posted)
	}
}

// With snapshots turned off the backup is the whole log from record 1.
func TestBackupWithoutSnapshots(t *testing.T) {
	e := newEnv(t, true)
	e.opts.SegmentBytes, e.opts.SnapshotEvery = 2048, -1
	e.restart()
	e.standard()
	for i := 0; i < 80; i++ {
		e.do(move(dr("bank", 1), cr("bob", 1)))
	}
	dir := filepath.Join(t.TempDir(), "b")
	m, err := e.l.Backup(context.Background(), dir)
	if err != nil {
		t.Fatal(err)
	}
	if m.Snapshot != nil || m.FirstRecord != 1 || len(m.Segments) < 2 {
		t.Fatalf("snapshot %+v, first record %d, %d segments", m.Snapshot, m.FirstRecord, len(m.Segments))
	}
	b := verifiedBackup(t, dir, m)
	a, _ := b.Account("bob", 0)
	if a.Balance.Posted != 80 {
		t.Fatalf("bob has %d in the backup, want 80", a.Balance.Posted)
	}
}

// A follower backs up the leader's log as it has copied it, without a
// snapshot of its own.
func TestBackupFromFollower(t *testing.T) {
	clock := newClock()
	leader := openAt(t, t.TempDir(), clock, func(o *Options) { o.SegmentBytes, o.SnapshotEvery = 4096, 40 })
	f := openFollower(t, t.TempDir(), clock, 0)
	e := &env{t: t, l: leader, clock: clock}
	e.standard()
	for i := 0; i < 200; i++ {
		e.do(move(dr("bank", 1), cr("alice", 1)))
		ship(t, leader, f)
	}
	ship(t, leader, f)
	waitSnapshots(f)
	dir := filepath.Join(t.TempDir(), "b")
	m, err := f.Backup(context.Background(), dir)
	if err != nil {
		t.Fatal(err)
	}
	b := verifiedBackup(t, dir, m)
	a, _ := b.Account("alice", 0)
	if a.Balance.Posted != 200 || m.LastRecord != leader.Position() {
		t.Fatalf("alice has %d at record %d, the leader is at %d", a.Balance.Posted, m.LastRecord, leader.Position())
	}
}

func TestBackupRefusals(t *testing.T) {
	mem := newEnv(t, false)
	if _, err := mem.l.Backup(context.Background(), filepath.Join(t.TempDir(), "b")); !errors.Is(err, ErrNoLog) {
		t.Fatalf("in memory: %v", err)
	}
	e := newEnv(t, true)
	e.standard()
	exists := t.TempDir()
	if _, err := e.l.Backup(context.Background(), exists); !errors.Is(err, ErrBackupTarget) {
		t.Fatalf("existing directory: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	dir := filepath.Join(t.TempDir(), "b")
	if _, err := e.l.Backup(ctx, dir); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancelled: %v", err)
	}
	if _, err := os.Stat(dir); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("a failed backup left its directory: %v", err)
	}
	e.l.Close()
	if _, err := e.l.Backup(context.Background(), dir); err == nil {
		t.Fatal("a closed ledger made a backup")
	}
}
