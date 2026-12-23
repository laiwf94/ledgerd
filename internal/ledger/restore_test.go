package ledger

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// liveHistory records, after each command, the log position it left and what
// alice held there, so a restore to any record can be checked.
type liveHistory struct {
	pos   []uint64
	alice []int64
	at    []time.Time
}

func (h *liveHistory) note(l *Ledger, at time.Time) {
	var bal int64
	if a, err := l.Account("alice", 0); err == nil {
		bal = a.Balance.Posted
	}
	h.pos = append(h.pos, l.Position())
	h.alice = append(h.alice, bal)
	h.at = append(h.at, at)
}

// aliceAt is what alice held at record seq: what the last command at or
// before it left.
func (h *liveHistory) aliceAt(t *testing.T, seq uint64) int64 {
	t.Helper()
	bal, found := int64(0), false
	for i, p := range h.pos {
		if p <= seq {
			bal, found = h.alice[i], true
		}
	}
	if !found {
		t.Fatalf("no command ended at or before record %d", seq)
	}
	return bal
}

// restoreAndOpen restores src to the target in a new directory and opens
// the result, which must be at the record the restore reports and keep
// every invariant.
func restoreAndOpen(t *testing.T, src string, to RestoreTarget) (*RestoreResult, *Ledger) {
	t.Helper()
	dir := filepath.Join(t.TempDir(), "restored")
	res, err := Restore(src, dir, to)
	if err != nil {
		t.Fatalf("restore to %+v: %v", to, err)
	}
	if res.Verify == nil || res.Verify.Status != StatusSound {
		t.Fatalf("restore to %+v: verify %+v", to, res.Verify)
	}
	l, err := Open(Options{Dir: dir, SweepInterval: -1, SnapshotEvery: -1})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { l.Close() })
	if got := l.Position(); got != res.Record {
		t.Fatalf("restore to %+v: the ledger opens at record %d, the restore says %d", to, got, res.Record)
	}
	if v := allChecks(l); len(v) > 0 {
		t.Fatalf("restore to %+v: invariants broken: %v", to, v)
	}
	return res, l
}

func posted(t *testing.T, l *Ledger, id string) int64 {
	t.Helper()
	a, err := l.Account(id, 0)
	if err != nil {
		return 0
	}
	return a.Balance.Posted
}

// A backup of the whole log restores to every record in it and to every
// time a command was written at, and each restored ledger is the live one
// as it stood there.
func TestRestoreToEveryRecordAndTime(t *testing.T) {
	e := newEnv(t, true)
	e.opts.SegmentBytes, e.opts.SnapshotEvery = 2048, -1
	e.restart()
	var h liveHistory
	e.standard()
	h.note(e.l, e.clock.Now())
	for i := 0; i < 60; i++ {
		e.clock.Advance(time.Second)
		e.do(move(dr("bank", int64(i+1)), cr("alice", int64(i+1))))
		h.note(e.l, e.clock.Now())
	}
	src := filepath.Join(t.TempDir(), "b")
	m, err := e.l.Backup(context.Background(), src)
	if err != nil {
		t.Fatal(err)
	}
	if m.Snapshot != nil || m.FirstRecord != 1 || len(m.Segments) < 3 {
		t.Fatalf("want the whole log over several segments: snapshot %+v, first %d, %d segments", m.Snapshot, m.FirstRecord, len(m.Segments))
	}
	for seq := uint64(1); seq <= m.LastRecord; seq++ {
		res, l := restoreAndOpen(t, src, RestoreTarget{Seq: seq})
		if res.Record != seq || !res.Exact || res.From != 1 || res.To != m.LastRecord {
			t.Fatalf("restore to %d: %+v", seq, res)
		}
		if seq >= h.pos[0] {
			if got, want := posted(t, l, "alice"), h.aliceAt(t, seq); got != want {
				t.Fatalf("restored to record %d alice has %d, the live ledger had %d", seq, got, want)
			}
		}
		l.Close()
	}
	// Each command was written a second after the one before, so the
	// ledger as of its time ends at its record.
	for i := range h.pos {
		res, l := restoreAndOpen(t, src, RestoreTarget{Time: h.at[i]})
		if res.Record != h.pos[i] || !res.RecordTime.Equal(h.at[i]) || res.Exact != (i < len(h.pos)-1) {
			t.Fatalf("restore to %s: record %d at %s, exact %v; want record %d", h.at[i], res.Record, res.RecordTime, res.Exact, h.pos[i])
		}
		if got := posted(t, l, "alice"); got != h.alice[i] {
			t.Fatalf("restored to %s alice has %d, the live ledger had %d", h.at[i], got, h.alice[i])
		}
		// Half a second later is still the same point.
		res2, l2 := restoreAndOpen(t, src, RestoreTarget{Time: h.at[i].Add(500 * time.Millisecond)})
		if res2.Record != h.pos[i] {
			t.Fatalf("restore to half a second after %s ends at %d, want %d", h.at[i], res2.Record, h.pos[i])
		}
		l.Close()
		l2.Close()
	}
	// No target is the backup's last record.
	res, l := restoreAndOpen(t, src, RestoreTarget{})
	if res.Record != m.LastRecord || posted(t, l, "alice") != h.alice[len(h.alice)-1] {
		t.Fatalf("restore to the end: %+v", res)
	}
}

// A restore cut inside a sealed segment leaves that segment as the newest,
// without its seal: the restored ledger takes writes, survives a restart
// and still verifies.
func TestRestoredLedgerTakesWrites(t *testing.T) {
	e := newEnv(t, true)
	e.opts.SegmentBytes, e.opts.SnapshotEvery = 2048, -1
	e.restart()
	e.standard()
	for i := 0; i < 40; i++ {
		e.do(move(dr("bank", 1), cr("alice", 1)))
	}
	src := filepath.Join(t.TempDir(), "b")
	m, err := e.l.Backup(context.Background(), src)
	if err != nil {
		t.Fatal(err)
	}
	seg := m.Segments[1]
	if !seg.Sealed || seg.Records < 3 {
		t.Fatalf("want a sealed second segment of several records: %+v", seg)
	}
	cut := seg.First + seg.Records/2
	dir := filepath.Join(t.TempDir(), "r")
	res, err := Restore(src, dir, RestoreTarget{Seq: cut})
	if err != nil {
		t.Fatal(err)
	}
	if res.Segments != 2 {
		t.Fatalf("restored %d segments, want 2", res.Segments)
	}
	clock := newClock()
	clock.Advance(24 * time.Hour)
	l := openAt(t, dir, clock, func(o *Options) { o.SegmentBytes = 2048 })
	before := posted(t, l, "alice")
	for i := 0; i < 30; i++ {
		if _, err := l.Do(context.Background(), move(dr("bank", 1), cr("alice", 1)), nil); err != nil {
			t.Fatal(err)
		}
	}
	if err := l.Close(); err != nil {
		t.Fatal(err)
	}
	rep, err := Verify(dir)
	if err != nil {
		t.Fatal(err)
	}
	if rep.Status != StatusSound || rep.Log.NextIndex != cut+31 {
		t.Fatalf("after writes the restored ledger verifies %s at %d: %v %v", rep.Status, rep.Log.NextIndex, rep.Damage, rep.Repairable)
	}
	l = openAt(t, dir, clock, nil)
	if got := posted(t, l, "alice"); got != before+30 {
		t.Fatalf("alice has %d after a restart, want %d", got, before+30)
	}
}

// A follower's backup starts at a snapshot in the middle of its log: it
// restores to every record from that snapshot's on, each equal to the
// leader there, and to none before it.
func TestRestoreFromSnapshot(t *testing.T) {
	clock := newClock()
	leader := openAt(t, t.TempDir(), clock, func(o *Options) { o.SegmentBytes, o.SnapshotEvery = 4096, 40 })
	f := openFollower(t, t.TempDir(), clock, 0)
	e := &env{t: t, l: leader, clock: clock}
	var h liveHistory
	e.standard()
	for i := 0; i < 200; i++ {
		clock.Advance(time.Second)
		e.do(move(dr("bank", 1), cr("alice", 1)))
		h.note(leader, clock.Now())
		ship(t, leader, f)
	}
	waitSnapshots(f)
	src := filepath.Join(t.TempDir(), "b")
	m, err := f.Backup(context.Background(), src)
	if err != nil {
		t.Fatal(err)
	}
	if m.Snapshot == nil || m.Snapshot.Record >= m.LastRecord || m.FirstRecord == 1 {
		t.Fatalf("want a snapshot before the end of a log that no longer starts at 1: %+v, records %d to %d", m.Snapshot, m.FirstRecord, m.LastRecord)
	}
	from := m.Snapshot.Record
	for seq := from; seq <= m.LastRecord; seq++ {
		res, l := restoreAndOpen(t, src, RestoreTarget{Seq: seq})
		if res.Snapshot != m.Snapshot.Number || res.From != from {
			t.Fatalf("restore to %d: %+v", seq, res)
		}
		if got, want := posted(t, l, "alice"), h.aliceAt(t, seq); got != want {
			t.Fatalf("restored to record %d alice has %d, the leader had %d", seq, got, want)
		}
		l.Close()
	}
	dir := filepath.Join(t.TempDir(), "r")
	if _, err := Restore(src, dir, RestoreTarget{Seq: from - 1}); !errors.Is(err, ErrRestoreUnreachable) {
		t.Fatalf("restore before the snapshot: %v", err)
	}
	if _, err := Restore(src, dir, RestoreTarget{Seq: m.LastRecord + 1}); !errors.Is(err, ErrRestoreUnreachable) {
		t.Fatalf("restore past the end: %v", err)
	}
	if _, err := Restore(src, dir, RestoreTarget{Time: time.Unix(1, 0)}); !errors.Is(err, ErrRestoreUnreachable) {
		t.Fatalf("restore to a time before the snapshot: %v", err)
	}
	if _, err := os.Stat(dir); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("a refused restore left its directory: %v", err)
	}
}

// From a directory of backups, a restore takes the backup that reaches the
// target, preferring the one with the least to replay, and passes over
// unfinished and unreadable backups.
func TestRestoreFromBackupSet(t *testing.T) {
	e := newEnv(t, true)
	e.opts.SegmentBytes, e.opts.SnapshotEvery = 4096, 1_000_000
	e.restart()
	e.standard()
	set := t.TempDir()
	var ms []*BackupManifest
	var alice []int64
	var at []time.Time
	for i := 0; i < 3; i++ {
		for k := 0; k < 30; k++ {
			e.clock.Advance(time.Second)
			e.do(move(dr("bank", 1), cr("alice", 1)))
		}
		m, err := e.l.Backup(context.Background(), filepath.Join(set, fmt.Sprintf("b%d", i)))
		if err != nil {
			t.Fatal(err)
		}
		ms = append(ms, m)
		alice = append(alice, posted(t, e.l, "alice"))
		at = append(at, e.clock.Now())
		e.clock.Advance(time.Hour)
	}
	// An unfinished backup has no manifest; a damaged one has a bad manifest.
	if err := os.Mkdir(filepath.Join(set, "unfinished"), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(filepath.Join(set, "bad"), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(set, "bad", BackupManifestName), []byte("{"), 0o600); err != nil {
		t.Fatal(err)
	}
	// Each backup took a fresh snapshot, so each reaches only its own end.
	for i, m := range ms {
		res, l := restoreAndOpen(t, set, RestoreTarget{Seq: m.LastRecord})
		if res.Backup != filepath.Join(set, fmt.Sprintf("b%d", i)) || posted(t, l, "alice") != alice[i] {
			t.Fatalf("restore to %d used %s and alice has %d, want b%d and %d", m.LastRecord, res.Backup, posted(t, l, "alice"), i, alice[i])
		}
		if len(res.Skipped) != 1 {
			t.Fatalf("skipped %v, want the bad backup", res.Skipped)
		}
		l.Close()
		// A minute after this backup, before the next one's snapshot, is
		// a time the backups do not show exactly: this backup ends first.
		res, l = restoreAndOpen(t, set, RestoreTarget{Time: at[i].Add(time.Minute)})
		if res.Backup != filepath.Join(set, fmt.Sprintf("b%d", i)) || res.Record != m.LastRecord || res.Exact {
			t.Fatalf("restore to a minute after backup %d: %+v", i, res)
		}
		l.Close()
	}
	res, _ := restoreAndOpen(t, set, RestoreTarget{})
	if res.Record != ms[2].LastRecord {
		t.Fatalf("restore to the newest point ends at %d, want %d", res.Record, ms[2].LastRecord)
	}
	_, err := Restore(set, filepath.Join(t.TempDir(), "r"), RestoreTarget{Seq: ms[0].LastRecord + 1})
	if !errors.Is(err, ErrRestoreUnreachable) {
		t.Fatalf("restore between backups: %v", err)
	}
}

// A backup whose files do not match its manifest is refused, as are a
// directory that already exists and a target given both ways.
func TestRestoreRefusals(t *testing.T) {
	e := newEnv(t, true)
	e.opts.SegmentBytes, e.opts.SnapshotEvery = 2048, -1
	e.restart()
	e.standard()
	for i := 0; i < 20; i++ {
		e.do(move(dr("bank", 1), cr("alice", 1)))
	}
	src := filepath.Join(t.TempDir(), "b")
	m, err := e.l.Backup(context.Background(), src)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := Restore(src, t.TempDir(), RestoreTarget{}); !errors.Is(err, ErrRestoreDir) {
		t.Fatalf("existing directory: %v", err)
	}
	dir := filepath.Join(t.TempDir(), "r")
	if _, err := Restore(src, dir, RestoreTarget{Seq: 3, Time: time.Now()}); err == nil {
		t.Fatal("restored to a record and a time at once")
	}
	// A time before the first command is not a point the backup shows,
	// although the log's header, which has no time, comes before it.
	if _, err := Restore(src, dir, RestoreTarget{Time: time.Unix(1, 0)}); !errors.Is(err, ErrRestoreUnreachable) {
		t.Fatalf("restore to a time before the first command: %v", err)
	}
	if _, err := Restore(t.TempDir(), dir, RestoreTarget{}); !errors.Is(err, ErrNoBackup) {
		t.Fatalf("empty source: %v", err)
	}
	// Flip one byte in the first segment: its checksums no longer match.
	seg := filepath.Join(src, filepath.FromSlash(m.Segments[0].Path))
	b, err := os.ReadFile(seg)
	if err != nil {
		t.Fatal(err)
	}
	b[len(b)/2] ^= 1
	if err := os.WriteFile(seg, b, 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := Restore(src, dir, RestoreTarget{}); !errors.Is(err, ErrBackupDamaged) {
		t.Fatalf("damaged segment: %v", err)
	}
	if _, err := os.Stat(dir); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("a refused restore left its directory: %v", err)
	}
	b[len(b)/2] ^= 1
	if err := os.WriteFile(seg, b, 0o600); err != nil {
		t.Fatal(err)
	}
	// A manifest naming a file outside the layout is refused.
	raw, err := os.ReadFile(filepath.Join(src, BackupManifestName))
	if err != nil {
		t.Fatal(err)
	}
	bad := []byte(strings.Replace(string(raw), `"wal/`, `"../`, 1))
	if err := os.WriteFile(filepath.Join(src, BackupManifestName), bad, 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := Restore(src, dir, RestoreTarget{}); !errors.Is(err, ErrBackupDamaged) {
		t.Fatalf("manifest with a path outside the layout: %v", err)
	}
}
