package ledger

import (
	"bytes"
	"errors"
	"hash/crc32"
	"io"
	"io/fs"
	"math/rand"
	"os"
	"path/filepath"
	"slices"
	"sync/atomic"
	"testing"

	"github.com/laiwf94/ledgerd/internal/wal"
)

// leaderPastItsStart runs a workload on a leader with small segments and
// frequent snapshots until it has dropped the start of its log.
func leaderPastItsStart(t *testing.T, clock *fakeClock, r *rand.Rand) *Ledger {
	t.Helper()
	leader := openAt(t, t.TempDir(), clock, func(o *Options) { o.SegmentBytes, o.SnapshotEvery = 4096, 60 })
	for {
		randomWorkload(t, leader, clock, r, 10)
		waitSnapshots(leader)
		if st, _ := leader.LogStatus(); st.Segments[0].First > 1 {
			return leader
		}
	}
}

// stage starts a seed of dir from the leader's newest snapshot and copies
// the leader's log into it until it holds the snapshot's record.
func stage(t *testing.T, leader *Ledger, opts Options) *Seed {
	t.Helper()
	info, r, err := leader.OpenSnapshot()
	if err != nil {
		t.Fatal(err)
	}
	s, err := NewSeed(opts, info, r)
	r.Close()
	if err != nil {
		t.Fatal(err)
	}
	for !s.Ready() {
		tail := s.Tail()
		_, body, err := leader.ReadLogSegment(tail.First, tail.Bytes)
		if err != nil {
			t.Fatal(err)
		}
		b, err := io.ReadAll(body)
		body.Close()
		if err != nil {
			t.Fatal(err)
		}
		if len(b) == 0 {
			t.Fatalf("the leader's log ends before snapshot %d's record %d", info.Number, info.Record)
		}
		if _, err := s.Mirror(tail.First, tail.Bytes, b); err != nil {
			t.Fatal(err)
		}
	}
	return s
}

func seedFrom(t *testing.T, leader *Ledger, dir string) SnapshotInfo {
	t.Helper()
	s := stage(t, leader, Options{Dir: dir})
	if err := s.Install(); err != nil {
		t.Fatal(err)
	}
	return s.Info()
}

func noStage(t *testing.T, dir string) {
	t.Helper()
	if _, err := os.Stat(filepath.Join(dir, seedDirName)); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("the staging directory is still there: %v", err)
	}
}

func TestOpenSnapshot(t *testing.T) {
	mem, err := Open(Options{SweepInterval: -1})
	if err != nil {
		t.Fatal(err)
	}
	defer mem.Close()
	if _, _, err := mem.OpenSnapshot(); !errors.Is(err, ErrNoLog) {
		t.Fatalf("in memory: %v, want ErrNoLog", err)
	}
	clock := newClock()
	fresh := openAt(t, t.TempDir(), clock, nil)
	if _, _, err := fresh.OpenSnapshot(); !errors.Is(err, ErrNoSnapshot) {
		t.Fatalf("no snapshot: %v, want ErrNoSnapshot", err)
	}

	dir := t.TempDir()
	leader := openAt(t, dir, clock, func(o *Options) { o.SegmentBytes, o.SnapshotEvery = 4096, 60 })
	randomWorkload(t, leader, clock, rand.New(rand.NewSource(5)), 300)
	waitSnapshots(leader)
	info, r, err := leader.OpenSnapshot()
	if err != nil {
		t.Fatal(err)
	}
	got, err := io.ReadAll(r)
	r.Close()
	if err != nil {
		t.Fatal(err)
	}
	nums := snapshotFiles(t, dir)
	want, err := os.ReadFile(filepath.Join(dir, snapName(nums[0])))
	if err != nil {
		t.Fatal(err)
	}
	if info.Number != nums[0] || !bytes.Equal(got, want) || info.Bytes != int64(len(want)) ||
		info.CRC != crc32.Checksum(want, snapCRC) {
		t.Fatalf("shipped snapshot %+v (%d bytes) is not the newest file %d (%d bytes)", info, len(got), nums[0], len(want))
	}
	st, _ := leader.LogStatus()
	ok := false
	for _, s := range st.Segments {
		ok = ok || (s.First == info.Segment && info.Record < s.First+s.Records && info.Record >= s.First)
	}
	if !ok || leader.snapIndex[info.Number] != info.Record {
		t.Fatalf("snapshot %+v: record or segment wrong for %+v", info, st.Segments)
	}
}

// A new follower seeded from a leader that dropped the start of its log
// holds the leader's state, keeps up from there, and restarts from its own
// copy.
func TestSeedANewFollower(t *testing.T) {
	clock := newClock()
	r := rand.New(rand.NewSource(21))
	leader := leaderPastItsStart(t, clock, r)
	dir := t.TempDir()
	if start, err := LogStart(Options{Dir: dir}); err != nil || start != 1 {
		t.Fatalf("LogStart of a new follower = %d, %v", start, err)
	}
	info := seedFrom(t, leader, dir)
	noStage(t, dir)
	if start, err := LogStart(Options{Dir: dir}); err != nil || start < info.Segment {
		t.Fatalf("LogStart after seeding = %d, %v; the copy starts at %d", start, err, info.Segment)
	}
	if got := snapshotFiles(t, dir); !slices.Equal(got, []uint64{info.Number}) {
		t.Fatalf("snapshots after seeding: %v, want [%d]", got, info.Number)
	}

	follower := openFollower(t, dir, clock, 0)
	ship(t, leader, follower)
	sameState(t, "after seeding", leader, follower)
	for round := 0; round < 6; round++ {
		randomWorkload(t, leader, clock, r, 10)
		ship(t, leader, follower)
		sameState(t, "after a round", leader, follower)
	}
	waitSnapshots(follower)
	follower.Close()
	follower = openFollower(t, dir, clock, 0)
	sameState(t, "after the seeded follower restarted", leader, follower)
	if v := allChecks(follower); len(v) > 0 {
		t.Fatal(v)
	}
	ls, _ := leader.LogStatus()
	fs, _ := follower.LogStatus()
	if fs.Next != ls.Next || fs.Head != ls.Head {
		t.Fatalf("follower log ends at %d (%s), leader at %d (%s)", fs.Next, fs.Head, ls.Next, ls.Head)
	}
}

// A follower stopped while the leader dropped the segments it needed is
// seeded again in place: its old log and snapshots are replaced.
func TestSeedAFollowerThatFellBehind(t *testing.T) {
	clock := newClock()
	r := rand.New(rand.NewSource(22))
	leaderDir := t.TempDir()
	leader := openAt(t, leaderDir, clock, func(o *Options) { o.SegmentBytes, o.SnapshotEvery = 4096, 60 })
	dir := t.TempDir()
	follower := openFollower(t, dir, clock, 0)
	for round := 0; round < 8; round++ {
		randomWorkload(t, leader, clock, r, 10)
		ship(t, leader, follower)
	}
	waitSnapshots(follower)
	follower.Close()
	old := snapshotFiles(t, dir)
	behind, err := LogStart(Options{Dir: dir})
	if err != nil {
		t.Fatal(err)
	}
	for {
		randomWorkload(t, leader, clock, r, 10)
		waitSnapshots(leader)
		if st, _ := leader.LogStatus(); st.Segments[0].First > behind {
			break
		}
	}
	info := seedFrom(t, leader, dir)
	noStage(t, dir)
	if got := snapshotFiles(t, dir); !slices.Equal(got, []uint64{info.Number}) {
		t.Fatalf("snapshots after seeding again: %v (before %v), want [%d]", got, old, info.Number)
	}
	follower = openFollower(t, dir, clock, 0)
	ship(t, leader, follower)
	sameState(t, "after seeding again", leader, follower)
	if fs, _ := follower.LogStatus(); fs.Segments[0].First != info.Segment {
		t.Fatalf("the follower's log starts at %d, want the snapshot's segment %d", fs.Segments[0].First, info.Segment)
	}
}

// A staged copy that does not recover is discarded and the follower's own
// data is left as it was.
func TestSeedRefusesBadCopies(t *testing.T) {
	clock := newClock()
	r := rand.New(rand.NewSource(23))
	leader := leaderPastItsStart(t, clock, r)
	other := leaderPastItsStart(t, clock, rand.New(rand.NewSource(24)))

	// The follower already holds a log of its own, which must survive.
	dir := t.TempDir()
	mine := openFollower(t, dir, clock, 0)
	head := mine.Head()
	mine.Close()
	stillMine := func(t *testing.T) {
		t.Helper()
		l := openFollower(t, dir, clock, 0)
		defer l.Close()
		noStage(t, dir)
		if l.Head() != head {
			t.Fatal("the follower's own data changed")
		}
		if start, _ := LogStart(Options{Dir: dir}); start != 1 {
			t.Fatalf("the follower's log now starts at %d", start)
		}
	}

	t.Run("damaged snapshot", func(t *testing.T) {
		info, rd, err := leader.OpenSnapshot()
		if err != nil {
			t.Fatal(err)
		}
		b, _ := io.ReadAll(rd)
		rd.Close()
		b[len(b)/2] ^= 0x20
		s, err := NewSeed(Options{Dir: dir}, info, bytes.NewReader(b))
		if err != nil {
			t.Fatal(err)
		}
		copyLogInto(t, leader, s)
		if err := s.Install(); err == nil {
			t.Fatal("a damaged snapshot was installed")
		}
		stillMine(t)
	})

	t.Run("short snapshot", func(t *testing.T) {
		info, rd, err := leader.OpenSnapshot()
		if err != nil {
			t.Fatal(err)
		}
		defer rd.Close()
		if _, err := NewSeed(Options{Dir: dir}, info, io.LimitReader(rd, info.Bytes-1)); err == nil {
			t.Fatal("a short snapshot was staged")
		}
		stillMine(t)
	})

	t.Run("another leader's snapshot", func(t *testing.T) {
		info, rd, err := other.OpenSnapshot()
		if err != nil {
			t.Fatal(err)
		}
		mine, _, _ := leader.OpenSnapshot()
		info.Record, info.Segment = mine.Record, mine.Segment
		s, err := NewSeed(Options{Dir: dir}, info, rd)
		rd.Close()
		if err != nil {
			t.Fatal(err)
		}
		copyLogInto(t, leader, s)
		if err := s.Install(); err == nil {
			t.Fatal("a snapshot of another history was installed")
		}
		stillMine(t)
	})

	t.Run("log short of the record", func(t *testing.T) {
		info, rd, err := leader.OpenSnapshot()
		if err != nil {
			t.Fatal(err)
		}
		s, err := NewSeed(Options{Dir: dir}, info, rd)
		rd.Close()
		if err != nil {
			t.Fatal(err)
		}
		if err := s.Install(); err == nil {
			t.Fatal("a copy without the snapshot's record was installed")
		}
		stillMine(t)
	})

	t.Run("record outside its segment", func(t *testing.T) {
		if _, err := NewSeed(Options{Dir: dir}, SnapshotInfo{Number: 3, Record: 5, Segment: 9}, bytes.NewReader(nil)); err == nil {
			t.Fatal("NewSeed took a record before its segment")
		}
		stillMine(t)
	})

	t.Run("abandoned stage", func(t *testing.T) {
		// A stage without READY, as a crash while copying leaves it, is
		// removed on the next start.
		s := stage(t, leader, Options{Dir: dir})
		s.log.Close()
		s.log = nil
		stillMine(t)
	})
}

// copyLogInto copies the leader's segment holding the snapshot's record
// into s, so Install gets as far as its checks.
func copyLogInto(t *testing.T, leader *Ledger, s *Seed) {
	t.Helper()
	tail := s.Tail()
	_, body, err := leader.ReadLogSegment(tail.First, 0)
	if err != nil {
		t.Fatal(err)
	}
	b, _ := io.ReadAll(body)
	body.Close()
	if _, err := s.Mirror(tail.First, 0, b); err != nil {
		t.Fatal(err)
	}
}

// failingFS fails its nth Remove or Rename, as a crash at that point would
// stop an install.
type failingFS struct {
	wal.OSFS
	n, at *atomic.Int64
}

var errInjected = errors.New("injected failure")

func (f failingFS) step() error {
	if f.n.Add(1) == f.at.Load() {
		return errInjected
	}
	return nil
}

func (f failingFS) Remove(name string) error {
	if err := f.step(); err != nil {
		return err
	}
	return f.OSFS.Remove(name)
}

func (f failingFS) Rename(a, b string) error {
	if err := f.step(); err != nil {
		return err
	}
	return f.OSFS.Rename(a, b)
}

// An install stopped at any step is finished by the next start, which
// then holds exactly the seeded copy, never a mix of old and new.
func TestSeedInstallStoppedAtEveryStep(t *testing.T) {
	clock := newClock()
	r := rand.New(rand.NewSource(25))
	leaderDir := t.TempDir()
	leader := openAt(t, leaderDir, clock, func(o *Options) { o.SegmentBytes, o.SnapshotEvery = 4096, 60 })
	// A follower with old data of its own, copied for each attempt.
	base := t.TempDir()
	f := openFollower(t, base, clock, 0)
	for round := 0; round < 6; round++ {
		randomWorkload(t, leader, clock, r, 10)
		ship(t, leader, f)
	}
	waitSnapshots(f)
	f.Close()
	for {
		randomWorkload(t, leader, clock, r, 10)
		waitSnapshots(leader)
		if st, _ := leader.LogStatus(); st.Segments[0].First > 1 {
			break
		}
	}
	stopped := 0
	for at := int64(1); ; at++ {
		dir := filepath.Join(t.TempDir(), "data")
		copyTree(t, base, dir)
		var n, stop atomic.Int64
		s := stage(t, leader, Options{Dir: dir})
		info := s.Info()
		stop.Store(at)
		s.opts.FS = failingFS{n: &n, at: &stop}
		err := s.Install()
		stop.Store(0)
		if err == nil && n.Load() < at {
			break // every step ran without a failure
		}
		if err != nil {
			stopped++
		}
		l := openFollower(t, dir, clock, 0)
		noStage(t, dir)
		if errors.Is(err, errInjected) && l.lastSnap == info.Number {
			ship(t, leader, l)
			sameState(t, "after a stopped install", leader, l)
		} else if l.lastSnap != info.Number {
			// Stopped before READY: the old copy is intact and still
			// follows the leader's log from where it ended, or is the
			// copy whose segments the leader has since dropped.
			if v := allChecks(l); len(v) > 0 {
				t.Fatalf("step %d: old copy breaks invariants: %v", at, v)
			}
		}
		if got := snapshotFiles(t, dir); l.lastSnap == info.Number && !slices.Equal(got, []uint64{info.Number}) {
			t.Fatalf("step %d: snapshots %v after the install, want [%d]", at, got, info.Number)
		}
		l.Close()
	}
	if stopped < 4 {
		t.Fatalf("only %d installs were stopped part way", stopped)
	}
}

func copyTree(t *testing.T, src, dst string) {
	t.Helper()
	if err := os.CopyFS(dst, os.DirFS(src)); err != nil {
		t.Fatal(err)
	}
	// The lock file is not part of the copy's state.
	os.Remove(filepath.Join(dst, walDir, "LOCK"))
}
