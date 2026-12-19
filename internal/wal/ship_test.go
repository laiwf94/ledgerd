package wal

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"math/rand"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"testing"
)

// shipper copies a log the way a follower does: segment by segment, in
// chunks that resume at an offset, checking each prefix against the CRC the
// leader reports.
type shipper struct {
	t     *testing.T
	src   *Log
	segs  map[uint64][]byte
	crcs  map[uint64]uint32
	order []uint64
}

func newShipper(t *testing.T, src *Log) *shipper {
	return &shipper{t: t, src: src, segs: map[uint64][]byte{}, crcs: map[uint64]uint32{}}
}

// pull reads at most limit bytes of segment first from where the copy
// stopped (all of what is there when limit is negative) and reports
// whether the copy now holds the whole segment as it stands.
func (s *shipper) pull(first uint64, limit int64) (SegmentInfo, bool) {
	s.t.Helper()
	have := s.segs[first]
	info, r, err := s.src.ReadSegment(first, int64(len(have)))
	if err != nil {
		s.t.Fatalf("segment %d at %d: %v", first, len(have), err)
	}
	defer r.Close()
	var src io.Reader = r
	if limit >= 0 {
		src = io.LimitReader(r, limit)
	}
	body, err := io.ReadAll(src)
	if err != nil {
		s.t.Fatal(err)
	}
	if _, ok := s.segs[first]; !ok {
		s.order = append(s.order, first)
	}
	s.segs[first] = append(have, body...)
	s.crcs[first] = CRC32C(s.crcs[first], body)
	whole := int64(len(s.segs[first])) == info.Bytes
	if whole && s.crcs[first] != info.CRC {
		s.t.Fatalf("segment %d: copy has crc %08x, leader says %08x", first, s.crcs[first], info.CRC)
	}
	return info, whole
}

// write lays the copy out as a log directory.
func (s *shipper) write(dir string) {
	s.t.Helper()
	if err := os.MkdirAll(dir, 0o700); err != nil {
		s.t.Fatal(err)
	}
	for first, b := range s.segs {
		if err := os.WriteFile(filepath.Join(dir, segName(first)), b, 0o600); err != nil {
			s.t.Fatal(err)
		}
	}
	firsts := slices.Clone(s.order)
	slices.Sort(firsts)
	if err := os.WriteFile(filepath.Join(dir, manifestName), EncodeManifest(firsts), 0o600); err != nil {
		s.t.Fatal(err)
	}
}

func TestShippedSegmentsRebuildTheLog(t *testing.T) {
	dir := t.TempDir()
	l, err := Open(dir, Options{SegmentBytes: 700}, nop)
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	rng := rand.New(rand.NewSource(1))
	sh := newShipper(t, l)
	next := 0
	appendSome := func() {
		n := 1 + rng.Intn(4)
		batch := make([][]byte, n)
		for i := range batch {
			batch[i] = fmt.Appendf(nil, `{"n":%d,"pad":"%s"}`, next, bytes.Repeat([]byte("x"), rng.Intn(80)))
			next++
		}
		if err := l.Append(batch...); err != nil {
			t.Fatal(err)
		}
	}
	// Interleave appends with chunked pulls, so reads land in the middle
	// of records, at the end of the active segment and across rolls.
	cur := uint64(1)
	for round := 0; round < 400; round++ {
		appendSome()
		info, whole := sh.pull(cur, int64(rng.Intn(200)))
		if whole && info.Sealed {
			cur = info.First + info.Records
		}
	}
	for {
		info, _ := sh.pull(cur, -1)
		if !info.Sealed {
			break
		}
		cur = info.First + info.Records
	}
	if l.Segments() < 10 {
		t.Fatalf("only %d segments; the test needs many rolls", l.Segments())
	}

	// The copy holds exactly the leader's bytes and opens to the same log.
	for _, si := range l.SegmentInfos() {
		want, err := readSeg(filepath.Join(dir, segName(si.First)))
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(sh.segs[si.First], want) {
			t.Fatalf("segment %d differs from the leader's", si.First)
		}
	}
	copyDir := filepath.Join(t.TempDir(), "wal")
	sh.write(copyDir)
	var got []string
	c, err := Open(copyDir, Options{SegmentBytes: 700}, func(i uint64, p []byte) error {
		got = append(got, fmt.Sprintf("%d:%s", i, p))
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if c.Head() != l.Head() || c.NextIndex() != l.NextIndex() {
		t.Fatalf("copy ends at %d with head %s, leader at %d with %s", c.NextIndex(), c.Head(), l.NextIndex(), l.Head())
	}
	if len(got) != next {
		t.Fatalf("copy replays %d records, leader wrote %d", len(got), next)
	}
	if !slices.Equal(c.SegmentInfos(), l.SegmentInfos()) {
		t.Fatalf("copy describes its segments as %+v, leader as %+v", c.SegmentInfos(), l.SegmentInfos())
	}
	c.Close()
}

func TestSegmentInfosSurviveReopen(t *testing.T) {
	dir := t.TempDir()
	l, err := Open(dir, Options{SegmentBytes: 400}, nop)
	if err != nil {
		t.Fatal(err)
	}
	fill(t, l, 0, 40)
	before := l.SegmentInfos()
	l.Close()
	for i, si := range before {
		b, err := readSeg(filepath.Join(dir, segName(si.First)))
		if err != nil {
			t.Fatal(err)
		}
		if int64(len(b)) != si.Bytes || crcOf(b) != si.CRC || si.Sealed != (i < len(before)-1) {
			t.Fatalf("segment %d: info %+v, file is %d bytes with crc %08x", si.First, si, len(b), crcOf(b))
		}
	}
	l, err = Open(dir, Options{SegmentBytes: 400}, nop)
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	if after := l.SegmentInfos(); !slices.Equal(after, before) {
		t.Fatalf("after reopening: %+v, before: %+v", after, before)
	}
}

func TestReadSegmentErrors(t *testing.T) {
	dir := t.TempDir()
	l, err := Open(dir, Options{SegmentBytes: 300}, nop)
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	fill(t, l, 0, 30)
	infos := l.SegmentInfos()
	if len(infos) < 4 {
		t.Fatalf("%d segments", len(infos))
	}
	// A reader opened before a drop still reads the whole segment.
	_, held, err := l.ReadSegment(1, 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := l.DropBefore(infos[2].First); err != nil {
		t.Fatal(err)
	}
	b, err := io.ReadAll(held)
	held.Close()
	if err != nil || int64(len(b)) != infos[0].Bytes || crcOf(b) != infos[0].CRC {
		t.Fatalf("held reader: %d bytes, %v", len(b), err)
	}

	active := infos[len(infos)-1]
	for _, c := range []struct {
		first  uint64
		offset int64
		want   error
	}{
		{1, 0, ErrSegmentDropped},
		{infos[1].First, 0, ErrSegmentDropped},
		{infos[2].First + 1, 0, ErrNoSegment},
		{active.First + active.Records + 100, 0, ErrNoSegment},
		{infos[2].First, -1, ErrOffset},
		{infos[2].First, infos[2].Bytes + 1, ErrOffset},
		{active.First, active.Bytes + 1, ErrOffset},
	} {
		if _, r, err := l.ReadSegment(c.first, c.offset); !errors.Is(err, c.want) {
			if r != nil {
				r.Close()
			}
			t.Errorf("ReadSegment(%d, %d) = %v, want %v", c.first, c.offset, err, c.want)
		}
	}
	// Reading at the very end gives an empty body, not an error.
	info, r, err := l.ReadSegment(active.First, active.Bytes)
	if err != nil {
		t.Fatal(err)
	}
	if b, err := io.ReadAll(r); err != nil || len(b) != 0 || info != active {
		t.Fatalf("at the end: %d bytes, %v, info %+v", len(b), err, info)
	}
	r.Close()
}

func TestReadSegmentOfABrokenLog(t *testing.T) {
	dir := t.TempDir()
	var files []*faultyFile
	l, err := Open(dir, Options{WrapFile: func(f File) File {
		ff := &faultyFile{File: f}
		files = append(files, ff)
		return ff
	}}, nop)
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	fill(t, l, 0, 3)
	files[len(files)-1].failSync = true
	if err := l.Append([]byte(`{"x":1}`)); err == nil {
		t.Fatal("append after a failed fsync succeeded")
	}
	if _, _, err := l.ReadSegment(1, 0); !errors.Is(err, ErrBroken) {
		t.Fatalf("ReadSegment on a broken log: %v", err)
	}
}

func TestSegmentReaderReportsAShortFile(t *testing.T) {
	dir := t.TempDir()
	l, err := Open(dir, Options{SegmentBytes: 300}, nop)
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	fill(t, l, 0, 10)
	info, r, err := l.ReadSegment(1, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	// Damage behind the log's back: the file is now shorter than the log
	// knows it to be, which must not read as a clean end.
	if err := os.Truncate(filepath.Join(dir, segName(1)), info.Bytes/2); err != nil {
		t.Fatal(err)
	}
	if _, err := io.ReadAll(r); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("reading a cut segment: %v", err)
	}
}

// TestReadWhileAppending reads the active segment while batches are
// appended (run with -race): every read must be a run of whole records
// matching the CRC reported with it.
func TestReadWhileAppending(t *testing.T) {
	dir := t.TempDir()
	l, err := Open(dir, Options{SegmentBytes: 256 << 10}, nop)
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	var wg sync.WaitGroup
	stop := make(chan struct{})
	defer wg.Wait()
	defer close(stop)
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; ; i++ {
			select {
			case <-stop:
				return
			default:
			}
			if err := l.Append(fmt.Appendf(nil, `{"i":%d}`, i), fmt.Appendf(nil, `{"j":%d}`, i)); err != nil {
				t.Error(err)
				return
			}
		}
	}()
	for k := 0; k < 300; k++ {
		infos := l.SegmentInfos()
		info, r, err := l.ReadSegment(infos[rand.Intn(len(infos))].First, 0)
		if err != nil {
			t.Fatal(err)
		}
		b, err := io.ReadAll(r)
		r.Close()
		if err != nil {
			t.Fatal(err)
		}
		if int64(len(b)) != info.Bytes || crcOf(b) != info.CRC {
			t.Fatalf("read %d bytes with crc %08x; info %+v", len(b), crcOf(b), info)
		}
		if len(b) > 0 && b[len(b)-1] != '\n' {
			t.Fatal("a read ended inside a record")
		}
		n := uint64(bytes.Count(b, []byte("\n")))
		if info.Sealed {
			n-- // the seal
		}
		if n != info.Records {
			t.Fatalf("read %d records, info says %d", n, info.Records)
		}
	}
}
