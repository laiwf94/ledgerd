package wal

import (
	"bytes"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// physical returns the size of a file on disk, reserved space included.
func physical(t *testing.T, path string) int64 {
	t.Helper()
	st, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	return st.Size()
}

// The newest segment is reserved Preallocate bytes at a time past the
// write position, never past SegmentBytes; appends write into the reserved
// space; a sealed segment ends at its seal; and a reopen cuts the reserved
// space off before the next append, so records stay contiguous.
func TestPreallocation(t *testing.T) {
	if !preallocates {
		t.Skip("segments are not preallocated on this platform")
	}
	dir := t.TempDir()
	const step, segBytes = 4 << 10, 16 << 10
	opts := Options{SegmentBytes: segBytes, Preallocate: step}
	l, err := Open(dir, opts, nop)
	if err != nil {
		t.Fatal(err)
	}
	fill(t, l, 0, 1)
	path := activePath(t, dir)
	if got, want := physical(t, path), l.Size()+step; got != want || l.Allocations() != 1 {
		t.Fatalf("after one record: %d bytes on disk, want %d; %d allocations", got, want, l.Allocations())
	}
	// Records that fit in the reserved space reserve nothing more.
	fill(t, l, 1, 40) // 85-byte lines: 3,485 bytes in all
	if got := physical(t, path); got != 85+step || l.Allocations() != 1 {
		t.Fatalf("after 41 records: %d bytes on disk, %d allocations", got, l.Allocations())
	}
	fill(t, l, 41, 20)
	// The 50th record is the first past the 85+step bytes reserved.
	if got, want := physical(t, path), 85*50+step; got != int64(want) || l.Allocations() != 2 {
		t.Fatalf("after 61 records: %d bytes on disk, want %d; %d allocations", got, want, l.Allocations())
	}
	// A reservation stops at SegmentBytes.
	fill(t, l, 61, 100)
	if got := physical(t, path); got != segBytes {
		t.Fatalf("after 161 records: %d bytes on disk, want the segment size %d", got, segBytes)
	}
	// Rolling seals the segment at exactly its data and seal.
	fill(t, l, 161, 100)
	if l.Segments() < 2 {
		t.Fatalf("%d segments", l.Segments())
	}
	paths, _ := SegmentPaths(dir)
	for _, p := range paths[:len(paths)-1] {
		data, _ := os.ReadFile(p)
		c := chain{}
		first, _ := parseSegName(filepath.Base(p))
		s, err := scanSegment(bytes.NewReader(data), first, &c, plain(nop))
		if err != nil || !s.sealed || s.end != int64(len(data)) {
			t.Fatalf("%s: %+v %v (%d bytes on disk)", filepath.Base(p), s, err, len(data))
		}
	}
	size := l.Size()
	l.Close()

	path = activePath(t, dir)
	if physical(t, path) <= size-sumSealed(t, paths) {
		t.Fatal("the newest segment has no reserved space to test the reopen with")
	}
	l, err = Open(dir, opts, nop)
	if err != nil {
		t.Fatal(err)
	}
	if got := physical(t, path); got != l.Size()-sumSealed(t, paths) || l.Size() != size {
		t.Fatalf("after a reopen: %d bytes on disk, log size %d, want %d", got, l.Size(), size)
	}
	fill(t, l, 261, 5)
	l.Close()
	rep, err := Inspect(dir, "", inspectNop)
	if err != nil || len(rep.Damage) > 0 || len(rep.Repairable) > 0 {
		t.Fatalf("inspect: %+v %v", rep, err)
	}
	if last := rep.Segments[len(rep.Segments)-1]; last.Reserved == 0 || last.Torn != 0 {
		t.Fatalf("newest segment %+v: want reserved space and no torn tail", last)
	}
	got := collect(t, dir, opts)
	if len(got) != 266 || got[265] != "266:record-265" {
		t.Fatalf("%d records, last %q", len(got), got[len(got)-1])
	}
}

func sumSealed(t *testing.T, paths []string) int64 {
	var n int64
	for _, p := range paths[:len(paths)-1] {
		n += physical(t, p)
	}
	return n
}

func TestPreallocationOff(t *testing.T) {
	dir := t.TempDir()
	l, err := Open(dir, Options{Preallocate: -1}, nop)
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	fill(t, l, 0, 10)
	if got := physical(t, activePath(t, dir)); got != l.Size() || l.Allocations() != 0 {
		t.Fatalf("%d bytes on disk for %d of log, %d allocations", got, l.Size(), l.Allocations())
	}
}

// allocFS is OSFS whose files count Allocate calls and fail them with err.
type allocFS struct {
	OSFS
	calls *int
	err   error
}

func (a allocFS) OpenFile(name string, flag int, perm fs.FileMode) (FSFile, error) {
	f, err := a.OSFS.OpenFile(name, flag, perm)
	if err != nil {
		return nil, err
	}
	return allocFile{f.(osFile), a}, nil
}

type allocFile struct {
	osFile
	fs allocFS
}

func (f allocFile) Allocate(size int64) error {
	*f.fs.calls++
	if f.fs.err != nil {
		return f.fs.err
	}
	return f.osFile.Allocate(size)
}

// A file system that cannot preallocate costs one failed call per step of
// reservation, not one per append, and the log works as before.
func TestPreallocationFailureIsNotFatal(t *testing.T) {
	dir := t.TempDir()
	calls := 0
	opts := Options{FS: allocFS{calls: &calls, err: errors.New("not supported")}, Preallocate: 1 << 10}
	l, err := Open(dir, opts, nop)
	if err != nil {
		t.Fatal(err)
	}
	fill(t, l, 0, 100) // 8,500 bytes: 9 steps of 1 KiB
	if calls < 8 || calls > 10 || l.Allocations() != 0 || l.Err() != nil {
		t.Fatalf("%d Allocate calls for 100 appends, %d allocations, err %v", calls, l.Allocations(), l.Err())
	}
	if got := physical(t, activePath(t, dir)); got != l.Size() {
		t.Fatalf("%d bytes on disk for %d of log", got, l.Size())
	}
	l.Close()
	if got := collect(t, dir, Options{}); len(got) != 100 {
		t.Fatalf("%d records", len(got))
	}
}

// A crash leaves the newest segment ending in reserved zeros, and the last
// write before them may be torn or have reached the disk only in part.
// The zeros are never part of the log: what precedes them is read exactly
// as if the file ended there.
func TestReservedSpaceAfterACrash(t *testing.T) {
	dir := t.TempDir()
	l, _ := Open(dir, Options{Preallocate: -1}, nop)
	fill(t, l, 0, 3)
	head := l.Head()
	l.Close()
	path := activePath(t, dir)
	good, _ := os.ReadFile(path)
	next := EncodeChained(nil, head, []byte("record-003"))
	zeros := make([]byte, 100<<10) // past dataEnd's 64 KiB read
	cases := []struct {
		name     string
		tail     []byte
		records  int
		torn     int64
		repaired bool
	}{
		{"only reserved space", zeros, 3, 0, false},
		{"a whole record, then reserved space", cat(next, zeros), 4, 0, false},
		{"a torn record, then reserved space", cat(next[:20], zeros), 3, 20, true},
		{"a record whose first bytes never reached the disk", cat(make([]byte, 30), next[30:], zeros), 3, int64(len(next)), true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			os.WriteFile(path, cat(good, tc.tail), 0o600)
			rep, err := Inspect(dir, "", inspectNop)
			if err != nil || len(rep.Damage) > 0 || (len(rep.Repairable) > 0) != tc.repaired {
				t.Fatalf("inspect: damage %q, repairable %q, %v", rep.Damage, rep.Repairable, err)
			}
			s := rep.Segments[0]
			if s.Torn != tc.torn || s.Bytes != int64(len(good)+len(tc.tail)) || s.Records != uint64(tc.records) {
				t.Fatalf("inspect: %+v", s)
			}
			if n, err := Read(dir, nop); err != nil || n != uint64(tc.records)+1 {
				t.Fatalf("read: next %d, %v", n, err)
			}
			if got := collect(t, dir, Options{}); len(got) != tc.records {
				t.Fatalf("replayed %q", got)
			}
			if b, _ := os.ReadFile(path); len(b) != len(good)+len(next)*(tc.records-3) {
				t.Fatalf("after open the segment is %d bytes", len(b))
			}
		})
	}
	// A broken link before the reserved space is still damage, not a
	// torn write.
	os.WriteFile(path, cat(good, EncodeChained(nil, Hash{}, []byte("x")), zeros), 0o600)
	if _, err := Open(dir, Options{}, nop); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("broken link before reserved space: %v", err)
	}
}

// A crash after a segment's seal was written but before the reserved space
// past it was cut off leaves a sealed newest segment ending in zeros. Open
// finishes the roll; anywhere but the newest segment, zeros after a seal
// are damage.
func TestSealedSegmentWithReservedSpace(t *testing.T) {
	dir := t.TempDir()
	opts := Options{SegmentBytes: 255, Preallocate: -1}
	l, _ := Open(dir, opts, nop)
	fill(t, l, 0, 4) // segments of 3 records
	l.Close()
	paths, _ := SegmentPaths(dir)
	sealed, _ := os.ReadFile(paths[0])
	reserved := cat(sealed, make([]byte, 500))

	os.WriteFile(paths[0], reserved, 0o600)
	if _, err := Open(dir, opts, nop); !errors.Is(err, ErrCorrupt) || !strings.Contains(err.Error(), "after the seal") {
		t.Fatalf("zeros after the seal of an older segment: %v", err)
	}
	if rep, _ := Inspect(dir, "", inspectNop); len(rep.Damage) == 0 {
		t.Fatal("inspect accepted zeros after the seal of an older segment")
	}

	os.Remove(paths[1])
	writeManifest(OSFS{}, dir, []uint64{1}, nil)
	rep, err := Inspect(dir, "", inspectNop)
	if err != nil || len(rep.Damage) > 0 || len(rep.Repairable) != 1 || !strings.Contains(rep.Repairable[0], "interrupted roll") || rep.Segments[0].Reserved != 500 {
		t.Fatalf("inspect: %+v %v", rep, err)
	}
	if got := collect(t, dir, opts); len(got) != 3 {
		t.Fatalf("replayed %q", got)
	}
	if b, _ := os.ReadFile(paths[0]); !bytes.Equal(b, sealed) {
		t.Fatalf("the sealed segment is %d bytes after open, want %d", len(b), len(sealed))
	}
	if n, _ := SegmentPaths(dir); len(n) != 2 {
		t.Fatalf("%d segments after open finished the roll", len(n))
	}
}

func cat(parts ...[]byte) []byte { return bytes.Join(parts, nil) }

func TestDataEnd(t *testing.T) {
	const chunk = 64 << 10
	cases := map[string][]byte{
		"empty":                       nil,
		"only zeros":                  make([]byte, 3*chunk+5),
		"no zeros":                    []byte("abc\n"),
		"one byte":                    {'x'},
		"multi-byte character last":   cat([]byte("caf\xc3\xa9"), make([]byte, 10)),
		"a zero inside the data":      cat([]byte("a\x00b"), make([]byte, 7)),
		"data ends at a chunk":        cat(bytes.Repeat([]byte{'x'}, 2*chunk), make([]byte, chunk)),
		"data ends past a chunk":      cat(bytes.Repeat([]byte{'x'}, chunk+1), make([]byte, chunk-1)),
		"data ends before a chunk":    cat(bytes.Repeat([]byte{'x'}, chunk-1), make([]byte, chunk+1)),
		"data in the first byte only": cat([]byte{1}, make([]byte, 2*chunk)),
	}
	for name, data := range cases {
		p := filepath.Join(t.TempDir(), "f")
		os.WriteFile(p, data, 0o600)
		f, err := OSFS{}.OpenFile(p, os.O_RDONLY, 0)
		if err != nil {
			t.Fatal(err)
		}
		f.Read(make([]byte, 1)) // dataEnd must rewind whatever the offset
		end, err := dataEnd(f)
		want := len(bytes.TrimRight(data, "\x00"))
		var first [1]byte
		n, _ := f.Read(first[:])
		f.Close()
		if err != nil || end != int64(want) {
			t.Errorf("%s: %d %v, want %d", name, end, err, want)
		}
		if len(data) > 0 && (n != 1 || first[0] != data[0]) {
			t.Errorf("%s: not rewound to the start", name)
		}
	}
}

// OSFS files sync and reserve through the platform's calls, and report
// their failures.
func TestOSFileSyncAndAllocate(t *testing.T) {
	p := filepath.Join(t.TempDir(), "f")
	f, err := OSFS{}.OpenFile(p, os.O_RDWR|os.O_CREATE, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	f.Write([]byte("abc"))
	if err := f.Sync(); err != nil {
		t.Fatal(err)
	}
	err = f.(Allocator).Allocate(1 << 20)
	if preallocates != (err == nil) {
		t.Fatalf("allocate: %v", err)
	}
	if want := map[bool]int64{true: 1 << 20, false: 3}[preallocates]; physical(t, p) != want {
		t.Fatalf("%d bytes on disk, want %d", physical(t, p), want)
	}
	f.Close()
	if err := f.Sync(); err == nil {
		t.Fatal("sync of a closed file succeeded")
	}
	if err := f.(Allocator).Allocate(2 << 20); err == nil {
		t.Fatal("allocate on a closed file succeeded")
	}
	ro, _ := OSFS{}.OpenFile(p, os.O_RDONLY, 0)
	defer ro.Close()
	if err := ro.(Allocator).Allocate(2 << 20); err == nil {
		t.Fatal("allocate on a read-only file succeeded")
	}
}
func inspectNop(uint64, []byte, Hash) error { return nil }

// fullSync makes an OSFS file sync with os.File.Sync: fsync on Linux,
// F_FULLFSYNC on macOS.
type fullSync struct{ File }

func (f fullSync) Sync() error {
	if o, ok := f.File.(osFile); ok {
		return o.File.Sync()
	}
	return f.File.Sync()
}

// BenchmarkFlush is the cost of one durable append of a 200-byte record,
// which is almost all flush: fsync or fdatasync, into a segment that grows
// with each write or one preallocated ahead of it. On Linux the default is
// fdatasync into a preallocated segment; on macOS both syncs are
// F_FULLFSYNC and segments are not preallocated. LEDGERD_BENCH_DIR picks
// the directory, so the disk under test need not be the one holding the
// temporary directory.
func BenchmarkFlush(b *testing.B) {
	rec := bytes.Repeat([]byte("x"), 200)
	for _, sync := range []string{"fsync", "fdatasync"} {
		for _, seg := range []string{"grow", "preallocated"} {
			b.Run(sync+"/"+seg, func(b *testing.B) {
				dir := b.TempDir()
				if d := os.Getenv("LEDGERD_BENCH_DIR"); d != "" {
					var err error
					if dir, err = os.MkdirTemp(d, "flush"); err != nil {
						b.Fatal(err)
					}
					defer os.RemoveAll(dir)
				}
				opts := Options{}
				if seg == "grow" {
					opts.Preallocate = -1
				}
				if sync == "fsync" {
					opts.WrapFile = func(f File) File { return fullSync{f} }
				}
				l, err := Open(dir, opts, nop)
				if err != nil {
					b.Fatal(err)
				}
				defer l.Close()
				for b.Loop() {
					if err := l.Append(rec); err != nil {
						b.Fatal(err)
					}
				}
				b.ReportMetric(float64(l.Allocations()), "allocations")
			})
		}
	}
}
