package wal

import (
	"errors"
	"io"
	"math/rand"
	"os"
	"path/filepath"
	"testing"
)

// A log created part way through takes a copy of another log's segments from
// there on, links every record after its first, and reopens and reads back
// like the original.
func TestCreateStartsALogPartWayThrough(t *testing.T) {
	src, err := Open(t.TempDir(), Options{SegmentBytes: 600}, nop)
	if err != nil {
		t.Fatal(err)
	}
	defer src.Close()
	rng := rand.New(rand.NewSource(11))
	next := 0
	for src.Segments() < 6 {
		appendRandom(t, src, rng, &next)
	}
	if _, err := src.DropBefore(src.SegmentInfos()[3].First); err != nil {
		t.Fatal(err)
	}
	start := src.FirstIndex()
	if start == 1 {
		t.Fatal("nothing was dropped")
	}

	dir := filepath.Join(t.TempDir(), "copy")
	if got, ok, err := NewestSegment(nil, dir); ok || err != nil || got != 0 {
		t.Fatalf("NewestSegment of no log = %d, %v, %v", got, ok, err)
	}
	if err := Create(dir, Options{}, start); err != nil {
		t.Fatal(err)
	}
	if got, ok, err := NewestSegment(nil, dir); !ok || err != nil || got != start {
		t.Fatalf("NewestSegment = %d, %v, %v; want %d", got, ok, err, start)
	}
	dst, err := Open(dir, Options{SegmentBytes: 1 << 20}, func(uint64, []byte) error {
		t.Fatal("an empty log replayed a record")
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if tail := dst.Tail(); tail.First != start || tail.Next != start || tail.Bytes != 0 || dst.FirstIndex() != start {
		t.Fatalf("new log's tail is %+v", tail)
	}
	got := follow(t, src, dst, rng)
	for i := 0; i < 40; i++ {
		appendRandom(t, src, rng, &next)
	}
	got = append(got, follow(t, src, dst, rng)...)
	sameLog(t, src, dst)
	if len(got) == 0 || got[0].Index != start || got[len(got)-1].Index != src.NextIndex()-1 {
		t.Fatalf("copied records %d to %d, want %d to %d", got[0].Index, got[len(got)-1].Index, start, src.NextIndex()-1)
	}
	if newest, _, _ := NewestSegment(nil, dir); newest != src.Tail().First {
		t.Fatalf("NewestSegment = %d, want %d", newest, src.Tail().First)
	}
	dst.Close()

	n := start
	if _, err := Read(dir, func(index uint64, _ []byte) error {
		if index != n {
			t.Fatalf("read record %d, want %d", index, n)
		}
		n++
		return nil
	}); err != nil || n != src.NextIndex() {
		t.Fatalf("Read reached %d (%v), want %d", n, err, src.NextIndex())
	}
	if dst, err = Open(dir, Options{}, nop); err != nil {
		t.Fatal(err)
	}
	defer dst.Close()
	if dst.Head() != src.Head() || dst.NextIndex() != src.NextIndex() {
		t.Fatal("the reopened copy lost its head")
	}

	// The copy's first record cannot be checked against the record before
	// it, but every later one is: a record that does not link to the copy's
	// newest is refused.
	other, err := Open(t.TempDir(), Options{}, nop)
	if err != nil {
		t.Fatal(err)
	}
	defer other.Close()
	if err := other.Append([]byte(`{"n":"elsewhere"}`)); err != nil {
		t.Fatal(err)
	}
	_, r, err := other.ReadSegment(1, 0)
	if err != nil {
		t.Fatal(err)
	}
	line, err := io.ReadAll(r)
	r.Close()
	if err != nil {
		t.Fatal(err)
	}
	tail := dst.Tail()
	if _, err := dst.Mirror(tail.First, tail.Bytes, line); !errors.Is(err, ErrShipped) {
		t.Fatalf("Mirror of an unlinked record = %v, want ErrShipped", err)
	}
}

func TestCreateRefusals(t *testing.T) {
	dir := t.TempDir()
	if err := Create(dir, Options{}, 0); err == nil {
		t.Fatal("Create at record 0 succeeded")
	}
	l, err := Open(dir, Options{}, nop)
	if err != nil {
		t.Fatal(err)
	}
	if err := Create(dir, Options{}, 9); !errors.Is(err, ErrLocked) {
		t.Fatalf("Create on an open log = %v, want ErrLocked", err)
	}
	l.Close()
	if err := Create(dir, Options{}, 9); !errors.Is(err, ErrExists) {
		t.Fatalf("Create on a log = %v, want ErrExists", err)
	}

	// An empty segment left by a crash during creation is cleared; one
	// holding bytes is damage.
	dir = t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, segName(4)), nil, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := Create(dir, Options{}, 7); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(dir, segName(4))); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("the leftover segment is still there: %v", err)
	}
	dir = t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, segName(4)), []byte("x\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := Create(dir, Options{}, 7); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("Create beside a segment with bytes = %v, want ErrCorrupt", err)
	}

	// A damaged manifest is reported, not taken for no log.
	dir = t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, manifestName), []byte("junk\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, _, err := NewestSegment(nil, dir); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("NewestSegment of a damaged manifest = %v, want ErrCorrupt", err)
	}
}
