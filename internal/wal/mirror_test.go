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
	"testing"
)

// follow copies whatever src holds past dst's tail into dst through
// Mirror, in pieces cut at random line boundaries, and returns the
// records it appended. It stops when dst has caught up with src.
func follow(t *testing.T, src, dst *Log, rng *rand.Rand) []Record {
	t.Helper()
	var out []Record
	for {
		tail := dst.Tail()
		info, r, err := src.ReadSegment(tail.First, tail.Bytes)
		if err != nil {
			t.Fatalf("segment %d at %d: %v", tail.First, tail.Bytes, err)
		}
		body, err := io.ReadAll(r)
		r.Close()
		if err != nil {
			t.Fatal(err)
		}
		if len(body) == 0 {
			if info.Sealed {
				t.Fatalf("segment %d is sealed but the copy has not moved past it", tail.First)
			}
			return out
		}
		at := tail.Bytes
		for len(body) > 0 {
			cut := linePrefix(body, rng)
			recs, err := dst.Mirror(tail.First, at, body[:cut])
			if err != nil {
				t.Fatalf("mirroring %d bytes of segment %d at %d: %v", cut, tail.First, at, err)
			}
			for _, rec := range recs {
				rec.Payload = slices.Clone(rec.Payload)
				out = append(out, rec)
			}
			at += int64(cut)
			body = body[cut:]
		}
		if got := dst.Tail(); info.Sealed {
			if got.First != info.First+info.Records || got.Bytes != 0 {
				t.Fatalf("after the seal of segment %d the copy's tail is %+v", info.First, got)
			}
		} else if got.Bytes != info.Bytes || got.CRC != info.CRC {
			t.Fatalf("segment %d: copy is %d bytes (crc %08x), leader %d (crc %08x)", info.First, got.Bytes, got.CRC, info.Bytes, info.CRC)
		}
	}
}

// linePrefix returns the length of a random run of whole lines at the start
// of b, at least one.
func linePrefix(b []byte, rng *rand.Rand) int {
	n := 0
	for {
		nl := bytes.IndexByte(b[n:], '\n')
		n += nl + 1
		if n == len(b) || rng.Intn(3) == 0 {
			return n
		}
	}
}

func appendRandom(t *testing.T, l *Log, rng *rand.Rand, next *int) {
	t.Helper()
	batch := make([][]byte, 1+rng.Intn(4))
	for i := range batch {
		batch[i] = fmt.Appendf(nil, `{"n":%d,"pad":"%s"}`, *next, bytes.Repeat([]byte("y"), rng.Intn(90)))
		*next++
	}
	if err := l.Append(batch...); err != nil {
		t.Fatal(err)
	}
}

// sameLog fails unless a and b report the same segments, next index and
// head, and every segment file holds the same bytes.
func sameLog(t *testing.T, a, b *Log) {
	t.Helper()
	sa, sb := a.Status(), b.Status()
	if !slices.Equal(sa.Segments, sb.Segments) || sa.Next != sb.Next || sa.Head != sb.Head {
		t.Fatalf("logs differ:\n%+v\n%+v", sa, sb)
	}
	for _, si := range sa.Segments {
		x, err := readSeg(filepath.Join(a.dir, segName(si.First)))
		if err != nil {
			t.Fatal(err)
		}
		y, err := readSeg(filepath.Join(b.dir, segName(si.First)))
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(x, y) {
			t.Fatalf("segment %d differs", si.First)
		}
	}
}

func TestMirrorMakesAByteIdenticalCopy(t *testing.T) {
	src, err := Open(t.TempDir(), Options{SegmentBytes: 600}, nop)
	if err != nil {
		t.Fatal(err)
	}
	defer src.Close()
	dstDir := t.TempDir()
	// The copy's own segment size does not matter: seals come from the leader.
	dst, err := Open(dstDir, Options{SegmentBytes: 1 << 20}, nop)
	if err != nil {
		t.Fatal(err)
	}
	rng := rand.New(rand.NewSource(7))
	next := 0
	var got []Record
	for round := 0; round < 300; round++ {
		appendRandom(t, src, rng, &next)
		if rng.Intn(4) == 0 {
			got = append(got, follow(t, src, dst, rng)...)
		}
		if round == 150 {
			// A restart in the middle of a segment resumes where it stopped.
			dst.Close()
			if dst, err = Open(dstDir, Options{SegmentBytes: 1 << 20}, nop); err != nil {
				t.Fatal(err)
			}
		}
	}
	got = append(got, follow(t, src, dst, rng)...)
	defer dst.Close()
	if src.Segments() < 8 {
		t.Fatalf("only %d segments; the test needs rolls", src.Segments())
	}
	sameLog(t, src, dst)
	if len(got) != next {
		t.Fatalf("mirrored %d records, want %d", len(got), next)
	}
	var want []Record
	h := Hash{}
	if _, err := Read(src.dir, func(i uint64, p []byte) error {
		line := EncodeChained(nil, h, p)
		h = LineHash(line)
		want = append(want, Record{Index: i, Payload: slices.Clone(p), Hash: h})
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	for i := range want {
		if got[i].Index != want[i].Index || !bytes.Equal(got[i].Payload, want[i].Payload) || got[i].Hash != want[i].Hash {
			t.Fatalf("record %d: got %d %q %s, want %d %q %s", i, got[i].Index, got[i].Payload, got[i].Hash, want[i].Index, want[i].Payload, want[i].Hash)
		}
	}

	// The copy is a log of its own: it reopens to the same head and takes
	// appends, which continue its chain.
	dst.Close()
	if dst, err = Open(dstDir, Options{SegmentBytes: 600}, nop); err != nil {
		t.Fatal(err)
	}
	if dst.Head() != src.Head() || dst.NextIndex() != src.NextIndex() {
		t.Fatal("the reopened copy has a different head")
	}
	if err := dst.Append([]byte("after"), []byte("promotion")); err != nil {
		t.Fatal(err)
	}
	if err := src.Append([]byte("after"), []byte("promotion")); err != nil {
		t.Fatal(err)
	}
	if dst.Head() != src.Head() {
		t.Fatal("the same appends on both logs give different heads")
	}
}

// Records written before the chain, adopted from a legacy file, are copied
// as they are, and the chained records after them still link up.
func TestMirrorCopiesUnchainedRecords(t *testing.T) {
	root := t.TempDir()
	var data []byte
	for _, r := range []string{"h", "a", "b"} {
		data = Encode(data, []byte(r))
	}
	legacy := filepath.Join(root, "ledger.wal")
	if err := os.WriteFile(legacy, data, 0o600); err != nil {
		t.Fatal(err)
	}
	src, err := Open(filepath.Join(root, "wal"), Options{Legacy: legacy, SegmentBytes: 300}, nop)
	if err != nil {
		t.Fatal(err)
	}
	defer src.Close()
	rng := rand.New(rand.NewSource(3))
	next := 0
	for i := 0; i < 20; i++ {
		appendRandom(t, src, rng, &next)
	}
	dst, err := Open(t.TempDir(), Options{}, nop)
	if err != nil {
		t.Fatal(err)
	}
	defer dst.Close()
	recs := follow(t, src, dst, rng)
	if len(recs) != next+3 || string(recs[0].Payload) != "h" {
		t.Fatalf("mirrored %d records starting %q", len(recs), recs[0].Payload)
	}
	sameLog(t, src, dst)

	// An unchained record after chained ones is refused, as Open refuses it.
	tail := dst.Tail()
	if _, err := dst.Mirror(tail.First, tail.Bytes, Encode(nil, []byte("old"))); !errors.Is(err, ErrShipped) {
		t.Fatalf("unchained record after chained ones: %v", err)
	}
}

func TestMirrorRefusesBadBytes(t *testing.T) {
	src, err := Open(t.TempDir(), Options{SegmentBytes: 400}, nop)
	if err != nil {
		t.Fatal(err)
	}
	defer src.Close()
	rng := rand.New(rand.NewSource(5))
	next := 0
	for src.Segments() < 2 {
		appendRandom(t, src, rng, &next)
	}
	sealed := src.SegmentInfos()[0]
	_, r, err := src.ReadSegment(1, 0)
	if err != nil {
		t.Fatal(err)
	}
	seg, _ := io.ReadAll(r)
	r.Close()
	firstLine := bytes.IndexByte(seg, '\n') + 1
	sealAt := bytes.LastIndex(seg, []byte(sealPrefix))

	flip := func(b []byte, i int) []byte {
		c := slices.Clone(b)
		c[i] ^= 0x01
		return c
	}
	badSeal := slices.Clone(seg)
	badSeal = append(badSeal[:sealAt], encodeFooter(footer{first: 1, count: sealed.Records + 1, bytes: int64(sealAt), crc: crcOf(seg[:sealAt])})...)
	cases := []struct {
		name   string
		first  uint64
		offset int64
		b      []byte
		want   error
	}{
		{"wrong segment", 2, 0, seg[:firstLine], ErrNotTail},
		{"wrong offset", 1, 5, seg[:firstLine], ErrNotTail},
		{"cut inside a line", 1, 0, seg[:firstLine+3], ErrShipped},
		{"damaged record", 1, 0, flip(seg[:firstLine], 20), ErrShipped},
		{"damaged checksum", 1, 0, flip(seg[:firstLine], 2), ErrShipped},
		{"seal that disagrees", 1, 0, badSeal, ErrShipped},
		{"damaged seal", 1, 0, flip(seg, sealAt+8), ErrShipped},
		{"data after the seal", 1, 0, append(slices.Clone(seg), seg[:firstLine]...), ErrShipped},
		{"seal with nothing before it", 1, 0, seg[sealAt:], ErrShipped},
		{"line longer than any record", 1, 0, append(bytes.Repeat([]byte("a"), maxLine+1), '\n'), ErrShipped},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			dst, err := Open(t.TempDir(), Options{}, nop)
			if err != nil {
				t.Fatal(err)
			}
			defer dst.Close()
			before := dst.Tail()
			recs, err := dst.Mirror(c.first, c.offset, c.b)
			if !errors.Is(err, c.want) || recs != nil {
				t.Fatalf("got %d records, %v; want %v", len(recs), err, c.want)
			}
			if after := dst.Tail(); after != before || dst.Syncs() != 0 {
				t.Fatalf("the refused bytes changed the log: %+v to %+v", before, after)
			}
		})
	}

	// A copy that holds another history refuses the leader's next record:
	// it links to a line the copy does not have.
	t.Run("diverged history", func(t *testing.T) {
		dst, err := Open(t.TempDir(), Options{}, nop)
		if err != nil {
			t.Fatal(err)
		}
		defer dst.Close()
		if err := dst.Append([]byte("x")); err != nil {
			t.Fatal(err)
		}
		tail := dst.Tail()
		second := seg[firstLine:]
		second = second[:bytes.IndexByte(second, '\n')+1]
		if _, err := dst.Mirror(1, tail.Bytes, second); !errors.Is(err, ErrShipped) || !errors.Is(err, errChain) {
			t.Fatalf("diverged copy: %v", err)
		}
	})

	// The whole sealed segment, in one piece, seals the copy too.
	t.Run("whole segment", func(t *testing.T) {
		dst, err := Open(t.TempDir(), Options{}, nop)
		if err != nil {
			t.Fatal(err)
		}
		defer dst.Close()
		recs, err := dst.Mirror(1, 0, seg)
		if err != nil || uint64(len(recs)) != sealed.Records {
			t.Fatalf("got %d records, %v", len(recs), err)
		}
		if got := dst.SegmentInfos(); len(got) != 2 || got[0] != sealed || got[1].First != sealed.Records+1 {
			t.Fatalf("segments %+v, leader's first %+v", got, sealed)
		}
		if _, err := dst.Mirror(1, sealed.Bytes, nil); !errors.Is(err, ErrNotTail) {
			t.Fatalf("bytes for the sealed segment: %v", err)
		}
		if recs, err := dst.Mirror(sealed.Records+1, 0, nil); err != nil || recs != nil {
			t.Fatalf("nothing at the tail: %d, %v", len(recs), err)
		}
	})
}

func TestMirrorWriteFailuresBreakTheLog(t *testing.T) {
	src, err := Open(t.TempDir(), Options{SegmentBytes: 400}, nop)
	if err != nil {
		t.Fatal(err)
	}
	defer src.Close()
	rng := rand.New(rand.NewSource(9))
	next := 0
	for src.Segments() < 2 {
		appendRandom(t, src, rng, &next)
	}
	_, r, _ := src.ReadSegment(1, 0)
	seg, _ := io.ReadAll(r)
	r.Close()
	sealAt := bytes.LastIndex(seg, []byte(sealPrefix))
	for _, c := range []struct {
		name        string
		write, sync bool
		b           []byte
	}{
		{"write", true, false, seg[:sealAt]},
		{"fsync", false, true, seg[:sealAt]},
		{"write of a seal", true, false, seg},
		{"fsync of a seal", false, true, seg},
	} {
		t.Run(c.name, func(t *testing.T) {
			var ff *faultyFile
			dst, err := Open(t.TempDir(), Options{WrapFile: func(f File) File { ff = &faultyFile{File: f}; return ff }}, nop)
			if err != nil {
				t.Fatal(err)
			}
			defer dst.Close()
			ff.failWrite, ff.failSync = c.write, c.sync
			if _, err := dst.Mirror(1, 0, c.b); !errors.Is(err, ErrBroken) {
				t.Fatalf("got %v, want ErrBroken", err)
			}
			ff.failWrite, ff.failSync = false, false
			if _, err := dst.Mirror(1, 0, seg[:sealAt]); !errors.Is(err, ErrBroken) {
				t.Fatalf("after a failure: %v, want ErrBroken", err)
			}
		})
	}
}
