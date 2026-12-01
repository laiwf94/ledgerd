package wal

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

// segLines splits a segment file into its lines, newline included.
func segLines(data []byte) [][]byte {
	var out [][]byte
	for len(data) > 0 {
		n := bytes.IndexByte(data, '\n') + 1
		if n == 0 {
			n = len(data)
		}
		out = append(out, data[:n])
		data = data[n:]
	}
	return out
}

// carefulEdit rewrites record index in the log in dir the way someone who
// knows the format would: a new payload of the same length, the link kept,
// the checksum recomputed and the segment's seal recomputed to match. Only
// the hash chain can tell.
func carefulEdit(t *testing.T, dir string, index uint64) {
	t.Helper()
	paths, err := SegmentPaths(dir)
	if err != nil {
		t.Fatal(err)
	}
	for _, p := range paths {
		first, _ := parseSegName(filepath.Base(p))
		data, _ := os.ReadFile(p)
		lines := segLines(data)
		recs := uint64(len(lines))
		sealed := len(lines) > 0 && bytes.HasPrefix(lines[len(lines)-1], []byte(sealPrefix))
		if sealed {
			recs--
		}
		if index < first || index >= first+recs {
			continue
		}
		line := lines[index-first]
		payload, prev, chained, err := decode(line[:len(line)-1])
		if err != nil || !chained {
			t.Fatalf("record %d: %v, chained %v", index, err, chained)
		}
		forged := bytes.ToUpper(payload)
		if bytes.Equal(forged, payload) {
			forged = bytes.ToLower(payload)
		}
		lines[index-first] = EncodeChained(nil, prev, forged)
		body := bytes.Join(lines[:recs], nil)
		if sealed {
			body = append(body, encodeFooter(footer{first: first, count: recs, bytes: int64(len(body)), crc: crcOf(body)})...)
		}
		if err := os.WriteFile(p, body, 0o600); err != nil {
			t.Fatal(err)
		}
		return
	}
	t.Fatalf("record %d is not in the log", index)
}

func cloneLog(t *testing.T, src string) string {
	t.Helper()
	dst := t.TempDir()
	copyLog(t, src, dst)
	return dst
}

// Every record links to the one before it, so a careful edit of any record
// but the newest is refused by Open, Read and Inspect, seals and checksums
// notwithstanding. The newest is vouched for only by the head kept
// elsewhere, which the edit changes.
func TestChainDetectsACarefulEditOfEveryRecord(t *testing.T) {
	dir := t.TempDir()
	l, err := Open(dir, Options{SegmentBytes: 255}, nop)
	if err != nil {
		t.Fatal(err)
	}
	const n = 10
	fill(t, l, 0, n)
	head := l.Head()
	if l.Segments() != 4 {
		t.Fatalf("%d segments", l.Segments())
	}
	l.Close()
	rep, err := Inspect(dir, "", func(uint64, []byte, Hash) error { return nil })
	if err != nil || len(rep.Damage) > 0 || rep.Head != head.String() || rep.ChainedFrom != 1 || rep.ManifestVersion != 2 {
		t.Fatalf("sound log: %+v %v", rep, err)
	}
	for k := uint64(1); k <= n; k++ {
		forged := cloneLog(t, dir)
		carefulEdit(t, forged, k)
		var applied []uint64
		l, err := Open(forged, Options{SegmentBytes: 255}, func(i uint64, _ []byte) error { applied = append(applied, i); return nil })
		_, rerr := Read(forged, nop)
		rep, ierr := Inspect(forged, "", func(uint64, []byte, Hash) error { return nil })
		if ierr != nil {
			t.Fatal(ierr)
		}
		if k == n {
			if err != nil || rerr != nil || len(rep.Damage) > 0 {
				t.Fatalf("edit of the newest record: open %v, read %v, inspect %v", err, rerr, rep.Damage)
			}
			if l.Head() == head || rep.Head == head.String() || rep.Head != l.Head().String() {
				t.Fatalf("edit of the newest record left the head at %s (inspect %s)", l.Head(), rep.Head)
			}
			l.Close()
			continue
		}
		if !errors.Is(err, ErrCorrupt) || !strings.Contains(err.Error(), "hash chain broken") || !errors.Is(rerr, ErrCorrupt) {
			t.Fatalf("edit of record %d: open %v, read %v", k, err, rerr)
		}
		if len(applied) != int(k) {
			t.Fatalf("edit of record %d: %d records applied before the break was found", k, len(applied))
		}
		if len(rep.Damage) == 0 || !strings.Contains(rep.Damage[0], fmt.Sprintf("record %d links to", k+1)) {
			t.Fatalf("edit of record %d: inspect %q", k, rep.Damage)
		}
	}
}

// A broken link is damage even on the last line, where a bad checksum
// would pass for a torn write: a torn write cannot produce a line whose
// checksum is right.
func TestChainBreakOnTheLastLineIsNotATornWrite(t *testing.T) {
	dir := t.TempDir()
	l, _ := Open(dir, Options{}, nop)
	fill(t, l, 0, 3)
	head := l.Head()
	l.Close()
	path := activePath(t, dir)
	good, _ := os.ReadFile(path)
	cases := map[string][]byte{
		"wrong link":            EncodeChained(nil, LineHash([]byte("elsewhere\n")), []byte("x")),
		"zero link":             EncodeChained(nil, Hash{}, []byte("x")),
		"unchained after chain": Encode(nil, []byte("x")),
	}
	for name, tail := range cases {
		t.Run(name, func(t *testing.T) {
			os.WriteFile(path, append(append([]byte{}, good...), tail...), 0o600)
			if _, err := Open(dir, Options{}, nop); !errors.Is(err, ErrCorrupt) {
				t.Fatalf("err = %v", err)
			}
			rep, _ := Inspect(dir, "", func(uint64, []byte, Hash) error { return nil })
			if len(rep.Damage) == 0 || len(rep.Repairable) > 0 {
				t.Fatalf("inspect: damage %q, repairable %q", rep.Damage, rep.Repairable)
			}
		})
	}
	// A well-linked line appended by hand is just a record.
	os.WriteFile(path, EncodeChained(append([]byte{}, good...), head, []byte("x")), 0o600)
	if got := collect(t, dir, Options{}); len(got) != 4 || got[3] != "4:x" {
		t.Fatalf("records %q", got)
	}
	// The first record of a log links to zero.
	os.WriteFile(path, EncodeChained(nil, LineHash([]byte("x\n")), []byte("a")), 0o600)
	if _, err := Open(dir, Options{}, nop); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("first record linking to non-zero: %v", err)
	}
}

// A log written before the chain keeps its unchained records; the next
// Open marks the manifest version 2 and every record appended after links
// to the newest unchained one.
func TestChainContinuesALogWrittenBeforeIt(t *testing.T) {
	dir := t.TempDir()
	var legacy []byte
	for _, p := range []string{"old-1", "old-2", "old-3"} {
		legacy = Encode(legacy, []byte(p))
	}
	os.WriteFile(filepath.Join(dir, segName(1)), legacy, 0o600)
	os.WriteFile(filepath.Join(dir, manifestName), encodeManifestVersion(1, []uint64{1}), 0o600)
	rep, _ := Inspect(dir, "", func(uint64, []byte, Hash) error { return nil })
	if len(rep.Damage) > 0 || rep.ManifestVersion != 1 || rep.ChainedFrom != 0 || rep.Head != LineHash(segLines(legacy)[2]).String() {
		t.Fatalf("legacy log: %+v", rep)
	}

	l, err := Open(dir, Options{}, nop)
	if err != nil {
		t.Fatal(err)
	}
	if _, v, _ := readManifest(OSFS{}, dir); v != 2 {
		t.Fatalf("manifest version %d after Open", v)
	}
	if l.Head() != LineHash(segLines(legacy)[2]) {
		t.Fatal("head is not the hash of the newest unchained record")
	}
	if err := l.Append([]byte("new-4"), []byte("new-5")); err != nil {
		t.Fatal(err)
	}
	l.Close()
	data, _ := os.ReadFile(activePath(t, dir))
	lines := segLines(data)
	if _, prev, chained, _ := decode(lines[3][:len(lines[3])-1]); !chained || prev != LineHash(lines[2]) {
		t.Fatal("the first chained record does not link to the last unchained one")
	}
	rep, _ = Inspect(dir, "", func(uint64, []byte, Hash) error { return nil })
	if len(rep.Damage) > 0 || rep.ChainedFrom != 4 || rep.Head != LineHash(lines[4]).String() {
		t.Fatalf("upgraded log: %+v", rep)
	}
	if got := collect(t, dir, Options{}); fmt.Sprint(got) != "[1:old-1 2:old-2 3:old-3 4:new-4 5:new-5]" {
		t.Fatalf("records %q", got)
	}

	// Changing the unchained record the chain starts from is caught; the
	// ones before it were never linked, which the report shows as
	// ChainedFrom.
	edit := func(i int, line []byte) string {
		forged := cloneLog(t, dir)
		ls := segLines(data)
		ls[i] = line
		os.WriteFile(filepath.Join(forged, segName(1)), bytes.Join(ls, nil), 0o600)
		return forged
	}
	if _, err := Open(edit(2, Encode(nil, []byte("OLD-3"))), Options{}, nop); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("edit of the record the chain starts from: %v", err)
	}
	if _, err := Open(edit(0, Encode(nil, []byte("OLD-1"))), Options{}, nop); err != nil {
		t.Fatalf("edit of a record before the chain: %v", err)
	}
	// Stripping the links off the chained records is caught too.
	if _, err := Open(edit(4, Encode(nil, []byte("new-5"))), Options{}, nop); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("an unchained record after chained ones: %v", err)
	}
}

// The chain runs across segments and survives dropping the old ones: the
// first link of a log that no longer starts at record 1 cannot be checked,
// every later one is, and the head is the same after a reopen.
func TestChainAcrossSegmentsAndDrops(t *testing.T) {
	dir := t.TempDir()
	opts := Options{SegmentBytes: 255}
	l, _ := Open(dir, opts, nop)
	fill(t, l, 0, 12)
	paths, _ := SegmentPaths(dir)
	for i := 1; i < len(paths); i++ {
		prevSeg, _ := os.ReadFile(paths[i-1])
		seg, _ := os.ReadFile(paths[i])
		pl := segLines(prevSeg)
		cur := segLines(seg)
		if _, prev, _, _ := decode(cur[0][:len(cur[0])-1]); prev != LineHash(pl[len(pl)-2]) {
			t.Fatalf("segment %d does not link to the last record of the one before", i)
		}
	}
	if n, err := l.DropBefore(7); n != 2 || err != nil {
		t.Fatalf("dropped %d: %v", n, err)
	}
	head := l.Head()
	l.Close()
	var hashes []Hash
	l, err := Open(dir, Options{SegmentBytes: 255, Hashes: func(i uint64, h Hash) { hashes = append(hashes, h) }}, nop)
	if err != nil {
		t.Fatal(err)
	}
	if l.FirstIndex() != 7 || l.Head() != head || len(hashes) != 6 || hashes[5] != head {
		t.Fatalf("first %d, head %s (want %s), %d hashes", l.FirstIndex(), l.Head(), head, len(hashes))
	}
	fill(t, l, 12, 2)
	l.Close()
	if _, err := Read(dir, nop); err != nil {
		t.Fatal(err)
	}
	carefulEdit(t, dir, 8)
	if _, err := Open(dir, opts, nop); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("edit after a drop: %v", err)
	}
}

func TestReplayChecksTheChain(t *testing.T) {
	a := EncodeChained(nil, Hash{}, []byte("a"))
	b := EncodeChained(nil, LineHash(a), []byte("b"))
	var got []string
	end, err := Replay(bytes.NewReader(append(append([]byte{}, a...), b...)), func(p []byte) error { got = append(got, string(p)); return nil })
	if err != nil || end != int64(len(a)+len(b)) || fmt.Sprint(got) != "[a b]" {
		t.Fatalf("replay: %v %d %q", err, end, got)
	}
	bad := EncodeChained(nil, LineHash(b), []byte("b"))
	if _, err := Replay(bytes.NewReader(append(append([]byte{}, a...), bad...)), func([]byte) error { return nil }); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("broken link: %v", err)
	}
}

// BenchmarkChainLink is the cost the chain adds to one 300-byte record:
// framing it with its link and hashing the line for the next one.
func BenchmarkChainLink(b *testing.B) {
	payload := bytes.Repeat([]byte("x"), 300)
	var head Hash
	buf := make([]byte, 0, 512)
	b.SetBytes(int64(len(payload)))
	for b.Loop() {
		buf = EncodeChained(buf[:0], head, payload)
		head = LineHash(buf)
	}
}

// TestChainDetectsRecordsDeletedDuplicatedSwappedOrInserted rewrites a log
// at every position the ways an edit that keeps each line's checksum
// right can: a record deleted, a record copied after itself, two records
// swapped, and a well-linked forged record slipped in after one. Every
// rewrite is damage that Open, Read and Inspect refuse and that cannot be
// repaired as a torn write, except deleting the newest record, which
// leaves a shorter sound log whose head differs from the one kept
// elsewhere.
func TestChainDetectsRecordsDeletedDuplicatedSwappedOrInserted(t *testing.T) {
	dir := t.TempDir()
	l, err := Open(dir, Options{}, nop)
	if err != nil {
		t.Fatal(err)
	}
	const n = 8
	fill(t, l, 0, n)
	head := l.Head()
	l.Close()
	good, _ := os.ReadFile(activePath(t, dir))
	lines := segLines(good)
	if len(lines) != n {
		t.Fatalf("%d lines", len(lines))
	}
	rewrites := map[string]func(k int) [][]byte{
		"deleted": func(k int) [][]byte { return slices.Delete(slices.Clone(lines), k, k+1) },
		"copied":  func(k int) [][]byte { return slices.Insert(slices.Clone(lines), k+1, lines[k]) },
		"swapped": func(k int) [][]byte {
			if k == n-1 {
				return nil
			}
			ls := slices.Clone(lines)
			ls[k], ls[k+1] = ls[k+1], ls[k]
			return ls
		},
		"inserted": func(k int) [][]byte {
			if k == n-1 {
				return nil // a well-linked line at the end is just a record
			}
			return slices.Insert(slices.Clone(lines), k+1, EncodeChained(nil, LineHash(lines[k]), []byte("forged")))
		},
	}
	checked := 0
	for name, rewrite := range rewrites {
		for k := range n {
			ls := rewrite(k)
			if ls == nil {
				continue
			}
			checked++
			forged := cloneLog(t, dir)
			if err := os.WriteFile(activePath(t, forged), bytes.Join(ls, nil), 0o600); err != nil {
				t.Fatal(err)
			}
			l, err := Open(forged, Options{}, nop)
			_, rerr := Read(forged, nop)
			rep, ierr := Inspect(forged, "", func(uint64, []byte, Hash) error { return nil })
			if ierr != nil {
				t.Fatal(ierr)
			}
			if name == "deleted" && k == n-1 {
				if err != nil || rerr != nil || len(rep.Damage) > 0 || l.Head() == head || rep.Head == head.String() {
					t.Fatalf("newest record deleted: open %v, read %v, inspect %q, head %s", err, rerr, rep.Damage, rep.Head)
				}
				l.Close()
				continue
			}
			if !errors.Is(err, ErrCorrupt) || !strings.Contains(err.Error(), "hash chain broken") || !errors.Is(rerr, ErrCorrupt) {
				t.Fatalf("record %d %s: open %v, read %v", k+1, name, err, rerr)
			}
			if len(rep.Damage) == 0 || len(rep.Repairable) > 0 {
				t.Fatalf("record %d %s: damage %q, repairable %q", k+1, name, rep.Damage, rep.Repairable)
			}
		}
	}
	t.Logf("%d rewrites checked", checked)
}
