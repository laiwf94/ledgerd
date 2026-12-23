package wal

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"
)

// ScanRecords gives each record's end, and a segment cut at any of them is
// a log that opens at that record and takes appends again.
func TestScanRecordsCutsALog(t *testing.T) {
	dir := t.TempDir()
	opts := Options{SegmentBytes: 425}
	l, err := Open(dir, opts, nop)
	if err != nil {
		t.Fatal(err)
	}
	fill(t, l, 0, 12) // 5 records a segment: 1-5 and 6-10 sealed, 11-12 active
	l.Close()
	seg, err := os.ReadFile(filepath.Join(dir, segName(6)))
	if err != nil {
		t.Fatal(err)
	}
	var ends []int64
	err = ScanRecords(bytes.NewReader(seg), 6, func(i uint64, p []byte, end int64) (bool, error) {
		if want := fmt.Sprintf("record-%03d", i-1); string(p) != want {
			t.Fatalf("record %d is %q, want %q", i, p, want)
		}
		ends = append(ends, end)
		return true, nil
	})
	if err != nil || len(ends) != 5 || ends[4] >= int64(len(seg)) {
		t.Fatalf("scanned %v of a %d-byte segment: %v", ends, len(seg), err)
	}
	for k, end := range ends {
		cut := t.TempDir()
		copyLog(t, dir, cut)
		os.Remove(filepath.Join(cut, segName(11)))
		if err := os.WriteFile(filepath.Join(cut, segName(6)), seg[:end], 0o600); err != nil {
			t.Fatal(err)
		}
		if err := writeManifest(OSFS{}, cut, []uint64{1, 6}, nil); err != nil {
			t.Fatal(err)
		}
		last := uint64(6 + k)
		got := collect(t, cut, opts)
		if len(got) != int(last) || got[len(got)-1] != fmt.Sprintf("%d:record-%03d", last, last-1) {
			t.Fatalf("cut after record %d replays %q", last, got)
		}
		l, err := Open(cut, opts, nop)
		if err != nil {
			t.Fatal(err)
		}
		fill(t, l, 100, 7)
		l.Close()
		if got := collect(t, cut, opts); len(got) != int(last)+7 || got[last] != fmt.Sprintf("%d:record-100", last+1) {
			t.Fatalf("after appending to a log cut at %d: %q", last, got)
		}
	}
	// Stopping early stops; a torn last line ends the scan cleanly.
	n := 0
	if err := ScanRecords(bytes.NewReader(seg), 6, func(uint64, []byte, int64) (bool, error) { n++; return n < 2, nil }); err != nil || n != 2 {
		t.Fatalf("stopped after %d: %v", n, err)
	}
	n = 0
	torn := seg[:ends[2]+10]
	if err := ScanRecords(bytes.NewReader(torn), 6, func(uint64, []byte, int64) (bool, error) { n++; return true, nil }); err != nil || n != 3 {
		t.Fatalf("torn: %d records, %v", n, err)
	}
}

func TestScanRecordsDamage(t *testing.T) {
	dir := t.TempDir()
	l, err := Open(dir, Options{SegmentBytes: 425}, nop)
	if err != nil {
		t.Fatal(err)
	}
	fill(t, l, 0, 8)
	l.Close()
	seg, err := os.ReadFile(filepath.Join(dir, segName(1)))
	if err != nil {
		t.Fatal(err)
	}
	all := func(uint64, []byte, int64) (bool, error) { return true, nil }
	cases := map[string][]byte{
		"a flipped byte mid-segment": func() []byte { b := bytes.Clone(seg); b[100] ^= 1; return b }(),
		"data after the seal":        append(bytes.Clone(seg), "00000000 x\n"...),
		"a wrong first index":        seg,
	}
	for name, b := range cases {
		first := uint64(1)
		if name == "a wrong first index" {
			first = 2
		}
		if err := ScanRecords(bytes.NewReader(b), first, all); !errors.Is(err, ErrCorrupt) {
			t.Errorf("%s: %v", name, err)
		}
	}
	boom := errors.New("boom")
	if err := ScanRecords(bytes.NewReader(seg), 1, func(uint64, []byte, int64) (bool, error) { return false, boom }); !errors.Is(err, boom) {
		t.Fatalf("fn's error: %v", err)
	}
}
