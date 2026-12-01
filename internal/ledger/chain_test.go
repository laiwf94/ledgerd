package ledger

import (
	"bytes"
	"errors"
	"os"
	"slices"
	"strings"
	"testing"

	"github.com/laiwf94/ledgerd/internal/wal"
)

// After a clean shutdown the log ends at the snapshot record, whose hash
// the snapshot holds, so a careful edit of any record (payload changed,
// link kept, checksum recomputed) stops startup and verify reports the
// directory damaged: records before the snapshot by the next record's
// link, the snapshot record by the chain head the snapshot holds. Records
// before the snapshot are never decoded at startup, so only the chain can
// catch an edit there.
func TestTamperedLogIsRefusedAtStartup(t *testing.T) {
	e := newEnv(t, true)
	e.standard()
	for i := range 4 {
		e.do(move(dr("bank", int64(10+i)), cr("alice", int64(10+i))))
	}
	id := e.do(hold(60, dr("alice", 5), cr("bob", 5))).Transfer.ID
	e.do(postCmd(id, 3))
	e.l.Close() // the last record is the snapshot record
	if rep, err := Verify(e.dir); err != nil || rep.Status != StatusSound || rep.Snapshots[0].Chain != rep.Log.Head {
		t.Fatalf("sound directory: %v %+v", err, rep)
	}

	path := activeSegment(t, e.dir)
	data, _ := os.ReadFile(path)
	lines := bytes.SplitAfter(data, []byte("\n"))
	lines = lines[:len(lines)-1] // the empty string after the last newline
	for k := range lines {
		forged := copyDir(t, e.dir, true)
		ls := append([][]byte(nil), lines...)
		line := ls[k]
		if line[8] != ':' {
			t.Fatalf("record %d is not chained", k+1)
		}
		var prev wal.Hash
		if k > 0 {
			prev = wal.LineHash(ls[k-1])
		}
		payload := append([]byte(nil), line[9+2*wal.HashSize+1:len(line)-1]...)
		// Move the time the record ran at, a field that, unlike a number
		// or a sequence, nothing else in the record checks.
		d := bytes.LastIndexAny(payload, "0123456789")
		if i := bytes.Index(payload, []byte(`"time":"`)); i >= 0 {
			d = i + 8 + bytes.IndexByte(payload[i+8:], '"') - 2 // the digit before the Z
		}
		payload[d] = '0' + (payload[d]-'0'+1)%10
		ls[k] = wal.EncodeChained(nil, prev, payload)
		if !bytes.Equal(ls[k][9:9+2*wal.HashSize], line[9:9+2*wal.HashSize]) {
			t.Fatalf("record %d: the forged line does not keep its link", k+1)
		}
		os.WriteFile(activeSegment(t, forged), bytes.Join(ls, nil), 0o600)

		_, err := Open(Options{Dir: forged, SweepInterval: -1})
		want := "hash chain broken"
		switch k {
		case 0:
			want = "" // the header is always decoded, which refuses this edit first
		case len(lines) - 1:
			want = "holds chain head"
		}
		if !errors.Is(err, wal.ErrCorrupt) || !strings.Contains(err.Error(), want) {
			t.Fatalf("edit of record %d of %d: err = %v, want %q", k+1, len(lines), err, want)
		}
		rep, err := Verify(forged)
		if err != nil || rep.Status != StatusDamaged {
			t.Fatalf("edit of record %d: verify %v %+v", k+1, err, rep)
		}
	}
}

// After a clean shutdown, deleting, copying or swapping any record of the
// log, the snapshot record included, stops startup and verify reports the
// directory damaged. Deleting the newest record, which leaves a sound but
// shorter log, is caught by the snapshot, which holds the chain head at
// that record.
func TestRecordsDeletedCopiedOrSwappedAreRefusedAtStartup(t *testing.T) {
	e := newEnv(t, true)
	e.standard()
	for i := range 3 {
		e.do(move(dr("bank", int64(10+i)), cr("alice", int64(10+i))))
	}
	e.l.Close()
	path := activeSegment(t, e.dir)
	data, _ := os.ReadFile(path)
	lines := bytes.SplitAfter(data, []byte("\n"))
	lines = lines[:len(lines)-1]
	n := len(lines)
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
	}
	checked := 0
	for name, rewrite := range rewrites {
		for k := range n {
			ls := rewrite(k)
			if ls == nil {
				continue
			}
			checked++
			forged := copyDir(t, e.dir, true)
			os.WriteFile(activeSegment(t, forged), bytes.Join(ls, nil), 0o600)
			l, err := Open(Options{Dir: forged, SweepInterval: -1})
			if err == nil {
				l.Close()
			}
			if !errors.Is(err, wal.ErrCorrupt) {
				t.Fatalf("record %d of %d %s: startup %v", k+1, n, name, err)
			}
			rep, verr := Verify(forged)
			if verr != nil || rep.Status != StatusDamaged {
				t.Fatalf("record %d of %d %s: startup %v, verify %v %+v", k+1, n, name, err, verr, rep)
			}
		}
	}
	t.Logf("%d rewrites of %d records refused", checked, n)
}
