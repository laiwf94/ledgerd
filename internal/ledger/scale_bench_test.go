package ledger

import (
	"bufio"
	"context"
	"flag"
	"fmt"
	"os"
	"runtime"
	"runtime/pprof"
	"strconv"
	"strings"
	"testing"
	"time"
)

// BenchmarkScale builds a ledger of b.N journal entries on disk, then closes
// and reopens it, and reports what it costs to hold and to start:
//
//   - heap-B/entry: live heap per entry once the ledger is built, after a
//     collection (accounts, transfers, journal, history and indexes);
//   - reopen-heap-B/entry: the same after the reopen, which reads the
//     snapshot Close wrote and replays nothing;
//   - startup-s: how long that reopen took, invariant check included, and
//     invariant-check-s: how long one more check takes on its own;
//   - snapshot-B/entry and peak-RSS-MB (Linux only, the whole test process).
//
// Only Close takes a snapshot. Transfers go in batches of 1,000 single-phase transfers between 10,000
// accounts, so the build is quick and the shape of the state is what a
// payments ledger holds: two lines per entry. Run it with GOGC tuned down or
// GOMEMLIMIT set for large N, since collection headroom otherwise doubles
// the peak:
//
//	go test -run=^$ -bench=Scale -benchtime=5000000x -timeout=60m ./internal/ledger/
//
// -scale.heapprofile=heap.out writes a heap profile of the reopened ledger,
// which shows where the live heap is by allocation site (go tool pprof
// -sample_index=inuse_space -top heap.out). Add -test.memprofilerate=4096
// for a finer one.
var scaleHeapProfile = flag.String("scale.heapprofile", "", "BenchmarkScale writes a heap profile of the reopened ledger here")

func BenchmarkScale(b *testing.B) {
	const accounts, batch = 10_000, 1_000
	dir := b.TempDir()
	opts := Options{Dir: dir, SweepInterval: -1, SnapshotEvery: 1 << 30, MaxBatch: 64}
	l, err := Open(opts)
	if err != nil {
		b.Fatal(err)
	}
	ctx := context.Background()
	for i := 0; i < accounts; i++ {
		if _, err := l.Do(ctx, openAcct(fmt.Sprintf("acct-%05d", i), "USD", Debit), nil); err != nil {
			b.Fatal(err)
		}
	}
	base := heapLive()
	b.ResetTimer()
	specs := make([]TransferSpec, 0, batch)
	for n := 0; n < b.N; {
		specs = specs[:0]
		for ; len(specs) < batch && n < b.N; n++ {
			from, to := (n*7919)%accounts, (n*104729+1)%accounts
			if from == to {
				to = (to + 1) % accounts
			}
			specs = append(specs, TransferSpec{Currency: "USD", Postings: []PostingSpec{
				dr(fmt.Sprintf("acct-%05d", from), int64(n%1000+1)), cr(fmt.Sprintf("acct-%05d", to), int64(n%1000+1))}})
		}
		if _, err := l.Do(ctx, Command{CreateBatch: &BatchSpec{Transfers: specs}}, nil); err != nil {
			b.Fatal(err)
		}
	}
	b.StopTimer()
	if got := l.Head(); got != uint64(b.N) {
		b.Fatalf("head %d, want %d", got, b.N)
	}
	built := heapLive()
	if err := l.Close(); err != nil {
		b.Fatal(err)
	}
	l = nil
	runtime.GC()
	start := time.Now()
	l, err = Open(opts)
	if err != nil {
		b.Fatal(err)
	}
	startup := time.Since(start)
	reopened := heapLive()
	defer l.Close()
	if *scaleHeapProfile != "" {
		if err := writeHeapProfile(*scaleHeapProfile); err != nil {
			b.Fatal(err)
		}
	}
	check := time.Now()
	if v := l.CheckInvariants(); len(v) > 0 {
		b.Fatal(v[0])
	}
	checked := time.Since(check)
	if got := l.Head(); got != uint64(b.N) {
		b.Fatalf("reopened at head %d, want %d", got, b.N)
	}
	snap, err := snapshotBytes(dir)
	if err != nil {
		b.Fatal(err)
	}
	b.ReportMetric(float64(built-base)/float64(b.N), "heap-B/entry")
	b.ReportMetric(float64(reopened)/float64(b.N), "reopen-heap-B/entry")
	b.ReportMetric(startup.Seconds(), "startup-s")
	b.ReportMetric(checked.Seconds(), "invariant-check-s")
	b.ReportMetric(float64(snap)/float64(b.N), "snapshot-B/entry")
	if kb := procStatusKB("VmHWM"); kb > 0 {
		b.ReportMetric(float64(kb)/1024, "peak-RSS-MB")
	}
}

// heapLive returns the live heap after a full collection.
func heapLive() uint64 {
	runtime.GC()
	var m runtime.MemStats
	runtime.ReadMemStats(&m)
	return m.HeapAlloc
}

func writeHeapProfile(path string) error {
	f, err := os.Create(path)
	if err != nil {
		return err
	}
	runtime.GC()
	if err := pprof.WriteHeapProfile(f); err != nil {
		f.Close()
		return err
	}
	return f.Close()
}

// snapshotBytes returns the size of the newest snapshot file in dir.
func snapshotBytes(dir string) (int64, error) {
	ents, err := os.ReadDir(dir)
	if err != nil {
		return 0, err
	}
	var newest os.DirEntry
	for _, e := range ents {
		if strings.HasPrefix(e.Name(), "snapshot") && (newest == nil || e.Name() > newest.Name()) {
			newest = e
		}
	}
	if newest == nil {
		return 0, fmt.Errorf("no snapshot in %s", dir)
	}
	fi, err := newest.Info()
	if err != nil {
		return 0, err
	}
	return fi.Size(), nil
}

// procStatusKB reads a kB field of /proc/self/status, or returns 0 where
// there is none.
func procStatusKB(field string) int64 {
	f, err := os.Open("/proc/self/status")
	if err != nil {
		return 0
	}
	defer f.Close()
	s := bufio.NewScanner(f)
	for s.Scan() {
		if rest, ok := strings.CutPrefix(s.Text(), field+":"); ok {
			n, _ := strconv.ParseInt(strings.TrimSuffix(strings.TrimSpace(rest), " kB"), 10, 64)
			return n
		}
	}
	return 0
}
