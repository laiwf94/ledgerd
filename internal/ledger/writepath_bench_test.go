package ledger

import (
	"context"
	"fmt"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
)

// BenchmarkWritePath reports the heap allocations and bytes per transfer of
// Do for single-phase transfers between existing accounts: validation, the
// queue, the writer, the log record and, on disk, the log append. Commands
// are built before the timer, so only the ledger's own allocations count,
// from every goroutine (the writer included).
//
//	go test -run=^$ -bench=WritePath -benchtime=200000x ./internal/ledger/
func BenchmarkWritePath(b *testing.B) {
	for _, disk := range []bool{false, true} {
		for _, clients := range []int{1, 64} {
			where := "memory"
			if disk {
				where = "disk"
			}
			b.Run(fmt.Sprintf("%s/clients=%d", where, clients), func(b *testing.B) { benchWritePath(b, disk, clients) })
		}
	}
}

func benchWritePath(b *testing.B, disk bool, clients int) {
	const sinks = 64
	opts := Options{SweepInterval: -1, SnapshotEvery: -1}
	if disk {
		opts.Dir = b.TempDir()
	}
	l, err := Open(opts)
	if err != nil {
		b.Fatal(err)
	}
	defer l.Close()
	ctx := context.Background()
	if _, err := l.Do(ctx, openAcct("source", "USD", Debit), nil); err != nil {
		b.Fatal(err)
	}
	for i := 0; i < sinks; i++ {
		if _, err := l.Do(ctx, openAcct(fmt.Sprintf("sink%d", i), "USD", Credit), nil); err != nil {
			b.Fatal(err)
		}
	}
	cmds := make([]Command, b.N)
	for i := range cmds {
		cmds[i] = move(dr("source", 1), cr(fmt.Sprintf("sink%d", i%sinks), 1))
	}
	head := l.Head()
	var next atomic.Int64
	var wg sync.WaitGroup
	var before, after runtime.MemStats
	runtime.GC()
	b.ResetTimer()
	runtime.ReadMemStats(&before)
	for c := 0; c < clients; c++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				i := next.Add(1) - 1
				if i >= int64(b.N) {
					return
				}
				if _, err := l.Do(ctx, cmds[i], nil); err != nil {
					b.Error(err)
					return
				}
			}
		}()
	}
	wg.Wait()
	runtime.ReadMemStats(&after)
	b.StopTimer()
	if got := l.Head() - head; got != uint64(b.N) {
		b.Fatalf("head moved by %d entries, want %d", got, b.N)
	}
	n := float64(b.N)
	b.ReportMetric(n/b.Elapsed().Seconds(), "transfers/s")
	b.ReportMetric(float64(after.Mallocs-before.Mallocs)/n, "allocs/transfer")
	b.ReportMetric(float64(after.TotalAlloc-before.TotalAlloc)/n, "B/transfer")
}
