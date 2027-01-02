package reports

import (
	"context"
	"flag"
	"fmt"
	"io"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/laiwf94/ledgerd/internal/ledger"
)

// exportEntries is the journal BenchmarkExport reads. The roadmap's bound
// is a 12-month trial balance of 10 million entries in under 10 seconds:
//
//	go test -run=^$ -bench=Export -benchtime=3x -export.entries=10000000 -timeout=30m ./internal/ledger/reports/
var exportEntries = flag.Int("export.entries", 1_000_000, "journal entries BenchmarkExport builds")

var exportBench struct {
	once sync.Once
	l    *ledger.Ledger
	err  error
}

// exportLedger builds, once, a ledger like the one ledger's BenchmarkReports
// reads: five typed roots with 40 leaves each, and two-line transfers
// between the leaves in batches of 1,000, the clock running through 2026 as
// they go in.
func exportLedger() (*ledger.Ledger, error) {
	exportBench.once.Do(func() {
		c := &clock{t: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)}
		l, err := ledger.Open(ledger.Options{Clock: c.Now, SweepInterval: -1, MaxBatch: 64})
		if err != nil {
			exportBench.err = err
			return
		}
		ctx := context.Background()
		var leaves []string
		for i, typ := range []ledger.AccountType{ledger.TypeAsset, ledger.TypeLiability, ledger.TypeEquity, ledger.TypeRevenue, ledger.TypeExpense} {
			root := string(typ)
			cmds := []ledger.Command{acct(root, "USD", typ, strconv.Itoa((i+1)*1000), "", "")}
			for k := range 40 {
				id := fmt.Sprintf("%s-%02d", root, k)
				cmds = append(cmds, acct(id, "USD", "", strconv.Itoa((i+1)*1000+k+1), root, ""))
				leaves = append(leaves, id)
			}
			for _, cmd := range cmds {
				if _, err := l.Do(ctx, cmd, nil); err != nil {
					exportBench.err = err
					return
				}
			}
		}
		n := *exportEntries
		const batch = 1_000
		step := 365 * 24 * time.Hour / time.Duration(max(n/batch, 1))
		specs := make([]ledger.TransferSpec, 0, batch)
		for i := 0; i < n; {
			specs = specs[:0]
			for ; len(specs) < batch && i < n; i++ {
				from, to := (i*7919)%len(leaves), (i*104729+1)%len(leaves)
				if from == to {
					to = (to + 1) % len(leaves)
				}
				amt := int64(i%1000 + 1)
				specs = append(specs, ledger.TransferSpec{Currency: "USD", Postings: []ledger.PostingSpec{
					{Account: leaves[from], Direction: ledger.Debit, Amount: amt}, {Account: leaves[to], Direction: ledger.Credit, Amount: amt}}})
			}
			if _, err := l.Do(ctx, ledger.Command{CreateBatch: &ledger.BatchSpec{Transfers: specs}}, nil); err != nil {
				exportBench.err = err
				return
			}
			c.Advance(step)
		}
		exportBench.l = l
	})
	return exportBench.l, exportBench.err
}

// BenchmarkExport exports each report for the twelve months of 2026, in
// both formats, reporting the time per journal entry and the seconds one
// export takes.
func BenchmarkExport(b *testing.B) {
	l, err := exportLedger()
	if err != nil {
		b.Fatal(err)
	}
	head := l.Head()
	s := signer(b)
	for _, kind := range kinds {
		for _, format := range []Format{CSV, JSON} {
			b.Run(fmt.Sprintf("%s/%s", kind, format), func(b *testing.B) {
				b.ReportAllocs()
				sp := Spec{Kind: kind, Format: format, Every: Month, From: "2026-01-01", To: "2026-12-31"}
				for b.Loop() {
					m, err := Export(io.Discard, l, sp, s, time.Now())
					if err != nil {
						b.Fatal(err)
					}
					if m.Periods != 12 {
						b.Fatalf("%d periods", m.Periods)
					}
				}
				per := float64(b.Elapsed().Nanoseconds()) / float64(b.N)
				b.ReportMetric(per/float64(head), "ns/entry")
				b.ReportMetric(per/1e9, "s/export")
			})
		}
	}
}
