package ledger

import (
	"context"
	"fmt"
	"math/rand/v2"
	"testing"
)

// histWorkload fills a ledger in memory with transfers and returns it with
// the IDs of its accounts. "mixed" spreads single-phase transfers and
// holds (a fifth of them, each later posted in part or voided) over 1,000
// accounts with amounts from 1 to 1,000,000 minor units, so an account's
// neighbouring rows are about 500 entries apart; "hot" sends every
// transfer from one source to one of 64 sinks, so the source has a row on
// every entry.
func histWorkload(tb testing.TB, kind string, transfers int) (*Ledger, []string) {
	tb.Helper()
	l, err := Open(Options{SweepInterval: -1})
	if err != nil {
		tb.Fatal(err)
	}
	ctx := context.Background()
	do := func(c Command) Outcome {
		out, err := l.Do(ctx, c, nil)
		if err != nil {
			tb.Fatal(err)
		}
		return out
	}
	rng := rand.New(rand.NewPCG(7, uint64(transfers)))
	amount := func() int64 { return 1 + rng.Int64N(int64(1)<<(1+rng.IntN(20))) }
	var ids []string
	switch kind {
	case "hot":
		ids = append(ids, "source")
		do(openAcct("source", "USD", Debit))
		for i := 0; i < 64; i++ {
			ids = append(ids, fmt.Sprintf("sink%02d", i))
			do(openAcct(ids[i+1], "USD", Credit))
		}
		for i := 0; i < transfers; i++ {
			n := amount()
			do(move(dr("source", n), cr(ids[1+i%64], n)))
		}
	case "mixed":
		for i := 0; i < 1000; i++ {
			ids = append(ids, fmt.Sprintf("acct%04d", i))
			normal := Credit
			if i%2 == 0 {
				normal = Debit
			}
			do(openAcct(ids[i], "USD", normal))
		}
		var held []string
		for i := 0; i < transfers; i++ {
			a, b := rng.IntN(1000), rng.IntN(999)
			if b >= a {
				b++
			}
			n := amount()
			switch {
			case len(held) > 0 && rng.IntN(10) == 0:
				k := rng.IntN(len(held))
				id := held[k]
				held[k] = held[len(held)-1]
				held = held[:len(held)-1]
				if rng.IntN(3) == 0 {
					do(voidCmd(id))
				} else {
					do(postCmd(id, 0))
				}
			case rng.IntN(10) == 0:
				held = append(held, do(hold(3600, dr(ids[a], n), cr(ids[b], n))).Transfer.ID)
			default:
				do(move(dr(ids[a], n), cr(ids[b], n)))
			}
		}
	default:
		tb.Fatalf("unknown workload %q", kind)
	}
	return l, ids
}

// BenchmarkHistory measures what accounts' history rows cost to keep and to
// read: bytes per row in memory over the whole ledger, a balance as of a
// random entry and a 100-line statement page from a random place, on the
// busiest account of each workload.
//
//	go test -run=^$ -bench=History -benchtime=2s ./internal/ledger/
func BenchmarkHistory(b *testing.B) {
	for _, kind := range []string{"mixed", "hot"} {
		l, ids := histWorkload(b, kind, 200_000)
		rows, bytes := historyFootprint(l)
		l.mu.RLock()
		busiest := ids[0]
		for _, id := range ids {
			if l.st.accounts[id].version > l.st.accounts[busiest].version {
				busiest = id
			}
		}
		head := l.st.head()
		l.mu.RUnlock()
		b.Run(kind+"/footprint", func(b *testing.B) {
			for range b.N {
				historyFootprint(l)
			}
			b.ReportMetric(float64(bytes)/float64(rows), "B/row")
			b.ReportMetric(float64(rows), "rows")
		})
		b.Run(kind+"/as_of", func(b *testing.B) {
			rng := rand.New(rand.NewPCG(1, 2))
			for range b.N {
				if _, err := l.Account(busiest, 1+rng.Uint64N(head)); err != nil {
					b.Fatal(err)
				}
			}
		})
		b.Run(kind+"/statement", func(b *testing.B) {
			rng := rand.New(rand.NewPCG(3, 4))
			for range b.N {
				if _, _, err := l.Statement(busiest, rng.Uint64N(head), 100); err != nil {
					b.Fatal(err)
				}
			}
		})
		l.Close()
	}
}
