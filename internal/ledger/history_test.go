package ledger

import (
	"math"
	"math/rand/v2"
	"sort"
	"sync"
	"testing"
	"unsafe"
)

// rows decodes every row of a history.
func (h *history) rows() []row {
	out := make([]row, 0, h.n)
	c := h.from(0)
	for r, ok := c.next(); ok; r, ok = c.next() {
		out = append(out, r)
	}
	return out
}

// historyOf builds a history from rows in sequence order.
func historyOf(rows []row) history {
	var h history
	for _, r := range rows {
		h.push(r)
	}
	return h
}

// damageRow changes one of an account's history rows in place of the
// writer, for tests that check the damage is found.
func damageRow(a *account, change func(*row)) {
	rs := a.hist.rows()
	change(&rs[0])
	a.hist = historyOf(rs)
}

// historyFootprint returns how many history rows a ledger holds and the
// bytes their storage takes, each account's history header included.
func historyFootprint(l *Ledger) (rows, bytes int) {
	l.mu.RLock()
	defer l.mu.RUnlock()
	for _, a := range l.st.accounts {
		rows += a.hist.len()
		bytes += a.hist.footprint() + int(unsafe.Sizeof(a.hist))
	}
	return rows, bytes
}

// randomRows makes n rows in sequence order with the shapes a history must
// survive: several lines of one entry, lines past 15, long gaps between
// sequences, totals that do not change, and totals at the ends of int64.
func randomRows(rng *rand.Rand, n int) []row {
	extremes := []int64{0, 1, -1, math.MaxInt64, math.MinInt64, math.MaxInt64 - 1, math.MinInt64 + 1}
	var seq uint64
	var b Balance
	rows := make([]row, 0, n)
	for range n {
		switch rng.IntN(6) {
		case 0: // another line of the same entry
		case 1:
			seq += 1 + rng.Uint64N(1<<40)
		default:
			seq += 1 + rng.Uint64N(1000)
		}
		line := rng.IntN(4)
		if rng.IntN(8) == 0 {
			line = 13 + rng.IntN(5000)
		}
		for _, f := range []*int64{&b.DebitsPosted, &b.CreditsPosted, &b.DebitsPending, &b.CreditsPending} {
			switch rng.IntN(5) {
			case 0:
				*f = extremes[rng.IntN(len(extremes))]
			case 1:
				*f += rng.Int64N(1 << 20)
			case 2:
				*f -= rng.Int64N(1 << 20)
			}
		}
		rows = append(rows, row{seq: seq, line: line, balance: b})
	}
	return rows
}

func TestHistoryRoundTrip(t *testing.T) {
	rng := rand.New(rand.NewPCG(1, 1))
	for _, n := range []int{0, 1, histBlock - 1, histBlock, histBlock + 1, 5*histBlock + 7, 1000} {
		want := randomRows(rng, n)
		h := historyOf(want)
		if h.len() != n {
			t.Fatalf("n=%d: len %d", n, h.len())
		}
		got := h.rows()
		for i := range want {
			if got[i] != want[i] {
				t.Fatalf("n=%d: row %d decoded as %+v, want %+v", n, i, got[i], want[i])
			}
			if r := h.at(i); r != want[i] {
				t.Fatalf("n=%d: at(%d) = %+v, want %+v", n, i, r, want[i])
			}
			c := h.from(i)
			if r, ok := c.next(); !ok || r != want[i] {
				t.Fatalf("n=%d: from(%d) starts at %+v, want %+v", n, i, r, want[i])
			}
		}
		c := h.from(n)
		if _, ok := c.next(); ok {
			t.Fatalf("n=%d: a cursor past the end returned a row", n)
		}
	}
}

func TestHistorySearch(t *testing.T) {
	rng := rand.New(rand.NewPCG(2, 2))
	for _, n := range []int{0, 1, 3, histBlock, 4*histBlock + 3, 700} {
		want := randomRows(rng, n)
		h := historyOf(want)
		check := func(seq uint64) {
			k := sort.Search(len(want), func(i int) bool { return want[i].seq > seq })
			var bal Balance
			if k > 0 {
				bal = want[k-1].balance
			}
			gk, gbal := h.search(seq)
			if gk != k || gbal != bal {
				t.Fatalf("n=%d: search(%d) = %d %+v, want %d %+v", n, seq, gk, gbal, k, bal)
			}
		}
		check(0)
		check(math.MaxUint64)
		for _, r := range want {
			check(r.seq - 1)
			check(r.seq)
			check(r.seq + 1)
		}
	}
}

// TestHistoryPrefix checks that a copy of a history keeps reading the rows
// it had while the original grows, as readers holding one without the lock
// rely on. Under -race it also checks they share no written memory.
func TestHistoryPrefix(t *testing.T) {
	rng := rand.New(rand.NewPCG(3, 3))
	all := randomRows(rng, 20*histBlock)
	var h history
	for _, r := range all[:histBlock+5] {
		h.push(r)
	}
	var wg sync.WaitGroup
	snap := h
	wg.Add(1)
	go func() {
		defer wg.Done()
		for range 50 {
			got := snap.rows()
			for i := range got {
				if got[i] != all[i] {
					t.Errorf("row %d of the copy read %+v, want %+v", i, got[i], all[i])
					return
				}
			}
			if k, _ := snap.search(all[len(all)-1].seq); k != histBlock+5 {
				t.Errorf("the copy found %d rows, want %d", k, histBlock+5)
				return
			}
		}
	}()
	for _, r := range all[histBlock+5:] {
		h.push(r)
	}
	wg.Wait()
	if got := h.rows(); len(got) != len(all) || got[len(got)-1] != all[len(all)-1] {
		t.Fatalf("the original has %d rows ending %+v", len(got), got[len(got)-1])
	}
}

// TestHistoryBytesPerRow checks what the mixed workload of
// BenchmarkHistory costs per row: well under the 48 bytes of a row value
// (56 to 61 with a growing slice's spare capacity), which is what each row
// took before histories were encoded.
func TestHistoryBytesPerRow(t *testing.T) {
	if testing.Short() {
		t.Skip("builds two ledgers of 20,000 transfers")
	}
	if s := unsafe.Sizeof(row{}); s != 48 {
		t.Fatalf("a row value is %d bytes; update the comparison", s)
	}
	for _, c := range []struct {
		kind string
		max  float64
	}{{"mixed", 12}, {"hot", 10}} {
		l, _ := histWorkload(t, c.kind, 20_000)
		rows, bytes := historyFootprint(l)
		l.Close()
		per := float64(bytes) / float64(rows)
		t.Logf("%s: %d rows in %d bytes, %.2f bytes per row", c.kind, rows, bytes, per)
		if per > c.max {
			t.Errorf("%s: %.2f bytes per row, want at most %v", c.kind, per, c.max)
		}
	}
}

// TestHistoryChunks covers a history long enough to go on in chunks: its
// bytes past the first chunk and its marks past the first chunkLen blocks.
// Copies taken along the way, read while the original grows, keep their
// rows, and the bytes it holds stay within a chunk's worth of what the
// rows need.
func TestHistoryChunks(t *testing.T) {
	if testing.Short() {
		t.Skip("pushes 300,000 rows")
	}
	rng := rand.New(rand.NewPCG(5, 5))
	n := chunkLen*histBlock + 40_000 // past the first chunkLen marks
	want := randomRows(rng, n)
	var h history
	type snap struct {
		h history
		n int
	}
	var snaps []snap
	var wg sync.WaitGroup
	defer wg.Wait()
	for i, r := range want {
		h.push(r)
		if (i+1)%60_001 == 0 {
			s := snap{h, i + 1}
			snaps = append(snaps, s)
			wg.Add(1)
			go func() {
				defer wg.Done()
				if k, bal := s.h.search(math.MaxUint64); k != s.n || bal != want[s.n-1].balance {
					t.Errorf("a copy of %d rows finds %d", s.n, k)
				}
				c := s.h.from(s.n - 100)
				for j := s.n - 100; j < s.n; j++ {
					if r, ok := c.next(); !ok || r != want[j] {
						t.Errorf("row %d of a copy of %d reads %+v, want %+v", j, s.n, r, want[j])
						return
					}
				}
			}()
		}
	}
	if h.more == nil || len(h.more.data) < 2 || len(h.more.marks) != 1 {
		t.Fatalf("a history of %d rows did not go on in chunks", n)
	}
	got := h.rows()
	used := len(h.data)
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("row %d decoded as %+v, want %+v", i, got[i], want[i])
		}
	}
	for _, i := range []int{0, histBlock*chunkLen - 1, histBlock * chunkLen, n - 1} {
		if r := h.at(i); r != want[i] {
			t.Fatalf("at(%d) = %+v, want %+v", i, r, want[i])
		}
	}
	for _, i := range []int{1, 1000, histBlock*chunkLen + 3, n - 2} {
		if k, bal := h.search(want[i].seq); k <= i || bal != want[k-1].balance {
			t.Fatalf("search(%d) = %d", want[i].seq, k)
		}
	}
	for _, s := range snaps {
		if s.h.len() != s.n {
			t.Fatalf("a copy holds %d rows, want %d", s.h.len(), s.n)
		}
	}
	used += (len(h.more.data)-1)*histChunk + h.end
	data := cap(h.data) + len(h.more.data)*histChunk
	if data > used+2*histChunk || data > used*11/10 {
		t.Errorf("%d bytes held for %d bytes of rows", data, used)
	}
}
