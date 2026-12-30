package ledger

import (
	"context"
	"math/rand/v2"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/laiwf94/ledgerd/internal/wal"
)

// The fake clock starts at 2001-09-09T01:46:40Z.

func dated(c Command, eff time.Time, valueDate string, next bool) Command {
	d := DateSpec{ValueDate: valueDate, NextOpenPeriod: next}
	if !eff.IsZero() {
		d.EffectiveAt = &eff
	}
	switch {
	case c.CreateTransfer != nil:
		c.CreateTransfer.DateSpec = d
	case c.Reverse != nil:
		c.Reverse.DateSpec = d
	default:
		panic("not a dated command")
	}
	return c
}

func closeCmdThrough(through, reason string) Command {
	return Command{ClosePeriod: &ClosePeriodSpec{Through: through, Reason: reason}}
}

func at(s string) time.Time {
	t, err := time.Parse(time.RFC3339Nano, s)
	if err != nil {
		panic(err)
	}
	return t
}

func TestDatesAreValidated(t *testing.T) {
	for name, c := range map[string]Command{
		"bad value date":       dated(move(dr("a", 1), cr("b", 1)), time.Time{}, "2001-02-30", false),
		"value date layout":    dated(move(dr("a", 1), cr("b", 1)), time.Time{}, "2001-9-01", false),
		"value date too early": dated(move(dr("a", 1), cr("b", 1)), time.Time{}, "1969-12-31", false),
		"value date too late":  dated(move(dr("a", 1), cr("b", 1)), time.Time{}, "9999-12-31", false),
		"effective too early":  dated(move(dr("a", 1), cr("b", 1)), at("1969-12-31T23:59:59Z"), "", false),
		"dated hold":           dated(hold(60, dr("a", 1), cr("b", 1)), at("2001-09-01T00:00:00Z"), "", false),
		"dated reversal":       dated(reverseCmd("x", 0), time.Time{}, "01-09-2001", false),
		"close bad day":        closeCmdThrough("2001-09-31", ""),
		"close no day":         closeCmdThrough("", ""),
		"close reason":         closeCmdThrough("2001-09-01", "a\x00b"),
	} {
		if err := c.Validate(); err == nil || err.Code != CodeInvalid {
			t.Errorf("%s: %v", name, err)
		}
	}
	c := dated(move(dr("a", 1), cr("b", 1)), at("2001-09-01T12:00:00+02:00"), "2001-09-02", true)
	if err := c.Validate(); err != nil {
		t.Fatal(err)
	}
	if got := *c.CreateTransfer.EffectiveAt; got.Location() != time.UTC || !got.Equal(at("2001-09-01T10:00:00Z")) {
		t.Fatalf("effective_at kept as %v", got)
	}
	// next_open_period alone is allowed, on a hold too: it dates nothing.
	if err := (&Command{CreateTransfer: &TransferSpec{Currency: "USD", Postings: []PostingSpec{dr("a", 1), cr("b", 1)}, Pending: true,
		DateSpec: DateSpec{NextOpenPeriod: true}}}).Validate(); err != nil {
		t.Fatal(err)
	}
}

func TestDatedTransfers(t *testing.T) {
	e := newEnv(t, true)
	e.standard()
	// An undated transfer has no dates and stays plain.
	plain := e.do(move(dr("bank", 100), cr("alice", 100))).Transfer
	if plain.Dates != nil {
		t.Fatalf("undated transfer has %+v", plain.Dates)
	}
	// Back-dated with only an effective time: the value date is its day.
	back := e.do(dated(move(dr("bank", 40), cr("alice", 40)), at("2001-08-31T23:30:00+00:00"), "", false)).Transfer
	want := &Dates{EffectiveAt: at("2001-08-31T23:30:00Z"), ValueDate: "2001-08-31"}
	if !reflect.DeepEqual(back.Dates, want) {
		t.Fatalf("dates %+v, want %+v", back.Dates, want)
	}
	// Only a value date: effective when recorded.
	vd := e.do(dated(move(dr("bank", 5), cr("bob", 5)), time.Time{}, "2001-09-10", false)).Transfer
	if vd.Dates == nil || !vd.Dates.EffectiveAt.Equal(e.clock.Now()) || vd.Dates.ValueDate != "2001-09-10" || vd.Dates.AdjustedFrom != "" {
		t.Fatalf("value-dated %+v", vd.Dates)
	}
	// Dates equal to the defaults are not kept.
	same := e.do(dated(move(dr("bank", 1), cr("bob", 1)), e.clock.Now(), "2001-09-09", false)).Transfer
	if same.Dates != nil {
		t.Fatalf("default dates kept: %+v", same.Dates)
	}
	// The entry carries the transfer's dates, and so does the reversal.
	rev := e.do(dated(reverseCmd(back.ID, 10), at("2001-09-01T00:00:00Z"), "", false)).Transfer
	if rev.Dates == nil || rev.Dates.ValueDate != "2001-09-01" {
		t.Fatalf("reversal dates %+v", rev.Dates)
	}
	for _, tr := range []*Transfer{back, vd, rev} {
		got, _ := e.l.Transfer(tr.ID)
		ent := entryAt(e, tr.Entries[0].Seq)
		if !sameDates(got.Dates, tr.Dates) || !sameDates(ent.Dates, tr.Dates) {
			t.Fatalf("%s: transfer %+v entry %+v, want %+v", tr.ID, got.Dates, ent.Dates, tr.Dates)
		}
	}
	e.invariants()
	full := snapshotState(e)
	e.restart()
	if got, _ := e.l.Transfer(back.ID); !sameDates(got.Dates, back.Dates) {
		t.Fatalf("after restart: %+v", got.Dates)
	}
	sameTimeline(t, full, e)
	e.invariants()
}

func entryAt(e *env, seq uint64) Entry {
	e.l.mu.RLock()
	defer e.l.mu.RUnlock()
	j := e.l.st.journal()
	return j.entry(seq)
}

// periodState is what period.go keeps, for comparing across restarts.
// Accounts are numbered in the order a process loads them, so the
// exceptions are keyed by account ID.
type periodState struct {
	periods  []Period
	recorded time.Time
	late     []uint64
	excs     map[string][]uint64
}

func snapshotState(e *env) periodState {
	e.l.mu.RLock()
	defer e.l.mu.RUnlock()
	st := e.l.st
	out := periodState{periods: append([]Period(nil), st.periods...), recorded: st.tl.recorded, late: st.tl.late, excs: map[string][]uint64{}}
	for n, seqs := range st.tl.excs {
		out.excs[st.acctIDs[n]] = seqs
	}
	return out
}

func sameTimeline(t *testing.T, want periodState, e *env) {
	t.Helper()
	got := snapshotState(e)
	if !reflect.DeepEqual(got.periods, want.periods) || !got.recorded.Equal(want.recorded) ||
		!reflect.DeepEqual(got.late, want.late) || !reflect.DeepEqual(got.excs, want.excs) {
		t.Fatalf("periods or timeline differ:\n got %+v\nwant %+v", got, want)
	}
}

func TestClosePeriod(t *testing.T) {
	e := newEnv(t, true)
	e.standard()
	e.do(dated(move(dr("bank", 70), cr("alice", 70)), at("2001-08-15T10:00:00Z"), "", false))
	// Today, and days after it, have not ended.
	for _, d := range []string{"2001-09-09", "2001-09-10", "2030-01-01"} {
		if err := e.fail(closeCmdThrough(d, ""), CodeInvalid); !strings.Contains(err.Message, "has not ended") {
			t.Fatalf("%s: %v", d, err)
		}
	}
	p := e.do(closeCmdThrough("2001-08-31", "August")).Period
	if p == nil || p.Through != "2001-08-31" || p.Reason != "August" || !p.ClosedAt.Equal(e.clock.Now()) || p.Seq != e.l.Head() {
		t.Fatalf("close %+v", p)
	}
	// Closes only move forward.
	e.fail(closeCmdThrough("2001-08-31", ""), CodeInvalidState)
	e.fail(closeCmdThrough("2001-07-31", ""), CodeInvalidState)

	// Dating into the closed period is refused, by value date or by
	// effective time.
	for _, c := range []Command{
		dated(move(dr("bank", 1), cr("alice", 1)), at("2001-08-20T00:00:00Z"), "", false),
		dated(move(dr("bank", 1), cr("alice", 1)), time.Time{}, "2001-08-31", false),
		dated(move(dr("bank", 1), cr("alice", 1)), at("2001-08-31T23:59:59.999999999Z"), "2001-09-03", false),
		dated(move(dr("bank", 1), cr("alice", 1)), at("2001-09-05T00:00:00Z"), "2001-08-01", false),
	} {
		if err := e.fail(c, CodePeriodClosed); !strings.Contains(err.Message, "2001-09-01") {
			t.Fatalf("refusal says %q", err.Message)
		}
	}
	head := e.l.Head()
	// A batch with one late transfer fails whole, naming it.
	_, err := e.l.Do(context.Background(), batchCmd(move(dr("bank", 1), cr("alice", 1)),
		dated(move(dr("bank", 2), cr("bob", 2)), time.Time{}, "2001-08-30", false)), nil)
	if le, _ := err.(*Error); le == nil || le.Code != CodePeriodClosed || le.Item == nil || *le.Item != 1 || e.l.Head() != head {
		t.Fatalf("batch: %v, head %d", err, e.l.Head())
	}
	// With next_open_period the late entry lands on the first open day.
	late := e.do(dated(move(dr("bank", 9), cr("bob", 9)), at("2001-08-20T08:00:00Z"), "", true)).Transfer
	want := &Dates{EffectiveAt: at("2001-09-01T00:00:00Z"), ValueDate: "2001-09-01", AdjustedFrom: "2001-08-20"}
	if !reflect.DeepEqual(late.Dates, want) {
		t.Fatalf("adjusted %+v, want %+v", late.Dates, want)
	}
	// Only the closed part moves: a value date in the open period stays.
	mixed := e.do(dated(move(dr("bank", 3), cr("bob", 3)), at("2001-08-31T22:00:00Z"), "2001-09-04", true)).Transfer
	want = &Dates{EffectiveAt: at("2001-09-01T00:00:00Z"), ValueDate: "2001-09-04", AdjustedFrom: "2001-09-04"}
	if !reflect.DeepEqual(mixed.Dates, want) {
		t.Fatalf("adjusted %+v, want %+v", mixed.Dates, want)
	}
	// A reversal of an August transfer is dated in the open period.
	back := e.do(move(dr("bank", 4), cr("bob", 4))).Transfer
	e.fail(dated(reverseCmd(back.ID, 0), time.Time{}, "2001-08-02", false), CodePeriodClosed)
	e.do(dated(reverseCmd(back.ID, 0), time.Time{}, "2001-08-02", true))
	// next_open_period on an open date changes nothing.
	if tr := e.do(dated(move(dr("bank", 1), cr("bob", 1)), time.Time{}, "", true)).Transfer; tr.Dates != nil {
		t.Fatalf("undated with next_open_period: %+v", tr.Dates)
	}

	e.clock.Advance(40 * 24 * time.Hour) // 2001-10-19
	e.do(closeCmdThrough("2001-09-30", ""))
	if ps := e.l.Periods(); len(ps.Closed) != 2 || ps.OpenFrom != "2001-10-01" || ps.Closed[1].Through != "2001-09-30" || ps.AsOfSeq != e.l.Head() {
		t.Fatalf("periods %+v", ps)
	}
	e.fail(dated(move(dr("bank", 1), cr("alice", 1)), time.Time{}, "2001-09-30", false), CodePeriodClosed)
	e.invariants()

	full := snapshotState(e)
	e.restart()
	sameTimeline(t, full, e)
	if ps := e.l.Periods(); len(ps.Closed) != 2 || ps.OpenFrom != "2001-10-01" {
		t.Fatalf("after restart %+v", ps)
	}
	e.fail(dated(move(dr("bank", 1), cr("alice", 1)), time.Time{}, "2001-09-30", false), CodePeriodClosed)
	e.invariants()
}

// An entry nobody dated is moved into the open period when the clock has
// run back behind a close, so the closed period still never changes.
func TestClockBehindACloseMovesEntries(t *testing.T) {
	e := newEnv(t, true)
	e.standard()
	e.clock.Advance(48 * time.Hour) // 2001-09-11
	e.do(move(dr("bank", 100), cr("alice", 100)))
	h := e.do(hold(3600, dr("alice", 10), cr("merchant", 10))).Transfer
	e.do(closeCmdThrough("2001-09-10", ""))
	e.clock.Advance(-30 * time.Hour) // 2001-09-09T19:46:40Z, inside the closed period
	tr := e.do(move(dr("bank", 1), cr("bob", 1))).Transfer
	want := &Dates{EffectiveAt: at("2001-09-11T00:00:00Z"), ValueDate: "2001-09-11", AdjustedFrom: "2001-09-09"}
	if !reflect.DeepEqual(tr.Dates, want) {
		t.Fatalf("moved %+v, want %+v", tr.Dates, want)
	}
	// So is an entry that follows up on a transfer, which keeps its own
	// dates.
	p := e.do(postCmd(h.ID, 0)).Transfer
	ent := entryAt(e, p.Entries[1].Seq)
	if !reflect.DeepEqual(ent.Dates, want) || p.Dates != nil {
		t.Fatalf("post entry %+v, transfer %+v", ent.Dates, p.Dates)
	}
	// A dated entry is refused as ever.
	e.fail(dated(move(dr("bank", 1), cr("bob", 1)), time.Time{}, "2001-09-10", false), CodePeriodClosed)
	e.invariants()
	full := snapshotState(e)
	e.restart()
	sameTimeline(t, full, e)
	e.invariants()
}

// The balance as recorded and as effective, by a brute-force fold of the
// journal, against AccountAt.
func foldAt(e *env, id string, asOf uint64, recordedAt, effectiveAt time.Time) Balance {
	e.t.Helper()
	e.l.mu.RLock()
	defer e.l.mu.RUnlock()
	j := e.l.st.journal()
	var b Balance
	var top time.Time // the latest time recorded so far
	for seq := uint64(1); seq <= asOf; seq++ {
		tm := j.time(seq)
		if tm.After(top) {
			top = tm
		}
		if !recordedAt.IsZero() && top.After(recordedAt) {
			break
		}
		if !effectiveAt.IsZero() && j.effectiveAt(seq).After(effectiveAt) {
			continue
		}
		for i := 0; i < j.lineCount(seq); i++ {
			ln := j.line(seq, i)
			if ln.Account == id {
				b, _ = b.plus(ln)
			}
		}
	}
	return b
}

func TestBitemporalBalances(t *testing.T) {
	e := newEnv(t, true)
	e.standard()
	t0 := e.clock.Now()                                       // 2001-09-09T01:46:40Z
	e.do(move(dr("bank", 100), cr("alice", 100)))             // seq 1, effective t0
	e.clock.Advance(time.Hour)                                // t0+1h
	back := e.do(dated(move(dr("bank", 30), cr("alice", 30)), // seq 2, effective a day earlier
		t0.Add(-24*time.Hour), "", false)).Transfer
	e.clock.Advance(time.Hour)                                                              // t0+2h
	e.do(dated(move(dr("alice", 50), cr("merchant", 50)), t0.Add(48*time.Hour), "", false)) // seq 3, forward-dated
	e.clock.Advance(time.Hour)                                                              // t0+3h
	e.do(move(dr("bank", 7), cr("alice", 7)))                                               // seq 4

	q := func(id string, bq BalanceQuery) int64 {
		t.Helper()
		a, err := e.l.AccountAt(id, bq)
		if err != nil {
			t.Fatal(err)
		}
		return a.Balance.Posted
	}
	for _, c := range []struct {
		name string
		bq   BalanceQuery
		want int64
	}{
		{"now", BalanceQuery{}, 100 + 30 - 50 + 7},
		{"effective now: the forward-dated payment is not yet", BalanceQuery{EffectiveAt: t0.Add(3 * time.Hour)}, 137},
		{"effective a day ago: only the back-dated top-up", BalanceQuery{EffectiveAt: t0.Add(-time.Hour)}, 30},
		{"effective in two days: all", BalanceQuery{EffectiveAt: t0.Add(49 * time.Hour)}, 87},
		{"recorded at t0+30m: before the back-dated entry", BalanceQuery{RecordedAt: t0.Add(30 * time.Minute)}, 100},
		{"recorded at t0+30m, effective a day ago: not known then", BalanceQuery{RecordedAt: t0.Add(30 * time.Minute), EffectiveAt: t0.Add(-time.Hour)}, 0},
		{"recorded at t0+1h, effective a day ago", BalanceQuery{RecordedAt: t0.Add(time.Hour), EffectiveAt: t0.Add(-time.Hour)}, 30},
		{"as of seq 2, effective t0", BalanceQuery{AsOfSeq: 2, EffectiveAt: t0}, 130},
		{"as of seq 3, effective now", BalanceQuery{AsOfSeq: 3, EffectiveAt: t0.Add(3 * time.Hour)}, 130},
		{"recorded before anything", BalanceQuery{RecordedAt: t0.Add(-time.Second)}, 0},
	} {
		if got := q("alice", c.bq); got != c.want {
			t.Errorf("%s: %d, want %d", c.name, got, c.want)
		}
	}
	a, err := e.l.AccountAt("alice", BalanceQuery{RecordedAt: t0.Add(90 * time.Minute)})
	if err != nil || a.AsOfSeq != 2 || a.Version != 2 || !a.EffectiveAt.IsZero() {
		t.Fatalf("recorded_at view %+v %v", a, err)
	}
	a, _ = e.l.AccountAt("alice", BalanceQuery{EffectiveAt: t0})
	if a.AsOfSeq != 4 || !a.EffectiveAt.Equal(t0) {
		t.Fatalf("effective view %+v", a)
	}
	if _, err := e.l.AccountAt("alice", BalanceQuery{AsOfSeq: 1, RecordedAt: t0}); codeOf(err) != CodeInvalid {
		t.Fatalf("both recorded axes: %v", err)
	}
	if _, err := e.l.AccountAt("alice", BalanceQuery{AsOfSeq: 99, EffectiveAt: t0}); codeOf(err) != CodeInvalid {
		t.Fatalf("as_of_seq past head: %v", err)
	}
	if _, err := e.l.AccountAt("nobody", BalanceQuery{EffectiveAt: t0}); codeOf(err) != CodeNotFound {
		t.Fatalf("missing account: %v", err)
	}
	_ = back
}

// Roll-ups in the effective view add up the subtree's effective balances.
func TestBitemporalRollups(t *testing.T) {
	e := newEnv(t, false)
	openChart(e)
	t0 := e.clock.Now()
	e.do(move(dr("checking", 70), cr("sales", 70)))
	e.do(dated(move(dr("savings", 20), cr("sales", 20)), t0.Add(-time.Hour), "", false))
	e.do(dated(move(dr("receivables", 5), cr("sales", 5)), t0.Add(time.Hour), "", false))
	for _, c := range []struct {
		at   time.Time
		want int64
	}{{t0.Add(-time.Minute), 20}, {t0, 90}, {t0.Add(time.Hour), 95}} {
		a, err := e.l.AccountAt("assets", BalanceQuery{EffectiveAt: c.at})
		if err != nil {
			t.Fatal(err)
		}
		wantRollup(t, a, 2, c.want, 0)
		r, _ := e.l.AccountAt("revenue", BalanceQuery{EffectiveAt: c.at})
		wantRollup(t, r, 1, c.want, 0)
	}
}

// Random histories, with dated entries, holds and a clock that runs back,
// against the brute-force fold, before and after a restart.
func TestBitemporalAgainstAFold(t *testing.T) {
	for seed := uint64(1); seed <= 6; seed++ {
		e := newEnv(t, true)
		e.standard()
		rng := rand.New(rand.NewPCG(seed, 7))
		t0 := e.clock.Now()
		accts := []string{"alice", "bob", "merchant"}
		var holds []string
		var times []time.Time
		for i := 0; i < 300; i++ {
			switch rng.IntN(10) {
			case 0:
				e.clock.Advance(-time.Duration(rng.IntN(600)) * time.Second) // the clock runs back
			default:
				e.clock.Advance(time.Duration(rng.IntN(600)) * time.Second)
			}
			times = append(times, e.clock.Now())
			to := accts[rng.IntN(len(accts))]
			amt := int64(1 + rng.IntN(50))
			c := move(dr("bank", amt), cr(to, amt))
			switch rng.IntN(6) {
			case 0, 1:
				c = dated(c, e.clock.Now().Add(time.Duration(rng.IntN(7200)-3600)*time.Second), "", false)
			case 2:
				out := e.do(hold(maxTimeoutSecs, dr("bank", amt), cr(to, amt)))
				holds = append(holds, out.Transfer.ID)
				continue
			case 3:
				if len(holds) > 0 {
					k := rng.IntN(len(holds))
					id := holds[k]
					holds = append(holds[:k], holds[k+1:]...)
					if rng.IntN(2) == 0 {
						e.do(postCmd(id, 0))
					} else {
						e.do(voidCmd(id))
					}
					continue
				}
			}
			e.do(c)
		}
		check := func(when string) {
			head := e.l.Head()
			for k := 0; k < 200; k++ {
				id := accts[rng.IntN(len(accts))]
				var bq BalanceQuery
				if rng.IntN(2) == 0 {
					bq.EffectiveAt = t0.Add(time.Duration(rng.IntN(300*600+7200)-3600) * time.Second)
				}
				switch rng.IntN(3) {
				case 0:
					bq.AsOfSeq = 1 + uint64(rng.IntN(int(head)))
				case 1:
					bq.RecordedAt = times[rng.IntN(len(times))].Add(time.Duration(rng.IntN(3)-1) * time.Second)
				}
				got, err := e.l.AccountAt(id, bq)
				if err != nil {
					t.Fatalf("seed %d %s: %+v: %v", seed, when, bq, err)
				}
				asOf := bq.AsOfSeq
				if asOf == 0 {
					asOf = head
				}
				want := foldAt(e, id, asOf, bq.RecordedAt, bq.EffectiveAt)
				if got.Balance.Balance != want {
					t.Fatalf("seed %d %s: %s %+v: %+v, want %+v", seed, when, id, bq, got.Balance.Balance, want)
				}
			}
		}
		check("live")
		e.invariants()
		e.restart()
		check("after restart")
	}
}

// A keyed close is answered again from the idempotency store, also after a
// restart from a snapshot.
func TestClosePeriodIsIdempotent(t *testing.T) {
	e := newEnv(t, true)
	e.standard()
	ctx := context.Background()
	first, err := e.l.Do(ctx, closeCmdThrough("2001-09-08", "week"), key("k", "close", "close"))
	if err != nil {
		t.Fatal(err)
	}
	e.restart()
	again, err := e.l.Do(ctx, closeCmdThrough("2001-09-08", "week"), key("k", "close", "close"))
	if err != nil || !again.Replayed || !reflect.DeepEqual(again.Period, first.Period) {
		t.Fatalf("replayed %+v %v, want %+v", again.Period, err, first.Period)
	}
}

// Snapshots keep the closes and the dates; one whose closes or dates
// disagree with its journal is refused.
func TestPeriodSnapshots(t *testing.T) {
	e := newEnv(t, true)
	e.standard()
	e.do(dated(move(dr("bank", 5), cr("alice", 5)), at("2001-09-01T09:00:00Z"), "", false))
	e.do(closeCmdThrough("2001-09-02", "first"))
	e.do(dated(move(dr("bank", 6), cr("alice", 6)), time.Time{}, "2001-09-01", true))
	e.l.Close()
	nums := snapshotFiles(t, e.dir)
	_, st, err := readSnapshot(wal.OSFS{}, filepath.Join(e.dir, snapName(nums[len(nums)-1])))
	if err != nil {
		t.Fatal(err)
	}
	if len(st.periods) != 1 || st.periods[0].Reason != "first" || len(st.tl.excs) == 0 {
		t.Fatalf("loaded %+v %+v", st.periods, st.tl)
	}
	e.open()
	for name, spoil := range map[string]func(s *snapshot){
		"close after an entry dated into it": func(s *snapshot) {
			s.periods = []Period{{Through: "2001-09-01", ClosedAt: e.clock.Now(), Seq: 0}}
		},
		"close before the day ended": func(s *snapshot) { s.periods[0].ClosedAt = at("2001-09-02T23:00:00Z") },
		"close after the head":       func(s *snapshot) { s.periods[0].Seq = 99 },
		"closes out of order": func(s *snapshot) {
			s.periods = append(s.periods, Period{Through: "2001-09-01", ClosedAt: e.clock.Now(), Seq: s.periods[0].Seq})
		},
	} {
		e.l.mu.Lock()
		s2 := e.l.capture(1, e.clock.Now())
		e.l.mu.Unlock()
		s2.periods = append([]Period(nil), s2.periods...)
		spoil(s2)
		dir := t.TempDir()
		if _, err := writeSnapshot(wal.OSFS{}, dir, s2); err != nil {
			t.Fatal(err)
		}
		if _, _, err := readSnapshot(wal.OSFS{}, filepath.Join(dir, snapName(1))); err == nil || !strings.Contains(err.Error(), "periods") {
			t.Errorf("%s: %v", name, err)
		}
	}
}

// The invariant checker finds an entry dated into a closed period, and a
// transfer whose dates are not its entry's.
func TestAuditChecksPeriods(t *testing.T) {
	e := newEnv(t, false)
	e.standard()
	tr := e.do(dated(move(dr("bank", 5), cr("alice", 5)), at("2001-09-01T09:00:00Z"), "", false)).Transfer
	e.invariants()
	e.l.mu.Lock()
	e.l.st.periods = append(e.l.st.periods, Period{Through: "2001-09-05", ClosedAt: e.clock.Now(), Seq: 0})
	e.l.mu.Unlock()
	if v := e.l.CheckInvariants(); len(v) != 1 || !strings.Contains(v[0], "dated into the period closed through 2001-09-05") {
		t.Fatalf("violations %v", v)
	}
	e.l.mu.Lock()
	e.l.st.periods = nil
	c := tr.clone()
	c.Dates = &Dates{EffectiveAt: tr.Dates.EffectiveAt, ValueDate: "2001-09-02"}
	e.l.st.putTransfer(c)
	e.l.mu.Unlock()
	if v := e.l.CheckInvariants(); len(v) != 1 || !strings.Contains(v[0], "has dates") {
		t.Fatalf("violations %v", v)
	}
}
