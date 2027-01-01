package ledger

import (
	"context"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/laiwf94/ledgerd/internal/wal"
)

func scheduleCmd(at time.Time, c Command) Command {
	return Command{ScheduleTransfer: &ScheduleSpec{ExecuteAt: at, Transfer: *c.CreateTransfer}}
}

func cancelCmd(id, reason string) Command {
	return Command{CancelSchedule: &ScheduleRef{ID: id, Reason: reason}}
}

func (e *env) runDue() (expired, executed int) {
	e.t.Helper()
	x, n, err := e.l.RunDue(context.Background())
	if err != nil {
		e.t.Fatal(err)
	}
	return x, n
}

func (e *env) sched(id string) *ScheduledTransfer {
	e.t.Helper()
	sc, err := e.l.ScheduledTransfer(id)
	if err != nil {
		e.t.Fatal(err)
	}
	return sc
}

func TestScheduleValidation(t *testing.T) {
	now := newClock().Now()
	for name, c := range map[string]Command{
		"no time":         scheduleCmd(time.Time{}, move(dr("a", 1), cr("b", 1))),
		"year 10000":      scheduleCmd(time.Date(10000, 1, 1, 0, 0, 0, 0, time.UTC), move(dr("a", 1), cr("b", 1))),
		"unbalanced":      scheduleCmd(now.Add(time.Hour), move(dr("a", 1), cr("b", 2))),
		"one posting":     scheduleCmd(now.Add(time.Hour), move(dr("a", 1))),
		"bad account":     scheduleCmd(now.Add(time.Hour), move(dr("a b", 1), cr("b", 1))),
		"cancel no id":    cancelCmd("", ""),
		"cancel bad text": cancelCmd("tr_1", "a\x00b"),
	} {
		if err := c.Validate(); err == nil || err.Code != CodeInvalid {
			t.Errorf("%s: %v", name, err)
		}
	}
	c := scheduleCmd(now.In(time.FixedZone("x", 3600)).Add(time.Hour), move(dr("a", 1), cr("b", 1)))
	c.ScheduleTransfer.Transfer.Metadata = map[string]string{}
	if err := c.Validate(); err != nil {
		t.Fatal(err)
	}
	if s := c.ScheduleTransfer; s.ExecuteAt.Location() != time.UTC || s.Transfer.Metadata != nil {
		t.Fatalf("kept %v %#v", s.ExecuteAt, s.Transfer.Metadata)
	}

	e := newEnv(t, false)
	e.standard()
	now = e.clock.Now()
	e.fail(scheduleCmd(now, move(dr("bank", 1), cr("alice", 1))), CodeInvalid)
	e.fail(scheduleCmd(now.Add(-time.Second), move(dr("bank", 1), cr("alice", 1))), CodeInvalid)
	e.fail(scheduleCmd(now.Add(MaxScheduleAhead+time.Second), move(dr("bank", 1), cr("alice", 1))), CodeInvalid)
	e.fail(scheduleCmd(now.Add(time.Hour), move(dr("bank", 1), cr("nobody", 1))), CodeNotFound)
	pre := move(dr("bank", 1), cr("alice", 1))
	v := uint64(0)
	pre.CreateTransfer.Preconditions = []Precondition{{Account: "ghost", Version: &v}}
	e.fail(scheduleCmd(now.Add(time.Hour), pre), CodeNotFound)
	e.fail(cancelCmd("tr_999999", ""), CodeNotFound)
	if _, err := e.l.ScheduledTransfer("tr_999999"); err == nil {
		t.Fatal("found a schedule that does not exist")
	}
	e.invariants()
}

// A scheduled transfer is created at its time, under the schedule's ID,
// exactly once, by the sweep or by the first batch after its time.
func TestScheduledTransferRuns(t *testing.T) {
	e := newEnv(t, false)
	e.standard()
	e.do(move(dr("bank", 100), cr("alice", 100)))
	start := e.clock.Now()
	sc := e.do(scheduleCmd(start.Add(time.Hour), move(dr("alice", 30), cr("bob", 30)).withRef("rent"))).Schedule
	if sc.State != ScheduleWaiting || sc.Number != 1 || !sc.CreatedAt.Equal(start) || sc.Transfer.Reference != "rent" {
		t.Fatalf("scheduled %+v", sc)
	}
	if _, err := e.l.Transfer(sc.ID); err == nil {
		t.Fatal("the transfer exists before its time")
	}
	e.invariants()

	e.clock.Advance(time.Hour - time.Nanosecond)
	if _, n := e.runDue(); n != 0 {
		t.Fatalf("ran %d before the time", n)
	}
	e.clock.Advance(time.Nanosecond)
	if _, n := e.runDue(); n != 1 {
		t.Fatalf("ran %d at the time", n)
	}
	got := e.sched(sc.ID)
	tr, err := e.l.Transfer(sc.ID)
	if err != nil {
		t.Fatal(err)
	}
	if got.State != ScheduleExecuted || !got.RanAt.Equal(start.Add(time.Hour)) || got.Seq != tr.Entries[0].Seq || got.Error != nil {
		t.Fatalf("after running: %+v", got)
	}
	if !tr.CreatedAt.Equal(got.RanAt) || tr.Reference != "rent" || tr.State != StatePosted {
		t.Fatalf("created %+v", tr)
	}
	e.wantBalance("alice", 70, 0, 70)
	e.wantBalance("bob", 30, 0, 30)
	if _, n := e.runDue(); n != 0 {
		t.Fatalf("ran %d again", n)
	}
	e.invariants()

	// A due schedule also runs at the start of the next batch, before the
	// batch's commands, which see its effect.
	sc2 := e.do(scheduleCmd(e.clock.Now().Add(time.Minute), move(dr("alice", 70), cr("merchant", 70)))).Schedule
	e.clock.Advance(time.Minute)
	e.fail(move(dr("alice", 1), cr("bob", 1)), CodeLimitExceeded)
	if got := e.sched(sc2.ID); got.State != ScheduleExecuted {
		t.Fatalf("not run by the next batch: %+v", got)
	}
	e.wantBalance("merchant", 70, 0, 70)
	e.invariants()
}

func (c Command) withRef(ref string) Command {
	c.CreateTransfer.Reference = ref
	return c
}

// Schedules due together run in time order, then by ID, each seeing the
// ones before it; a refused one fails with the error and moves nothing.
func TestScheduledTransfersFailAndOrder(t *testing.T) {
	e := newEnv(t, false)
	e.standard()
	now := e.clock.Now()
	// bob has nothing until the first schedule funds him.
	spend := e.do(scheduleCmd(now.Add(2*time.Hour), move(dr("bob", 50), cr("merchant", 50)))).Schedule
	fund := e.do(scheduleCmd(now.Add(time.Hour), move(dr("bank", 50), cr("bob", 50)))).Schedule
	over := e.do(scheduleCmd(now.Add(2*time.Hour), move(dr("bob", 1), cr("merchant", 1)))).Schedule
	e.clock.Advance(3 * time.Hour)
	if _, n := e.runDue(); n != 3 {
		t.Fatalf("ran %d", n)
	}
	if s := e.sched(fund.ID); s.State != ScheduleExecuted {
		t.Fatalf("fund %+v", s)
	}
	if s := e.sched(spend.ID); s.State != ScheduleExecuted {
		t.Fatalf("spend %+v", s)
	}
	s := e.sched(over.ID)
	if s.State != ScheduleFailed || s.Error == nil || s.Error.Code != CodeLimitExceeded || s.Seq != 0 || !s.RanAt.Equal(e.clock.Now()) {
		t.Fatalf("over %+v", s)
	}
	if _, err := e.l.Transfer(over.ID); err == nil {
		t.Fatal("a refused schedule made a transfer")
	}
	e.wantBalance("bob", 0, 0, 0)
	e.wantBalance("merchant", 50, 0, 50)
	if _, n := e.runDue(); n != 0 {
		t.Fatal("a failed schedule ran again")
	}
	e.invariants()
}

func TestCancelSchedule(t *testing.T) {
	e := newEnv(t, false)
	e.standard()
	sc := e.do(scheduleCmd(e.clock.Now().Add(time.Hour), move(dr("bank", 5), cr("alice", 5)))).Schedule
	e.clock.Advance(time.Minute)
	c := e.do(cancelCmd(sc.ID, "customer asked")).Schedule
	if c.State != ScheduleCancelled || c.CancelReason != "customer asked" || !c.CancelledAt.Equal(e.clock.Now()) {
		t.Fatalf("cancelled %+v", c)
	}
	if sc.State != ScheduleWaiting {
		t.Fatal("cancelling changed the version handed out before")
	}
	e.fail(cancelCmd(sc.ID, ""), CodeInvalidState)
	e.clock.Advance(time.Hour)
	if _, n := e.runDue(); n != 0 {
		t.Fatal("a cancelled schedule ran")
	}
	if _, err := e.l.Transfer(sc.ID); err == nil {
		t.Fatal("a cancelled schedule made a transfer")
	}
	// Run ones can't be cancelled either.
	run := e.do(scheduleCmd(e.clock.Now().Add(time.Second), move(dr("bank", 5), cr("alice", 5)))).Schedule
	e.clock.Advance(time.Second)
	e.runDue()
	e.fail(cancelCmd(run.ID, ""), CodeInvalidState)
	e.invariants()
}

// A scheduled hold is reserved when it runs, and times out counting from
// then; a dated scheduled transfer is checked against the periods closed
// by the time it runs.
func TestScheduledHoldAndDates(t *testing.T) {
	e := newEnv(t, false)
	e.standard()
	e.do(move(dr("bank", 100), cr("alice", 100)))
	h := e.do(scheduleCmd(e.clock.Now().Add(time.Hour), hold(60, dr("alice", 10), cr("merchant", 10)))).Schedule
	d := dated(move(dr("bank", 1), cr("bob", 1)), at("2001-09-09T00:00:00Z"), "", false)
	late := e.do(scheduleCmd(e.clock.Now().Add(48*time.Hour), d)).Schedule
	e.clock.Advance(time.Hour)
	e.runDue()
	tr, err := e.l.Transfer(h.ID)
	if err != nil || tr.State != StatePending || !tr.ExpiresAt.Equal(e.clock.Now().Add(time.Minute)) {
		t.Fatalf("hold %+v %v", tr, err)
	}
	e.clock.Advance(time.Minute)
	if x, _ := e.runDue(); x != 1 {
		t.Fatal("the scheduled hold did not time out")
	}
	e.clock.Advance(46 * time.Hour) // the 10th has ended; the schedule is not due yet
	e.do(closeCmdThrough("2001-09-10", "month"))
	e.clock.Advance(time.Hour)
	e.runDue()
	if s := e.sched(late.ID); s.State != ScheduleFailed || s.Error.Code != CodePeriodClosed {
		t.Fatalf("dated into a closed period: %+v", s)
	}
	e.invariants()
}

// Across restarts, from the log and from a snapshot, every schedule keeps
// its state, one that fell due while the ledger was down runs once at the
// first batch after it comes back, and nothing runs twice.
func TestSchedulesSurviveRestarts(t *testing.T) {
	for _, snap := range []bool{false, true} {
		name := "log"
		if snap {
			name = "snapshot"
		}
		t.Run(name, func(t *testing.T) {
			e := newEnv(t, true)
			if !snap {
				e.opts.SnapshotEvery = -1
				e.restart()
			}
			e.standard()
			now := e.clock.Now()
			ran := e.do(scheduleCmd(now.Add(time.Minute), move(dr("bank", 1), cr("alice", 1)))).Schedule
			failed := e.do(scheduleCmd(now.Add(time.Minute), move(dr("bob", 1), cr("alice", 1)))).Schedule
			down := e.do(scheduleCmd(now.Add(time.Hour), move(dr("bank", 2), cr("alice", 2)))).Schedule
			gone := e.do(scheduleCmd(now.Add(time.Hour), move(dr("bank", 4), cr("alice", 4)))).Schedule
			later := e.do(scheduleCmd(now.Add(48*time.Hour), move(dr("bank", 8), cr("alice", 8)))).Schedule
			e.clock.Advance(time.Minute)
			e.runDue()
			e.do(cancelCmd(gone.ID, "no"))
			before := map[string]*ScheduledTransfer{}
			for _, id := range []string{ran.ID, failed.ID, down.ID, gone.ID, later.ID} {
				before[id] = e.sched(id)
			}
			e.l.Close()
			nums := snapshotFiles(t, e.dir)
			if snap != (len(nums) > 0) {
				t.Fatalf("snapshots %v", nums)
			}
			e.clock.Advance(2 * time.Hour)
			e.open()
			for id, want := range before {
				if got := e.sched(id); !reflect.DeepEqual(got, want) {
					t.Fatalf("%s after restart: %+v, want %+v", id, got, want)
				}
			}
			e.invariants()
			if _, n := e.runDue(); n != 1 {
				t.Fatalf("ran %d after the restart, want the one due while down", n)
			}
			if s := e.sched(down.ID); s.State != ScheduleExecuted || !s.RanAt.Equal(e.clock.Now()) {
				t.Fatalf("due while down: %+v", s)
			}
			e.wantBalance("alice", 3, 0, 3)
			e.restart()
			if _, n := e.runDue(); n != 0 {
				t.Fatal("a schedule ran again after a second restart")
			}
			e.clock.Advance(48 * time.Hour)
			e.runDue()
			e.wantBalance("alice", 11, 0, 11)
			if p, err := e.l.ScheduledTransfers(ScheduleFilter{}, 0, 10); err != nil || len(p.Scheduled) != 5 || p.Outstanding != 0 {
				t.Fatalf("listed %+v %v", p, err)
			}
			e.invariants()
			e.l.Close()
			rep, err := Verify(e.dir)
			if err != nil || rep.Status != StatusSound {
				t.Fatalf("verify: %+v %v", rep, err)
			}
			e.open()
		})
	}
}

// A keyed schedule is answered again from the idempotency store, also
// after a restart from a snapshot, and makes one schedule.
func TestScheduleIsIdempotent(t *testing.T) {
	e := newEnv(t, true)
	e.standard()
	ctx := context.Background()
	c := scheduleCmd(e.clock.Now().Add(time.Hour), move(dr("bank", 5), cr("alice", 5)))
	first, err := e.l.Do(ctx, c, key("k", "s", "sched"))
	if err != nil {
		t.Fatal(err)
	}
	e.restart()
	c = scheduleCmd(e.clock.Now().Add(time.Hour), move(dr("bank", 5), cr("alice", 5)))
	again, err := e.l.Do(ctx, c, key("k", "s", "sched"))
	if err != nil || !again.Replayed || !reflect.DeepEqual(again.Schedule, first.Schedule) {
		t.Fatalf("replayed %+v %v, want %+v", again.Schedule, err, first.Schedule)
	}
	if p, _ := e.l.ScheduledTransfers(ScheduleFilter{}, 0, 10); len(p.Scheduled) != 1 || p.Outstanding != 1 {
		t.Fatalf("listed %+v", p)
	}
}

// Outstanding schedules count against MaxOpenTransfers; running one is
// not refused at the cap, since it was counted when it was made.
func TestScheduleCap(t *testing.T) {
	e := newEnv(t, false)
	e.opts.MaxOpenTransfers = 1
	e.restart()
	e.standard()
	e.do(move(dr("bank", 100), cr("alice", 100)))
	e.do(hold(600, dr("alice", 1), cr("bob", 1)))
	sc := e.do(scheduleCmd(e.clock.Now().Add(time.Minute), hold(600, dr("alice", 1), cr("bob", 1)))).Schedule
	e.fail(scheduleCmd(e.clock.Now().Add(time.Minute), move(dr("alice", 1), cr("bob", 1))), CodeResourceExhausted)
	e.clock.Advance(time.Minute)
	e.runDue()
	if s := e.sched(sc.ID); s.State != ScheduleExecuted {
		t.Fatalf("refused at the cap: %+v", s)
	}
	e.do(scheduleCmd(e.clock.Now().Add(time.Minute), move(dr("alice", 1), cr("bob", 1))))
	e.invariants()
}

func TestListScheduledTransfers(t *testing.T) {
	e := newEnv(t, false)
	e.standard()
	now := e.clock.Now()
	var ids []string
	for i := range 6 {
		to := "alice"
		if i%2 == 1 {
			to = "bob"
		}
		ids = append(ids, e.do(scheduleCmd(now.Add(time.Duration(i+1)*time.Minute), move(dr("bank", 1), cr(to, 1)))).Schedule.ID)
	}
	e.do(cancelCmd(ids[5], ""))
	e.clock.Advance(2 * time.Minute)
	e.runDue()
	page, err := e.l.ScheduledTransfers(ScheduleFilter{State: ScheduleWaiting}, 0, 2)
	if err != nil || len(page.Scheduled) != 2 || page.Scheduled[0].ID != ids[2] || page.Scheduled[1].ID != ids[3] || !page.HasMore || page.Outstanding != 3 {
		t.Fatalf("page 1 %+v %v", page, err)
	}
	page, _ = e.l.ScheduledTransfers(ScheduleFilter{State: ScheduleWaiting}, page.Next, 2)
	if len(page.Scheduled) != 1 || page.Scheduled[0].ID != ids[4] || page.HasMore {
		t.Fatalf("page 2 %+v", page)
	}
	page, _ = e.l.ScheduledTransfers(ScheduleFilter{Account: "bob"}, 0, 10)
	if len(page.Scheduled) != 3 || page.Scheduled[2].State != ScheduleCancelled {
		t.Fatalf("bob's %+v", page)
	}
	page, _ = e.l.ScheduledTransfers(ScheduleFilter{State: ScheduleExecuted, Account: "alice"}, 0, 10)
	if len(page.Scheduled) != 1 || page.Scheduled[0].ID != ids[0] {
		t.Fatalf("alice's executed %+v", page)
	}
	for _, f := range []ScheduleFilter{{State: "done"}, {Account: "a b"}} {
		if _, err := e.l.ScheduledTransfers(f, 0, 10); err == nil {
			t.Errorf("filter %+v accepted", f)
		}
	}
	if _, err := e.l.ScheduledTransfers(ScheduleFilter{}, 0, 0); err == nil {
		t.Error("limit 0 accepted")
	}
}

// The background sweep runs a due schedule without any command arriving.
func TestSweepRunsSchedules(t *testing.T) {
	l, err := Open(Options{SweepInterval: 5 * time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	ctx := context.Background()
	for _, id := range []string{"bank", "alice"} {
		if _, err := l.Do(ctx, openAcct(id, "USD", Debit), nil); err != nil {
			t.Fatal(err)
		}
	}
	out, err := l.Do(ctx, scheduleCmd(time.Now().Add(30*time.Millisecond), move(dr("alice", 1), cr("bank", 1))), nil)
	if err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(5 * time.Second)
	for {
		sc, err := l.ScheduledTransfer(out.Schedule.ID)
		if err != nil {
			t.Fatal(err)
		}
		if sc.State == ScheduleExecuted {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("still %s after 5 s", sc.State)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// The invariant checker and the snapshot reader catch schedules that do
// not agree with the journal.
func TestScheduleChecks(t *testing.T) {
	e := newEnv(t, true)
	e.standard()
	ran := e.do(scheduleCmd(e.clock.Now().Add(time.Minute), move(dr("bank", 1), cr("alice", 1)))).Schedule
	e.do(scheduleCmd(e.clock.Now().Add(time.Hour), move(dr("bank", 1), cr("alice", 1))))
	e.clock.Advance(time.Minute)
	e.runDue()
	e.invariants()

	spoils := map[string]func(s []*ScheduledTransfer, open *int){
		"executed back to waiting": func(s []*ScheduledTransfer, open *int) {
			c := *s[0]
			c.State, c.RanAt, c.Seq = ScheduleWaiting, time.Time{}, 0
			s[0] = &c
			*open++
		},
		"wrong entry": func(s []*ScheduledTransfer, _ *int) { c := *s[0]; c.Seq++; s[0] = &c },
		"ran early": func(s []*ScheduledTransfer, _ *int) {
			c := *s[0]
			c.ExecuteAt = c.ExecuteAt.Add(time.Second)
			s[0] = &c
		},
		"waiting with a transfer": func(s []*ScheduledTransfer, _ *int) { c := *s[1]; c.ID = ran.ID; s[1] = &c },
		"count":                   func(_ []*ScheduledTransfer, open *int) { *open = 5 },
		"failed without error": func(s []*ScheduledTransfer, open *int) {
			c := *s[1]
			c.State, c.RanAt = ScheduleFailed, c.ExecuteAt
			s[1] = &c
			*open--
		},
	}
	for name, spoil := range spoils {
		// The live state, through the invariant checker.
		e.l.mu.Lock()
		saved, savedOpen := append([]*ScheduledTransfer(nil), e.l.st.scheds...), e.l.st.schedOpen
		spoil(e.l.st.scheds, &e.l.st.schedOpen)
		e.l.mu.Unlock()
		v := e.l.CheckInvariants()
		e.l.mu.Lock()
		e.l.st.scheds, e.l.st.schedOpen = saved, savedOpen
		e.l.mu.Unlock()
		if len(v) != 1 || !strings.Contains(v[0], "scheduled transfers") {
			t.Errorf("%s: violations %v", name, v)
		}
		// A snapshot holding it.
		if name == "count" {
			continue // a snapshot does not store the count
		}
		e.l.mu.Lock()
		s := e.l.capture(1, e.clock.Now())
		e.l.mu.Unlock()
		var open int
		spoil(s.scheds, &open)
		dir := t.TempDir()
		if _, err := writeSnapshot(wal.OSFS{}, dir, s); err != nil {
			t.Fatal(err)
		}
		if _, _, err := readSnapshot(wal.OSFS{}, filepath.Join(dir, snapName(1))); err == nil || !strings.Contains(err.Error(), "scheduled transfer") {
			t.Errorf("%s: snapshot read with %v", name, err)
		}
	}
	e.invariants()

	// A snapshot round trip keeps them exactly.
	e.l.mu.Lock()
	s := e.l.capture(1, e.clock.Now())
	e.l.mu.Unlock()
	dir := t.TempDir()
	if _, err := writeSnapshot(wal.OSFS{}, dir, s); err != nil {
		t.Fatal(err)
	}
	_, st, err := readSnapshot(wal.OSFS{}, filepath.Join(dir, snapName(1)))
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(st.scheds, e.l.st.scheds) || st.schedOpen != 1 || len(liveSchedules(st)) != 1 {
		t.Fatalf("loaded %+v open %d", st.scheds, st.schedOpen)
	}
}

// A log whose execute record disagrees with what the run does is damaged.
func TestReplayChecksScheduleRuns(t *testing.T) {
	e := newEnv(t, true)
	e.opts.SnapshotEvery = -1
	e.restart()
	e.standard()
	sc := e.do(scheduleCmd(e.clock.Now().Add(time.Minute), move(dr("bank", 1), cr("alice", 1)))).Schedule
	e.clock.Advance(time.Minute)
	e.runDue()
	e.l.mu.Lock()
	st := e.l.st
	e.l.mu.Unlock()
	if st.scheds[0].State != ScheduleExecuted {
		t.Fatal("did not run")
	}
	l := &Ledger{st: newState(), opts: e.opts}
	l.st = newState()
	rec := func(r record) []byte {
		p, err := encodeRecord(r)
		if err != nil {
			t.Fatal(err)
		}
		return p
	}
	if err := l.replay(rec(record{Type: recHeader, Version: logVersion}), true); err != nil {
		t.Fatal(err)
	}
	for _, c := range []Command{openAcct("bank", "USD", Debit), openAcct("alice", "USD", Credit, "nonneg")} {
		if err := l.replay(rec(record{Type: recCmd, Time: sc.CreatedAt, Cmd: &c}), false); err != nil {
			t.Fatal(err)
		}
	}
	spec := *sc
	c := Command{ScheduleTransfer: &ScheduleSpec{ExecuteAt: spec.ExecuteAt, Transfer: spec.Transfer}}
	if err := l.replay(rec(record{Type: recCmd, Time: sc.CreatedAt, Cmd: &c, ID: sc.ID}), false); err != nil {
		t.Fatal(err)
	}
	// The log claims a refusal where the run makes a transfer.
	err := l.replay(rec(record{Type: recExecute, Time: sc.ExecuteAt, ID: sc.ID, Err: &Error{Code: CodeLimitExceeded, Message: "x"}}), false)
	if err == nil || !strings.Contains(err.Error(), "the log says a refusal") {
		t.Fatalf("replay: %v", err)
	}
	// An execute record for a schedule that is not due yet.
	err = l.replay(rec(record{Type: recExecute, Time: sc.CreatedAt, ID: sc.ID, Seq: 1}), false)
	if err == nil || !strings.Contains(err.Error(), "is due at") {
		t.Fatalf("replay early: %v", err)
	}
}
