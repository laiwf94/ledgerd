package ledger

import (
	"math"
	"sort"
	"time"

	"github.com/laiwf94/ledgerd/internal/money"
)

// Every journal entry has two dates besides the time it was recorded:
//
//   - effective_at, the moment it counts from in the effective view of a
//     balance (the as-effective axis of a bi-temporal query), and
//   - value_date, the calendar day (UTC) it belongs to in the books, which
//     decides its accounting period.
//
// By default an entry is effective when it is recorded and its value date
// is that time's UTC day. A single-phase transfer or a reversal may give
// either date, to record late (back-dated) or early (forward-dated) what
// happened at another time. Only such an entry, or one moved into the open
// period, carries Dates; for every other entry they are the defaults.
//
// close_period closes every value date up to and including a day that has
// ended. From then on no entry may be dated into a closed period, so a
// report of a closed period never changes: an entry that asks for a closed
// date is refused with period_closed, or, with next_open_period, moved to
// the first day of the open period, keeping the date it asked for in
// adjusted_from. An entry nobody dated (a post, a void, an expiry) is moved
// the same way without being asked, which only happens if the clock runs
// back behind the close.

// DateLayout is how value dates and period ends are written.
const DateLayout = "2006-01-02"

// Dates are an entry's effective time and value date when they are not the
// defaults. AdjustedFrom is set on an entry moved into the open period: the
// value date it asked for, or would have had.
type Dates struct {
	EffectiveAt  time.Time `json:"effective_at"`
	ValueDate    string    `json:"value_date"`
	AdjustedFrom string    `json:"adjusted_from,omitempty"`
}

func sameDates(a, b *Dates) bool {
	if a == nil || b == nil {
		return a == b
	}
	return a.EffectiveAt.Equal(b.EffectiveAt) && a.ValueDate == b.ValueDate && a.AdjustedFrom == b.AdjustedFrom
}

// DateSpec dates a new entry. Both dates are optional: EffectiveAt defaults
// to the time the entry is recorded, and ValueDate to EffectiveAt's UTC day.
// NextOpenPeriod moves an entry dated into a closed period to the first day
// of the open period instead of refusing it. EffectiveAt is a pointer so
// that encoding a command that leaves it out, as almost all do, allocates
// nothing: omitzero on a time.Time boxes it to ask whether it is zero.
type DateSpec struct {
	EffectiveAt    *time.Time `json:"effective_at,omitempty"`
	ValueDate      string     `json:"value_date,omitempty"`
	NextOpenPeriod bool       `json:"next_open_period,omitempty"`
}

func (d *DateSpec) dated() bool { return d.EffectiveAt != nil || d.ValueDate != "" }

func (d *DateSpec) validate() *Error {
	if d.EffectiveAt != nil {
		if y := d.EffectiveAt.UTC().Year(); y < 1970 || y > 9999 {
			return errf(CodeInvalid, "effective_at must be between 1970 and 9999")
		}
		t := d.EffectiveAt.UTC().Round(0)
		d.EffectiveAt = &t
	}
	if d.ValueDate != "" && !validDay(d.ValueDate) {
		return errf(CodeInvalid, "value_date must be a date YYYY-MM-DD from 1970-01-01 to 9999-12-30")
	}
	return nil
}

// validDay reports whether s is a day YYYY-MM-DD that has a next day the
// layout can write: 1970-01-01 to 9999-12-30.
func validDay(s string) bool {
	d, err := time.Parse(DateLayout, s)
	return err == nil && d.Format(DateLayout) == s && d.Year() >= 1970 && s < "9999-12-31"
}

// dayOf returns t's UTC day.
func dayOf(t time.Time) string { return t.UTC().Format(DateLayout) }

// dayStart returns the first instant of day d, which is valid.
func dayStart(d string) time.Time {
	t, _ := time.Parse(DateLayout, d)
	return t
}

// nextDay returns the day after d, which is valid.
func nextDay(d string) string { return dayStart(d).AddDate(0, 0, 1).Format(DateLayout) }

// ClosePeriodSpec closes every value date up to and including Through, a
// day that has ended (UTC). Periods only close forward: Through must be
// later than the last day closed.
type ClosePeriodSpec struct {
	Through string `json:"through"`
	Reason  string `json:"reason,omitempty"`
}

func (s *ClosePeriodSpec) validate() *Error {
	if !validDay(s.Through) {
		return errf(CodeInvalid, "through must be a date YYYY-MM-DD from 1970-01-01 to 9999-12-30")
	}
	if !validText(s.Reason, MaxReason) {
		return errf(CodeInvalid, "reason must be at most %d characters of printable text", MaxReason)
	}
	return nil
}

// Period is one close: every value date through Through is closed. Seq is
// the journal head when it closed, so the entries after it were recorded
// later and none of them is dated in the closed period.
type Period struct {
	Through  string    `json:"through"`
	Reason   string    `json:"reason,omitempty"`
	ClosedAt time.Time `json:"closed_at"`
	Seq      uint64    `json:"seq"`
}

// PeriodList is the ledger's closes, oldest first, and the first value
// date of the open period ("" while nothing is closed).
type PeriodList struct {
	Closed   []Period `json:"closed"`
	OpenFrom string   `json:"open_from,omitempty"`
	AsOfSeq  uint64   `json:"as_of_seq"`
}

// closedThrough returns the last day closed, as the txn sees it.
func (t *txn) closedThrough() string {
	if n := len(t.periods); n > 0 {
		return t.periods[n-1].Through
	}
	return t.st.closedThrough()
}

func (s *state) closedThrough() string {
	if n := len(s.periods); n > 0 {
		return s.periods[n-1].Through
	}
	return ""
}

// closePeriod closes the value dates through s.Through.
func (t *txn) closePeriod(s *ClosePeriodSpec) (Outcome, *Error) {
	if last := t.closedThrough(); last != "" && s.Through <= last {
		return Outcome{}, errf(CodeInvalidState, "periods are closed through %s already; close a later day", last)
	}
	if today := dayOf(t.now); s.Through >= today {
		return Outcome{}, errf(CodeInvalid, "%s has not ended: it is %s (UTC), so the last day that can close is %s",
			s.Through, today, dayStart(today).AddDate(0, 0, -1).Format(DateLayout))
	}
	p := Period{Through: s.Through, Reason: s.Reason, ClosedAt: t.now, Seq: t.nextSeq() - 1}
	t.periods = append(t.periods, p)
	return Outcome{Period: &p}, nil
}

// dating returns the dates of the entry the txn writes next, for a command
// that gave spec (nil when it takes none), or nil when they are the
// defaults. An entry dated into a closed period is refused unless the spec
// asks for the next open period; one nobody dated is moved there.
func (t *txn) dating(spec *DateSpec) (*Dates, *Error) {
	through := t.closedThrough()
	if spec == nil || !spec.dated() {
		// The common case costs a comparison: nothing is closed, or
		// the clock is past the close, as it is unless it ran back.
		if through == "" || !t.now.Before(dayStart(nextDay(through))) {
			return nil, nil
		}
	}
	eff := t.now
	vd := ""
	if spec != nil {
		if spec.EffectiveAt != nil {
			eff = *spec.EffectiveAt
		}
		vd = spec.ValueDate
	}
	if vd == "" {
		vd = dayOf(eff)
	}
	adjusted := ""
	if through != "" {
		open := nextDay(through)
		start := dayStart(open)
		if vd <= through || eff.Before(start) {
			if spec != nil && spec.dated() && !spec.NextOpenPeriod {
				return nil, errf(CodePeriodClosed, "periods are closed through %s, so an entry can't be dated %s effective %s; give next_open_period to post it on %s",
					through, vd, eff.Format(time.RFC3339Nano), open)
			}
			adjusted = vd
			if vd <= through {
				vd = open
			}
			if eff.Before(start) {
				eff = start
			}
		}
	}
	if adjusted == "" && eff.Equal(t.now) && vd == dayOf(t.now) {
		return nil, nil
	}
	return &Dates{EffectiveAt: eff, ValueDate: vd, AdjustedFrom: adjusted}, nil
}

// effectiveAt returns when entry seq is effective.
func (j *journal) effectiveAt(seq uint64) time.Time {
	e := j.at(seq)
	if e.more != nil && e.more.dates != nil {
		return e.more.dates.EffectiveAt
	}
	return e.time()
}

// dates returns entry seq's dates, nil when they are the defaults.
func (j *journal) dates(seq uint64) *Dates {
	if m := j.at(seq).more; m != nil {
		return m.dates
	}
	return nil
}

// valueDate returns entry seq's value date.
func (j *journal) valueDate(seq uint64) string {
	e := j.at(seq)
	if e.more != nil && e.more.dates != nil {
		return e.more.dates.ValueDate
	}
	return dayOf(e.time())
}

// datedInto reports whether entry seq is dated on or before day through,
// by its value date or its effective time; end is the start of the day
// after through.
func (j *journal) datedInto(seq uint64, through string, end time.Time) bool {
	e := j.at(seq)
	if e.more != nil && e.more.dates != nil {
		return e.more.dates.ValueDate <= through || e.more.dates.EffectiveAt.Before(end)
	}
	return e.time().Before(end)
}

// timeline indexes the journal by time, for balances as of a time. Entry
// times almost always rise with the sequence; recorded is the latest time
// so far, the time order an entry was recorded in. An entry whose time is
// before it (the clock ran back) is late. An entry whose effective time
// is not its recorded time (it is dated, or late) is an exception, listed
// under each account it touches. Readers hold the ledger's read lock.
type timeline struct {
	recorded time.Time
	late     []uint64            // ascending
	excs     map[uint32][]uint64 // by account number; ascending
}

// noteEntry indexes entry e, the newest, whose lines' accounts are
// committed.
func (s *state) noteEntry(e *Entry) {
	tl := &s.tl
	if e.Time.Before(tl.recorded) {
		tl.late = append(tl.late, e.Seq)
	} else {
		tl.recorded = e.Time
	}
	eff := tl.recorded
	if e.Dates != nil {
		eff = e.Dates.EffectiveAt
	} else if e.Time.Before(tl.recorded) {
		eff = e.Time
	}
	if eff.Equal(tl.recorded) {
		return
	}
	if tl.excs == nil {
		tl.excs = map[uint32][]uint64{}
	}
	for i := range e.Lines {
		n := s.accounts[e.Lines[i].Account].num
		tl.excs[n] = append(tl.excs[n], e.Seq)
	}
}

// recordedTime returns when entry seq was recorded in time order: its own
// time, or for a late entry the time of the last entry before it that was
// not late (the zero time if none).
func (s *state) recordedTime(j *journal, seq uint64) time.Time {
	late := s.tl.late
	i := sort.Search(len(late), func(i int) bool { return late[i] >= seq })
	for i >= 0 && i < len(late) && late[i] == seq && seq > 0 {
		seq--
		i--
	}
	if seq == 0 {
		return time.Time{}
	}
	return j.time(seq)
}

// recordedBy returns the newest entry, at most head, recorded at or before
// t: what the ledger held at that instant.
func (s *state) recordedBy(j *journal, t time.Time, head uint64) uint64 {
	n := sort.Search(int(head), func(i int) bool { return s.recordedTime(j, uint64(i)+1).After(t) })
	return uint64(n)
}

// BalanceQuery selects a bi-temporal view of a balance. The recorded axis
// is what the ledger held: AsOfSeq, or the entries recorded by RecordedAt
// (at most one of them; neither means now). The effective axis counts,
// of those, only the entries effective by EffectiveAt, when it is set.
type BalanceQuery struct {
	AsOfSeq     uint64
	RecordedAt  time.Time
	EffectiveAt time.Time
}

// effectiveBalance returns a's balance counting only the entries recorded
// through asOf that are effective at or before at. The entries recorded by
// at, before the first entry recorded after it, make a prefix of a's
// history; the exceptions in it that are effective later come off, and the
// exceptions after it that are effective by then go on.
func (s *state) effectiveBalance(j *journal, a *account, asOf uint64, at time.Time) (Balance, *Error) {
	cut := s.recordedBy(j, at, asOf)
	_, b := a.hist.search(cut)
	for _, seq := range s.tl.excs[a.num] {
		if seq > asOf {
			break
		}
		in, counts := seq <= cut, !j.effectiveAt(seq).After(at)
		if in == counts {
			continue
		}
		e := j.at(seq)
		for i := range e.lines {
			if e.lines[i].acct != a.num {
				continue
			}
			ln := j.lineOf(e, i)
			if in {
				ln.Posted, ln.Pending = -ln.Posted, -ln.Pending
			}
			nb, ok := b.plus(ln)
			if !ok {
				return Balance{}, errf(CodeOverflow, "account %s: the balance effective at %s does not fit an int64", a.ID, at.Format(time.RFC3339Nano))
			}
			b = nb
			break
		}
	}
	if !b.viewable() {
		return Balance{}, errf(CodeInvalidState, "account %s: the entries effective at %s leave a total below zero, which only a clock run back behind a period close can do",
			a.ID, at.Format(time.RFC3339Nano))
	}
	return b, nil
}

// plus adds a line's signed amounts to the totals on its side, reporting
// overflow; unlike with it lets a total go below zero.
func (b Balance) plus(ln Line) (Balance, bool) {
	posted, pending := &b.DebitsPosted, &b.DebitsPending
	if ln.Direction == Credit {
		posted, pending = &b.CreditsPosted, &b.CreditsPending
	}
	p, ok1 := money.Add(*posted, ln.Posted)
	q, ok2 := money.Add(*pending, ln.Pending)
	*posted, *pending = p, q
	return b, ok1 && ok2
}

// viewable reports whether View can derive b's balances: every total is at
// least zero, and posted plus pending on each side fits an int64.
func (b Balance) viewable() bool {
	if b.DebitsPosted < 0 || b.CreditsPosted < 0 || b.DebitsPending < 0 || b.CreditsPending < 0 {
		return false
	}
	return b.DebitsPosted <= math.MaxInt64-b.DebitsPending && b.CreditsPosted <= math.MaxInt64-b.CreditsPending
}

// effectiveRollup is rollupAt for the effective view: the sum of the
// effective balances of a's subtree.
func (s *state) effectiveRollup(j *journal, a *account, asOf uint64, at time.Time) (Balance, *Error) {
	var sum Balance
	stack := []*account{a}
	for len(stack) > 0 {
		n := len(stack) - 1
		c := stack[n]
		stack = stack[:n]
		b, err := s.effectiveBalance(j, c, asOf, at)
		if err != nil {
			return Balance{}, err
		}
		var ok [4]bool
		sum.DebitsPosted, ok[0] = money.Add(sum.DebitsPosted, b.DebitsPosted)
		sum.CreditsPosted, ok[1] = money.Add(sum.CreditsPosted, b.CreditsPosted)
		sum.DebitsPending, ok[2] = money.Add(sum.DebitsPending, b.DebitsPending)
		sum.CreditsPending, ok[3] = money.Add(sum.CreditsPending, b.CreditsPending)
		if !ok[0] || !ok[1] || !ok[2] || !ok[3] {
			return Balance{}, errf(CodeOverflow, "account %s: the roll-up effective at %s does not fit an int64", a.ID, at.Format(time.RFC3339Nano))
		}
		for _, id := range s.kids[c.ID] {
			stack = append(stack, s.accounts[id])
		}
	}
	if !sum.viewable() {
		return Balance{}, errf(CodeOverflow, "account %s: the roll-up effective at %s does not fit an int64", a.ID, at.Format(time.RFC3339Nano))
	}
	return sum, nil
}

// AccountAt returns an account as a bi-temporal query selects it: its
// balance as recorded at a journal entry or a time, and, when q gives an
// effective time, counting only the entries effective by then. Status and
// limits are as recorded.
func (l *Ledger) AccountAt(id string, q BalanceQuery) (AccountState, error) {
	if q.AsOfSeq != 0 && !q.RecordedAt.IsZero() {
		return AccountState{}, errf(CodeInvalid, "give as_of_seq or recorded_at, not both")
	}
	if q.RecordedAt.IsZero() && q.EffectiveAt.IsZero() {
		return l.Account(id, q.AsOfSeq)
	}
	l.mu.RLock()
	defer l.mu.RUnlock()
	a, ok := l.st.accounts[id]
	if !ok {
		return AccountState{}, errf(CodeNotFound, "account %s does not exist", id)
	}
	j := l.st.journal()
	head := j.head()
	asOf := q.AsOfSeq
	switch {
	case asOf > head:
		return AccountState{}, errf(CodeInvalid, "as_of_seq %d is after the newest entry %d", asOf, head)
	case !q.RecordedAt.IsZero():
		asOf = l.st.recordedBy(&j, q.RecordedAt, head)
	case asOf == 0:
		asOf = head
	}
	n, b := a.hist.search(asOf)
	st := AccountState{Account: a.Account, Version: uint64(n), AsOfSeq: asOf}
	if !q.EffectiveAt.IsZero() {
		st.EffectiveAt = q.EffectiveAt.UTC()
		var err *Error
		if b, err = l.st.effectiveBalance(&j, a, asOf, q.EffectiveAt); err != nil {
			return AccountState{}, err
		}
	}
	st.Balance = b.View(a.NormalBalance)
	st.setStatus(statusAt(a.life, asOf))
	st.Limits = limitsView(&a.Account, a.limits, asOf)
	if a.kids > 0 {
		st.Children = int(a.kids)
		r := l.st.rollupAt(a, asOf)
		if !q.EffectiveAt.IsZero() {
			var err *Error
			if r, err = l.st.effectiveRollup(&j, a, asOf, q.EffectiveAt); err != nil {
				return AccountState{}, err
			}
		}
		v := r.View(a.NormalBalance)
		st.Rollup = &v
	}
	return st, nil
}

// Periods returns the closes and where the open period starts.
func (l *Ledger) Periods() PeriodList {
	l.mu.RLock()
	defer l.mu.RUnlock()
	out := PeriodList{Closed: append([]Period{}, l.st.periods...), AsOfSeq: l.st.head()}
	if t := l.st.closedThrough(); t != "" {
		out.OpenFrom = nextDay(t)
	}
	return out
}

// periodProblem checks a state's closes against its journal: they close
// later days in turn, at rising journal heads, and no entry recorded after
// a close is dated into it. It returns "" when all is well.
func (s *state) periodProblem() string {
	j := s.journal()
	return periodProblem(&j, s.periods)
}

func periodProblem(j *journal, periods []Period) string {
	var prev *Period
	for i := range periods {
		p := &periods[i]
		switch {
		case !validDay(p.Through):
			return "period " + p.Through + " is not a valid day"
		case p.Seq > j.head():
			return "period " + p.Through + " closed after the newest entry"
		case prev != nil && (p.Through <= prev.Through || p.Seq < prev.Seq):
			return "period " + p.Through + " does not close a later day after " + prev.Through
		case p.ClosedAt.IsZero() || dayOf(p.ClosedAt) <= p.Through:
			return "period " + p.Through + " closed before it ended"
		}
		prev = p
	}
	if len(periods) == 0 {
		return ""
	}
	k := 0
	end := dayStart(nextDay(periods[0].Through))
	for seq := periods[0].Seq + 1; seq <= j.head(); seq++ {
		for k+1 < len(periods) && periods[k+1].Seq < seq {
			k++
			end = dayStart(nextDay(periods[k].Through))
		}
		if j.datedInto(seq, periods[k].Through, end) {
			return "entry " + uitoa(seq) + " is dated into the period closed through " + periods[k].Through
		}
	}
	return ""
}

func uitoa(v uint64) string {
	var b [20]byte
	i := len(b)
	for {
		i--
		b[i] = byte('0' + v%10)
		v /= 10
		if v == 0 {
			break
		}
	}
	return string(b[i:])
}
