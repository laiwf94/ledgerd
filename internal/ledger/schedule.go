package ledger

// Scheduled transfers. schedule_transfer stores a transfer to be created
// later, at ExecuteAt; the writer keeps the outstanding ones in a heap by
// time and, at the start of every batch and on its sweep tick, creates each
// one that is due, exactly as if a client had sent create_transfer then.
//
// A schedule's ID is the ID of the transfer it will create, handed out when
// it is scheduled, so a client can watch for the transfer before it
// exists, and no transfer can be created twice for one schedule: the ID is
// taken once.
//
// Each run is a log record of its own ("execute"), like an expiry: it names
// the schedule and, when the transfer was created, the entry it made, or,
// when the transfer was refused (an account frozen, not enough funds, a
// failed precondition), the error. Replay runs the same transfer at the
// same time against the same state and must get the same result, so
// recovery never consults the clock and a schedule runs once whatever the
// restarts: one that fell due while the ledger was down runs at the first
// batch after it comes back. A refused run is final: the schedule is
// failed and keeps the error; nothing retries it.

import (
	"bytes"
	"container/heap"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"time"
)

// ScheduleState is where a scheduled transfer is in its life.
type ScheduleState string

const (
	// ScheduleWaiting: the transfer has not been created yet.
	ScheduleWaiting ScheduleState = "scheduled"
	// ScheduleExecuted: the transfer was created at its time.
	ScheduleExecuted ScheduleState = "executed"
	// ScheduleFailed: the transfer was refused at its time; Error says why.
	ScheduleFailed ScheduleState = "failed"
	// ScheduleCancelled: cancel_schedule took it back before its time.
	ScheduleCancelled ScheduleState = "cancelled"
)

func validScheduleState(s ScheduleState) bool {
	switch s {
	case ScheduleWaiting, ScheduleExecuted, ScheduleFailed, ScheduleCancelled:
		return true
	}
	return false
}

// MaxScheduleAhead is how far ahead a transfer may be scheduled.
const MaxScheduleAhead = 10 * 366 * 24 * time.Hour

// ScheduleSpec schedules Transfer to be created at ExecuteAt, which must be
// later than now and at most MaxScheduleAhead away. Transfer is checked
// now as create_transfer would check it, its accounts must exist, and the
// rest (balances, limits, status, preconditions, closed periods) is checked
// when it runs.
type ScheduleSpec struct {
	ExecuteAt time.Time    `json:"execute_at"`
	Transfer  TransferSpec `json:"transfer"`
}

func (s *ScheduleSpec) validate() *Error {
	if s.ExecuteAt.IsZero() {
		return errf(CodeInvalid, "execute_at must be the time to create the transfer")
	}
	if y := s.ExecuteAt.Year(); y < 1970 || y > 9999 {
		return errf(CodeInvalid, "execute_at must be between 1970 and 9999")
	}
	s.ExecuteAt = s.ExecuteAt.UTC().Round(0)
	if err := s.Transfer.validate(); err != nil {
		return &Error{Code: err.Code, Message: "transfer: " + err.Message}
	}
	// What is kept is what the log and a snapshot give back: empty
	// metadata and preconditions are none.
	if len(s.Transfer.Metadata) == 0 {
		s.Transfer.Metadata = nil
	}
	if len(s.Transfer.Preconditions) == 0 {
		s.Transfer.Preconditions = nil
	}
	return nil
}

// ScheduleRef names a scheduled transfer, with a reason for cancelling it.
type ScheduleRef struct {
	ID     string `json:"id"`
	Reason string `json:"reason,omitempty"`
}

func (s *ScheduleRef) validate() *Error {
	if !ValidID(s.ID) {
		return errf(CodeInvalid, "id is not valid")
	}
	if !validText(s.Reason, MaxReason) {
		return errf(CodeInvalid, "reason must be at most %d characters of printable text", MaxReason)
	}
	return nil
}

// ScheduledTransfer is a transfer scheduled for later and what became of
// it. ID is also the ID of the transfer it creates. Number counts the
// schedules in the order they were made, from 1; listings page by it.
// RanAt is when it executed or failed, and Seq the entry its transfer
// made; CancelledAt and CancelReason are set once it is cancelled.
// A committed version is never changed: a change makes a new one.
type ScheduledTransfer struct {
	ID           string        `json:"id"`
	Number       uint64        `json:"number"`
	State        ScheduleState `json:"state"`
	ExecuteAt    time.Time     `json:"execute_at"`
	Transfer     TransferSpec  `json:"transfer"`
	CreatedAt    time.Time     `json:"created_at"`
	RanAt        time.Time     `json:"ran_at,omitzero"`
	Seq          uint64        `json:"seq,omitempty"`
	Error        *RunError     `json:"error,omitempty"`
	CancelledAt  time.Time     `json:"cancelled_at,omitzero"`
	CancelReason string        `json:"cancel_reason,omitempty"`
}

// RunError is why a scheduled transfer's run was refused.
type RunError struct {
	Code    Code   `json:"code"`
	Message string `json:"message"`
}

// touches reports whether the scheduled transfer posts to account.
func (s *ScheduledTransfer) touches(account string) bool {
	for _, p := range s.Transfer.Postings {
		if p.Account == account {
			return true
		}
	}
	return false
}

// Accounts lists the accounts the scheduled transfer names, in its
// postings and its preconditions.
func (s *ScheduledTransfer) Accounts() []string {
	out := make([]string, 0, len(s.Transfer.Postings)+len(s.Transfer.Preconditions))
	for _, p := range s.Transfer.Postings {
		out = append(out, p.Account)
	}
	for _, p := range s.Transfer.Preconditions {
		out = append(out, p.Account)
	}
	return out
}

// schedDue is one outstanding schedule in the writer's heap. Entries are
// removed lazily: one whose schedule has left ScheduleWaiting is skipped
// when it surfaces.
type schedDue struct {
	at time.Time
	id string
}

type schedHeap []schedDue

func (h schedHeap) Len() int { return len(h) }
func (h schedHeap) Less(i, j int) bool {
	if h[i].at.Equal(h[j].at) {
		return h[i].id < h[j].id
	}
	return h[i].at.Before(h[j].at)
}
func (h schedHeap) Swap(i, j int) { h[i], h[j] = h[j], h[i] }
func (h *schedHeap) Push(x any)   { *h = append(*h, x.(schedDue)) }
func (h *schedHeap) Pop() any {
	old := *h
	x := old[len(old)-1]
	*h = old[:len(old)-1]
	return x
}

// schedule returns the newest version of a scheduled transfer as the txn
// sees it.
func (t *txn) schedule(id string) (*ScheduledTransfer, bool) {
	if s, ok := t.schedByID[id]; ok {
		return s, true
	}
	if n, ok := t.st.schedByID[id]; ok {
		return t.st.scheds[n-1], true
	}
	return nil, false
}

// putSchedule records a new version of a scheduled transfer.
func (t *txn) putSchedule(s *ScheduledTransfer) {
	if t.schedByID == nil {
		t.schedByID = map[string]*ScheduledTransfer{}
	}
	if _, ok := t.schedByID[s.ID]; !ok {
		t.scheds = append(t.scheds, s.ID)
	}
	t.schedByID[s.ID] = s
}

// roomForSchedule refuses a new schedule when as many are outstanding as
// pending transfers may be open: each may become one.
func (t *txn) roomForSchedule() *Error {
	if max := t.caps.open; max > 0 && t.st.schedOpen+t.schedOpen >= max {
		t.caps.refused.open.Inc()
		return errf(CodeResourceExhausted,
			"the ledger holds its maximum of %d outstanding scheduled transfers; cancel some or let them run first", max)
	}
	return nil
}

// scheduleTransfer stores a transfer to create at s.ExecuteAt under id.
func (t *txn) scheduleTransfer(s *ScheduleSpec, id string) (Outcome, *Error) {
	if !ValidID(id) {
		return Outcome{}, errf(CodeInvalid, "a scheduled transfer needs an id")
	}
	if !s.ExecuteAt.After(t.now) {
		return Outcome{}, errf(CodeInvalid, "execute_at %s is not in the future; create the transfer now instead", s.ExecuteAt.Format(time.RFC3339Nano))
	}
	if s.ExecuteAt.Sub(t.now) > MaxScheduleAhead {
		return Outcome{}, errf(CodeInvalid, "execute_at may be at most %d days ahead", MaxScheduleAhead/(24*time.Hour))
	}
	if _, ok := t.transfer(id); ok {
		return Outcome{}, errf(CodeAlreadyExists, "transfer %s already exists", id)
	}
	if _, ok := t.schedule(id); ok {
		return Outcome{}, errf(CodeAlreadyExists, "scheduled transfer %s already exists", id)
	}
	for _, p := range s.Transfer.Postings {
		if _, ok := t.account(p.Account); !ok {
			return Outcome{}, errf(CodeNotFound, "account %s does not exist", p.Account)
		}
	}
	for _, p := range s.Transfer.Preconditions {
		if _, ok := t.account(p.Account); !ok {
			return Outcome{}, errf(CodeNotFound, "account %s does not exist", p.Account)
		}
	}
	if err := t.roomForSchedule(); err != nil {
		return Outcome{}, err
	}
	sc := &ScheduledTransfer{ID: id, Number: uint64(len(t.st.scheds)+t.newScheds) + 1, State: ScheduleWaiting,
		ExecuteAt: s.ExecuteAt, Transfer: s.Transfer, CreatedAt: t.now}
	t.newScheds++
	t.schedOpen++
	t.putSchedule(sc)
	t.schedDue = append(t.schedDue, schedDue{at: sc.ExecuteAt, id: id})
	return Outcome{Schedule: sc}, nil
}

// cancelSchedule takes back a scheduled transfer that has not run.
func (t *txn) cancelSchedule(s *ScheduleRef) (Outcome, *Error) {
	sc, ok := t.schedule(s.ID)
	if !ok {
		return Outcome{}, errf(CodeNotFound, "scheduled transfer %s does not exist", s.ID)
	}
	if sc.State != ScheduleWaiting {
		return Outcome{}, errf(CodeInvalidState, "scheduled transfer %s is %s; only a scheduled one can be cancelled", s.ID, sc.State)
	}
	c := *sc
	c.State, c.CancelledAt, c.CancelReason = ScheduleCancelled, t.now, s.Reason
	t.schedOpen--
	t.putSchedule(&c)
	return Outcome{Schedule: &c}, nil
}

// runSchedule creates a due scheduled transfer, or records why it could
// not. The caps are not checked: the schedule was counted against them
// when it was made, and a run must give the same result on replay, which
// checks none. It returns an error only when the schedule cannot run at
// all, which replay reports as a damaged log.
func (t *txn) runSchedule(id string) (*ScheduledTransfer, error) {
	sc, ok := t.schedule(id)
	if !ok {
		return nil, fmt.Errorf("scheduled transfer %s does not exist", id)
	}
	if sc.State != ScheduleWaiting {
		return nil, fmt.Errorf("scheduled transfer %s is %s", id, sc.State)
	}
	if sc.ExecuteAt.After(t.now) {
		return nil, fmt.Errorf("scheduled transfer %s is due at %s, after %s", id, sc.ExecuteAt.Format(time.RFC3339Nano), t.now.Format(time.RFC3339Nano))
	}
	saved := t.caps
	t.caps = caps{}
	spec := sc.Transfer
	o, aerr := t.createTransfer(&spec, id)
	t.caps = saved
	c := *sc
	c.RanAt = t.now
	if aerr != nil {
		c.State, c.Error = ScheduleFailed, &RunError{Code: aerr.Code, Message: aerr.Message}
	} else {
		c.State, c.Seq = ScheduleExecuted, o.Transfer.Entries[0].Seq
	}
	t.schedOpen--
	t.putSchedule(&c)
	return &c, nil
}

// runDue runs every outstanding schedule due at or before now, earliest
// first. It pops them off the committed heap directly, as sweep does.
func (t *txn) runDue() ([]*ScheduledTransfer, error) {
	var out []*ScheduledTransfer
	h := &t.st.schedHeap
	for h.Len() > 0 && !(*h)[0].at.After(t.now) {
		d := heap.Pop(h).(schedDue)
		if sc, ok := t.schedule(d.id); !ok || sc.State != ScheduleWaiting || !sc.ExecuteAt.Equal(d.at) {
			continue
		}
		sc, err := t.runSchedule(d.id)
		if err != nil {
			return nil, err
		}
		out = append(out, sc)
	}
	return out, nil
}

// commitSchedules publishes the txn's schedules. The caller holds the
// write lock.
func (t *txn) commitSchedules() {
	v := t.st.view
	for _, id := range t.scheds {
		sc := t.schedByID[id]
		if n, ok := t.st.schedByID[id]; ok {
			if v != nil {
				v.keepSchedule(n, t.st.scheds[n-1])
			}
			t.st.scheds[n-1] = sc
		} else {
			t.st.scheds = append(t.st.scheds, sc)
			t.st.schedByID[id] = sc.Number
		}
	}
	for _, d := range t.schedDue {
		heap.Push(&t.st.schedHeap, d)
	}
	t.st.schedOpen += t.schedOpen
}

// resetSchedules readies the txn's schedule fields for the next batch.
func (t *txn) resetSchedules() {
	clear(t.schedByID)
	clear(t.scheds)
	t.scheds = t.scheds[:0]
	t.schedDue = t.schedDue[:0]
	t.schedOpen, t.newScheds = 0, 0
}

// dueSchedules reports whether a schedule is due. Only the writer touches
// the heap.
func (l *Ledger) dueSchedules() bool {
	h := l.st.schedHeap
	return len(h) > 0 && !h[0].at.After(l.now())
}

// ScheduledTransfer returns one scheduled transfer.
func (l *Ledger) ScheduledTransfer(id string) (*ScheduledTransfer, error) {
	l.mu.RLock()
	defer l.mu.RUnlock()
	n, ok := l.st.schedByID[id]
	if !ok {
		return nil, errf(CodeNotFound, "scheduled transfer %s does not exist", id)
	}
	return l.st.scheds[n-1], nil
}

// ScheduleFilter selects scheduled transfers. Empty fields match all.
type ScheduleFilter struct {
	State   ScheduleState
	Account string // a posting's account
}

// SchedulePage is one page of scheduled transfers, by number. Next is the
// number to pass as after for the page that follows.
type SchedulePage struct {
	Scheduled []*ScheduledTransfer
	HasMore   bool
	Next      uint64
	// Outstanding is how many are waiting to run, in the whole ledger.
	Outstanding int
}

// ScheduledTransfers pages through the scheduled transfers in the order
// they were made, those numbered after after, at most limit of them.
func (l *Ledger) ScheduledTransfers(f ScheduleFilter, after uint64, limit int) (SchedulePage, error) {
	if limit <= 0 || limit > MaxListLimit {
		return SchedulePage{}, errf(CodeInvalid, "limit must be between 1 and %d", MaxListLimit)
	}
	if f.State != "" && !validScheduleState(f.State) {
		return SchedulePage{}, errf(CodeInvalid, "state must be scheduled, executed, failed or cancelled")
	}
	if f.Account != "" && !ValidID(f.Account) {
		return SchedulePage{}, errf(CodeInvalid, "%q is not a valid account id", f.Account)
	}
	l.mu.RLock()
	defer l.mu.RUnlock()
	all := l.st.scheds
	page := SchedulePage{Scheduled: []*ScheduledTransfer{}, Next: after, Outstanding: l.st.schedOpen}
	for n := after + 1; n <= uint64(len(all)); n++ {
		sc := all[n-1]
		if (f.State != "" && sc.State != f.State) || (f.Account != "" && !sc.touches(f.Account)) {
			page.Next = n
			continue
		}
		if len(page.Scheduled) == limit {
			page.HasMore = true
			return page, nil
		}
		page.Scheduled = append(page.Scheduled, sc)
		page.Next = n
	}
	return page, nil
}

// scheduleProblem checks a list of scheduled transfers against the
// journal as of head (transfer finds a transfer as of head): they are
// numbered in turn with distinct IDs; an executed one's transfer exists,
// was created by the entry it names, at the time it ran, no earlier than
// it was due; a failed one has an error and no transfer; a waiting or
// cancelled one has no transfer; and open counts the waiting ones.
func scheduleProblem(scheds []*ScheduledTransfer, open int, head uint64, transfer func(string) (*Transfer, bool)) string {
	seen := make(map[string]bool, len(scheds))
	waiting := 0
	for i, sc := range scheds {
		switch {
		case sc == nil:
			return fmt.Sprintf("scheduled transfer %d is missing", i+1)
		case sc.Number != uint64(i+1):
			return fmt.Sprintf("scheduled transfer %s is numbered %d, in place %d", sc.ID, sc.Number, i+1)
		case !ValidID(sc.ID) || seen[sc.ID]:
			return fmt.Sprintf("scheduled transfer %d has a bad or repeated id %q", i+1, sc.ID)
		case !validScheduleState(sc.State):
			return fmt.Sprintf("scheduled transfer %s has state %q", sc.ID, sc.State)
		case !sc.ExecuteAt.After(sc.CreatedAt):
			return fmt.Sprintf("scheduled transfer %s is due at %s, not after it was made", sc.ID, sc.ExecuteAt.Format(time.RFC3339Nano))
		}
		seen[sc.ID] = true
		tr, exists := transfer(sc.ID)
		ran := !sc.RanAt.IsZero()
		cancelled := !sc.CancelledAt.IsZero() || sc.CancelReason != ""
		switch sc.State {
		case ScheduleWaiting:
			waiting++
			if exists || ran || cancelled || sc.Seq != 0 || sc.Error != nil {
				return fmt.Sprintf("scheduled transfer %s is waiting but has run or been cancelled", sc.ID)
			}
		case ScheduleCancelled:
			if exists || ran || sc.Seq != 0 || sc.Error != nil || sc.CancelledAt.IsZero() {
				return fmt.Sprintf("cancelled transfer %s has run, or has no cancellation time", sc.ID)
			}
		case ScheduleFailed:
			if exists || !ran || cancelled || sc.Seq != 0 || sc.Error == nil || sc.Error.Code == "" {
				return fmt.Sprintf("failed scheduled transfer %s has a transfer, or no error or run time", sc.ID)
			}
		case ScheduleExecuted:
			switch {
			case !ran || cancelled || sc.Error != nil:
				return fmt.Sprintf("executed scheduled transfer %s has no run time, or was cancelled or failed", sc.ID)
			case !exists:
				return fmt.Sprintf("scheduled transfer %s executed but transfer %s does not exist", sc.ID, sc.ID)
			case sc.Seq == 0 || sc.Seq > head || len(tr.Entries) == 0 || tr.Entries[0].Seq != sc.Seq:
				return fmt.Sprintf("scheduled transfer %s names entry %d, which did not create its transfer", sc.ID, sc.Seq)
			case !tr.CreatedAt.Equal(sc.RanAt):
				return fmt.Sprintf("transfer %s was created at %s, not when its schedule ran", sc.ID, tr.CreatedAt.Format(time.RFC3339Nano))
			}
		}
		if ran && sc.RanAt.Before(sc.ExecuteAt) {
			return fmt.Sprintf("scheduled transfer %s ran at %s, before it was due", sc.ID, sc.RanAt.Format(time.RFC3339Nano))
		}
	}
	if waiting != open {
		return fmt.Sprintf("%d scheduled transfers are waiting but the count says %d", waiting, open)
	}
	return ""
}

// encodeSchedule and decodeSchedule carry a scheduled transfer in a
// snapshot as JSON, the way its command is carried in the log.
func encodeSchedule(sc *ScheduledTransfer) string {
	p, err := json.Marshal(sc)
	if err != nil {
		panic("ledger: encoding a scheduled transfer: " + err.Error())
	}
	return string(p)
}

func decodeSchedule(s string) (*ScheduledTransfer, error) {
	var sc ScheduledTransfer
	if err := strictJSON([]byte(s), &sc); err != nil {
		return nil, err
	}
	spec := ScheduleSpec{ExecuteAt: sc.ExecuteAt, Transfer: sc.Transfer}
	if err := spec.validate(); err != nil {
		return nil, err
	}
	if !spec.ExecuteAt.Equal(sc.ExecuteAt) || sc.CreatedAt.IsZero() || !validText(sc.CancelReason, MaxReason) {
		return nil, fmt.Errorf("scheduled transfer %s is not well formed", sc.ID)
	}
	sc.ExecuteAt, sc.Transfer = spec.ExecuteAt, spec.Transfer
	return &sc, nil
}

// strictJSON decodes one JSON value into v, refusing unknown fields and
// anything after the value.
func strictJSON(p []byte, v any) error {
	dec := json.NewDecoder(bytes.NewReader(p))
	dec.DisallowUnknownFields()
	if err := dec.Decode(v); err != nil {
		return err
	}
	if dec.More() {
		return errors.New("trailing data")
	}
	return nil
}

// keepSchedule saves the version of schedule n a commit is about to
// replace, the first time since the view was taken. The caller holds the
// write lock.
func (v *frozen) keepSchedule(n uint64, sc *ScheduledTransfer) {
	if n > uint64(len(v.scheds)) {
		return // made after the view was taken
	}
	if _, ok := v.schedSaved[n]; !ok {
		v.schedSaved[n] = sc
	}
}

// scheduleProblems checks the scheduled transfers as of the view's head
// (rule 14). The transfers they name are looked up under the read lock a
// chunk at a time, so commits wait for at most one chunk.
func (l *Ledger) scheduleProblems(v *frozen, bad func(string, ...any)) {
	l.mu.RLock()
	scheds := slices.Clone(v.scheds)
	for n, sc := range v.schedSaved {
		scheds[n-1] = sc
	}
	l.mu.RUnlock()
	type made struct {
		seq uint64
		at  time.Time
	}
	found := map[string]made{}
	for start := 0; start < len(scheds); start += auditChunk {
		end := min(start+auditChunk, len(scheds))
		l.mu.RLock()
		for _, sc := range scheds[start:end] {
			if sc == nil {
				continue
			}
			if tr, ok := v.transfer(sc.ID); ok {
				found[sc.ID] = made{seq: tr.Entries[0].Seq, at: tr.CreatedAt}
			}
		}
		l.mu.RUnlock()
		l.step("schedules")
	}
	msg := scheduleProblem(scheds, v.schedOpen, v.head, func(id string) (*Transfer, bool) {
		m, ok := found[id]
		if !ok {
			return nil, false
		}
		return &Transfer{ID: id, CreatedAt: m.at, Entries: []EntryRef{{Seq: m.seq}}}, true
	})
	if msg != "" {
		bad("scheduled transfers: %s", msg)
	}
}

// loadSchedules indexes the scheduled transfers a snapshot held, counts
// the waiting ones and puts them in the heap.
func (s *state) loadSchedules() {
	for i, sc := range s.scheds {
		if _, dup := s.schedByID[sc.ID]; !dup {
			s.schedByID[sc.ID] = uint64(i + 1)
		}
		if sc.State == ScheduleWaiting {
			s.schedOpen++
			s.schedHeap = append(s.schedHeap, schedDue{at: sc.ExecuteAt, id: sc.ID})
		}
	}
	heap.Init(&s.schedHeap)
}
