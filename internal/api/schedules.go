package api

import (
	"net/http"

	"github.com/laiwf94/ledgerd/internal/ledger"
)

// createSchedule schedules a transfer: POST /v1/scheduled-transfers with
// execute_at and the transfer, as POST /v1/transfers takes it. The answer
// is the schedule, whose id is the id the transfer will have.
func (s *Server) createSchedule(w http.ResponseWriter, r *http.Request) error {
	var body ledger.ScheduleSpec
	if err := decode(r, &body, false); err != nil {
		return err
	}
	out, err := s.do(w, r, ledger.Command{ScheduleTransfer: &body}, body)
	if err != nil {
		return err
	}
	writeJSON(w, http.StatusCreated, out.Schedule)
	return nil
}

// cancelBody is what POST /v1/scheduled-transfers/{id}/cancel takes.
type cancelBody struct {
	Reason string `json:"reason,omitempty"`
}

func (s *Server) cancelSchedule(w http.ResponseWriter, r *http.Request) error {
	id, err := pathID(r)
	if err != nil {
		return err
	}
	var body cancelBody
	if err := decode(r, &body, true); err != nil {
		return err
	}
	out, err := s.do(w, r, ledger.Command{CancelSchedule: &ledger.ScheduleRef{ID: id, Reason: body.Reason}}, body)
	if err != nil {
		return err
	}
	writeJSON(w, http.StatusOK, out.Schedule)
	return nil
}

func (s *Server) getSchedule(w http.ResponseWriter, r *http.Request) error {
	id, err := pathID(r)
	if err != nil {
		return err
	}
	if err := s.requireSchedule(r, id); err != nil {
		return err
	}
	sc, err := s.l.ScheduledTransfer(id)
	if err != nil {
		return err
	}
	writeJSON(w, http.StatusOK, sc)
	return nil
}

// listSchedules pages through the scheduled transfers in the order they
// were made, optionally those in one state or posting to one account. A
// page resumes after next_after.
func (s *Server) listSchedules(w http.ResponseWriter, r *http.Request) error {
	q, err := parseListQuery(r, func(name string) bool { return name == "state" || name == "account" || name == "after" })
	if err != nil {
		return err
	}
	if q.cursor != "" {
		return badRequest("the scheduled transfer listing resumes from after, not a cursor")
	}
	after, err := queryUint(r, "after", 0, 1<<63)
	if err != nil {
		return err
	}
	var f ledger.ScheduleFilter
	if v, ok := q.filters["account"]; ok {
		if !ledger.ValidID(v) {
			return badRequest("%q is not a valid account id", v)
		}
		f.Account = v
	}
	if v, ok := q.filters["state"]; ok {
		f.State = ledger.ScheduleState(v)
	}
	if err := requireFilter(r, "account", f.Account); err != nil {
		return err
	}
	page, err := s.l.ScheduledTransfers(f, after, q.limit)
	if err != nil {
		return err
	}
	if p := caller(r); p != nil && !p.unscoped() {
		// The account is in scope, but a transfer may post to others too:
		// those are left out, as GET of one would hide it.
		kept := page.Scheduled[:0:0]
		for _, sc := range page.Scheduled {
			if scheduleInScope(p, sc) {
				kept = append(kept, sc)
			}
		}
		page.Scheduled = kept
	}
	writeJSON(w, http.StatusOK, map[string]any{"scheduled_transfers": page.Scheduled, "has_more": page.HasMore,
		"next_after": page.Next, "outstanding": page.Outstanding})
	return nil
}

// scheduleInScope reports whether every account a scheduled transfer names
// is in the caller's scope.
func scheduleInScope(p *principal, sc *ledger.ScheduledTransfer) bool {
	for _, a := range sc.Accounts() {
		if !p.allows(a) {
			return false
		}
	}
	return true
}

// requireSchedule refuses a scheduled transfer that names an account
// outside the caller's scope, as if it did not exist.
func (s *Server) requireSchedule(r *http.Request, id string) error {
	p := caller(r)
	if p == nil || p.unscoped() {
		return nil
	}
	sc, err := s.l.ScheduledTransfer(id)
	if err == nil && !scheduleInScope(p, sc) {
		return hidden("scheduled transfer", id)
	}
	return nil
}
