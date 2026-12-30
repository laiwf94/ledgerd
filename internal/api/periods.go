package api

import (
	"net/http"
	"time"

	"github.com/laiwf94/ledgerd/internal/ledger"
)

// closePeriod closes every value date through the day the body gives. It
// is an admin command for the whole ledger, so a scoped key can't send it.
func (s *Server) closePeriod(w http.ResponseWriter, r *http.Request) error {
	var body ledger.ClosePeriodSpec
	if err := decode(r, &body, false); err != nil {
		return err
	}
	out, err := s.do(w, r, ledger.Command{ClosePeriod: &body}, body)
	if err != nil {
		return err
	}
	writeJSON(w, http.StatusOK, out.Period)
	return nil
}

// listPeriods returns the closes and the first day of the open period.
func (s *Server) listPeriods(w http.ResponseWriter, r *http.Request) error {
	writeJSON(w, http.StatusOK, s.l.Periods())
	return nil
}

// queryInstant reads an optional RFC 3339 time, or a date for its first
// instant (UTC).
func queryInstant(r *http.Request, name string) (time.Time, error) {
	v := r.URL.Query().Get(name)
	if v == "" {
		return time.Time{}, nil
	}
	t, err := parsePeriodEnd(name, v)
	if err == nil && (t.Year() < 1970 || t.Year() > 9999) {
		return time.Time{}, badRequest("%s must be between 1970 and 9999", name)
	}
	return t, err
}

// balanceQuery reads the bi-temporal parameters of an account read:
// as_of_seq or recorded_at for what the ledger held, and effective_at for
// the entries effective by then.
func balanceQuery(r *http.Request) (ledger.BalanceQuery, error) {
	var q ledger.BalanceQuery
	var err error
	if q.AsOfSeq, err = queryUint(r, "as_of_seq", 0, 1<<63); err != nil {
		return q, err
	}
	if q.RecordedAt, err = queryInstant(r, "recorded_at"); err != nil {
		return q, err
	}
	if q.EffectiveAt, err = queryInstant(r, "effective_at"); err != nil {
		return q, err
	}
	if q.AsOfSeq != 0 && !q.RecordedAt.IsZero() {
		return q, badRequest("give as_of_seq or recorded_at, not both")
	}
	return q, nil
}
