package api

import (
	"net/http"
	"net/url"

	"github.com/laiwf94/ledgerd/internal/ledger"
)

// The reports: the trial balance, the balance sheet and the income
// statement, each a fold of the journal by value date over the whole
// ledger or one branch of the chart of accounts (see ledger/reports.go).
// They read every account, so a scoped key can't ask for one.

// reportParams are the query parameters a report takes. The balance sheet
// takes no from: it counts every entry dated through to.
var reportParams = map[string]bool{"from": true, "to": true, "branch": true, "currency": true, "as_of_seq": true, "include_zero": true}

// reportQuery reads a report's query parameters, refusing any other.
func reportQuery(r *http.Request, sheet bool) (ledger.ReportQuery, error) {
	var q ledger.ReportQuery
	vals, err := url.ParseQuery(r.URL.RawQuery)
	if err != nil {
		return q, badRequest("invalid query string: %v", err)
	}
	for name, vs := range vals {
		if name == minSeqKey {
			continue
		}
		if !reportParams[name] || (sheet && name == "from") {
			return q, badRequest("unknown query parameter %q", name)
		}
		if len(vs) != 1 {
			return q, badRequest("%s may be given only once", name)
		}
		if len(vs[0]) > maxQueryValueBytes {
			return q, badRequest("%s is longer than %d bytes", name, maxQueryValueBytes)
		}
	}
	q.From, q.To, q.Branch, q.Currency = vals.Get("from"), vals.Get("to"), vals.Get("branch"), vals.Get("currency")
	for name, v := range map[string]string{"from": q.From, "to": q.To} {
		if vals.Has(name) && v == "" {
			return q, badRequest("%s must be a date (YYYY-MM-DD)", name)
		}
	}
	if vals.Has("branch") && !ledger.ValidID(q.Branch) {
		return q, badRequest("%q is not a valid account id", q.Branch)
	}
	if vals.Has("currency") && q.Currency == "" {
		return q, badRequest("currency must be an ISO 4217 code")
	}
	if q.AsOfSeq, err = queryUint(r, "as_of_seq", 0, 1<<63); err != nil {
		return q, err
	}
	switch v := vals.Get("include_zero"); v {
	case "", "false":
	case "true":
		q.IncludeZero = true
	default:
		return q, badRequest("include_zero must be true or false")
	}
	return q, nil
}

// trialBalance answers GET /v1/reports/trial-balance.
func (s *Server) trialBalance(w http.ResponseWriter, r *http.Request) error {
	q, err := reportQuery(r, false)
	if err != nil {
		return err
	}
	tb, err := s.l.TrialBalance(q)
	if err != nil {
		return err
	}
	writeJSON(w, http.StatusOK, tb)
	return nil
}

// balanceSheet answers GET /v1/reports/balance-sheet.
func (s *Server) balanceSheet(w http.ResponseWriter, r *http.Request) error {
	q, err := reportQuery(r, true)
	if err != nil {
		return err
	}
	bs, err := s.l.BalanceSheet(q)
	if err != nil {
		return err
	}
	writeJSON(w, http.StatusOK, bs)
	return nil
}

// incomeStatement answers GET /v1/reports/income-statement.
func (s *Server) incomeStatement(w http.ResponseWriter, r *http.Request) error {
	q, err := reportQuery(r, false)
	if err != nil {
		return err
	}
	is, err := s.l.IncomeStatement(q)
	if err != nil {
		return err
	}
	writeJSON(w, http.StatusOK, is)
	return nil
}
