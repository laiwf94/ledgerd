package ledgerd

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"strconv"
)

// ReconcileParams describes a bank statement to reconcile.
type ReconcileParams struct {
	// ContentType is text/csv (the default) for a CSV statement with the
	// header external_id,date,amount,currency,reference, or
	// application/xml for a camt.053 document.
	ContentType string
	// Save keeps the run for review, under ID (generated when empty).
	Save bool
	ID   string
	// WindowDays is how many days apart a line and a movement may be and
	// still match; nil for the server's default (3).
	WindowDays *int
	// From and To bound the period (YYYY-MM-DD); by default the
	// statement's first and last lines' dates.
	From, To string
	// Tolerance (a decimal amount, 0.50) or TolerancePct (a percentage of
	// the line, up to 10) allows near matches.
	Tolerance, TolerancePct string
	// StatementAccount picks a statement of a camt.053 file by account.
	StatementAccount string
}

// Reconcile matches a bank statement against an account's posted
// movements, answered 201 when the run is saved. The statement is read whole before it is sent, so retries can
// send it again.
func (c *Client) Reconcile(ctx context.Context, account string, statement io.Reader, p ReconcileParams, opts ...CallOption) (*ReconcileReport, error) {
	body, err := io.ReadAll(statement)
	if err != nil {
		return nil, fmt.Errorf("ledgerd: reading the statement: %w", err)
	}
	q := query{}
	if p.Save {
		q.str("save", "true")
	}
	q.str("id", p.ID)
	if p.WindowDays != nil {
		q["window_days"] = []string{strconv.Itoa(*p.WindowDays)}
	}
	q.str("from", p.From)
	q.str("to", p.To)
	q.str("tolerance", p.Tolerance)
	q.str("tolerance_pct", p.TolerancePct)
	q.str("statement_account", p.StatementAccount)
	ct := p.ContentType
	if ct == "" {
		ct = "text/csv"
	}
	// An unsaved run only reads; a saved one is kept with the call's
	// idempotency key, so a retry gets the run first saved back.
	r := &request{method: http.MethodPost, path: "/v1/accounts/" + esc(account) + "/reconcile",
		query: q.values(), body: body, contentType: ct, keyed: true, opts: opts}
	return call[ReconcileReport](ctx, c, r)
}

// ListReconciliationsParams filters saved runs.
type ListReconciliationsParams struct {
	Account string
	// After is the NextAfter of the previous page.
	After uint64
	Limit int
}

// ListReconciliations returns a page of saved runs, without their matches
// and breaks.
func (c *Client) ListReconciliations(ctx context.Context, p ListReconciliationsParams, opts ...CallOption) (*ReconciliationPage, error) {
	q := query{}
	q.str("account", p.Account)
	q.uint("after", p.After)
	q.int("limit", p.Limit)
	return call[ReconciliationPage](ctx, c, c.get("/v1/reconciliations", q.values(), opts))
}

// GetReconciliation reads a saved run with its matches and breaks.
func (c *Client) GetReconciliation(ctx context.Context, id string, opts ...CallOption) (*Reconciliation, error) {
	return call[Reconciliation](ctx, c, c.get("/v1/reconciliations/"+esc(id), nil, opts))
}

// BreakAging puts the saved runs' open breaks in age buckets as of asOf
// (YYYY-MM-DD; today in UTC when empty), for one account or all.
func (c *Client) BreakAging(ctx context.Context, account, asOf string, opts ...CallOption) (*AgingReport, error) {
	q := query{}
	q.str("account", account)
	q.str("as_of", asOf)
	return call[AgingReport](ctx, c, c.get("/v1/reconciliations/breaks/aging", q.values(), opts))
}

// ConfirmMatches confirms matches of a saved run.
func (c *Client) ConfirmMatches(ctx context.Context, id string, rv ReviewRequest, opts ...CallOption) (*ReviewResult, error) {
	return callWrite[ReviewResult](ctx, c, http.MethodPost, "/v1/reconciliations/"+esc(id)+"/confirm", rv, true, opts)
}

// ReopenMatches undoes matches of a saved run; their lines and movements
// become breaks again.
func (c *Client) ReopenMatches(ctx context.Context, id string, rv ReviewRequest, opts ...CallOption) (*ReviewResult, error) {
	return callWrite[ReviewResult](ctx, c, http.MethodPost, "/v1/reconciliations/"+esc(id)+"/reopen", rv, true, opts)
}
