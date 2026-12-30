package ledgerd

import (
	"context"
	"iter"
	"net/http"
	"net/url"
	"strconv"
	"time"
)

// Health calls GET /healthz.
func (c *Client) Health(ctx context.Context, opts ...CallOption) (*Health, error) {
	r := &request{method: http.MethodGet, path: "/healthz", opts: opts}
	return call[Health](ctx, c, r)
}

// Ready calls GET /readyz. A server that is not ready answers an *Error
// with status 503; a fenced leader's says its role, head, seq, epoch and
// fenced_at.
func (c *Client) Ready(ctx context.Context, opts ...CallOption) (*Ready, error) {
	r := &request{method: http.MethodGet, path: "/readyz", opts: opts}
	return call[Ready](ctx, c, r)
}

// Metrics returns the server's metrics in the Prometheus text format, or
// in OpenMetrics (which carries exemplars) when openMetrics is set.
func (c *Client) Metrics(ctx context.Context, openMetrics bool, opts ...CallOption) ([]byte, error) {
	r := c.get("/metrics", nil, opts)
	r.accept = "text/plain"
	if openMetrics {
		r.accept = "application/openmetrics-text; version=1.0.0"
	}
	return c.bytes(ctx, r)
}

// CreateAccount opens an account.
func (c *Client) CreateAccount(ctx context.Context, a AccountRequest, opts ...CallOption) (*Account, error) {
	return callWrite[Account](ctx, c, http.MethodPost, "/v1/accounts", a, true, opts)
}

// ListAccountsParams filters a listing of accounts.
type ListAccountsParams struct {
	Currency string
	Prefix   string
	// Type, Parent and Code select by place in the chart of accounts.
	Type     AccountType
	Parent   string
	Code     string
	Metadata map[string]string
	Limit    int
	// Cursor is the NextCursor of the previous page.
	Cursor string
}

func (p ListAccountsParams) values() url.Values {
	q := query{}
	q.str("currency", p.Currency)
	q.str("prefix", p.Prefix)
	q.str("type", string(p.Type))
	q.str("parent", p.Parent)
	q.str("code", p.Code)
	q.metadata(p.Metadata)
	q.int("limit", p.Limit)
	q.str("cursor", p.Cursor)
	return q.values()
}

// ListAccounts returns a page of accounts in ID order.
func (c *Client) ListAccounts(ctx context.Context, p ListAccountsParams, opts ...CallOption) (*AccountPage, error) {
	return call[AccountPage](ctx, c, c.get("/v1/accounts", p.values(), opts))
}

// AllAccounts walks every page of a listing from p.Cursor, yielding each
// account; an error ends the walk.
func (c *Client) AllAccounts(ctx context.Context, p ListAccountsParams, opts ...CallOption) iter.Seq2[Account, error] {
	return func(yield func(Account, error) bool) {
		for {
			page, err := c.ListAccounts(ctx, p, opts...)
			if err != nil {
				yield(Account{}, err)
				return
			}
			for _, a := range page.Accounts {
				if !yield(a, nil) {
					return
				}
			}
			if !page.HasMore || page.NextCursor == "" {
				return
			}
			p.Cursor = page.NextCursor
		}
	}
}

// GetAccount reads an account as it is now.
func (c *Client) GetAccount(ctx context.Context, id string, opts ...CallOption) (*Account, error) {
	return call[Account](ctx, c, c.get("/v1/accounts/"+esc(id), nil, opts))
}

// GetAccountAsOf reads an account as of a journal entry.
func (c *Client) GetAccountAsOf(ctx context.Context, id string, asOfSeq uint64, opts ...CallOption) (*Account, error) {
	q := url.Values{"as_of_seq": {strconv.FormatUint(asOfSeq, 10)}}
	return call[Account](ctx, c, c.get("/v1/accounts/"+esc(id), q, opts))
}

// BalanceQuery selects a bi-temporal read. The recorded axis is what the
// ledger held: as of AsOfSeq, or at RecordedAt (not both; neither is now).
// EffectiveAt, when set, counts only the entries effective by then.
type BalanceQuery struct {
	AsOfSeq     uint64
	RecordedAt  time.Time
	EffectiveAt time.Time
}

// GetAccountAt reads an account as recorded at a journal position or a
// time, and as effective at a time.
func (c *Client) GetAccountAt(ctx context.Context, id string, bq BalanceQuery, opts ...CallOption) (*Account, error) {
	q := url.Values{}
	if bq.AsOfSeq != 0 {
		q.Set("as_of_seq", strconv.FormatUint(bq.AsOfSeq, 10))
	}
	if !bq.RecordedAt.IsZero() {
		q.Set("recorded_at", bq.RecordedAt.UTC().Format(time.RFC3339Nano))
	}
	if !bq.EffectiveAt.IsZero() {
		q.Set("effective_at", bq.EffectiveAt.UTC().Format(time.RFC3339Nano))
	}
	return call[Account](ctx, c, c.get("/v1/accounts/"+esc(id), q, opts))
}

// StatementParams picks a page of a statement.
type StatementParams struct {
	// AfterSeq is the NextAfterSeq of the previous page.
	AfterSeq uint64
	Limit    int
}

// Statement returns a page of an account's journal lines with the balance
// after each, oldest first.
func (c *Client) Statement(ctx context.Context, id string, p StatementParams, opts ...CallOption) (*Statement, error) {
	q := query{}
	q.uint("after_seq", p.AfterSeq)
	q.int("limit", p.Limit)
	return call[Statement](ctx, c, c.get("/v1/accounts/"+esc(id)+"/statement", q.values(), opts))
}

type statusRequest struct {
	Reason string `json:"reason,omitempty"`
}

// FreezeAccount stops money moving through an account.
func (c *Client) FreezeAccount(ctx context.Context, id, reason string, opts ...CallOption) (*Account, error) {
	return callWrite[Account](ctx, c, http.MethodPost, "/v1/accounts/"+esc(id)+"/freeze", statusRequest{reason}, true, opts)
}

// UnfreezeAccount lets money move through a frozen account again.
func (c *Client) UnfreezeAccount(ctx context.Context, id, reason string, opts ...CallOption) (*Account, error) {
	return callWrite[Account](ctx, c, http.MethodPost, "/v1/accounts/"+esc(id)+"/unfreeze", statusRequest{reason}, true, opts)
}

// CloseAccount closes an account for good; it needs a zero balance and no
// open holds.
func (c *Client) CloseAccount(ctx context.Context, id, reason string, opts ...CallOption) (*Account, error) {
	return callWrite[Account](ctx, c, http.MethodPost, "/v1/accounts/"+esc(id)+"/close", statusRequest{reason}, true, opts)
}

// SetLimit sets or removes an account's overdraft or credit limit.
func (c *Client) SetLimit(ctx context.Context, id string, l LimitRequest, opts ...CallOption) (*Account, error) {
	return callWrite[Account](ctx, c, http.MethodPost, "/v1/accounts/"+esc(id)+"/limits", l, true, opts)
}

// Limits returns an account's limits and every change to them.
func (c *Client) Limits(ctx context.Context, id string, opts ...CallOption) (*LimitHistory, error) {
	return call[LimitHistory](ctx, c, c.get("/v1/accounts/"+esc(id)+"/limits", nil, opts))
}
