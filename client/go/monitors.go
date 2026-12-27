package ledgerd

import (
	"context"
	"net/http"
)

// CreateMonitor adds a balance monitor, which raises an alert each time its
// condition becomes true (triggered) or false (cleared).
func (c *Client) CreateMonitor(ctx context.Context, m MonitorRequest, opts ...CallOption) (*Monitor, error) {
	return callWrite[Monitor](ctx, c, http.MethodPost, "/v1/balance-monitors", m, true, opts)
}

// ListMonitors returns every balance monitor, or the account's when account
// is not empty.
func (c *Client) ListMonitors(ctx context.Context, account string, opts ...CallOption) (*MonitorList, error) {
	q := query{}
	q.str("account", account)
	return call[MonitorList](ctx, c, c.get("/v1/balance-monitors", q.values(), opts))
}

// GetMonitor reads a balance monitor.
func (c *Client) GetMonitor(ctx context.Context, id string, opts ...CallOption) (*Monitor, error) {
	return call[Monitor](ctx, c, c.get("/v1/balance-monitors/"+esc(id), nil, opts))
}

// DeleteMonitor removes a balance monitor.
func (c *Client) DeleteMonitor(ctx context.Context, id string, opts ...CallOption) (*Deleted, error) {
	return callWrite[Deleted](ctx, c, http.MethodDelete, "/v1/balance-monitors/"+esc(id), nil, true, opts)
}

// ListAlertsParams filters balance alerts.
type ListAlertsParams struct {
	// AfterSeq is the NextAfterSeq of the previous page.
	AfterSeq uint64
	Monitor  string
	Account  string
	Limit    int
}

// ListAlerts returns a page of balance alerts.
func (c *Client) ListAlerts(ctx context.Context, p ListAlertsParams, opts ...CallOption) (*AlertPage, error) {
	q := query{}
	q.uint("after_seq", p.AfterSeq)
	q.str("monitor", p.Monitor)
	q.str("account", p.Account)
	q.int("limit", p.Limit)
	return call[AlertPage](ctx, c, c.get("/v1/balance-alerts", q.values(), opts))
}
