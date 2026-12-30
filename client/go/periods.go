package ledgerd

import (
	"context"
	"net/http"
)

// ClosePeriod closes every value date through a day that has ended. It
// needs a key with the admin permission over the whole ledger.
func (c *Client) ClosePeriod(ctx context.Context, p ClosePeriodRequest, opts ...CallOption) (*Period, error) {
	return callWrite[Period](ctx, c, http.MethodPost, "/v1/periods/close", p, true, opts)
}

// Periods returns every close and the first value date of the open
// period.
func (c *Client) Periods(ctx context.Context, opts ...CallOption) (*PeriodList, error) {
	return call[PeriodList](ctx, c, c.get("/v1/periods", nil, opts))
}
