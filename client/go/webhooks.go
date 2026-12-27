package ledgerd

import (
	"context"
	"net/http"
)

// CreateWebhook starts delivering the journal to a URL in signed batches.
// The answer shows the secret, generated when not given.
func (c *Client) CreateWebhook(ctx context.Context, w WebhookRequest, opts ...CallOption) (*Webhook, error) {
	return callWrite[Webhook](ctx, c, http.MethodPost, "/v1/webhooks", w, true, opts)
}

// ListWebhooks returns every webhook endpoint, without secrets.
func (c *Client) ListWebhooks(ctx context.Context, opts ...CallOption) (*WebhookList, error) {
	return call[WebhookList](ctx, c, c.get("/v1/webhooks", nil, opts))
}

// GetWebhook reads a webhook endpoint with its secret and dead letters.
func (c *Client) GetWebhook(ctx context.Context, id string, opts ...CallOption) (*Webhook, error) {
	return call[Webhook](ctx, c, c.get("/v1/webhooks/"+esc(id), nil, opts))
}

// DeleteWebhook removes a webhook endpoint.
func (c *Client) DeleteWebhook(ctx context.Context, id string, opts ...CallOption) (*Deleted, error) {
	return callWrite[Deleted](ctx, c, http.MethodDelete, "/v1/webhooks/"+esc(id), nil, true, opts)
}

// ReplayWebhook moves an endpoint's delivery back to AfterSeq, or retries
// dead letters.
func (c *Client) ReplayWebhook(ctx context.Context, id string, rp ReplayRequest, opts ...CallOption) (*Webhook, error) {
	return callWrite[Webhook](ctx, c, http.MethodPost, "/v1/webhooks/"+esc(id)+"/replay", rp, true, opts)
}
