package ledgerd

import (
	"context"
	"iter"
	"net/http"
	"net/url"
)

// CreateTransfer moves money between accounts in one balanced entry, or
// reserves it when Pending is set.
func (c *Client) CreateTransfer(ctx context.Context, t TransferRequest, opts ...CallOption) (*Transfer, error) {
	return callWrite[Transfer](ctx, c, http.MethodPost, "/v1/transfers", t, true, opts)
}

type batchRequest struct {
	Transfers []TransferRequest `json:"transfers"`
}

type batchResult struct {
	Results []BatchItem `json:"results"`
}

// CreateTransferBatch creates transfers atomically: all of them or none.
// When one is refused the error is an *Error whose Item names it and whose
// Results give every transfer's status.
func (c *Client) CreateTransferBatch(ctx context.Context, ts []TransferRequest, opts ...CallOption) ([]BatchItem, error) {
	out, err := callWrite[batchResult](ctx, c, http.MethodPost, "/v1/transfers/batch", batchRequest{ts}, true, opts)
	if err != nil {
		return nil, err
	}
	return out.Results, nil
}

// ListTransfersParams filters a listing of transfers.
type ListTransfersParams struct {
	Account   string
	State     string
	Currency  string
	Reference string
	// Order is asc (oldest first, the default) or desc.
	Order    string
	Metadata map[string]string
	Limit    int
	// Cursor is the NextCursor of the previous page.
	Cursor string
}

func (p ListTransfersParams) values() url.Values {
	q := query{}
	q.str("account", p.Account)
	q.str("state", p.State)
	q.str("currency", p.Currency)
	q.str("reference", p.Reference)
	q.str("order", p.Order)
	q.metadata(p.Metadata)
	q.int("limit", p.Limit)
	q.str("cursor", p.Cursor)
	return q.values()
}

// ListTransfers returns a page of transfers.
func (c *Client) ListTransfers(ctx context.Context, p ListTransfersParams, opts ...CallOption) (*TransferPage, error) {
	return call[TransferPage](ctx, c, c.get("/v1/transfers", p.values(), opts))
}

// AllTransfers walks every page of a listing from p.Cursor, yielding each
// transfer; an error ends the walk.
func (c *Client) AllTransfers(ctx context.Context, p ListTransfersParams, opts ...CallOption) iter.Seq2[Transfer, error] {
	return func(yield func(Transfer, error) bool) {
		for {
			page, err := c.ListTransfers(ctx, p, opts...)
			if err != nil {
				yield(Transfer{}, err)
				return
			}
			for _, t := range page.Transfers {
				if !yield(t, nil) {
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

// GetTransfer reads a transfer.
func (c *Client) GetTransfer(ctx context.Context, id string, opts ...CallOption) (*Transfer, error) {
	return call[Transfer](ctx, c, c.get("/v1/transfers/"+esc(id), nil, opts))
}

// PostTransfer posts a pending transfer: all of it when amounts is nil,
// else the amounts given, releasing the rest.
func (c *Client) PostTransfer(ctx context.Context, id string, amounts *Amounts, opts ...CallOption) (*Transfer, error) {
	var body any = struct{}{}
	if amounts != nil {
		body = amounts
	}
	return callWrite[Transfer](ctx, c, http.MethodPost, "/v1/transfers/"+esc(id)+"/post", body, true, opts)
}

// VoidTransfer releases a pending transfer.
func (c *Client) VoidTransfer(ctx context.Context, id string, opts ...CallOption) (*Transfer, error) {
	return callWrite[Transfer](ctx, c, http.MethodPost, "/v1/transfers/"+esc(id)+"/void", struct{}{}, true, opts)
}

// IncreaseTransfer reserves more on a pending transfer.
func (c *Client) IncreaseTransfer(ctx context.Context, id string, amounts Amounts, opts ...CallOption) (*Transfer, error) {
	return callWrite[Transfer](ctx, c, http.MethodPost, "/v1/transfers/"+esc(id)+"/increase", amounts, true, opts)
}

type extendRequest struct {
	TimeoutSeconds int64 `json:"timeout_seconds"`
}

// ExtendTransfer moves a pending transfer's timeout to timeoutSeconds from
// now.
func (c *Client) ExtendTransfer(ctx context.Context, id string, timeoutSeconds int64, opts ...CallOption) (*Transfer, error) {
	return callWrite[Transfer](ctx, c, http.MethodPost, "/v1/transfers/"+esc(id)+"/extend", extendRequest{timeoutSeconds}, true, opts)
}

// ReverseTransfer sends posted amounts back in a new transfer: all of it
// when rev is nil.
func (c *Client) ReverseTransfer(ctx context.Context, id string, rev *ReverseRequest, opts ...CallOption) (*Transfer, error) {
	var body any = struct{}{}
	if rev != nil {
		body = rev
	}
	return callWrite[Transfer](ctx, c, http.MethodPost, "/v1/transfers/"+esc(id)+"/reverse", body, true, opts)
}
