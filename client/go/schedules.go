package ledgerd

import (
	"context"
	"net/http"
	"time"
)

// ScheduleRequest schedules Transfer to be created at ExecuteAt, which must
// be in the future and at most ten years away.
type ScheduleRequest struct {
	ExecuteAt time.Time       `json:"execute_at"`
	Transfer  TransferRequest `json:"transfer"`
}

// Scheduled transfer states.
const (
	ScheduleWaiting   = "scheduled"
	ScheduleExecuted  = "executed"
	ScheduleFailed    = "failed"
	ScheduleCancelled = "cancelled"
)

// RunError is why a scheduled transfer's run was refused.
type RunError struct {
	Code    string `json:"code"`
	Message string `json:"message"`
}

// ScheduledTransfer is a transfer scheduled for later and what became of
// it. ID is also the ID of the transfer it creates, once it runs; Seq is
// the entry that created it. A failed one has Error.
type ScheduledTransfer struct {
	ID           string          `json:"id"`
	Number       uint64          `json:"number"`
	State        string          `json:"state"`
	ExecuteAt    time.Time       `json:"execute_at"`
	Transfer     TransferRequest `json:"transfer"`
	CreatedAt    time.Time       `json:"created_at"`
	RanAt        *time.Time      `json:"ran_at,omitempty"`
	Seq          uint64          `json:"seq,omitempty"`
	Error        *RunError       `json:"error,omitempty"`
	CancelledAt  *time.Time      `json:"cancelled_at,omitempty"`
	CancelReason string          `json:"cancel_reason,omitempty"`
}

// ScheduledTransferPage is a page of scheduled transfers. Outstanding is
// how many are waiting to run in the whole ledger.
type ScheduledTransferPage struct {
	ScheduledTransfers []ScheduledTransfer `json:"scheduled_transfers"`
	HasMore            bool                `json:"has_more"`
	NextAfter          uint64              `json:"next_after"`
	Outstanding        int                 `json:"outstanding"`
}

// ListScheduledTransfersParams filters scheduled transfers.
type ListScheduledTransfersParams struct {
	State   string
	Account string
	// After is the NextAfter of the previous page.
	After uint64
	Limit int
}

// ScheduleTransfer stores a transfer to be created at its time.
func (c *Client) ScheduleTransfer(ctx context.Context, s ScheduleRequest, opts ...CallOption) (*ScheduledTransfer, error) {
	return callWrite[ScheduledTransfer](ctx, c, http.MethodPost, "/v1/scheduled-transfers", s, true, opts)
}

// GetScheduledTransfer reads a scheduled transfer.
func (c *Client) GetScheduledTransfer(ctx context.Context, id string, opts ...CallOption) (*ScheduledTransfer, error) {
	return call[ScheduledTransfer](ctx, c, c.get("/v1/scheduled-transfers/"+esc(id), nil, opts))
}

// ListScheduledTransfers returns a page of scheduled transfers in the
// order they were made.
func (c *Client) ListScheduledTransfers(ctx context.Context, p ListScheduledTransfersParams, opts ...CallOption) (*ScheduledTransferPage, error) {
	q := query{}
	q.str("state", p.State)
	q.str("account", p.Account)
	q.uint("after", p.After)
	q.int("limit", p.Limit)
	return call[ScheduledTransferPage](ctx, c, c.get("/v1/scheduled-transfers", q.values(), opts))
}

// CancelScheduledTransfer takes back a scheduled transfer that has not run.
func (c *Client) CancelScheduledTransfer(ctx context.Context, id, reason string, opts ...CallOption) (*ScheduledTransfer, error) {
	var body any
	if reason != "" {
		body = struct {
			Reason string `json:"reason"`
		}{reason}
	}
	return callWrite[ScheduledTransfer](ctx, c, http.MethodPost, "/v1/scheduled-transfers/"+esc(id)+"/cancel", body, true, opts)
}
