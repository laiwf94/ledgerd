package ledgerd

import (
	"errors"
	"fmt"
	"time"
)

// The error codes of the API (ErrorCode in api/openapi.yaml).
const (
	CodeInvalidArgument      = "invalid_argument"
	CodeNotFound             = "not_found"
	CodeAlreadyExists        = "already_exists"
	CodeCurrencyMismatch     = "currency_mismatch"
	CodeLimitExceeded        = "limit_exceeded"
	CodeOverflow             = "overflow"
	CodeInvalidState         = "invalid_state"
	CodeTransferExpired      = "transfer_expired"
	CodeFailedPrecondition   = "failed_precondition"
	CodeIdempotencyKeyReused = "idempotency_key_reused"
	CodeIdempotencyInProg    = "idempotency_in_progress"
	CodeUnavailable          = "unavailable"
	CodeAccountFrozen        = "account_frozen"
	CodeAccountClosed        = "account_closed"
	CodePeriodClosed         = "period_closed"
	CodeResourceExhausted    = "resource_exhausted"
	CodeReadOnly             = "read_only"
	CodeFenced               = "fenced"
	CodeUnauthenticated      = "unauthenticated"
	CodeKeyExpired           = "key_expired"
	CodePermissionDenied     = "permission_denied"
	CodeRateLimited          = "rate_limited"
	CodeLagging              = "lagging"
	CodeDeadlineExceeded     = "deadline_exceeded"
	CodeCanceled             = "canceled"
	CodeInternal             = "internal"
	CodeBackupsDisabled      = "backups_disabled"
	CodeBackupInProgress     = "backup_in_progress"
	CodeBackupTargetFailed   = "backup_target_failed"
	CodeNoKeyFile            = "no_key_file"
	CodeInvalidKeyFile       = "invalid_key_file"
	CodeOutOfRange           = "out_of_range"
	CodeSegmentDropped       = "segment_dropped"
)

// Error is an answer from the server other than success. Code is the
// stable code of the API's error body; it is empty when the body was not
// one (a proxy's 502, say), and Message then holds the start of the body.
type Error struct {
	Status    int    `json:"-"`
	Code      string `json:"code"`
	Message   string `json:"message"`
	RequestID string `json:"request_id"`
	// Item is the index of the refused transfer of a batch.
	Item *int `json:"item,omitempty"`
	// Seq, MinSeq and LagRecords come with lagging: the position the
	// server reached, the one asked for and the difference. A fenced
	// leader sends Seq, Head, Epoch and FencedAt.
	Seq        uint64 `json:"seq,omitempty"`
	MinSeq     uint64 `json:"min_seq,omitempty"`
	LagRecords uint64 `json:"lag_records,omitempty"`
	Role       string `json:"role,omitempty"`
	Head       uint64 `json:"head,omitempty"`
	Epoch      uint64 `json:"epoch,omitempty"`
	FencedAt   uint64 `json:"fenced_at,omitempty"`
	// RetryAfter is the server's Retry-After, zero when it sent none.
	RetryAfter time.Duration `json:"-"`
	// Results is the result of every transfer of a refused batch.
	Results []BatchItem `json:"-"`
	// Replayed is true when the answer is an error stored with the
	// request's idempotency key: the request ran once and failed.
	Replayed bool `json:"-"`
}

func (e *Error) Error() string {
	if e.Code == "" {
		return fmt.Sprintf("ledgerd: HTTP %d: %s", e.Status, e.Message)
	}
	return fmt.Sprintf("ledgerd: %s (HTTP %d): %s", e.Code, e.Status, e.Message)
}

// ErrorCode returns the API error code of err, or "" when err is not an
// answer from the server.
func ErrorCode(err error) string {
	var e *Error
	if errors.As(err, &e) {
		return e.Code
	}
	return ""
}

// IsCode reports whether err is an answer from the server with code.
func IsCode(err error, code string) bool { return ErrorCode(err) == code }
