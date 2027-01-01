package ledger

import (
	"encoding/json"
	"fmt"
	"time"
	"unicode/utf8"

	"github.com/laiwf94/ledgerd/internal/money"
	"github.com/laiwf94/ledgerd/internal/wal"
)

// Limits on what one command may contain.
const (
	MaxPostings        = 64
	MaxPreconditions   = 64
	MaxMetadataKeys    = 20
	MaxMetadataKey     = 40
	MaxMetadataValue   = 500
	MaxReference       = 128
	MaxReason          = 500
	MaxIDLength        = 64
	MaxIdempotencyKey  = 255
	MaxScope           = 64
	MaxFXSource        = 64
	DefaultTimeout     = 24 * time.Hour
	MaxTimeout         = 30 * 24 * time.Hour
	defaultTimeoutSecs = int64(DefaultTimeout / time.Second)
	maxTimeoutSecs     = int64(MaxTimeout / time.Second)

	// MaxBatchTransfers is how many transfers one atomic batch may hold,
	// the number of events TigerBeetle accepts in one request.
	MaxBatchTransfers = 8190
	// batchRecordSlack is what a batch's log record adds around the
	// command itself: type, time, sequence, an escaped idempotency key and
	// scope, and the request hash. The generated IDs are counted apart.
	batchRecordSlack = 4096
	// MaxBatchBytes is the most a batch command may take in its log record,
	// generated IDs and record fields included.
	MaxBatchBytes = wal.MaxRecord
)

// AccountSpec opens an account. NormalBalance may be left out when Type, or
// the type of the parent, implies it (see chart.go).
type AccountSpec struct {
	ID            string    `json:"id"`
	Currency      string    `json:"currency"`
	NormalBalance Direction `json:"normal_balance,omitempty"`
	NonNegative   bool      `json:"non_negative,omitempty"`
	NonPositive   bool      `json:"non_positive,omitempty"`
	// Exchange opens a currency exchange account; see Account.Exchange.
	Exchange bool `json:"exchange,omitempty"`
	// Type, Code and Parent place the account in the chart of accounts.
	Type     AccountType       `json:"type,omitempty"`
	Code     string            `json:"code,omitempty"`
	Parent   string            `json:"parent,omitempty"`
	Metadata map[string]string `json:"metadata,omitempty"`
}

// PostingSpec is one requested leg of a transfer.
type PostingSpec struct {
	Account   string    `json:"account"`
	Direction Direction `json:"direction"`
	Amount    int64     `json:"amount"`
	// Currency is the posting's currency when it is not the transfer's,
	// which makes a multi-currency transfer.
	Currency string `json:"currency,omitempty"`
}

// FXSpec is the exchange rate of a multi-currency transfer: Rate major units
// of the transfer's other currency for one of its own currency, as a plain
// decimal, where the rate came from and when it was quoted.
type FXSpec struct {
	Rate     string    `json:"rate"`
	Source   string    `json:"source"`
	QuotedAt time.Time `json:"quoted_at"`
}

// Precondition makes a transfer conditional on an account's current state,
// for optimistic concurrency: read the account, decide, and transfer only if
// nothing changed in between.
type Precondition struct {
	Account       string  `json:"account"`
	Version       *uint64 `json:"version,omitempty"`
	PostedBalance *int64  `json:"posted_balance,omitempty"`
}

// TransferSpec creates a transfer: a balanced journal entry. Its postings are
// in Currency unless they say otherwise. A multi-currency transfer has
// postings in exactly two currencies, balances in each, and gives the rate
// it converts at in FX; see createTransfer for how the rate is checked.
type TransferSpec struct {
	Currency string        `json:"currency"`
	Postings []PostingSpec `json:"postings"`
	FX       *FXSpec       `json:"fx,omitempty"`
	// Pending makes a two-phase transfer: the amounts are reserved until the
	// transfer is posted or voided, or until TimeoutSeconds pass.
	Pending        bool              `json:"pending,omitempty"`
	TimeoutSeconds int64             `json:"timeout_seconds,omitempty"`
	Reference      string            `json:"reference,omitempty"`
	Metadata       map[string]string `json:"metadata,omitempty"`
	Preconditions  []Precondition    `json:"preconditions,omitempty"`
	// BalanceDebit and BalanceCredit make a balancing transfer: the posted
	// or reserved amount is the lesser of the amount asked for and what the
	// debit (or credit) account can take without crossing its limits, a
	// limit that is not set counting as zero. Only two-posting transfers can
	// balance; the transfer's Balancing says how much moved.
	BalanceDebit  bool `json:"balance_debit,omitempty"`
	BalanceCredit bool `json:"balance_credit,omitempty"`
	// DateSpec dates a single-phase transfer: when it is effective and the
	// value date that puts it in an accounting period (see period.go).
	DateSpec
}

// PartialAmount names how much of one posting to post or reverse.
type PartialAmount struct {
	Account string `json:"account"`
	Amount  int64  `json:"amount"`
}

// Amounts selects how much of a transfer to post or reverse. Empty means all
// of it. Amount is a shorthand for two-posting transfers; Postings works for
// any transfer and must balance.
type Amounts struct {
	Amount   int64           `json:"amount,omitempty"`
	Postings []PartialAmount `json:"postings,omitempty"`
}

// PostSpec posts a pending transfer, fully or partially. Whatever is not
// posted is released.
type PostSpec struct {
	TransferID string `json:"transfer_id"`
	Amounts
}

// VoidSpec releases a pending transfer's reservation.
type VoidSpec struct {
	TransferID string `json:"transfer_id"`
}

// IncreaseSpec adds to a pending transfer's reservation, as when a hotel
// raises a card hold. Amounts says how much more each posting reserves: Amount
// for a two-posting transfer, or Postings, which must balance. It may not be
// empty. The new amounts are checked against the accounts' limits like a new
// reservation, and the transfer keeps its timeout.
type IncreaseSpec struct {
	TransferID string `json:"transfer_id"`
	Amounts
}

// ExtendSpec moves a pending transfer's timeout to TimeoutSeconds from now,
// which must be later than the timeout it has. Timeouts only move later; void
// the transfer to release it early.
type ExtendSpec struct {
	TransferID     string `json:"transfer_id"`
	TimeoutSeconds int64  `json:"timeout_seconds"`
}

// ReverseSpec sends back some or all of a posted transfer as a new transfer
// linked to it. History is never edited; corrections are new entries.
type ReverseSpec struct {
	TransferID string `json:"transfer_id"`
	Amounts
	Reference string            `json:"reference,omitempty"`
	Metadata  map[string]string `json:"metadata,omitempty"`
	// DateSpec dates the reversal, as for a transfer.
	DateSpec
}

// StatusSpec freezes, unfreezes or closes an account. Reason is free text
// kept with the change, such as why an operator froze the account.
type StatusSpec struct {
	AccountID string `json:"account_id"`
	Reason    string `json:"reason,omitempty"`
}

// LimitSpec sets one of an account's balance limits. Amount is the new limit
// in minor units; Unlimited removes the limit instead. Exactly one of them
// must be given, so a forgotten field never removes a limit by accident.
type LimitSpec struct {
	AccountID string    `json:"account_id"`
	Kind      LimitKind `json:"kind"`
	Amount    *int64    `json:"amount,omitempty"`
	Unlimited bool      `json:"unlimited,omitempty"`
	Reason    string    `json:"reason,omitempty"`
}

// BatchSpec creates linked transfers that commit together or not at all. The
// transfers run in order, each seeing the effects of the ones before it, and
// the whole batch is one log record. If any transfer is refused, none of
// them happens and the error names the one that failed.
type BatchSpec struct {
	Transfers []TransferSpec `json:"transfers"`
}

// Command is one state change. Exactly one field is set.
type Command struct {
	CreateAccount   *AccountSpec  `json:"create_account,omitempty"`
	CreateTransfer  *TransferSpec `json:"create_transfer,omitempty"`
	Post            *PostSpec     `json:"post,omitempty"`
	Void            *VoidSpec     `json:"void,omitempty"`
	IncreasePending *IncreaseSpec `json:"increase_pending,omitempty"`
	ExtendPending   *ExtendSpec   `json:"extend_pending,omitempty"`
	Reverse         *ReverseSpec  `json:"reverse,omitempty"`
	FreezeAccount   *StatusSpec   `json:"freeze_account,omitempty"`
	UnfreezeAccount *StatusSpec   `json:"unfreeze_account,omitempty"`
	CloseAccount    *StatusSpec   `json:"close_account,omitempty"`
	SetLimit        *LimitSpec    `json:"set_limit,omitempty"`
	CreateBatch     *BatchSpec    `json:"create_batch,omitempty"`

	CreateWebhook   *WebhookSpec         `json:"create_webhook,omitempty"`
	DeleteWebhook   *WebhookRef          `json:"delete_webhook,omitempty"`
	WebhookProgress *WebhookProgressSpec `json:"webhook_progress,omitempty"`
	ReplayWebhook   *WebhookReplaySpec   `json:"replay_webhook,omitempty"`

	CreateMonitor *MonitorSpec `json:"create_monitor,omitempty"`
	DeleteMonitor *MonitorRef  `json:"delete_monitor,omitempty"`

	SaveRecon    *ReconSpec       `json:"save_reconciliation,omitempty"`
	ConfirmRecon *ReconReviewSpec `json:"confirm_matches,omitempty"`
	ReopenRecon  *ReconReviewSpec `json:"reopen_matches,omitempty"`

	ClosePeriod *ClosePeriodSpec `json:"close_period,omitempty"`

	ScheduleTransfer *ScheduleSpec `json:"schedule_transfer,omitempty"`
	CancelSchedule   *ScheduleRef  `json:"cancel_schedule,omitempty"`
}

// Idem identifies a request for idempotency. Scope separates callers (the API
// uses one scope per API key) so two clients can't collide on, or read, each
// other's keys. Hash is a digest of the request; reusing a key for a
// different request is an error.
type Idem struct {
	Scope string
	Key   string
	Hash  [32]byte
}

func (i *Idem) id() string { return i.Scope + "\x00" + i.Key }

func (i *Idem) validate() *Error {
	if len(i.Key) == 0 || len(i.Key) > MaxIdempotencyKey {
		return errf(CodeInvalid, "idempotency key must be 1 to %d characters", MaxIdempotencyKey)
	}
	for j := 0; j < len(i.Key); j++ {
		if i.Key[j] < 0x20 || i.Key[j] > 0x7e {
			return errf(CodeInvalid, "idempotency key must be printable ASCII")
		}
	}
	if len(i.Scope) > MaxScope {
		return errf(CodeInvalid, "idempotency scope is longer than %d characters", MaxScope)
	}
	return nil
}

// ValidID reports whether s is an acceptable account or transfer ID: 1 to 64
// characters of letters, digits and _ . : - starting with a letter or digit.
func ValidID(s string) bool {
	if len(s) == 0 || len(s) > MaxIDLength {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		switch {
		case c >= 'a' && c <= 'z', c >= 'A' && c <= 'Z', c >= '0' && c <= '9':
		case i > 0 && (c == '_' || c == '.' || c == ':' || c == '-'):
		default:
			return false
		}
	}
	return true
}

// validText accepts UTF-8 without control characters, up to max bytes.
func validText(s string, max int) bool {
	if len(s) > max || !utf8.ValidString(s) {
		return false
	}
	for _, r := range s {
		if r < 0x20 || r == 0x7f || (r >= 0x80 && r < 0xa0) {
			return false
		}
	}
	return true
}

func validateMetadata(m map[string]string) *Error {
	if len(m) > MaxMetadataKeys {
		return errf(CodeInvalid, "metadata has more than %d keys", MaxMetadataKeys)
	}
	for k, v := range m {
		if k == "" || !validText(k, MaxMetadataKey) {
			return errf(CodeInvalid, "metadata keys must be 1 to %d characters of printable text", MaxMetadataKey)
		}
		if !validText(v, MaxMetadataValue) {
			return errf(CodeInvalid, "metadata value for %q must be at most %d characters of printable text", k, MaxMetadataValue)
		}
	}
	return nil
}

func validateCurrency(code string) *Error {
	if _, ok := money.Lookup(code); !ok {
		return errf(CodeInvalid, "currency %q is not an ISO 4217 code with a minor unit", code)
	}
	return nil
}

// Validate checks everything about a command that does not depend on ledger
// state, and fills in defaults. Commands that fail here are rejected before
// they reach the journal, and are not recorded for idempotency.
func (c *Command) Validate() *Error {
	n := 0
	for _, set := range []bool{c.CreateAccount != nil, c.CreateTransfer != nil, c.Post != nil, c.Void != nil, c.Reverse != nil,
		c.IncreasePending != nil, c.ExtendPending != nil, c.FreezeAccount != nil, c.UnfreezeAccount != nil, c.CloseAccount != nil, c.SetLimit != nil, c.CreateBatch != nil,
		c.CreateWebhook != nil, c.DeleteWebhook != nil, c.WebhookProgress != nil, c.ReplayWebhook != nil,
		c.CreateMonitor != nil, c.DeleteMonitor != nil, c.SaveRecon != nil, c.ConfirmRecon != nil, c.ReopenRecon != nil,
		c.ClosePeriod != nil, c.ScheduleTransfer != nil, c.CancelSchedule != nil} {
		if set {
			n++
		}
	}
	if n != 1 {
		return errf(CodeInvalid, "a command must set exactly one operation")
	}
	switch {
	case c.CreateAccount != nil:
		return c.CreateAccount.validate()
	case c.CreateTransfer != nil:
		return c.CreateTransfer.validate()
	case c.Post != nil:
		if !ValidID(c.Post.TransferID) {
			return errf(CodeInvalid, "transfer_id is not valid")
		}
		return c.Post.Amounts.validate()
	case c.Void != nil:
		if !ValidID(c.Void.TransferID) {
			return errf(CodeInvalid, "transfer_id is not valid")
		}
		return nil
	case c.IncreasePending != nil:
		return c.IncreasePending.validate()
	case c.ExtendPending != nil:
		return c.ExtendPending.validate()
	case c.FreezeAccount != nil:
		return c.FreezeAccount.validate()
	case c.UnfreezeAccount != nil:
		return c.UnfreezeAccount.validate()
	case c.CloseAccount != nil:
		return c.CloseAccount.validate()
	case c.SetLimit != nil:
		return c.SetLimit.validate()
	case c.CreateBatch != nil:
		return c.validateBatch()
	case c.CreateWebhook != nil:
		return c.CreateWebhook.validate()
	case c.DeleteWebhook != nil:
		return c.DeleteWebhook.validate()
	case c.WebhookProgress != nil:
		return c.WebhookProgress.validate()
	case c.ReplayWebhook != nil:
		return c.ReplayWebhook.validate()
	case c.CreateMonitor != nil:
		return c.CreateMonitor.validate()
	case c.DeleteMonitor != nil:
		return c.DeleteMonitor.validate()
	case c.SaveRecon != nil:
		if err := c.SaveRecon.validate(); err != nil {
			return err
		}
		return c.reconFits()
	case c.ConfirmRecon != nil:
		return c.ConfirmRecon.validate()
	case c.ReopenRecon != nil:
		return c.ReopenRecon.validate()
	case c.ClosePeriod != nil:
		return c.ClosePeriod.validate()
	case c.ScheduleTransfer != nil:
		return c.ScheduleTransfer.validate()
	case c.CancelSchedule != nil:
		return c.CancelSchedule.validate()
	default:
		r := c.Reverse
		if !ValidID(r.TransferID) {
			return errf(CodeInvalid, "transfer_id is not valid")
		}
		if !validText(r.Reference, MaxReference) {
			return errf(CodeInvalid, "reference must be at most %d characters of printable text", MaxReference)
		}
		if err := validateMetadata(r.Metadata); err != nil {
			return err
		}
		if err := r.DateSpec.validate(); err != nil {
			return err
		}
		return r.Amounts.validate()
	}
}

// validateBatch checks every transfer in a batch, then that the batch fits
// in one log record with the largest IDs the ledger could give it, so a
// batch that passes can always be logged.
func (c *Command) validateBatch() *Error {
	b := c.CreateBatch
	n := len(b.Transfers)
	if n == 0 || n > MaxBatchTransfers {
		return errf(CodeInvalid, "a batch holds 1 to %d transfers, not %d", MaxBatchTransfers, n)
	}
	for i := range b.Transfers {
		if err := b.Transfers[i].validate(); err != nil {
			return itemError(i, err)
		}
	}
	// Marshal a copy: handing c itself to Marshal would make every
	// command Do validates escape to the heap.
	cc := *c
	p, err := json.Marshal(&cc)
	if err != nil {
		return errf(CodeInvalid, "the batch cannot be encoded: %v", err)
	}
	if size := len(p) + n*(MaxIDLength+3) + batchRecordSlack; size > MaxBatchBytes {
		return errf(CodeInvalid, "the batch takes up to %d bytes in the log; the limit is %d, so split it", size, MaxBatchBytes)
	}
	return nil
}

// itemError says which transfer of a batch an error is about.
func itemError(i int, err *Error) *Error {
	return &Error{Code: err.Code, Message: fmt.Sprintf("transfers[%d]: %s", i, err.Message), Item: &i}
}

func (s *AccountSpec) validate() *Error {
	if !ValidID(s.ID) {
		return errf(CodeInvalid, "account id must be 1 to %d characters of letters, digits and _ . : -", MaxIDLength)
	}
	if err := validateCurrency(s.Currency); err != nil {
		return err
	}
	switch {
	case s.NormalBalance != "" && !s.NormalBalance.valid():
		return errf(CodeInvalid, "normal_balance must be debit or credit")
	case s.NormalBalance == "" && s.Type == "" && s.Parent == "":
		return errf(CodeInvalid, "normal_balance must be debit or credit, or give a type to imply it")
	case s.Type != "" && !s.Type.valid():
		return errf(CodeInvalid, "type must be asset, liability, equity, revenue or expense")
	case s.Code != "" && !ValidAccountCode(s.Code):
		return errf(CodeInvalid, "code must be 1 to %d characters of letters, digits and _ . : -", MaxAccountCode)
	case s.Parent != "" && !ValidID(s.Parent):
		return errf(CodeInvalid, "parent is not a valid account id")
	case s.Parent == s.ID:
		return errf(CodeInvalid, "an account can't be its own parent")
	}
	if s.NonNegative && s.NonPositive {
		return errf(CodeInvalid, "an account can't be both non_negative and non_positive")
	}
	return validateMetadata(s.Metadata)
}

func (s *StatusSpec) validate() *Error {
	if !ValidID(s.AccountID) {
		return errf(CodeInvalid, "account_id is not valid")
	}
	if !validText(s.Reason, MaxReason) {
		return errf(CodeInvalid, "reason must be at most %d characters of printable text", MaxReason)
	}
	return nil
}

func (s *LimitSpec) validate() *Error {
	if !ValidID(s.AccountID) {
		return errf(CodeInvalid, "account_id is not valid")
	}
	if !validLimitKind(s.Kind) {
		return errf(CodeInvalid, "kind must be overdraft or credit")
	}
	switch {
	case s.Unlimited && s.Amount != nil:
		return errf(CodeInvalid, "give amount or unlimited, not both")
	case !s.Unlimited && s.Amount == nil:
		return errf(CodeInvalid, "give amount, a limit in minor units, or unlimited: true to remove the limit")
	case s.Amount != nil && *s.Amount < 0:
		return errf(CodeInvalid, "amount must be zero or a positive number of minor units")
	}
	if !validText(s.Reason, MaxReason) {
		return errf(CodeInvalid, "reason must be at most %d characters of printable text", MaxReason)
	}
	return nil
}

func (s *TransferSpec) validate() *Error {
	if err := validateCurrency(s.Currency); err != nil {
		return err
	}
	if len(s.Postings) < 2 || len(s.Postings) > MaxPostings {
		return errf(CodeInvalid, "a transfer needs between 2 and %d postings", MaxPostings)
	}
	seen := make(map[string]bool, len(s.Postings))
	var sums [2]struct{ debits, credits int64 } // per currency: the transfer's, then the other
	other := ""
	for i := range s.Postings {
		p := &s.Postings[i]
		if !ValidID(p.Account) {
			return errf(CodeInvalid, "postings[%d].account is not a valid account id", i)
		}
		if seen[p.Account] {
			return errf(CodeInvalid, "account %s appears in more than one posting", p.Account)
		}
		seen[p.Account] = true
		if !p.Direction.valid() {
			return errf(CodeInvalid, "postings[%d].direction must be debit or credit", i)
		}
		if p.Amount <= 0 {
			return errf(CodeInvalid, "postings[%d].amount must be a positive number of minor units", i)
		}
		if p.Currency == s.Currency {
			p.Currency = "" // the transfer's own currency is never spelled out
		}
		k := 0
		if p.Currency != "" {
			if err := validateCurrency(p.Currency); err != nil {
				return errf(CodeInvalid, "postings[%d].%s", i, err.Message)
			}
			if other == "" {
				other = p.Currency
			} else if p.Currency != other {
				return errf(CodeInvalid, "a transfer's postings may be in at most two currencies; %s, %s and %s are three", s.Currency, other, p.Currency)
			}
			k = 1
		}
		var ok bool
		if p.Direction == Debit {
			sums[k].debits, ok = money.Add(sums[k].debits, p.Amount)
		} else {
			sums[k].credits, ok = money.Add(sums[k].credits, p.Amount)
		}
		if !ok {
			return errf(CodeInvalid, "postings add up to more than the largest amount")
		}
	}
	if other == "" {
		if sums[0].debits != sums[0].credits {
			return errf(CodeInvalid, "debits (%d) must equal credits (%d)", sums[0].debits, sums[0].credits)
		}
		if s.FX != nil {
			return errf(CodeInvalid, "fx applies only to a transfer with postings in two currencies")
		}
	} else {
		for k, cur := range []string{s.Currency, other} {
			if sums[k].debits != sums[k].credits {
				return errf(CodeInvalid, "%s debits (%d) must equal %s credits (%d): a multi-currency transfer balances in each currency",
					cur, sums[k].debits, cur, sums[k].credits)
			}
		}
		if s.FX == nil {
			return errf(CodeInvalid, "a transfer with postings in %s and %s needs fx: the rate, its source and when it was quoted", s.Currency, other)
		}
		if err := s.FX.validate(); err != nil {
			return err
		}
	}
	if (s.BalanceDebit || s.BalanceCredit) && len(s.Postings) != 2 {
		return errf(CodeInvalid, "balance_debit and balance_credit work for two-posting transfers; this one has %d postings", len(s.Postings))
	}
	if s.Pending {
		if s.TimeoutSeconds == 0 {
			s.TimeoutSeconds = defaultTimeoutSecs
		}
		if s.TimeoutSeconds < 1 || s.TimeoutSeconds > maxTimeoutSecs {
			return errf(CodeInvalid, "timeout_seconds must be between 1 and %d", maxTimeoutSecs)
		}
	} else if s.TimeoutSeconds != 0 {
		return errf(CodeInvalid, "timeout_seconds only applies to pending transfers")
	}
	if s.Pending && s.dated() {
		return errf(CodeInvalid, "effective_at and value_date apply to entries that post: a single-phase transfer or a reversal, not a reservation")
	}
	if err := s.DateSpec.validate(); err != nil {
		return err
	}
	if !validText(s.Reference, MaxReference) {
		return errf(CodeInvalid, "reference must be at most %d characters of printable text", MaxReference)
	}
	if err := validateMetadata(s.Metadata); err != nil {
		return err
	}
	if len(s.Preconditions) > MaxPreconditions {
		return errf(CodeInvalid, "at most %d preconditions", MaxPreconditions)
	}
	pre := make(map[string]bool, len(s.Preconditions))
	for i, p := range s.Preconditions {
		if !ValidID(p.Account) {
			return errf(CodeInvalid, "preconditions[%d].account is not a valid account id", i)
		}
		if pre[p.Account] {
			return errf(CodeInvalid, "account %s appears in more than one precondition", p.Account)
		}
		pre[p.Account] = true
		if p.Version == nil && p.PostedBalance == nil {
			return errf(CodeInvalid, "preconditions[%d] must set version or posted_balance", i)
		}
	}
	return nil
}

func (f *FXSpec) validate() *Error {
	if _, err := money.ParseRate(f.Rate); err != nil {
		return errf(CodeInvalid, "fx.%v", err)
	}
	if f.Source == "" || !validText(f.Source, MaxFXSource) {
		return errf(CodeInvalid, "fx.source must be 1 to %d characters of printable text, such as the rate provider", MaxFXSource)
	}
	if f.QuotedAt.IsZero() {
		return errf(CodeInvalid, "fx.quoted_at must be the time the rate was quoted")
	}
	if y := f.QuotedAt.Year(); y < 1970 || y > 9999 {
		return errf(CodeInvalid, "fx.quoted_at must be between 1970 and 9999")
	}
	f.QuotedAt = f.QuotedAt.UTC()
	return nil
}

func (s *IncreaseSpec) validate() *Error {
	if !ValidID(s.TransferID) {
		return errf(CodeInvalid, "transfer_id is not valid")
	}
	if s.Amount == 0 && len(s.Postings) == 0 {
		return errf(CodeInvalid, "give amount or postings: how much more to reserve")
	}
	return s.Amounts.validate()
}

func (s *ExtendSpec) validate() *Error {
	if !ValidID(s.TransferID) {
		return errf(CodeInvalid, "transfer_id is not valid")
	}
	if s.TimeoutSeconds < 1 || s.TimeoutSeconds > maxTimeoutSecs {
		return errf(CodeInvalid, "timeout_seconds must be between 1 and %d", maxTimeoutSecs)
	}
	return nil
}

func (a *Amounts) validate() *Error {
	if a.Amount < 0 {
		return errf(CodeInvalid, "amount must be positive")
	}
	if a.Amount > 0 && len(a.Postings) > 0 {
		return errf(CodeInvalid, "give amount or postings, not both")
	}
	if len(a.Postings) > MaxPostings {
		return errf(CodeInvalid, "at most %d postings", MaxPostings)
	}
	seen := make(map[string]bool, len(a.Postings))
	for i, p := range a.Postings {
		if !ValidID(p.Account) {
			return errf(CodeInvalid, "postings[%d].account is not a valid account id", i)
		}
		if seen[p.Account] {
			return errf(CodeInvalid, "account %s appears more than once", p.Account)
		}
		seen[p.Account] = true
		if p.Amount <= 0 {
			return errf(CodeInvalid, "postings[%d].amount must be positive", i)
		}
	}
	return nil
}
