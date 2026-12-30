package ledgerd

import "time"

// The types below mirror the schemas of api/openapi.yaml. Amounts are
// integers in the minor unit of their currency; journal positions and
// sequences are unsigned. Dates without a time (format: date) are kept as
// the strings the server sends, YYYY-MM-DD.

// Direction is the side of a posting or an account's normal balance.
type Direction string

const (
	Debit  Direction = "debit"
	Credit Direction = "credit"
)

// Health is the answer of GET /healthz.
type Health struct {
	Status string `json:"status"`
}

// Ready is the answer of GET /readyz.
type Ready struct {
	Status string `json:"status"`
	Head   uint64 `json:"head"`
	Seq    uint64 `json:"seq"`
	Role   string `json:"role"`
	Epoch  uint64 `json:"epoch"`
}

// AccountType is the accounting class of an account in the chart of
// accounts.
type AccountType string

const (
	Asset     AccountType = "asset"
	Liability AccountType = "liability"
	Equity    AccountType = "equity"
	Revenue   AccountType = "revenue"
	Expense   AccountType = "expense"
)

// AccountRequest opens an account. NormalBalance may be left out when Type,
// or the parent's type, implies it.
type AccountRequest struct {
	ID            string            `json:"id"`
	Currency      string            `json:"currency"`
	NormalBalance Direction         `json:"normal_balance,omitempty"`
	NonNegative   bool              `json:"non_negative,omitempty"`
	NonPositive   bool              `json:"non_positive,omitempty"`
	Exchange      bool              `json:"exchange,omitempty"`
	Type          AccountType       `json:"type,omitempty"`
	Code          string            `json:"code,omitempty"`
	Parent        string            `json:"parent,omitempty"`
	Metadata      map[string]string `json:"metadata,omitempty"`
}

// Account is an account with its balance as of AsOfSeq.
type Account struct {
	ID              string            `json:"id"`
	Currency        string            `json:"currency"`
	Exponent        int               `json:"exponent"`
	NormalBalance   Direction         `json:"normal_balance"`
	NonNegative     bool              `json:"non_negative"`
	NonPositive     bool              `json:"non_positive"`
	Exchange        bool              `json:"exchange,omitempty"`
	Type            AccountType       `json:"type,omitempty"`
	Code            string            `json:"code,omitempty"`
	Parent          string            `json:"parent,omitempty"`
	Metadata        map[string]string `json:"metadata,omitempty"`
	CreatedAt       time.Time         `json:"created_at"`
	Version         uint64            `json:"version"`
	Balance         Balance           `json:"balance"`
	Status          string            `json:"status"`
	StatusReason    string            `json:"status_reason,omitempty"`
	StatusChangedAt *time.Time        `json:"status_changed_at,omitempty"`
	Limits          Limits            `json:"limits"`
	AsOfSeq         uint64            `json:"as_of_seq"`
	// EffectiveAt is set on a bi-temporal read (GetAccountAt): the balance
	// counts only the entries through AsOfSeq effective by then.
	EffectiveAt *time.Time `json:"effective_at,omitempty"`
	Children    int        `json:"children,omitempty"`
	Rollup      *Balance   `json:"rollup,omitempty"`
}

// Balance is an account's four running totals and the balances derived
// from them, positive on the account's normal side.
type Balance struct {
	DebitsPosted   int64 `json:"debits_posted"`
	CreditsPosted  int64 `json:"credits_posted"`
	DebitsPending  int64 `json:"debits_pending"`
	CreditsPending int64 `json:"credits_pending"`
	Posted         int64 `json:"posted"`
	Pending        int64 `json:"pending"`
	Available      int64 `json:"available"`
}

// Limits are an account's overdraft and credit limits; nil is unlimited.
type Limits struct {
	Overdraft    *int64 `json:"overdraft"`
	Credit       *int64 `json:"credit"`
	EffectiveSeq uint64 `json:"effective_seq,omitempty"`
}

// LimitRequest sets (Amount) or removes (Unlimited) a limit of Kind
// overdraft or credit.
type LimitRequest struct {
	Kind      string `json:"kind"`
	Amount    *int64 `json:"amount,omitempty"`
	Unlimited bool   `json:"unlimited,omitempty"`
	Reason    string `json:"reason,omitempty"`
}

// LimitChange is one change to a limit.
type LimitChange struct {
	Kind         string    `json:"kind"`
	Amount       *int64    `json:"amount"`
	EffectiveSeq uint64    `json:"effective_seq"`
	Time         time.Time `json:"time"`
	Reason       string    `json:"reason,omitempty"`
}

// LimitHistory is an account's limits and every change to them.
type LimitHistory struct {
	Account string        `json:"account"`
	Limits  Limits        `json:"limits"`
	Changes []LimitChange `json:"changes"`
}

// AccountPage is a page of accounts.
type AccountPage struct {
	Accounts   []Account `json:"accounts"`
	HasMore    bool      `json:"has_more"`
	NextCursor string    `json:"next_cursor,omitempty"`
	AsOfSeq    uint64    `json:"as_of_seq"`
}

// StatementLine is one journal line of an account with the balance after it.
type StatementLine struct {
	Seq           uint64    `json:"seq"`
	Time          time.Time `json:"time"`
	Kind          string    `json:"kind"`
	TransferID    string    `json:"transfer_id"`
	Direction     Direction `json:"direction"`
	PostedChange  int64     `json:"posted_change"`
	PendingChange int64     `json:"pending_change"`
	Balance       Balance   `json:"balance"`
}

// Statement is a page of an account's statement.
type Statement struct {
	Account      string          `json:"account"`
	Lines        []StatementLine `json:"lines"`
	HasMore      bool            `json:"has_more"`
	NextAfterSeq uint64          `json:"next_after_seq,omitempty"`
}

// PostingRequest is one side of a transfer.
type PostingRequest struct {
	Account   string    `json:"account"`
	Direction Direction `json:"direction"`
	Amount    int64     `json:"amount"`
	Currency  string    `json:"currency,omitempty"`
}

// FXRequest is the rate of a transfer between two currencies.
type FXRequest struct {
	Rate     string    `json:"rate"`
	Source   string    `json:"source"`
	QuotedAt time.Time `json:"quoted_at"`
}

// Precondition refuses a transfer unless the account is at Version or has
// PostedBalance.
type Precondition struct {
	Account       string  `json:"account"`
	Version       *uint64 `json:"version,omitempty"`
	PostedBalance *int64  `json:"posted_balance,omitempty"`
}

// TransferRequest creates a transfer.
type TransferRequest struct {
	Currency       string            `json:"currency"`
	Postings       []PostingRequest  `json:"postings"`
	FX             *FXRequest        `json:"fx,omitempty"`
	Pending        bool              `json:"pending,omitempty"`
	TimeoutSeconds int64             `json:"timeout_seconds,omitempty"`
	Reference      string            `json:"reference,omitempty"`
	Metadata       map[string]string `json:"metadata,omitempty"`
	Preconditions  []Precondition    `json:"preconditions,omitempty"`
	BalanceDebit   bool              `json:"balance_debit,omitempty"`
	BalanceCredit  bool              `json:"balance_credit,omitempty"`
	// Dating dates a single-phase transfer.
	Dating
}

// Dating dates a new transfer or reversal: when it is effective (by
// default when recorded) and the day it belongs to in the books (by
// default EffectiveAt's UTC day, YYYY-MM-DD). NextOpenPeriod moves an entry
// dated into a closed period to the first open day instead of having it
// refused with period_closed.
type Dating struct {
	EffectiveAt    *time.Time `json:"effective_at,omitempty"`
	ValueDate      string     `json:"value_date,omitempty"`
	NextOpenPeriod bool       `json:"next_open_period,omitempty"`
}

// Dates are an entry's effective time and value date, set only when they
// are not the defaults: effective when recorded, on that time's UTC day.
// AdjustedFrom is set on an entry moved into the open period.
type Dates struct {
	EffectiveAt  *time.Time `json:"effective_at,omitempty"`
	ValueDate    string     `json:"value_date,omitempty"`
	AdjustedFrom string     `json:"adjusted_from,omitempty"`
}

// Move is the common transfer of amount from one account to another in
// currency: a debit of from and a credit of to.
func Move(currency, from, to string, amount int64) TransferRequest {
	return TransferRequest{Currency: currency, Postings: []PostingRequest{
		{Account: from, Direction: Debit, Amount: amount},
		{Account: to, Direction: Credit, Amount: amount},
	}}
}

// Posting is one side of a transfer as the ledger holds it.
type Posting struct {
	Account   string    `json:"account"`
	Direction Direction `json:"direction"`
	Currency  string    `json:"currency,omitempty"`
	Amount    int64     `json:"amount"`
	Posted    int64     `json:"posted"`
	Reversed  int64     `json:"reversed"`
}

// FX is the rate a transfer converted at.
type FX struct {
	Base     string    `json:"base"`
	Quote    string    `json:"quote"`
	Rate     string    `json:"rate"`
	Source   string    `json:"source"`
	QuotedAt time.Time `json:"quoted_at"`
}

// Balancing says what a balancing transfer asked for and what it moved.
type Balancing struct {
	BalanceDebit    bool  `json:"balance_debit,omitempty"`
	BalanceCredit   bool  `json:"balance_credit,omitempty"`
	RequestedAmount int64 `json:"requested_amount"`
	Amount          int64 `json:"amount"`
}

// EntryRef names a journal entry of a transfer.
type EntryRef struct {
	Seq  uint64 `json:"seq"`
	Kind string `json:"kind"`
}

// Transfer is a transfer and the entries that made it what it is.
type Transfer struct {
	ID        string            `json:"id"`
	State     string            `json:"state"`
	Currency  string            `json:"currency"`
	Postings  []Posting         `json:"postings"`
	Reference string            `json:"reference,omitempty"`
	Metadata  map[string]string `json:"metadata,omitempty"`
	CreatedAt time.Time         `json:"created_at"`
	ExpiresAt *time.Time        `json:"expires_at,omitempty"`
	Reverses  string            `json:"reverses,omitempty"`
	Reversals []string          `json:"reversals,omitempty"`
	Balancing *Balancing        `json:"balancing,omitempty"`
	FX        *FX               `json:"fx,omitempty"`
	Entries   []EntryRef        `json:"entries"`
	// Dates are those of the entry that created the transfer.
	Dates
}

// TransferPage is a page of transfers.
type TransferPage struct {
	Transfers  []Transfer `json:"transfers"`
	HasMore    bool       `json:"has_more"`
	NextCursor string     `json:"next_cursor,omitempty"`
	AsOfSeq    uint64     `json:"as_of_seq"`
}

// ItemError is why one transfer of a batch was refused.
type ItemError struct {
	Code    string `json:"code"`
	Message string `json:"message"`
	Item    *int   `json:"item,omitempty"`
}

// BatchItem is the result of one transfer of a batch: created, failed or
// not_applied.
type BatchItem struct {
	Status   string     `json:"status"`
	Transfer *Transfer  `json:"transfer,omitempty"`
	Error    *ItemError `json:"error,omitempty"`
}

// PartialAmount is an amount on one posting's account.
type PartialAmount struct {
	Account string `json:"account"`
	Amount  int64  `json:"amount"`
}

// Amounts says how much of a hold to post or how much more to reserve:
// Amount for a two-posting transfer, Postings for any. Empty means all.
type Amounts struct {
	Amount   int64           `json:"amount,omitempty"`
	Postings []PartialAmount `json:"postings,omitempty"`
}

// ReverseRequest reverses all of a transfer, or Amount or Postings of it.
type ReverseRequest struct {
	Amount    int64             `json:"amount,omitempty"`
	Postings  []PartialAmount   `json:"postings,omitempty"`
	Reference string            `json:"reference,omitempty"`
	Metadata  map[string]string `json:"metadata,omitempty"`
	Dating
}

// Line is one account's part of a journal entry.
type Line struct {
	Account   string    `json:"account"`
	Direction Direction `json:"direction"`
	Currency  string    `json:"currency,omitempty"`
	Posted    int64     `json:"posted"`
	Pending   int64     `json:"pending"`
}

// Entry is an immutable journal entry.
type Entry struct {
	Seq        uint64     `json:"seq"`
	Time       time.Time  `json:"time"`
	Kind       string     `json:"kind"`
	TransferID string     `json:"transfer_id"`
	Currency   string     `json:"currency"`
	Lines      []Line     `json:"lines"`
	ExpiresAt  *time.Time `json:"expires_at,omitempty"`
	FX         *FX        `json:"fx,omitempty"`
	Dates
}

// FeedEntry is a journal entry with the balance alerts it raised, when
// they were asked for.
type FeedEntry struct {
	Entry
	Alerts []BalanceAlert `json:"alerts,omitempty"`
}

// EntryPage is a page of the journal.
type EntryPage struct {
	Entries      []FeedEntry `json:"entries"`
	HasMore      bool        `json:"has_more"`
	NextAfterSeq uint64      `json:"next_after_seq"`
	HeadSeq      uint64      `json:"head_seq"`
}

// Condition is what a balance monitor watches for.
type Condition struct {
	Field    string `json:"field"`
	Operator string `json:"operator"`
	Value    int64  `json:"value"`
}

// MonitorRequest adds a balance monitor.
type MonitorRequest struct {
	ID          string    `json:"id"`
	Account     string    `json:"account"`
	Condition   Condition `json:"condition"`
	Description string    `json:"description,omitempty"`
}

// Monitor is a balance monitor.
type Monitor struct {
	ID           string    `json:"id"`
	Account      string    `json:"account"`
	Condition    Condition `json:"condition"`
	Description  string    `json:"description,omitempty"`
	CreatedAt    time.Time `json:"created_at"`
	FromSeq      uint64    `json:"from_seq"`
	ConditionMet bool      `json:"condition_met"`
	LastAlertSeq uint64    `json:"last_alert_seq"`
	Alerts       uint64    `json:"alerts"`
}

// MonitorList is every monitor with the newest alert's sequence.
type MonitorList struct {
	Monitors     []Monitor `json:"monitors"`
	AlertHeadSeq uint64    `json:"alert_head_seq"`
}

// BalanceAlert is a monitor's condition becoming true (triggered) or false
// (cleared).
type BalanceAlert struct {
	Seq            uint64    `json:"seq"`
	Time           time.Time `json:"time"`
	Event          string    `json:"event"`
	Monitor        string    `json:"monitor"`
	MonitorFromSeq uint64    `json:"monitor_from_seq"`
	Account        string    `json:"account"`
	Currency       string    `json:"currency"`
	Condition      Condition `json:"condition"`
	EntrySeq       uint64    `json:"entry_seq"`
	TransferID     string    `json:"transfer_id"`
	Balance        Balance   `json:"balance"`
}

// AlertPage is a page of balance alerts.
type AlertPage struct {
	Alerts       []BalanceAlert `json:"alerts"`
	HasMore      bool           `json:"has_more"`
	NextAfterSeq uint64         `json:"next_after_seq"`
	HeadSeq      uint64         `json:"head_seq"`
}

// Deleted is the answer to a removal.
type Deleted struct {
	ID      string `json:"id"`
	Deleted bool   `json:"deleted"`
}

// StatementLineIn is a bank statement line no ledger movement matched.
type StatementLineIn struct {
	Row        int    `json:"row"`
	ExternalID string `json:"external_id"`
	Date       string `json:"date"`
	Amount     int64  `json:"amount"`
	Currency   string `json:"currency"`
	Reference  string `json:"reference,omitempty"`
}

// Movement is a posted change to the account no statement line matched.
type Movement struct {
	Seq        uint64 `json:"seq"`
	Date       string `json:"date"`
	TransferID string `json:"transfer_id"`
	Reference  string `json:"reference,omitempty"`
	Amount     int64  `json:"amount"`
}

// MovementPart is one movement of a match.
type MovementPart struct {
	Seq        uint64 `json:"seq"`
	TransferID string `json:"transfer_id"`
	Date       string `json:"date"`
	Amount     int64  `json:"amount"`
}

// Matched is a statement line matched to the ledger.
type Matched struct {
	ExternalID string         `json:"external_id"`
	Row        int            `json:"row"`
	TransferID string         `json:"transfer_id,omitempty"`
	Seq        uint64         `json:"seq,omitempty"`
	Amount     int64          `json:"amount"`
	MatchedBy  string         `json:"matched_by"`
	Difference int64          `json:"difference,omitempty"`
	DaysApart  int            `json:"days_apart"`
	Postings   []MovementPart `json:"postings,omitempty"`
}

// AmountMismatch is a line matched by reference whose amount differs.
type AmountMismatch struct {
	ExternalID      string `json:"external_id"`
	Row             int    `json:"row"`
	TransferID      string `json:"transfer_id"`
	Seq             uint64 `json:"seq"`
	StatementAmount int64  `json:"statement_amount"`
	LedgerAmount    int64  `json:"ledger_amount"`
}

// ReconcileSummary counts a reconciliation's outcomes.
type ReconcileSummary struct {
	StatementLines     int `json:"statement_lines"`
	LedgerPostings     int `json:"ledger_postings"`
	Matched            int `json:"matched"`
	AmountMismatches   int `json:"amount_mismatches"`
	MissingInLedger    int `json:"missing_in_ledger"`
	MissingInStatement int `json:"missing_in_statement"`
	BatchMatches       int `json:"batch_matches"`
	BatchAmbiguous     int `json:"batch_ambiguous"`
	BatchSearchesCut   int `json:"batch_searches_cut"`
	NearMatches        int `json:"near_matches"`
	NearAmbiguous      int `json:"near_ambiguous"`
	NearSearchesCut    int `json:"near_searches_cut"`
}

// CamtStatement describes one statement of a camt.053 file.
type CamtStatement struct {
	ID       string `json:"id"`
	Account  string `json:"account"`
	Currency string `json:"currency,omitempty"`
	Entries  int    `json:"entries"`
	Booked   int    `json:"booked"`
	Selected bool   `json:"selected"`
}

// CamtSummary describes the statements of a camt.053 file.
type CamtSummary struct {
	Statements     []CamtStatement `json:"statements"`
	SkippedEntries int             `json:"skipped_entries"`
}

// ReconcileReport is the result of reconciling a bank statement.
type ReconcileReport struct {
	Account            string            `json:"account"`
	Currency           string            `json:"currency"`
	From               string            `json:"from"`
	To                 string            `json:"to"`
	WindowDays         int               `json:"window_days"`
	Tolerance          int64             `json:"tolerance"`
	ToleranceBP        int64             `json:"tolerance_bp"`
	Matched            []Matched         `json:"matched"`
	AmountMismatches   []AmountMismatch  `json:"amount_mismatches"`
	MissingInLedger    []StatementLineIn `json:"missing_in_ledger"`
	MissingInStatement []Movement        `json:"missing_in_statement"`
	Summary            ReconcileSummary  `json:"summary"`
	Camt053            *CamtSummary      `json:"camt053,omitempty"`
	Reconciliation     *Reconciliation   `json:"reconciliation,omitempty"`
}

// ReconLine is a statement line of a saved run.
type ReconLine struct {
	Row        int    `json:"row"`
	ExternalID string `json:"external_id"`
	Date       string `json:"date"`
	Amount     int64  `json:"amount"`
	Reference  string `json:"reference,omitempty"`
}

// ReconMatch is a match of a saved run: proposed, confirmed or reopened.
type ReconMatch struct {
	ID              int64          `json:"id"`
	Line            ReconLine      `json:"line"`
	Postings        []MovementPart `json:"postings"`
	MatchedBy       string         `json:"matched_by"`
	Difference      int64          `json:"difference,omitempty"`
	DaysApart       int            `json:"days_apart"`
	Status          string         `json:"status"`
	StatusChangedAt *time.Time     `json:"status_changed_at,omitempty"`
	Note            string         `json:"note,omitempty"`
}

// ReconBreak is an open break of a saved run.
type ReconBreak struct {
	ID      int64         `json:"id"`
	Kind    string        `json:"kind"`
	Line    *ReconLine    `json:"line,omitempty"`
	Posting *MovementPart `json:"posting,omitempty"`
}

// ReconCounts counts a saved run's matches and breaks.
type ReconCounts struct {
	StatementLines     int `json:"statement_lines"`
	LedgerPostings     int `json:"ledger_postings"`
	Matches            int `json:"matches"`
	NearMatches        int `json:"near_matches"`
	Proposed           int `json:"proposed"`
	Confirmed          int `json:"confirmed"`
	Reopened           int `json:"reopened"`
	Breaks             int `json:"breaks"`
	AmountMismatches   int `json:"amount_mismatches"`
	MissingInLedger    int `json:"missing_in_ledger"`
	MissingInStatement int `json:"missing_in_statement"`
}

// Reconciliation is a saved run. Listings leave out Matches and Breaks.
type Reconciliation struct {
	ID          string       `json:"id"`
	Number      uint64       `json:"number"`
	Account     string       `json:"account"`
	Currency    string       `json:"currency"`
	From        string       `json:"from"`
	To          string       `json:"to"`
	WindowDays  int          `json:"window_days"`
	Tolerance   int64        `json:"tolerance"`
	ToleranceBP int64        `json:"tolerance_bp"`
	AsOfSeq     uint64       `json:"as_of_seq"`
	CreatedAt   time.Time    `json:"created_at"`
	Summary     ReconCounts  `json:"summary"`
	Matches     []ReconMatch `json:"matches,omitempty"`
	Breaks      []ReconBreak `json:"breaks,omitempty"`
}

// ReconciliationPage is a page of saved runs.
type ReconciliationPage struct {
	Reconciliations []Reconciliation `json:"reconciliations"`
	HasMore         bool             `json:"has_more"`
	NextAfter       uint64           `json:"next_after"`
}

// ReviewRequest confirms or reopens the Matches named, or All of them.
type ReviewRequest struct {
	Matches []int64 `json:"matches,omitempty"`
	All     bool    `json:"all,omitempty"`
	Note    string  `json:"note,omitempty"`
}

// ReviewResult is how many matches changed and the run after the change.
type ReviewResult struct {
	Changed        int            `json:"changed"`
	Reconciliation Reconciliation `json:"reconciliation"`
}

// AgingAmount is an amount of open breaks in one currency, a decimal in
// major units.
type AgingAmount struct {
	Currency string `json:"currency"`
	Amount   string `json:"amount"`
}

// AgingBucket counts the open breaks of one age range; MaxDays is nil for
// the last, open-ended bucket.
type AgingBucket struct {
	Bucket             string        `json:"bucket"`
	MinDays            int           `json:"min_days"`
	MaxDays            *int          `json:"max_days"`
	OpenBreaks         int           `json:"open_breaks"`
	AmountMismatches   int           `json:"amount_mismatches"`
	MissingInLedger    int           `json:"missing_in_ledger"`
	MissingInStatement int           `json:"missing_in_statement"`
	ReopenedMatches    int           `json:"reopened_matches"`
	Amounts            []AgingAmount `json:"amounts"`
	Oldest             string        `json:"oldest,omitempty"`
}

// AgingReport is the open breaks in age buckets as of a day.
type AgingReport struct {
	AsOf       string        `json:"as_of"`
	Account    string        `json:"account,omitempty"`
	OpenBreaks int           `json:"open_breaks"`
	Buckets    []AgingBucket `json:"buckets"`
}

// WebhookRequest adds a webhook endpoint. AfterSeq nil delivers from the
// head.
type WebhookRequest struct {
	ID           string   `json:"id"`
	URL          string   `json:"url"`
	Secret       string   `json:"secret,omitempty"`
	Account      string   `json:"account,omitempty"`
	Kinds        []string `json:"kinds,omitempty"`
	Currency     string   `json:"currency,omitempty"`
	Alerts       string   `json:"alerts,omitempty"`
	AlertMonitor string   `json:"alert_monitor,omitempty"`
	AlertAccount string   `json:"alert_account,omitempty"`
	MaxBatch     int      `json:"max_batch,omitempty"`
	AfterSeq     *uint64  `json:"after_seq,omitempty"`
}

// DeadLetter is a delivery a webhook endpoint gave up on.
type DeadLetter struct {
	ID         uint64    `json:"id"`
	AfterSeq   uint64    `json:"after_seq"`
	ThroughSeq uint64    `json:"through_seq"`
	Entries    int       `json:"entries"`
	Attempts   int       `json:"attempts"`
	Error      string    `json:"error"`
	FailedAt   time.Time `json:"failed_at"`
	Replaying  bool      `json:"replaying"`
}

// Webhook is a webhook endpoint with its secret and dead letters.
type Webhook struct {
	ID                  string       `json:"id"`
	URL                 string       `json:"url"`
	Secret              string       `json:"secret,omitempty"`
	Account             string       `json:"account,omitempty"`
	Kinds               []string     `json:"kinds,omitempty"`
	Currency            string       `json:"currency,omitempty"`
	Alerts              string       `json:"alerts,omitempty"`
	AlertMonitor        string       `json:"alert_monitor,omitempty"`
	AlertAccount        string       `json:"alert_account,omitempty"`
	MaxBatch            int          `json:"max_batch"`
	CreatedAt           time.Time    `json:"created_at"`
	Version             uint64       `json:"version"`
	DeliveredThroughSeq uint64       `json:"delivered_through_seq"`
	DeadLetters         []DeadLetter `json:"dead_letters"`
	HeadSeq             uint64       `json:"head_seq"`
}

// WebhookSummary is a webhook endpoint in a listing, without its secret.
type WebhookSummary struct {
	ID                  string    `json:"id"`
	URL                 string    `json:"url"`
	Account             string    `json:"account,omitempty"`
	Kinds               []string  `json:"kinds,omitempty"`
	Currency            string    `json:"currency,omitempty"`
	Alerts              string    `json:"alerts,omitempty"`
	AlertMonitor        string    `json:"alert_monitor,omitempty"`
	AlertAccount        string    `json:"alert_account,omitempty"`
	MaxBatch            int       `json:"max_batch"`
	CreatedAt           time.Time `json:"created_at"`
	Version             uint64    `json:"version"`
	DeliveredThroughSeq uint64    `json:"delivered_through_seq"`
	DeadLetterCount     int       `json:"dead_letter_count"`
}

// WebhookList is every webhook endpoint.
type WebhookList struct {
	Webhooks []WebhookSummary `json:"webhooks"`
	HeadSeq  uint64           `json:"head_seq"`
}

// ReplayRequest moves delivery back to AfterSeq, or retries dead letters.
type ReplayRequest struct {
	AfterSeq       *uint64  `json:"after_seq,omitempty"`
	DeadLetters    []uint64 `json:"dead_letters,omitempty"`
	AllDeadLetters bool     `json:"all_dead_letters,omitempty"`
}

// Checkpoint is a running hash of an export at an entry.
type Checkpoint struct {
	Entries uint64 `json:"entries"`
	Seq     uint64 `json:"seq"`
	Bytes   uint64 `json:"bytes"`
	SHA256  string `json:"sha256"`
}

// ExportManifest describes an export; it is signed with the export key.
type ExportManifest struct {
	Version     int          `json:"version"`
	Format      string       `json:"format"`
	From        *time.Time   `json:"from,omitempty"`
	To          *time.Time   `json:"to,omitempty"`
	HeadSeq     uint64       `json:"head_seq"`
	Entries     uint64       `json:"entries"`
	Rows        uint64       `json:"rows"`
	FirstSeq    uint64       `json:"first_seq,omitempty"`
	LastSeq     uint64       `json:"last_seq,omitempty"`
	Bytes       uint64       `json:"bytes"`
	SHA256      string       `json:"sha256"`
	Checkpoints []Checkpoint `json:"checkpoints"`
	CreatedAt   time.Time    `json:"created_at"`
	KeyID       string       `json:"key_id"`
}

// ExportKey is the public key that verifies export manifests.
type ExportKey struct {
	Algorithm string `json:"algorithm"`
	KeyID     string `json:"key_id"`
	PublicKey string `json:"public_key"`
}

// Segment describes one log segment of the leader.
type Segment struct {
	First   uint64 `json:"first"`
	Records uint64 `json:"records"`
	Bytes   uint64 `json:"bytes"`
	CRC32C  string `json:"crc32c"`
	Sealed  bool   `json:"sealed"`
}

// SegmentList is the leader's log segments.
type SegmentList struct {
	FirstIndex uint64    `json:"first_index"`
	NextIndex  uint64    `json:"next_index"`
	Head       string    `json:"head"`
	Segments   []Segment `json:"segments"`
}

// Fence is a leader's fence.
type Fence struct {
	Epoch    uint64 `json:"epoch"`
	FencedAt uint64 `json:"fenced_at"`
	Fenced   bool   `json:"fenced"`
}

// OldLeader is what a promotion did to the old leader.
type OldLeader struct {
	URL           string `json:"url"`
	Fenced        bool   `json:"fenced"`
	CaughtUp      bool   `json:"caught_up"`
	RecordsCopied uint64 `json:"records_copied"`
	Error         string `json:"error,omitempty"`
}

// Promotion is the result of promoting a follower.
type Promotion struct {
	Role      string     `json:"role"`
	Epoch     uint64     `json:"epoch"`
	Seq       uint64     `json:"seq"`
	OldLeader *OldLeader `json:"old_leader,omitempty"`
}

// BackupFile is one file of a backup.
type BackupFile struct {
	Path   string `json:"path"`
	Bytes  uint64 `json:"bytes"`
	CRC32C string `json:"crc32c"`
	SHA256 string `json:"sha256"`
}

// BackupSnapshot is the snapshot file of a backup.
type BackupSnapshot struct {
	BackupFile
	Number uint64 `json:"number"`
	Record uint64 `json:"record"`
}

// BackupSegment is one log segment of a backup.
type BackupSegment struct {
	BackupFile
	First   uint64 `json:"first"`
	Records uint64 `json:"records"`
	Sealed  bool   `json:"sealed"`
}

// BackupManifest lists a backup's files with their checksums.
type BackupManifest struct {
	Format      string          `json:"format"`
	StartedAt   time.Time       `json:"started_at"`
	FinishedAt  time.Time       `json:"finished_at"`
	Snapshot    *BackupSnapshot `json:"snapshot"`
	FirstRecord uint64          `json:"first_record"`
	LastRecord  uint64          `json:"last_record"`
	Segments    []BackupSegment `json:"segments"`
	Epoch       uint64          `json:"epoch"`
	Bytes       uint64          `json:"bytes"`
}

// Backup is a backup that was taken.
type Backup struct {
	Name       string         `json:"name"`
	Path       string         `json:"path"`
	DurationMS int64          `json:"duration_ms"`
	Manifest   BackupManifest `json:"manifest"`
}

// Stats are the ledger's counts in an invariant check.
type Stats struct {
	Head            uint64 `json:"head"`
	Accounts        uint64 `json:"accounts"`
	Transfers       uint64 `json:"transfers"`
	OpenPending     uint64 `json:"open_pending"`
	IdempotencyKeys uint64 `json:"idempotency_keys"`
	LogBytes        uint64 `json:"log_bytes"`
	LogSyncs        uint64 `json:"log_syncs"`
	LogSegments     uint64 `json:"log_segments"`
}

// Invariants is the result of an invariant check; OK is false when
// anything is wrong.
type Invariants struct {
	OK                bool     `json:"ok"`
	Violations        []string `json:"violations"`
	CheckedThroughSeq uint64   `json:"checked_through_seq"`
	Stats             Stats    `json:"stats"`
	DurationMS        float64  `json:"duration_ms"`
}

// KeyReload is what a reload of the API key file changed.
type KeyReload struct {
	Generation uint64   `json:"generation"`
	Keys       int      `json:"keys"`
	Added      []string `json:"added"`
	Removed    []string `json:"removed"`
	Changed    []string `json:"changed"`
	Expired    []string `json:"expired"`
}

// ClosePeriodRequest closes every value date through Through, a day
// (YYYY-MM-DD) that has ended in UTC.
type ClosePeriodRequest struct {
	Through string `json:"through"`
	Reason  string `json:"reason,omitempty"`
}

// Period is one close: every value date through Through is closed, and
// every entry after Seq was recorded after it.
type Period struct {
	Through  string    `json:"through"`
	Reason   string    `json:"reason,omitempty"`
	ClosedAt time.Time `json:"closed_at"`
	Seq      uint64    `json:"seq"`
}

// PeriodList is every close, oldest first, and the first value date of
// the open period (empty while nothing is closed).
type PeriodList struct {
	Closed   []Period `json:"closed"`
	OpenFrom string   `json:"open_from,omitempty"`
	AsOfSeq  uint64   `json:"as_of_seq"`
}
