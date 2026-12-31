package ledgerd

import (
	"context"
	"errors"
)

// ReportParams selects what a report covers: the value dates From to To,
// inclusive, as YYYY-MM-DD (From empty is the ledger's beginning, To empty
// today in UTC), one branch of the chart of accounts (an account and its
// descendants), one currency, and the journal entry to read the ledger at
// (0 for the newest). Accounts with nothing in the report are left out
// unless IncludeZero is set. A balance sheet takes no From.
type ReportParams struct {
	From        string
	To          string
	Branch      string
	Currency    string
	AsOfSeq     uint64
	IncludeZero bool
}

func (p ReportParams) query(withFrom bool) query {
	q := query{}
	if withFrom {
		q.str("from", p.From)
	}
	q.str("to", p.To)
	q.str("branch", p.Branch)
	q.str("currency", p.Currency)
	q.uint("as_of_seq", p.AsOfSeq)
	if p.IncludeZero {
		q.str("include_zero", "true")
	}
	return q
}

// ReportAmounts are an account's posted totals over some days, and its
// balance from them on its normal side.
type ReportAmounts struct {
	Debits  int64 `json:"debits"`
	Credits int64 `json:"credits"`
	Balance int64 `json:"balance"`
}

// ReportAccount places an account in a report; Depth is its level below
// the report's top.
type ReportAccount struct {
	Account       string      `json:"account"`
	Code          string      `json:"code,omitempty"`
	Type          AccountType `json:"type,omitempty"`
	Parent        string      `json:"parent,omitempty"`
	Depth         int         `json:"depth"`
	Currency      string      `json:"currency"`
	Exponent      int         `json:"exponent"`
	NormalBalance Direction   `json:"normal_balance"`
}

// TrialBalanceLine is one account in a trial balance. Rollup, for an
// account with children in the report, is its subtree's closing totals.
type TrialBalanceLine struct {
	ReportAccount
	Opening       ReportAmounts  `json:"opening"`
	Period        ReportAmounts  `json:"period"`
	Closing       ReportAmounts  `json:"closing"`
	DebitBalance  int64          `json:"debit_balance"`
	CreditBalance int64          `json:"credit_balance"`
	Rollup        *ReportAmounts `json:"rollup,omitempty"`
}

// TrialBalanceTotals adds up one currency's accounts; Balanced holds for
// the whole ledger.
type TrialBalanceTotals struct {
	Currency       string `json:"currency"`
	Exponent       int    `json:"exponent"`
	OpeningDebits  int64  `json:"opening_debits"`
	OpeningCredits int64  `json:"opening_credits"`
	PeriodDebits   int64  `json:"period_debits"`
	PeriodCredits  int64  `json:"period_credits"`
	DebitBalances  int64  `json:"debit_balances"`
	CreditBalances int64  `json:"credit_balances"`
	Balanced       bool   `json:"balanced"`
}

// ReportHeader says what a report covers. Closed is true when every day
// through To is in a closed period, so the figures can't change.
type ReportHeader struct {
	To       string `json:"to"`
	Branch   string `json:"branch,omitempty"`
	Currency string `json:"currency,omitempty"`
	AsOfSeq  uint64 `json:"as_of_seq"`
	Closed   bool   `json:"closed"`
}

// TrialBalance is every account's debits and credits, in chart order.
type TrialBalance struct {
	From string `json:"from,omitempty"`
	ReportHeader
	Accounts []TrialBalanceLine   `json:"accounts"`
	Totals   []TrialBalanceTotals `json:"totals"`
}

// ReportLine is one account in a financial statement: its own balance and
// its subtree's, both on its normal side.
type ReportLine struct {
	ReportAccount
	Balance int64  `json:"balance"`
	Rollup  *int64 `json:"rollup,omitempty"`
}

// ReportSection is the accounts of one type and their total on the type's
// normal side.
type ReportSection struct {
	Accounts []ReportLine `json:"accounts"`
	Total    int64        `json:"total"`
}

// BalanceSheetCurrency is one currency's balance sheet.
type BalanceSheetCurrency struct {
	Currency     string        `json:"currency"`
	Exponent     int           `json:"exponent"`
	Assets       ReportSection `json:"assets"`
	Liabilities  ReportSection `json:"liabilities"`
	Equity       ReportSection `json:"equity"`
	Earnings     int64         `json:"earnings"`
	Unclassified int64         `json:"unclassified"`
	Balanced     bool          `json:"balanced"`
}

// BalanceSheet is the position at the end of To, per currency.
type BalanceSheet struct {
	ReportHeader
	Currencies []BalanceSheetCurrency `json:"currencies"`
}

// IncomeStatementCurrency is one currency's revenue, expenses and net
// income over the period.
type IncomeStatementCurrency struct {
	Currency  string        `json:"currency"`
	Exponent  int           `json:"exponent"`
	Revenue   ReportSection `json:"revenue"`
	Expenses  ReportSection `json:"expenses"`
	NetIncome int64         `json:"net_income"`
}

// IncomeStatement is the period's revenue and expenses, per currency.
type IncomeStatement struct {
	From string `json:"from,omitempty"`
	ReportHeader
	Currencies []IncomeStatementCurrency `json:"currencies"`
}

// TrialBalance reads the trial balance p selects. It needs a key over the
// whole ledger.
func (c *Client) TrialBalance(ctx context.Context, p ReportParams, opts ...CallOption) (*TrialBalance, error) {
	return call[TrialBalance](ctx, c, c.get("/v1/reports/trial-balance", p.query(true).values(), opts))
}

// BalanceSheet reads the balance sheet at the end of p.To; p.From must be
// empty.
func (c *Client) BalanceSheet(ctx context.Context, p ReportParams, opts ...CallOption) (*BalanceSheet, error) {
	if p.From != "" {
		return nil, errors.New("ledgerd: a balance sheet takes no From: it counts every entry dated through To")
	}
	return call[BalanceSheet](ctx, c, c.get("/v1/reports/balance-sheet", p.query(false).values(), opts))
}

// IncomeStatement reads the revenue and expenses dated in p's period.
func (c *Client) IncomeStatement(ctx context.Context, p ReportParams, opts ...CallOption) (*IncomeStatement, error) {
	return call[IncomeStatement](ctx, c, c.get("/v1/reports/income-statement", p.query(true).values(), opts))
}
