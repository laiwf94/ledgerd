package api

import (
	"encoding/json"
	"strconv"
	"testing"
	"time"

	"github.com/laiwf94/ledgerd/internal/ledger"
)

// Reports over HTTP: a month of February, a close, a late entry moved into
// March, and the three reports with their parameters. The fixture's clock
// starts at 2030-03-01T09:00:00Z.
func TestReportsOverHTTP(t *testing.T) {
	f := newFixture(t, nil)
	for _, a := range []string{
		`{"id":"assets","currency":"USD","type":"asset","code":"1000"}`,
		`{"id":"cash","currency":"USD","code":"1100","parent":"assets"}`,
		`{"id":"bank","currency":"USD","code":"1200","parent":"assets"}`,
		`{"id":"capital","currency":"USD","type":"equity","code":"3000"}`,
		`{"id":"sales","currency":"USD","type":"revenue","code":"4000"}`,
		`{"id":"costs","currency":"USD","type":"expense","code":"5000"}`,
		`{"id":"idle","currency":"USD","type":"asset","code":"1900"}`,
	} {
		f.must(201, "POST", "/v1/accounts", a)
	}
	move := func(dr, cr string, amount int, day string) {
		t.Helper()
		f.must(201, "POST", "/v1/transfers", `{"currency":"USD","value_date":"`+day+`","next_open_period":true,"postings":[`+
			`{"account":"`+dr+`","direction":"debit","amount":`+strconv.Itoa(amount)+`},{"account":"`+cr+`","direction":"credit","amount":`+strconv.Itoa(amount)+`}]}`)
	}
	move("bank", "capital", 5000, "2030-02-01")
	move("cash", "sales", 1200, "2030-02-10")
	move("costs", "bank", 300, "2030-02-20")
	f.must(200, "POST", "/v1/periods/close", `{"through":"2030-02-28"}`)
	move("costs", "cash", 50, "2030-02-25") // late: moved to 2030-03-01
	move("bank", "cash", 1000, "2030-03-01")
	f.clock.Advance(48 * time.Hour)

	get := func(path string, v any) {
		t.Helper()
		r := f.call("GET", path, "")
		if r.status != 200 {
			t.Fatalf("%s: %d %s", path, r.status, r.body)
		}
		if err := json.Unmarshal(r.body, v); err != nil {
			t.Fatal(err)
		}
	}
	var feb ledger.TrialBalance
	get("/v1/reports/trial-balance?from=2030-02-01&to=2030-02-28", &feb)
	if !feb.Closed || len(feb.Accounts) != 6 || len(feb.Totals) != 1 || !feb.Totals[0].Balanced || feb.Totals[0].PeriodDebits != 6500 {
		t.Fatalf("February %+v", feb)
	}
	if a := feb.Accounts[0]; a.Account != "assets" || a.Rollup == nil || a.Rollup.Balance != 5900 || feb.Accounts[1].Depth != 1 {
		t.Fatalf("February assets %+v", feb.Accounts[:2])
	}
	var tb ledger.TrialBalance
	get("/v1/reports/trial-balance?from=2030-03-01&include_zero=true", &tb)
	if tb.Closed || tb.To != "2030-03-03" || len(tb.Accounts) != 7 {
		t.Fatalf("March %+v", tb)
	}
	for _, ln := range tb.Accounts {
		if ln.Account == "cash" && (ln.Opening.Balance != 1200 || ln.Period.Balance != -1050 || ln.CreditBalance != 0 || ln.DebitBalance != 150) {
			t.Fatalf("cash in March %+v", ln)
		}
	}
	var br ledger.TrialBalance
	get("/v1/reports/trial-balance?branch=assets&as_of_seq=1", &br)
	if br.Branch != "assets" || br.AsOfSeq != 1 || len(br.Accounts) != 2 || br.Accounts[1].Account != "bank" {
		t.Fatalf("branch %+v", br)
	}

	var bs ledger.BalanceSheet
	get("/v1/reports/balance-sheet?to=2030-02-28", &bs)
	if len(bs.Currencies) != 1 || !bs.Closed {
		t.Fatalf("balance sheet %+v", bs)
	}
	if c := bs.Currencies[0]; c.Assets.Total != 5900 || c.Equity.Total != 5000 || c.Earnings != 900 || !c.Balanced {
		t.Fatalf("balance sheet %+v", c)
	}
	var is ledger.IncomeStatement
	get("/v1/reports/income-statement?from=2030-03-01&currency=USD", &is)
	if len(is.Currencies) != 1 || is.Currencies[0].NetIncome != -50 || is.Currency != "USD" {
		t.Fatalf("income statement %+v", is)
	}

	for path, code := range map[string]string{
		"/v1/reports/trial-balance?from=2030-02-30":               "invalid_argument",
		"/v1/reports/trial-balance?from=2030-03-02&to=2030-03-01": "invalid_argument",
		"/v1/reports/trial-balance?to=":                           "invalid_argument",
		"/v1/reports/trial-balance?include_zero=yes":              "invalid_argument",
		"/v1/reports/trial-balance?as_of_seq=99":                  "invalid_argument",
		"/v1/reports/trial-balance?currency=dollars":              "invalid_argument",
		"/v1/reports/trial-balance?branch=a/b":                    "invalid_argument",
		"/v1/reports/trial-balance?branch=nobody":                 "not_found",
		"/v1/reports/trial-balance?to=2030-03-01&to=2030-03-02":   "invalid_argument",
		"/v1/reports/trial-balance?sort=code":                     "invalid_argument",
		"/v1/reports/balance-sheet?from=2030-02-01":               "invalid_argument",
		"/v1/reports/income-statement?branch=":                    "invalid_argument",
	} {
		if r := f.call("GET", path, ""); r.code() != code {
			t.Errorf("%s: %d %s, want %s", path, r.status, r.body, code)
		}
	}
}
