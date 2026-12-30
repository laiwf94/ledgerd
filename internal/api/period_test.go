package api

import (
	"testing"
	"time"
)

// Dated transfers, closing a period, late entries refused or moved into
// the open period, and balances as recorded and as effective, over HTTP.
// The fixture's clock starts at 2030-03-01T09:00:00Z.
func TestPeriodsOverHTTP(t *testing.T) {
	f := newFixture(t, nil)
	f.must(201, "POST", "/v1/accounts", `{"id":"cash","currency":"USD","type":"asset"}`)
	f.must(201, "POST", "/v1/accounts", `{"id":"sales","currency":"USD","type":"revenue"}`)
	move := func(amount, extra string) string {
		return `{"currency":"USD","postings":[{"account":"cash","direction":"debit","amount":` + amount +
			`},{"account":"sales","direction":"credit","amount":` + amount + `}]` + extra + `}`
	}
	f.must(201, "POST", "/v1/transfers", move("100", ""))
	f.clock.Advance(time.Hour)
	back := f.must(201, "POST", "/v1/transfers", move("40", `,"effective_at":"2030-02-27T15:00:00+01:00"`))
	if back["effective_at"] != "2030-02-27T14:00:00Z" || back["value_date"] != "2030-02-27" || back["adjusted_from"] != nil {
		t.Fatalf("dated transfer %v", back)
	}
	for body, code := range map[string]string{
		move("1", `,"value_date":"2030-02-30"`):                "invalid_argument",
		move("1", `,"effective_at":"yesterday"`):               "invalid_argument",
		move("1", `,"pending":true,"value_date":"2030-02-27"`): "invalid_argument",
		move("1", `,"value_date":"2030-02-27","bogus":true`):   "invalid_argument",
	} {
		if r := f.call("POST", "/v1/transfers", body); r.code() != code {
			t.Errorf("%s: %d %s, want %s", body, r.status, r.body, code)
		}
	}

	// Close February; today has not ended.
	if r := f.call("POST", "/v1/periods/close", `{"through":"2030-03-01"}`); r.status != 400 || r.code() != "invalid_argument" {
		t.Fatalf("closing today: %d %s", r.status, r.body)
	}
	p := f.must(200, "POST", "/v1/periods/close", `{"through":"2030-02-28","reason":"February"}`, idempotencyHeader, "close-feb")
	if p["through"] != "2030-02-28" || p["reason"] != "February" || p["seq"] != float64(2) {
		t.Fatalf("close %v", p)
	}
	if r := f.call("POST", "/v1/periods/close", `{"through":"2030-02-28","reason":"February"}`, idempotencyHeader, "close-feb"); r.status != 200 ||
		r.header.Get(replayedHeader) != "true" {
		t.Fatalf("replayed close: %d %v", r.status, r.header)
	}
	if r := f.call("POST", "/v1/periods/close", `{"through":"2030-02-27"}`); r.status != 409 || r.code() != "invalid_state" {
		t.Fatalf("closing backwards: %d %s", r.status, r.body)
	}
	ps := f.must(200, "GET", "/v1/periods", "")
	if ps["open_from"] != "2030-03-01" || len(ps["closed"].([]any)) != 1 {
		t.Fatalf("periods %v", ps)
	}

	// A late entry is refused, or moved when it asks.
	if r := f.call("POST", "/v1/transfers", move("5", `,"value_date":"2030-02-14"`)); r.status != 409 || r.code() != "period_closed" {
		t.Fatalf("late entry: %d %s", r.status, r.body)
	}
	moved := f.must(201, "POST", "/v1/transfers", move("5", `,"value_date":"2030-02-14","next_open_period":true`))
	if moved["value_date"] != "2030-03-01" || moved["adjusted_from"] != "2030-02-14" || moved["effective_at"] != "2030-03-01T10:00:00Z" {
		t.Fatalf("moved %v", moved)
	}
	rev := f.must(201, "POST", "/v1/transfers/"+back["id"].(string)+"/reverse", `{"amount":10,"value_date":"2030-03-02"}`)
	if rev["value_date"] != "2030-03-02" || rev["reverses"] != back["id"] {
		t.Fatalf("dated reversal %v", rev)
	}
	if r := f.call("POST", "/v1/transfers/"+back["id"].(string)+"/reverse", `{"amount":1,"value_date":"2030-02-02"}`); r.code() != "period_closed" {
		t.Fatalf("late reversal: %d %s", r.status, r.body)
	}
	entries := f.must(200, "GET", "/v1/entries?account=cash", "")["entries"].([]any)
	if e := entries[1].(map[string]any); e["value_date"] != "2030-02-27" || e["effective_at"] != "2030-02-27T14:00:00Z" {
		t.Fatalf("entry %v", e)
	}
	if e := entries[0].(map[string]any); e["value_date"] != nil {
		t.Fatalf("undated entry %v", e)
	}

	posted := func(q string) float64 {
		t.Helper()
		return f.must(200, "GET", "/v1/accounts/cash"+q, "")["balance"].(map[string]any)["posted"].(float64)
	}
	for q, want := range map[string]float64{
		"":                                   100 + 40 + 5 - 10,
		"?effective_at=2030-02-28":           40,
		"?effective_at=2030-03-01T08:59:59Z": 40,
		"?effective_at=2030-03-01T09:00:00Z": 100 + 40,
		"?recorded_at=2030-03-01T09:30:00Z":  100,
		"?recorded_at=2030-03-01T09:30:00Z&effective_at=2030-02-28": 0,
		"?as_of_seq=2&effective_at=2030-02-28":                      40,
		"?effective_at=2030-03-03":                                  100 + 40 + 5 - 10,
	} {
		if got := posted(q); got != want {
			t.Errorf("%s: posted %v, want %v", q, got, want)
		}
	}
	a := f.must(200, "GET", "/v1/accounts/cash?effective_at=2030-02-28", "")
	if a["effective_at"] != "2030-02-28T00:00:00Z" || a["as_of_seq"] != float64(4) {
		t.Fatalf("bi-temporal read %v", a)
	}
	for _, q := range []string{"?effective_at=soon", "?recorded_at=2030-13-01", "?as_of_seq=1&recorded_at=2030-03-01", "?effective_at=1960-01-01"} {
		if r := f.call("GET", "/v1/accounts/cash"+q, ""); r.status != 400 {
			t.Errorf("%s: %d %s", q, r.status, r.body)
		}
	}
}
