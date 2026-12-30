package api

import (
	"testing"
)

// The chart of accounts over HTTP: a type implies the normal balance, a
// child takes its parent's type, an account with children shows their
// roll-up, and listings select by type, parent and code.
func TestChartOfAccountsOverHTTP(t *testing.T) {
	f := newFixture(t, nil)
	f.must(201, "POST", "/v1/accounts", `{"id":"assets","currency":"USD","type":"asset","code":"1000"}`)
	cash := f.must(201, "POST", "/v1/accounts", `{"id":"cash","currency":"USD","code":"1100","parent":"assets"}`)
	if cash["type"] != "asset" || cash["normal_balance"] != "debit" || cash["parent"] != "assets" || cash["code"] != "1100" || cash["rollup"] != nil {
		t.Fatalf("child %v", cash)
	}
	f.must(201, "POST", "/v1/accounts", `{"id":"bank","currency":"USD","code":"1200","parent":"assets"}`)
	f.must(201, "POST", "/v1/accounts", `{"id":"owner","currency":"USD","type":"equity","code":"3000"}`)
	for body, code := range map[string]string{
		`{"id":"x","currency":"USD"}`:                                    "invalid_argument",
		`{"id":"x","currency":"USD","type":"income"}`:                    "invalid_argument",
		`{"id":"x","currency":"USD","type":"asset","code":"1000"}`:       "already_exists",
		`{"id":"x","currency":"USD","parent":"nowhere"}`:                 "not_found",
		`{"id":"x","currency":"EUR","parent":"assets"}`:                  "currency_mismatch",
		`{"id":"x","currency":"USD","type":"expense","parent":"assets"}`: "invalid_argument",
	} {
		if r := f.call("POST", "/v1/accounts", body); r.code() != code {
			t.Errorf("%s: %d %s, want %s", body, r.status, r.body, code)
		}
	}
	f.must(201, "POST", "/v1/transfers", `{"currency":"USD","postings":[{"account":"cash","direction":"debit","amount":30},{"account":"owner","direction":"credit","amount":30}]}`)
	f.must(201, "POST", "/v1/transfers", `{"currency":"USD","postings":[{"account":"bank","direction":"debit","amount":12},{"account":"owner","direction":"credit","amount":12}]}`)
	a := f.must(200, "GET", "/v1/accounts/assets", "")
	r := a["rollup"].(map[string]any)
	if a["children"].(float64) != 2 || r["posted"].(float64) != 42 || r["debits_posted"].(float64) != 42 || a["balance"].(map[string]any)["posted"].(float64) != 0 {
		t.Fatalf("parent %v", a)
	}
	if r := f.must(200, "GET", "/v1/accounts/assets?as_of_seq=1", "")["rollup"].(map[string]any); r["posted"].(float64) != 30 {
		t.Fatalf("roll-up as of 1: %v", r)
	}
	list := func(q string) []string {
		var ids []string
		for _, x := range f.must(200, "GET", "/v1/accounts?"+q, "")["accounts"].([]any) {
			ids = append(ids, x.(map[string]any)["id"].(string))
		}
		return ids
	}
	for q, want := range map[string]string{"parent=assets": "[bank cash]", "type=asset": "[assets bank cash]", "code=3000": "[owner]", "type=equity&code=1000": "[]"} {
		if got := list(q); fmtIDs(got) != want {
			t.Errorf("%s: %v, want %s", q, got, want)
		}
	}
	if r := f.call("GET", "/v1/accounts?type=income", ""); r.code() != "invalid_argument" {
		t.Fatalf("bad type filter: %d %s", r.status, r.body)
	}
}

func fmtIDs(ids []string) string {
	s := "["
	for i, id := range ids {
		if i > 0 {
			s += " "
		}
		s += id
	}
	return s + "]"
}
