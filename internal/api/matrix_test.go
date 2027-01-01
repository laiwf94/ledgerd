package api

import (
	"context"
	"fmt"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/laiwf94/ledgerd/internal/ledger"
)

// permissionSets is every non-empty set of permissions, sixteen less one.
func permissionSets() [][]Permission {
	var out [][]Permission
	for mask := 1; mask < 1<<len(AllPermissions); mask++ {
		var set []Permission
		for i, p := range AllPermissions {
			if mask&(1<<i) != 0 {
				set = append(set, p)
			}
		}
		out = append(out, set)
	}
	return out
}

// TestPermissionMatrix calls every keyed route with a key holding each of
// the fifteen non-empty sets of permissions: a key gets past authorization
// exactly when its set holds the permission the route names, whatever else
// it holds, and a request with no key or an unknown key gets 401. A route
// without a case in routeCalls fails the test.
func TestPermissionMatrix(t *testing.T) {
	sets := permissionSets()
	secrets := make([]string, len(sets))
	f := newFixture(t, func(_ *ledger.Options, c *Config) {
		for i, set := range sets {
			secrets[i] = fmt.Sprintf("matrix-key-%02d-0123456789", i)
			c.Keys = append(c.Keys, KeySpec{ID: fmt.Sprint("set", i), Secret: secrets[i], Permissions: set})
		}
	})
	covered := map[string]bool{}
	for _, c := range routeCalls {
		covered[c.pattern] = true
	}
	for pattern, perm := range f.api.routes {
		if perm != "" && !covered[pattern] {
			t.Errorf("route %s (needs %s) has no case", pattern, perm)
		}
	}
	calls := 0
	for _, c := range routeCalls {
		method := c.pattern[:strings.IndexByte(c.pattern, ' ')]
		need := f.api.routes[c.pattern]
		for i, set := range sets {
			holds := false
			for _, p := range set {
				holds = holds || p == need
			}
			r := f.call(method, c.path, c.body, bearer(secrets[i])...)
			calls++
			denied := r.status == 403 && r.code() == "permission_denied" && strings.Contains(string(r.body), "lacks the "+string(need)+" permission")
			if denied == holds || r.status == 401 {
				t.Errorf("%s with a key holding %v: %d %s", c.pattern, set, r.status, r.body)
			}
		}
		for _, h := range [][]string{{"Authorization", ""}, bearer("not-a-key-0123456789")} {
			if r := f.call(method, c.path, c.body, h...); r.status != 401 || r.code() != "unauthenticated" {
				t.Errorf("%s with %v: %d %s", c.pattern, h, r.status, r.body)
			}
		}
	}
	t.Logf("%d routes x %d permission sets = %d calls", len(routeCalls), len(sets), calls)
}

// scopeCall is one request a key scoped to t1: makes, and the status it
// must get.
type scopeCall struct {
	path, body string
	status     int
}

// scopeCase gives a route the calls a key scoped to t1: makes inside its
// scope, which must succeed, and outside it, which must be refused before
// the ledger sees anything. Routes over every account have no calls inside.
type scopeCase struct {
	pattern string
	in      []scopeCall
	out     []scopeCall
}

// scopeCases builds the cases against the data scopeFixture writes, whose
// transfer IDs it is given.
func scopeCases(ids map[string]string) []scopeCase {
	acct := func(id string) string {
		return `{"id":"` + id + `","currency":"USD","normal_balance":"debit"}`
	}
	move := func(from, to, extra string) string {
		return `{"currency":"USD","postings":[{"account":"` + from + `","direction":"debit","amount":1},{"account":"` + to + `","direction":"credit","amount":1}]` + extra + `}`
	}
	cond := `"condition":{"field":"available","operator":"less_than","value":0}`
	limit := `{"kind":"overdraft","amount":10}`
	in := func(path, body string, status int) []scopeCall { return []scopeCall{{path, body, status}} }
	forbidden := func(paths ...string) []scopeCall {
		var out []scopeCall
		for _, p := range paths {
			out = append(out, scopeCall{p, "", 403})
		}
		return out
	}
	accountPaths := func(suffix string) []string {
		return []string{"/v1/accounts/t2:a" + suffix, "/v1/accounts/t2:none" + suffix, "/v1/accounts/float" + suffix, "/v1/accounts/t1" + suffix}
	}
	// A transfer out of scope, one with one posting out, and the pending
	// transfers among them, answer as if they did not exist.
	hiddenTransfers := func(op, body string, pending bool) []scopeCall {
		keys := []string{"x2", "xm"}
		if pending {
			keys = []string{"p2", "pm"}
		}
		var out []scopeCall
		for _, k := range keys {
			out = append(out, scopeCall{"/v1/transfers/" + ids[k] + op, body, 404})
		}
		return out
	}
	return []scopeCase{
		{"GET /metrics", nil, forbidden("/metrics")},
		{"POST /v1/accounts", in("/v1/accounts", acct("t1:new"), 201),
			[]scopeCall{{"/v1/accounts", acct("t2:new"), 403}, {"/v1/accounts", acct("t1"), 403}}},
		{"GET /v1/accounts", in("/v1/accounts?prefix=t1:", "", 200), forbidden("/v1/accounts", "/v1/accounts?prefix=t2:", "/v1/accounts?prefix=t")},
		{"GET /v1/accounts/{id}", in("/v1/accounts/t1:a", "", 200), forbidden(accountPaths("")...)},
		{"GET /v1/accounts/{id}/statement", in("/v1/accounts/t1:a/statement", "", 200), forbidden(accountPaths("/statement")...)},
		{"POST /v1/accounts/{id}/reconcile", in("/v1/accounts/t1:b/reconcile", "csv", 200), forbidden("/v1/accounts/float/reconcile")},
		{"POST /v1/accounts/{id}/freeze", in("/v1/accounts/t1:b/freeze", "", 200), forbidden(accountPaths("/freeze")...)},
		{"POST /v1/accounts/{id}/unfreeze", in("/v1/accounts/t1:f/unfreeze", "", 200), forbidden("/v1/accounts/t2:f/unfreeze", "/v1/accounts/t2:none/unfreeze")},
		{"POST /v1/accounts/{id}/close", in("/v1/accounts/t1:z/close", "", 200), forbidden(accountPaths("/close")...)},
		{"POST /v1/accounts/{id}/limits", in("/v1/accounts/t1:a/limits", limit, 200),
			[]scopeCall{{"/v1/accounts/t2:a/limits", limit, 403}, {"/v1/accounts/t2:none/limits", limit, 403}}},
		{"GET /v1/accounts/{id}/limits", in("/v1/accounts/t1:a/limits", "", 200), forbidden(accountPaths("/limits")...)},
		{"POST /v1/transfers", in("/v1/transfers", move("t1:a", "t1:b", ""), 201), []scopeCall{
			{"/v1/transfers", move("t1:a", "float", ""), 403},
			{"/v1/transfers", move("t2:a", "t1:b", ""), 403},
			{"/v1/transfers", move("t1:a", "t1:b", `,"preconditions":[{"account":"t2:a","version":0}]`), 403},
		}},
		{"POST /v1/transfers/batch", in("/v1/transfers/batch", `{"transfers":[`+move("t1:a", "t1:b", "")+`]}`, 201), []scopeCall{
			{"/v1/transfers/batch", `{"transfers":[` + move("t1:a", "t1:b", "") + "," + move("t1:a", "float", "") + `]}`, 403},
		}},
		{"GET /v1/transfers", in("/v1/transfers?account=t1:b", "", 200), forbidden("/v1/transfers", "/v1/transfers?account=float")},
		{"POST /v1/scheduled-transfers", in("/v1/scheduled-transfers", `{"execute_at":"2030-04-01T00:00:00Z","transfer":`+move("t1:a", "t1:b", "")+`}`, 201), []scopeCall{
			{"/v1/scheduled-transfers", `{"execute_at":"2030-04-01T00:00:00Z","transfer":` + move("t1:a", "float", "") + `}`, 403},
			{"/v1/scheduled-transfers", `{"execute_at":"2030-04-01T00:00:00Z","transfer":` + move("t1:a", "t1:b", `,"preconditions":[{"account":"t2:a","version":0}]`) + `}`, 403},
		}},
		{"GET /v1/scheduled-transfers", in("/v1/scheduled-transfers?account=t1:a", "", 200),
			forbidden("/v1/scheduled-transfers", "/v1/scheduled-transfers?account=float", "/v1/scheduled-transfers?state=scheduled")},
		{"GET /v1/scheduled-transfers/{id}", in("/v1/scheduled-transfers/"+ids["s1"], "", 200),
			[]scopeCall{{"/v1/scheduled-transfers/" + ids["s2"], "", 404}, {"/v1/scheduled-transfers/" + ids["sm"], "", 404}}},
		{"POST /v1/scheduled-transfers/{id}/cancel", in("/v1/scheduled-transfers/"+ids["s1"]+"/cancel", "", 200),
			[]scopeCall{{"/v1/scheduled-transfers/" + ids["s2"] + "/cancel", "", 404}, {"/v1/scheduled-transfers/" + ids["sm"] + "/cancel", "", 404}}},
		{"GET /v1/transfers/{id}", in("/v1/transfers/"+ids["x1"], "", 200), hiddenTransfers("", "", false)},
		{"GET /v1/entries", in("/v1/entries?account=t1:a", "", 200),
			forbidden("/v1/entries", "/v1/entries?account=t2:a", "/v1/entries?account=t1:a&alerts=include", "/v1/entries?account=t1:a&alerts=include&alert_account=float")},
		{"GET /v1/entries/stream", in("/v1/entries/stream?account=t1:a", "", 200), forbidden("/v1/entries/stream", "/v1/entries/stream?account=float")},
		{"POST /v1/transfers/{id}/post", in("/v1/transfers/"+ids["p1"]+"/post", "", 200), hiddenTransfers("/post", "", true)},
		{"POST /v1/transfers/{id}/void", in("/v1/transfers/"+ids["p1"]+"/void", "", 200), hiddenTransfers("/void", "", true)},
		{"POST /v1/transfers/{id}/increase", in("/v1/transfers/"+ids["p1"]+"/increase", `{"amount":1}`, 200), hiddenTransfers("/increase", `{"amount":1}`, true)},
		{"POST /v1/transfers/{id}/extend", in("/v1/transfers/"+ids["p1"]+"/extend", `{"timeout_seconds":172800}`, 200), hiddenTransfers("/extend", `{"timeout_seconds":60}`, true)},
		{"POST /v1/transfers/{id}/reverse", in("/v1/transfers/"+ids["x1"]+"/reverse", "", 201), hiddenTransfers("/reverse", "", false)},
		{"GET /v1/export", nil, forbidden("/v1/export")},
		{"GET /v1/export/key", in("/v1/export/key", "", 200), nil},
		{"GET /v1/replication/segments", nil, forbidden("/v1/replication/segments")},
		{"GET /v1/replication/segments/{first}", nil, forbidden("/v1/replication/segments/1")},
		{"GET /v1/replication/snapshot", nil, forbidden("/v1/replication/snapshot")},
		{"POST /v1/replication/fence", nil, []scopeCall{{"/v1/replication/fence", `{"epoch":1}`, 403}}},
		{"POST /v1/webhooks", nil, []scopeCall{{"/v1/webhooks", `{"url":"http://127.0.0.1:1/hook"}`, 403}}},
		{"GET /v1/webhooks", nil, forbidden("/v1/webhooks")},
		{"GET /v1/webhooks/{id}", nil, forbidden("/v1/webhooks/w1")},
		{"DELETE /v1/webhooks/{id}", nil, forbidden("/v1/webhooks/w1")},
		{"POST /v1/webhooks/{id}/replay", nil, []scopeCall{{"/v1/webhooks/w1/replay", `{}`, 403}}},
		{"POST /v1/balance-monitors", in("/v1/balance-monitors", `{"id":"m3","account":"t1:a",`+cond+`}`, 201),
			[]scopeCall{{"/v1/balance-monitors", `{"id":"m4","account":"float",` + cond + `}`, 403}}},
		{"GET /v1/balance-monitors", in("/v1/balance-monitors?account=t1:a", "", 200), forbidden("/v1/balance-monitors", "/v1/balance-monitors?account=float")},
		{"GET /v1/balance-monitors/{id}", in("/v1/balance-monitors/m1", "", 200), []scopeCall{{"/v1/balance-monitors/m2", "", 404}}},
		{"DELETE /v1/balance-monitors/{id}", in("/v1/balance-monitors/m1", "", 200), []scopeCall{{"/v1/balance-monitors/m2", "", 404}}},
		{"GET /v1/balance-alerts", in("/v1/balance-alerts?account=t1:a", "", 200), forbidden("/v1/balance-alerts", "/v1/balance-alerts?account=float")},
		{"POST /v1/periods/close", nil, []scopeCall{{"/v1/periods/close", `{"through":"2030-02-01"}`, 403}}},
		{"GET /v1/periods", in("/v1/periods", "", 200), nil},
		{"GET /v1/reports/trial-balance", nil, forbidden("/v1/reports/trial-balance", "/v1/reports/trial-balance?branch=t1:a")},
		{"GET /v1/reports/balance-sheet", nil, forbidden("/v1/reports/balance-sheet", "/v1/reports/balance-sheet?branch=t1:a")},
		{"GET /v1/reports/income-statement", nil, forbidden("/v1/reports/income-statement", "/v1/reports/income-statement?branch=t1:a")},
		{"GET /v1/reconciliations", in("/v1/reconciliations?account=t1:b", "", 200), forbidden("/v1/reconciliations", "/v1/reconciliations?account=float")},
		{"GET /v1/reconciliations/{id}", in("/v1/reconciliations/r1", "", 200), []scopeCall{{"/v1/reconciliations/r2", "", 404}}},
		{"GET /v1/reconciliations/breaks/aging", in("/v1/reconciliations/breaks/aging?account=t1:b", "", 200),
			forbidden("/v1/reconciliations/breaks/aging", "/v1/reconciliations/breaks/aging?account=float")},
		{"POST /v1/reconciliations/{id}/confirm", in("/v1/reconciliations/r1/confirm", `{"all":true}`, 200),
			[]scopeCall{{"/v1/reconciliations/r2/confirm", `{"all":true}`, 404}}},
		{"POST /v1/reconciliations/{id}/reopen", in("/v1/reconciliations/r1/reopen", `{"all":true}`, 200),
			[]scopeCall{{"/v1/reconciliations/r2/reopen", `{"all":true}`, 404}}},
		{"GET /v1/admin/invariants", nil, forbidden("/v1/admin/invariants")},
		{"POST /v1/admin/keys/reload", nil, forbidden("/v1/admin/keys/reload")},
		{"POST /v1/admin/promote", nil, forbidden("/v1/admin/promote")},
		{"POST /v1/admin/backup", nil, forbidden("/v1/admin/backup")},
	}
}

// scopeFixture holds accounts, transfers, monitors and reconciliation runs
// in and out of the scope t1:, written with an unscoped key. It returns
// the transfer IDs by name: x1 posted in scope, x2 posted out of it, xm
// posted with one posting out, and p1, p2 and pm the same pending.
func scopeFixture(t *testing.T) (*fixture, map[string]string) {
	f := keyFixture(t)
	for _, a := range []string{"t1:a", "t1:f", "t1:z", "t2:a", "t2:f"} {
		f.must(201, "POST", "/v1/accounts", `{"id":"`+a+`","currency":"USD","normal_balance":"debit"}`)
	}
	for _, a := range []string{"t1:b", "float"} {
		f.must(201, "POST", "/v1/accounts", `{"id":"`+a+`","currency":"USD","normal_balance":"credit"}`)
	}
	f.must(200, "POST", "/v1/accounts/t1:f/freeze", "")
	f.must(200, "POST", "/v1/accounts/t2:f/freeze", "")
	move := func(from, to string, pending bool) string {
		return f.must(201, "POST", "/v1/transfers", fmt.Sprintf(
			`{"currency":"USD","pending":%v,"postings":[{"account":%q,"direction":"debit","amount":5},{"account":%q,"direction":"credit","amount":5}]}`,
			pending, from, to))["id"].(string)
	}
	ids := map[string]string{
		"x1": move("t1:a", "t1:b", false), "x2": move("t2:a", "float", false), "xm": move("t1:a", "float", false),
		"p1": move("t1:a", "t1:b", true), "p2": move("t2:a", "float", true), "pm": move("t1:a", "float", true),
	}
	sched := func(from, to string) string {
		return f.must(201, "POST", "/v1/scheduled-transfers", fmt.Sprintf(
			`{"execute_at":"2030-04-01T00:00:00Z","transfer":{"currency":"USD","postings":[{"account":%q,"direction":"debit","amount":5},{"account":%q,"direction":"credit","amount":5}]}}`,
			from, to))["id"].(string)
	}
	ids["s1"], ids["s2"], ids["sm"] = sched("t1:a", "t1:b"), sched("t2:a", "float"), sched("t1:a", "float")
	cond := `"condition":{"field":"available","operator":"less_than","value":0}`
	f.must(201, "POST", "/v1/balance-monitors", `{"id":"m1","account":"t1:a",`+cond+`}`)
	f.must(201, "POST", "/v1/balance-monitors", `{"id":"m2","account":"float",`+cond+`}`)
	stmt := reconHeader + "s1,2030-03-01,0.05,USD,\n"
	for run, acct := range map[string]string{"r1": "t1:b", "r2": "float"} {
		if r := f.call("POST", "/v1/accounts/"+acct+"/reconcile?save=true&id="+run, stmt, "Content-Type", "text/csv"); r.status != 201 {
			t.Fatalf("reconcile %s: %d %s", acct, r.status, r.body)
		}
	}
	return f, ids
}

// TestScopeMatrix runs a key holding every permission but scoped to t1:
// against every keyed route. Each route must have a case. Every call
// outside the scope is refused (403 permission_denied, or for an object
// named by its own ID the ledger's own 404, byte for byte as for an ID
// that does not exist) and leaves the log where it was; then every call
// inside the scope succeeds, so the refusals are the scope's doing. Each
// route runs on a fresh ledger.
func TestScopeMatrix(t *testing.T) {
	_, ids := scopeFixture(t)
	cases := scopeCases(ids)
	keyed := map[string]bool{}
	for _, c := range routeCalls {
		keyed[c.pattern] = true
	}
	covered := map[string]bool{}
	for _, c := range cases {
		if !keyed[c.pattern] {
			t.Errorf("case for %s, which is not a keyed route", c.pattern)
		}
		if covered[c.pattern] {
			t.Errorf("two cases for %s", c.pattern)
		}
		covered[c.pattern] = true
		// The export key is the public key that checks an export, and
		// the closed periods are the days no entry may be dated in; they
		// name no account, so every key may read them.
		if len(c.out) == 0 && c.pattern != "GET /v1/export/key" && c.pattern != "GET /v1/periods" {
			t.Errorf("%s has no call outside the scope", c.pattern)
		}
	}
	for pattern, perm := range keyFixture(t).api.routes {
		if perm != "" && !covered[pattern] {
			t.Errorf("route %s has no scope case", pattern)
		}
	}
	var refused, admitted int
	for _, c := range cases {
		t.Run(strings.NewReplacer("/", "_", " ", "_").Replace(c.pattern), func(t *testing.T) {
			f, ids := scopeFixture(t)
			c := scopeCases(ids)[indexOf(cases, c.pattern)]
			method := c.pattern[:strings.IndexByte(c.pattern, ' ')]
			call := func(sc scopeCall) resp {
				h := bearer(tenantKey)
				body := sc.body
				if body == "csv" {
					body = reconHeader + "s1,2030-03-01,0.05,USD,\n"
					h = append(h, "Content-Type", "text/csv")
				}
				return f.call(method, sc.path, body, h...)
			}
			head := f.l.Head()
			for _, sc := range c.out {
				r := call(sc)
				refused++
				switch sc.status {
				case 403:
					if r.status != 403 || r.code() != "permission_denied" || !strings.Contains(string(r.body), "API key tenant") {
						t.Errorf("%s %s: %d %s, want 403 for the scope", method, sc.path, r.status, r.body)
					}
				case 404:
					id := strings.Split(strings.TrimPrefix(sc.path, "/v1/"), "/")[1]
					none := call(scopeCall{strings.Replace(sc.path, id, "no-such-id", 1), sc.body, 404})
					want := strings.ReplaceAll(string(none.body), "no-such-id", id)
					if r.status != 404 || none.status != 404 || stripRequestID(string(r.body)) != stripRequestID(want) {
						t.Errorf("%s %s: %d %s, want the 404 of a missing ID: %s", method, sc.path, r.status, r.body, want)
					}
				default:
					t.Fatalf("bad case %+v", sc)
				}
				if f.l.Head() != head {
					t.Fatalf("%s %s reached the ledger", method, sc.path)
				}
			}
			for _, sc := range c.in {
				admitted++
				if strings.HasPrefix(sc.path, "/v1/entries/stream") {
					// The stream never ends: its status is all there is to see.
					res := openStatus(t, f.srv.URL+sc.path, tenantKey)
					if res != sc.status {
						t.Errorf("%s %s inside the scope: %d, want %d", method, sc.path, res, sc.status)
					}
					continue
				}
				if r := call(sc); r.status != sc.status {
					t.Errorf("%s %s inside the scope: %d %s, want %d", method, sc.path, r.status, r.body, sc.status)
				}
			}
		})
	}
	t.Logf("%d routes: %d calls outside the scope refused, %d inside admitted", len(cases), refused, admitted)
}

// openStatus opens a request that may never end and returns its status.
func openStatus(t *testing.T, url, secret string) int {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	req, _ := http.NewRequestWithContext(ctx, "GET", url, nil)
	req.Header.Set("Authorization", "Bearer "+secret)
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	res.Body.Close()
	return res.StatusCode
}

func indexOf(cases []scopeCase, pattern string) int {
	for i, c := range cases {
		if c.pattern == pattern {
			return i
		}
	}
	return -1
}

// stripRequestID drops the request ID an error body carries, which differs
// between any two requests.
func stripRequestID(body string) string {
	if i := strings.Index(body, `"request_id":"`); i >= 0 {
		if j := strings.IndexByte(body[i+14:], '"'); j >= 0 {
			return body[:i] + body[i+14+j+1:]
		}
	}
	return body
}
