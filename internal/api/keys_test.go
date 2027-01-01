package api

import (
	"errors"
	"fmt"
	"io/fs"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/laiwf94/ledgerd/internal/ledger"
)

func TestParseKeyFile(t *testing.T) {
	good := `{"keys":[{"id":"ops","secret":"ops-secret-0123456789","permissions":["read","write","reconcile","admin"]},
		{"id":"reports.eu","secret":"reports-secret-0123456","permissions":["read"],"accounts":["merchant:eu:","fees"]}]}`
	keys, err := ParseKeyFile(strings.NewReader(good))
	if err != nil {
		t.Fatal(err)
	}
	if len(keys) != 2 || keys[1].ID != "reports.eu" || !slices.Equal(keys[1].Accounts, []string{"merchant:eu:", "fees"}) {
		t.Fatalf("parsed %+v", keys)
	}
	key := func(id, secret, perms, accounts string) string {
		return fmt.Sprintf(`{"id":%q,"secret":%q,"permissions":[%s],"accounts":[%s]}`, id, secret, perms, accounts)
	}
	ok := key("a", "aaaaaaaaaaaaaaaa", `"read"`, "")
	cases := map[string]string{
		"not valid":               `{"keys":`,
		`unknown field "acounts"`: `{"keys":[{"id":"a","secret":"aaaaaaaaaaaaaaaa","permissions":["read"],"acounts":["x"]}]}`,
		"single JSON object":      `{"keys":[` + ok + `]} {}`,
		"has no keys":             `{"keys":[]}`,
		"not a valid key id":      `{"keys":[` + key("-a", "aaaaaaaaaaaaaaaa", `"read"`, "") + `]}`,
		"used twice":              `{"keys":[` + ok + "," + key("a", "bbbbbbbbbbbbbbbb", `"read"`, "") + `]}`,
		"at least 16":             `{"keys":[` + key("a", "short", `"read"`, "") + `]}`,
		"same secret":             `{"keys":[` + ok + "," + key("b", "aaaaaaaaaaaaaaaa", `"read"`, "") + `]}`,
		"has no permissions":      `{"keys":[` + key("a", "aaaaaaaaaaaaaaaa", "", "") + `]}`,
		`unknown permission "x"`:  `{"keys":[` + key("a", "aaaaaaaaaaaaaaaa", `"x"`, "") + `]}`,
		"given twice":             `{"keys":[` + key("a", "aaaaaaaaaaaaaaaa", `"read","read"`, "") + `]}`,
		"valid account id":        `{"keys":[` + key("a", "aaaaaaaaaaaaaaaa", `"read"`, `""`) + `]}`,
		"prefix m: is given":      `{"keys":[` + key("a", "aaaaaaaaaaaaaaaa", `"read"`, `"m:","m:"`) + `]}`,
		"larger than":             `{"keys":[` + strings.Repeat(" ", MaxKeyFileBytes) + `]}`,
	}
	for want, file := range cases {
		if _, err := ParseKeyFile(strings.NewReader(file)); err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("want %q, got %v", want, err)
		}
	}
	many := make([]KeySpec, MaxKeys+1)
	for i := range many {
		many[i] = KeySpec{ID: fmt.Sprint("k", i), Secret: fmt.Sprintf("secret-%016d", i), Permissions: []Permission{PermRead}}
	}
	if err := CheckKeys(many, ""); err == nil {
		t.Error("more than MaxKeys accepted")
	}
	if err := CheckKeys(keys, "ops-secret-0123456789"); err == nil || !strings.Contains(err.Error(), "differ") {
		t.Errorf("admin token equal to a key: %v", err)
	}
	if err := CheckSecrets([]string{"ops-secret-0123456789"}, keys, ""); err == nil {
		t.Error("an env key equal to a file key was accepted")
	}
	if err := CheckSecrets(nil, nil, ""); err == nil {
		t.Error("no keys accepted")
	}
	if env := EnvKeys([]string{apiKey, otherKey}); env[1].ID != "env-2" || len(env[1].Permissions) != len(AllPermissions) || env[1].Accounts != nil {
		t.Fatalf("env keys: %+v", env)
	}
}

func TestKeyPrefixLimit(t *testing.T) {
	key := func(n int) []KeySpec {
		prefixes := make([]string, n)
		for i := range prefixes {
			prefixes[i] = fmt.Sprintf("tenant%d:", i)
		}
		return []KeySpec{{ID: "scoped", Secret: "scoped-secret-0123456789", Permissions: []Permission{PermRead}, Accounts: prefixes}}
	}
	if err := CheckKeys(key(MaxKeyPrefixes), ""); err != nil {
		t.Fatalf("%d prefixes refused: %v", MaxKeyPrefixes, err)
	}
	err := CheckKeys(key(MaxKeyPrefixes+1), "")
	if want := fmt.Sprintf("key scoped: at most %d account prefixes", MaxKeyPrefixes); err == nil || !strings.Contains(err.Error(), want) {
		t.Fatalf("%d prefixes: want %q, got %v", MaxKeyPrefixes+1, want, err)
	}
}

func TestLoadKeyFile(t *testing.T) {
	dir := t.TempDir()
	good := filepath.Join(dir, "keys.json")
	file := `{"keys":[{"id":"ops","secret":"ops-secret-0123456789","permissions":["read","write"]}]}`
	if err := os.WriteFile(good, []byte(file), 0o600); err != nil {
		t.Fatal(err)
	}
	keys, err := LoadKeyFile(good)
	if err != nil || len(keys) != 1 || keys[0].ID != "ops" {
		t.Fatalf("good file: %+v %v", keys, err)
	}

	_, err = LoadKeyFile(filepath.Join(dir, "missing.json"))
	if !errors.Is(err, fs.ErrNotExist) || !strings.Contains(err.Error(), "opening the key file") {
		t.Errorf("missing file: %v", err)
	}
	// A directory opens but cannot be read.
	if _, err = LoadKeyFile(dir); err == nil || !strings.Contains(err.Error(), "reading the key file") {
		t.Errorf("directory: %v", err)
	}
	bad := filepath.Join(dir, "bad.json")
	if err := os.WriteFile(bad, []byte(`{"keys":[]}`), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err = LoadKeyFile(bad); err == nil || !strings.Contains(err.Error(), "has no keys") {
		t.Errorf("empty key list: %v", err)
	}
}

// Secrets of the test keys: one per permission, and a scoped key with all.
const (
	readKey      = "read-only-key-0123456"
	writeKey     = "write-only-key-0123456"
	reconcileKey = "reconcile-only-key-0123"
	adminKey     = "admin-only-key-0123456"
	tenantKey    = "tenant-key-0123456789"
)

func keyFixture(t *testing.T) *fixture {
	return newFixture(t, func(_ *ledger.Options, c *Config) {
		c.Keys = []KeySpec{
			{ID: "reader", Secret: readKey, Permissions: []Permission{PermRead}},
			{ID: "writer", Secret: writeKey, Permissions: []Permission{PermWrite}},
			{ID: "reconciler", Secret: reconcileKey, Permissions: []Permission{PermReconcile}},
			{ID: "admin", Secret: adminKey, Permissions: []Permission{PermAdmin}},
			{ID: "tenant", Secret: tenantKey, Permissions: AllPermissions, Accounts: []string{"t1:", "shared"}},
		}
	})
}

func bearer(secret string) []string { return []string{"Authorization", "Bearer " + secret} }

// routeCalls has a request for every route, and the permission it needs.
var routeCalls = []struct {
	pattern, path, body string
}{
	{"GET /metrics", "/metrics", ""},
	{"POST /v1/accounts", "/v1/accounts", `{"id":"t1:x","currency":"USD","normal_balance":"debit"}`},
	{"GET /v1/accounts", "/v1/accounts", ""},
	{"GET /v1/accounts/{id}", "/v1/accounts/t1:a", ""},
	{"GET /v1/accounts/{id}/statement", "/v1/accounts/t1:a/statement", ""},
	{"POST /v1/accounts/{id}/reconcile", "/v1/accounts/t1:a/reconcile", ""},
	{"POST /v1/accounts/{id}/freeze", "/v1/accounts/t1:a/freeze", ""},
	{"POST /v1/accounts/{id}/unfreeze", "/v1/accounts/t1:a/unfreeze", ""},
	{"POST /v1/accounts/{id}/close", "/v1/accounts/t1:a/close", ""},
	{"POST /v1/accounts/{id}/limits", "/v1/accounts/t1:a/limits", `{}`},
	{"GET /v1/accounts/{id}/limits", "/v1/accounts/t1:a/limits", ""},
	{"POST /v1/transfers", "/v1/transfers", `{}`},
	{"POST /v1/transfers/batch", "/v1/transfers/batch", `{}`},
	{"GET /v1/transfers", "/v1/transfers", ""},
	{"GET /v1/transfers/{id}", "/v1/transfers/nope", ""},
	{"POST /v1/scheduled-transfers", "/v1/scheduled-transfers", `{}`},
	{"GET /v1/scheduled-transfers", "/v1/scheduled-transfers", ""},
	{"GET /v1/scheduled-transfers/{id}", "/v1/scheduled-transfers/nope", ""},
	{"POST /v1/scheduled-transfers/{id}/cancel", "/v1/scheduled-transfers/nope/cancel", ""},
	{"GET /v1/entries", "/v1/entries", ""},
	{"GET /v1/entries/stream", "/v1/entries/stream?limit=1", ""},
	{"POST /v1/transfers/{id}/post", "/v1/transfers/nope/post", ""},
	{"POST /v1/transfers/{id}/void", "/v1/transfers/nope/void", ""},
	{"POST /v1/transfers/{id}/increase", "/v1/transfers/nope/increase", `{}`},
	{"POST /v1/transfers/{id}/extend", "/v1/transfers/nope/extend", `{}`},
	{"POST /v1/transfers/{id}/reverse", "/v1/transfers/nope/reverse", ""},
	{"GET /v1/export", "/v1/export?format=nope", ""},
	{"GET /v1/replication/segments", "/v1/replication/segments", ""},
	{"GET /v1/replication/segments/{first}", "/v1/replication/segments/1", ""},
	{"GET /v1/replication/snapshot", "/v1/replication/snapshot", ""},
	{"POST /v1/replication/fence", "/v1/replication/fence", `{}`},
	{"GET /v1/export/key", "/v1/export/key", ""},
	{"POST /v1/webhooks", "/v1/webhooks", `{}`},
	{"GET /v1/webhooks", "/v1/webhooks", ""},
	{"GET /v1/webhooks/{id}", "/v1/webhooks/nope", ""},
	{"DELETE /v1/webhooks/{id}", "/v1/webhooks/nope", ""},
	{"POST /v1/webhooks/{id}/replay", "/v1/webhooks/nope/replay", `{}`},
	{"POST /v1/balance-monitors", "/v1/balance-monitors", `{}`},
	{"GET /v1/balance-monitors", "/v1/balance-monitors", ""},
	{"GET /v1/balance-monitors/{id}", "/v1/balance-monitors/nope", ""},
	{"DELETE /v1/balance-monitors/{id}", "/v1/balance-monitors/nope", ""},
	{"GET /v1/balance-alerts", "/v1/balance-alerts", ""},
	{"POST /v1/periods/close", "/v1/periods/close", `{"through":"2030-02-01"}`},
	{"GET /v1/periods", "/v1/periods", ""},
	{"GET /v1/reports/trial-balance", "/v1/reports/trial-balance", ""},
	{"GET /v1/reports/balance-sheet", "/v1/reports/balance-sheet", ""},
	{"GET /v1/reports/income-statement", "/v1/reports/income-statement", ""},
	{"GET /v1/reconciliations", "/v1/reconciliations", ""},
	{"GET /v1/reconciliations/{id}", "/v1/reconciliations/nope", ""},
	{"GET /v1/reconciliations/breaks/aging", "/v1/reconciliations/breaks/aging", ""},
	{"POST /v1/reconciliations/{id}/confirm", "/v1/reconciliations/nope/confirm", `{}`},
	{"POST /v1/reconciliations/{id}/reopen", "/v1/reconciliations/nope/reopen", `{}`},
	{"GET /v1/admin/invariants", "/v1/admin/invariants", ""},
	{"POST /v1/admin/keys/reload", "/v1/admin/keys/reload", ""},
	{"POST /v1/admin/promote", "/v1/admin/promote", ""},
	{"POST /v1/admin/backup", "/v1/admin/backup", ""},
}

func TestAdminEndpointsNeedTheAdminPermission(t *testing.T) {
	f := keyFixture(t)
	// httptest serves on loopback, so the key path applies.
	if r := f.call("GET", "/v1/admin/invariants", "", bearer(adminKey)...); r.status != 200 {
		t.Fatalf("admin key: %d %s", r.status, r.body)
	}
	if r := f.call("GET", "/v1/admin/invariants", "", bearer(readKey)...); r.status != 403 || !strings.Contains(string(r.body), "lacks the admin permission") {
		t.Fatalf("read key: %d %s", r.status, r.body)
	}
	req := httptest.NewRequest("GET", "/v1/admin/invariants", nil)
	req.RemoteAddr = "203.0.113.9:4000"
	req.Header.Set("Authorization", "Bearer "+adminKey)
	w := httptest.NewRecorder()
	f.api.ServeHTTP(w, req)
	if w.Code != 403 || !strings.Contains(w.Body.String(), "only on loopback") {
		t.Fatalf("remote admin key: %d %s", w.Code, w.Body)
	}
}

func TestKeyIDsAreLoggedNotSecrets(t *testing.T) {
	f := keyFixture(t)
	f.call("GET", "/v1/accounts/t1:a", "", bearer(tenantKey)...)
	f.call("GET", "/v1/accounts/t1:a", "")
	logs := f.logs.String()
	if !strings.Contains(logs, `"key":"tenant"`) || !strings.Contains(logs, `"key":"env-1"`) {
		t.Fatalf("key ids not logged: %s", logs)
	}
	for _, s := range []string{tenantKey, apiKey} {
		if strings.Contains(logs, s) {
			t.Fatal("a secret reached the logs")
		}
	}
}

// TestAccountScopes runs a key limited to t1: and shared against accounts
// in and out of its scope on every kind of endpoint.
func TestAccountScopes(t *testing.T) {
	f := keyFixture(t)
	tenant := bearer(tenantKey)
	for _, a := range []string{`{"id":"t1:a","currency":"USD","normal_balance":"debit"}`, `{"id":"t2:a","currency":"USD","normal_balance":"debit"}`,
		`{"id":"float","currency":"USD","normal_balance":"credit"}`} {
		f.must(201, "POST", "/v1/accounts", a)
	}
	denied := func(r resp, want string) {
		t.Helper()
		if r.status != 403 || r.code() != "permission_denied" || !strings.Contains(string(r.body), want) {
			t.Fatalf("want permission_denied with %q, got %d %s", want, r.status, r.body)
		}
	}
	outside := "outside the scope of API key tenant (accounts beginning with t1:, shared)"

	// Creating accounts.
	f.must(201, "POST", "/v1/accounts", `{"id":"t1:b","currency":"USD","normal_balance":"credit"}`, tenant...)
	f.must(201, "POST", "/v1/accounts", `{"id":"shared","currency":"USD","normal_balance":"credit"}`, tenant...)
	denied(f.call("POST", "/v1/accounts", `{"id":"t2:b","currency":"USD","normal_balance":"credit"}`, tenant...), "account t2:b is "+outside)
	if _, err := f.l.Account("t2:b", 0); err == nil {
		t.Fatal("the refused account was created")
	}

	// Transfers: every posting and precondition must be in scope.
	move := func(from, to string, extra string) string {
		return `{"currency":"USD","postings":[{"account":"` + from + `","direction":"debit","amount":5},{"account":"` + to + `","direction":"credit","amount":5}]` + extra + `}`
	}
	f.must(201, "POST", "/v1/transfers", move("t1:a", "t1:b", ""), tenant...)
	f.must(201, "POST", "/v1/transfers", move("t1:a", "shared", `,"pending":true,"reference":"p1"`), tenant...)
	denied(f.call("POST", "/v1/transfers", move("t1:a", "float", ""), tenant...), "account float is "+outside)
	denied(f.call("POST", "/v1/transfers", move("t1:a", "t1:b", `,"preconditions":[{"account":"t2:a","version":0}]`), tenant...), "account t2:a")
	denied(f.call("POST", "/v1/transfers/batch", `{"transfers":[`+move("t1:a", "t1:b", "")+","+move("t2:a", "t1:b", "")+`]}`, tenant...), "account t2:a")
	head := f.l.Head()

	// Transfers out of scope look like transfers that do not exist.
	other := f.must(201, "POST", "/v1/transfers", move("t2:a", "float", `,"pending":true`))["id"].(string)
	mixed := f.must(201, "POST", "/v1/transfers", move("t1:a", "float", `,"pending":true`))["id"].(string)
	head = f.l.Head()
	missing := f.call("GET", "/v1/transfers/no-such-transfer", "", tenant...)
	for _, id := range []string{other, mixed} {
		r := f.call("GET", "/v1/transfers/"+id, "", tenant...)
		if r.status != 404 || r.code() != missing.code() || !strings.Contains(string(r.body), "transfer "+id+" does not exist") {
			t.Fatalf("hidden transfer: %d %s", r.status, r.body)
		}
		for _, op := range []string{"post", "void", "reverse"} {
			if r := f.call("POST", "/v1/transfers/"+id+"/"+op, "", tenant...); r.status != 404 {
				t.Fatalf("%s %s: %d %s", op, id, r.status, r.body)
			}
		}
		for op, body := range map[string]string{"increase": `{"amount":1}`, "extend": `{"timeout_seconds":60}`} {
			if r := f.call("POST", "/v1/transfers/"+id+"/"+op, body, tenant...); r.status != 404 {
				t.Fatalf("%s %s: %d %s", op, id, r.status, r.body)
			}
		}
	}
	if f.l.Head() != head {
		t.Fatal("a refused command reached the ledger")
	}

	// Accounts by ID: refused whether or not they exist, with the same body
	// apart from the ID.
	f.must(200, "GET", "/v1/accounts/t1:a", "", tenant...)
	f.must(200, "GET", "/v1/accounts/t1:a/statement", "", tenant...)
	f.must(200, "GET", "/v1/accounts/t1:a/limits", "", tenant...)
	for _, id := range []string{"t2:a", "t2:none"} {
		for _, p := range []string{"", "/statement", "/limits"} {
			denied(f.call("GET", "/v1/accounts/"+id+p, "", tenant...), "account "+id+" is "+outside)
		}
		for _, p := range []string{"/freeze", "/unfreeze", "/close"} {
			denied(f.call("POST", "/v1/accounts/"+id+p, "", tenant...), "account "+id)
		}
		denied(f.call("POST", "/v1/accounts/"+id+"/limits", `{"kind":"min_available","amount":0}`, tenant...), "account "+id)
	}
	f.must(200, "POST", "/v1/accounts/t1:b/freeze", "", tenant...)

	// Listings must be narrowed to the scope.
	denied(f.call("GET", "/v1/accounts", "", tenant...), "give prefix=")
	denied(f.call("GET", "/v1/accounts?prefix=t2:", "", tenant...), "account t2:")
	denied(f.call("GET", "/v1/accounts?prefix=t", "", tenant...), "account t is")
	list := f.must(200, "GET", "/v1/accounts?prefix=t1:", "", tenant...)["accounts"].([]any)
	if len(list) != 2 || list[0].(map[string]any)["id"] != "t1:a" || list[1].(map[string]any)["id"] != "t1:b" {
		t.Fatalf("prefix listing: %v", list)
	}
	if n := len(f.must(200, "GET", "/v1/accounts?prefix=t1:a", "", tenant...)["accounts"].([]any)); n != 1 {
		t.Fatalf("narrower prefix: %d accounts", n)
	}
	if n := len(f.must(200, "GET", "/v1/accounts?prefix=t", "")["accounts"].([]any)); n != 3 {
		t.Fatalf("unscoped prefix listing: %d accounts", n)
	}
	denied(f.call("GET", "/v1/transfers", "", tenant...), "give account=")
	denied(f.call("GET", "/v1/transfers?account=float", "", tenant...), "account float")
	if n := len(f.must(200, "GET", "/v1/transfers?account=t1:b", "", tenant...)["transfers"].([]any)); n != 1 {
		t.Fatalf("transfers of t1:b: %d", n)
	}
	denied(f.call("GET", "/v1/entries", "", tenant...), "give account=")
	denied(f.call("GET", "/v1/entries?account=t2:a", "", tenant...), "account t2:a")
	denied(f.call("GET", "/v1/entries?account=t1:a&alerts=include", "", tenant...), "give alert_account=")
	denied(f.call("GET", "/v1/entries?account=t1:a&alerts=include&alert_account=float", "", tenant...), "account float")
	f.must(200, "GET", "/v1/entries?account=t1:a&alerts=include&alert_account=t1:a", "", tenant...)
	denied(f.call("GET", "/v1/entries/stream", "", tenant...), "give account=")
	if n := len(f.must(200, "GET", "/v1/entries?account=t1:b", "", tenant...)["entries"].([]any)); n != 1 {
		t.Fatalf("entries of t1:b: %d", n)
	}

	// Endpoints over the whole ledger need an unscoped key.
	for _, c := range [][2]string{{"GET", "/metrics"}, {"GET", "/v1/export"}, {"GET", "/v1/webhooks"}, {"GET", "/v1/webhooks/x"},
		{"DELETE", "/v1/webhooks/x"}, {"POST", "/v1/webhooks"}, {"POST", "/v1/webhooks/x/replay"}} {
		denied(f.call(c[0], c[1], "", tenant...), "covers every account")
	}
	f.must(200, "GET", "/v1/export/key", "", tenant...)

	// A child's parent must be in scope too: its roll-up would move.
	f.must(201, "POST", "/v1/accounts", `{"id":"t1:c","currency":"USD","normal_balance":"debit","parent":"t1:a"}`, tenant...)
	denied(f.call("POST", "/v1/accounts", `{"id":"t1:d","currency":"USD","normal_balance":"debit","parent":"t2:a"}`, tenant...), "account t2:a is "+outside)

	// Balance monitors and alerts.
	cond := `"condition":{"field":"available","operator":"less_than","value":0}`
	f.must(201, "POST", "/v1/balance-monitors", `{"id":"m1","account":"t1:a",`+cond+`}`, tenant...)
	f.must(201, "POST", "/v1/balance-monitors", `{"id":"m2","account":"float",`+cond+`}`)
	denied(f.call("POST", "/v1/balance-monitors", `{"id":"m3","account":"float",`+cond+`}`, tenant...), "account float")
	denied(f.call("GET", "/v1/balance-monitors", "", tenant...), "give account=")
	denied(f.call("GET", "/v1/balance-monitors?account=float", "", tenant...), "account float")
	if n := len(f.must(200, "GET", "/v1/balance-monitors?account=t1:a", "", tenant...)["monitors"].([]any)); n != 1 {
		t.Fatalf("monitors: %d", n)
	}
	f.must(200, "GET", "/v1/balance-monitors/m1", "", tenant...)
	if r := f.call("GET", "/v1/balance-monitors/m2", "", tenant...); r.status != 404 || !strings.Contains(string(r.body), "monitor m2 does not exist") {
		t.Fatalf("hidden monitor: %d %s", r.status, r.body)
	}
	if r := f.call("DELETE", "/v1/balance-monitors/m2", "", tenant...); r.status != 404 {
		t.Fatalf("delete hidden monitor: %d %s", r.status, r.body)
	}
	denied(f.call("GET", "/v1/balance-alerts", "", tenant...), "give account=")
	f.must(200, "GET", "/v1/balance-alerts?account=t1:a", "", tenant...)

	// Reconciliation.
	csv := []string{"Content-Type", "text/csv", "Authorization", "Bearer " + tenantKey}
	stmt := reconHeader + "s1,2030-03-01,0.05,USD,\n"
	if r := f.call("POST", "/v1/accounts/t1:b/reconcile?save=true&id=r1", stmt, csv...); r.status != 201 {
		t.Fatalf("reconcile in scope: %d %s", r.status, r.body)
	}
	denied(f.call("POST", "/v1/accounts/float/reconcile", stmt, csv...), "account float")
	if r := f.call("POST", "/v1/accounts/float/reconcile?save=true&id=r2", stmt, "Content-Type", "text/csv"); r.status != 201 {
		t.Fatalf("reconcile unscoped: %d %s", r.status, r.body)
	}
	f.must(200, "GET", "/v1/reconciliations/r1", "", tenant...)
	if r := f.call("GET", "/v1/reconciliations/r2", "", tenant...); r.status != 404 || !strings.Contains(string(r.body), "reconciliation r2 does not exist") {
		t.Fatalf("hidden run: %d %s", r.status, r.body)
	}
	for _, op := range []string{"confirm", "reopen"} {
		if r := f.call("POST", "/v1/reconciliations/r2/"+op, `{"all":true}`, tenant...); r.status != 404 {
			t.Fatalf("%s hidden run: %d %s", op, r.status, r.body)
		}
	}
	f.must(200, "POST", "/v1/reconciliations/r1/confirm", `{"all":true}`, tenant...)
	denied(f.call("GET", "/v1/reconciliations", "", tenant...), "give account=")
	if n := len(f.must(200, "GET", "/v1/reconciliations?account=t1:b", "", tenant...)["reconciliations"].([]any)); n != 1 {
		t.Fatalf("runs: %d", n)
	}
	denied(f.call("GET", "/v1/reconciliations/breaks/aging", "", tenant...), "give account=")
	f.must(200, "GET", "/v1/reconciliations/breaks/aging?account=t1:b", "", tenant...)
}

// TestIdempotencyScopeIsTheSecret checks that a key file key keeps the
// idempotency space of the same secret given in LEDGERD_API_KEYS, so moving
// a key into the key file does not replay or refuse anything differently.
func TestIdempotencyScopeIsTheSecret(t *testing.T) {
	a := newKeyset(EnvKeys([]string{apiKey}), 1, RateLimit{})
	b := newKeyset([]KeySpec{{ID: "renamed", Secret: apiKey, Permissions: []Permission{PermWrite}}}, 1, RateLimit{})
	if a.lookup(apiKey).scope != b.lookup(apiKey).scope {
		t.Fatal("the idempotency scope depends on more than the secret")
	}
	if a.lookup(otherKey) != nil || a.lookup("") != nil {
		t.Fatal("lookup matched a key that is not in the set")
	}
}

// BenchmarkKeyLookup measures authenticating a request against key sets of
// a few keys and of MaxKeys keys; the token is compared with every key.
func BenchmarkKeyLookup(b *testing.B) {
	for _, n := range []int{4, MaxKeys} {
		specs := make([]KeySpec, n)
		for i := range specs {
			specs[i] = KeySpec{ID: fmt.Sprint("k", i), Secret: fmt.Sprintf("secret-%016d", i), Permissions: []Permission{PermRead}}
		}
		ks := newKeyset(specs, 1, RateLimit{})
		tok := specs[n/2].Secret
		b.Run(fmt.Sprint(n, "-keys"), func(b *testing.B) {
			for b.Loop() {
				if ks.lookup(tok) == nil {
					b.Fatal("no match")
				}
			}
		})
	}
}
