package api

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/laiwf94/ledgerd/internal/ledger"
)

// observation is a value a route decoded or wrote as JSON, as the server's
// observer reported it.
type observation struct {
	pattern string
	request bool
	status  int
	v       any
}

// specCall is one request of the conformance corpus and what it got.
type specCall struct {
	pattern, method, path string
	query                 string // the query string, without ?
	body                  string
	headers               []string
	status                int // the status it must get
	res                   resp
	events                []sseEvent // a stream's events
}

// specRun drives a conformance fixture and records what the server did.
type specRun struct {
	t      *testing.T
	f      *fixture
	mu     sync.Mutex
	obs    []observation
	calls  []*specCall
	reload *keySource
}

func (sr *specRun) observe(pattern string, request bool, status int, v any) {
	sr.mu.Lock()
	sr.obs = append(sr.obs, observation{pattern, request, status, v})
	sr.mu.Unlock()
}

// do makes one call of the corpus. pattern is the route it is for; path
// may carry a query string.
func (sr *specRun) do(pattern, path, body string, status int, headers ...string) *specCall {
	sr.t.Helper()
	method := pattern[:strings.IndexByte(pattern, ' ')]
	c := &specCall{pattern: pattern, method: method, path: path, body: body, headers: headers, status: status}
	if i := strings.IndexByte(path, '?'); i >= 0 {
		c.path, c.query = path[:i], path[i+1:]
	}
	c.res = sr.f.call(method, path, body, headers...)
	if c.res.status != status {
		sr.t.Fatalf("%s %s: %d %s, want %d", method, path, c.res.status, c.res.body, status)
	}
	sr.calls = append(sr.calls, c)
	return c
}

// id returns a JSON response's id.
func (c *specCall) id() string {
	var v struct{ ID string }
	_ = json.Unmarshal(c.res.body, &v)
	return v.ID
}

// stream opens the entry stream at path and reads events until it has n
// entry events and a heartbeat.
func (sr *specRun) stream(path string, n int) *specCall {
	sr.t.Helper()
	c := &specCall{pattern: "GET /v1/entries/stream", method: "GET", path: path, status: 200}
	if i := strings.IndexByte(path, '?'); i >= 0 {
		c.path, c.query = path[:i], path[i+1:]
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	req, _ := http.NewRequestWithContext(ctx, "GET", sr.f.srv.URL+path, nil)
	req.Header.Set("Authorization", "Bearer "+apiKey)
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		sr.t.Fatal(err)
	}
	defer res.Body.Close()
	c.res = resp{status: res.StatusCode, header: res.Header}
	if res.StatusCode != 200 {
		b, _ := io.ReadAll(res.Body)
		sr.t.Fatalf("stream %s: %d %s", path, res.StatusCode, b)
	}
	sc := bufio.NewScanner(res.Body)
	var ev sseEvent
	entries, beats := 0, 0
	for sc.Scan() {
		ln := sc.Text()
		switch {
		case ln == "":
			if ev.event != "" {
				c.events = append(c.events, ev)
				if ev.event == "entry" {
					entries++
				} else {
					beats++
				}
			}
			ev = sseEvent{}
			if entries >= n && beats > 0 {
				sr.calls = append(sr.calls, c)
				return c
			}
		case strings.HasPrefix(ln, "id: "):
			ev.id = ln[4:]
		case strings.HasPrefix(ln, "event: "):
			ev.event = ln[7:]
		case strings.HasPrefix(ln, "data: "):
			ev.data = ln[6:]
		case strings.HasPrefix(ln, "retry: "):
		default:
			sr.t.Fatalf("stream line %q", ln)
		}
	}
	sr.t.Fatalf("stream %s ended after %d entries and %d heartbeats: %v", path, entries, beats, sc.Err())
	return nil
}

const specWebhookSecret = "whsec-0123456789abcdef0123456789"

// newSpecRun builds a ledger with every kind of object the API serves and
// calls every route on it at least once with a request that succeeds. The
// observer sees every decoded body and every JSON response.
func newSpecRun(t *testing.T) *specRun {
	sr := &specRun{t: t, reload: &keySource{keys: []KeySpec{opsSpec, reportsSpec}}}
	sr.f = newFixture(t, func(o *ledger.Options, c *Config) {
		o.SegmentBytes, o.SnapshotEvery = 4096, 16
		c.BackupDir = t.TempDir()
		c.Keys = []KeySpec{opsSpec, reportsSpec}
		c.LoadKeys = sr.reload.load
		c.StreamHeartbeat = 20 * time.Millisecond
		c.ReadWait = -1 // a read ahead of the ledger is answered lagging at once
	})
	sr.f.api.observe = sr.observe
	acct := func(id, cur, normal, extra string) string {
		return fmt.Sprintf(`{"id":%q,"currency":%q,"normal_balance":%q%s}`, id, cur, normal, extra)
	}
	xfer := func(from, to string, amount int, extra string) string {
		return fmt.Sprintf(`{"currency":"USD","postings":[{"account":%q,"direction":"debit","amount":%d},{"account":%q,"direction":"credit","amount":%d}]%s}`,
			from, amount, to, amount, extra)
	}
	idem := func(k string) []string { return []string{idempotencyHeader, k} }

	sr.do("GET /healthz", "/healthz", "", 200)
	sr.do("GET /readyz", "/readyz", "", 200)

	sr.do("POST /v1/accounts", "/v1/accounts", acct("cash", "USD", "debit", `,"metadata":{"desk":"ops"}`), 201, idem("open-cash")...)
	sr.do("POST /v1/accounts", "/v1/accounts", acct("alice", "USD", "credit", `,"non_negative":true,"metadata":{"tier":"gold"}`), 201)
	sr.do("POST /v1/accounts", "/v1/accounts", acct("merchant", "USD", "credit", ""), 201)
	sr.do("POST /v1/accounts", "/v1/accounts", acct("spare", "USD", "credit", ""), 201)
	sr.do("POST /v1/accounts", "/v1/accounts", acct("eur:cash", "EUR", "debit", ""), 201)
	sr.do("POST /v1/accounts", "/v1/accounts", acct("fx:usd", "USD", "credit", `,"exchange":true`), 201)
	sr.do("POST /v1/accounts", "/v1/accounts", acct("fx:eur", "EUR", "debit", `,"exchange":true`), 201)
	sr.do("POST /v1/accounts/{id}/limits", "/v1/accounts/cash/limits", `{"kind":"overdraft","unlimited":true,"reason":"house account"}`, 200)
	sr.do("POST /v1/accounts/{id}/limits", "/v1/accounts/merchant/limits", `{"kind":"credit","amount":1000000,"reason":"cap"}`, 200)
	sr.do("GET /v1/accounts/{id}/limits", "/v1/accounts/merchant/limits", "", 200)
	sr.do("POST /v1/balance-monitors", "/v1/balance-monitors",
		`{"id":"alice-low","account":"alice","condition":{"field":"available","operator":"less_than","value":500},"description":"alice is running low"}`, 201)

	sr.do("POST /v1/transfers", "/v1/transfers", xfer("cash", "alice", 5000, `,"reference":"top-up-1","metadata":{"order":"o-1"}`), 201, idem("top-up-1")...)
	sr.do("POST /v1/transfers", "/v1/transfers", xfer("cash", "alice", 5000, `,"reference":"top-up-1","metadata":{"order":"o-1"}`), 201, idem("top-up-1")...)
	pay := sr.do("POST /v1/transfers", "/v1/transfers", xfer("alice", "merchant", 4000, `,"reference":"pay-1","preconditions":[{"account":"alice","version":1}]`), 201).id()
	hold := sr.do("POST /v1/transfers", "/v1/transfers", xfer("alice", "merchant", 100, `,"pending":true,"timeout_seconds":3600`), 201).id()
	hold2 := sr.do("POST /v1/transfers", "/v1/transfers", xfer("alice", "merchant", 50, `,"pending":true`), 201).id()
	sr.do("POST /v1/transfers", "/v1/transfers", xfer("alice", "spare", 500, `,"balance_debit":true,"reference":"sweep"`), 201)
	sr.do("POST /v1/transfers", "/v1/transfers", `{"currency":"USD","postings":[`+
		`{"account":"cash","direction":"debit","amount":1100},{"account":"fx:usd","direction":"credit","amount":1100},`+
		`{"account":"fx:eur","direction":"debit","currency":"EUR","amount":1000},{"account":"eur:cash","direction":"credit","currency":"EUR","amount":1000}],`+
		`"fx":{"rate":"0.909090","source":"ecb","quoted_at":"2030-03-01T08:00:00Z"}}`, 201)
	sr.do("POST /v1/transfers/batch", "/v1/transfers/batch",
		`{"transfers":[`+xfer("cash", "spare", 10, "")+`,`+xfer("cash", "spare", 20, `,"reference":"b-2"`)+`]}`, 201, idem("batch-1")...)
	sr.do("POST /v1/transfers/batch", "/v1/transfers/batch",
		`{"transfers":[`+xfer("cash", "spare", 10, "")+`,`+xfer("cash", "nobody", 20, "")+`]}`, 404)
	sr.do("POST /v1/transfers", "/v1/transfers", `{"currency":"USD","postings":[]}`, 400)
	sr.do("POST /v1/transfers", "/v1/transfers", `{"currency":"USD","bogus":1}`, 400)
	sr.do("GET /v1/transfers/{id}", "/v1/transfers/tr_none", "", 404)
	sr.do("GET /v1/accounts/{id}", "/v1/accounts/alice", "", 401, "Authorization", "")
	sr.do("GET /v1/accounts/{id}", "/v1/accounts/alice?min_seq=1000000", "", 503)
	sr.do("GET /v1/transfers", "/v1/transfers?account=alice&limit=2", "", 200)
	sr.do("GET /v1/transfers/{id}", "/v1/transfers/"+pay, "", 200)
	sr.do("POST /v1/transfers/{id}/increase", "/v1/transfers/"+hold+"/increase", `{"amount":20}`, 200)
	sr.do("POST /v1/transfers/{id}/extend", "/v1/transfers/"+hold+"/extend", `{"timeout_seconds":7200}`, 200)
	sr.do("POST /v1/transfers/{id}/post", "/v1/transfers/"+hold+"/post", `{"amount":60}`, 200, idem("capture-1")...)
	sr.do("POST /v1/transfers/{id}/void", "/v1/transfers/"+hold2+"/void", `{}`, 200)
	sr.do("POST /v1/transfers/{id}/reverse", "/v1/transfers/"+pay+"/reverse", `{"amount":200,"reference":"refund-1","metadata":{"why":"damaged"}}`, 201)
	late := sr.do("POST /v1/transfers", "/v1/transfers", xfer("cash", "merchant", 15, `,"effective_at":"2030-02-27T12:00:00Z","value_date":"2030-02-27"`), 201).id()
	sr.do("POST /v1/periods/close", "/v1/periods/close", `{"through":"2030-02-27","reason":"February"}`, 200, idem("close-feb")...)
	sr.do("POST /v1/periods/close", "/v1/periods/close", `{"through":"2030-03-01"}`, 400)
	sr.do("POST /v1/transfers", "/v1/transfers", xfer("cash", "merchant", 5, `,"value_date":"2030-02-20"`), 409)
	sr.do("POST /v1/transfers", "/v1/transfers", xfer("cash", "merchant", 5, `,"value_date":"2030-02-20","next_open_period":true`), 201)
	sr.do("POST /v1/transfers/{id}/reverse", "/v1/transfers/"+late+"/reverse", `{"amount":1,"value_date":"2030-02-26","next_open_period":true}`, 201)
	sr.do("GET /v1/periods", "/v1/periods", "", 200)
	sr.do("GET /v1/reports/trial-balance", "/v1/reports/trial-balance?from=2030-02-01&to=2030-03-31", "", 200)
	sr.do("GET /v1/reports/trial-balance", "/v1/reports/trial-balance?from=2030-04-01&to=2030-03-31", "", 400)
	sr.do("GET /v1/reports/balance-sheet", "/v1/reports/balance-sheet?to=2030-03-31&currency=USD", "", 200)
	sr.do("GET /v1/reports/income-statement", "/v1/reports/income-statement?from=2030-03-01&to=2030-03-31&include_zero=true", "", 200)
	sr.do("GET /v1/reports/income-statement", "/v1/reports/income-statement?branch=nobody", "", 404)
	sr.do("GET /v1/accounts/{id}", "/v1/accounts/merchant?effective_at=2030-02-28&recorded_at=2030-03-01T09:00:00Z", "", 200)
	sr.do("GET /v1/entries", "/v1/entries?account=merchant", "", 200)

	sr.do("GET /v1/accounts", "/v1/accounts?currency=USD&limit=2", "", 200)
	sr.do("GET /v1/accounts/{id}", "/v1/accounts/alice", "", 200)
	sr.do("GET /v1/accounts/{id}/statement", "/v1/accounts/alice/statement?limit=3", "", 200)
	sr.do("GET /v1/entries", "/v1/entries?account=alice&alerts=include", "", 200)
	sr.stream("/v1/entries/stream?account=alice&alerts=include", 3)
	sr.do("GET /v1/balance-monitors", "/v1/balance-monitors", "", 200)
	sr.do("GET /v1/balance-monitors/{id}", "/v1/balance-monitors/alice-low", "", 200)
	sr.do("GET /v1/balance-alerts", "/v1/balance-alerts?account=alice", "", 200)

	sched := func(at, body string) string { return `{"execute_at":"` + at + `","transfer":` + body + `}` }
	rent := sr.do("POST /v1/scheduled-transfers", "/v1/scheduled-transfers",
		sched("2030-03-01T09:05:00Z", xfer("cash", "merchant", 7, `,"reference":"rent","metadata":{"month":"march"}`)), 201, idem("rent")...).id()
	sr.do("POST /v1/scheduled-transfers", "/v1/scheduled-transfers",
		sched("2030-03-01T09:05:00Z", xfer("cash", "merchant", 7, `,"reference":"rent","metadata":{"month":"march"}`)), 201, idem("rent")...)
	broke := sr.do("POST /v1/scheduled-transfers", "/v1/scheduled-transfers", sched("2030-03-01T09:05:00Z", xfer("alice", "merchant", 1000000, "")), 201).id()
	later := sr.do("POST /v1/scheduled-transfers", "/v1/scheduled-transfers", sched("2030-04-01T00:00:00Z", xfer("cash", "alice", 1, "")), 201).id()
	sr.do("POST /v1/scheduled-transfers", "/v1/scheduled-transfers", sched("2030-03-01T08:00:00Z", xfer("cash", "alice", 1, "")), 400)
	sr.do("POST /v1/scheduled-transfers", "/v1/scheduled-transfers", sched("2030-04-01T00:00:00Z", xfer("cash", "nobody", 1, "")), 404)
	sr.do("POST /v1/scheduled-transfers/{id}/cancel", "/v1/scheduled-transfers/"+later+"/cancel", `{"reason":"not needed"}`, 200)
	sr.do("POST /v1/scheduled-transfers/{id}/cancel", "/v1/scheduled-transfers/"+later+"/cancel", "", 409)
	sr.f.clock.Advance(10 * time.Minute)
	if _, err := sr.f.l.ExpireDue(t.Context()); err != nil {
		t.Fatal(err)
	}
	sr.do("GET /v1/scheduled-transfers/{id}", "/v1/scheduled-transfers/"+rent, "", 200)
	sr.do("GET /v1/scheduled-transfers/{id}", "/v1/scheduled-transfers/"+broke, "", 200)
	sr.do("GET /v1/scheduled-transfers/{id}", "/v1/scheduled-transfers/tr_none", "", 404)
	sr.do("GET /v1/transfers/{id}", "/v1/transfers/"+rent, "", 200)
	sr.do("GET /v1/scheduled-transfers", "/v1/scheduled-transfers?account=merchant&limit=1", "", 200)
	sr.do("GET /v1/scheduled-transfers", "/v1/scheduled-transfers?state=cancelled&after=1", "", 200)
	sr.do("GET /v1/scheduled-transfers", "/v1/scheduled-transfers?state=done", "", 400)

	csv := []string{"Content-Type", "text/csv"}
	stmt := reconHeader + "s1,2030-03-01,40.00,USD,pay-1\ns2,2030-03-01,9.99,USD,unknown\n"
	sr.do("POST /v1/accounts/{id}/reconcile", "/v1/accounts/merchant/reconcile?save=true&id=r1", stmt, 201, csv...)
	sr.do("POST /v1/accounts/{id}/reconcile", "/v1/accounts/merchant/reconcile?tolerance=1", stmt, 200, csv...)
	camt := camtDoc(camtStatement("1001-77", camtNtry("b1", "40.00", "USD", "CRDT", "BOOK", "pay-1")))
	sr.do("POST /v1/accounts/{id}/reconcile", "/v1/accounts/merchant/reconcile?statement_account=1001-77", camt, 200, "Content-Type", "application/xml")
	sr.do("GET /v1/reconciliations", "/v1/reconciliations?account=merchant", "", 200)
	sr.do("GET /v1/reconciliations/{id}", "/v1/reconciliations/r1", "", 200)
	sr.do("GET /v1/reconciliations/breaks/aging", "/v1/reconciliations/breaks/aging?as_of=2030-03-20", "", 200)
	sr.do("POST /v1/reconciliations/{id}/confirm", "/v1/reconciliations/r1/confirm", `{"all":true,"note":"checked"}`, 200)
	sr.do("POST /v1/reconciliations/{id}/reopen", "/v1/reconciliations/r1/reopen", `{"all":true}`, 200)

	sr.do("POST /v1/accounts/{id}/freeze", "/v1/accounts/spare/freeze", `{"reason":"review"}`, 200)
	sr.do("POST /v1/accounts/{id}/unfreeze", "/v1/accounts/spare/unfreeze", "", 200)
	sr.do("POST /v1/transfers", "/v1/transfers", xfer("spare", "cash", 530, ""), 201)
	sr.do("POST /v1/accounts/{id}/close", "/v1/accounts/spare/close", `{"reason":"done"}`, 200)

	sr.do("POST /v1/webhooks", "/v1/webhooks", `{"id":"orders","url":"https://hooks.example.test/ledger","secret":"`+specWebhookSecret+`","after_seq":0,"kinds":["posted","pending"],"max_batch":50}`, 201)
	sr.do("GET /v1/webhooks", "/v1/webhooks", "", 200)
	sr.do("GET /v1/webhooks/{id}", "/v1/webhooks/orders", "", 200)
	sr.do("POST /v1/webhooks/{id}/replay", "/v1/webhooks/orders/replay", `{"after_seq":0}`, 200)
	sr.do("DELETE /v1/webhooks/{id}", "/v1/webhooks/orders", "", 200)

	sr.do("GET /v1/export", "/v1/export", "", 200)
	sr.do("GET /v1/export", "/v1/export?format=csv&from=2030-01-01", "", 200)
	sr.do("GET /v1/export/key", "/v1/export/key", "", 200)
	segs := sr.do("GET /v1/replication/segments", "/v1/replication/segments", "", 200)
	var list struct{ Segments []struct{ First uint64 } }
	if err := json.Unmarshal(segs.res.body, &list); err != nil || len(list.Segments) == 0 {
		t.Fatalf("segments %s", segs.res.body)
	}
	sr.do("GET /v1/replication/segments/{first}", fmt.Sprintf("/v1/replication/segments/%d", list.Segments[0].First), "", 200)
	sr.do("GET /v1/replication/snapshot", "/v1/replication/snapshot", "", 200)
	sr.do("GET /metrics", "/metrics", "", 200)
	sr.do("GET /metrics", "/metrics", "", 200, "Accept", "application/openmetrics-text; version=1.0.0")
	sr.do("GET /v1/admin/invariants", "/v1/admin/invariants", "", 200)
	sr.do("POST /v1/admin/keys/reload", "/v1/admin/keys/reload", "", 200)
	sr.do("POST /v1/admin/backup", "/v1/admin/backup", `{"name":"spec-1"}`, 201)
	sr.do("DELETE /v1/balance-monitors/{id}", "/v1/balance-monitors/alice-low", "", 200)
	sr.do("POST /v1/replication/fence", "/v1/replication/fence", `{"epoch":1}`, 200)
	sr.do("GET /readyz", "/readyz", "", 503)
	sr.do("POST /v1/transfers", "/v1/transfers", xfer("cash", "alice", 1, ""), 421)

	// A follower answers promote.
	leader := sr.f
	origin := newFixture(t, nil)
	origin.must(201, "POST", "/v1/accounts", acct("cash", "USD", "debit", ""))
	fdir := t.TempDir()
	sr.f = newFixture(t, func(o *ledger.Options, _ *Config) { o.Dir, o.Follower = fdir, true })
	sr.f.api.observe = sr.observe
	shipAll(t, origin, sr.f)
	sr.do("POST /v1/admin/promote", "/v1/admin/promote", "", 200)
	sr.f = leader
	return sr
}
