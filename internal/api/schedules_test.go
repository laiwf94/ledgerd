package api

import (
	"testing"
	"time"
)

// Scheduling, running, failing and cancelling transfers over HTTP. The
// fixture's clock starts at 2030-03-01T09:00:00Z.
func TestScheduledTransfersOverHTTP(t *testing.T) {
	f := newFixture(t, nil)
	f.must(201, "POST", "/v1/accounts", `{"id":"cash","currency":"USD","normal_balance":"debit"}`)
	f.must(201, "POST", "/v1/accounts", `{"id":"alice","currency":"USD","normal_balance":"credit","non_negative":true}`)
	sched := func(at, from, to string, amount string) string {
		return `{"execute_at":"` + at + `","transfer":{"currency":"USD","postings":[{"account":"` + from +
			`","direction":"debit","amount":` + amount + `},{"account":"` + to + `","direction":"credit","amount":` + amount + `}],"reference":"payday"}}`
	}
	for body, want := range map[string]int{
		sched("2030-03-01T10:00:00+01:00", "cash", "alice", "1"): 400, // that is now
		sched("2030-03-01T10:00:00Z", "cash", "alice", "0"):      400,
		sched("2030-03-01T10:00:00Z", "cash", "ghost", "1"):      404,
		`{"execute_at":"2030-03-01T10:00:00Z"}`:                  400,
		`{"transfer":{}}`:                                        400,
	} {
		if r := f.call("POST", "/v1/scheduled-transfers", body); r.status != want {
			t.Errorf("%s: %d %s, want %d", body, r.status, r.body, want)
		}
	}
	pay := f.must(201, "POST", "/v1/scheduled-transfers", sched("2030-03-01T11:00:00+01:00", "cash", "alice", "500"), idempotencyHeader, "payday")
	id := pay["id"].(string)
	if pay["state"] != "scheduled" || pay["execute_at"] != "2030-03-01T10:00:00Z" || pay["number"] != float64(1) {
		t.Fatalf("scheduled %v", pay)
	}
	if r := f.call("POST", "/v1/scheduled-transfers", sched("2030-03-01T11:00:00+01:00", "cash", "alice", "500"), idempotencyHeader, "payday"); r.status != 201 ||
		r.header.Get(replayedHeader) != "true" || r.json(t)["id"] != id {
		t.Fatalf("replayed: %d %s", r.status, r.body)
	}
	spend := f.must(201, "POST", "/v1/scheduled-transfers", sched("2030-03-01T10:00:00Z", "alice", "cash", "501"))["id"].(string)
	gone := f.must(201, "POST", "/v1/scheduled-transfers", sched("2030-03-02T00:00:00Z", "cash", "alice", "1"))["id"].(string)
	if r := f.call("GET", "/v1/transfers/"+id, ""); r.status != 404 {
		t.Fatalf("the transfer exists early: %d", r.status)
	}
	c := f.must(200, "POST", "/v1/scheduled-transfers/"+gone+"/cancel", `{"reason":"not needed"}`)
	if c["state"] != "cancelled" || c["cancel_reason"] != "not needed" {
		t.Fatalf("cancelled %v", c)
	}
	if r := f.call("POST", "/v1/scheduled-transfers/"+gone+"/cancel", ""); r.status != 409 || r.code() != "invalid_state" {
		t.Fatalf("cancelling twice: %d %s", r.status, r.body)
	}
	if r := f.call("POST", "/v1/scheduled-transfers/nope/cancel", ""); r.status != 404 {
		t.Fatalf("cancelling nothing: %d %s", r.status, r.body)
	}

	f.clock.Advance(time.Hour)
	if _, err := f.l.ExpireDue(t.Context()); err != nil {
		t.Fatal(err)
	}
	ran := f.must(200, "GET", "/v1/scheduled-transfers/"+id, "")
	if ran["state"] != "executed" || ran["ran_at"] != "2030-03-01T10:00:00Z" || ran["seq"] == nil {
		t.Fatalf("ran %v", ran)
	}
	tr := f.must(200, "GET", "/v1/transfers/"+id, "")
	if tr["reference"] != "payday" || tr["created_at"] != "2030-03-01T10:00:00Z" {
		t.Fatalf("transfer %v", tr)
	}
	failed := f.must(200, "GET", "/v1/scheduled-transfers/"+spend, "")
	if failed["state"] != "failed" || failed["error"].(map[string]any)["code"] != "limit_exceeded" {
		t.Fatalf("failed %v", failed)
	}
	if b := f.balance("alice"); b["posted"] != float64(500) {
		t.Fatalf("alice %v", b)
	}

	page := f.must(200, "GET", "/v1/scheduled-transfers?limit=2", "")
	if list := page["scheduled_transfers"].([]any); len(list) != 2 || page["has_more"] != true || page["next_after"] != float64(2) || page["outstanding"] != float64(0) {
		t.Fatalf("page %v", page)
	}
	page = f.must(200, "GET", "/v1/scheduled-transfers?after=2", "")
	if list := page["scheduled_transfers"].([]any); len(list) != 1 || list[0].(map[string]any)["id"] != gone || page["has_more"] != false {
		t.Fatalf("page 2 %v", page)
	}
	page = f.must(200, "GET", "/v1/scheduled-transfers?state=failed&account=alice", "")
	if list := page["scheduled_transfers"].([]any); len(list) != 1 || list[0].(map[string]any)["id"] != spend {
		t.Fatalf("failed ones %v", page)
	}
	for _, q := range []string{"?state=done", "?account=a%20b", "?after=x", "?cursor=abc", "?bogus=1"} {
		if r := f.call("GET", "/v1/scheduled-transfers"+q, ""); r.status != 400 {
			t.Errorf("%s: %d %s", q, r.status, r.body)
		}
	}
}

// A scoped key lists only scheduled transfers whose every account is in
// its scope, even when it filters by an account that is.
func TestScheduledTransferListingIsScoped(t *testing.T) {
	f, ids := scopeFixture(t)
	r := f.call("GET", "/v1/scheduled-transfers?account=t1:a", "", bearer(tenantKey)...)
	if r.status != 200 {
		t.Fatalf("%d %s", r.status, r.body)
	}
	list := r.json(t)["scheduled_transfers"].([]any)
	if len(list) != 1 || list[0].(map[string]any)["id"] != ids["s1"] {
		t.Fatalf("listed %v, want only %s", list, ids["s1"])
	}
}
