package api

import (
	"testing"

	"github.com/laiwf94/ledgerd/internal/ledger"
)

// A command past a configured cap is a 429 resource_exhausted, and its
// Idempotency-Key is not spent: the same request succeeds once there is room.
func TestCapsRefuseWith429(t *testing.T) {
	f := newFixture(t, func(o *ledger.Options, _ *Config) {
		o.MaxAccounts = 3
		o.MaxOpenTransfers = 1
	})
	f.accounts()
	r := f.call("POST", "/v1/accounts", `{"id":"fees","currency":"USD","normal_balance":"credit"}`, "Idempotency-Key", "fees-1")
	if r.status != 429 || r.code() != "resource_exhausted" {
		t.Fatalf("fourth account: %d %s", r.status, r.body)
	}
	hold := `{"currency":"USD","pending":true,"timeout_seconds":60,"postings":[{"account":"bank","direction":"debit","amount":5},{"account":"alice","direction":"credit","amount":5}]}`
	id := f.must(201, "POST", "/v1/transfers", hold, "Idempotency-Key", "hold-1")["id"].(string)
	r = f.call("POST", "/v1/transfers", hold, "Idempotency-Key", "hold-2")
	if r.status != 429 || r.code() != "resource_exhausted" {
		t.Fatalf("second pending transfer: %d %s", r.status, r.body)
	}
	batch := `{"transfers":[` + hold + `]}`
	r = f.call("POST", "/v1/transfers/batch", batch)
	if r.status != 429 || r.code() != "resource_exhausted" {
		t.Fatalf("batch: %d %s", r.status, r.body)
	}
	// Room frees up when the open transfer is voided; the refused key then
	// runs fresh instead of replaying the refusal.
	f.must(200, "POST", "/v1/transfers/"+id+"/void", "")
	f.must(201, "POST", "/v1/transfers", hold, "Idempotency-Key", "hold-2")
}
