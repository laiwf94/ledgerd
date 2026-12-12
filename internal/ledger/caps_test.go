package ledger

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/laiwf94/ledgerd/internal/metrics"
)

func wantExhausted(t *testing.T, err error, what string) {
	t.Helper()
	var le *Error
	if !errors.As(err, &le) || le.Code != CodeResourceExhausted {
		t.Fatalf("%s: err = %v, want %s", what, err, CodeResourceExhausted)
	}
}

func refusalsMetric(t *testing.T, reg *metrics.Registry, cap string) string {
	t.Helper()
	var b bytes.Buffer
	if err := reg.Write(&b); err != nil {
		t.Fatal(err)
	}
	prefix := `ledgerd_capacity_refusals_total{cap="` + cap + `"} `
	for _, line := range strings.Split(b.String(), "\n") {
		if strings.HasPrefix(line, prefix) {
			return strings.TrimPrefix(line, prefix)
		}
	}
	t.Fatalf("no %s line in metrics", prefix)
	return ""
}

func TestCapAccounts(t *testing.T) {
	dir, clock, ctx := t.TempDir(), newClock(), context.Background()
	reg := metrics.New()
	l := openAt(t, dir, clock, func(o *Options) { o.MaxAccounts = 3; o.Metrics = reg })
	for _, id := range []string{"a", "b", "c"} {
		if _, err := l.Do(ctx, openAcct(id, "USD", Debit), nil); err != nil {
			t.Fatal(err)
		}
	}
	head, records := l.Head(), l.Stats().LogBytes
	_, err := l.Do(ctx, openAcct("d", "USD", Debit), nil)
	wantExhausted(t, err, "fourth account")
	_, err = l.Do(ctx, openAcct("d", "USD", Debit), key("s", "open-d", "d"))
	wantExhausted(t, err, "fourth account with a key")
	// Refusals are not results: the log, the journal and the key store are
	// untouched, and an existing account still answers already_exists.
	if l.Head() != head || l.Stats().LogBytes != records || l.Stats().Accounts != 3 || l.Stats().IdempotencyKeys != 0 {
		t.Fatalf("a refusal changed the ledger: %+v", l.Stats())
	}
	if _, err := l.Do(ctx, openAcct("a", "USD", Debit), nil); err == nil || err.(*Error).Code != CodeAlreadyExists {
		t.Fatalf("existing account: %v", err)
	}
	if _, err := l.Do(ctx, move(dr("a", 5), cr("b", 5)), nil); err != nil {
		t.Fatalf("a transfer at the account cap: %v", err)
	}
	if got := refusalsMetric(t, reg, "accounts"); got != "2" {
		t.Fatalf("account refusals = %s, want 2", got)
	}
	if err := l.Close(); err != nil {
		t.Fatal(err)
	}

	// A lower cap does not stop recovery; it refuses new accounts until
	// the ledger is back under it.
	l = openAt(t, dir, clock, func(o *Options) { o.MaxAccounts = 2 })
	if l.Stats().Accounts != 3 {
		t.Fatalf("recovered %d accounts, want 3", l.Stats().Accounts)
	}
	_, err = l.Do(ctx, openAcct("d", "USD", Debit), key("s", "open-d", "d"))
	wantExhausted(t, err, "under a lowered cap")
	l.Close()

	// With room, the same keyed request runs fresh rather than getting the
	// refusal back.
	l = openAt(t, dir, clock, func(o *Options) { o.MaxAccounts = 4 })
	out, err := l.Do(ctx, openAcct("d", "USD", Debit), key("s", "open-d", "d"))
	if err != nil || out.Replayed || out.Account.ID != "d" {
		t.Fatalf("retry after raising the cap: %+v, %v", out, err)
	}
	_, err = l.Do(ctx, openAcct("e", "USD", Debit), nil)
	wantExhausted(t, err, "fifth account")
	if out, err := l.Do(ctx, openAcct("d", "USD", Debit), key("s", "open-d", "d")); err != nil || !out.Replayed {
		t.Fatalf("replay at the cap: %+v, %v", out, err)
	}
	if v := allChecks(l); len(v) > 0 {
		t.Fatal(v)
	}
}

func TestCapAccountsInOneGroupCommit(t *testing.T) {
	ctx := context.Background()
	l, err := Open(Options{MaxAccounts: 10, SweepInterval: -1})
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	var ok, refused int
	var mu sync.Mutex
	var wg sync.WaitGroup
	for i := 0; i < 64; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, err := l.Do(ctx, openAcct(fmt.Sprintf("acct-%02d", i), "USD", Debit), nil)
			mu.Lock()
			defer mu.Unlock()
			if err == nil {
				ok++
			} else if err.(*Error).Code == CodeResourceExhausted {
				refused++
			} else {
				t.Error(err)
			}
		}()
	}
	wg.Wait()
	if ok != 10 || refused != 54 || l.Stats().Accounts != 10 {
		t.Fatalf("created %d, refused %d, ledger holds %d; want 10, 54, 10", ok, refused, l.Stats().Accounts)
	}
}

func TestCapOpenTransfers(t *testing.T) {
	dir, clock, ctx := t.TempDir(), newClock(), context.Background()
	reg := metrics.New()
	l := openAt(t, dir, clock, func(o *Options) { o.MaxOpenTransfers = 2; o.Metrics = reg })
	for _, c := range []Command{openAcct("bank", "USD", Debit), openAcct("alice", "USD", Credit)} {
		if _, err := l.Do(ctx, c, nil); err != nil {
			t.Fatal(err)
		}
	}
	first, err := l.Do(ctx, hold(60, dr("bank", 10), cr("alice", 10)), nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := l.Do(ctx, hold(3600, dr("bank", 10), cr("alice", 10)), nil); err != nil {
		t.Fatal(err)
	}
	head := l.Head()
	_, err = l.Do(ctx, hold(60, dr("bank", 1), cr("alice", 1)), key("s", "h3", "h3"))
	wantExhausted(t, err, "third pending transfer")
	if l.Head() != head || l.Stats().IdempotencyKeys != 0 {
		t.Fatal("a refused pending transfer reached the journal or the key store")
	}
	// Single-phase transfers and the open transfers' own steps still run.
	if _, err := l.Do(ctx, move(dr("bank", 1), cr("alice", 1)), nil); err != nil {
		t.Fatal(err)
	}
	if _, err := l.Do(ctx, Command{IncreasePending: &IncreaseSpec{TransferID: first.Transfer.ID, Amounts: Amounts{Amount: 5}}}, nil); err != nil {
		t.Fatal(err)
	}
	// A batch that would open two with room for none is refused whole,
	// naming the transfer that did not fit.
	batch := Command{CreateBatch: &BatchSpec{Transfers: []TransferSpec{
		{Currency: "USD", Postings: []PostingSpec{dr("bank", 1), cr("alice", 1)}},
		{Currency: "USD", Postings: []PostingSpec{dr("bank", 1), cr("alice", 1)}, Pending: true, TimeoutSeconds: 60},
	}}}
	_, err = l.Do(ctx, batch, nil)
	wantExhausted(t, err, "batch")
	if it := err.(*Error).Item; it == nil || *it != 1 {
		t.Fatalf("batch refusal item = %v, want 1", it)
	}
	if l.Head() != head+2 {
		t.Fatalf("head %d after a refused batch, want %d", l.Head(), head+2)
	}
	// Expiry frees room: the sweep that runs before a batch's commands
	// releases the due transfer first.
	clock.Advance(61 * time.Second)
	if _, err := l.Do(ctx, batch, nil); err != nil {
		t.Fatalf("batch after an expiry: %v", err)
	}
	_, err = l.Do(ctx, hold(60, dr("bank", 1), cr("alice", 1)), key("s", "h3", "h3"))
	wantExhausted(t, err, "pending transfer at the cap again")
	if got := refusalsMetric(t, reg, "open_transfers"); got != "3" {
		t.Fatalf("open transfer refusals = %s, want 3", got)
	}
	l.Close()

	l = openAt(t, dir, clock, func(o *Options) { o.MaxOpenTransfers = 3 })
	if l.Stats().OpenPending != 2 {
		t.Fatalf("recovered %d open, want 2", l.Stats().OpenPending)
	}
	out, err := l.Do(ctx, hold(60, dr("bank", 1), cr("alice", 1)), key("s", "h3", "h3"))
	if err != nil || out.Replayed {
		t.Fatalf("retry with room: %+v, %v", out, err)
	}
	if v := allChecks(l); len(v) > 0 {
		t.Fatal(v)
	}
}

func TestCapIdempotencyKeys(t *testing.T) {
	clock, ctx := newClock(), context.Background()
	reg := metrics.New()
	l := openAt(t, t.TempDir(), clock, func(o *Options) {
		o.MaxIdempotencyKeys = 2
		o.IdempotencyTTL = time.Hour
		o.Metrics = reg
	})
	if _, err := l.Do(ctx, openAcct("bank", "USD", Debit), key("s", "k1", "bank")); err != nil {
		t.Fatal(err)
	}
	// A rejected command's result is kept for its key too.
	if _, err := l.Do(ctx, move(dr("bank", 1), cr("nobody", 1)), key("s", "k2", "bad")); err == nil {
		t.Fatal("transfer to a missing account succeeded")
	}
	_, err := l.Do(ctx, openAcct("alice", "USD", Credit), key("s", "k3", "alice"))
	wantExhausted(t, err, "third key")
	// Keys already kept still answer, and requests without a key still run.
	if out, err := l.Do(ctx, openAcct("bank", "USD", Debit), key("s", "k1", "bank")); err != nil || !out.Replayed {
		t.Fatalf("replay at the key cap: %+v, %v", out, err)
	}
	if _, err := l.Do(ctx, openAcct("alice", "USD", Credit), nil); err != nil {
		t.Fatal(err)
	}
	if l.Stats().IdempotencyKeys != 2 {
		t.Fatalf("%d keys kept, want 2", l.Stats().IdempotencyKeys)
	}
	// Once the oldest keys are past their retention, there is room again.
	clock.Advance(time.Hour + time.Second)
	if _, err := l.Do(ctx, openAcct("carol", "USD", Credit), key("s", "k3", "carol")); err != nil {
		t.Fatalf("new key after expiry: %v", err)
	}
	if got := refusalsMetric(t, reg, "idempotency_keys"); got != "1" {
		t.Fatalf("key refusals = %s, want 1", got)
	}
}

// A request waiting for its key counts against the cap, so many concurrent
// keyed requests can't overshoot it.
func TestCapIdempotencyKeysInFlight(t *testing.T) {
	ctx := context.Background()
	l, err := Open(Options{MaxIdempotencyKeys: 5, SweepInterval: -1})
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	var ok, refused int
	var mu sync.Mutex
	var wg sync.WaitGroup
	for i := 0; i < 50; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			id := fmt.Sprintf("acct-%02d", i)
			_, err := l.Do(ctx, openAcct(id, "USD", Debit), key("s", id, id))
			mu.Lock()
			defer mu.Unlock()
			if err == nil {
				ok++
			} else if err.(*Error).Code == CodeResourceExhausted {
				refused++
			} else {
				t.Error(err)
			}
		}()
	}
	wg.Wait()
	if ok != 5 || refused != 45 || l.Stats().IdempotencyKeys != 5 {
		t.Fatalf("ran %d, refused %d, kept %d; want 5, 45, 5", ok, refused, l.Stats().IdempotencyKeys)
	}
}
