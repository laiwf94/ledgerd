// Command wallet is an example wallet and payout application on ledgerd,
// written with the Go client. One run takes a small marketplace through a
// day of business:
//
//  1. It registers a webhook endpoint served by the program itself, then
//     opens the accounts: the platform's bank account, customer and
//     merchant wallets that may not go negative, the platform's fee revenue
//     and its bank charges.
//  2. Customers top up their wallets in one atomic batch.
//  3. Orders place holds on the customers' wallets: a card-style
//     authorization that reserves the price, with the merchant's share and
//     the platform's fee, until it is captured or voided. An order the
//     wallet cannot pay is refused and nothing is written.
//  4. Orders are captured in full, in part (one item out of stock, the
//     rest of the hold released) or voided when cancelled.
//  5. The merchants' balances are paid out in one atomic batch of pending
//     transfers sharing the batch's reference. The bank pays two and
//     rejects one, whose hold is voided so the money returns to the
//     merchant's wallet.
//  6. The webhook receiver, which has applied every delivered entry once to
//     its own view of the accounts, must agree with the ledger's balances
//     to the cent; it prints the changes a wallet's owner would be told of.
//  7. The bank's statement is reconciled against the bank account: the
//     top-ups match by reference, the payout batch as one line against its
//     two transfers, and the bank's own charge is a break until it is
//     booked. The second run is saved, has no breaks, and is confirmed.
//  8. The server recomputes every balance from the journal.
//
// Usage:
//
//	wallet -server http://localhost:8080 -token local-dev-key-0123456
//
// -server and -token default to LEDGERD_URL and LEDGERD_API_KEY. The API
// key registers the webhook too, so it needs the admin permission, which
// every key in LEDGERD_API_KEYS has. The invariant check of step 8 is under
// /v1/admin: -admin-token (LEDGERD_ADMIN_TOKEN) is needed when the server
// has one; without one the server answers it only for loopback clients,
// with the API key. The receiver listens on -listen; when the server reaches this
// program by another address (from a container, say), -hook-url gives the
// URL to register. Account IDs end with -run (default the time), so the
// example can run any number of times against one ledger. It exits 1 when
// any step does not come out as the flow expects.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	ledgerd "github.com/laiwf94/ledgerd/client/go"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx, os.Args[1:], os.Stdout, nil); err != nil {
		fmt.Fprintln(os.Stderr, "wallet:", err)
		os.Exit(1)
	}
}

// config is what the flags say.
type config struct {
	server, token, adminToken string
	listen, hookURL           string
	run                       string
	hookWait                  time.Duration
}

func parse(args []string) (config, error) {
	fs := flag.NewFlagSet("wallet", flag.ContinueOnError)
	var c config
	fs.StringVar(&c.server, "server", envOr("LEDGERD_URL", "http://localhost:8080"), "ledgerd's URL")
	fs.StringVar(&c.token, "token", envOr("LEDGERD_API_KEY", "local-dev-key-0123456"), "API key")
	fs.StringVar(&c.adminToken, "admin-token", os.Getenv("LEDGERD_ADMIN_TOKEN"), "admin token, for the invariant check under /v1/admin (default the API key)")
	fs.StringVar(&c.listen, "listen", "127.0.0.1:0", "address the webhook receiver listens on")
	fs.StringVar(&c.hookURL, "hook-url", "", "URL the server delivers to (default http://<listen address>/hook)")
	fs.StringVar(&c.run, "run", strconv.FormatInt(time.Now().Unix(), 10), "suffix of this run's account IDs and references")
	fs.DurationVar(&c.hookWait, "hook-wait", 30*time.Second, "how long to wait for the webhook to catch up")
	if err := fs.Parse(args); err != nil {
		return c, err
	}
	if fs.NArg() > 0 {
		return c, fmt.Errorf("unexpected argument %q", fs.Arg(0))
	}
	if c.adminToken == "" {
		c.adminToken = c.token
	}
	if c.run == "" || strings.ContainsAny(c.run, " /?#%") {
		return c, fmt.Errorf("-run %q: use letters, digits, dots, dashes or underscores", c.run)
	}
	return c, nil
}

func envOr(name, def string) string {
	if v := os.Getenv(name); v != "" {
		return v
	}
	return def
}

// run runs the whole flow. wrap, when not nil, wraps the webhook receiver's
// handler; the tests use it to lose answers on the way back.
func run(ctx context.Context, args []string, stdout io.Writer, wrap func(http.Handler) http.Handler) error {
	cfg, err := parse(args)
	if err != nil {
		return err
	}
	c, err := ledgerd.New(cfg.server, ledgerd.WithToken(cfg.token), ledgerd.WithUserAgent("ledgerd-wallet-example/1"))
	if err != nil {
		return err
	}
	admin, err := ledgerd.New(cfg.server, ledgerd.WithToken(cfg.adminToken), ledgerd.WithUserAgent("ledgerd-wallet-example/1"))
	if err != nil {
		return err
	}

	ln, err := net.Listen("tcp", cfg.listen)
	if err != nil {
		return err
	}
	hookURL := cfg.hookURL
	if hookURL == "" {
		hookURL = "http://" + ln.Addr().String() + "/hook"
	}
	// The secret is the program's own, so the receiver can check the very
	// first delivery.
	secret := "whsec_" + ledgerd.NewIdempotencyKey()
	recv := newReceiver(secret, time.Now)
	var h http.Handler = recv
	if wrap != nil {
		h = wrap(h)
	}
	mux := http.NewServeMux()
	mux.Handle("POST /hook", h)
	srv := &http.Server{Handler: mux, ReadHeaderTimeout: 10 * time.Second}
	go srv.Serve(ln)
	defer srv.Close()

	f := &flow{c: c, admin: admin, out: stdout, run: cfg.run, recv: recv, hookWait: cfg.hookWait}
	hookID := "wallet-" + cfg.run
	if _, err := c.CreateWebhook(ctx, ledgerd.WebhookRequest{ID: hookID, URL: hookURL, Secret: secret}); err != nil {
		return fmt.Errorf("registering the webhook: %w", err)
	}
	// The endpoint goes when the run ends, so runs do not leave behind
	// endpoints whose receiver has gone.
	defer func() {
		dctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
		defer cancel()
		if _, derr := c.DeleteWebhook(dctx, hookID); derr != nil && err == nil {
			err = fmt.Errorf("removing the webhook: %w", derr)
		}
	}()
	f.printf("Webhook %s delivers the journal to %s\n", hookID, hookURL)
	return f.all(ctx)
}

// flow is one run of the story, with what it has learned so far.
type flow struct {
	c, admin *ledgerd.Client
	out      io.Writer
	run      string
	recv     *receiver
	hookWait time.Duration

	accounts []string            // every account of the run, in the order opened
	lastSeq  uint64              // the highest journal entry this run wrote
	topups   []*ledgerd.Transfer // the top-ups, which the bank's statement shows
	held     map[string]*order   // the orders whose hold was placed, by name
	paid     int64               // what the bank paid out of the payout batch
	payDay   string              // the day the ledger booked the payouts, YYYY-MM-DD
}

const currency = "USD"

// fee is the platform's cut of an order: 2%, rounded down to a cent.
func fee(amount int64) int64 { return amount * 2 / 100 }

func (f *flow) printf(format string, a ...any) { fmt.Fprintf(f.out, format, a...) }

func (f *flow) id(name string) string { return name + "-" + f.run }

// cents formats an amount in cents as a decimal.
func cents(v int64) string {
	sign := ""
	if v < 0 {
		sign, v = "-", -v
	}
	return fmt.Sprintf("%s%d.%02d", sign, v/100, v%100)
}

// note records the journal entries of a transfer.
func (f *flow) note(t *ledgerd.Transfer) {
	for _, e := range t.Entries {
		f.lastSeq = max(f.lastSeq, e.Seq)
	}
}

func (f *flow) all(ctx context.Context) error {
	steps := []struct {
		title string
		fn    func(context.Context) error
	}{
		{"Open the accounts", f.open},
		{"Customers top up their wallets in one atomic batch", f.topUp},
		{"Orders place holds on the customers' wallets", f.holds},
		{"Capture, partly capture and void the holds", f.captures},
		{"Pay the merchants out in one batch; the bank rejects one payout", f.payouts},
		{"The webhook's view of every account against the ledger", f.webhook},
		{"Reconcile the bank's statement", f.reconcile},
		{"Invariants", f.invariants},
	}
	for i, s := range steps {
		f.printf("\n%d. %s\n", i+1, s.title)
		if err := s.fn(ctx); err != nil {
			return fmt.Errorf("step %d (%s): %w", i+1, strings.ToLower(s.title[:1])+s.title[1:], err)
		}
	}
	f.printf("\nDone: run %s\n", f.run)
	return nil
}

// The accounts of a run.
var (
	customers = []string{"alice", "bob"}
	merchants = []string{"cafe", "books", "florist"}
)

func (f *flow) open(ctx context.Context) error {
	type acct struct {
		name   string
		normal ledgerd.Direction
		wallet bool
		what   string
	}
	list := []acct{{"bank", ledgerd.Debit, false, "the platform's bank account (an asset)"}}
	for _, n := range customers {
		list = append(list, acct{n, ledgerd.Credit, true, "customer wallet"})
	}
	for _, n := range merchants {
		list = append(list, acct{n, ledgerd.Credit, true, "merchant wallet"})
	}
	list = append(list, acct{"fees", ledgerd.Credit, false, "the platform's fee revenue"},
		acct{"bank-charges", ledgerd.Debit, false, "what the bank charges the platform (an expense)"})
	for _, a := range list {
		id := f.id(a.name)
		// The view follows the account before it exists, so no entry on
		// it can arrive first.
		f.recv.follow(id, a.normal, a.wallet)
		if _, err := f.c.CreateAccount(ctx, ledgerd.AccountRequest{ID: id, Currency: currency, NormalBalance: a.normal,
			NonNegative: a.wallet, Metadata: map[string]string{"run": f.run}}); err != nil {
			return err
		}
		f.accounts = append(f.accounts, id)
		f.printf("   %-22s %s\n", id, a.what)
	}
	return nil
}

func (f *flow) topUp(ctx context.Context) error {
	amounts := map[string]int64{"alice": 20000, "bob": 5000}
	var batch []ledgerd.TransferRequest
	for _, n := range customers {
		t := ledgerd.Move(currency, f.id("bank"), f.id(n), amounts[n])
		t.Reference = "topup-" + f.id(n)
		batch = append(batch, t)
	}
	items, err := f.c.CreateTransferBatch(ctx, batch)
	if err != nil {
		return err
	}
	for i, it := range items {
		f.note(it.Transfer)
		f.topups = append(f.topups, it.Transfer)
		f.printf("   %-14s %s  %s tops up %s\n", it.Status, it.Transfer.ID, customers[i], cents(amounts[customers[i]]))
	}
	return f.balances(ctx, customers...)
}

// order is a purchase paid from a wallet.
type order struct {
	name, customer, merchant string
	amount                   int64
	hold                     *ledgerd.Transfer
}

// orders, in the order they are placed. bob's 80.00 is more than his
// wallet holds.
func (f *flow) orders() []*order {
	return []*order{
		{name: "coffee", customer: "alice", merchant: "cafe", amount: 4200},
		{name: "novels", customer: "alice", merchant: "books", amount: 12000},
		{name: "atlas", customer: "bob", merchant: "books", amount: 8000},
		{name: "bouquet", customer: "bob", merchant: "florist", amount: 2500},
		{name: "lunch", customer: "bob", merchant: "cafe", amount: 1500},
	}
}

// split is an order's postings: the customer pays the price, the merchant
// gets it less the platform's fee.
func (f *flow) split(customer, merchant string, amount int64) []ledgerd.PostingRequest {
	return []ledgerd.PostingRequest{
		{Account: f.id(customer), Direction: ledgerd.Debit, Amount: amount},
		{Account: f.id(merchant), Direction: ledgerd.Credit, Amount: amount - fee(amount)},
		{Account: f.id("fees"), Direction: ledgerd.Credit, Amount: fee(amount)},
	}
}

func (f *flow) holds(ctx context.Context) error {
	byName := map[string]*order{}
	for _, o := range f.orders() {
		t, err := f.c.CreateTransfer(ctx, ledgerd.TransferRequest{Currency: currency, Pending: true,
			TimeoutSeconds: 7 * 24 * 3600, Reference: "order-" + o.name + "-" + f.run,
			Postings: f.split(o.customer, o.merchant, o.amount)})
		switch {
		case o.name == "atlas":
			if !ledgerd.IsCode(err, ledgerd.CodeLimitExceeded) {
				return fmt.Errorf("an order beyond bob's wallet: want %s, got %v", ledgerd.CodeLimitExceeded, err)
			}
			f.printf("   %-8s %s from %s refused: %s\n", o.name, cents(o.amount), o.customer, ledgerd.ErrorCode(err))
			continue
		case err != nil:
			return fmt.Errorf("order %s: %w", o.name, err)
		}
		f.note(t)
		o.hold = t
		byName[o.name] = o
		f.printf("   %-8s %s from %s held for %s as %s (fee %s)\n", o.name, cents(o.amount), o.customer, o.merchant, t.ID, cents(fee(o.amount)))
	}
	f.held = byName
	return f.balances(ctx, customers...)
}

func (f *flow) captures(ctx context.Context) error {
	for _, name := range []string{"coffee", "bouquet"} {
		o := f.held[name]
		t, err := f.c.PostTransfer(ctx, o.hold.ID, nil)
		if err != nil {
			return fmt.Errorf("capturing %s: %w", name, err)
		}
		f.note(t)
		f.printf("   %-8s captured in full: %s\n", name, t.State)
	}
	// One of the novels is out of stock: capture 90.00 of the 120.00 and
	// release the rest.
	o := f.held["novels"]
	part := int64(9000)
	t, err := f.c.PostTransfer(ctx, o.hold.ID, &ledgerd.Amounts{Postings: []ledgerd.PartialAmount{
		{Account: f.id(o.customer), Amount: part},
		{Account: f.id(o.merchant), Amount: part - fee(part)},
		{Account: f.id("fees"), Amount: fee(part)},
	}})
	if err != nil {
		return fmt.Errorf("capturing part of novels: %w", err)
	}
	f.note(t)
	f.printf("   %-8s captured %s of %s, the rest released: %s\n", "novels", cents(part), cents(o.amount), t.State)
	o = f.held["lunch"]
	if t, err = f.c.VoidTransfer(ctx, o.hold.ID); err != nil {
		return fmt.Errorf("voiding lunch: %w", err)
	}
	f.note(t)
	f.printf("   %-8s cancelled, the hold voided: %s\n", "lunch", t.State)
	return f.balances(ctx, append(append([]string{}, customers...), merchants...)...)
}

func (f *flow) payouts(ctx context.Context) error {
	ref := "payout-" + f.run
	var batch []ledgerd.TransferRequest
	var who []string
	for _, n := range merchants {
		a, err := f.c.GetAccount(ctx, f.id(n))
		if err != nil {
			return err
		}
		if a.Balance.Available <= 0 {
			continue
		}
		t := ledgerd.Move(currency, f.id(n), f.id("bank"), a.Balance.Available)
		t.Pending, t.TimeoutSeconds, t.Reference = true, 3*24*3600, ref
		t.Metadata = map[string]string{"merchant": n}
		batch = append(batch, t)
		who = append(who, n)
	}
	items, err := f.c.CreateTransferBatch(ctx, batch)
	if err != nil {
		return err
	}
	f.printf("   batch %s: %d payouts held until the bank answers\n", ref, len(items))
	var paid int64
	for i, it := range items {
		f.note(it.Transfer)
		amount := it.Transfer.Postings[0].Amount
		var t *ledgerd.Transfer
		if who[i] == "florist" { // the bank rejects the florist's account details
			t, err = f.c.VoidTransfer(ctx, it.Transfer.ID)
			if err == nil {
				f.printf("   %-8s %8s rejected by the bank, voided: back in the wallet\n", who[i], cents(amount))
			}
		} else {
			t, err = f.c.PostTransfer(ctx, it.Transfer.ID, nil)
			if err == nil {
				paid += amount
				f.payDay = t.CreatedAt.UTC().Format(time.DateOnly)
				f.printf("   %-8s %8s paid\n", who[i], cents(amount))
			}
		}
		if err != nil {
			return fmt.Errorf("settling %s's payout: %w", who[i], err)
		}
		f.note(t)
	}
	f.paid = paid
	return f.balances(ctx, merchants...)
}

func (f *flow) webhook(ctx context.Context) error {
	if err := f.recv.waitFor(f.lastSeq, f.hookWait); err != nil {
		return err
	}
	for _, id := range f.accounts {
		a, err := f.c.GetAccount(ctx, id)
		if err != nil {
			return err
		}
		b, v := a.Balance, f.recv.totals(id)
		if v != (totals{b.DebitsPosted, b.CreditsPosted, b.DebitsPending, b.CreditsPending}) {
			return fmt.Errorf("%s: the webhook's view %+v, the ledger %+v", id, v, b)
		}
	}
	deliveries, dups, refused := f.recv.stats()
	f.printf("   %d accounts agree with the ledger through entry %d (%d deliveries, %d entries delivered again and skipped, %d refused)\n",
		len(f.accounts), f.lastSeq, deliveries, dups, refused)
	f.printf("   what alice was told:\n")
	for _, n := range f.recv.noticesFor(f.id("alice")) {
		f.printf("     #%-5d %-12s posted %8s  held %8s  (%s)\n", n.Seq, n.Kind, cents(n.Posted), cents(n.Pending), n.Transfer)
	}
	return nil
}

func (f *flow) reconcile(ctx context.Context) error {
	bank := f.id("bank")
	// The statement the bank sends: the two top-ups, the payout batch as
	// one line, and its own charge, which the ledger does not know of yet.
	// Dates are the days the ledger booked them, so the example works on
	// any day; a real statement brings its own.
	var sb strings.Builder
	sb.WriteString("external_id,date,amount,currency,reference\n")
	for _, t := range f.topups {
		fmt.Fprintf(&sb, "bk-%s,%s,%s,%s,%s\n", t.Reference, t.CreatedAt.UTC().Format(time.DateOnly),
			cents(t.Postings[0].Amount), currency, t.Reference)
	}
	day := f.payDay
	fmt.Fprintf(&sb, "bk-payout-%s,%s,%s,%s,payout-%s\n", f.run, day, cents(-f.paid), currency, f.run)
	const charge = 150
	fmt.Fprintf(&sb, "bk-charge-%s,%s,%s,%s,\n", f.run, day, cents(-charge), currency)
	statement := sb.String()

	r, err := f.c.Reconcile(ctx, bank, strings.NewReader(statement), ledgerd.ReconcileParams{})
	if err != nil {
		return err
	}
	f.report(r)
	if len(r.Matched) != 3 || len(r.MissingInLedger) != 1 || len(r.MissingInStatement) != 0 || len(r.AmountMismatches) != 0 {
		return fmt.Errorf("first run: want 3 matched and the charge missing in the ledger, got %+v", r.Summary)
	}
	if r.Summary.BatchMatches != 1 {
		return fmt.Errorf("first run: the payout did not match as one batch: %+v", r.Summary)
	}

	f.printf("   book the bank's charge and reconcile again, saving the run\n")
	t, err := f.c.CreateTransfer(ctx, ledgerd.TransferRequest{Currency: currency, Reference: "bank-charge-" + f.run,
		Postings: []ledgerd.PostingRequest{
			{Account: f.id("bank-charges"), Direction: ledgerd.Debit, Amount: charge},
			{Account: bank, Direction: ledgerd.Credit, Amount: charge},
		}})
	if err != nil {
		return err
	}
	f.note(t)
	r, err = f.c.Reconcile(ctx, bank, strings.NewReader(statement), ledgerd.ReconcileParams{Save: true, ID: "recon-" + f.run})
	if err != nil {
		return err
	}
	f.report(r)
	if r.Reconciliation == nil || r.Reconciliation.Summary.Breaks != 0 || len(r.Matched) != 4 {
		return fmt.Errorf("second run: want every line matched and no breaks, got %+v", r.Summary)
	}
	rv, err := f.c.ConfirmMatches(ctx, r.Reconciliation.ID, ledgerd.ReviewRequest{All: true, Note: "checked against the payout report"})
	if err != nil {
		return err
	}
	s := rv.Reconciliation.Summary
	f.printf("   run %s saved and confirmed: %d matches confirmed, %d breaks\n", rv.Reconciliation.ID, s.Confirmed, s.Breaks)
	if s.Confirmed != 4 || s.Proposed != 0 {
		return fmt.Errorf("confirming: %+v", s)
	}
	return f.balances(ctx, "bank", "fees", "bank-charges")
}

func (f *flow) report(r *ledgerd.ReconcileReport) {
	for _, m := range r.Matched {
		n := max(1, len(m.Postings))
		f.printf("   matched          %-28s %8s -> %d movement%s by %s\n", m.ExternalID, cents(m.Amount+m.Difference),
			n, map[bool]string{true: "", false: "s"}[n == 1], m.MatchedBy)
	}
	for _, l := range r.MissingInLedger {
		f.printf("   not in ledger:   %-28s %8s\n", l.ExternalID, cents(l.Amount))
	}
	for _, m := range r.MissingInStatement {
		f.printf("   not in statement: %s %s\n", m.TransferID, cents(m.Amount))
	}
}

func (f *flow) invariants(ctx context.Context) error {
	inv, err := f.admin.Invariants(ctx)
	if err != nil {
		return err
	}
	f.printf("   ok: %v\n", inv.OK)
	if !inv.OK {
		return errors.New("the server found an invariant violated")
	}
	return nil
}

// balances prints accounts' balances.
func (f *flow) balances(ctx context.Context, names ...string) error {
	for _, n := range names {
		a, err := f.c.GetAccount(ctx, f.id(n))
		if err != nil {
			return err
		}
		b := a.Balance
		f.printf("   %-22s posted %8s  pending %8s  available %8s\n", a.ID, cents(b.Posted), cents(b.Pending), cents(b.Available))
	}
	return nil
}
