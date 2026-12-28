package main

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	ledgerd "github.com/laiwf94/ledgerd/client/go"
)

// The wallet's webhook receiver. ledgerd delivers the journal at least
// once and in order; the receiver checks each delivery's signature, applies
// every entry once (by its sequence) to its own view of the wallet's
// accounts, and answers 200 only after that, so a delivery it failed to
// take comes again. The view is what an application would keep to show
// balances and send notifications without asking the ledger: four running
// totals per account and a feed of the changes to each wallet. At the end
// of the flow the view must equal the ledger's balances exactly.
//
// The view is in memory, as one run of the example is its whole life. A
// service that keeps it across restarts records the sequences it applied
// with the view in one transaction; see examples/webhook.

// Headers ledgerd sends with every delivery.
const signatureHeader = "Ledgerd-Signature"

// Errors from verify.
var (
	errNoSignature  = errors.New("the signature header is missing or malformed")
	errBadSignature = errors.New("no signature matches the body")
	errStale        = errors.New("the signature's timestamp is outside the tolerance")
)

// verify checks a Ledgerd-Signature header, "t=<unix seconds>,v1=<hex>",
// against the raw body: some v1 value must be HMAC-SHA256 under the secret
// of the timestamp, a full stop and the body, compared in constant time,
// and the timestamp must be within tolerance of now, so a captured delivery
// cannot be played back later.
func verify(secret, header string, body []byte, now time.Time, tolerance time.Duration) error {
	var ts string
	var sigs [][]byte
	for _, part := range strings.Split(header, ",") {
		k, v, ok := strings.Cut(strings.TrimSpace(part), "=")
		if !ok {
			return errNoSignature
		}
		switch k {
		case "t":
			if ts != "" {
				return errNoSignature
			}
			ts = v
		case "v1":
			b, err := hex.DecodeString(v)
			if err != nil || len(b) != sha256.Size {
				return errNoSignature
			}
			sigs = append(sigs, b)
		}
	}
	sec, err := strconv.ParseInt(ts, 10, 64)
	if err != nil || len(sigs) == 0 || len(ts) > 19 {
		return errNoSignature
	}
	m := hmac.New(sha256.New, []byte(secret))
	m.Write([]byte(ts))
	m.Write([]byte{'.'})
	m.Write(body)
	want := m.Sum(nil)
	match := false
	for _, s := range sigs {
		if hmac.Equal(s, want) {
			match = true
		}
	}
	if !match {
		return errBadSignature
	}
	if d := now.Sub(time.Unix(sec, 0)); d > tolerance || d < -tolerance {
		return errStale
	}
	return nil
}

// delivery is the body of a webhook request.
type delivery struct {
	ID       string              `json:"id"`
	Endpoint string              `json:"endpoint"`
	Replay   bool                `json:"replay"`
	Entries  []ledgerd.FeedEntry `json:"entries"`
}

// totals are an account's four running totals, as the ledger keeps them.
type totals struct {
	DebitsPosted, CreditsPosted, DebitsPending, CreditsPending int64
}

// notice is one change to a wallet, as a user would be told of it.
type notice struct {
	Seq      uint64
	Account  string
	Kind     string
	Transfer string
	// Posted and Pending are the changes on the account's normal side:
	// positive when money arrives or is reserved for it.
	Posted, Pending int64
}

// receiver applies deliveries to the view.
type receiver struct {
	secret    string
	tolerance time.Duration
	now       func() time.Time

	mu         sync.Mutex
	normal     map[string]ledgerd.Direction // the accounts the view follows
	wallets    map[string]bool              // the ones whose changes are notices
	seen       map[uint64]bool
	highest    uint64
	view       map[string]*totals
	notices    []notice
	deliveries int
	duplicates int // entries delivered again and skipped
	refused    int // requests answered 4xx
	grew       chan struct{}
}

func newReceiver(secret string, now func() time.Time) *receiver {
	return &receiver{secret: secret, tolerance: 5 * time.Minute, now: now,
		normal: map[string]ledgerd.Direction{}, wallets: map[string]bool{}, seen: map[uint64]bool{},
		view: map[string]*totals{}, grew: make(chan struct{})}
}

// follow adds an account to the view, before any entry touches it.
func (r *receiver) follow(id string, normal ledgerd.Direction, wallet bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.normal[id] = normal
	r.wallets[id] = wallet
	r.view[id] = &totals{}
}

const maxDelivery = 16 << 20

func (r *receiver) ServeHTTP(w http.ResponseWriter, req *http.Request) {
	body, err := io.ReadAll(io.LimitReader(req.Body, maxDelivery+1))
	if err != nil {
		http.Error(w, "reading the body", http.StatusBadRequest)
		return
	}
	if len(body) > maxDelivery {
		r.refuse(w, http.StatusRequestEntityTooLarge, "delivery too large")
		return
	}
	if err := verify(r.secret, req.Header.Get(signatureHeader), body, r.now(), r.tolerance); err != nil {
		r.refuse(w, http.StatusUnauthorized, err.Error())
		return
	}
	var d delivery
	if err := json.Unmarshal(body, &d); err != nil {
		r.refuse(w, http.StatusBadRequest, "not a delivery: "+err.Error())
		return
	}
	r.apply(d)
	w.WriteHeader(http.StatusOK)
}

func (r *receiver) refuse(w http.ResponseWriter, status int, msg string) {
	r.mu.Lock()
	r.refused++
	r.mu.Unlock()
	http.Error(w, msg, status)
}

// apply adds each entry not seen before to the view.
func (r *receiver) apply(d delivery) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.deliveries++
	for _, e := range d.Entries {
		if r.seen[e.Seq] {
			r.duplicates++
			continue
		}
		r.seen[e.Seq] = true
		for _, ln := range e.Lines {
			t, ok := r.view[ln.Account]
			if !ok {
				continue
			}
			if ln.Direction == ledgerd.Debit {
				t.DebitsPosted += ln.Posted
				t.DebitsPending += ln.Pending
			} else {
				t.CreditsPosted += ln.Posted
				t.CreditsPending += ln.Pending
			}
			if r.wallets[ln.Account] {
				sign := int64(1)
				if ln.Direction != r.normal[ln.Account] {
					sign = -1
				}
				r.notices = append(r.notices, notice{Seq: e.Seq, Account: ln.Account, Kind: e.Kind,
					Transfer: e.TransferID, Posted: sign * ln.Posted, Pending: sign * ln.Pending})
			}
		}
		if e.Seq > r.highest {
			r.highest = e.Seq
		}
	}
	close(r.grew)
	r.grew = make(chan struct{})
}

// waitFor blocks until every entry up to seq has been applied, or the
// deadline passes. Entries of other accounts count too: the endpoint gets
// the whole journal, and the view needs all of them up to seq.
func (r *receiver) waitFor(seq uint64, timeout time.Duration) error {
	deadline := time.NewTimer(timeout)
	defer deadline.Stop()
	for {
		r.mu.Lock()
		done, grew := r.highest >= seq, r.grew
		r.mu.Unlock()
		if done {
			return nil
		}
		select {
		case <-grew:
		case <-deadline.C:
			r.mu.Lock()
			defer r.mu.Unlock()
			return fmt.Errorf("the webhook delivered through entry %d in %v, not %d", r.highest, timeout, seq)
		}
	}
}

// totals returns the view of an account.
func (r *receiver) totals(id string) totals {
	r.mu.Lock()
	defer r.mu.Unlock()
	if t, ok := r.view[id]; ok {
		return *t
	}
	return totals{}
}

// noticesFor returns the notices of an account in sequence order.
func (r *receiver) noticesFor(id string) []notice {
	r.mu.Lock()
	defer r.mu.Unlock()
	var out []notice
	for _, n := range r.notices {
		if n.Account == id {
			out = append(out, n)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Seq < out[j].Seq })
	return out
}

// stats returns how many deliveries came, how many entries were skipped as
// already applied and how many requests were refused.
func (r *receiver) stats() (deliveries, duplicates, refused int) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.deliveries, r.duplicates, r.refused
}
