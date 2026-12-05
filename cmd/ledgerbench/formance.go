package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// formanceTarget drives the v2 HTTP API of Formance Ledger.
//
// Formance has neither account creation nor pending transfers, so the
// adapter maps the workloads onto what it does have, as its own
// documentation suggests:
//
//   - CreateAccounts sets one metadata key on each address, which is the
//     write that brings an account into existence before it moves money.
//   - Transfer is one transaction of one posting, sent with force=true so
//     the source may go negative, as ledgerd accounts opened without
//     limits may.
//   - Reserve moves the amount from the debit account to an escrow
//     account of its own (<debit>:hold:<n>); Post moves it on from escrow
//     to the credit account and Void moves it back. Each step is one
//     transaction, as each is one request to ledgerd.
//   - Balance reads the account with its volumes expanded.
type formanceTarget struct {
	base   string // http://host:port/v2/<ledger>
	root   string // http://host:port
	ledger string
	auth   string
	asset  string
	client *http.Client
	bufs   sync.Pool

	holdSeq atomic.Uint64
	holds   sync.Map // escrow address -> formanceHold
}

type formanceHold struct {
	debit, credit string
	amount        int64
}

// formanceAddress is Formance's rule for account addresses: segments of
// letters, digits, underscores and hyphens joined by colons.
var formanceAddress = regexp.MustCompile(`^[a-zA-Z0-9_-]+(:[a-zA-Z0-9_-]+)*$`)

// formanceLedgerName is Formance's rule for ledger names.
var formanceLedgerName = regexp.MustCompile(`^[0-9a-zA-Z_-]{1,63}$`)

func newFormanceTarget(base, ledger, key string, conns int, timeout time.Duration) (*formanceTarget, error) {
	if err := checkBaseURL(base); err != nil {
		return nil, err
	}
	if !formanceLedgerName.MatchString(ledger) {
		return nil, fmt.Errorf("ledger name %q is not 1 to 63 letters, digits, hyphens or underscores", ledger)
	}
	root := strings.TrimRight(base, "/")
	t := &formanceTarget{
		base:   root + "/v2/" + ledger,
		root:   root,
		ledger: ledger,
		asset:  "USD/2",
		client: newHTTPClient(conns, timeout),
		bufs:   sync.Pool{New: func() any { return new(bytes.Buffer) }},
	}
	if key != "" {
		t.auth = "Bearer " + key
	}
	return t, nil
}

func (*formanceTarget) Name() string { return "formance" }

// do sends one request and reads the whole answer. A 2xx answer's body is
// decoded into out when out is not nil; any other answer is a StatusError
// carrying Formance's errorCode.
func (t *formanceTarget) do(ctx context.Context, method, url string, body []byte, out any) error {
	var rd io.Reader
	if body != nil {
		rd = bytes.NewReader(body)
	}
	req, err := http.NewRequestWithContext(ctx, method, url, rd)
	if err != nil {
		return err
	}
	if t.auth != "" {
		req.Header.Set("Authorization", t.auth)
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := t.client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	buf := t.bufs.Get().(*bytes.Buffer)
	defer t.bufs.Put(buf)
	buf.Reset()
	if _, err := buf.ReadFrom(resp.Body); err != nil {
		return err
	}
	if resp.StatusCode/100 != 2 {
		var e struct {
			ErrorCode string `json:"errorCode"`
		}
		json.Unmarshal(buf.Bytes(), &e)
		return &StatusError{Status: resp.StatusCode, Code: e.ErrorCode}
	}
	if out != nil {
		if err := json.Unmarshal(buf.Bytes(), out); err != nil {
			return fmt.Errorf("%s %s: answer is not the JSON expected: %w", method, url, err)
		}
	}
	return nil
}

// Ready answers nil once the server answers its info endpoint.
func (t *formanceTarget) Ready(ctx context.Context) error {
	return t.do(ctx, http.MethodGet, t.root+"/_info", nil, nil)
}

// CreateAccounts creates the ledger if it does not exist and then each
// account.
func (t *formanceTarget) CreateAccounts(ctx context.Context, ids []string) error {
	for _, id := range ids {
		if !formanceAddress.MatchString(id) {
			return fmt.Errorf("account %q is not a Formance address", id)
		}
	}
	err := t.do(ctx, http.MethodPost, t.base, []byte("{}"), nil)
	var se *StatusError
	if err != nil && !(errors.As(err, &se) && se.Code == "LEDGER_ALREADY_EXISTS") {
		return fmt.Errorf("create ledger %s: %w", t.ledger, err)
	}
	return parallel(ctx, len(ids), 32, func(i int) error {
		if err := t.do(ctx, http.MethodPost, t.base+"/accounts/"+url.PathEscape(ids[i])+"/metadata", []byte(`{"opened_by":"ledgerbench"}`), nil); err != nil {
			return fmt.Errorf("open account %s: %w", ids[i], err)
		}
		return nil
	})
}

// transactionBody writes a one-posting transaction without reflection.
func (t *formanceTarget) transactionBody(source, destination string, amount int64) []byte {
	b := make([]byte, 0, 160)
	b = append(b, `{"postings":[{"source":`...)
	b = strconv.AppendQuote(b, source)
	b = append(b, `,"destination":`...)
	b = strconv.AppendQuote(b, destination)
	b = append(b, `,"amount":`...)
	b = strconv.AppendInt(b, amount, 10)
	b = append(b, `,"asset":"`...)
	b = append(b, t.asset...)
	b = append(b, `"}]}`...)
	return b
}

func (t *formanceTarget) send(ctx context.Context, source, destination string, amount int64) error {
	return t.do(ctx, http.MethodPost, t.base+"/transactions?force=true", t.transactionBody(source, destination, amount), nil)
}

func (t *formanceTarget) Transfer(ctx context.Context, debit, credit string, amount int64) error {
	return t.send(ctx, debit, credit, amount)
}

func (t *formanceTarget) Reserve(ctx context.Context, debit, credit string, amount int64) (string, error) {
	escrow := debit + ":hold:" + strconv.FormatUint(t.holdSeq.Add(1), 10)
	if err := t.send(ctx, debit, escrow, amount); err != nil {
		return "", err
	}
	t.holds.Store(escrow, formanceHold{debit: debit, credit: credit, amount: amount})
	return escrow, nil
}

// finish moves a hold out of escrow, to its credit account when post is
// true and back to its debit account otherwise. A hold is finished once:
// a second attempt is refused without a request.
func (t *formanceTarget) finish(ctx context.Context, escrow string, post bool) error {
	v, ok := t.holds.LoadAndDelete(escrow)
	if !ok {
		return fmt.Errorf("no open hold %s", escrow)
	}
	h := v.(formanceHold)
	to := h.debit
	if post {
		to = h.credit
	}
	return t.send(ctx, escrow, to, h.amount)
}

func (t *formanceTarget) Post(ctx context.Context, id string) error { return t.finish(ctx, id, true) }

func (t *formanceTarget) Void(ctx context.Context, id string) error { return t.finish(ctx, id, false) }

func (t *formanceTarget) Balance(ctx context.Context, id string) error {
	return t.do(ctx, http.MethodGet, t.base+"/accounts/"+url.PathEscape(id)+"?expand=volumes", nil, nil)
}
