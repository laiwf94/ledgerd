package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"
)

// StatusError is an answer from a target that was not a success.
type StatusError struct {
	Status int
	Code   string // the target's error code, when it gave one
}

func (e *StatusError) Error() string {
	if e.Code == "" {
		return fmt.Sprintf("HTTP %d", e.Status)
	}
	return fmt.Sprintf("HTTP %d %s", e.Status, e.Code)
}

// Class is how reports count the error: the status and code.
func (e *StatusError) Class() string {
	if e.Code == "" {
		return strconv.Itoa(e.Status)
	}
	return strconv.Itoa(e.Status) + " " + e.Code
}

// ledgerdTarget drives ledgerd's HTTP API.
type ledgerdTarget struct {
	base     string
	auth     string
	currency string
	client   *http.Client
	bufs     sync.Pool
}

// pendingTimeout is how long a reservation may stay open, far longer than
// any run, so none expires while the workload means to post it.
const pendingTimeout = 3600

func newLedgerdTarget(base, key string, conns int, timeout time.Duration) (*ledgerdTarget, error) {
	if err := checkBaseURL(base); err != nil {
		return nil, err
	}
	return &ledgerdTarget{
		base:     strings.TrimRight(base, "/"),
		auth:     "Bearer " + key,
		currency: "USD",
		client:   newHTTPClient(conns, timeout),
		bufs:     sync.Pool{New: func() any { return new(bytes.Buffer) }},
	}, nil
}

// newHTTPClient keeps up to conns connections to one host open and never
// goes through a proxy, so every target is measured over the same plain
// HTTP/1.1 connections.
func newHTTPClient(conns int, timeout time.Duration) *http.Client {
	tr := &http.Transport{
		Proxy:               nil,
		MaxIdleConns:        conns,
		MaxIdleConnsPerHost: conns,
		IdleConnTimeout:     90 * time.Second,
		DisableCompression:  true,
		ForceAttemptHTTP2:   false,
	}
	return &http.Client{Transport: tr, Timeout: timeout}
}

// checkBaseURL refuses a base URL that is not http or https.
func checkBaseURL(base string) error {
	u, err := url.Parse(base)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		return fmt.Errorf("url %q is not an http or https URL", base)
	}
	return nil
}

func (*ledgerdTarget) Name() string { return "ledgerd" }

// Ready answers nil once the server reports itself ready to serve.
func (t *ledgerdTarget) Ready(ctx context.Context) error {
	return t.do(ctx, http.MethodGet, "/readyz", nil, nil)
}

// do sends one request and reads the whole answer, so the connection goes
// back to the pool. A 2xx answer's body is decoded into out when out is
// not nil; any other answer is a StatusError carrying the error code.
func (t *ledgerdTarget) do(ctx context.Context, method, path string, body []byte, out any) error {
	var rd io.Reader
	if body != nil {
		rd = bytes.NewReader(body)
	}
	req, err := http.NewRequestWithContext(ctx, method, t.base+path, rd)
	if err != nil {
		return err
	}
	req.Header.Set("Authorization", t.auth)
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
			Error struct {
				Code string `json:"code"`
			} `json:"error"`
		}
		json.Unmarshal(buf.Bytes(), &e)
		return &StatusError{Status: resp.StatusCode, Code: e.Error.Code}
	}
	if out != nil {
		if err := json.Unmarshal(buf.Bytes(), out); err != nil {
			return fmt.Errorf("%s %s: answer is not the JSON expected: %w", method, path, err)
		}
	}
	return nil
}

func (t *ledgerdTarget) CreateAccounts(ctx context.Context, ids []string) error {
	return parallel(ctx, len(ids), 32, func(i int) error {
		body := []byte(`{"id":` + strconv.Quote(ids[i]) + `,"currency":"` + t.currency + `","normal_balance":"credit"}`)
		if err := t.do(ctx, http.MethodPost, "/v1/accounts", body, nil); err != nil {
			return fmt.Errorf("open account %s: %w", ids[i], err)
		}
		return nil
	})
}

// transferBody writes a two-posting transfer without reflection, so the
// generator spends its time waiting on the target, not encoding.
func (t *ledgerdTarget) transferBody(debit, credit string, amount int64, pending bool) []byte {
	b := make([]byte, 0, 192)
	b = append(b, `{"currency":"`...)
	b = append(b, t.currency...)
	b = append(b, '"')
	if pending {
		b = append(b, `,"pending":true,"timeout_seconds":`...)
		b = strconv.AppendInt(b, pendingTimeout, 10)
	}
	b = append(b, `,"postings":[{"account":`...)
	b = strconv.AppendQuote(b, debit)
	b = append(b, `,"direction":"debit","amount":`...)
	b = strconv.AppendInt(b, amount, 10)
	b = append(b, `},{"account":`...)
	b = strconv.AppendQuote(b, credit)
	b = append(b, `,"direction":"credit","amount":`...)
	b = strconv.AppendInt(b, amount, 10)
	b = append(b, `}]}`...)
	return b
}

func (t *ledgerdTarget) Transfer(ctx context.Context, debit, credit string, amount int64) error {
	return t.do(ctx, http.MethodPost, "/v1/transfers", t.transferBody(debit, credit, amount, false), nil)
}

func (t *ledgerdTarget) Reserve(ctx context.Context, debit, credit string, amount int64) (string, error) {
	var out struct {
		ID string `json:"id"`
	}
	if err := t.do(ctx, http.MethodPost, "/v1/transfers", t.transferBody(debit, credit, amount, true), &out); err != nil {
		return "", err
	}
	if out.ID == "" {
		return "", fmt.Errorf("pending transfer created without an id")
	}
	return out.ID, nil
}

func (t *ledgerdTarget) Post(ctx context.Context, id string) error {
	return t.do(ctx, http.MethodPost, "/v1/transfers/"+url.PathEscape(id)+"/post", []byte("{}"), nil)
}

func (t *ledgerdTarget) Void(ctx context.Context, id string) error {
	return t.do(ctx, http.MethodPost, "/v1/transfers/"+url.PathEscape(id)+"/void", []byte("{}"), nil)
}

func (t *ledgerdTarget) Balance(ctx context.Context, id string) error {
	return t.do(ctx, http.MethodGet, "/v1/accounts/"+url.PathEscape(id), nil, nil)
}

// parallel runs f(0) to f(n-1) on up to width goroutines and returns the
// first error, after which the rest are skipped.
func parallel(ctx context.Context, n, width int, f func(int) error) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	next := make(chan int)
	errs := make(chan error, 1)
	var wg sync.WaitGroup
	for range min(width, n) {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := range next {
				if err := f(i); err != nil {
					select {
					case errs <- err:
					default:
					}
					cancel()
				}
			}
		}()
	}
feed:
	for i := range n {
		select {
		case next <- i:
		case <-ctx.Done():
			break feed
		}
	}
	close(next)
	wg.Wait()
	select {
	case err := <-errs:
		return err
	default:
		return ctx.Err()
	}
}
