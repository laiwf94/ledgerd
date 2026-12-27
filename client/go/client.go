// Package ledgerd is a typed Go client for the ledgerd HTTP API
// (api/openapi.yaml).
//
// Every write that takes an Idempotency-Key gets one generated for it,
// unless the caller gives its own with WithIdempotencyKey, and the same key
// is sent on every attempt. That makes a retry after a lost answer, a
// timeout or a 5xx safe: the server answers it with the stored result of
// the first attempt, so a transfer is never made twice. Reads are retried
// the same way. Writes that take no key (webhook, replication and admin
// endpoints) are retried only when the server cannot have run them: a
// refused connection, 429 rate_limited, or 429 and 503 with Retry-After.
//
// Retries wait with capped exponential backoff and jitter, at least as long
// as Retry-After asks, and stop when the context's deadline would pass
// before the next attempt. A call whose context has no deadline gets the
// client's timeout (30 s by default).
//
// The client remembers the highest Ledger-Seq it has seen. With
// WithReadYourWrites it sends that as min_seq on every read, so reads from
// a follower see the client's own writes.
package ledgerd

import (
	"bytes"
	"context"
	crand "crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync/atomic"
	"time"
)

// UserAgent is the User-Agent the client sends.
const UserAgent = "ledgerd-go/1"

// RetryPolicy says how often and how patiently a call is retried.
type RetryPolicy struct {
	// MaxAttempts is the most attempts of one call, the first included;
	// 1 turns retries off.
	MaxAttempts int
	// BaseDelay is the wait before the first retry; each retry doubles it
	// up to MaxDelay. The wait is drawn between half and all of it.
	BaseDelay time.Duration
	MaxDelay  time.Duration
}

// DefaultRetry is the retry policy of a new client.
var DefaultRetry = RetryPolicy{MaxAttempts: 5, BaseDelay: 50 * time.Millisecond, MaxDelay: 2 * time.Second}

// DefaultTimeout is how long a call whose context has no deadline may take,
// retries included.
const DefaultTimeout = 30 * time.Second

// Client calls one ledgerd server. It is safe for concurrent use.
type Client struct {
	base      string // scheme://host[/prefix], without a trailing slash
	token     string
	hc        *http.Client
	retry     RetryPolicy
	timeout   time.Duration
	ryw       bool
	newKey    func() string
	userAgent string
	strict    bool // decode with DisallowUnknownFields; only tests set it
	seen      atomic.Uint64
	sleep     func(ctx context.Context, d time.Duration) error
}

// Option configures a Client.
type Option func(*Client)

// WithToken sets the API key (or admin token) sent as a bearer token.
func WithToken(token string) Option { return func(c *Client) { c.token = token } }

// WithHTTPClient sets the HTTP client; http.DefaultClient by default.
func WithHTTPClient(hc *http.Client) Option { return func(c *Client) { c.hc = hc } }

// WithRetry sets the retry policy.
func WithRetry(p RetryPolicy) Option { return func(c *Client) { c.retry = p } }

// WithTimeout sets how long a call whose context has no deadline may take,
// retries included; zero or less leaves such calls unbounded.
func WithTimeout(d time.Duration) Option { return func(c *Client) { c.timeout = d } }

// WithReadYourWrites makes every read carry min_seq, the highest
// Ledger-Seq the client has seen, unless the call sets its own.
func WithReadYourWrites() Option { return func(c *Client) { c.ryw = true } }

// WithIdempotencyKeys sets the function that makes a key for each keyed
// write the caller gave none. nil turns automatic keys off: such writes are
// then sent without a key and retried only when they cannot have run.
func WithIdempotencyKeys(f func() string) Option { return func(c *Client) { c.newKey = f } }

// WithUserAgent sets the User-Agent header.
func WithUserAgent(ua string) Option { return func(c *Client) { c.userAgent = ua } }

// New returns a client of the server at baseURL, such as
// http://localhost:8080.
func New(baseURL string, opts ...Option) (*Client, error) {
	u, err := url.Parse(baseURL)
	if err != nil {
		return nil, fmt.Errorf("ledgerd: base URL: %w", err)
	}
	if (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" || u.RawQuery != "" || u.Fragment != "" {
		return nil, fmt.Errorf("ledgerd: base URL %q: want http(s)://host[:port][/path]", baseURL)
	}
	c := &Client{
		base:      strings.TrimSuffix(u.String(), "/"),
		hc:        http.DefaultClient,
		retry:     DefaultRetry,
		timeout:   DefaultTimeout,
		newKey:    NewIdempotencyKey,
		userAgent: UserAgent,
		sleep:     sleepCtx,
	}
	for _, o := range opts {
		o(c)
	}
	if c.retry.MaxAttempts < 1 {
		c.retry.MaxAttempts = 1
	}
	if c.retry.MaxDelay < c.retry.BaseDelay {
		c.retry.MaxDelay = c.retry.BaseDelay
	}
	if c.hc == nil {
		c.hc = http.DefaultClient
	}
	return c, nil
}

// NewIdempotencyKey returns a random key: 32 hex digits.
func NewIdempotencyKey() string {
	var b [16]byte
	_, _ = crand.Read(b[:]) // never fails (crypto/rand)
	return hex.EncodeToString(b[:])
}

// LastSeq is the highest Ledger-Seq the client has seen.
func (c *Client) LastSeq() uint64 { return c.seen.Load() }

// ResponseInfo describes how a call was answered.
type ResponseInfo struct {
	Status    int
	RequestID string
	// LedgerSeq is the journal position the answer reflects, zero when
	// the server sent none.
	LedgerSeq uint64
	// Replayed is true when the answer is the stored result of an earlier
	// request with the same idempotency key.
	Replayed bool
	// Attempts is how many requests the call made.
	Attempts       int
	IdempotencyKey string
}

// CallOption changes one call.
type CallOption func(*callOpts)

type callOpts struct {
	key    string
	minSeq *uint64
	info   *ResponseInfo
	header http.Header
}

// WithIdempotencyKey sends key as the call's Idempotency-Key instead of a
// generated one. Only writes that take a key use it.
func WithIdempotencyKey(key string) CallOption { return func(o *callOpts) { o.key = key } }

// WithMinSeq has a read answered only from a state at or after seq.
func WithMinSeq(seq uint64) CallOption { return func(o *callOpts) { o.minSeq = &seq } }

// WithResponseInfo fills info in when the call returns, also on error.
func WithResponseInfo(info *ResponseInfo) CallOption { return func(o *callOpts) { o.info = info } }

// WithHeader adds a header to the call's requests.
func WithHeader(key, value string) CallOption {
	return func(o *callOpts) {
		if o.header == nil {
			o.header = http.Header{}
		}
		o.header.Add(key, value)
	}
}

// request is one API call before it is sent.
type request struct {
	method, path string // path escaped, from the root
	query        url.Values
	body         []byte
	contentType  string
	accept       string
	keyed        bool // the endpoint takes an Idempotency-Key
	safe         bool // running the request twice is the same as once
	read         bool // the endpoint takes min_seq
	stream       bool // the response is read for as long as it runs: no default timeout
	opts         []CallOption
}

func (c *Client) get(path string, q url.Values, opts []CallOption) *request {
	return &request{method: http.MethodGet, path: path, query: q, read: true, opts: opts}
}

// write builds a JSON write; body nil sends none.
func (c *Client) write(method, path string, body any, keyed bool, opts []CallOption) (*request, error) {
	r := &request{method: method, path: path, keyed: keyed, opts: opts}
	if body != nil {
		b, err := json.Marshal(body)
		if err != nil {
			return nil, fmt.Errorf("ledgerd: encoding the request: %w", err)
		}
		r.body, r.contentType = b, "application/json"
	}
	return r, nil
}

// do sends r and decodes a JSON answer into out (nil discards it).
func (c *Client) do(ctx context.Context, r *request, out any) error {
	res, cancel, err := c.send(ctx, r)
	if err != nil {
		return err
	}
	defer cancel()
	defer res.Body.Close()
	if out == nil {
		_, _ = io.Copy(io.Discard, res.Body)
		return nil
	}
	dec := json.NewDecoder(res.Body)
	if c.strict {
		dec.DisallowUnknownFields()
	}
	if err := dec.Decode(out); err != nil {
		return fmt.Errorf("ledgerd: %s %s: decoding the answer: %w", r.method, r.path, err)
	}
	return nil
}

// send makes the attempts of r and returns the first successful answer,
// whose body the caller must close before calling cancel.
func (c *Client) send(ctx context.Context, r *request) (*http.Response, context.CancelFunc, error) {
	var o callOpts
	for _, f := range r.opts {
		f(&o)
	}
	cancel := context.CancelFunc(func() {})
	if _, ok := ctx.Deadline(); !ok && c.timeout > 0 && !r.stream {
		ctx, cancel = context.WithTimeout(ctx, c.timeout)
	}
	key := ""
	if r.keyed {
		key = o.key
		if key == "" && c.newKey != nil {
			key = c.newKey()
		}
	}
	idempotent := r.method == http.MethodGet || key != "" || r.safe
	target := c.base + r.path
	q := r.query
	if r.read {
		seq := o.minSeq
		if seq == nil && c.ryw {
			if s := c.seen.Load(); s > 0 {
				seq = &s
			}
		}
		if seq != nil {
			q = cloneValues(q)
			q.Set("min_seq", strconv.FormatUint(*seq, 10))
		}
	}
	if len(q) > 0 {
		target += "?" + q.Encode()
	}
	info := ResponseInfo{IdempotencyKey: key}
	defer func() {
		if o.info != nil {
			*o.info = info
		}
	}()
	for attempt := 1; ; attempt++ {
		info.Attempts = attempt
		req, err := http.NewRequestWithContext(ctx, r.method, target, bodyReader(r.body))
		if err != nil {
			cancel()
			return nil, nil, fmt.Errorf("ledgerd: %w", err)
		}
		c.setHeaders(req, r, key, o.header)
		res, err := c.hc.Do(req)
		var (
			last  error
			retry bool
			wait  time.Duration
		)
		if err != nil {
			if ctx.Err() != nil {
				cancel()
				return nil, nil, fmt.Errorf("ledgerd: %s %s: %w", r.method, r.path, ctx.Err())
			}
			last = fmt.Errorf("ledgerd: %s %s: %w", r.method, r.path, err)
			retry = idempotent || notSent(err)
		} else {
			c.record(res, &info)
			if res.StatusCode >= 200 && res.StatusCode < 300 {
				return res, cancel, nil
			}
			e := readError(res)
			e.Replayed = info.Replayed
			last = e
			retry, wait = retryable(e, idempotent)
		}
		if !retry || attempt >= c.retry.MaxAttempts {
			cancel()
			return nil, nil, last
		}
		wait = max(wait, c.backoff(attempt))
		if dl, ok := ctx.Deadline(); ok && time.Until(dl) < wait {
			cancel()
			return nil, nil, last
		}
		if err := c.sleep(ctx, wait); err != nil {
			cancel()
			return nil, nil, last
		}
	}
}

func (c *Client) setHeaders(req *http.Request, r *request, key string, extra http.Header) {
	for k, vs := range extra {
		req.Header[http.CanonicalHeaderKey(k)] = append([]string(nil), vs...)
	}
	if c.token != "" {
		req.Header.Set("Authorization", "Bearer "+c.token)
	}
	req.Header.Set("User-Agent", c.userAgent)
	if r.contentType != "" {
		req.Header.Set("Content-Type", r.contentType)
	}
	if r.accept != "" {
		req.Header.Set("Accept", r.accept)
	} else if req.Header.Get("Accept") == "" {
		req.Header.Set("Accept", "application/json")
	}
	if key != "" {
		req.Header.Set("Idempotency-Key", key)
	}
}

// record notes what an answer says about itself.
func (c *Client) record(res *http.Response, info *ResponseInfo) {
	info.Status = res.StatusCode
	info.RequestID = res.Header.Get("X-Request-Id")
	info.Replayed = res.Header.Get("Idempotent-Replayed") == "true"
	info.LedgerSeq = 0
	if s, err := strconv.ParseUint(res.Header.Get("Ledger-Seq"), 10, 64); err == nil {
		info.LedgerSeq = s
		for {
			cur := c.seen.Load()
			if s <= cur || c.seen.CompareAndSwap(cur, s) {
				break
			}
		}
	}
}

// retryable says whether a refused attempt may be made again and how long
// the server asked to wait.
func retryable(e *Error, idempotent bool) (bool, time.Duration) {
	if e.Replayed {
		return false, 0 // the stored outcome of the one run: final
	}
	ra := e.RetryAfter
	switch e.Status {
	case http.StatusTooManyRequests:
		// rate_limited is refused before the request is read; any other
		// 429 with Retry-After asks for a later try of a request not run.
		return e.Code == CodeRateLimited || ra > 0 || (idempotent && e.Code == ""), ra
	case http.StatusServiceUnavailable:
		// lagging (a read ahead of the server) did not run; nor did one
		// that names a Retry-After. Otherwise the outcome is unknown.
		return e.Code == CodeLagging || ra > 0 || idempotent, ra
	case http.StatusConflict:
		// The first request with this key is still running.
		return e.Code == CodeIdempotencyInProg, ra
	case http.StatusRequestTimeout, http.StatusTooEarly, http.StatusInternalServerError,
		http.StatusBadGateway, http.StatusGatewayTimeout, 499:
		return idempotent, ra
	}
	return false, 0
}

// notSent reports whether a transport error happened before the request
// could reach the server: the connection was never made.
func notSent(err error) bool {
	var op *net.OpError
	return errors.As(err, &op) && op.Op == "dial"
}

// backoff is the wait before retry n (n from 1): BaseDelay doubled n-1
// times, capped at MaxDelay, drawn between half and all of it.
func (c *Client) backoff(n int) time.Duration {
	d := c.retry.BaseDelay
	for i := 1; i < n && d < c.retry.MaxDelay; i++ {
		d *= 2
	}
	d = min(d, c.retry.MaxDelay)
	if d <= 0 {
		return 0
	}
	return d/2 + rand.N(d/2+1)
}

func sleepCtx(ctx context.Context, d time.Duration) error {
	if d <= 0 {
		return ctx.Err()
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C:
		return nil
	}
}

// readError reads a refusal's body, closing it.
func readError(res *http.Response) *Error {
	defer res.Body.Close()
	b, _ := io.ReadAll(io.LimitReader(res.Body, 1<<20))
	_, _ = io.Copy(io.Discard, io.LimitReader(res.Body, 1<<20))
	var body struct {
		Error   *Error      `json:"error"`
		Results []BatchItem `json:"results"`
	}
	e := &Error{}
	if json.Unmarshal(b, &body) == nil && body.Error != nil && body.Error.Code != "" {
		e = body.Error
		e.Results = body.Results
	} else {
		msg := strings.TrimSpace(string(b))
		if len(msg) > 200 {
			msg = msg[:200]
		}
		if msg == "" {
			msg = http.StatusText(res.StatusCode)
		}
		e.Message = msg
	}
	e.Status = res.StatusCode
	if e.RequestID == "" {
		e.RequestID = res.Header.Get("X-Request-Id")
	}
	if s, err := strconv.Atoi(res.Header.Get("Retry-After")); err == nil && s > 0 {
		e.RetryAfter = time.Duration(s) * time.Second
	}
	return e
}

func bodyReader(b []byte) io.Reader {
	if b == nil {
		return nil
	}
	return bytes.NewReader(b)
}

func cloneValues(q url.Values) url.Values {
	out := make(url.Values, len(q)+1)
	for k, v := range q {
		out[k] = append([]string(nil), v...)
	}
	return out
}

// query builds query strings, leaving out empty values.
type query url.Values

func (q query) str(k, v string) {
	if v != "" {
		q[k] = []string{v}
	}
}

func (q query) uint(k string, v uint64) {
	if v != 0 {
		q[k] = []string{strconv.FormatUint(v, 10)}
	}
}

func (q query) int(k string, v int) {
	if v != 0 {
		q[k] = []string{strconv.Itoa(v)}
	}
}

func (q query) metadata(m map[string]string) {
	for k, v := range m {
		q["metadata["+k+"]"] = []string{v}
	}
}

func (q query) values() url.Values { return url.Values(q) }

func esc(s string) string { return url.PathEscape(s) }

// call sends r and returns its JSON answer as a T.
func call[T any](ctx context.Context, c *Client, r *request) (*T, error) {
	var out T
	if err := c.do(ctx, r, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

// callWrite sends a JSON write and returns its answer as a T.
func callWrite[T any](ctx context.Context, c *Client, method, path string, body any, keyed bool, opts []CallOption) (*T, error) {
	r, err := c.write(method, path, body, keyed, opts)
	if err != nil {
		return nil, err
	}
	return call[T](ctx, c, r)
}

// bytes sends r and returns its whole answer.
func (c *Client) bytes(ctx context.Context, r *request) ([]byte, error) {
	res, cancel, err := c.send(ctx, r)
	if err != nil {
		return nil, err
	}
	defer cancel()
	defer res.Body.Close()
	b, err := io.ReadAll(res.Body)
	if err != nil {
		return nil, fmt.Errorf("ledgerd: %s %s: reading the answer: %w", r.method, r.path, err)
	}
	return b, nil
}
