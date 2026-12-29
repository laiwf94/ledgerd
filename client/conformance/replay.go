package conformance

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"sync"
)

// MismatchStatus is the status a replay answers a request with when it is
// not the one the case expects next; the body says why.
const MismatchStatus = http.StatusTeapot

// Replay is an HTTP server that plays the server's side of a case for a
// client library under test. Each request must be the next step's request
// (method, path, query, the headers the step lists, the Authorization it
// implies and a JSON-equal body); it is answered with the step's recorded
// response, variables expanded to the recorded values. A request that
// repeats the step just answered is answered again, so a client's retries
// do not break the sequence. Anything else is answered with MismatchStatus
// and noted in Err.
type Replay struct {
	c     *Case
	token string
	vars  []Vars

	mu     sync.Mutex
	next   int
	errs   []string
	served []int // index of the step answered, per request
}

// NewReplay makes a replay of c that expects token as the bearer token.
func NewReplay(c *Case, token string) (*Replay, error) {
	vars, err := ExampleVars(c)
	if err != nil {
		return nil, err
	}
	return &Replay{c: c, token: token, vars: vars}, nil
}

// Vars is what step i's request may refer to: the values the recorded
// responses of the steps before it captured. A test uses it to build the
// arguments of the call it makes for step i.
func (p *Replay) Vars(i int) Vars { return p.vars[i] }

// Next is the index of the step the replay expects next.
func (p *Replay) Next() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.next
}

// Err reports every request that did not match, and steps never asked for.
func (p *Replay) Err() error {
	p.mu.Lock()
	defer p.mu.Unlock()
	errs := append([]string(nil), p.errs...)
	if p.next < len(p.c.Steps) {
		errs = append(errs, fmt.Sprintf("step %d (%s) and %d after it were never requested", p.next, p.c.Steps[p.next].Name, len(p.c.Steps)-p.next-1))
	}
	if len(errs) == 0 {
		return nil
	}
	return fmt.Errorf("%s:\n\t%s", p.c.Name, strings.Join(errs, "\n\t"))
}

// Requests is how many requests the replay answered for each step.
func (p *Replay) Requests() []int {
	p.mu.Lock()
	defer p.mu.Unlock()
	n := make([]int, len(p.c.Steps))
	for _, i := range p.served {
		n[i]++
	}
	return n
}

func (p *Replay) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	body, err := io.ReadAll(io.LimitReader(r.Body, maxBody))
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	p.mu.Lock()
	idx := -1
	var why []string
	if p.next < len(p.c.Steps) {
		if why = p.matches(p.next, r, body); len(why) == 0 {
			idx = p.next
			p.next++
		}
	} else {
		why = []string{"the case has no more steps"}
	}
	if idx < 0 && p.next > 0 && len(p.matches(p.next-1, r, body)) == 0 {
		idx = p.next - 1 // a retry of the step just answered
	}
	if idx < 0 {
		msg := fmt.Sprintf("%s %s: not step %d: %s", r.Method, r.URL.RequestURI(), p.next, strings.Join(why, "; "))
		p.errs = append(p.errs, msg)
		p.mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(MismatchStatus)
		_ = json.NewEncoder(w).Encode(map[string]any{"error": map[string]any{
			"code": "conformance_mismatch", "message": msg, "request_id": "conformance"}})
		return
	}
	p.served = append(p.served, idx)
	p.mu.Unlock()

	// The response may use what this step captures as well as what
	// earlier steps did.
	s, v := p.c.Steps[idx], p.vars[idx+1]
	for _, k := range sortedKeys(s.Response.Headers) {
		hv, _ := v.ExpandString(s.Response.Headers[k])
		w.Header().Set(k, hv)
	}
	w.WriteHeader(s.Response.Status)
	if s.Response.Body != nil {
		out, err := v.Expand(s.Response.Body)
		if err != nil {
			out = map[string]any{"error": map[string]any{"code": "conformance_mismatch", "message": err.Error()}}
		}
		enc := json.NewEncoder(w)
		enc.SetEscapeHTML(false)
		_ = enc.Encode(out)
	}
}

// matches returns why a request is not step i's, nothing when it is.
func (p *Replay) matches(i int, r *http.Request, body []byte) []string {
	s, vars := p.c.Steps[i], p.vars[i]
	var why []string
	if r.Method != s.Request.Method {
		why = append(why, fmt.Sprintf("method %s, want %s", r.Method, s.Request.Method))
	}
	wantPath, err := vars.ExpandString(s.Request.Path)
	if err != nil {
		return append(why, err.Error())
	}
	if r.URL.EscapedPath() != wantPath && r.URL.Path != wantPath {
		why = append(why, fmt.Sprintf("path %s, want %s", r.URL.EscapedPath(), wantPath))
	}
	wantQ := url.Values{}
	for k, v := range s.Request.Query {
		ev, err := vars.ExpandString(v)
		if err != nil {
			return append(why, err.Error())
		}
		wantQ.Set(k, ev)
	}
	if got := r.URL.Query(); got.Encode() != wantQ.Encode() {
		why = append(why, fmt.Sprintf("query %q, want %q", got.Encode(), wantQ.Encode()))
	}
	for _, k := range sortedKeys(s.Request.Headers) {
		want, err := vars.ExpandString(s.Request.Headers[k])
		if err != nil {
			return append(why, err.Error())
		}
		if got := r.Header.Get(k); got != want {
			why = append(why, fmt.Sprintf("header %s %q, want %q", k, got, want))
		}
	}
	auth := r.Header.Get("Authorization")
	switch s.Request.Auth {
	case AuthToken:
		if auth != "Bearer "+p.token {
			why = append(why, fmt.Sprintf("Authorization %q, want the bearer token", auth))
		}
	case AuthNone:
		if auth != "" {
			why = append(why, "an Authorization header, want none")
		}
	case AuthInvalid:
		if auth != "Bearer "+InvalidToken {
			why = append(why, fmt.Sprintf("Authorization %q, want Bearer %s", auth, InvalidToken))
		}
	}
	if s.Request.Body == nil {
		// The server reads a write without a body as an empty object, so
		// a library may send either.
		if b := bytes.TrimSpace(body); len(b) > 0 {
			if v, err := Decode(b); err != nil || !isEmptyObject(v) {
				why = append(why, "a body, want none (or {})")
			}
		}
		return why
	}
	want, err := vars.Expand(s.Request.Body)
	if err != nil {
		return append(why, err.Error())
	}
	got, err := Decode(body)
	if err != nil {
		return append(why, "body is not JSON: "+err.Error())
	}
	if ct := r.Header.Get("Content-Type"); !strings.HasPrefix(ct, "application/json") {
		why = append(why, fmt.Sprintf("Content-Type %q, want application/json", ct))
	}
	// A library may leave out members whose value is empty: the server
	// reads a missing member as its zero value.
	for _, d := range Compare(want, got, CompareOptions{AbsentIsZero: true}) {
		why = append(why, "body "+d)
	}
	return why
}

func isEmptyObject(v any) bool {
	m, ok := v.(map[string]any)
	return ok && len(m) == 0
}
