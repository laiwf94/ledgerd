package conformance

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"slices"
	"sort"
	"strings"
)

// Target is a server to run cases against: its base URL (no trailing
// slash), an API key with every permission, and the HTTP client to use
// (nil for http.DefaultClient). Every case needs an empty ledger.
type Target struct {
	BaseURL string
	Token   string
	Client  *http.Client
}

// maxBody bounds a response body the suite reads.
const maxBody = 8 << 20

// Result is a response as the suite reads it.
type Result struct {
	Status  int
	Headers http.Header
	Body    any    // decoded JSON, nil when the body was empty
	Raw     []byte // the body as sent
}

// Send makes a step's request, with vars expanded, and reads the answer.
func (t Target) Send(ctx context.Context, s *Step, vars Vars) (*Result, error) {
	req, err := t.build(ctx, s, vars)
	if err != nil {
		return nil, err
	}
	hc := t.Client
	if hc == nil {
		hc = http.DefaultClient
	}
	res, err := hc.Do(req)
	if err != nil {
		return nil, err
	}
	defer res.Body.Close()
	raw, err := io.ReadAll(io.LimitReader(res.Body, maxBody+1))
	if err != nil {
		return nil, err
	}
	if len(raw) > maxBody {
		return nil, fmt.Errorf("response body over %d bytes", maxBody)
	}
	r := &Result{Status: res.StatusCode, Headers: res.Header, Raw: raw}
	if len(bytes.TrimSpace(raw)) > 0 {
		if r.Body, err = Decode(raw); err != nil {
			return nil, fmt.Errorf("response body is not JSON: %w", err)
		}
	}
	return r, nil
}

func (t Target) build(ctx context.Context, s *Step, vars Vars) (*http.Request, error) {
	u, err := RequestURL(s, vars)
	if err != nil {
		return nil, err
	}
	var body io.Reader
	if s.Request.Body != nil {
		b, err := vars.Expand(s.Request.Body)
		if err != nil {
			return nil, err
		}
		enc, err := json.Marshal(b)
		if err != nil {
			return nil, err
		}
		body = bytes.NewReader(enc)
	}
	req, err := http.NewRequestWithContext(ctx, s.Request.Method, t.BaseURL+u, body)
	if err != nil {
		return nil, err
	}
	for _, k := range sortedKeys(s.Request.Headers) {
		v, err := vars.ExpandString(s.Request.Headers[k])
		if err != nil {
			return nil, err
		}
		req.Header.Set(k, v)
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	req.Header.Set("Accept", "application/json")
	switch s.Request.Auth {
	case AuthToken:
		req.Header.Set("Authorization", "Bearer "+t.Token)
	case AuthInvalid:
		req.Header.Set("Authorization", "Bearer "+InvalidToken)
	}
	return req, nil
}

// RequestURL is a step's path and query string with vars expanded; query
// parameters come in name order.
func RequestURL(s *Step, vars Vars) (string, error) {
	p, err := vars.ExpandString(s.Request.Path)
	if err != nil {
		return "", err
	}
	if len(s.Request.Query) == 0 {
		return p, nil
	}
	q := url.Values{}
	for k, v := range s.Request.Query {
		ev, err := vars.ExpandString(v)
		if err != nil {
			return "", err
		}
		q.Set(k, ev)
	}
	return p + "?" + q.Encode(), nil
}

// Check compares a result with a step's expected response, vars expanded,
// and returns the differences.
func Check(s *Step, vars Vars, r *Result) []string {
	var diffs []string
	if r.Status != s.Response.Status {
		diffs = append(diffs, fmt.Sprintf("status: want %d, got %d", s.Response.Status, r.Status))
	}
	for _, k := range sortedKeys(s.Response.Headers) {
		want, err := vars.ExpandString(s.Response.Headers[k])
		if err != nil {
			return append(diffs, err.Error())
		}
		if got := r.Headers.Get(k); got != want {
			diffs = append(diffs, fmt.Sprintf("header %s: want %q, got %q", k, want, got))
		}
	}
	for _, k := range RecordedHeaders {
		if _, ok := s.Response.Headers[k]; !ok && r.Headers.Get(k) != "" {
			diffs = append(diffs, fmt.Sprintf("header %s: unexpected %q", k, r.Headers.Get(k)))
		}
	}
	want, err := vars.Expand(s.Response.Body)
	if err != nil {
		return append(diffs, err.Error())
	}
	for _, d := range Compare(want, r.Body, CompareOptions{Vary: s.Vary}) {
		diffs = append(diffs, "body "+d)
	}
	return diffs
}

// StepError is a step whose response differed from the case.
type StepError struct {
	Case  string
	Index int
	Step  string
	Diffs []string
	Err   error // the step could not be run
}

func (e *StepError) Error() string {
	head := fmt.Sprintf("%s: step %d (%s)", e.Case, e.Index, e.Step)
	if e.Err != nil {
		return head + ": " + e.Err.Error()
	}
	return head + ":\n\t" + strings.Join(e.Diffs, "\n\t")
}

// Run runs a case against the target and returns the first step that went
// wrong as a *StepError: later steps build on the earlier ones, so the run
// stops there.
func (t Target) Run(ctx context.Context, c *Case) error {
	vars := Vars{}
	for i, s := range c.Steps {
		r, err := t.Send(ctx, s, vars)
		if err != nil {
			return &StepError{Case: c.Name, Index: i, Step: s.Name, Err: err}
		}
		if d := Check(s, vars, r); len(d) > 0 {
			return &StepError{Case: c.Name, Index: i, Step: s.Name, Diffs: d}
		}
		if err := vars.Bind(s, r.Body); err != nil {
			return &StepError{Case: c.Name, Index: i, Step: s.Name, Err: err}
		}
	}
	return nil
}

// Record runs a case's requests against the target, and in step against
// a second target, and returns the case with the responses the first
// server gave. In each response body a string equal to a variable an
// earlier step captured is written as {{name}}, and Vary lists the
// members that change from run to run: those the two servers answered
// differently (generated IDs), request IDs, times (members named time or
// ending in _at) and the step's own captures. The suite's tests use it to
// rewrite the fixtures after a deliberate change to the server
// (go test ./client/conformance -update).
func (t Target) Record(ctx context.Context, c *Case, second Target) (*Case, error) {
	out := *c
	out.Steps = make([]*Step, len(c.Steps))
	vars, vars2 := Vars{}, Vars{}
	for i, s := range c.Steps {
		fail := func(err error) error { return &StepError{Case: c.Name, Index: i, Step: s.Name, Err: err} }
		r, err := t.Send(ctx, s, vars)
		if err != nil {
			return nil, fail(err)
		}
		r2, err := second.Send(ctx, s, vars2)
		if err != nil {
			return nil, fail(err)
		}
		if r.Status != r2.Status {
			return nil, fail(fmt.Errorf("the servers answered %d and %d", r.Status, r2.Status))
		}
		ns := *s
		ns.Response = Response{Status: r.Status}
		for _, k := range RecordedHeaders {
			if v := r.Headers.Get(k); v != "" {
				if v != r2.Headers.Get(k) {
					return nil, fail(fmt.Errorf("header %s: the servers answered %q and %q", k, v, r2.Headers.Get(k)))
				}
				if ns.Response.Headers == nil {
					ns.Response.Headers = map[string]string{}
				}
				ns.Response.Headers[k] = v
			}
		}
		own := map[string]bool{}
		for _, p := range s.Capture {
			own[p] = true
		}
		var vary []string
		ns.Response.Body = templatize("", r.Body, vars, own, &vary)
		var differ []string
		if err := differences("", r.Body, r2.Body, &differ); err != nil {
			return nil, fail(err)
		}
		for _, p := range differ {
			v, _ := Lookup(ns.Response.Body, p)
			if s, ok := v.(string); ok && strings.Contains(s, "{{") {
				continue // a captured value, compared as such
			}
			if !slices.Contains(vary, p) {
				vary = append(vary, p)
			}
		}
		sort.Strings(vary)
		ns.Vary = vary
		if err := vars.Bind(s, r.Body); err != nil {
			return nil, fail(err)
		}
		if err := vars2.Bind(s, r2.Body); err != nil {
			return nil, fail(err)
		}
		out.Steps[i] = &ns
	}
	return &out, nil
}

// differences notes the pointers of the scalar values two answers to the
// same request differ in. A difference in shape is an error: a case must
// get the same answer from every server, but for its generated values.
func differences(ptr string, a, b any, out *[]string) error {
	switch x := a.(type) {
	case map[string]any:
		y, ok := b.(map[string]any)
		if !ok || len(x) != len(y) {
			return fmt.Errorf("%s: the servers answered differently", ptr)
		}
		for _, k := range sortedKeys(x) {
			yv, ok := y[k]
			if !ok {
				return fmt.Errorf("%s/%s: the servers answered differently", ptr, k)
			}
			if err := differences(ptr+"/"+escapeToken(k), x[k], yv, out); err != nil {
				return err
			}
		}
	case []any:
		y, ok := b.([]any)
		if !ok || len(x) != len(y) {
			return fmt.Errorf("%s: the servers answered differently", ptr)
		}
		for i := range x {
			if err := differences(fmt.Sprintf("%s/%d", ptr, i), x[i], y[i], out); err != nil {
				return err
			}
		}
	default:
		if kind(a) != kind(b) {
			return fmt.Errorf("%s: the servers answered differently", ptr)
		}
		if a != b {
			*out = append(*out, ptr)
		}
	}
	return nil
}

// templatize writes captured values as {{name}} and notes the pointers
// whose values vary between runs. own holds the step's own capture
// pointers, whose values stay as recorded (a replay answers with them).
func templatize(ptr string, v any, vars Vars, own map[string]bool, vary *[]string) any {
	switch x := v.(type) {
	case map[string]any:
		out := make(map[string]any, len(x))
		for _, k := range sortedKeys(x) {
			p := ptr + "/" + escapeToken(k)
			e := templatize(p, x[k], vars, own, vary)
			if s, ok := e.(string); ok && !own[p] && (k == "request_id" || k == "time" || strings.HasSuffix(k, "_at")) {
				if _, isVar := wholeVar(s); !isVar {
					*vary = append(*vary, p)
				}
			}
			out[k] = e
		}
		return out
	case []any:
		out := make([]any, len(x))
		for i, e := range x {
			out[i] = templatize(fmt.Sprintf("%s/%d", ptr, i), e, vars, own, vary)
		}
		return out
	case string:
		if own[ptr] {
			*vary = append(*vary, ptr)
			return x
		}
		for _, name := range sortedKeys(vars) {
			if s, ok := vars[name].(string); ok && s == x {
				return "{{" + name + "}}"
			}
		}
		// A captured ID inside a message; short values are left alone,
		// as they could be any word.
		for _, name := range sortedKeys(vars) {
			if s, ok := vars[name].(string); ok && len(s) >= 8 && strings.Contains(x, s) {
				x = strings.ReplaceAll(x, s, "{{"+name+"}}")
			}
		}
		return x
	default:
		if own[ptr] {
			*vary = append(*vary, ptr)
		}
		return v
	}
}
