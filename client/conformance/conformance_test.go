package conformance

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"io"
	"io/fs"
	"log/slog"
	"maps"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/laiwf94/ledgerd/internal/api"
	"github.com/laiwf94/ledgerd/internal/ledger"
	"github.com/laiwf94/ledgerd/internal/metrics"
)

var update = flag.Bool("update", false, "rewrite the responses of cases/*.json from a real server")

const testToken = "conformance-test-key-0123456789"

// newServer starts the API on an empty ledger on disk. The clock is fixed,
// so recorded times are the same from one recording to the next.
func newServer(t *testing.T) Target {
	t.Helper()
	log := slog.New(slog.NewJSONHandler(io.Discard, nil))
	reg := metrics.New()
	now := time.Date(2030, 3, 1, 9, 0, 0, 0, time.UTC)
	l, err := ledger.Open(ledger.Options{Dir: t.TempDir(), Clock: func() time.Time { return now },
		SweepInterval: -1, Logger: log, Metrics: reg})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { l.Close() })
	s, err := api.New(api.Config{Ledger: l, APIKeys: []string{testToken}, Logger: log, Metrics: reg, ReadWait: -1})
	if err != nil {
		t.Fatal(err)
	}
	srv := httptest.NewServer(s)
	t.Cleanup(srv.Close)
	return Target{BaseURL: srv.URL, Token: testToken, Client: srv.Client()}
}

func loadCases(t *testing.T) []*Case {
	t.Helper()
	cases, err := Load()
	if err != nil {
		t.Fatal(err)
	}
	if len(cases) < 6 {
		t.Fatalf("loaded %d cases", len(cases))
	}
	return cases
}

// TestCasesAgainstTheServer runs every case against a real server: a
// change to what the server answers fails here until the fixtures are
// rewritten with -update and the diff reviewed.
func TestCasesAgainstTheServer(t *testing.T) {
	names, err := filepath.Glob("cases/*.json")
	if err != nil {
		t.Fatal(err)
	}
	for _, file := range names {
		b, err := os.ReadFile(file)
		if err != nil {
			t.Fatal(err)
		}
		c, err := Parse(b)
		if err != nil {
			t.Fatalf("%s: %v", file, err)
		}
		t.Run(c.Name, func(t *testing.T) {
			target := newServer(t)
			ctx := context.Background()
			if *update {
				rec, err := target.Record(ctx, c, newServer(t))
				if err != nil {
					t.Fatal(err)
				}
				out, err := Marshal(rec)
				if err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(file, out, 0o644); err != nil {
					t.Fatal(err)
				}
				// A recording must pass against a fresh server.
				target = newServer(t)
				c = rec
			}
			if err := target.Run(ctx, c); err != nil {
				t.Fatal(err)
			}
		})
	}
}

// TestCasesAreCanonical keeps the files in the form Marshal writes, so a
// rewrite with -update shows only what changed.
func TestCasesAreCanonical(t *testing.T) {
	names, _ := filepath.Glob("cases/*.json")
	for _, file := range names {
		b, err := os.ReadFile(file)
		if err != nil {
			t.Fatal(err)
		}
		c, err := Parse(b)
		if err != nil {
			t.Fatalf("%s: %v", file, err)
		}
		out, err := Marshal(c)
		if err != nil {
			t.Fatal(err)
		}
		if string(out) != string(b) {
			t.Errorf("%s is not canonical: run go test ./client/conformance -update", file)
		}
		if want := strings.TrimSuffix(filepath.Base(file), ".json"); c.Name != want {
			t.Errorf("%s: name %q, want %q", file, c.Name, want)
		}
	}
}

type specOp struct {
	id, method, path, tag string
	pathRe                *regexp.Regexp
}

// readSpec reads the operations of api/openapi.yaml and the ErrorCode enum.
func readSpec(t *testing.T) (map[string]*specOp, map[string]bool) {
	t.Helper()
	f, err := os.Open("../../api/openapi.yaml")
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	pathRe := regexp.MustCompile(`^  (/\S*):$`)
	methodRe := regexp.MustCompile(`^    (get|post|put|patch|delete):$`)
	paramRe := regexp.MustCompile(`\\\{[a-z_]+\\\}`)
	ops := map[string]*specOp{}
	codes := map[string]bool{}
	var path string
	var op *specOp
	inCodes := false
	sc := bufio.NewScanner(f)
	for sc.Scan() {
		ln := sc.Text()
		if m := pathRe.FindStringSubmatch(ln); m != nil {
			path, op = m[1], nil
			continue
		}
		if m := methodRe.FindStringSubmatch(ln); m != nil {
			re := "^" + paramRe.ReplaceAllString(regexp.QuoteMeta(path), `[^/]+`) + "$"
			op = &specOp{method: strings.ToUpper(m[1]), path: path, pathRe: regexp.MustCompile(re)}
			continue
		}
		trim := strings.TrimSpace(ln)
		if op != nil {
			if id, ok := strings.CutPrefix(trim, "operationId: "); ok {
				op.id = id
				ops[id] = op
			}
			if tags, ok := strings.CutPrefix(trim, "tags: ["); ok {
				op.tag = strings.TrimSuffix(tags, "]")
			}
		}
		switch {
		case ln == "    ErrorCode:":
			inCodes = true
		case inCodes && strings.HasPrefix(ln, "        - "):
			codes[strings.TrimPrefix(ln, "        - ")] = true
		case inCodes && len(codes) > 0 && !strings.HasPrefix(ln, "        "):
			inCodes = false
		}
	}
	if len(ops) < 40 || len(codes) < 20 {
		t.Fatalf("read %d operations and %d error codes from the spec", len(ops), len(codes))
	}
	return ops, codes
}

// requiredOps are the operations every client library makes; the suite
// must have a step for each. The rest of the API (replication, admin,
// reconciliation files, webhooks, exports and streams) is covered by
// each library's own tests.
func requiredOps(ops map[string]*specOp) []string {
	var req []string
	for id, op := range ops {
		switch {
		case op.tag == "accounts" || op.tag == "transfers" || op.tag == "monitors":
			req = append(req, id)
		case id == "getHealth" || id == "getReadiness" || id == "listEntries":
			req = append(req, id)
		}
	}
	sort.Strings(req)
	return req
}

// requiredCodes are the error codes a client on one healthy leader can be
// sent for what it asked; the suite must show each.
var requiredCodes = []string{"invalid_argument", "not_found", "already_exists", "currency_mismatch",
	"limit_exceeded", "overflow", "invalid_state", "failed_precondition", "idempotency_key_reused",
	"account_frozen", "account_closed", "unauthenticated"}

// TestCasesFollowTheSpec checks every step against api/openapi.yaml: its
// operation exists and its method and path are the operation's, every
// error code is one the spec lists, and together the cases cover the
// operations and error codes a client library needs.
func TestCasesFollowTheSpec(t *testing.T) {
	ops, codes := readSpec(t)
	usedOps := map[string]bool{}
	usedCodes := map[string]bool{}
	for _, c := range loadCases(t) {
		vars, err := ExampleVars(c)
		if err != nil {
			t.Fatalf("%s: %v", c.Name, err)
		}
		for i, s := range c.Steps {
			op, ok := ops[s.Operation]
			if !ok {
				t.Errorf("%s step %d: operation %q is not in the spec", c.Name, i, s.Operation)
				continue
			}
			usedOps[s.Operation] = true
			p, err := vars[i].ExpandString(s.Request.Path)
			if err != nil {
				t.Errorf("%s step %d: %v", c.Name, i, err)
				continue
			}
			if s.Request.Method != op.method || !op.pathRe.MatchString(p) {
				t.Errorf("%s step %d: %s %s is not %s (%s %s)", c.Name, i, s.Request.Method, p, op.id, op.method, op.path)
			}
			if code, ok := Lookup(s.Response.Body, "/error/code"); ok {
				if !codes[code.(string)] {
					t.Errorf("%s step %d: error code %v is not in the spec", c.Name, i, code)
				}
				usedCodes[code.(string)] = true
			}
			if s.Response.Status >= 400 && s.Response.Status != MismatchStatus {
				if _, ok := Lookup(s.Response.Body, "/error/code"); !ok {
					t.Errorf("%s step %d: status %d without an error body", c.Name, i, s.Response.Status)
				}
			}
			if _, err := RequestURL(s, vars[i]); err != nil {
				t.Errorf("%s step %d: %v", c.Name, i, err)
			}
			if _, err := vars[i+1].Expand(s.Response.Body); err != nil {
				t.Errorf("%s step %d: response: %v", c.Name, i, err)
			}
		}
	}
	for _, id := range requiredOps(ops) {
		if !usedOps[id] {
			t.Errorf("no step makes %s", id)
		}
	}
	for _, code := range requiredCodes {
		if !codes[code] {
			t.Errorf("required code %s is not in the spec", code)
		}
		if !usedCodes[code] {
			t.Errorf("no step is answered with %s", code)
		}
	}
}

// TestReplayPassesItsOwnCase runs every case against its own replay with
// the raw requests of the case: the replay must accept each request and
// its answers must pass the case's checks, so a client library that fails
// against a replay is wrong, not the suite.
func TestReplayPassesItsOwnCase(t *testing.T) {
	for _, c := range loadCases(t) {
		t.Run(c.Name, func(t *testing.T) {
			p, err := NewReplay(c, testToken)
			if err != nil {
				t.Fatal(err)
			}
			srv := httptest.NewServer(p)
			defer srv.Close()
			if err := (Target{BaseURL: srv.URL, Token: testToken}).Run(context.Background(), c); err != nil {
				t.Fatal(err)
			}
			if err := p.Err(); err != nil {
				t.Fatal(err)
			}
			for i, n := range p.Requests() {
				if n != 1 {
					t.Errorf("step %d answered %d times", i, n)
				}
			}
		})
	}
}

func testCase(t *testing.T) *Case {
	t.Helper()
	c, err := Parse([]byte(`{
  "name": "unit",
  "description": "a hold and its capture",
  "steps": [
    {"name": "hold", "operation": "createTransfer",
     "request": {"method": "POST", "path": "/v1/transfers", "headers": {"Idempotency-Key": "k1"},
                 "body": {"currency": "USD", "pending": true, "amount": 12}},
     "response": {"status": 201, "headers": {"Content-Type": "application/json"},
                  "body": {"id": "tr_abc", "created_at": "2030-03-01T09:00:00Z", "state": "pending", "amount": 12}},
     "capture": {"hold": "/id"}, "vary": ["/id", "/created_at"]},
    {"name": "post", "operation": "postTransfer",
     "request": {"method": "POST", "path": "/v1/transfers/{{hold}}/post", "query": {"note": "id {{hold}}"}},
     "response": {"status": 200, "body": {"id": "{{hold}}", "state": "posted"}}}
  ]
}`))
	if err != nil {
		t.Fatal(err)
	}
	return c
}

func TestReplayRefusesWrongRequests(t *testing.T) {
	c := testCase(t)
	send := func(p *Replay, method, path, auth, key, body string) (int, string) {
		srv := httptest.NewServer(p)
		defer srv.Close()
		req, _ := http.NewRequest(method, srv.URL+path, strings.NewReader(body))
		if auth != "" {
			req.Header.Set("Authorization", auth)
		}
		if key != "" {
			req.Header.Set("Idempotency-Key", key)
		}
		if body != "" {
			req.Header.Set("Content-Type", "application/json")
		}
		res, err := srv.Client().Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer res.Body.Close()
		b, _ := io.ReadAll(res.Body)
		return res.StatusCode, string(b)
	}
	good := `{"pending": true, "currency": "USD", "amount": 12}`
	for _, tc := range []struct{ name, method, path, auth, key, body, want string }{
		{"method", "PUT", "/v1/transfers", "Bearer " + testToken, "k1", good, "method PUT"},
		{"path", "POST", "/v1/transfer", "Bearer " + testToken, "k1", good, "path /v1/transfer"},
		{"query", "POST", "/v1/transfers?x=1", "Bearer " + testToken, "k1", good, "query"},
		{"token", "POST", "/v1/transfers", "Bearer nope", "k1", good, "Authorization"},
		{"no token", "POST", "/v1/transfers", "", "k1", good, "Authorization"},
		{"key", "POST", "/v1/transfers", "Bearer " + testToken, "k2", good, "header Idempotency-Key"},
		{"amount", "POST", "/v1/transfers", "Bearer " + testToken, "k1", `{"currency":"USD","pending":true,"amount":13}`, "body /amount"},
		{"extra member", "POST", "/v1/transfers", "Bearer " + testToken, "k1", `{"currency":"USD","pending":true,"amount":12,"x":1}`, "body /x"},
		{"not JSON", "POST", "/v1/transfers", "Bearer " + testToken, "k1", `{`, "not JSON"},
	} {
		p, err := NewReplay(c, testToken)
		if err != nil {
			t.Fatal(err)
		}
		status, body := send(p, tc.method, tc.path, tc.auth, tc.key, tc.body)
		if status != MismatchStatus || !strings.Contains(body, tc.want) {
			t.Errorf("%s: %d %s", tc.name, status, body)
		}
		if err := p.Err(); err == nil || !strings.Contains(err.Error(), tc.want) || p.Next() != 0 {
			t.Errorf("%s: Err %v, next %d", tc.name, err, p.Next())
		}
	}

	// A member left out because it is empty is the zero value the server
	// would read; a retry is answered again; the next step's path and
	// response use the captured ID.
	p, _ := NewReplay(c, testToken)
	for range 2 {
		status, body := send(p, "POST", "/v1/transfers", "Bearer "+testToken, "k1", `{"pending":true,"currency":"USD","amount":12,"reference":""}`)
		if status != 201 || !strings.Contains(body, `"tr_abc"`) {
			t.Fatalf("hold: %d %s", status, body)
		}
	}
	status, body := send(p, "POST", "/v1/transfers/tr_abc/post?note=id+tr_abc", "Bearer "+testToken, "", "")
	if status != 200 || strings.TrimSpace(body) != `{"id":"tr_abc","state":"posted"}` {
		t.Fatalf("post: %d %s", status, body)
	}
	if err := p.Err(); err != nil {
		t.Fatal(err)
	}
	if n := p.Requests(); !slices.Equal(n, []int{2, 1}) {
		t.Fatalf("requests %v", n)
	}
	if status, body := send(p, "GET", "/v1/accounts", "Bearer "+testToken, "", ""); status != MismatchStatus || !strings.Contains(body, "no more steps") {
		t.Fatalf("after the end: %d %s", status, body)
	}

	// A step never asked for is an error.
	p, _ = NewReplay(c, testToken)
	send(p, "POST", "/v1/transfers", "Bearer "+testToken, "k1", good)
	if err := p.Err(); err == nil || !strings.Contains(err.Error(), "step 1 (post)") {
		t.Fatalf("Err %v", err)
	}
}

func TestRunReportsTheFirstWrongStep(t *testing.T) {
	c := testCase(t)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.URL.Path == "/v1/transfers" {
			w.WriteHeader(201)
			io.WriteString(w, `{"id":"tr_new","created_at":"2031-01-01T00:00:00.5Z","state":"pending","amount":12}`)
			return
		}
		if r.URL.Path != "/v1/transfers/tr_new/post" || r.URL.Query().Get("note") != "id tr_new" {
			t.Errorf("request %s", r.URL)
		}
		w.Header().Set("Idempotent-Replayed", "true")
		io.WriteString(w, `{"id":"tr_new","state":"voided"}`)
	}))
	defer srv.Close()
	err := (Target{BaseURL: srv.URL, Token: testToken}).Run(context.Background(), c)
	se, ok := err.(*StepError)
	if !ok || se.Index != 1 {
		t.Fatalf("%v", err)
	}
	got := strings.Join(se.Diffs, "\n")
	for _, want := range []string{`body /state: want "posted", got "voided"`, `header Idempotent-Replayed: unexpected "true"`} {
		if !strings.Contains(got, want) {
			t.Errorf("missing %q in\n%s", want, got)
		}
	}
}

func TestCompare(t *testing.T) {
	dec := func(s string) any {
		v, err := Decode([]byte(s))
		if err != nil {
			t.Fatal(err)
		}
		return v
	}
	for _, tc := range []struct {
		name, want, got string
		o               CompareOptions
		diffs           []string
	}{
		{"equal", `{"a":[1,"x",true,null]}`, `{"a":[1,"x",true,null]}`, CompareOptions{}, nil},
		{"big integers keep their digits", `{"n":9223372036854775807}`, `{"n":9223372036854775806}`, CompareOptions{},
			[]string{"/n: want 9223372036854775807, got 9223372036854775806"}},
		{"integers by value", `{"n":100}`, `{"n":1e2}`, CompareOptions{}, nil},
		{"missing and extra", `{"a":1}`, `{"b":1}`, CompareOptions{},
			[]string{"/a: missing, want 1", "/b: unexpected member 1"}},
		{"absent is zero", `{"a":0,"b":"","c":false,"d":[],"e":{},"f":null}`, `{}`, CompareOptions{AbsentIsZero: true}, nil},
		{"absent is not a value", `{"a":1}`, `{}`, CompareOptions{AbsentIsZero: true}, []string{"/a: missing, want 1"}},
		{"length", `[1,2]`, `[1]`, CompareOptions{}, []string{"/: want 2 elements, got 1"}},
		{"types", `{"a":"1"}`, `{"a":1}`, CompareOptions{}, []string{`/a: want "1", got 1`}},
		{"vary keeps the type", `{"t":"2030-01-01T00:00:00Z","id":"x"}`, `{"t":"2031-05-05T01:02:03.4+02:00","id":"y"}`,
			CompareOptions{Vary: []string{"/t", "/id"}}, nil},
		{"vary checks times", `{"t":"2030-01-01T00:00:00Z"}`, `{"t":"yesterday"}`,
			CompareOptions{Vary: []string{"/t"}}, []string{`/t: want an RFC 3339 time, got "yesterday"`}},
		{"vary checks the type", `{"n":1}`, `{"n":"1"}`, CompareOptions{Vary: []string{"/n"}}, []string{`/n: want a number, got "1"`}},
		{"escaped pointers", `{"a/b":{"c~d":1}}`, `{"a/b":{"c~d":2}}`, CompareOptions{}, []string{"/a~1b/c~0d: want 1, got 2"}},
	} {
		got := Compare(dec(tc.want), dec(tc.got), tc.o)
		if !slices.Equal(got, tc.diffs) {
			t.Errorf("%s: %q, want %q", tc.name, got, tc.diffs)
		}
	}
}

func TestVars(t *testing.T) {
	v := Vars{"id": "tr_1", "n": json.Number("7"), "obj": map[string]any{"a": "b"}}
	if s, err := v.ExpandString("/v1/transfers/{{id}}/post?n={{n}}"); err != nil || s != "/v1/transfers/tr_1/post?n=7" {
		t.Fatalf("%q %v", s, err)
	}
	got, err := v.Expand(map[string]any{"x": "{{n}}", "y": []any{"{{obj}}", "a {{id}}"}})
	if err != nil {
		t.Fatal(err)
	}
	if b, _ := json.Marshal(got); string(b) != `{"x":7,"y":[{"a":"b"},"a tr_1"]}` {
		t.Fatalf("%s", b)
	}
	for _, bad := range []string{"{{missing}}", "a {{id", "{{missing}} x"} {
		if _, err := v.Expand(bad); err == nil {
			t.Errorf("%q expanded", bad)
		}
	}
	if val, ok := Lookup(map[string]any{"a": []any{"x", map[string]any{"b/c": "y"}}}, "/a/1/b~1c"); !ok || val != "y" {
		t.Fatalf("lookup %v %v", val, ok)
	}
	for _, p := range []string{"/a/2", "/a/x", "/b", "a"} {
		if _, ok := Lookup(map[string]any{"a": []any{"x"}}, p); ok {
			t.Errorf("lookup %s found something", p)
		}
	}
}

func TestParseRefusesBadCases(t *testing.T) {
	for _, bad := range []string{
		`{"name":"x","steps":[]}`,
		`{"name":"x","steps":[{"name":"s","operation":"o","request":{"method":"GET","path":"v1"},"response":{"status":200}}]}`,
		`{"name":"x","steps":[{"name":"s","operation":"o","request":{"method":"GET","path":"/v1"},"response":{"status":200}}],"extra":1}`,
		`{"name":"x","steps":[{"name":"s","operation":"o","request":{"method":"GET","path":"/v1","auth":"maybe"},"response":{"status":200}}]}`,
		`{"name":"x","steps":[{"name":"s","operation":"o","request":{"method":"GET","path":"/v1"},"response":{"status":200},"capture":{"a-b":"/id"}}]}`,
		`{"name":"x","steps":[{"name":"s","operation":"o","request":{"method":"GET","path":"/v1"},"response":{"status":200},"capture":{"a":"id"}}]}`,
		`{"name":"x","steps":[{"name":"s","operation":"o","request":{"method":"GET","path":"/v1"},"response":{"status":200},"vary":["id"]}]}`,
		`{"name":"x","steps":[{"name":"s","operation":"o","request":{"method":"GET","path":"/v1"},"response":{"status":200}}]} {}`,
	} {
		if _, err := Parse([]byte(bad)); err == nil {
			t.Errorf("parsed %s", bad)
		}
	}
}

// TestRecordingMatchesTheCases records every case again, on two fresh
// servers, and compares it with the file: the same statuses, headers and
// bodies, and the same members marked as varying. A fixture edited by
// hand, or a recorder change not applied to the files, fails here.
func TestRecordingMatchesTheCases(t *testing.T) {
	for _, c := range loadCases(t) {
		t.Run(c.Name, func(t *testing.T) {
			rec, err := newServer(t).Record(context.Background(), c, newServer(t))
			if err != nil {
				t.Fatal(err)
			}
			for i, s := range c.Steps {
				r := rec.Steps[i]
				if !slices.Equal(s.Vary, r.Vary) {
					t.Errorf("step %d (%s): vary %q, recorded %q", i, s.Name, s.Vary, r.Vary)
				}
				if s.Response.Status != r.Response.Status || !maps.Equal(s.Response.Headers, r.Response.Headers) {
					t.Errorf("step %d (%s): %d %v, recorded %d %v", i, s.Name, s.Response.Status, s.Response.Headers, r.Response.Status, r.Response.Headers)
				}
				for _, d := range Compare(s.Response.Body, r.Response.Body, CompareOptions{Vary: s.Vary}) {
					t.Errorf("step %d (%s): %s", i, s.Name, d)
				}
			}
		})
	}
}

func TestRecordNeedsTheSameAnswers(t *testing.T) {
	c := testCase(t)
	serve := func(status int, body string) Target {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(status)
			io.WriteString(w, body)
		}))
		t.Cleanup(srv.Close)
		return Target{BaseURL: srv.URL, Token: testToken}
	}
	a := serve(201, `{"id":"tr_1","n":[1,{"x":"a"}]}`)
	for _, tc := range []struct {
		other Target
		want  string
	}{
		{serve(200, `{"id":"tr_1","n":[1,{"x":"a"}]}`), "answered 201 and 200"},
		{serve(201, `{"id":"tr_1","n":[1]}`), "/n: the servers answered differently"},
		{serve(201, `{"id":"tr_1","n":[1,{"y":"a"}]}`), "/n/1"},
		{serve(201, `{"id":"tr_1","n":[1,{"x":2}]}`), "/n/1/x: the servers answered differently"},
		{serve(201, `{"id":"tr_1","n":{}}`), "/n: the servers answered differently"},
		{serve(201, `{"n":[1,{"x":"a"}]}`), "the servers answered differently"},
	} {
		_, err := a.Record(context.Background(), c, tc.other)
		var se *StepError
		if !errors.As(err, &se) || se.Index != 0 || !strings.Contains(err.Error(), tc.want) {
			t.Errorf("%v, want %q", err, tc.want)
		}
	}
	// A capture that finds nothing stops the recording.
	empty := serve(201, `{"n":[1,{"x":"a"}]}`)
	if _, err := empty.Record(context.Background(), c, empty); err == nil || !strings.Contains(err.Error(), "capture hold: nothing at /id") {
		t.Errorf("%v", err)
	}
	// A body that is not JSON cannot be run or recorded.
	bad := serve(201, `not json`)
	if err := bad.Run(context.Background(), c); err == nil || !strings.Contains(err.Error(), "step 0 (hold): response body is not JSON") {
		t.Errorf("%v", err)
	}
}

func TestFS(t *testing.T) {
	names, err := fs.Glob(FS(), "cases/*.json")
	if err != nil || len(names) != len(loadCases(t)) {
		t.Fatalf("%v %v", names, err)
	}
}
