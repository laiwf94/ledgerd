// Package conformance is the client conformance suite of ledgerd: cases of
// HTTP requests and the responses a server gives them, shared by every
// client library.
//
// Each case is a JSON file under cases/ that runs on an empty ledger, step
// by step; later steps refer to values earlier ones returned (a transfer's
// ID, say) through variables. The same files are used two ways:
//
//   - Against a real server (Run), they hold the server to the fixtures:
//     the suite's own tests run every case against ledgerd on every build,
//     so the fixtures cannot drift from what the server does.
//   - Against a client library (Replay), they hold the client to the
//     server: the replay server checks each request the library sends
//     against the step's request and answers with the step's response,
//     which the library must decode without losing anything.
//
// The format is described in README.md, so that a library in any language
// can read the files without this package.
package conformance

import (
	"bytes"
	"embed"
	"encoding/json"
	"fmt"
	"io/fs"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"
)

//go:embed cases/*.json
var files embed.FS

// FS is the case files, cases/*.json.
func FS() fs.FS { return files }

// Auth values of a request.
const (
	AuthToken   = ""        // the suite's API key, as a bearer token (the default)
	AuthNone    = "none"    // no Authorization header
	AuthInvalid = "invalid" // a bearer token the server does not know
)

// InvalidToken is the token sent for AuthInvalid.
const InvalidToken = "conformance-invalid-token-0000"

// RecordedHeaders are the response headers a case records and checks, when
// the server sent them.
var RecordedHeaders = []string{"Content-Type", "Idempotent-Replayed", "Ledger-Seq", "Retry-After", "WWW-Authenticate"}

// Case is one file of the suite: steps run in order on an empty ledger.
type Case struct {
	Name        string  `json:"name"`
	Description string  `json:"description"`
	Steps       []*Step `json:"steps"`
}

// Step is one request and the response to it.
type Step struct {
	Name string `json:"name"`
	// Operation is the operationId of api/openapi.yaml the request is for;
	// a client library maps it to the call it makes.
	Operation string   `json:"operation"`
	Request   Request  `json:"request"`
	Response  Response `json:"response"`
	// Capture names values of the response body for later steps: variable
	// name to JSON pointer (RFC 6901).
	Capture map[string]string `json:"capture,omitempty"`
	// Vary lists the JSON pointers of the response body whose value is not
	// the same from one run to the next (times, request IDs, generated
	// IDs). Only their presence and JSON type are compared, and a value
	// recorded as an RFC 3339 time must be one.
	Vary []string `json:"vary,omitempty"`
}

// Request is what a client sends. Strings in Path, Query, Headers and Body
// may hold {{name}} for a captured variable.
type Request struct {
	Method  string            `json:"method"`
	Path    string            `json:"path"`
	Query   map[string]string `json:"query,omitempty"`
	Headers map[string]string `json:"headers,omitempty"`
	Auth    string            `json:"auth,omitempty"`
	Body    any               `json:"body,omitempty"`
}

// Response is what the server answers. Strings in Body equal to {{name}}
// stand for a captured variable.
type Response struct {
	Status  int               `json:"status"`
	Headers map[string]string `json:"headers,omitempty"`
	Body    any               `json:"body,omitempty"`
}

// Load reads every case of the suite, in file name order.
func Load() ([]*Case, error) {
	names, err := fs.Glob(files, "cases/*.json")
	if err != nil {
		return nil, err
	}
	sort.Strings(names)
	var cases []*Case
	for _, n := range names {
		b, err := fs.ReadFile(files, n)
		if err != nil {
			return nil, err
		}
		c, err := Parse(b)
		if err != nil {
			return nil, fmt.Errorf("%s: %w", n, err)
		}
		cases = append(cases, c)
	}
	return cases, nil
}

// Parse reads one case file. Numbers are kept as json.Number, so no
// amount loses precision.
func Parse(b []byte) (*Case, error) {
	dec := json.NewDecoder(bytes.NewReader(b))
	dec.UseNumber()
	dec.DisallowUnknownFields()
	var c Case
	if err := dec.Decode(&c); err != nil {
		return nil, err
	}
	if dec.More() {
		return nil, fmt.Errorf("data after the case")
	}
	if c.Name == "" || len(c.Steps) == 0 {
		return nil, fmt.Errorf("a case needs a name and steps")
	}
	for i, s := range c.Steps {
		if s.Name == "" || s.Operation == "" || s.Request.Method == "" || !strings.HasPrefix(s.Request.Path, "/") || s.Response.Status == 0 {
			return nil, fmt.Errorf("step %d: name, operation, request method and path, and response status are required", i)
		}
		switch s.Request.Auth {
		case AuthToken, AuthNone, AuthInvalid:
		default:
			return nil, fmt.Errorf("step %d: auth %q", i, s.Request.Auth)
		}
		for name, ptr := range s.Capture {
			if !validName(name) {
				return nil, fmt.Errorf("step %d: variable name %q", i, name)
			}
			if _, err := splitPointer(ptr); err != nil {
				return nil, fmt.Errorf("step %d: capture %s: %w", i, name, err)
			}
		}
		for _, ptr := range s.Vary {
			if _, err := splitPointer(ptr); err != nil {
				return nil, fmt.Errorf("step %d: vary: %w", i, err)
			}
		}
	}
	return &c, nil
}

// Marshal writes a case in the suite's canonical form: two-space indents,
// object keys sorted, a final newline.
func Marshal(c *Case) ([]byte, error) {
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	enc.SetIndent("", "  ")
	if err := enc.Encode(c); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

// Decode reads a JSON document the way the suite compares it: numbers as
// json.Number.
func Decode(b []byte) (any, error) {
	dec := json.NewDecoder(bytes.NewReader(b))
	dec.UseNumber()
	var v any
	if err := dec.Decode(&v); err != nil {
		return nil, err
	}
	if dec.More() {
		return nil, fmt.Errorf("data after the JSON value")
	}
	return v, nil
}

// Vars are the values captured so far in a case.
type Vars map[string]any

func validName(s string) bool {
	if s == "" {
		return false
	}
	for _, r := range s {
		if !(r == '_' || r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z' || r >= '0' && r <= '9') {
			return false
		}
	}
	return true
}

// ExpandString replaces every {{name}} in s with the variable's value.
func (v Vars) ExpandString(s string) (string, error) {
	var out strings.Builder
	for {
		i := strings.Index(s, "{{")
		if i < 0 {
			out.WriteString(s)
			return out.String(), nil
		}
		j := strings.Index(s[i:], "}}")
		if j < 0 {
			return "", fmt.Errorf("unclosed {{ in %q", s)
		}
		name := s[i+2 : i+j]
		val, ok := v[name]
		if !ok {
			return "", fmt.Errorf("variable %q is not captured", name)
		}
		out.WriteString(s[:i])
		switch x := val.(type) {
		case string:
			out.WriteString(x)
		case json.Number:
			out.WriteString(x.String())
		default:
			b, err := json.Marshal(x)
			if err != nil {
				return "", err
			}
			out.Write(b)
		}
		s = s[i+j+2:]
	}
}

// Expand returns doc with every string that is exactly {{name}} replaced by
// the variable's value (of any JSON type) and {{name}} inside longer
// strings replaced by its text.
func (v Vars) Expand(doc any) (any, error) {
	switch x := doc.(type) {
	case string:
		if name, ok := wholeVar(x); ok {
			val, ok := v[name]
			if !ok {
				return nil, fmt.Errorf("variable %q is not captured", name)
			}
			return val, nil
		}
		return v.ExpandString(x)
	case map[string]any:
		out := make(map[string]any, len(x))
		for k, e := range x {
			ee, err := v.Expand(e)
			if err != nil {
				return nil, err
			}
			out[k] = ee
		}
		return out, nil
	case []any:
		out := make([]any, len(x))
		for i, e := range x {
			ee, err := v.Expand(e)
			if err != nil {
				return nil, err
			}
			out[i] = ee
		}
		return out, nil
	default:
		return doc, nil
	}
}

func wholeVar(s string) (string, bool) {
	if !strings.HasPrefix(s, "{{") || !strings.HasSuffix(s, "}}") {
		return "", false
	}
	name := s[2 : len(s)-2]
	return name, validName(name)
}

// Bind sets the step's captured variables from a response body.
func (v Vars) Bind(s *Step, body any) error {
	names := make([]string, 0, len(s.Capture))
	for n := range s.Capture {
		names = append(names, n)
	}
	sort.Strings(names)
	for _, n := range names {
		val, ok := Lookup(body, s.Capture[n])
		if !ok || val == nil {
			return fmt.Errorf("capture %s: nothing at %s", n, s.Capture[n])
		}
		v[n] = val
	}
	return nil
}

// ExampleVars binds the variables of a case to the values its recorded
// responses hold, the ones a replay answers with. It returns them as they
// are around each step: vars[i] is what step i's request may use and
// vars[i+1] what its response may (len(c.Steps)+1 sets in all).
func ExampleVars(c *Case) ([]Vars, error) {
	cur := Vars{}
	out := make([]Vars, len(c.Steps)+1)
	for i, s := range c.Steps {
		out[i] = cur.clone()
		if err := cur.Bind(s, s.Response.Body); err != nil {
			return nil, fmt.Errorf("step %d (%s): %w", i, s.Name, err)
		}
	}
	out[len(c.Steps)] = cur
	return out, nil
}

func (v Vars) clone() Vars {
	out := make(Vars, len(v))
	for k, e := range v {
		out[k] = e
	}
	return out
}

func splitPointer(p string) ([]string, error) {
	if p == "" {
		return nil, nil
	}
	if !strings.HasPrefix(p, "/") {
		return nil, fmt.Errorf("JSON pointer %q does not start with /", p)
	}
	parts := strings.Split(p[1:], "/")
	for i, s := range parts {
		parts[i] = strings.ReplaceAll(strings.ReplaceAll(s, "~1", "/"), "~0", "~")
	}
	return parts, nil
}

func escapeToken(s string) string {
	return strings.ReplaceAll(strings.ReplaceAll(s, "~", "~0"), "/", "~1")
}

// Lookup finds the value at a JSON pointer.
func Lookup(doc any, ptr string) (any, bool) {
	parts, err := splitPointer(ptr)
	if err != nil {
		return nil, false
	}
	for _, p := range parts {
		switch x := doc.(type) {
		case map[string]any:
			v, ok := x[p]
			if !ok {
				return nil, false
			}
			doc = v
		case []any:
			i, err := strconv.Atoi(p)
			if err != nil || i < 0 || i >= len(x) {
				return nil, false
			}
			doc = x[i]
		default:
			return nil, false
		}
	}
	return doc, true
}

// CompareOptions change how Compare treats a difference.
type CompareOptions struct {
	// Vary lists pointers whose values may differ in everything but their
	// JSON type (and being a time, if the wanted one is).
	Vary []string
	// AbsentIsZero treats a missing object member as equal to the zero
	// value of its wanted type (false, 0, "", null, [] or {}). A client
	// library's types may leave out empty fields when they encode what
	// they decoded; that loses nothing.
	AbsentIsZero bool
}

// Compare returns the differences between a wanted and a got JSON document
// (as Decode reads them), each naming its JSON pointer. Objects must have
// the same members, arrays the same length, numbers the same digits.
func Compare(want, got any, o CompareOptions) []string {
	var diffs []string
	compare("", want, got, &o, &diffs)
	return diffs
}

func compare(ptr string, want, got any, o *CompareOptions, diffs *[]string) {
	where := ptr
	if where == "" {
		where = "/"
	}
	if slices.Contains(o.Vary, ptr) {
		if kind(want) != kind(got) {
			*diffs = append(*diffs, fmt.Sprintf("%s: want a %s, got %s", where, kind(want), show(got)))
			return
		}
		if ws, ok := want.(string); ok && isTime(ws) && !isTime(got.(string)) {
			*diffs = append(*diffs, fmt.Sprintf("%s: want an RFC 3339 time, got %q", where, got))
		}
		return
	}
	switch w := want.(type) {
	case map[string]any:
		g, ok := got.(map[string]any)
		if !ok {
			*diffs = append(*diffs, fmt.Sprintf("%s: want an object, got %s", where, show(got)))
			return
		}
		keys := make([]string, 0, len(w)+len(g))
		for k := range w {
			keys = append(keys, k)
		}
		for k := range g {
			if _, ok := w[k]; !ok {
				keys = append(keys, k)
			}
		}
		sort.Strings(keys)
		for _, k := range keys {
			p := ptr + "/" + escapeToken(k)
			wv, inW := w[k]
			gv, inG := g[k]
			switch {
			case inW && inG:
				compare(p, wv, gv, o, diffs)
			case inW && o.AbsentIsZero && isZero(wv):
			case inG && o.AbsentIsZero && isZero(gv):
			case inW:
				*diffs = append(*diffs, fmt.Sprintf("%s: missing, want %s", p, show(wv)))
			default:
				*diffs = append(*diffs, fmt.Sprintf("%s: unexpected member %s", p, show(gv)))
			}
		}
	case []any:
		g, ok := got.([]any)
		if !ok {
			*diffs = append(*diffs, fmt.Sprintf("%s: want an array, got %s", where, show(got)))
			return
		}
		if len(w) != len(g) {
			*diffs = append(*diffs, fmt.Sprintf("%s: want %d elements, got %d", where, len(w), len(g)))
			return
		}
		for i := range w {
			compare(ptr+"/"+strconv.Itoa(i), w[i], g[i], o, diffs)
		}
	case json.Number:
		g, ok := got.(json.Number)
		if !ok || !sameNumber(w, g) {
			*diffs = append(*diffs, fmt.Sprintf("%s: want %s, got %s", where, w, show(got)))
		}
	default:
		if want != got {
			*diffs = append(*diffs, fmt.Sprintf("%s: want %s, got %s", where, show(want), show(got)))
		}
	}
}

// sameNumber compares numbers by value: as integers when both are, so no
// int64 loses precision, and otherwise as floating point.
func sameNumber(a, b json.Number) bool {
	if a == b {
		return true
	}
	ai, errA := strconv.ParseInt(string(a), 10, 64)
	bi, errB := strconv.ParseInt(string(b), 10, 64)
	if errA == nil && errB == nil {
		return ai == bi
	}
	af, errA := a.Float64()
	bf, errB := b.Float64()
	return errA == nil && errB == nil && af == bf
}

func isZero(v any) bool {
	switch x := v.(type) {
	case nil:
		return true
	case bool:
		return !x
	case string:
		return x == ""
	case json.Number:
		f, err := x.Float64()
		return err == nil && f == 0
	case []any:
		return len(x) == 0
	case map[string]any:
		return len(x) == 0
	}
	return false
}

func isTime(s string) bool {
	_, err := time.Parse(time.RFC3339Nano, s)
	return err == nil
}

func kind(v any) string {
	switch v.(type) {
	case nil:
		return "null"
	case bool:
		return "boolean"
	case string:
		return "string"
	case json.Number, float64:
		return "number"
	case []any:
		return "array"
	case map[string]any:
		return "object"
	}
	return fmt.Sprintf("%T", v)
}

func show(v any) string {
	b, err := json.Marshal(v)
	if err != nil {
		return fmt.Sprint(v)
	}
	if len(b) > 120 {
		return string(b[:117]) + "..."
	}
	return string(b)
}

// sortedKeys returns a map's keys in order.
func sortedKeys[V any](m map[string]V) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}
