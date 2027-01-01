package api

import (
	"bytes"
	"context"
	"encoding"
	"encoding/json"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"math"
	"net/http"
	"net/http/httptest"
	neturl "net/url"
	"os"
	"path/filepath"
	"reflect"
	"regexp"
	"slices"
	"sort"
	"strconv"
	"strings"
	"testing"
	"time"
)

// The OpenAPI tests hold api/openapi.yaml to the server. The spec cannot
// drift from the code because:
//
//   - every route the mux serves is an operation of the spec, and every
//     operation a route, with the permission the route needs;
//   - every error code the server can send is in the spec's ErrorCode enum,
//     and the enum holds no other, read from the source with go/ast;
//   - a corpus of requests calls every route at least once with success.
//     Every JSON body a route decodes is checked against the operation's
//     request schema by reflection over the Go type it decodes into, both
//     ways, so a field added to the type and not to the spec fails, as
//     does one in the spec the server would refuse. Every JSON response is
//     checked the same way against the response schema of its status, and
//     its encoding is validated against that schema; NDJSON, CSV and SSE
//     bodies are validated line by line or event by event;
//   - every query parameter a route reads is found by probing the route
//     with every name in the package's source and seeing whether the
//     answer changes; each must be declared, and each declared one must
//     change the answer.

const specPath = "../../api/openapi.yaml"

// spec is the parsed api/openapi.yaml.
type spec struct {
	root map[string]any
}

func loadSpec(t testing.TB) *spec {
	t.Helper()
	b, err := os.ReadFile(specPath)
	if err != nil {
		t.Fatal(err)
	}
	v, err := parseYAML(string(b))
	if err != nil {
		t.Fatalf("%s: %v", specPath, err)
	}
	root, ok := v.(map[string]any)
	if !ok {
		t.Fatalf("%s is not a mapping", specPath)
	}
	return &spec{root: root}
}

func asMap(v any) map[string]any { m, _ := v.(map[string]any); return m }

func asList(v any) []any { l, _ := v.([]any); return l }

// deref follows $ref until it reaches an object that is not a reference.
func (s *spec) deref(v any) map[string]any {
	m := asMap(v)
	for i := 0; m != nil && i < 32; i++ {
		ref, ok := m["$ref"].(string)
		if !ok {
			return m
		}
		m = asMap(s.lookup(ref))
	}
	return m
}

// lookup resolves a local JSON pointer such as #/components/schemas/X.
func (s *spec) lookup(ref string) any {
	if !strings.HasPrefix(ref, "#/") {
		return nil
	}
	var cur any = s.root
	for _, part := range strings.Split(ref[2:], "/") {
		part = strings.ReplaceAll(strings.ReplaceAll(part, "~1", "/"), "~0", "~")
		cur = asMap(cur)[part]
	}
	return cur
}

// operation returns the spec's operation for a route pattern.
func (s *spec) operation(pattern string) map[string]any {
	method, path, _ := strings.Cut(pattern, " ")
	return asMap(asMap(asMap(s.root["paths"])[path])[strings.ToLower(method)])
}

// operations lists every operation in the spec as a route pattern.
func (s *spec) operations() []string {
	var out []string
	for path, item := range asMap(s.root["paths"]) {
		for method := range asMap(item) {
			switch method {
			case "get", "put", "post", "delete", "patch", "head", "options", "trace":
				out = append(out, strings.ToUpper(method)+" "+path)
			}
		}
	}
	sort.Strings(out)
	return out
}

// parameters returns an operation's parameters, the path item's included,
// by "in:name".
func (s *spec) parameters(pattern string) map[string]map[string]any {
	_, path, _ := strings.Cut(pattern, " ")
	out := map[string]map[string]any{}
	for _, src := range []any{asMap(asMap(s.root["paths"])[path])["parameters"], s.operation(pattern)["parameters"]} {
		for _, p := range asList(src) {
			p := s.deref(p)
			out[fmt.Sprint(p["in"], ":", p["name"])] = p
		}
	}
	return out
}

// queryParams returns the names of an operation's query parameters. A
// deepObject parameter such as metadata is returned as metadata[].
func (s *spec) queryParams(pattern string) map[string]bool {
	out := map[string]bool{}
	for _, p := range s.parameters(pattern) {
		if p["in"] != "query" {
			continue
		}
		name := p["name"].(string)
		if p["style"] == "deepObject" {
			name += "[]"
		}
		out[name] = true
	}
	return out
}

// response returns the response object an operation declares for a
// status, falling back to default for an error status, and whether the
// status itself is declared.
func (s *spec) response(pattern string, status int) (map[string]any, bool) {
	rs := asMap(s.operation(pattern)["responses"])
	if r, ok := rs[strconv.Itoa(status)]; ok {
		return s.deref(r), true
	}
	if r, ok := rs[fmt.Sprintf("%dXX", status/100)]; ok {
		return s.deref(r), true
	}
	if status >= 400 {
		return s.deref(rs["default"]), false
	}
	return nil, false
}

// mediaType returns the media type object for a content type, matched
// without parameters such as charset.
func mediaType(content map[string]any, contentType string) map[string]any {
	ct := strings.TrimSpace(strings.Split(contentType, ";")[0])
	return asMap(content[ct])
}

// TestOpenAPIRoutes checks that the spec's operations are exactly the
// server's routes, that each names the permission its route needs and the
// path parameters its pattern has, and that every operation is well formed.
func TestOpenAPIRoutes(t *testing.T) {
	sp := loadSpec(t)
	if sp.root["openapi"] != "3.1.1" {
		t.Errorf("openapi is %v, want 3.1.1", sp.root["openapi"])
	}
	f := newFixture(t, nil)
	var routes []string
	for pattern := range f.api.routes {
		if pattern != "/" {
			routes = append(routes, pattern)
		}
	}
	sort.Strings(routes)
	ops := sp.operations()
	for _, r := range routes {
		if !slices.Contains(ops, r) {
			t.Errorf("route %s is not in the spec", r)
		}
	}
	ids := map[string]string{}
	wildcard := regexp.MustCompile(`\{([a-z_]+)\}`)
	for _, op := range ops {
		perm, ok := f.api.routes[op]
		if !ok {
			t.Errorf("the spec has %s, which the server does not serve", op)
			continue
		}
		o := sp.operation(op)
		id, _ := o["operationId"].(string)
		if id == "" {
			t.Errorf("%s has no operationId", op)
		} else if other, dup := ids[id]; dup {
			t.Errorf("%s and %s share operationId %s", op, other, id)
		}
		ids[id] = op
		if s, _ := o["summary"].(string); s == "" {
			t.Errorf("%s has no summary", op)
		}
		if len(asList(o["tags"])) == 0 {
			t.Errorf("%s has no tag", op)
		}
		want := string(perm)
		if want == "" {
			want = "none"
		}
		if got, _ := o["x-permission"].(string); got != want {
			t.Errorf("%s: x-permission %q, want %q", op, got, want)
		}
		sec, hasSec := o["security"]
		switch {
		case perm == "" && (!hasSec || len(asList(sec)) != 0):
			t.Errorf("%s needs no key, so it must say security: []", op)
		case perm != "" && hasSec:
			t.Errorf("%s needs a key: it must keep the document's security", op)
		}
		params := sp.parameters(op)
		for _, m := range wildcard.FindAllStringSubmatch(op, -1) {
			p, ok := params["path:"+m[1]]
			if !ok || p["required"] != true {
				t.Errorf("%s: path parameter %s is not declared as required", op, m[1])
			}
			delete(params, "path:"+m[1])
		}
		for k := range params {
			if strings.HasPrefix(k, "path:") {
				t.Errorf("%s declares %s, which its path does not have", op, k)
			}
		}
		rs := asMap(o["responses"])
		success := false
		for code := range rs {
			success = success || strings.HasPrefix(code, "2")
		}
		if !success {
			t.Errorf("%s declares no success response", op)
		}
		if perm != "" {
			if _, ok := rs["default"]; !ok {
				t.Errorf("%s has no default (error) response", op)
			}
		}
		method := op[:strings.IndexByte(op, ' ')]
		if _, ok := o["x-no-body"]; method == "POST" && o["requestBody"] == nil && !ok {
			// Every POST says what body it takes, even none.
			t.Errorf("%s has neither a requestBody nor x-no-body", op)
		}
	}
	checkRefs(t, sp, sp.root, "#")
}

// checkRefs fails on any $ref that does not resolve, and on any object
// schema that does not say whether it takes other properties.
func checkRefs(t *testing.T, sp *spec, v any, at string) {
	switch x := v.(type) {
	case map[string]any:
		if ref, ok := x["$ref"].(string); ok && sp.lookup(ref) == nil {
			t.Errorf("%s: $ref %s does not resolve", at, ref)
		}
		if x["type"] == "object" {
			if _, ok := x["additionalProperties"]; !ok && strings.Contains(at, "schema") {
				t.Errorf("%s: an object schema must set additionalProperties", at)
			}
		}
		for k, e := range x {
			checkRefs(t, sp, e, at+"/"+k)
		}
	case []any:
		for i, e := range x {
			checkRefs(t, sp, e, fmt.Sprintf("%s/%d", at, i))
		}
	}
}

// TestOpenAPIErrorCodes checks that the spec's ErrorCode enum is exactly
// the codes the server can send: the ledger's Code constants and every
// code the api package writes, found in its source.
func TestOpenAPIErrorCodes(t *testing.T) {
	sp := loadSpec(t)
	codes := sourceErrorCodes(t)
	var enum []string
	for _, v := range asList(sp.deref(sp.lookup("#/components/schemas/ErrorCode"))["enum"]) {
		enum = append(enum, v.(string))
	}
	if len(enum) == 0 {
		t.Fatal("no ErrorCode enum")
	}
	for c, where := range codes {
		if !slices.Contains(enum, c) {
			t.Errorf("error code %s (%s) is not in the spec", c, where)
		}
	}
	for _, c := range enum {
		if _, ok := codes[c]; !ok {
			t.Errorf("the spec lists error code %s, which the server never sends", c)
		}
	}
	if len(codes) < 25 {
		t.Fatalf("found only %d codes: %v", len(codes), codes)
	}
}

// sourceErrorCodes reads the error codes from the source: the string
// constants of type Code in the ledger package, the code of every apiError
// literal and writeError call in this package, and the "code" of every map
// literal written as an error. A code that is not a string literal fails.
func sourceErrorCodes(t *testing.T) map[string]string {
	codes := map[string]string{}
	fset := token.NewFileSet()
	parse := func(dir string) []*ast.File {
		paths, _ := filepath.Glob(filepath.Join(dir, "*.go"))
		var files []*ast.File
		for _, p := range paths {
			if strings.HasSuffix(p, "_test.go") {
				continue
			}
			f, err := parser.ParseFile(fset, p, nil, 0)
			if err != nil {
				t.Fatal(err)
			}
			files = append(files, f)
		}
		return files
	}
	str := func(e ast.Expr) (string, bool) {
		if lit, ok := e.(*ast.BasicLit); ok && lit.Kind == token.STRING {
			s, err := strconv.Unquote(lit.Value)
			return s, err == nil
		}
		return "", false
	}
	for _, f := range parse("../ledger") {
		ast.Inspect(f, func(n ast.Node) bool {
			if vs, ok := n.(*ast.ValueSpec); ok {
				if id, ok := vs.Type.(*ast.Ident); ok && id.Name == "Code" {
					for _, v := range vs.Values {
						if s, ok := str(v); ok {
							codes[s] = "ledger " + vs.Names[0].Name
						}
					}
				}
			}
			return true
		})
	}
	// A ledger code, converted to a string or not, is one of the codes
	// read above.
	ledgerCode := regexp.MustCompile(`^(string\()?ledger\.Code[A-Za-z]+\)?$`)
	for _, f := range parse(".") {
		ast.Inspect(f, func(n ast.Node) bool {
			pos := func() string { return fset.Position(n.Pos()).String() }
			switch x := n.(type) {
			case *ast.CompositeLit:
				if id, ok := x.Type.(*ast.Ident); ok && id.Name == "apiError" {
					if len(x.Elts) < 2 {
						t.Errorf("%s: apiError without a code", pos())
						return true
					}
					if s, ok := str(x.Elts[1]); ok {
						codes[s] = pos()
					} else if !ledgerCode.MatchString(exprText(x.Elts[1])) {
						t.Errorf("%s: an apiError's code must be a string literal or a ledger code: %s", pos(), exprText(x.Elts[1]))
					}
				}
				for _, e := range x.Elts {
					kv, ok := e.(*ast.KeyValueExpr)
					if !ok {
						continue
					}
					if k, _ := str(kv.Key); k != "code" {
						continue
					}
					if s, ok := str(kv.Value); ok {
						codes[s] = pos()
					} else if !ledgerCode.MatchString(exprText(kv.Value)) && exprText(kv.Value) != "le.Code" && exprText(kv.Value) != "code" {
						t.Errorf("%s: a \"code\" that is neither a literal nor a ledger code: %s", pos(), exprText(kv.Value))
					}
				}
			case *ast.CallExpr:
				if id, ok := x.Fun.(*ast.Ident); ok && id.Name == "writeError" && len(x.Args) == 5 {
					if s, ok := str(x.Args[3]); ok {
						codes[s] = pos()
					} else if e := exprText(x.Args[3]); e != "code" && e != "ae.code" && e != "string(le.Code)" && !ledgerCode.MatchString(e) {
						t.Errorf("%s: writeError with a code that is not a literal: %s", pos(), exprText(x.Args[3]))
					}
				}
			}
			return true
		})
	}
	return codes
}

func exprText(e ast.Expr) string {
	switch x := e.(type) {
	case *ast.Ident:
		return x.Name
	case *ast.SelectorExpr:
		return exprText(x.X) + "." + x.Sel.Name
	case *ast.CallExpr:
		var args []string
		for _, a := range x.Args {
			args = append(args, exprText(a))
		}
		return exprText(x.Fun) + "(" + strings.Join(args, ", ") + ")"
	case *ast.StarExpr:
		return "*" + exprText(x.X)
	}
	return fmt.Sprintf("%T", e)
}

// TestOpenAPIConformance runs the corpus and checks every body the server
// decoded and every response it sent against the spec.
func TestOpenAPIConformance(t *testing.T) {
	sp := loadSpec(t)
	sr := newSpecRun(t)
	succeeded := map[string]bool{}
	for _, c := range sr.calls {
		checkCall(t, sp, c)
		if c.res.status < 300 {
			succeeded[c.pattern] = true
		}
	}
	for pattern := range sr.f.api.routes {
		if pattern != "/" && !succeeded[pattern] {
			t.Errorf("the corpus has no successful call of %s", pattern)
		}
	}
	decoded := map[string]bool{}
	for _, o := range sr.obs {
		op := sp.operation(o.pattern)
		if op == nil {
			t.Errorf("%s: not in the spec", o.pattern)
			continue
		}
		if o.request {
			decoded[o.pattern] = true
			rb := sp.deref(op["requestBody"])
			mt := mediaType(asMap(rb["content"]), "application/json")
			if mt == nil {
				t.Errorf("%s decodes a JSON body (%T), and the spec declares none", o.pattern, o.v)
				continue
			}
			checkGoType(t, sp, reflect.TypeOf(o.v), mt["schema"], o.pattern+" request", true)
			continue
		}
		r, declared := sp.response(o.pattern, o.status)
		if o.status < 400 && !declared {
			t.Errorf("%s answered %d, which the spec does not declare", o.pattern, o.status)
			continue
		}
		mt := mediaType(asMap(r["content"]), "application/json")
		if mt == nil {
			t.Errorf("%s %d: the spec declares no JSON body", o.pattern, o.status)
			continue
		}
		where := fmt.Sprintf("%s %d", o.pattern, o.status)
		checkGoValue(t, sp, reflect.ValueOf(o.v), mt["schema"], where)
		b, err := json.Marshal(o.v)
		if err != nil {
			t.Fatal(err)
		}
		var doc any
		dec := json.NewDecoder(bytes.NewReader(b))
		dec.UseNumber()
		_ = dec.Decode(&doc)
		for _, e := range sp.validate(doc, mt["schema"], "") {
			t.Errorf("%s: %s\n%s", where, e, b)
		}
	}
	// A route whose spec takes a JSON body must have been seen decoding one.
	for _, pattern := range sp.operations() {
		rb := sp.deref(sp.operation(pattern)["requestBody"])
		if mediaType(asMap(rb["content"]), "application/json") != nil && !decoded[pattern] {
			t.Errorf("%s: the spec takes a JSON body, and the corpus never saw the route decode one", pattern)
		}
	}
}

// checkCall checks a response's status, content type and, for bodies the
// observer does not see, its content.
func checkCall(t *testing.T, sp *spec, c *specCall) {
	where := fmt.Sprintf("%s %s?%s", c.method, c.path, c.query)
	r, declared := sp.response(c.pattern, c.res.status)
	if c.res.status < 400 && !declared {
		t.Errorf("%s: status %d is not declared", where, c.res.status)
		return
	}
	ct := c.res.header.Get("Content-Type")
	mt := mediaType(asMap(r["content"]), ct)
	if mt == nil {
		if len(c.res.body) > 0 || len(c.events) > 0 {
			t.Errorf("%s: %d with Content-Type %q, which the spec does not declare", where, c.res.status, ct)
		}
		return
	}
	for name := range asMap(r["headers"]) {
		if c.res.header.Get(name) == "" && asMap(sp.deref(asMap(r["headers"])[name]))["required"] == true {
			t.Errorf("%s: no %s header", where, name)
		}
	}
	item := mt["x-item-schema"]
	switch strings.TrimSpace(strings.Split(ct, ";")[0]) {
	case "application/x-ndjson":
		lines := strings.Split(strings.TrimSuffix(string(c.res.body), "\n"), "\n")
		for i, ln := range lines {
			var doc any
			dec := json.NewDecoder(strings.NewReader(ln))
			dec.UseNumber()
			if err := dec.Decode(&doc); err != nil {
				t.Errorf("%s line %d: %v", where, i+1, err)
				continue
			}
			for _, e := range sp.validate(doc, item, "") {
				t.Errorf("%s line %d: %s", where, i+1, e)
			}
		}
	case "text/event-stream":
		events := asMap(mt["x-events"])
		for _, ev := range c.events {
			schema, ok := events[ev.event]
			if !ok {
				t.Errorf("%s: event %q is not declared", where, ev.event)
				continue
			}
			var doc any
			dec := json.NewDecoder(strings.NewReader(ev.data))
			dec.UseNumber()
			if err := dec.Decode(&doc); err != nil {
				t.Errorf("%s: event data %q: %v", where, ev.data, err)
				continue
			}
			for _, e := range sp.validate(doc, schema, "") {
				t.Errorf("%s: %s event: %s", where, ev.event, e)
			}
		}
	case "text/csv":
		header := strings.SplitN(string(c.res.body), "\n", 2)[0]
		want, _ := mt["x-csv-header"].(string)
		if header != want {
			t.Errorf("%s: CSV header %q, the spec says %q", where, header, want)
		}
	}
}

// fields returns the JSON fields of a struct type as encoding/json sees
// them, embedded structs flattened.
func fields(t reflect.Type) []reflect.StructField {
	var out []reflect.StructField
	for i := 0; i < t.NumField(); i++ {
		f := t.Field(i)
		tag := f.Tag.Get("json")
		if tag == "-" {
			continue
		}
		name, _, _ := strings.Cut(tag, ",")
		if f.Anonymous && name == "" {
			ft := f.Type
			if ft.Kind() == reflect.Pointer {
				ft = ft.Elem()
			}
			if ft.Kind() == reflect.Struct {
				for _, sub := range fields(ft) {
					sub.Index = append([]int{i}, sub.Index...)
					out = append(out, sub)
				}
				continue
			}
		}
		if !f.IsExported() {
			continue
		}
		if name == "" {
			name = f.Name
		}
		f.Name = name
		f.Index = []int{i}
		out = append(out, f)
	}
	return out
}

var (
	jsonMarshaler = reflect.TypeFor[json.Marshaler]()
	textMarshaler = reflect.TypeFor[encoding.TextMarshaler]()
	timeType      = reflect.TypeFor[time.Time]()
)

// properties merges the properties a schema declares, its allOf, oneOf
// and anyOf branches' included, and reports whether it takes others.
func (s *spec) properties(schema any) (props map[string]any, extra any) {
	props = map[string]any{}
	sc := s.deref(schema)
	for k, v := range asMap(sc["properties"]) {
		props[k] = v
	}
	if ap, ok := sc["additionalProperties"]; ok && ap != false {
		extra = ap
	}
	for _, key := range []string{"allOf", "oneOf", "anyOf"} {
		for _, b := range asList(sc[key]) {
			p, e := s.properties(b)
			for k, v := range p {
				if _, ok := props[k]; !ok {
					props[k] = v
				}
			}
			if extra == nil {
				extra = e
			}
		}
	}
	return props, extra
}

// types returns the JSON types a schema allows, its branches' included.
func (s *spec) types(schema any) map[string]bool {
	sc := s.deref(schema)
	out := map[string]bool{}
	switch ty := sc["type"].(type) {
	case string:
		out[ty] = true
	case []any:
		for _, x := range ty {
			out[x.(string)] = true
		}
	}
	if c, ok := sc["const"]; ok {
		out[jsonType(c)] = true
	}
	for _, key := range []string{"allOf", "oneOf", "anyOf"} {
		for _, b := range asList(sc[key]) {
			for k := range s.types(b) {
				out[k] = true
			}
		}
	}
	return out
}

func jsonType(v any) string {
	switch x := v.(type) {
	case nil:
		return "null"
	case bool:
		return "boolean"
	case string:
		return "string"
	case int64:
		return "integer"
	case json.Number:
		if _, err := x.Int64(); err == nil {
			return "integer"
		}
		if strings.ContainsAny(string(x), ".eE") {
			if f, err := x.Float64(); err == nil && f == math.Trunc(f) {
				return "integer"
			}
		}
		return "number"
	case float64:
		if x == math.Trunc(x) {
			return "integer"
		}
		return "number"
	case []any:
		return "array"
	case map[string]any:
		return "object"
	}
	return fmt.Sprintf("%T", v)
}

// checkGoType checks a Go type against a schema field by field. With both
// set, a property the schema declares that the type lacks fails too.
func checkGoType(t *testing.T, sp *spec, ty reflect.Type, schema any, at string, both bool) {
	t.Helper()
	seen := map[reflect.Type]bool{}
	var walk func(ty reflect.Type, schema any, at string)
	walk = func(ty reflect.Type, schema any, at string) {
		for ty.Kind() == reflect.Pointer {
			ty = ty.Elem()
		}
		if schema == nil {
			t.Errorf("%s: no schema for %s", at, ty)
			return
		}
		allowed := sp.types(schema)
		if len(allowed) == 0 {
			return // any value
		}
		want := ""
		switch {
		case ty == timeType:
			want = "string"
		case ty.Implements(jsonMarshaler) || reflect.PointerTo(ty).Implements(jsonMarshaler):
			return // encodes itself
		case ty.Implements(textMarshaler) || reflect.PointerTo(ty).Implements(textMarshaler):
			want = "string"
		}
		if want == "" {
			switch ty.Kind() {
			case reflect.String:
				want = "string"
			case reflect.Bool:
				want = "boolean"
			case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64,
				reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64:
				want = "integer"
			case reflect.Float32, reflect.Float64:
				want = "number"
			case reflect.Slice, reflect.Array:
				want = "array"
				if ty.Elem().Kind() == reflect.Uint8 {
					want = "string"
				}
			case reflect.Map, reflect.Struct:
				want = "object"
			case reflect.Interface:
				return
			}
		}
		if !allowed[want] && !(want == "integer" && allowed["number"]) {
			t.Errorf("%s: Go %s is JSON %s, the spec allows %v", at, ty, want, keys(allowed))
			return
		}
		switch want {
		case "array":
			if ty.Kind() == reflect.Slice || ty.Kind() == reflect.Array {
				walk(ty.Elem(), sp.deref(schema)["items"], at+"[]")
			}
		case "object":
			if seen[ty] && ty.Kind() == reflect.Struct {
				return
			}
			props, extra := sp.properties(schema)
			if ty.Kind() == reflect.Map {
				if extra == nil || extra == true {
					if len(props) == 0 {
						t.Errorf("%s: Go %s is a map, and the schema declares no additionalProperties schema", at, ty)
					}
					return
				}
				walk(ty.Elem(), extra, at+"{}")
				return
			}
			if ty.Kind() != reflect.Struct {
				return
			}
			seen[ty] = true
			defer delete(seen, ty)
			names := map[string]bool{}
			for _, f := range fields(ty) {
				names[f.Name] = true
				ps, ok := props[f.Name]
				if !ok {
					t.Errorf("%s: field %s (%s.%s) is not in the spec", at, f.Name, ty, f.Type)
					continue
				}
				walk(f.Type, ps, at+"."+f.Name)
			}
			if both {
				for name := range props {
					if !names[name] {
						t.Errorf("%s: the spec has %s, which Go %s does not", at, name, ty)
					}
				}
			}
		}
	}
	walk(ty, schema, at)
}

// checkGoValue checks a value about to be encoded: structs by type, as
// checkGoType does, and maps by the keys they hold, recursing into the
// values they hold.
func checkGoValue(t *testing.T, sp *spec, v reflect.Value, schema any, at string) {
	t.Helper()
	for v.IsValid() && (v.Kind() == reflect.Interface || v.Kind() == reflect.Pointer) {
		if v.IsNil() {
			if v.Kind() == reflect.Pointer {
				checkGoType(t, sp, v.Type(), schema, at, false)
			}
			return
		}
		v = v.Elem()
	}
	if !v.IsValid() {
		return
	}
	switch v.Kind() {
	case reflect.Map:
		props, extra := sp.properties(schema)
		if len(props) == 0 || v.Type().Key().Kind() != reflect.String {
			checkGoType(t, sp, v.Type(), schema, at, false)
			return
		}
		for _, k := range v.MapKeys() {
			ps, ok := props[k.String()]
			if !ok {
				if extra == nil {
					t.Errorf("%s: key %s is not in the spec", at, k.String())
					continue
				}
				ps = extra
			}
			checkGoValue(t, sp, v.MapIndex(k), ps, at+"."+k.String())
		}
	case reflect.Slice, reflect.Array:
		if v.Type().Elem().Kind() == reflect.Uint8 {
			return
		}
		items := sp.deref(schema)["items"]
		if v.Len() == 0 {
			checkGoType(t, sp, v.Type(), schema, at, false)
		}
		for i := 0; i < v.Len(); i++ {
			checkGoValue(t, sp, v.Index(i), items, at+"[]")
		}
	case reflect.Struct:
		checkGoType(t, sp, v.Type(), schema, at, false)
		if v.Type() == timeType {
			return
		}
		props, _ := sp.properties(schema)
		for _, f := range fields(v.Type()) {
			fv, err := v.FieldByIndexErr(f.Index)
			if err != nil || props[f.Name] == nil {
				continue
			}
			if fv.Kind() == reflect.Interface || fv.Kind() == reflect.Map {
				checkGoValue(t, sp, fv, props[f.Name], at+"."+f.Name)
			}
		}
	default:
		checkGoType(t, sp, v.Type(), schema, at, false)
	}
}

func keys(m map[string]bool) []string {
	var out []string
	for k := range m {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}

var dateTimeRe = regexp.MustCompile(`^\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d(\.\d+)?(Z|[+-]\d\d:\d\d)$`)

// validate checks a decoded JSON document against a schema: the subset of
// JSON Schema 2020-12 the spec uses. It returns what is wrong.
func (s *spec) validate(doc any, schema any, at string) []string {
	sc := s.deref(schema)
	if sc == nil {
		if schema == nil {
			return []string{at + ": no schema"}
		}
		return nil
	}
	var errs []string
	fail := func(format string, args ...any) {
		errs = append(errs, fmt.Sprintf("%s: %s", strings.TrimPrefix(at, "."), fmt.Sprintf(format, args...)))
	}
	jt := jsonType(doc)
	if allowed := s.types(sc); sc["type"] != nil && !allowed[jt] && !(jt == "integer" && allowed["number"]) {
		fail("%s, want %v", jt, keys(allowed))
		return errs
	}
	if c, ok := sc["const"]; ok && fmt.Sprint(c) != fmt.Sprint(doc) {
		fail("%v, want %v", doc, c)
	}
	if enum := asList(sc["enum"]); enum != nil {
		found := false
		for _, e := range enum {
			found = found || fmt.Sprint(e) == fmt.Sprint(doc)
		}
		if !found {
			fail("%v is not one of %v", doc, enum)
		}
	}
	for _, b := range asList(sc["allOf"]) {
		errs = append(errs, s.validate(doc, b, at)...)
	}
	if branches := asList(sc["oneOf"]); branches != nil {
		ok := 0
		var why []string
		for _, b := range branches {
			e := s.validate(doc, b, at)
			if len(e) == 0 {
				ok++
			}
			why = append(why, e...)
		}
		if ok != 1 {
			fail("matches %d of the oneOf branches, want 1: %v", ok, why)
		}
	}
	if branches := asList(sc["anyOf"]); branches != nil {
		ok := false
		for _, b := range branches {
			ok = ok || len(s.validate(doc, b, at)) == 0
		}
		if !ok {
			fail("matches none of the anyOf branches")
		}
	}
	switch x := doc.(type) {
	case string:
		if f, _ := sc["format"].(string); f == "date-time" && !dateTimeRe.MatchString(x) {
			fail("%q is not a date-time", x)
		}
		if f, _ := sc["format"].(string); f == "date" {
			if _, err := time.Parse(dateLayout, x); err != nil {
				fail("%q is not a date", x)
			}
		}
		if p, ok := sc["pattern"].(string); ok && !regexp.MustCompile(p).MatchString(x) {
			fail("%q does not match %s", x, p)
		}
		if n, ok := sc["maxLength"].(int64); ok && int64(len([]rune(x))) > n {
			fail("longer than %d", n)
		}
		if n, ok := sc["minLength"].(int64); ok && int64(len([]rune(x))) < n {
			fail("shorter than %d", n)
		}
	case json.Number:
		f, _ := x.Float64()
		if m, ok := sc["minimum"]; ok && f < toFloat(m) {
			fail("%v is below %v", x, m)
		}
		if m, ok := sc["maximum"]; ok && f > toFloat(m) {
			fail("%v is above %v", x, m)
		}
	case []any:
		for i, e := range x {
			errs = append(errs, s.validate(e, sc["items"], fmt.Sprintf("%s[%d]", at, i))...)
		}
	case map[string]any:
		props := asMap(sc["properties"])
		for _, r := range asList(sc["required"]) {
			if _, ok := x[r.(string)]; !ok {
				fail("missing %s", r)
			}
		}
		for k, v := range x {
			if ps, ok := props[k]; ok {
				errs = append(errs, s.validate(v, ps, at+"."+k)...)
				continue
			}
			switch ap := sc["additionalProperties"].(type) {
			case bool:
				if !ap && !s.inBranches(sc, k) {
					fail("property %s is not in the spec", k)
				}
			case map[string]any:
				errs = append(errs, s.validate(v, ap, at+"."+k)...)
			default:
				if props != nil && !s.inBranches(sc, k) {
					fail("property %s is not in the spec", k)
				}
			}
		}
	}
	return errs
}

// inBranches reports whether a property is declared by one of a schema's
// allOf branches, which validate it themselves.
func (s *spec) inBranches(sc map[string]any, name string) bool {
	for _, b := range asList(sc["allOf"]) {
		p, _ := s.properties(b)
		if _, ok := p[name]; ok {
			return true
		}
	}
	return false
}

func toFloat(v any) float64 {
	switch x := v.(type) {
	case int64:
		return float64(x)
	case float64:
		return x
	}
	return math.NaN()
}

// probeValues are sent for every candidate query parameter: one no
// parameter takes, and one many take.
var probeValues = []string{"~!", "1"}

// refusedParams are names a route reads only to refuse them, with a
// message saying what to use instead: the feeds resume from a position
// rather than a cursor, the stream has no pages, and the monitor listing
// is not paged. The probe checks that both probe values are refused.
var refusedParams = map[string][]string{
	"GET /v1/balance-monitors":    {"limit", "cursor"},
	"GET /v1/balance-alerts":      {"cursor"},
	"GET /v1/entries":             {"cursor"},
	"GET /v1/entries/stream":      {"cursor", "limit"},
	"GET /v1/reconciliations":     {"cursor"},
	"GET /v1/scheduled-transfers": {"cursor"},
}

// TestOpenAPIQueryParameters finds the query parameters each route reads
// by probing: a name the route reads changes its answer for at least one
// of the probe values. Every name it reads must be declared, and every
// declared name must be read.
func TestOpenAPIQueryParameters(t *testing.T) {
	sp := loadSpec(t)
	sr := newSpecRun(t)
	names := sourceNames(t)
	byRoute := map[string]*specCall{}
	for _, c := range sr.calls {
		if _, ok := byRoute[c.pattern]; !ok && c.res.status < 300 {
			byRoute[c.pattern] = c
		}
	}
	probes := 0
	for _, pattern := range sp.operations() {
		c := byRoute[pattern]
		if c == nil {
			continue // TestOpenAPIConformance fails it
		}
		f := sr.f
		if pattern == "POST /v1/admin/promote" {
			continue // the follower is gone; it refuses every query
		}
		declared := sp.queryParams(pattern)
		// The answer to a name the route cannot know: an error for a
		// route that refuses unknown names, its usual answer otherwise.
		base := sr.probe(f, c, "zz_not_a_parameter=1")
		read := map[string]bool{}
		for _, name := range names {
			for _, v := range probeValues {
				q := probeParam(name, v)
				probes++
				if sr.probe(f, c, q) != base {
					read[name] = true
					break
				}
			}
		}
		for _, name := range refusedParams[pattern] {
			for _, v := range probeValues {
				if got := sr.probe(f, c, probeParam(name, v)); !strings.HasPrefix(got, "400 invalid_argument") {
					t.Errorf("%s ?%s=%s: %s, want it refused", pattern, name, v, got)
				}
			}
			delete(read, name)
		}
		for name := range read {
			if !declared[name] {
				t.Errorf("%s reads query parameter %s, which the spec does not declare", pattern, name)
			}
		}
		for name := range declared {
			if !read[name] {
				t.Errorf("%s: the spec declares query parameter %s, which the route ignores", pattern, name)
			}
		}
	}
	t.Logf("%d names, %d probes", len(names), probes)
}

func probeParam(name, v string) string {
	if name == "metadata[]" {
		name = "metadata[probe]"
	}
	return name + "=" + v
}

// sourceNames returns every string literal in the package's source that
// could be a query parameter name, and metadata[] for the deepObject.
func sourceNames(t *testing.T) []string {
	paths, _ := filepath.Glob("*.go")
	set := map[string]bool{"metadata[]": true, minSeqKey: true}
	lit := regexp.MustCompile(`"([a-z][a-z0-9_]{0,40})"`)
	for _, p := range paths {
		if strings.HasSuffix(p, "_test.go") {
			continue
		}
		b, err := os.ReadFile(p)
		if err != nil {
			t.Fatal(err)
		}
		for _, m := range lit.FindAllStringSubmatch(string(b), -1) {
			set[m[1]] = true
		}
	}
	return keys(set)
}

// probe repeats a corpus call with query parameter q set and returns
// what identifies its answer: the status, error code and message, and for a read
// that is not a stream, its body with what changes between identical
// requests taken out.
func (sr *specRun) probe(f *fixture, c *specCall, q string) string {
	vals, err := neturl.ParseQuery(c.query)
	if err != nil {
		panic(err)
	}
	name, v, _ := strings.Cut(q, "=")
	vals.Set(name, v)
	target := c.path + "?" + vals.Encode()
	ctx := context.Background()
	stream := c.pattern == "GET /v1/entries/stream"
	if stream {
		var cancel context.CancelFunc
		ctx, cancel = context.WithCancel(ctx)
		cancel() // a stream that opens ends at once
	}
	req := httptest.NewRequestWithContext(ctx, c.method, target, strings.NewReader(c.body))
	req.RemoteAddr = "127.0.0.1:1"
	req.Header.Set("Authorization", "Bearer "+apiKey)
	if c.body != "" {
		req.Header.Set("Content-Type", "application/json")
	}
	for i := 0; i+1 < len(c.headers); i += 2 {
		req.Header.Set(c.headers[i], c.headers[i+1])
	}
	w := httptest.NewRecorder()
	f.api.ServeHTTP(w, req)
	var e struct {
		Error struct{ Code, Message string }
	}
	ct := w.Header().Get("Content-Type")
	if strings.HasPrefix(ct, "application/json") {
		_ = json.Unmarshal(w.Body.Bytes(), &e)
	}
	// An error names the parameter it is about; with the name taken out,
	// an unknown name gets the same answer whatever it is.
	key := fmt.Sprint(w.Code, " ", e.Error.Code, " ", strings.ReplaceAll(e.Error.Message, strconv.Quote(name), `"NAME"`))
	if c.method != http.MethodGet || stream || w.Code >= 300 {
		return key
	}
	body := w.Body.String()
	switch {
	case strings.HasPrefix(ct, "application/json"):
		var doc any
		_ = json.Unmarshal(w.Body.Bytes(), &doc)
		dropVolatile(doc)
		b, _ := json.Marshal(doc)
		body = string(b)
	case strings.HasPrefix(ct, "application/x-ndjson"), strings.HasPrefix(ct, "text/csv"):
		var kept []string
		for _, ln := range strings.Split(body, "\n") {
			if !strings.HasPrefix(ln, `{"manifest":`) && !strings.HasPrefix(ln, "#ledgerd-export ") {
				kept = append(kept, ln)
			}
		}
		body = strings.Join(kept, "\n")
	case strings.HasPrefix(ct, "text/plain"), strings.HasPrefix(ct, "application/openmetrics-text"):
		body = "" // the metrics change with every request
	}
	return key + " " + ct + " " + body
}

// dropVolatile removes the fields that differ between identical reads.
func dropVolatile(v any) {
	switch x := v.(type) {
	case map[string]any:
		delete(x, "duration_ms")
		delete(x, "request_id")
		for _, e := range x {
			dropVolatile(e)
		}
	case []any:
		for _, e := range x {
			dropVolatile(e)
		}
	}
}
