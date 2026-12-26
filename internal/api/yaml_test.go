package api

import (
	"encoding/json"
	"fmt"
	"reflect"
	"regexp"
	"strconv"
	"strings"
	"testing"
)

// parseYAML reads the subset of YAML that api/openapi.yaml is written in,
// so the module needs no YAML library: block mappings and sequences
// indented with spaces, plain, single- and double-quoted scalars, literal
// (|) and folded (>) block scalars, and flow collections on one line. What
// lies outside the subset (anchors, aliases, tags, complex keys, multiple
// documents, duplicate keys, tabs) is an error rather than a guess, and so
// is a plain scalar another YAML reader could take differently, such as
// yes, on or a date, so the file means the same to every reader.
//
// Mappings are map[string]any, sequences []any, and scalars string, bool,
// int64, float64 or nil.
func parseYAML(src string) (any, error) {
	p := &yamlParser{lines: strings.Split(strings.ReplaceAll(src, "\r\n", "\n"), "\n")}
	for i, ln := range p.lines {
		if strings.ContainsRune(ln, '\t') {
			return nil, fmt.Errorf("line %d: tab", i+1)
		}
	}
	ind, text, ok := p.peek()
	if !ok {
		return nil, nil
	}
	if text == "---" {
		p.i++
		if ind, text, ok = p.peek(); !ok {
			return nil, nil
		}
	}
	if ind != 0 {
		return nil, p.errorf("the document must start at column 0")
	}
	var v any
	var err error
	if isSeqItem(text) || isMapEntry(text) {
		v, err = p.block(0)
	} else {
		p.i++
		v, err = p.inline(text)
	}
	if err != nil {
		return nil, err
	}
	if _, text, ok := p.peek(); ok {
		return nil, p.errorf("unexpected %q", text)
	}
	return v, nil
}

type yamlParser struct {
	lines []string
	i     int
}

func (p *yamlParser) errorf(format string, args ...any) error {
	return fmt.Errorf("line %d: %s", p.i+1, fmt.Sprintf(format, args...))
}

// peek returns the indentation and text, comment removed, of the next line
// that holds anything, without consuming it.
func (p *yamlParser) peek() (int, string, bool) {
	for ; p.i < len(p.lines); p.i++ {
		ln := p.lines[p.i]
		text := strings.TrimSpace(stripComment(ln))
		if text == "" {
			continue
		}
		return len(ln) - len(strings.TrimLeft(ln, " ")), text, true
	}
	return 0, "", false
}

// stripComment removes a # comment that is outside quotes and starts the
// line or follows a space.
func stripComment(s string) string {
	var quote byte
	for i := 0; i < len(s); i++ {
		c := s[i]
		switch {
		case quote == '"' && c == '\\':
			i++
		case quote != 0:
			if c == quote {
				quote = 0
			}
		case c == '"' || c == '\'':
			if i == 0 || strings.ContainsRune(" [{,:-", rune(s[i-1])) {
				quote = c
			}
		case c == '#' && (i == 0 || s[i-1] == ' '):
			return s[:i]
		}
	}
	return s
}

func isSeqItem(text string) bool { return text == "-" || strings.HasPrefix(text, "- ") }

func isMapEntry(text string) bool {
	_, _, ok, _ := splitKey(text)
	return ok
}

// splitKey splits "key: value" into its key and the rest.
func splitKey(text string) (key, rest string, ok bool, err error) {
	if text == "" || text[0] == '[' || text[0] == '{' {
		return "", "", false, nil
	}
	if text[0] == '"' || text[0] == '\'' {
		k, n, err := quoted(text)
		if err != nil {
			return "", "", false, err
		}
		after := text[n:]
		if after == ":" || strings.HasPrefix(after, ": ") {
			return k, strings.TrimSpace(after[1:]), true, nil
		}
		return "", "", false, nil
	}
	if i := strings.Index(text, ": "); i >= 0 {
		return strings.TrimSpace(text[:i]), strings.TrimSpace(text[i+2:]), true, nil
	}
	if strings.HasSuffix(text, ":") {
		return strings.TrimSpace(text[:len(text)-1]), "", true, nil
	}
	return "", "", false, nil
}

// block reads the mapping or sequence whose lines start at column ind.
func (p *yamlParser) block(ind int) (any, error) {
	_, text, _ := p.peek()
	if isSeqItem(text) {
		return p.seq(ind)
	}
	return p.mapping(ind)
}

func (p *yamlParser) seq(ind int) ([]any, error) {
	out := []any{}
	for {
		li, text, ok := p.peek()
		if !ok || li < ind {
			return out, nil
		}
		if li > ind {
			return nil, p.errorf("unexpected indentation")
		}
		if !isSeqItem(text) {
			if isMapEntry(text) {
				return out, nil // the sequence was a mapping's value at its key's column
			}
			return nil, p.errorf("expected a sequence item, found %q", text)
		}
		rest := strings.TrimPrefix(strings.TrimPrefix(text, "-"), " ")
		col := ind + (len(text) - len(strings.TrimLeft(rest, " ")))
		rest = strings.TrimLeft(rest, " ")
		switch {
		case rest == "":
			p.i++
			v, err := p.value(ind)
			if err != nil {
				return nil, err
			}
			out = append(out, v)
		case isMapEntry(rest) || isSeqItem(rest):
			// The item is a block starting on the dash's line: read it
			// as if its first line began at the column after the dash.
			p.lines[p.i] = strings.Repeat(" ", col) + stripComment(rest)
			v, err := p.block(col)
			if err != nil {
				return nil, err
			}
			out = append(out, v)
		default:
			v, err := p.scalarOrBlock(rest, ind)
			if err != nil {
				return nil, err
			}
			out = append(out, v)
		}
	}
}

func (p *yamlParser) mapping(ind int) (map[string]any, error) {
	out := map[string]any{}
	for {
		li, text, ok := p.peek()
		if !ok || li < ind {
			return out, nil
		}
		if li > ind {
			return nil, p.errorf("unexpected indentation")
		}
		if isSeqItem(text) {
			return out, nil
		}
		if strings.HasPrefix(text, "? ") || text == "?" {
			return nil, p.errorf("complex keys are not supported")
		}
		key, rest, ok, err := splitKey(text)
		if err != nil {
			return nil, p.errorf("%v", err)
		}
		if !ok {
			return nil, p.errorf("expected key: value, found %q", text)
		}
		if _, dup := out[key]; dup {
			return nil, p.errorf("duplicate key %q", key)
		}
		if err := checkPlain(key); err != nil && key[0] != '"' && text[0] != '"' && text[0] != '\'' {
			return nil, p.errorf("key %q: %v", key, err)
		}
		if rest == "" {
			p.i++
			v, err := p.value(ind)
			if err != nil {
				return nil, err
			}
			// A sequence may sit at its key's column.
			if v == nil {
				if li2, t2, ok := p.peek(); ok && li2 == ind && isSeqItem(t2) {
					if v, err = p.seq(ind); err != nil {
						return nil, err
					}
				}
			}
			out[key] = v
			continue
		}
		v, err := p.scalarOrBlock(rest, ind)
		if err != nil {
			return nil, err
		}
		out[key] = v
	}
}

// value reads the block nested under a key or dash at column ind, or nil
// when there is none.
func (p *yamlParser) value(ind int) (any, error) {
	li, _, ok := p.peek()
	if !ok || li <= ind {
		return nil, nil
	}
	return p.block(li)
}

// scalarOrBlock reads the value that follows a key or dash on its line,
// with the line itself not yet consumed.
func (p *yamlParser) scalarOrBlock(rest string, ind int) (any, error) {
	if rest[0] == '|' || rest[0] == '>' {
		return p.blockScalar(rest, ind)
	}
	p.i++
	return p.inline(rest)
}

// blockScalar reads a | or > scalar whose lines are indented past ind.
func (p *yamlParser) blockScalar(header string, ind int) (string, error) {
	folded := header[0] == '>'
	chomp := strings.TrimSpace(header[1:])
	if chomp != "" && chomp != "-" {
		return "", p.errorf("block scalar header %q is not supported", header)
	}
	p.i++
	var lines []string
	content := -1
	for ; p.i < len(p.lines); p.i++ {
		ln := p.lines[p.i]
		if strings.TrimSpace(ln) == "" {
			lines = append(lines, "")
			continue
		}
		li := len(ln) - len(strings.TrimLeft(ln, " "))
		if li <= ind {
			break
		}
		if content < 0 {
			content = li
		}
		if li < content {
			return "", p.errorf("block scalar line less indented than its first line")
		}
		lines = append(lines, ln[content:])
	}
	for len(lines) > 0 && lines[len(lines)-1] == "" {
		lines = lines[:len(lines)-1]
	}
	var s string
	if folded {
		var b strings.Builder
		for i, ln := range lines {
			switch {
			case i == 0:
			case ln == "" || lines[i-1] == "":
				if ln == "" {
					b.WriteByte('\n')
				}
			case strings.HasPrefix(ln, " ") || strings.HasPrefix(lines[i-1], " "):
				b.WriteByte('\n')
			default:
				b.WriteByte(' ')
			}
			b.WriteString(ln)
		}
		s = b.String()
	} else {
		s = strings.Join(lines, "\n")
	}
	if chomp == "" && len(lines) > 0 {
		s += "\n"
	}
	return s, nil
}

// inline reads a scalar or flow collection that makes up the rest of a
// line.
func (p *yamlParser) inline(s string) (any, error) {
	s = strings.TrimSpace(stripComment(s))
	fp := &flowParser{s: s}
	v, err := fp.value(true)
	if err == nil {
		fp.space()
		if fp.i != len(fp.s) {
			err = fmt.Errorf("unexpected %q", fp.s[fp.i:])
		}
	}
	if err != nil {
		p.i--
		return nil, p.errorf("%v", err)
	}
	return v, nil
}

// quoted reads the quoted scalar at the start of s and returns it and the
// number of bytes it took.
func quoted(s string) (string, int, error) {
	if s[0] == '\'' {
		var b strings.Builder
		for i := 1; i < len(s); i++ {
			if s[i] == '\'' {
				if i+1 < len(s) && s[i+1] == '\'' {
					b.WriteByte('\'')
					i++
					continue
				}
				return b.String(), i + 1, nil
			}
			b.WriteByte(s[i])
		}
		return "", 0, fmt.Errorf("unterminated quoted scalar %q", s)
	}
	for i := 1; i < len(s); i++ {
		switch s[i] {
		case '\\':
			i++
		case '"':
			var out string
			if err := json.Unmarshal([]byte(s[:i+1]), &out); err != nil {
				return "", 0, fmt.Errorf("quoted scalar %s: %v", s[:i+1], err)
			}
			return out, i + 1, nil
		}
	}
	return "", 0, fmt.Errorf("unterminated quoted scalar %q", s)
}

// ambiguous are plain scalars that YAML 1.1 readers take for something
// other than the string YAML 1.2 makes them; they must be quoted.
var ambiguous = regexp.MustCompile(`^(?i:y|n|yes|no|on|off)$|^\d{4}-\d\d-\d\d|^0[0-7]+$|^0[xob]|^[-+]?\.(inf|nan)$|^\d+(:\d+)+$|^[-+]?\d[\d_]*_|^\+|^[-+]?(\.\d+|\d+(\.\d*)?)([eE][-+]?\d+)?$`)

// checkPlain refuses a plain scalar that is not plainly a string, number,
// boolean or null.
func checkPlain(s string) error {
	if s == "" {
		return nil
	}
	if strings.ContainsAny(s[:1], "&*!|>%@`\"'[]{},#?") || (s[0] == '-' && (len(s) == 1 || s[1] == ' ')) {
		return fmt.Errorf("plain scalar %q starts with an indicator; quote it", s)
	}
	if strings.Contains(s, ": ") || strings.Contains(s, " #") || strings.HasSuffix(s, ":") {
		return fmt.Errorf("plain scalar %q holds ': ' or ' #'; quote it", s)
	}
	return nil
}

var (
	intRe   = regexp.MustCompile(`^-?(0|[1-9][0-9]*)$`)
	floatRe = regexp.MustCompile(`^-?(0|[1-9][0-9]*)(\.[0-9]+)?([eE][-+]?[0-9]+)?$`)
)

// resolve gives a plain scalar its type under the YAML 1.2 core schema,
// refusing the forms other readers resolve differently.
func resolve(s string) (any, error) {
	if err := checkPlain(s); err != nil {
		return nil, err
	}
	switch s {
	case "null", "~":
		return nil, nil
	case "true":
		return true, nil
	case "false":
		return false, nil
	}
	if intRe.MatchString(s) {
		n, err := strconv.ParseInt(s, 10, 64)
		if err != nil {
			return nil, fmt.Errorf("integer %s: %v", s, err)
		}
		return n, nil
	}
	if floatRe.MatchString(s) {
		return strconv.ParseFloat(s, 64)
	}
	if ambiguous.MatchString(s) || strings.EqualFold(s, "null") || strings.EqualFold(s, "true") || strings.EqualFold(s, "false") {
		return nil, fmt.Errorf("plain scalar %q could be read as something other than a string; quote it", s)
	}
	return s, nil
}

// flowParser reads one line's scalar or flow collection.
type flowParser struct {
	s string
	i int
}

func (f *flowParser) space() {
	for f.i < len(f.s) && f.s[f.i] == ' ' {
		f.i++
	}
}

// value reads a value; top is set outside any flow collection, where a
// plain scalar runs to the end of the line.
func (f *flowParser) value(top bool) (any, error) {
	f.space()
	if f.i >= len(f.s) {
		if top {
			return nil, nil
		}
		return nil, fmt.Errorf("missing value")
	}
	switch c := f.s[f.i]; c {
	case '[':
		f.i++
		out := []any{}
		for {
			f.space()
			if f.i < len(f.s) && f.s[f.i] == ']' {
				f.i++
				return out, nil
			}
			if len(out) > 0 {
				if f.i >= len(f.s) || f.s[f.i] != ',' {
					return nil, fmt.Errorf("expected , or ] in %q", f.s)
				}
				f.i++
			}
			v, err := f.value(false)
			if err != nil {
				return nil, err
			}
			out = append(out, v)
		}
	case '{':
		f.i++
		out := map[string]any{}
		for {
			f.space()
			if f.i < len(f.s) && f.s[f.i] == '}' {
				f.i++
				return out, nil
			}
			if len(out) > 0 {
				if f.i >= len(f.s) || f.s[f.i] != ',' {
					return nil, fmt.Errorf("expected , or } in %q", f.s)
				}
				f.i++
				f.space()
			}
			kv, err := f.value(false)
			if err != nil {
				return nil, err
			}
			k, ok := kv.(string)
			if !ok {
				return nil, fmt.Errorf("flow mapping key %v is not a string", kv)
			}
			f.space()
			if f.i >= len(f.s) || f.s[f.i] != ':' {
				return nil, fmt.Errorf("expected : after %q in %q", k, f.s)
			}
			f.i++
			v, err := f.value(false)
			if err != nil {
				return nil, err
			}
			if _, dup := out[k]; dup {
				return nil, fmt.Errorf("duplicate key %q", k)
			}
			out[k] = v
		}
	case '"', '\'':
		v, n, err := quoted(f.s[f.i:])
		if err != nil {
			return nil, err
		}
		f.i += n
		return v, nil
	default:
		start := f.i
		if top {
			f.i = len(f.s)
		} else {
			for f.i < len(f.s) && !strings.ContainsRune(",[]{}", rune(f.s[f.i])) &&
				!(f.s[f.i] == ':' && (f.i+1 == len(f.s) || f.s[f.i+1] == ' ')) {
				f.i++
			}
		}
		return resolve(strings.TrimSpace(f.s[start:f.i]))
	}
}

func TestParseYAML(t *testing.T) {
	src := `# a comment
openapi: 3.1.1
info:
  title: "ledgerd # not a comment"
  version: '1.0'   # a comment
  count: 12
  ratio: 0.5
  none: null
  flag: false
paths:
  /v1/accounts/{id}:
    get:
      tags: [accounts, "two words"]
      params: {in: path, required: true}
      empty: {}
list:
- a
- b: 1
  c: 2
-
  - nested
nested:
  - x: 1
  - why
text: |
  line one
    indented

  after blank
folded: >-
  one
  two

  para
`
	got, err := parseYAML(src)
	if err != nil {
		t.Fatal(err)
	}
	want := map[string]any{
		"openapi": "3.1.1",
		"info": map[string]any{"title": "ledgerd # not a comment", "version": "1.0", "count": int64(12),
			"ratio": 0.5, "none": nil, "flag": false},
		"paths": map[string]any{"/v1/accounts/{id}": map[string]any{"get": map[string]any{
			"tags":   []any{"accounts", "two words"},
			"params": map[string]any{"in": "path", "required": true},
			"empty":  map[string]any{},
		}}},
		"list":   []any{"a", map[string]any{"b": int64(1), "c": int64(2)}, []any{"nested"}},
		"nested": []any{map[string]any{"x": int64(1)}, "why"},
		"text":   "line one\n  indented\n\nafter blank\n",
		"folded": "one two\npara",
	}
	if !reflect.DeepEqual(got, want) {
		g, _ := json.MarshalIndent(got, "", " ")
		t.Fatalf("got %s", g)
	}
	for _, bad := range []string{
		"a: 1\na: 2\n",
		"a: &x 1\n",
		"a: *x\n",
		"a: !!str 1\n",
		"a: yes\n",
		"a: 2027-01-04\n",
		"a: b: c\n",
		"a:\n\tb: 1\n",
		"? a\n: b\n",
		"a: [1, 2\n",
		"a: 'open\n",
		"a:\n  b: 1\n   c: 2\n",
		"a: |+\n  x\n",
		"a: 0x1f\n",
		"b: [a: 1]\n",
		"a: +1\n",
		"a: 1.\n",
	} {
		if v, err := parseYAML(bad); err == nil {
			t.Errorf("%q parsed as %v", bad, v)
		}
	}
}
