package api

import (
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/laiwf94/ledgerd/internal/ledger"
	"github.com/laiwf94/ledgerd/internal/metrics"
)

// The router gives every response the same Cache-Control, nosniff and
// Content-Type value slices. A response that adds to one of them, as a
// handler or middleware may, must not change what the next response sends,
// and every response carries its own request ID.
func TestSharedHeaderValuesStayPrivate(t *testing.T) {
	l, err := ledger.Open(ledger.Options{SweepInterval: -1})
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	s, err := New(Config{Ledger: l, APIKeys: []string{apiKey}, Logger: slog.New(slog.NewTextHandler(io.Discard, nil))})
	if err != nil {
		t.Fatal(err)
	}
	get := func(id string) *httptest.ResponseRecorder {
		req := httptest.NewRequest("GET", "/healthz", nil)
		req.Header.Set(requestIDHeader, id)
		w := httptest.NewRecorder()
		s.ServeHTTP(w, req)
		return w
	}
	first := get("first")
	h := first.Header()
	h.Add("Cache-Control", "private")
	h.Add("X-Content-Type-Options", "other")
	h.Add("Content-Type", "charset=utf-8")
	h.Add(requestIDHeader, "extra")
	second := get("second")
	want := map[string][]string{
		"Cache-Control":          {"no-store"},
		"X-Content-Type-Options": {"nosniff"},
		"Content-Type":           {"application/json"},
		requestIDHeader:          {"second"},
	}
	for k, v := range want {
		if got := second.Header().Values(k); strings.Join(got, ",") != strings.Join(v, ",") {
			t.Errorf("%s: %q, want %q", k, got, v)
		}
	}
	if got := first.Header().Values(requestIDHeader); strings.Join(got, ",") != "first,extra" {
		t.Errorf("the first response's request ID changed to %q", got)
	}
	if noStoreValue[0] != "no-store" || nosniffValue[0] != "nosniff" || jsonValue[0] != "application/json" ||
		cap(noStoreValue) != 1 || cap(nosniffValue) != 1 || cap(jsonValue) != 1 {
		t.Fatal("a shared header value was changed")
	}
}

// Each route counts its requests by status code, creating a counter the
// first time a code appears and reusing it after.
func TestRequestCountsByCode(t *testing.T) {
	reg := metrics.New()
	rc := &routeCounters{m: reg, path: "/v1/x"}
	for i := 0; i < 3; i++ {
		rc.get(201).Inc()
	}
	rc.get(422).Inc()
	if rc.get(201) != reg.Counter("ledgerd_http_requests_total", `route="/v1/x",code="201"`, "") {
		t.Fatal("the route's counter is not the registry's")
	}
	var b strings.Builder
	if err := reg.Write(&b); err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{`ledgerd_http_requests_total{route="/v1/x",code="201"} 3`, `ledgerd_http_requests_total{route="/v1/x",code="422"} 1`} {
		if !strings.Contains(b.String(), want) {
			t.Errorf("metrics lack %s:\n%s", want, b.String())
		}
	}
	if m := rc.codes.Load(); len(*m) != 2 {
		t.Fatalf("%d codes cached, want 2", len(*m))
	}
}

// A body read into a pooled buffer is decoded before the buffer goes back,
// so later requests can't change what an earlier one decoded, and a body
// too large to keep is not pooled.
func TestPooledBodyBuffers(t *testing.T) {
	decodeBody := func(body string) ledger.TransferSpec {
		req := httptest.NewRequest("POST", "/v1/transfers", strings.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
		var spec ledger.TransferSpec
		if err := decode(req, &spec, false); err != nil {
			t.Fatal(err)
		}
		return spec
	}
	a := decodeBody(`{"currency":"USD","reference":"aaaa","postings":[{"account":"x","direction":"debit","amount":1}]}`)
	b := decodeBody(`{"currency":"EUR","reference":"bbbb","postings":[{"account":"y","direction":"credit","amount":2}]}`)
	if a.Reference != "aaaa" || a.Postings[0].Account != "x" || a.Currency != "USD" || b.Reference != "bbbb" {
		t.Fatalf("decoded %+v and %+v", a, b)
	}
	bb := &bodyBuf{}
	bb.buf.Grow(maxPooledBody + 1)
	bb.put()
	for i := 0; i < 100; i++ {
		if got := bodyBufs.Get().(*bodyBuf); got == bb {
			t.Fatal("a body buffer larger than maxPooledBody went back to the pool")
		}
	}
	// Errors still come back for a body over the route's limit.
	req := httptest.NewRequest("POST", "/v1/transfers", strings.NewReader(strings.Repeat(" ", 100)))
	req.Header.Set("Content-Type", "application/json")
	req.Body = http.MaxBytesReader(httptest.NewRecorder(), req.Body, 10)
	var spec ledger.TransferSpec
	err := decode(req, &spec, false)
	var mbe *http.MaxBytesError
	if err == nil || !errors.As(err, &mbe) {
		t.Fatalf("over the limit: %v", err)
	}
}
