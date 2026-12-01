package api

import (
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/laiwf94/ledgerd/internal/ledger"
	"github.com/laiwf94/ledgerd/internal/metrics"
)

// keySource stands in for the key file: what the next reload reads.
type keySource struct {
	mu   sync.Mutex
	keys []KeySpec
	err  error
}

func (ks *keySource) set(keys []KeySpec, err error) {
	ks.mu.Lock()
	defer ks.mu.Unlock()
	ks.keys, ks.err = keys, err
}

func (ks *keySource) load() ([]KeySpec, error) {
	ks.mu.Lock()
	defer ks.mu.Unlock()
	return slices.Clone(ks.keys), ks.err
}

const (
	opsKey     = "ops-key-0123456789abc"
	opsKey2    = "ops-key-rotated-0123456"
	reportsKey = "reports-key-0123456789"
	newKey     = "new-key-0123456789abcd"
)

var (
	opsSpec     = KeySpec{ID: "ops", Secret: opsKey, Permissions: AllPermissions}
	reportsSpec = KeySpec{ID: "reports", Secret: reportsKey, Permissions: []Permission{PermRead}, Accounts: []string{"t1:"}}
)

type reloadFixture struct {
	*fixture
	src  *keySource
	reg  *metrics.Registry
	logs *lockedBuffer
}

// lockedBuffer collects logs that handlers may still be writing while a
// test reads them.
type lockedBuffer struct {
	mu sync.Mutex
	b  strings.Builder
}

func (lb *lockedBuffer) Write(p []byte) (int, error) {
	lb.mu.Lock()
	defer lb.mu.Unlock()
	return lb.b.Write(p)
}

func (lb *lockedBuffer) String() string {
	lb.mu.Lock()
	defer lb.mu.Unlock()
	return lb.b.String()
}

func newReloadFixture(t *testing.T, mutate func(*Config)) *reloadFixture {
	src := &keySource{keys: []KeySpec{opsSpec, reportsSpec}}
	rf := &reloadFixture{src: src, logs: &lockedBuffer{}}
	rf.fixture = newFixture(t, func(o *ledger.Options, c *Config) {
		c.Logger = slog.New(slog.NewJSONHandler(rf.logs, nil))
		o.Logger = c.Logger
		c.Keys = []KeySpec{opsSpec, reportsSpec}
		c.LoadKeys = src.load
		rf.reg = c.Metrics
		if mutate != nil {
			mutate(c)
		}
	})
	return rf
}

func (rf *reloadFixture) metric(series string) string {
	var b strings.Builder
	if err := rf.reg.Write(&b); err != nil {
		rf.t.Fatal(err)
	}
	for _, line := range strings.Split(b.String(), "\n") {
		if v, ok := strings.CutPrefix(line, series+" "); ok {
			return v
		}
	}
	return ""
}

func TestReloadKeysSwapsTheSet(t *testing.T) {
	f := newReloadFixture(t, nil)
	f.must(201, "POST", "/v1/accounts", `{"id":"t1:a","currency":"USD","normal_balance":"debit"}`, bearer(opsKey)...)
	f.must(200, "GET", "/v1/accounts/t1:a", "", bearer(reportsKey)...)
	if g := f.metric("ledgerd_api_key_generation"); g != "1" {
		t.Fatalf("generation at start %q", g)
	}

	// Rotate ops, drop reports, add a write-only key scoped to t2:.
	f.src.set([]KeySpec{
		{ID: "ops", Secret: opsKey2, Permissions: AllPermissions},
		{ID: "writer2", Secret: newKey, Permissions: []Permission{PermWrite}, Accounts: []string{"t2:"}},
	}, nil)
	got := f.must(200, "POST", "/v1/admin/keys/reload", "", bearer(opsKey)...)
	want := map[string]any{"generation": 2.0, "keys": 4.0, "added": []any{"writer2"}, "removed": []any{"reports"}, "changed": []any{"ops"}, "expired": []any{}}
	if fmt.Sprint(got) != fmt.Sprint(want) {
		t.Fatalf("reload: %v, want %v", got, want)
	}

	for _, s := range []string{opsKey, reportsKey} {
		if r := f.call("GET", "/v1/accounts/t1:a", "", bearer(s)...); r.status != 401 {
			t.Errorf("a key the reload removed still works: %d %s", r.status, r.body)
		}
	}
	f.must(200, "GET", "/v1/accounts/t1:a", "", bearer(opsKey2)...)
	f.must(201, "POST", "/v1/accounts", `{"id":"t2:a","currency":"USD","normal_balance":"debit"}`, bearer(newKey)...)
	if r := f.call("POST", "/v1/accounts", `{"id":"t1:b","currency":"USD","normal_balance":"debit"}`, bearer(newKey)...); r.status != 403 {
		t.Errorf("the new key's scope is not enforced: %d %s", r.status, r.body)
	}
	// LEDGERD_API_KEYS keys stay across reloads.
	f.must(200, "GET", "/v1/accounts/t1:a", "")
	f.must(200, "GET", "/v1/accounts/t1:a", "", bearer(otherKey)...)

	if g, n, ok := f.metric("ledgerd_api_key_generation"), f.metric("ledgerd_api_keys"), f.metric(`ledgerd_api_key_reloads_total{result="ok"}`); g != "2" || n != "4" || ok != "1" {
		t.Fatalf("metrics: generation %q, keys %q, reloads %q", g, n, ok)
	}
	logs := f.logs.String()
	if !strings.Contains(logs, `"msg":"api keys reloaded","audit":true,"trigger":"api","by":"ops","generation":2,"keys":4,"added":["writer2"],"removed":["reports"],"changed":["ops"]`) {
		t.Fatalf("no audit line: %s", logs)
	}
	for _, s := range []string{opsKey, opsKey2, reportsKey, newKey} {
		if strings.Contains(logs, s) {
			t.Fatal("a secret reached the logs")
		}
	}

	// A reload by signal, with nothing changed, still makes a generation.
	rep, err := f.api.ReloadKeys(ReloadBySignal, "signal")
	if err != nil || rep.Generation != 3 || len(rep.Added)+len(rep.Removed)+len(rep.Changed) != 0 {
		t.Fatalf("unchanged reload: %+v %v", rep, err)
	}
	if !strings.Contains(f.logs.String(), `"trigger":"sighup","by":"signal","generation":3`) {
		t.Fatalf("no audit line for the signal: %s", f.logs)
	}
}

// TestBadReloadKeepsTheSet tries every way a reload can fail: each is
// refused whole, the running keys keep working, and each is logged.
func TestBadReloadKeepsTheSet(t *testing.T) {
	const adminTok = "admin-token-0123456789"
	f := newReloadFixture(t, func(c *Config) { c.AdminToken = adminTok })
	f.must(201, "POST", "/v1/accounts", `{"id":"t1:a","currency":"USD","normal_balance":"debit"}`, bearer(opsKey)...)
	cases := map[string]struct {
		keys []KeySpec
		err  error
	}{
		"opening the key file": {err: errors.New("api: opening the key file: no such file")},
		"at least 16":          {keys: []KeySpec{opsSpec, {ID: "short", Secret: "short", Permissions: []Permission{PermRead}}}},
		"same secret":          {keys: []KeySpec{opsSpec, {ID: "dup", Secret: apiKey, Permissions: []Permission{PermRead}}}},
		"key id env-1":         {keys: []KeySpec{{ID: "env-1", Secret: newKey, Permissions: []Permission{PermRead}}}},
		"differ from every":    {keys: []KeySpec{opsSpec, {ID: "adm", Secret: adminTok, Permissions: []Permission{PermRead}}}},
		"unknown permission":   {keys: []KeySpec{{ID: "x", Secret: newKey, Permissions: []Permission{"root"}}}},
	}
	n := 0
	for want, c := range cases {
		f.src.set(c.keys, c.err)
		r := f.call("POST", "/v1/admin/keys/reload", "", bearer(adminTok)...)
		if r.status != 422 || r.code() != "invalid_key_file" || !strings.Contains(string(r.body), want) {
			t.Errorf("%s: %d %s", want, r.status, r.body)
		}
		n++
		f.must(200, "GET", "/v1/accounts/t1:a", "", bearer(opsKey)...)
		f.must(200, "GET", "/v1/accounts/t1:a", "", bearer(reportsKey)...)
	}
	if g, failed := f.metric("ledgerd_api_key_generation"), f.metric(`ledgerd_api_key_reloads_total{result="failed"}`); g != "1" || failed != fmt.Sprint(n) {
		t.Fatalf("generation %q, failed reloads %q", g, failed)
	}
	logs := f.logs.String()
	if strings.Count(logs, `"msg":"api key reload failed","audit":true,"trigger":"api","by":"admin-token","generation":1`) != n {
		t.Fatalf("failed reloads not logged: %s", logs)
	}
	if strings.Contains(logs, newKey) || strings.Contains(logs, adminTok) || strings.Contains(logs, opsKey) {
		t.Fatal("a secret reached the logs")
	}
}

func TestReloadWithoutAKeyFile(t *testing.T) {
	f := keyFixture(t)
	r := f.call("POST", "/v1/admin/keys/reload", "", bearer(adminKey)...)
	if r.status != 409 || r.code() != "no_key_file" {
		t.Fatalf("%d %s", r.status, r.body)
	}
	if _, err := f.api.ReloadKeys(ReloadBySignal, "signal"); !errors.Is(err, ErrNoKeySource) {
		t.Fatalf("signal without a key file: %v", err)
	}
	if !strings.Contains(f.logs.String(), `"trigger":"sighup","by":"signal","generation":1,"error":"api: keys cannot be reloaded`) {
		t.Fatalf("not logged: %s", f.logs)
	}
	// Only an admin key reloads.
	if r := f.call("POST", "/v1/admin/keys/reload", "", bearer(writeKey)...); r.status != 403 {
		t.Fatalf("write key: %d %s", r.status, r.body)
	}
}

// TestInFlightRequestFinishesOnTheOldSet starts a request, removes its key
// while the handler is reading the body, and checks that the request
// completes with the permissions it was admitted with, while a new
// request with the same key is refused.
func TestInFlightRequestFinishesOnTheOldSet(t *testing.T) {
	f := newReloadFixture(t, nil)
	// The handler reads the body only after the route wrapper has admitted
	// the request, so the first read says the key has been checked.
	reading := make(chan struct{})
	var once sync.Once
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		r.Body = &signalReader{ReadCloser: r.Body, first: func() { once.Do(func() { close(reading) }) }}
		f.api.ServeHTTP(w, r)
	}))
	defer srv.Close()
	pr, pw := io.Pipe()
	req, _ := http.NewRequest("POST", srv.URL+"/v1/accounts", pr)
	req.Header.Set("Authorization", "Bearer "+opsKey)
	req.Header.Set("Content-Type", "application/json")
	type result struct {
		status int
		body   string
		err    error
	}
	done := make(chan result, 1)
	go func() {
		res, err := http.DefaultClient.Do(req)
		if err != nil {
			done <- result{err: err}
			return
		}
		defer res.Body.Close()
		b, _ := io.ReadAll(res.Body)
		done <- result{status: res.StatusCode, body: string(b)}
	}()
	if _, err := pw.Write([]byte(`{"id":"t1:a",`)); err != nil {
		t.Fatal(err)
	}
	select {
	case <-reading:
	case <-time.After(10 * time.Second):
		t.Fatal("the handler never read the body")
	}
	f.src.set([]KeySpec{reportsSpec}, nil)
	rep, err := f.api.ReloadKeys(ReloadByAPI, "test")
	if err != nil || !slices.Equal(rep.Removed, []string{"ops"}) {
		t.Fatalf("reload: %+v %v", rep, err)
	}
	if r := f.call("GET", "/v1/accounts", "", bearer(opsKey)...); r.status != 401 {
		t.Fatalf("a new request with the removed key: %d %s", r.status, r.body)
	}
	if _, err := pw.Write([]byte(`"currency":"USD","normal_balance":"debit"}`)); err != nil {
		t.Fatal(err)
	}
	pw.Close()
	res := <-done
	if res.err != nil || res.status != 201 {
		t.Fatalf("the request in flight: %d %s %v", res.status, res.body, res.err)
	}
	if _, err := f.l.Account("t1:a", 0); err != nil {
		t.Fatal(err)
	}
}

// signalReader calls first on the first read of a request body.
type signalReader struct {
	io.ReadCloser
	first func()
}

func (r *signalReader) Read(p []byte) (int, error) {
	r.first()
	return r.ReadCloser.Read(p)
}

// TestReloadEndsStreamsOfRevokedKeys keeps a stream open across reloads:
// one that leaves its key alone, one that changes another key, and one
// that changes its own, which ends it. A stream on a key the reloads never
// touch carries on throughout.
func TestReloadEndsStreamsOfRevokedKeys(t *testing.T) {
	f := newReloadFixture(t, nil)
	for _, a := range []string{`{"id":"t1:a","currency":"USD","normal_balance":"debit"}`, `{"id":"t1:b","currency":"USD","normal_balance":"credit"}`} {
		f.must(201, "POST", "/v1/accounts", a, bearer(opsKey)...)
	}
	transfer := func() {
		f.must(201, "POST", "/v1/transfers", `{"currency":"USD","postings":[{"account":"t1:a","direction":"debit","amount":1},{"account":"t1:b","direction":"credit","amount":1}]}`, bearer(opsKey)...)
	}
	reports, status, body := openStreamWith(t, f.srv.URL, "account=t1:a", "", reportsKey)
	if reports == nil {
		t.Fatalf("stream: %d %s", status, body)
	}
	env := f.openStream("", "")
	transfer()
	reports.entries(1)
	env.entries(1)

	// Same keys: nothing ends.
	if _, err := f.api.ReloadKeys(ReloadByAPI, "test"); err != nil {
		t.Fatal(err)
	}
	// Another key changes.
	f.src.set([]KeySpec{{ID: "ops", Secret: opsKey2, Permissions: AllPermissions}, reportsSpec}, nil)
	if _, err := f.api.ReloadKeys(ReloadByAPI, "test"); err != nil {
		t.Fatal(err)
	}
	transfer2 := func() {
		f.must(201, "POST", "/v1/transfers", `{"currency":"USD","postings":[{"account":"t1:a","direction":"debit","amount":1},{"account":"t1:b","direction":"credit","amount":1}]}`, bearer(opsKey2)...)
	}
	transfer2()
	reports.entries(1)
	env.entries(1)

	// The stream's own key loses its prefix: the stream ends.
	f.src.set([]KeySpec{{ID: "ops", Secret: opsKey2, Permissions: AllPermissions},
		{ID: "reports", Secret: reportsKey, Permissions: []Permission{PermRead}, Accounts: []string{"t2:"}}}, nil)
	if _, err := f.api.ReloadKeys(ReloadByAPI, "test"); err != nil {
		t.Fatal(err)
	}
	select {
	case <-reports.done:
	case <-time.After(10 * time.Second):
		t.Fatal("the stream of a changed key is still open")
	}
	if r := f.call("GET", "/v1/entries/stream?account=t1:a", "", bearer(reportsKey)...); r.status != 403 {
		t.Fatalf("reconnecting outside the new scope: %d %s", r.status, r.body)
	}
	transfer2()
	env.entries(1)
	if v := f.metric("ledgerd_entry_stream_revoked_total"); v != "1" {
		t.Fatalf("revoked streams %q", v)
	}
	if !strings.Contains(f.logs.String(), `"msg":"closing an entry stream: its API key was revoked or changed by a reload"`) {
		t.Fatalf("not logged: %s", f.logs)
	}
}

// TestReloadUnderLoad reloads hundreds of times while clients send
// requests: a key in every set is never refused, a key in every other set
// is only ever admitted or refused as unauthenticated, and the race
// detector sees the swap.
func TestReloadUnderLoad(t *testing.T) {
	f := newReloadFixture(t, nil)
	f.must(201, "POST", "/v1/accounts", `{"id":"t1:a","currency":"USD","normal_balance":"debit"}`, bearer(opsKey)...)
	stop := make(chan struct{})
	var wg sync.WaitGroup
	var stable, flipOK, flipGone, bad atomic.Int64
	client := func(secret string) {
		defer wg.Done()
		for {
			select {
			case <-stop:
				return
			default:
			}
			req, _ := http.NewRequest("GET", f.srv.URL+"/v1/accounts/t1:a", nil)
			req.Header.Set("Authorization", "Bearer "+secret)
			res, err := http.DefaultClient.Do(req)
			if err != nil {
				bad.Add(1)
				continue
			}
			io.Copy(io.Discard, res.Body)
			res.Body.Close()
			switch {
			case secret == opsKey && res.StatusCode == 200:
				stable.Add(1)
			case secret == newKey && res.StatusCode == 200:
				flipOK.Add(1)
			case secret == newKey && res.StatusCode == 401:
				flipGone.Add(1)
			default:
				bad.Add(1)
			}
		}
	}
	for range 4 {
		wg.Add(2)
		go client(opsKey)
		go client(newKey)
	}
	with := []KeySpec{opsSpec, {ID: "flip", Secret: newKey, Permissions: []Permission{PermRead}}}
	without := []KeySpec{opsSpec}
	const reloads = 400
	for i := range reloads {
		if i%2 == 0 {
			f.src.set(with, nil)
		} else {
			f.src.set(without, nil)
		}
		if _, err := f.api.ReloadKeys(ReloadByAPI, "test"); err != nil {
			t.Fatal(err)
		}
		if i%4 == 0 {
			time.Sleep(time.Millisecond) // let requests land between reloads
		}
	}
	close(stop)
	wg.Wait()
	if bad.Load() != 0 || stable.Load() == 0 {
		t.Fatalf("stable key: %d served, %d unexpected answers", stable.Load(), bad.Load())
	}
	if g := f.metric("ledgerd_api_key_generation"); g != fmt.Sprint(reloads+1) {
		t.Fatalf("generation %q", g)
	}
	t.Logf("stable key served %d times; the flipping key admitted %d and refused %d times over %d reloads",
		stable.Load(), flipOK.Load(), flipGone.Load(), reloads)
}

func TestDiffKeysets(t *testing.T) {
	a := newKeyset([]KeySpec{opsSpec, reportsSpec, {ID: "x", Secret: newKey, Permissions: []Permission{PermRead}}}, 1, RateLimit{})
	b := newKeyset([]KeySpec{
		{ID: "x", Secret: newKey, Permissions: []Permission{PermRead}},                                      // same
		{ID: "reports", Secret: reportsKey, Permissions: []Permission{PermRead}, Accounts: []string{"t9:"}}, // prefix
		{ID: "ops", Secret: opsKey, Permissions: []Permission{PermRead}},                                    // permissions
		{ID: "b", Secret: opsKey2, Permissions: []Permission{PermRead}},
		{ID: "a", Secret: "aaaaaaaaaaaaaaaa", Permissions: []Permission{PermRead}},
	}, 2, RateLimit{})
	got := diffKeysets(a, b, time.Now())
	if !slices.Equal(got.Added, []string{"a", "b"}) || len(got.Removed) != 0 || !slices.Equal(got.Changed, []string{"ops", "reports"}) || got.Keys != 5 {
		t.Fatalf("%+v", got)
	}
	got = diffKeysets(b, newKeyset([]KeySpec{opsSpec}, 3, RateLimit{}), time.Now())
	if !slices.Equal(got.Removed, []string{"a", "b", "reports", "x"}) || !slices.Equal(got.Changed, []string{"ops"}) {
		t.Fatalf("%+v", got)
	}
}

// BenchmarkReloadKeys measures a reload of the largest key set: checking
// every key, hashing every secret and the diff.
func BenchmarkReloadKeys(b *testing.B) {
	specs := make([]KeySpec, MaxKeys)
	for i := range specs {
		specs[i] = KeySpec{ID: fmt.Sprint("k", i), Secret: fmt.Sprintf("secret-%016d", i), Permissions: []Permission{PermRead}, Accounts: []string{fmt.Sprintf("t%d:", i)}}
	}
	l, err := ledger.Open(ledger.Options{SweepInterval: -1})
	if err != nil {
		b.Fatal(err)
	}
	defer l.Close()
	s, err := New(Config{Ledger: l, Keys: specs, LoadKeys: func() ([]KeySpec, error) { return specs, nil }})
	if err != nil {
		b.Fatal(err)
	}
	for b.Loop() {
		if _, err := s.ReloadKeys(ReloadByAPI, "bench"); err != nil {
			b.Fatal(err)
		}
	}
}
