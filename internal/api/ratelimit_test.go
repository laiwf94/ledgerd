package api

import (
	"fmt"
	"io"
	"math"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/laiwf94/ledgerd/internal/ledger"
	"github.com/laiwf94/ledgerd/internal/metrics"
)

const (
	noisyKey = "noisy-key-0123456789ab"
	quietKey = "quiet-key-0123456789ab"
	transfer = `{"currency":"USD","postings":[{"account":"bank","direction":"debit","amount":1},{"account":"merchant","direction":"credit","amount":1}]}`
)

func TestRateLimitCheck(t *testing.T) {
	for _, rl := range []RateLimit{{}, {PerSecond: 0.5}, {PerSecond: 10, Burst: 1}, {PerSecond: MaxRatePerSecond, Burst: MaxRateBurst}} {
		if err := rl.Check(); err != nil {
			t.Errorf("%+v: %v", rl, err)
		}
	}
	for rl, want := range map[RateLimit]string{
		{PerSecond: -1}:                         "per_second must be",
		{PerSecond: math.NaN()}:                 "per_second must be",
		{PerSecond: math.Inf(1)}:                "per_second must be",
		{PerSecond: MaxRatePerSecond + 1}:       "per_second must be",
		{PerSecond: 1, Burst: -1}:               "burst must be",
		{PerSecond: 1, Burst: MaxRateBurst + 1}: "burst must be",
		{Burst: 5}:                              "burst needs a per_second",
	} {
		if err := rl.Check(); err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("%+v: err %v, want %q", rl, err, want)
		}
	}
	if got := (RateLimit{PerSecond: 2.5}).normal(); got.Burst != 3 {
		t.Errorf("default burst of 2.5/s = %d, want 3", got.Burst)
	}
	if got := (RateLimit{PerSecond: 0.1}).normal(); got.Burst != 1 {
		t.Errorf("default burst of 0.1/s = %d, want 1", got.Burst)
	}
}

func TestTokenBucket(t *testing.T) {
	t0 := time.Unix(1e9, 0)
	b := &bucket{limit: RateLimit{PerSecond: 4, Burst: 2}, tokens: 2, last: t0}
	for i := range 2 {
		if ok, _ := b.take(t0, 1, false); !ok {
			t.Fatalf("take %d of a full bucket refused", i)
		}
	}
	ok, wait := b.take(t0, 1, false)
	if ok || wait != 250*time.Millisecond {
		t.Fatalf("empty bucket: ok %v, wait %v, want 250ms", ok, wait)
	}
	if ok, wait = b.take(t0.Add(100*time.Millisecond), 1, false); ok || wait != 150*time.Millisecond {
		t.Fatalf("after 100ms: ok %v, wait %v, want 150ms", ok, wait)
	}
	if ok, _ = b.take(t0.Add(250*time.Millisecond), 1, false); !ok {
		t.Fatal("refilled token refused")
	}
	// Idle for a minute: the bucket holds no more than its burst.
	later := t0.Add(time.Minute)
	if st := b.state(later); st.tokens != 2 || st.allowed != 3 || st.limited != 2 {
		t.Fatalf("state %+v, want 2 tokens, 3 allowed, 2 limited", st)
	}
	// A cost above the burst is cut to the burst, so it can pass.
	if ok, _ = b.take(later, 100, false); !ok {
		t.Fatal("a cost above the burst never passes")
	}
	// Extra tokens refused move the request from allowed to limited.
	if ok, wait = b.take(later, 1, true); ok || wait != 250*time.Millisecond {
		t.Fatalf("extra: ok %v, wait %v", ok, wait)
	}
	if st := b.state(later); st.allowed != 3 || st.limited != 3 {
		t.Fatalf("after a refused extra: %+v", st)
	}
	// A clock going backwards neither refills nor breaks the bucket.
	if ok, _ = b.take(later.Add(-time.Hour), 1, false); ok {
		t.Fatal("a clock going backwards refilled the bucket")
	}
	// A lower burst cuts the tokens; a higher one does not add any.
	b.reconfigure(later.Add(time.Minute), RateLimit{PerSecond: 1, Burst: 1})
	if st := b.state(later.Add(time.Minute)); st.tokens != 1 {
		t.Fatalf("tokens after lowering the burst: %v", st.tokens)
	}
	b.reconfigure(later.Add(time.Minute), RateLimit{PerSecond: 1, Burst: 50})
	if st := b.state(later.Add(time.Minute)); st.tokens != 1 {
		t.Fatalf("tokens after raising the burst: %v", st.tokens)
	}
}

// limitFixture has a noisy key limited to 2 requests a second with a burst
// of 3, a quiet key without a limit and an admin key under the default of
// 1 a second, on a clock the test moves.
func limitFixture(t *testing.T, mutate func(*Config)) (*fixture, *clock, *metrics.Registry) {
	clk := &clock{t: time.Unix(2e9, 0)}
	var reg *metrics.Registry
	f := newFixture(t, func(_ *ledger.Options, c *Config) {
		c.APIKeys = []string{apiKey}
		c.RateLimit = RateLimit{PerSecond: 1}
		c.Clock = clk.Now
		c.Keys = []KeySpec{
			{ID: "noisy", Secret: noisyKey, Permissions: AllPermissions, RateLimit: &RateLimit{PerSecond: 2, Burst: 3}},
			{ID: "quiet", Secret: quietKey, Permissions: AllPermissions, RateLimit: &RateLimit{}},
			{ID: "admin", Secret: adminKey, Permissions: []Permission{PermAdmin}},
		}
		reg = c.Metrics
		if mutate != nil {
			mutate(c)
		}
	})
	for _, a := range []string{`{"id":"bank","currency":"USD","normal_balance":"debit"}`, `{"id":"merchant","currency":"USD","normal_balance":"credit"}`} {
		f.must(201, "POST", "/v1/accounts", a, bearer(quietKey)...)
	}
	return f, clk, reg
}

// posted reads the bank's posted balance with the unlimited quiet key.
func posted(f *fixture) int64 {
	f.t.Helper()
	return num(f.must(200, "GET", "/v1/accounts/bank", "", bearer(quietKey)...)["balance"].(map[string]any)["posted"])
}

func scrape(t *testing.T, reg *metrics.Registry) string {
	t.Helper()
	var b strings.Builder
	if err := reg.Write(&b); err != nil {
		t.Fatal(err)
	}
	return b.String()
}

func TestVerySlowRateWaitDoesNotOverflow(t *testing.T) {
	t0 := time.Unix(1e9, 0)
	b := &bucket{limit: RateLimit{PerSecond: 1e-12, Burst: 1}, tokens: 1, last: t0}
	if ok, _ := b.take(t0, 1, false); !ok {
		t.Fatal("full bucket refused")
	}
	ok, wait := b.take(t0, 1, false)
	if ok || wait != time.Duration(math.MaxInt64) {
		t.Fatalf("empty bucket at 1e-12 a second: ok %v, wait %v, want the longest Duration", ok, wait)
	}

	f, _, _ := limitFixture(t, func(c *Config) {
		c.Keys[0].RateLimit = &RateLimit{PerSecond: 1e-12, Burst: 1}
	})
	noisy := bearer(noisyKey)
	f.must(200, "GET", "/v1/accounts/bank", "", noisy...)
	r := f.call("GET", "/v1/accounts/bank", "", noisy...)
	if r.status != http.StatusTooManyRequests || r.code() != "rate_limited" || r.header.Get("Retry-After") != "9223372037" {
		t.Fatalf("second request: %d %s, Retry-After %q, want 429 and 9223372037", r.status, r.body, r.header.Get("Retry-After"))
	}
}

func TestRateLimitedRequests(t *testing.T) {
	f, clk, reg := limitFixture(t, nil)
	noisy := bearer(noisyKey)
	for range 3 {
		f.must(201, "POST", "/v1/transfers", transfer, noisy...)
	}
	r := f.call("POST", "/v1/transfers", transfer, noisy...)
	if r.status != http.StatusTooManyRequests || r.code() != "rate_limited" || r.header.Get("Retry-After") != "1" {
		t.Fatalf("4th request: %d %s, Retry-After %q", r.status, r.body, r.header.Get("Retry-After"))
	}
	if msg := string(r.body); !strings.Contains(msg, "API key noisy is limited to 2 requests a second with a burst of 3") {
		t.Fatalf("message: %s", msg)
	}
	// Reads, other routes and requests refused for other reasons all take
	// tokens: the limit is on the key, not the route.
	if r = f.call("GET", "/v1/accounts/bank", "", noisy...); r.status != 429 {
		t.Fatalf("a read by a key out of tokens: %d", r.status)
	}
	// The refused requests reached nothing.
	if got := posted(f); got != 3 {
		t.Fatalf("bank posted %d, want 3", got)
	}
	// Half a second refills one token.
	clk.Advance(500 * time.Millisecond)
	f.must(201, "POST", "/v1/transfers", transfer, noisy...)
	if r = f.call("POST", "/v1/transfers", transfer, noisy...); r.status != 429 {
		t.Fatalf("after one refill: %d", r.status)
	}
	// The other keys are untouched; the unlimited one is never refused.
	for range 50 {
		f.must(201, "POST", "/v1/transfers", transfer, bearer(quietKey)...)
	}
	// An env key runs under the default: 1 a second, burst 1.
	f.must(200, "GET", "/v1/accounts/bank", "")
	if r = f.call("GET", "/v1/accounts/bank", ""); r.status != 429 || !strings.Contains(string(r.body), "API key env-1 is limited to 1 requests a second with a burst of 1") {
		t.Fatalf("env key: %d %s", r.status, r.body)
	}
	// /v1/admin from loopback with a key is limited by that key too.
	f.must(200, "GET", "/v1/admin/invariants", "", bearer(adminKey)...)
	if r = f.call("GET", "/v1/admin/invariants", "", bearer(adminKey)...); r.status != 429 {
		t.Fatalf("admin key: %d", r.status)
	}
	// Unauthenticated requests are refused before the limiter and create
	// no bucket.
	for i := range 20 {
		if r = f.call("GET", "/v1/accounts/bank", "", bearer(fmt.Sprintf("unknown-key-%016d", i))...); r.status != 401 {
			t.Fatalf("unknown key: %d", r.status)
		}
	}
	if f.api.rl.len() != 3 {
		t.Fatalf("buckets %d, want 3 (noisy, admin, env-1)", f.api.rl.len())
	}
	out := scrape(t, reg)
	for _, want := range []string{
		"ledgerd_rate_limit_buckets 3\n",
		`ledgerd_rate_limit_requests_total{key="noisy",result="allowed"} 4` + "\n",
		`ledgerd_rate_limit_requests_total{key="noisy",result="limited"} 3` + "\n",
		`ledgerd_rate_limit_requests_total{key="env-1",result="limited"} 1` + "\n",
		`ledgerd_rate_limit_tokens{key="noisy"} 0` + "\n",
		`ledgerd_http_requests_total{route="/v1/transfers",code="429"} 2`,
	} {
		if !strings.Contains(out, want) {
			t.Errorf("metrics lack %q:\n%s", want, out)
		}
	}
	if strings.Contains(out, `key="quiet"`) {
		t.Error("an unlimited key has a bucket")
	}
	// Retry-After rounds the wait up to whole seconds.
	f2, clk2, _ := limitFixture(t, func(c *Config) {
		c.Keys[0].RateLimit = &RateLimit{PerSecond: 0.25, Burst: 1}
	})
	f2.must(200, "GET", "/v1/accounts/bank", "", noisy...)
	clk2.Advance(time.Second)
	if r = f2.call("GET", "/v1/accounts/bank", "", noisy...); r.header.Get("Retry-After") != "3" {
		t.Fatalf("Retry-After %q, want 3", r.header.Get("Retry-After"))
	}
}

func TestBatchCostsOneTokenPerTransfer(t *testing.T) {
	f, clk, reg := limitFixture(t, func(c *Config) {
		c.Keys[0].RateLimit = &RateLimit{PerSecond: 1, Burst: 5}
	})
	noisy := bearer(noisyKey)
	batch := func(n int) string {
		return `{"transfers":[` + strings.TrimSuffix(strings.Repeat(transfer+",", n), ",") + `]}`
	}
	f.must(201, "POST", "/v1/transfers/batch", batch(3), noisy...)
	// Two tokens are left: a batch of 3 is refused whole, a batch of 2 passes.
	r := f.call("POST", "/v1/transfers/batch", batch(3), noisy...)
	if r.status != 429 || r.header.Get("Retry-After") != "1" {
		t.Fatalf("batch over the tokens left: %d %s", r.status, r.body)
	}
	if got := posted(f); got != 3 {
		t.Fatalf("posted %d after a refused batch, want 3", got)
	}
	// The refused batch took its door token; one is left.
	f.must(201, "POST", "/v1/transfers/batch", batch(1), noisy...)
	if r = f.call("GET", "/v1/accounts/bank", "", noisy...); r.status != 429 {
		t.Fatalf("bucket should be empty: %d", r.status)
	}
	// A batch larger than the burst costs the burst, so it can pass.
	clk.Advance(time.Minute)
	f.must(201, "POST", "/v1/transfers/batch", batch(20), noisy...)
	if r = f.call("GET", "/v1/accounts/bank", "", noisy...); r.status != 429 {
		t.Fatalf("a batch of 20 should empty a bucket of 5: %d", r.status)
	}
	out := scrape(t, reg)
	for _, want := range []string{
		`ledgerd_rate_limit_requests_total{key="noisy",result="allowed"} 3` + "\n",
		`ledgerd_rate_limit_requests_total{key="noisy",result="limited"} 3` + "\n",
	} {
		if !strings.Contains(out, want) {
			t.Errorf("metrics lack %q", want)
		}
	}
}

func TestKeyFileRateLimits(t *testing.T) {
	keys, err := ParseKeyFile(strings.NewReader(`{"keys":[
		{"id":"a","secret":"aaaaaaaaaaaaaaaa","permissions":["read"],"rate_limit":{"per_second":50,"burst":200}},
		{"id":"b","secret":"bbbbbbbbbbbbbbbb","permissions":["read"],"rate_limit":{"per_second":0}},
		{"id":"c","secret":"cccccccccccccccc","permissions":["read"]}]}`))
	if err != nil {
		t.Fatal(err)
	}
	if *keys[0].RateLimit != (RateLimit{PerSecond: 50, Burst: 200}) || !keys[1].RateLimit.Unlimited() || keys[2].RateLimit != nil {
		t.Fatalf("rate limits: %+v %+v %+v", keys[0].RateLimit, keys[1].RateLimit, keys[2].RateLimit)
	}
	def := RateLimit{PerSecond: 10}
	if got := effectiveLimit(keys[0], def); got != (RateLimit{PerSecond: 50, Burst: 200}) {
		t.Errorf("own limit: %+v", got)
	}
	if got := effectiveLimit(keys[1], def); !got.Unlimited() {
		t.Errorf("exempt key: %+v", got)
	}
	if got := effectiveLimit(keys[2], def); got != (RateLimit{PerSecond: 10, Burst: 10}) {
		t.Errorf("default: %+v", got)
	}
	for file, want := range map[string]string{
		`{"keys":[{"id":"a","secret":"aaaaaaaaaaaaaaaa","permissions":["read"],"rate_limit":{"per_second":-2}}]}`:           "key a: rate_limit: per_second must be",
		`{"keys":[{"id":"a","secret":"aaaaaaaaaaaaaaaa","permissions":["read"],"rate_limit":{"per_second":1,"burst":-1}}]}`: "key a: rate_limit: burst must be",
		`{"keys":[{"id":"a","secret":"aaaaaaaaaaaaaaaa","permissions":["read"],"rate_limit":{"burst":9}}]}`:                 "key a: rate_limit: burst needs",
		`{"keys":[{"id":"a","secret":"aaaaaaaaaaaaaaaa","permissions":["read"],"rate_limit":{"per_secnd":9}}]}`:             `unknown field "per_secnd"`,
	} {
		if _, err := ParseKeyFile(strings.NewReader(file)); err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("%s: err %v, want %q", file, err, want)
		}
	}
	if _, err := New(Config{Ledger: newFixture(t, nil).l, APIKeys: []string{apiKey}, RateLimit: RateLimit{PerSecond: -1}}); err == nil ||
		!strings.Contains(err.Error(), "the default rate limit") {
		t.Fatalf("bad default: %v", err)
	}
}

// A reload hands each bucket to the key with the same ID, without
// refilling it, and drops the buckets of keys that are gone.
func TestReloadKeepsBuckets(t *testing.T) {
	src := &keySource{}
	f, clk, reg := limitFixture(t, func(c *Config) { c.LoadKeys = src.load })
	noisy := bearer(noisyKey)
	for range 3 {
		f.must(200, "GET", "/v1/accounts/bank", "", noisy...)
	}
	specs := func(noisyLimit *RateLimit, withAdmin bool) []KeySpec {
		ks := []KeySpec{
			{ID: "noisy", Secret: noisyKey, Permissions: AllPermissions, RateLimit: noisyLimit},
			{ID: "quiet", Secret: quietKey, Permissions: AllPermissions, RateLimit: &RateLimit{}},
		}
		if withAdmin {
			ks = append(ks, KeySpec{ID: "admin", Secret: adminKey, Permissions: []Permission{PermAdmin}})
		}
		return ks
	}
	// An unchanged file: the noisy key's bucket stays empty.
	src.set(specs(&RateLimit{PerSecond: 2, Burst: 3}, true), nil)
	rep, err := f.api.ReloadKeys(ReloadByAPI, "test")
	if err != nil || len(rep.Changed) != 0 {
		t.Fatalf("reload: %+v %v", rep, err)
	}
	if r := f.call("GET", "/v1/accounts/bank", "", noisy...); r.status != 429 {
		t.Fatalf("a reload refilled the bucket: %d", r.status)
	}
	// A new limit is a change; the bucket keeps its (zero) tokens and
	// refills at the new rate.
	before := *f.api.keys.Load().byID("noisy")
	src.set(specs(&RateLimit{PerSecond: 10, Burst: 20}, true), nil)
	if rep, err = f.api.ReloadKeys(ReloadByAPI, "test"); err != nil || len(rep.Changed) != 1 || rep.Changed[0] != "noisy" {
		t.Fatalf("reload: %+v %v", rep, err)
	}
	clk.Advance(time.Second)
	for i := range 10 {
		if r := f.call("GET", "/v1/accounts/bank", "", noisy...); r.status != 200 {
			t.Fatalf("request %d at the new rate: %d", i, r.status)
		}
	}
	if r := f.call("GET", "/v1/accounts/bank", "", noisy...); r.status != 429 {
		t.Fatalf("11th request after one second at 10/s: %d", r.status)
	}
	// A rate limit change alone leaves the key's entry streams open.
	if !f.api.keys.Load().holds(&before) {
		t.Fatal("a rate limit change would end the key's entry streams")
	}
	// Removing the admin key and exempting the noisy one drops both buckets
	// and their metrics; the env key's stays.
	src.set(specs(&RateLimit{}, false), nil)
	if _, err = f.api.ReloadKeys(ReloadByAPI, "test"); err != nil {
		t.Fatal(err)
	}
	if n := f.api.rl.len(); n != 1 {
		t.Fatalf("buckets after the reload: %d, want 1", n)
	}
	for range 20 {
		f.must(200, "GET", "/v1/accounts/bank", "", noisy...)
	}
	out := scrape(t, reg)
	if strings.Contains(out, `key="noisy"`) || strings.Contains(out, `key="admin"`) || !strings.Contains(out, `ledgerd_rate_limit_tokens{key="env-1"} 1`) {
		t.Fatalf("metrics after the reload:\n%s", out)
	}
	// Limited again: a fresh, full bucket.
	src.set(specs(&RateLimit{PerSecond: 1, Burst: 2}, false), nil)
	if _, err = f.api.ReloadKeys(ReloadByAPI, "test"); err != nil {
		t.Fatal(err)
	}
	f.must(200, "GET", "/v1/accounts/bank", "", noisy...)
	f.must(200, "GET", "/v1/accounts/bank", "", noisy...)
	if r := f.call("GET", "/v1/accounts/bank", "", noisy...); r.status != 429 {
		t.Fatalf("new bucket: %d", r.status)
	}
}

// The bucket map never holds more than one bucket per limited key in the
// current set, whatever clients send and however often keys change.
func TestBucketMapIsBounded(t *testing.T) {
	src := &keySource{}
	f, _, _ := limitFixture(t, func(c *Config) { c.LoadKeys = src.load })
	for gen := range 20 {
		var specs []KeySpec
		for i := range 50 {
			specs = append(specs, KeySpec{ID: fmt.Sprintf("k%d-%d", gen, i), Secret: fmt.Sprintf("secret-%04d-%012d", gen, i),
				Permissions: []Permission{PermRead}, RateLimit: &RateLimit{PerSecond: 100}})
		}
		src.set(specs, nil)
		if _, err := f.api.ReloadKeys(ReloadByAPI, "test"); err != nil {
			t.Fatal(err)
		}
		for i := 0; i < 50; i += 7 {
			f.must(200, "GET", "/v1/accounts/bank", "", bearer(specs[i].Secret)...)
		}
		for i := range 10 {
			f.call("GET", "/v1/accounts/bank", "", bearer(fmt.Sprintf("forged-%04d-%012d", gen, i))...)
		}
		if n := f.api.rl.len(); n != 51 { // 50 file keys and env-1
			t.Fatalf("generation %d: %d buckets, want 51", gen, n)
		}
	}
}

// One key flooding the server from many connections is held to its rate,
// and a second key making steady writes alongside it is never refused.
func TestRateLimitFairnessUnderAFloodingKey(t *testing.T) {
	const rate, burst = 200, 50
	f := newFixture(t, func(_ *ledger.Options, c *Config) {
		c.APIKeys = nil
		c.Keys = []KeySpec{
			{ID: "noisy", Secret: noisyKey, Permissions: AllPermissions, RateLimit: &RateLimit{PerSecond: rate, Burst: burst}},
			{ID: "quiet", Secret: quietKey, Permissions: AllPermissions, RateLimit: &RateLimit{PerSecond: rate, Burst: burst}},
		}
	})
	quietRead := func() int64 {
		r := f.call("GET", "/v1/accounts/bank", "", bearer(quietKey)...)
		if r.status != 200 {
			t.Fatalf("balance: %d %s", r.status, r.body)
		}
		return num(r.json(t)["balance"].(map[string]any)["posted"])
	}
	for _, a := range []string{`{"id":"bank","currency":"USD","normal_balance":"debit"}`, `{"id":"merchant","currency":"USD","normal_balance":"credit"}`} {
		f.must(201, "POST", "/v1/accounts", a, bearer(quietKey)...)
	}
	client := &http.Client{Transport: &http.Transport{MaxIdleConnsPerHost: 64}}
	post := func(secret string) (int, string) {
		req, _ := http.NewRequest("POST", f.srv.URL+"/v1/transfers", strings.NewReader(transfer))
		req.Header.Set("Authorization", "Bearer "+secret)
		req.Header.Set("Content-Type", "application/json")
		res, err := client.Do(req)
		if err != nil {
			t.Error(err)
			return 0, ""
		}
		defer res.Body.Close()
		var b [512]byte
		for {
			if _, err := res.Body.Read(b[:]); err != nil {
				break
			}
		}
		return res.StatusCode, res.Header.Get("Retry-After")
	}
	start := time.Now()
	stop := make(chan struct{})
	var noisyOK, noisyLimited, quietOK atomic.Int64
	var wg sync.WaitGroup
	for range 16 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-stop:
					return
				default:
				}
				switch code, retry := post(noisyKey); code {
				case 201:
					noisyOK.Add(1)
				case 429:
					if retry != "1" {
						t.Errorf("Retry-After %q", retry)
					}
					noisyLimited.Add(1)
				default:
					t.Errorf("noisy: status %d", code)
				}
			}
		}()
	}
	// The quiet key writes at a quarter of its rate the whole time.
	var quietLatency time.Duration
	for range 100 {
		t0 := time.Now()
		if code, _ := post(quietKey); code != 201 {
			t.Fatalf("the quiet key was refused under the flood: %d", code)
		}
		quietLatency = max(quietLatency, time.Since(t0))
		quietOK.Add(1)
		time.Sleep(20 * time.Millisecond)
	}
	close(stop)
	wg.Wait()
	elapsed := time.Since(start)
	allowed := float64(burst) + rate*elapsed.Seconds()
	t.Logf("%.2fs: noisy %d admitted (at most %.0f), %d limited; quiet %d admitted, slowest %v",
		elapsed.Seconds(), noisyOK.Load(), allowed, noisyLimited.Load(), quietOK.Load(), quietLatency)
	if float64(noisyOK.Load()) > allowed+1 {
		t.Fatalf("noisy key admitted %d, more than burst + rate x time = %.0f", noisyOK.Load(), allowed)
	}
	if noisyLimited.Load() == 0 {
		t.Fatal("the flood was never limited")
	}
	if got := quietRead(); got != noisyOK.Load()+quietOK.Load() {
		t.Fatalf("posted %d, want %d admitted transfers", got, noisyOK.Load()+quietOK.Load())
	}
}

// A key flooding the server with batches is held to its rate counted in
// transfers, not requests, while three other keys write steadily beside it
// and are never refused: each of their transfers lands, and the flood's
// admitted transfers stay within burst + rate x time. A flood that ignores
// Retry-After mostly starves itself: every batch admitted at the door
// takes a token even when it is then refused for want of the rest, so the
// bucket seldom holds a whole batch.
func TestRateLimitFairnessUnderABatchFlood(t *testing.T) {
	const rate, burst, batchSize, quiet = 400, 100, 20, 3
	limit := &RateLimit{PerSecond: rate, Burst: burst}
	f := newFixture(t, func(_ *ledger.Options, c *Config) {
		c.APIKeys = nil
		c.Keys = []KeySpec{{ID: "noisy", Secret: noisyKey, Permissions: AllPermissions, RateLimit: limit}}
		for i := range quiet {
			c.Keys = append(c.Keys, KeySpec{ID: fmt.Sprint("quiet", i), Secret: fmt.Sprintf("quiet-%d-key-0123456789", i),
				Permissions: AllPermissions, RateLimit: limit})
		}
	})
	admin := bearer(noisyKey)
	for _, a := range []string{"bank", "q0", "q1", "q2"} {
		f.must(201, "POST", "/v1/accounts", `{"id":"`+a+`","currency":"USD","normal_balance":"debit"}`, admin...)
	}
	f.must(201, "POST", "/v1/accounts", `{"id":"merchant","currency":"USD","normal_balance":"credit"}`, admin...)
	batch := `{"transfers":[` + strings.TrimSuffix(strings.Repeat(transfer+",", batchSize), ",") + `]}`
	client := &http.Client{Transport: &http.Transport{MaxIdleConnsPerHost: 64}}
	post := func(path, body, secret string) int {
		req, _ := http.NewRequest("POST", f.srv.URL+path, strings.NewReader(body))
		req.Header.Set("Authorization", "Bearer "+secret)
		req.Header.Set("Content-Type", "application/json")
		res, err := client.Do(req)
		if err != nil {
			t.Error(err)
			return 0
		}
		io.Copy(io.Discard, res.Body)
		res.Body.Close()
		return res.StatusCode
	}
	start := time.Now()
	stop := make(chan struct{})
	var batchesOK, batchesLimited atomic.Int64
	var flood sync.WaitGroup
	for range 12 {
		flood.Add(1)
		go func() {
			defer flood.Done()
			for {
				select {
				case <-stop:
					return
				default:
				}
				switch code := post("/v1/transfers/batch", batch, noisyKey); code {
				case 201:
					batchesOK.Add(1)
				case 429:
					batchesLimited.Add(1)
				default:
					t.Errorf("noisy batch: status %d", code)
				}
			}
		}()
	}
	// Each quiet key writes 60 transfers at about a tenth of its rate.
	const each = 60
	var steady sync.WaitGroup
	for i := range quiet {
		steady.Add(1)
		go func() {
			defer steady.Done()
			body := strings.Replace(transfer, `"bank"`, fmt.Sprintf(`"q%d"`, i), 1)
			for range each {
				if code := post("/v1/transfers", body, fmt.Sprintf("quiet-%d-key-0123456789", i)); code != 201 {
					t.Errorf("quiet key %d refused under the flood: %d", i, code)
					return
				}
				time.Sleep(25 * time.Millisecond)
			}
		}()
	}
	steady.Wait()
	close(stop)
	flood.Wait()
	elapsed := time.Since(start)
	allowed := float64(burst) + rate*elapsed.Seconds()
	noisy := batchesOK.Load() * batchSize
	t.Logf("%.2fs: noisy %d transfers in %d batches admitted (at most %.0f), %d batches limited; %d quiet keys %d transfers each",
		elapsed.Seconds(), noisy, batchesOK.Load(), allowed, batchesLimited.Load(), quiet, each)
	if float64(noisy) > allowed+batchSize {
		t.Fatalf("noisy key admitted %d transfers, more than burst + rate x time = %.0f", noisy, allowed)
	}
	if batchesLimited.Load() == 0 {
		t.Fatal("the flood was never limited")
	}
	balance := func(id string) int64 {
		return num(f.must(200, "GET", "/v1/accounts/"+id, "", bearer("quiet-0-key-0123456789")...)["balance"].(map[string]any)["posted"])
	}
	if got := balance("bank"); got != noisy {
		t.Fatalf("bank posted %d, want the %d admitted transfers", got, noisy)
	}
	for i := range quiet {
		if got := balance(fmt.Sprint("q", i)); got != each {
			t.Fatalf("quiet key %d: %d transfers posted, want %d", i, got, each)
		}
	}
}

func BenchmarkRateLimitTake(b *testing.B) {
	bk := &bucket{limit: RateLimit{PerSecond: MaxRatePerSecond, Burst: MaxRateBurst}, tokens: MaxRateBurst, last: time.Now()}
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			bk.take(time.Now(), 1, false)
		}
	})
}
