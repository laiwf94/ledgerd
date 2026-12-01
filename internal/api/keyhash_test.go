package api

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/laiwf94/ledgerd/internal/ledger"
)

// Hashed key storage and key expiry.

func TestHashSecret(t *testing.T) {
	sum := sha256.Sum256([]byte(apiKey))
	if got := HashSecret(apiKey); got != hex.EncodeToString(sum[:]) || len(got) != 64 {
		t.Fatalf("HashSecret = %s", got)
	}
}

func TestParseKeyFileHashedAndExpiring(t *testing.T) {
	file := fmt.Sprintf(`{"keys":[
		{"id":"hashed","secret_sha256":%q,"permissions":["read"]},
		{"id":"upper","secret_sha256":%q,"permissions":["read"],"expires_at":"2027-06-30T12:00:00+02:00"}]}`,
		HashSecret(readKey), strings.ToUpper(HashSecret(writeKey)))
	keys, err := ParseKeyFile(strings.NewReader(file))
	if err != nil {
		t.Fatal(err)
	}
	if keys[0].Secret != "" || keys[0].ExpiresAt != nil {
		t.Fatalf("parsed %+v", keys[0])
	}
	if want := time.Date(2027, 6, 30, 10, 0, 0, 0, time.UTC); keys[1].ExpiresAt == nil || !keys[1].ExpiresAt.Equal(want) {
		t.Fatalf("expires_at %v, want %v", keys[1].ExpiresAt, want)
	}

	h := HashSecret(readKey)
	cases := map[string]string{
		"both secret and secret_sha256": fmt.Sprintf(`{"id":"a","secret":%q,"secret_sha256":%q,"permissions":["read"]}`, readKey, h),
		"has no secret":                 `{"id":"a","permissions":["read"]}`,
		"64 hex digits":                 `{"id":"a","secret_sha256":"abc","permissions":["read"]}`,
		"must be 64 hex":                fmt.Sprintf(`{"id":"a","secret_sha256":%q,"permissions":["read"]}`, "zz"+h[2:]),
		"cannot parse":                  fmt.Sprintf(`{"id":"a","secret_sha256":%q,"permissions":["read"],"expires_at":"next year"}`, h),
		"expires_at must be a time":     fmt.Sprintf(`{"id":"a","secret_sha256":%q,"permissions":["read"],"expires_at":"0001-01-01T00:00:00Z"}`, h),
		// The same secret given plainly and hashed is still the same secret.
		"same secret": fmt.Sprintf(`{"id":"a","secret_sha256":%q,"permissions":["read"]},{"id":"b","secret":%q,"permissions":["read"]}`, h, readKey),
		// Upper-case digits name the same digest.
		"same secret ": fmt.Sprintf(`{"id":"a","secret_sha256":%q,"permissions":["read"]},{"id":"b","secret_sha256":%q,"permissions":["read"]}`, h, strings.ToUpper(h)),
	}
	for want, k := range cases {
		if _, err := ParseKeyFile(strings.NewReader(`{"keys":[` + k + `]}`)); err == nil || !strings.Contains(err.Error(), strings.TrimSpace(want)) {
			t.Errorf("want %q, got %v", want, err)
		}
	}
	// The admin token may not be a hashed key's secret either.
	if err := CheckKeys(keys, readKey); err == nil || !strings.Contains(err.Error(), "differ") {
		t.Errorf("admin token equal to a hashed key: %v", err)
	}
}

func TestEnvKeysHashed(t *testing.T) {
	env := EnvKeys([]string{apiKey, HashedKeyPrefix + HashSecret(otherKey)})
	if env[0].Secret != apiKey || env[1].Secret != "" || env[1].SecretSHA256 != HashSecret(otherKey) {
		t.Fatalf("env keys %+v", env)
	}
	if err := CheckSecrets([]string{HashedKeyPrefix + "nothex"}, nil, ""); err == nil || !strings.Contains(err.Error(), "env-1") {
		t.Fatalf("a bad hashed env key: %v", err)
	}
	if err := CheckSecrets([]string{apiKey, HashedKeyPrefix + HashSecret(apiKey)}, nil, ""); err == nil {
		t.Fatal("a plain and a hashed env key with the same secret were accepted")
	}
}

// TestHashedKeysAuthenticate serves a ledger from keys the server only knows
// by digest: the secrets work, the digests themselves are not tokens, and
// the idempotency scope is the same as for the plain key.
func TestHashedKeysAuthenticate(t *testing.T) {
	f := newFixture(t, func(_ *ledger.Options, c *Config) {
		c.APIKeys = []string{HashedKeyPrefix + HashSecret(apiKey)}
		c.Keys = []KeySpec{
			{ID: "writer", SecretSHA256: HashSecret(writeKey), Permissions: []Permission{PermWrite}},
			{ID: "reader", SecretSHA256: strings.ToUpper(HashSecret(readKey)), Permissions: []Permission{PermRead}},
		}
	})
	f.must(201, "POST", "/v1/accounts", `{"id":"a","currency":"USD","normal_balance":"debit"}`, bearer(writeKey)...)
	f.must(200, "GET", "/v1/accounts/a", "", bearer(readKey)...)
	f.must(200, "GET", "/v1/accounts/a", "", bearer(apiKey)...)
	if r := f.call("POST", "/v1/accounts", `{"id":"b","currency":"USD","normal_balance":"debit"}`, bearer(readKey)...); r.status != 403 {
		t.Fatalf("a hashed read key wrote: %d %s", r.status, r.body)
	}
	for _, tok := range []string{HashSecret(writeKey), HashedKeyPrefix + HashSecret(apiKey), otherKey} {
		if r := f.call("GET", "/v1/accounts/a", "", bearer(tok)...); r.status != 401 || r.code() != "unauthenticated" {
			t.Fatalf("token %q: %d %s", tok, r.status, r.body)
		}
	}
	plain := newKeyset([]KeySpec{{ID: "w", Secret: writeKey, Permissions: []Permission{PermWrite}}}, 1, RateLimit{})
	hashed := newKeyset([]KeySpec{{ID: "w", SecretSHA256: HashSecret(writeKey), Permissions: []Permission{PermWrite}}}, 1, RateLimit{})
	if p, q := plain.lookup(writeKey), hashed.lookup(writeKey); p == nil || q == nil || p.scope != q.scope || !p.same(q) {
		t.Fatal("hashing a key in the file changed its identity or idempotency scope")
	}
}

func TestCursorKeyFromHashedKeys(t *testing.T) {
	plain := newCursorCodec("", secretsOf([]KeySpec{{Secret: apiKey}}))
	again := newCursorCodec("", secretsOf(EnvKeys([]string{apiKey})))
	if string(plain.key) != string(again.key) {
		t.Fatal("the cursor key of plain keys changed")
	}
	h := newCursorCodec("", secretsOf([]KeySpec{{SecretSHA256: HashSecret(apiKey)}}))
	hu := newCursorCodec("", secretsOf([]KeySpec{{SecretSHA256: strings.ToUpper(HashSecret(apiKey))}}))
	if string(h.key) != string(hu.key) || string(h.key) == string(plain.key) {
		t.Fatal("the cursor key of a hashed key depends on the case of its digits, or equals the plain key's")
	}
}

// TestKeyExpiry runs a key up to and past its expiry on a fake clock: it
// works until the instant before, is refused with 401 key_expired from the
// instant itself on every route, the refusal names the key in the log, and
// a reload that extends the expiry brings it back.
func TestKeyExpiry(t *testing.T) {
	clk := &clock{t: time.Date(2030, 3, 1, 9, 0, 0, 0, time.UTC)}
	expires := clk.t.Add(time.Hour)
	reader := KeySpec{ID: "reader", SecretSHA256: HashSecret(readKey), Permissions: []Permission{PermRead}, ExpiresAt: &expires}
	admin := KeySpec{ID: "admin", Secret: adminKey, Permissions: AllPermissions, ExpiresAt: &expires}
	src := &keySource{keys: []KeySpec{reader, admin}}
	logs := &lockedBuffer{}
	f := newFixture(t, func(o *ledger.Options, c *Config) {
		c.Logger = slog.New(slog.NewJSONHandler(logs, nil))
		o.Logger = c.Logger
		c.Clock = clk.Now
		c.Keys = src.keys
		c.LoadKeys = src.load
	})
	f.must(201, "POST", "/v1/accounts", `{"id":"a","currency":"USD","normal_balance":"debit"}`)
	f.must(200, "GET", "/v1/accounts/a", "", bearer(readKey)...)
	m := string(f.call("GET", "/metrics", "").body)
	unix := fmt.Sprint(expires.Unix()) // 2030-03-01T10:00:00Z
	for _, want := range []string{`ledgerd_api_key_expiry_timestamp_seconds{key="reader"} ` + unix,
		`ledgerd_api_key_expiry_timestamp_seconds{key="admin"} ` + unix} {
		if !strings.Contains(m, want) {
			t.Errorf("metrics lack %s:\n%s", want, m)
		}
	}
	if strings.Contains(m, `expiry_timestamp_seconds{key="env-1"}`) {
		t.Error("a key without an expiry has an expiry metric")
	}
	if strings.Contains(logs.String(), "already expired") {
		t.Error("warned about expired keys while none was")
	}
	clk.Advance(time.Hour - time.Nanosecond)
	f.must(200, "GET", "/v1/accounts/a", "", bearer(readKey)...)
	f.must(200, "GET", "/v1/admin/invariants", "", bearer(adminKey)...)
	clk.Advance(time.Nanosecond)

	for _, rc := range routeCalls {
		method, _, _ := strings.Cut(rc.pattern, " ")
		r := f.call(method, rc.path, rc.body, bearer(readKey)...)
		if r.status != 401 || r.code() != "key_expired" {
			t.Errorf("%s with an expired key: %d %s", rc.pattern, r.status, r.body)
		}
		if !strings.Contains(string(r.body), "API key reader expired at 2030-03-01T10:00:00Z") {
			t.Errorf("%s: %s", rc.pattern, r.body)
		}
	}
	r := f.call("GET", "/v1/admin/invariants", "", bearer(adminKey)...)
	if r.status != 401 || r.code() != "key_expired" {
		t.Fatalf("admin endpoint with an expired key: %d %s", r.status, r.body)
	}
	if r := f.call("GET", "/v1/accounts/a", "", bearer(readKey)...); r.header.Get("WWW-Authenticate") == "" {
		t.Error("no WWW-Authenticate on key_expired")
	}
	waitLog(t, logs, `"key":"reader","status":401`)
	f.must(200, "GET", "/v1/accounts/a", "") // keys without an expiry are untouched

	// An expired key does not make a reload fail; the reload lists it.
	later := expires.Add(24 * time.Hour)
	extended := reader
	extended.ExpiresAt = &later
	src.set([]KeySpec{extended, admin}, nil)
	rep, err := f.api.ReloadKeys(ReloadByAPI, "test")
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(rep.Changed, []string{"reader"}) || !slices.Equal(rep.Expired, []string{"admin"}) {
		t.Fatalf("reload %+v", rep)
	}
	waitLog(t, logs, `"expired":["admin"]`)
	f.must(200, "GET", "/v1/accounts/a", "", bearer(readKey)...)
	clk.Advance(24 * time.Hour)
	if r := f.call("GET", "/v1/accounts/a", "", bearer(readKey)...); r.code() != "key_expired" {
		t.Fatalf("after the extended expiry: %d %s", r.status, r.body)
	}
}

// TestStartWarnsOfExpiredKeys starts a server whose key file holds a key
// already past its expiry: it starts, refuses that key and says so.
func TestStartWarnsOfExpiredKeys(t *testing.T) {
	past := time.Date(2020, 1, 1, 0, 0, 0, 0, time.UTC)
	f := newFixture(t, func(_ *ledger.Options, c *Config) {
		c.Keys = []KeySpec{{ID: "old", Secret: readKey, Permissions: []Permission{PermRead}, ExpiresAt: &past}}
	})
	if !strings.Contains(f.logs.String(), `"msg":"api keys already expired are refused; remove them from the key file","keys":["old"]`) {
		t.Fatalf("no warning: %s", f.logs)
	}
	if r := f.call("GET", "/v1/accounts", "", bearer(readKey)...); r.code() != "key_expired" {
		t.Fatalf("%d %s", r.status, r.body)
	}
}

// TestExpiryEndsStreams opens an entry stream with a key that expires
// shortly: the stream ends at the expiry without waiting for a reload or an
// entry, and reconnecting is refused.
func TestExpiryEndsStreams(t *testing.T) {
	expires := time.Now().Add(400 * time.Millisecond)
	logs := &lockedBuffer{}
	f := newFixture(t, func(o *ledger.Options, c *Config) {
		c.Logger = slog.New(slog.NewJSONHandler(logs, nil))
		o.Logger = c.Logger
		c.Keys = []KeySpec{{ID: "reader", SecretSHA256: HashSecret(readKey), Permissions: []Permission{PermRead}, ExpiresAt: &expires}}
		c.StreamHeartbeat = time.Hour
	})
	f.must(201, "POST", "/v1/accounts", `{"id":"a","currency":"USD","normal_balance":"debit"}`)
	f.must(201, "POST", "/v1/accounts", `{"id":"b","currency":"USD","normal_balance":"credit"}`)
	st, status, body := openStreamWith(t, f.srv.URL, "", "", readKey)
	if st == nil {
		t.Fatalf("stream: %d %s", status, body)
	}
	env := f.openStream("", "")
	select {
	case <-st.done:
	case <-time.After(10 * time.Second):
		t.Fatal("the stream of an expired key is still open")
	}
	if time.Now().Before(expires) {
		t.Fatal("the stream ended before its key expired")
	}
	if r := f.call("GET", "/v1/entries/stream", "", bearer(readKey)...); r.status != 401 || r.code() != "key_expired" {
		t.Fatalf("reconnecting with an expired key: %d %s", r.status, r.body)
	}
	f.must(201, "POST", "/v1/transfers", `{"currency":"USD","postings":[{"account":"a","direction":"debit","amount":1},{"account":"b","direction":"credit","amount":1}]}`)
	env.entries(1) // a stream with a key that does not expire carries on
	waitLog(t, logs, `"msg":"closing an entry stream: its API key expired"`)
}

// waitLog waits for a log line: a request's log line is written after its
// response, so it can arrive a moment after the client has the answer.
func waitLog(t *testing.T, logs *lockedBuffer, want string) {
	t.Helper()
	for deadline := time.Now().Add(10 * time.Second); !strings.Contains(logs.String(), want); {
		if time.Now().After(deadline) {
			t.Fatalf("no log line with %s: %s", want, logs)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// BenchmarkHashedKeyLookup is BenchmarkKeyLookup with keys given by digest
// and an expiry: the comparison is the same work, so the numbers match.
func BenchmarkHashedKeyLookup(b *testing.B) {
	exp := time.Now().Add(time.Hour)
	specs := make([]KeySpec, MaxKeys)
	for i := range specs {
		specs[i] = KeySpec{ID: fmt.Sprint("k", i), SecretSHA256: HashSecret(fmt.Sprintf("secret-%016d", i)),
			Permissions: []Permission{PermRead}, ExpiresAt: &exp}
	}
	ks := newKeyset(specs, 1, RateLimit{})
	tok := fmt.Sprintf("secret-%016d", MaxKeys/2)
	now := time.Now()
	for b.Loop() {
		if p := ks.lookup(tok); p == nil || p.expired(now) {
			b.Fatal("no match")
		}
	}
}
