package main

import (
	"bytes"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/laiwf94/ledgerd/internal/api"
)

func runKeyHash(t *testing.T, stdin string, args ...string) (int, string, string) {
	t.Helper()
	var out, errs bytes.Buffer
	code := keyHash(args, strings.NewReader(stdin), &out, &errs)
	return code, out.String(), errs.String()
}

func TestKeyHash(t *testing.T) {
	for _, in := range []string{key + "\n", key, key + "\r\nignored\n"} {
		code, out, errs := runKeyHash(t, in)
		if code != 0 || out != api.HashSecret(key)+"\n" || errs != "" {
			t.Fatalf("%q: %d %q %q", in, code, out, errs)
		}
	}
	if code, _, errs := runKeyHash(t, "short\n"); code != 1 || !strings.Contains(errs, "at least 16 characters") {
		t.Fatalf("short secret: %d %q", code, errs)
	}
	if code, _, errs := runKeyHash(t, ""); code != 1 || !strings.Contains(errs, "at least 16") {
		t.Fatalf("no secret: %d %q", code, errs)
	}
	if code, _, errs := runKeyHash(t, "", "extra"); code != 2 || !strings.Contains(errs, "usage: ledgerd key-hash") {
		t.Fatalf("extra argument: %d %q", code, errs)
	}
	if code, _, errs := runKeyHash(t, "", "-h"); code != 0 || !strings.Contains(errs, "usage:") {
		t.Fatalf("-h: %d %q", code, errs)
	}

	re := regexp.MustCompile(`^secret:        ([A-Za-z0-9_-]{43})\nsecret_sha256: ([0-9a-f]{64})\n$`)
	seen := map[string]bool{}
	for range 3 {
		code, out, _ := runKeyHash(t, "", "-new")
		m := re.FindStringSubmatch(out)
		if code != 0 || m == nil {
			t.Fatalf("-new: %d %q", code, out)
		}
		if m[2] != api.HashSecret(m[1]) || seen[m[1]] {
			t.Fatalf("-new printed a wrong digest or a repeated secret: %q", out)
		}
		seen[m[1]] = true
	}
}

// TestRunWithHashedKeys serves from a key file holding only digests, made
// with key-hash, and a hashed LEDGERD_API_KEYS entry: the secrets work, the
// file does not contain them, and a key past its expires_at is refused.
func TestRunWithHashedKeys(t *testing.T) {
	_, out, _ := runKeyHash(t, "", "-new")
	reportSecret := strings.Fields(out)[1]
	reportHash := strings.Fields(out)[3]
	const oldSecret = "retired-key-0123456789"
	_, oldHash, _ := runKeyHash(t, oldSecret+"\n")
	path := filepath.Join(t.TempDir(), "keys.json")
	file := fmt.Sprintf(`{"keys":[
		{"id":"reports","secret_sha256":%q,"permissions":["read"],"expires_at":%q},
		{"id":"retired","secret_sha256":%q,"permissions":["read"],"expires_at":"2020-01-01T00:00:00Z"}]}`,
		reportHash, time.Now().Add(time.Hour).UTC().Format(time.RFC3339), strings.TrimSpace(oldHash))
	if err := os.WriteFile(path, []byte(file), 0o600); err != nil {
		t.Fatal(err)
	}
	addr, stop, logs := start(t, map[string]string{"LEDGERD_ADDR": "127.0.0.1:0", "LEDGERD_KEY_FILE": path,
		"LEDGERD_API_KEYS": api.HashedKeyPrefix + api.HashSecret(key)})
	base := "http://" + addr
	if code, body := call(t, "POST", base+"/v1/accounts", `{"id":"a","currency":"EUR","normal_balance":"debit"}`); code != 201 {
		t.Fatalf("create with a hashed env key: %d %s", code, body)
	}
	as := func(secret string) (int, string) {
		req, _ := http.NewRequest("GET", base+"/v1/accounts/a", nil)
		req.Header.Set("Authorization", "Bearer "+secret)
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		b, _ := io.ReadAll(resp.Body)
		return resp.StatusCode, string(b)
	}
	if code, body := as(reportSecret); code != 200 {
		t.Fatalf("read with a hashed key: %d %s", code, body)
	}
	if code, body := as(reportHash); code != 401 {
		t.Fatalf("the digest itself authenticated: %d %s", code, body)
	}
	if code, body := as(oldSecret); code != 401 || !strings.Contains(body, `"key_expired"`) || !strings.Contains(body, "API key retired expired at 2020-01-01T00:00:00Z") {
		t.Fatalf("expired key: %d %s", code, body)
	}
	if err := stop(); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(logs.String(), `"keys":["retired"]`) {
		t.Fatalf("no warning about the expired key at start: %s", logs.String())
	}
	b, _ := os.ReadFile(path)
	if strings.Contains(string(b), reportSecret) || strings.Contains(logs.String(), reportSecret) {
		t.Fatal("the secret reached the key file or the log")
	}
}
