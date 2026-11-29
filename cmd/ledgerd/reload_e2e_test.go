package main

import (
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"
)

// TestKeyRotationBySIGHUP rotates keys in a running ledgerd: SIGHUP and
// POST /v1/admin/keys/reload read the key file again, a bad file leaves
// the keys in use alone, and requests sent all the while are all served.
func TestKeyRotationBySIGHUP(t *testing.T) {
	const (
		opsOld   = "ops-secret-before-0123"
		opsNew   = "ops-secret-after-01234"
		reports  = "reports-secret-0123456"
		reports2 = "reports-two-secret-0123"
	)
	dir := t.TempDir()
	keyFile := filepath.Join(t.TempDir(), "keys.json")
	write := func(body string) {
		t.Helper()
		// Write and rename, as a deployment would, so a reload never reads half a file.
		tmp := keyFile + ".tmp"
		if err := os.WriteFile(tmp, []byte(body), 0o600); err != nil {
			t.Fatal(err)
		}
		if err := os.Rename(tmp, keyFile); err != nil {
			t.Fatal(err)
		}
	}
	write(`{"keys":[{"id":"ops","secret":"` + opsOld + `","permissions":["read","write","admin"]},
		{"id":"reports","secret":"` + reports + `","permissions":["read"]}]}`)
	p := spawn(t, dir, "LEDGERD_KEY_FILE="+keyFile)
	defer p.stop(t)

	do := func(secret, method, path, body string) (int, string) {
		t.Helper()
		req, _ := http.NewRequest(method, p.base+path, strings.NewReader(body))
		req.Header.Set("Authorization", "Bearer "+secret)
		req.Header.Set("Content-Type", "application/json")
		res, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer res.Body.Close()
		b, _ := io.ReadAll(res.Body)
		return res.StatusCode, string(b)
	}
	metric := func(series string) string {
		t.Helper()
		_, out := do(key, "GET", "/metrics", "")
		for _, line := range strings.Split(out, "\n") {
			if v, ok := strings.CutPrefix(line, series+" "); ok {
				return v
			}
		}
		return ""
	}
	waitMetric := func(series, want string) {
		t.Helper()
		deadline := time.Now().Add(15 * time.Second)
		for metric(series) != want {
			if time.Now().After(deadline) {
				t.Fatalf("%s is %q, want %q", series, metric(series), want)
			}
			time.Sleep(20 * time.Millisecond)
		}
	}
	if code, out := do(opsOld, "POST", "/v1/accounts", `{"id":"cash","currency":"EUR","normal_balance":"debit"}`); code != 201 {
		t.Fatalf("create: %d %s", code, out)
	}
	if code, _ := do(reports, "GET", "/v1/accounts/cash", ""); code != 200 {
		t.Fatalf("reports key: %d", code)
	}

	// Clients keep sending requests with a key that every set keeps.
	stop := make(chan struct{})
	var wg sync.WaitGroup
	var served, refused atomic.Int64
	for range 4 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-stop:
					return
				default:
				}
				req, _ := http.NewRequest("GET", p.base+"/v1/accounts/cash", nil)
				req.Header.Set("Authorization", "Bearer "+key)
				res, err := http.DefaultClient.Do(req)
				if err != nil {
					refused.Add(1)
					continue
				}
				io.Copy(io.Discard, res.Body)
				res.Body.Close()
				if res.StatusCode == 200 {
					served.Add(1)
				} else {
					refused.Add(1)
				}
			}
		}()
	}

	// Rotate ops, retire reports, add reports2, and send SIGHUP.
	write(`{"keys":[{"id":"ops","secret":"` + opsNew + `","permissions":["read","write","admin"]},
		{"id":"reports2","secret":"` + reports2 + `","permissions":["read"]}]}`)
	if err := p.cmd.Process.Signal(syscall.SIGHUP); err != nil {
		t.Fatal(err)
	}
	waitMetric("ledgerd_api_key_generation", "2")
	for _, s := range []string{opsOld, reports} {
		if code, _ := do(s, "GET", "/v1/accounts/cash", ""); code != 401 {
			t.Fatalf("a retired key still works: %d", code)
		}
	}
	if code, _ := do(reports2, "GET", "/v1/accounts/cash", ""); code != 200 {
		t.Fatalf("the new key: %d", code)
	}
	if code, out := do(reports2, "POST", "/v1/accounts", `{"id":"x","currency":"EUR","normal_balance":"debit"}`); code != 403 || !strings.Contains(out, "lacks the write permission") {
		t.Fatalf("the new read key wrote: %d %s", code, out)
	}

	// A broken file is refused by SIGHUP and by the endpoint; the keys stay.
	write(`{"keys":[{"id":"ops","secret":"short","permissions":["read"]}]}`)
	if err := p.cmd.Process.Signal(syscall.SIGHUP); err != nil {
		t.Fatal(err)
	}
	waitMetric(`ledgerd_api_key_reloads_total{result="failed"}`, "1")
	if code, out := do(opsNew, "POST", "/v1/admin/keys/reload", ""); code != 422 || !strings.Contains(out, "at least 16 characters") {
		t.Fatalf("reload of a broken file: %d %s", code, out)
	}
	if metric("ledgerd_api_key_generation") != "2" {
		t.Fatal("a broken file changed the keys")
	}
	if code, _ := do(opsNew, "GET", "/v1/accounts/cash", ""); code != 200 {
		t.Fatalf("ops after a broken reload: %d", code)
	}

	// Fixed, the endpoint applies it and says what changed.
	write(`{"keys":[{"id":"ops","secret":"` + opsNew + `","permissions":["read","write","admin"]}]}`)
	code, out := do(opsNew, "POST", "/v1/admin/keys/reload", "")
	if code != 200 || !strings.Contains(out, `"generation":3`) || !strings.Contains(out, `"removed":["reports2"]`) {
		t.Fatalf("reload: %d %s", code, out)
	}
	if code, _ := do(reports2, "GET", "/v1/accounts/cash", ""); code != 401 {
		t.Fatalf("reports2 after its removal: %d", code)
	}
	time.Sleep(50 * time.Millisecond)
	close(stop)
	wg.Wait()
	if refused.Load() != 0 || served.Load() == 0 {
		t.Fatalf("requests across reloads: %d served, %d failed", served.Load(), refused.Load())
	}
	if metric(`ledgerd_api_key_reloads_total{result="ok"}`) != "2" || metric(`ledgerd_api_key_reloads_total{result="failed"}`) != "2" {
		t.Fatal("reload counts")
	}
}

// TestReloadIsAudited checks the audit lines a reload writes, in process.
func TestReloadIsAudited(t *testing.T) {
	path := filepath.Join(t.TempDir(), "keys.json")
	if err := os.WriteFile(path, []byte(`{"keys":[{"id":"ops","secret":"`+key+`","permissions":["read","admin"]}]}`), 0o600); err != nil {
		t.Fatal(err)
	}
	addr, stop, logs := start(t, map[string]string{"LEDGERD_ADDR": "127.0.0.1:0", "LEDGERD_KEY_FILE": path})
	if err := os.WriteFile(path, []byte(`{"keys":[{"id":"ops","secret":"`+key+`","permissions":["read","admin"]},
		{"id":"audit","secret":"audit-secret-0123456","permissions":["read"]}]}`), 0o600); err != nil {
		t.Fatal(err)
	}
	if code, out := call(t, "POST", "http://"+addr+"/v1/admin/keys/reload", ""); code != 200 {
		t.Fatalf("reload: %d %s", code, out)
	}
	if err := stop(); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(logs.String(), `"msg":"api keys reloaded","audit":true,"trigger":"api","by":"ops","generation":2,"keys":2,"added":["audit"],"removed":[],"changed":[]`) {
		t.Fatalf("no audit line: %s", logs)
	}
	if strings.Contains(logs.String(), "audit-secret-0123456") {
		t.Fatal("a secret reached the logs")
	}
}
