package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/laiwf94/ledgerd/internal/wal"
)

// failToStart runs ledgerd on dir, requires it to exit without ever
// listening and returns its exit code and standard error.
func failToStart(t *testing.T, dir string, env ...string) (int, string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, os.Args[0])
	cmd.Env = append(os.Environ(), childEnv+"=1", "LEDGERD_ADDR=127.0.0.1:0", "LEDGERD_API_KEYS="+key,
		"LEDGERD_DATA_DIR="+dir, "LEDGERD_ADMIN_TOKEN=")
	cmd.Env = append(cmd.Env, env...)
	var stdout, stderr bytes.Buffer
	cmd.Stdout, cmd.Stderr = &stdout, &stderr
	err := cmd.Run()
	if strings.Contains(stdout.String(), `"msg":"listening"`) {
		t.Fatalf("ledgerd started on a directory it should refuse\n%s", stdout.String())
	}
	var ee *exec.ExitError
	if !errors.As(err, &ee) {
		t.Fatalf("ledgerd: %v (a clean exit, or it never exited)\n%s", err, stderr.String())
	}
	return ee.ExitCode(), stderr.String()
}

func sha256Hex(s string) string {
	sum := sha256.Sum256([]byte(s))
	return hex.EncodeToString(sum[:])
}

// TestAccessControlEndToEnd runs the access-control month against the real
// binary as an operator would meet it. A read-only reporting key, stored
// as a digest, reads balances but is refused a transfer, a batch, an
// account and a hold before the ledger sees them, so nothing it sends
// reaches the log. Both the reporting key and the writing key are then
// rotated live (new ID added, clients moved, old ID removed) by SIGHUP and
// by the reload endpoint while clients keep sending: no request is
// refused, retired secrets get 401 and the balances equal every
// acknowledged transfer. Last, the cleanly stopped directory has one
// transfer record edited the careful way (amounts inflated in both
// postings, checksum recomputed, link kept): ledgerd refuses to start on
// it, verify reports it damaged, and the untouched directory starts with
// the same balances.
func TestAccessControlEndToEnd(t *testing.T) {
	const (
		opsOld     = "ops-2026-11-secret-0123"
		opsNew     = "ops-2026-12-secret-0123"
		reportsOld = "reports-2026-11-secret-01"
		reportsNew = "reports-2026-12-secret-01"
		sentinel   = 424242 // the amount of the transfer the forger inflates
	)
	dir := t.TempDir()
	keyFile := filepath.Join(t.TempDir(), "keys.json")
	type keyEntry struct {
		ID          string   `json:"id"`
		Digest      string   `json:"secret_sha256"`
		Permissions []string `json:"permissions"`
	}
	writeKeys := func(keys ...keyEntry) {
		t.Helper()
		b, err := json.Marshal(map[string][]keyEntry{"keys": keys})
		if err != nil {
			t.Fatal(err)
		}
		tmp := keyFile + ".tmp"
		if err := os.WriteFile(tmp, b, 0o600); err != nil {
			t.Fatal(err)
		}
		if err := os.Rename(tmp, keyFile); err != nil {
			t.Fatal(err)
		}
	}
	ops := func(id, secret string) keyEntry {
		return keyEntry{id, sha256Hex(secret), []string{"read", "write", "admin"}}
	}
	reports := func(id, secret string) keyEntry {
		return keyEntry{id, sha256Hex(secret), []string{"read"}}
	}
	writeKeys(ops("ops-2026-11", opsOld), reports("reports-2026-11", reportsOld))
	if b, _ := os.ReadFile(keyFile); bytes.Contains(b, []byte(opsOld)) || bytes.Contains(b, []byte(reportsOld)) {
		t.Fatal("the key file holds a secret")
	}
	// One large segment keeps every record in the active segment, so the
	// forger below has no seal to recompute.
	envs := []string{"LEDGERD_KEY_FILE=" + keyFile, "LEDGERD_SEGMENT_BYTES=67108864", "LEDGERD_SNAPSHOT_EVERY=400"}
	p := spawn(t, dir, envs...)

	do := func(secret, method, path, body, idem string) (int, string) {
		t.Helper()
		req, _ := http.NewRequest(method, p.base+path, strings.NewReader(body))
		req.Header.Set("Authorization", "Bearer "+secret)
		req.Header.Set("Content-Type", "application/json")
		if idem != "" {
			req.Header.Set("Idempotency-Key", idem)
		}
		res, err := e2eHTTP.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer res.Body.Close()
		b, _ := io.ReadAll(res.Body)
		return res.StatusCode, string(b)
	}
	move := func(from, to string, amount int64) string {
		return fmt.Sprintf(`{"currency":"EUR","postings":[{"account":%q,"direction":"debit","amount":%d},{"account":%q,"direction":"credit","amount":%d}]}`, from, amount, to, amount)
	}
	metric := func(series string) string {
		t.Helper()
		_, out := do(opsNew, "GET", "/metrics", "", "")
		if !strings.Contains(out, "ledgerd_api_keys") {
			_, out = do(opsOld, "GET", "/metrics", "", "")
		}
		for _, line := range strings.Split(out, "\n") {
			if v, ok := strings.CutPrefix(line, series+" "); ok {
				return v
			}
		}
		return ""
	}
	waitGeneration := func(want string) {
		t.Helper()
		deadline := time.Now().Add(15 * time.Second)
		for metric("ledgerd_api_key_generation") != want {
			if time.Now().After(deadline) {
				t.Fatalf("key generation is %q, want %q", metric("ledgerd_api_key_generation"), want)
			}
			time.Sleep(20 * time.Millisecond)
		}
	}
	journalHead := func() string {
		t.Helper()
		code, out := do(reportsOld, "GET", "/v1/transfers?order=desc&limit=1", "", "")
		if code != 200 {
			t.Fatalf("list transfers: %d %s", code, out)
		}
		return out
	}

	for _, a := range []string{`{"id":"bank","currency":"EUR","normal_balance":"debit"}`,
		`{"id":"merchant:1","currency":"EUR","normal_balance":"credit"}`,
		`{"id":"merchant:2","currency":"EUR","normal_balance":"credit"}`} {
		if code, out := do(opsOld, "POST", "/v1/accounts", a, ""); code != 201 {
			t.Fatalf("create account: %d %s", code, out)
		}
	}
	var acked atomic.Int64 // total acknowledged into merchant:1 from bank
	if code, out := do(opsOld, "POST", "/v1/transfers", move("bank", "merchant:1", sentinel), "sentinel"); code != 201 {
		t.Fatalf("sentinel transfer: %d %s", code, out)
	}
	acked.Add(sentinel)

	// The reporting key reads, and is refused every write before the
	// ledger sees it: the newest transfer and the balances stay as they were.
	if code, out := do(reportsOld, "GET", "/v1/accounts/merchant:1", "", ""); code != 200 || !strings.Contains(out, fmt.Sprintf(`"credits_posted":%d`, sentinel)) {
		t.Fatalf("reporting key reading a balance: %d %s", code, out)
	}
	head := journalHead()
	before := balances(t, p.base, []string{"bank", "merchant:1", "merchant:2"})
	for _, w := range []struct{ method, path, body string }{
		{"POST", "/v1/transfers", move("merchant:1", "merchant:2", 100)},
		{"POST", "/v1/transfers", `{"currency":"EUR","pending":true,"timeout_seconds":60,"postings":[{"account":"merchant:1","direction":"debit","amount":5},{"account":"merchant:2","direction":"credit","amount":5}]}`},
		{"POST", "/v1/transfers/batch", `{"transfers":[` + move("merchant:1", "merchant:2", 1) + `]}`},
		{"POST", "/v1/accounts", `{"id":"merchant:3","currency":"EUR","normal_balance":"credit"}`},
	} {
		code, out := do(reportsOld, w.method, w.path, w.body, "reports-try")
		if code != 403 || !strings.Contains(out, `"permission_denied"`) || !strings.Contains(out, "API key reports-2026-11 lacks the write permission") {
			t.Fatalf("reporting key %s %s: %d %s", w.method, w.path, code, out)
		}
	}
	if code, out := do(reportsOld, "POST", "/v1/admin/keys/reload", "", ""); code != 403 {
		t.Fatalf("reporting key reloading the keys: %d %s", code, out)
	}
	if journalHead() != head {
		t.Fatal("a refused write reached the journal")
	}
	if after := balances(t, p.base, []string{"bank", "merchant:1", "merchant:2"}); fmt.Sprint(after) != fmt.Sprint(before) {
		t.Fatalf("a refused write moved money: %v, then %v", before, after)
	}
	if code, out := do(reportsOld, "GET", "/v1/accounts/merchant:3", "", ""); code != 404 {
		t.Fatalf("the refused account exists: %d %s", code, out)
	}

	// Writers and readers keep going while both keys are rotated. Each
	// client takes its secret from an atomic value, as a client reading a
	// rotated credential from its secret store would.
	var writeSecret, readSecret atomic.Value
	writeSecret.Store(opsOld)
	readSecret.Store(reportsOld)
	stop := make(chan struct{})
	var wg sync.WaitGroup
	var failures atomic.Int64
	var firstFailure atomic.Value
	fail := func(s string) {
		failures.Add(1)
		firstFailure.CompareAndSwap(nil, s)
	}
	var reads atomic.Int64
	for w := range 3 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; ; i++ {
				select {
				case <-stop:
					return
				default:
				}
				amount := int64(1 + (w*7+i)%9)
				req, _ := http.NewRequest("POST", p.base+"/v1/transfers", strings.NewReader(move("bank", "merchant:1", amount)))
				req.Header.Set("Authorization", "Bearer "+writeSecret.Load().(string))
				req.Header.Set("Content-Type", "application/json")
				req.Header.Set("Idempotency-Key", fmt.Sprintf("w%d-%d", w, i))
				res, err := e2eHTTP.Do(req)
				if err != nil {
					fail(err.Error())
					continue
				}
				b, _ := io.ReadAll(res.Body)
				res.Body.Close()
				if res.StatusCode != 201 {
					fail(fmt.Sprintf("write: %d %s", res.StatusCode, b))
					continue
				}
				acked.Add(amount)
			}
		}()
	}
	for range 2 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-stop:
					return
				default:
				}
				req, _ := http.NewRequest("GET", p.base+"/v1/accounts/merchant:1", nil)
				req.Header.Set("Authorization", "Bearer "+readSecret.Load().(string))
				res, err := e2eHTTP.Do(req)
				if err != nil {
					fail(err.Error())
					continue
				}
				b, _ := io.ReadAll(res.Body)
				res.Body.Close()
				if res.StatusCode != 200 {
					fail(fmt.Sprintf("read: %d %s", res.StatusCode, b))
					continue
				}
				reads.Add(1)
			}
		}()
	}
	busy := func() {
		// Let the clients run on the current key set for a while.
		time.Sleep(150 * time.Millisecond)
	}
	busy()

	// Step 1, by SIGHUP: the new IDs join the old ones.
	writeKeys(ops("ops-2026-11", opsOld), ops("ops-2026-12", opsNew),
		reports("reports-2026-11", reportsOld), reports("reports-2026-12", reportsNew))
	if err := p.cmd.Process.Signal(syscall.SIGHUP); err != nil {
		t.Fatal(err)
	}
	waitGeneration("2")
	busy()
	// Step 2: clients move to the new secrets.
	writeSecret.Store(opsNew)
	readSecret.Store(reportsNew)
	busy()
	// Step 3, by the endpoint with the new ops key: the old IDs go.
	writeKeys(ops("ops-2026-12", opsNew), reports("reports-2026-12", reportsNew))
	code, out := do(opsNew, "POST", "/v1/admin/keys/reload", "", "")
	if code != 200 || !strings.Contains(out, `"generation":3`) || !strings.Contains(out, `"removed":["ops-2026-11","reports-2026-11"]`) {
		t.Fatalf("reload: %d %s", code, out)
	}
	busy()
	close(stop)
	wg.Wait()
	if n := failures.Load(); n != 0 {
		t.Fatalf("%d requests failed across the rotation, the first: %v", n, firstFailure.Load())
	}
	if reads.Load() == 0 || acked.Load() == sentinel {
		t.Fatalf("the clients did not run: %d reads, %d acknowledged", reads.Load(), acked.Load())
	}
	t.Logf("across the rotation: %d reads and %d minor units in acknowledged transfers, none refused", reads.Load(), acked.Load()-sentinel)
	for _, s := range []string{opsOld, reportsOld} {
		if code, out := do(s, "GET", "/v1/accounts/merchant:1", "", ""); code != 401 {
			t.Fatalf("a retired secret still works: %d %s", code, out)
		}
	}
	if code, out := do(reportsNew, "POST", "/v1/transfers", move("bank", "merchant:1", 1), ""); code != 403 || !strings.Contains(out, "API key reports-2026-12 lacks the write permission") {
		t.Fatalf("the rotated reporting key wrote: %d %s", code, out)
	}
	want := balances(t, p.base, []string{"bank", "merchant:1", "merchant:2"})
	if m := want["merchant:1"]; m.CreditsPosted != acked.Load() || m.DebitsPosted != 0 || want["bank"].DebitsPosted != acked.Load() {
		t.Fatalf("balances %v, acknowledged %d", want, acked.Load())
	}
	if metric(`ledgerd_api_key_reloads_total{result="ok"}`) != "2" || metric("ledgerd_api_keys") != "3" {
		t.Fatalf("key metrics: %s reloads, %s keys", metric(`ledgerd_api_key_reloads_total{result="ok"}`), metric("ledgerd_api_keys"))
	}
	p.stop(t)
	if code, out := verifyDir(t, dir); code != exitSound {
		t.Fatalf("verify after a clean stop: %d\n%s", code, out)
	}

	// The forger inflates the sentinel transfer in both postings, so the
	// record still balances, recomputes its checksum and keeps its link.
	forged := t.TempDir()
	copyDir(t, dir, forged)
	_, segs := files(forged)
	if len(segs) != 1 {
		t.Fatalf("want one log segment, have %v", segs)
	}
	seg := filepath.Join(forged, "wal", segs[0])
	data, err := os.ReadFile(seg)
	if err != nil {
		t.Fatal(err)
	}
	lines := bytes.SplitAfter(data, []byte("\n"))
	lines = lines[:len(lines)-1]
	from, to := []byte(fmt.Sprintf(`"amount":%d`, sentinel)), []byte(fmt.Sprintf(`"amount":%d`, sentinel+500000))
	target := -1
	for k, line := range lines {
		if bytes.Contains(line, from) {
			if target >= 0 {
				t.Fatalf("records %d and %d both carry the sentinel amount", target+1, k+1)
			}
			target = k
		}
	}
	if target <= 0 || target == len(lines)-1 {
		t.Fatalf("the sentinel transfer is record %d of %d", target+1, len(lines))
	}
	line := lines[target]
	if line[8] != ':' {
		t.Fatalf("record %d is not chained", target+1)
	}
	payload := bytes.ReplaceAll(line[9+2*wal.HashSize+1:len(line)-1], from, to)
	if !json.Valid(payload) {
		t.Fatal("the forged payload is not JSON")
	}
	lines[target] = wal.EncodeChained(nil, wal.LineHash(lines[target-1]), payload)
	if !bytes.Equal(lines[target][9:9+2*wal.HashSize], line[9:9+2*wal.HashSize]) {
		t.Fatal("the forged record does not keep its link")
	}
	if err := os.WriteFile(seg, bytes.Join(lines, nil), 0o600); err != nil {
		t.Fatal(err)
	}
	code, stderr := failToStart(t, forged, envs...)
	if code != 1 || !strings.Contains(stderr, "hash chain broken") || !strings.Contains(stderr, fmt.Sprintf("record %d", target+2)) {
		t.Fatalf("start on a tampered log: exit %d\n%s", code, stderr)
	}
	t.Logf("start on the tampered log: %s", strings.TrimSpace(stderr))
	code, out = verifyDir(t, forged)
	var rep struct {
		Status string `json:"status"`
	}
	if code != exitDamaged || json.Unmarshal([]byte(out), &rep) != nil || rep.Status != "damaged" {
		t.Fatalf("verify of a tampered log: %d\n%s", code, out)
	}

	// The untouched directory starts, with the rotated keys only, to the
	// same balances.
	p = spawn(t, dir, envs...)
	defer p.stop(t)
	if got := balances(t, p.base, []string{"bank", "merchant:1", "merchant:2"}); fmt.Sprint(got) != fmt.Sprint(want) {
		t.Fatalf("balances after restart %v, want %v", got, want)
	}
	if code, _ := do(opsOld, "GET", "/v1/accounts/bank", "", ""); code != 401 {
		t.Fatalf("a retired secret works after restart: %d", code)
	}
}
