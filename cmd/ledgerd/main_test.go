package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/laiwf94/ledgerd/internal/api"
	"github.com/laiwf94/ledgerd/internal/backup"
	"github.com/laiwf94/ledgerd/internal/ledger"
	"github.com/laiwf94/ledgerd/internal/replica"
	"github.com/laiwf94/ledgerd/internal/trace"
	"github.com/laiwf94/ledgerd/internal/webhook"
)

func env(m map[string]string) func(string) string { return func(k string) string { return m[k] } }

func TestLoadConfig(t *testing.T) {
	c, err := loadConfig(env(map[string]string{"LEDGERD_API_KEYS": " k1-aaaaaaaaaaaaaaaa , ,k2-bbbbbbbbbbbbbbbb"}))
	if err != nil {
		t.Fatal(err)
	}
	if c.addr != ":8080" || len(c.apiKeys) != 2 || c.idemTTL != ledger.DefaultIdempotencyTTL || c.maxBatch != ledger.DefaultMaxBatch || c.adminToken != "" ||
		c.snapEvery != ledger.DefaultSnapshotEvery || c.segBytes != ledger.DefaultSegmentBytes ||
		c.hookTimeout != webhook.DefaultTimeout || c.hookBackoff != webhook.DefaultBackoffBase || c.hookBackoffMax != webhook.DefaultBackoffMax ||
		c.hookAttempts != webhook.DefaultMaxAttempts || !c.rateLimit.Unlimited() || c.maxAccounts != 0 || c.maxOpen != 0 || c.maxKeys != 0 ||
		c.follow != "" || c.followPoll != replica.DefaultPoll || c.readWait != api.DefaultReadWait || readWait(c.readWait) != api.DefaultReadWait {
		t.Fatalf("defaults wrong: %+v", c)
	}
	c, err = loadConfig(env(map[string]string{"LEDGERD_API_KEYS": "k", "LEDGERD_DATA_DIR": "/d", "LEDGERD_FOLLOW": "https://leader:8443/",
		"LEDGERD_FOLLOW_KEY": "follow-key-0123456789", "LEDGERD_FOLLOW_POLL": "250ms", "LEDGERD_READ_WAIT": "0", "LEDGERD_BACKUP_DIR": "/backups/ledger/"}))
	if err != nil || c.follow != "https://leader:8443" || c.followKey != "follow-key-0123456789" || c.followPoll != 250*time.Millisecond ||
		c.readWait != 0 || readWait(c.readWait) >= 0 || c.backupDir != "/backups/ledger" {
		t.Fatalf("follower settings: %+v, %v", c, err)
	}
	if tg, err := backupTarget(c, nil); err != nil || tg.Location("n") != "/backups/ledger/n" {
		t.Fatalf("directory target: %v %v", tg, err)
	}
	for _, e := range []map[string]string{
		{"LEDGERD_BACKUP_URL": "https://store.example/ledger/", "LEDGERD_BACKUP_TOKEN": "upload-token", "LEDGERD_BACKUP_CHUNK": "0"},
		{"LEDGERD_BACKUP_URL": "http://127.0.0.1:9000/ledger", "LEDGERD_BACKUP_TOKEN": "upload-token", "LEDGERD_BACKUP_CHUNK": "65536"},
		{"LEDGERD_BACKUP_URL": "http://localhost/ledger"},
	} {
		e["LEDGERD_API_KEYS"], e["LEDGERD_DATA_DIR"], e["LEDGERD_BACKUP_DIR"] = "k", "/d", "/staging"
		c, err := loadConfig(env(e))
		if err != nil {
			t.Fatalf("%v: %v", e, err)
		}
		tg, err := backupTarget(c, nil)
		if err != nil {
			t.Fatal(err)
		}
		ht := tg.(*backup.HTTPTarget)
		want := int64(backup.DefaultChunkBytes)
		if v := e["LEDGERD_BACKUP_CHUNK"]; v != "" {
			want, _ = strconv.ParseInt(v, 10, 64)
		}
		auth := ht.Header.Get("Authorization")
		if ht.ChunkBytes != want || (e["LEDGERD_BACKUP_TOKEN"] != "" && auth != "Bearer upload-token") || (e["LEDGERD_BACKUP_TOKEN"] == "" && auth != "") ||
			!strings.HasPrefix(tg.Location("n"), strings.TrimSuffix(e["LEDGERD_BACKUP_URL"], "/")+"/n/") {
			t.Fatalf("%v: %+v at %s", e, ht, tg.Location("n"))
		}
		if dir, _ := tg.Stage("n"); dir != "/staging/.n.partial" {
			t.Fatalf("staged at %s", dir)
		}
	}
	c, err = loadConfig(env(map[string]string{"LEDGERD_API_KEYS": "k", "LEDGERD_ADDR": ":9", "LEDGERD_DATA_DIR": "/d",
		"LEDGERD_ADMIN_TOKEN": "t", "LEDGERD_IDEMPOTENCY_TTL": "1h", "LEDGERD_MAX_BATCH": "1", "LEDGERD_LOG_LEVEL": "debug",
		"LEDGERD_SNAPSHOT_EVERY": "500", "LEDGERD_SEGMENT_BYTES": "1048576", "LEDGERD_CURSOR_SECRET": "cursor-secret-0123",
		"LEDGERD_WEBHOOK_TIMEOUT": "3s", "LEDGERD_WEBHOOK_BACKOFF": "250ms", "LEDGERD_WEBHOOK_BACKOFF_MAX": "10m", "LEDGERD_WEBHOOK_MAX_ATTEMPTS": "7",
		"LEDGERD_RATE_LIMIT": "2.5", "LEDGERD_RATE_BURST": "10", "LEDGERD_READ_WAIT": "750ms",
		"LEDGERD_MAX_ACCOUNTS": "1000000", "LEDGERD_MAX_OPEN_TRANSFERS": "0", "LEDGERD_MAX_IDEMPOTENCY_KEYS": "1099511627776"}))
	if err != nil {
		t.Fatal(err)
	}
	if c.addr != ":9" || c.dataDir != "/d" || c.adminToken != "t" || c.idemTTL != time.Hour || c.maxBatch != 1 || c.logLevel.String() != "DEBUG" ||
		c.snapEvery != 500 || c.segBytes != 1<<20 || c.cursorKey != "cursor-secret-0123" ||
		c.hookTimeout != 3*time.Second || c.hookBackoff != 250*time.Millisecond || c.hookBackoffMax != 10*time.Minute || c.hookAttempts != 7 ||
		c.rateLimit != (api.RateLimit{PerSecond: 2.5, Burst: 10}) ||
		c.maxAccounts != 1_000_000 || c.maxOpen != 0 || c.maxKeys != 1<<40 || readWait(c.readWait) != 750*time.Millisecond {
		t.Fatalf("overrides wrong: %+v", c)
	}
}

func TestLoadConfigErrors(t *testing.T) {
	cases := map[string]map[string]string{
		"LEDGERD_API_KEYS or LEDGERD_KEY_FILE is required":   {},
		"LEDGERD_KEY_FILE: api: opening":                     {"LEDGERD_KEY_FILE": "/does/not/exist.json"},
		"LEDGERD_IDEMPOTENCY_TTL must be":                    {"LEDGERD_API_KEYS": "k", "LEDGERD_IDEMPOTENCY_TTL": "5s"},
		"LEDGERD_IDEMPOTENCY_TTL must be ":                   {"LEDGERD_API_KEYS": "k", "LEDGERD_IDEMPOTENCY_TTL": "soon"},
		"LEDGERD_MAX_BATCH must be":                          {"LEDGERD_API_KEYS": "k", "LEDGERD_MAX_BATCH": "0"},
		"LEDGERD_LOG_LEVEL":                                  {"LEDGERD_API_KEYS": "k", "LEDGERD_LOG_LEVEL": "loud"},
		"LEDGERD_SNAPSHOT_EVERY must be":                     {"LEDGERD_API_KEYS": "k", "LEDGERD_SNAPSHOT_EVERY": "-1"},
		"LEDGERD_SEGMENT_BYTES must be":                      {"LEDGERD_API_KEYS": "k", "LEDGERD_SEGMENT_BYTES": "4095"},
		"LEDGERD_SEGMENT_BYTES must be ":                     {"LEDGERD_API_KEYS": "k", "LEDGERD_SEGMENT_BYTES": "big"},
		"LEDGERD_CURSOR_SECRET must be":                      {"LEDGERD_API_KEYS": "k", "LEDGERD_CURSOR_SECRET": "short"},
		"LEDGERD_WEBHOOK_TIMEOUT must be":                    {"LEDGERD_API_KEYS": "k", "LEDGERD_WEBHOOK_TIMEOUT": "10m"},
		"LEDGERD_WEBHOOK_BACKOFF must be":                    {"LEDGERD_API_KEYS": "k", "LEDGERD_WEBHOOK_BACKOFF": "later"},
		"LEDGERD_WEBHOOK_BACKOFF_MAX must be":                {"LEDGERD_API_KEYS": "k", "LEDGERD_WEBHOOK_BACKOFF_MAX": "0s"},
		"LEDGERD_WEBHOOK_BACKOFF_MAX must not":               {"LEDGERD_API_KEYS": "k", "LEDGERD_WEBHOOK_BACKOFF": "1m", "LEDGERD_WEBHOOK_BACKOFF_MAX": "1s"},
		"LEDGERD_WEBHOOK_MAX_ATTEMPTS must be":               {"LEDGERD_API_KEYS": "k", "LEDGERD_WEBHOOK_MAX_ATTEMPTS": "0"},
		"LEDGERD_WEBHOOK_MAX_ATTEMPTS must be ":              {"LEDGERD_API_KEYS": "k", "LEDGERD_WEBHOOK_MAX_ATTEMPTS": "many"},
		"LEDGERD_RATE_LIMIT must be":                         {"LEDGERD_API_KEYS": "k", "LEDGERD_RATE_LIMIT": "-1"},
		"LEDGERD_RATE_LIMIT must be ":                        {"LEDGERD_API_KEYS": "k", "LEDGERD_RATE_LIMIT": "fast"},
		"LEDGERD_RATE_LIMIT must be  ":                       {"LEDGERD_API_KEYS": "k", "LEDGERD_RATE_LIMIT": "NaN"},
		"LEDGERD_RATE_BURST must be":                         {"LEDGERD_API_KEYS": "k", "LEDGERD_RATE_LIMIT": "5", "LEDGERD_RATE_BURST": "0"},
		"LEDGERD_RATE_BURST needs":                           {"LEDGERD_API_KEYS": "k", "LEDGERD_RATE_BURST": "5"},
		"LEDGERD_MAX_ACCOUNTS must be":                       {"LEDGERD_API_KEYS": "k", "LEDGERD_MAX_ACCOUNTS": "-1"},
		"LEDGERD_MAX_OPEN_TRANSFERS must be":                 {"LEDGERD_API_KEYS": "k", "LEDGERD_MAX_OPEN_TRANSFERS": "lots"},
		"LEDGERD_MAX_IDEMPOTENCY_KEYS must be":               {"LEDGERD_API_KEYS": "k", "LEDGERD_MAX_IDEMPOTENCY_KEYS": "1099511627777"},
		"LEDGERD_FOLLOW: the leader must be":                 {"LEDGERD_API_KEYS": "k", "LEDGERD_FOLLOW": "leader:8080"},
		"LEDGERD_FOLLOW needs LEDGERD_DATA_DIR":              {"LEDGERD_API_KEYS": "k", "LEDGERD_FOLLOW": "http://leader"},
		"LEDGERD_FOLLOW_KEY must be":                         {"LEDGERD_API_KEYS": "k", "LEDGERD_FOLLOW": "http://leader", "LEDGERD_DATA_DIR": "/d"},
		"LEDGERD_FOLLOW_KEY must be ":                        {"LEDGERD_API_KEYS": "k", "LEDGERD_FOLLOW": "http://leader", "LEDGERD_DATA_DIR": "/d", "LEDGERD_FOLLOW_KEY": "short"},
		"LEDGERD_FOLLOW_KEY and LEDGERD_FOLLOW_POLL need":    {"LEDGERD_API_KEYS": "k", "LEDGERD_FOLLOW_KEY": "follow-key-0123456789"},
		"LEDGERD_FOLLOW_KEY and LEDGERD_FOLLOW_POLL need ":   {"LEDGERD_API_KEYS": "k", "LEDGERD_FOLLOW_POLL": "1s"},
		"LEDGERD_READ_WAIT must be":                          {"LEDGERD_API_KEYS": "k", "LEDGERD_READ_WAIT": "2m"},
		"LEDGERD_READ_WAIT must be ":                         {"LEDGERD_API_KEYS": "k", "LEDGERD_READ_WAIT": "-1s"},
		"LEDGERD_READ_WAIT must be  ":                        {"LEDGERD_API_KEYS": "k", "LEDGERD_READ_WAIT": "a while"},
		"LEDGERD_BACKUP_DIR must be an absolute":             {"LEDGERD_API_KEYS": "k", "LEDGERD_DATA_DIR": "/d", "LEDGERD_BACKUP_DIR": "backups"},
		"LEDGERD_BACKUP_DIR needs LEDGERD_DATA_DIR":          {"LEDGERD_API_KEYS": "k", "LEDGERD_BACKUP_DIR": "/backups"},
		"LEDGERD_BACKUP_DIR must be outside":                 {"LEDGERD_API_KEYS": "k", "LEDGERD_DATA_DIR": "/d", "LEDGERD_BACKUP_DIR": "/d/backups"},
		"LEDGERD_BACKUP_DIR must be outside ":                {"LEDGERD_API_KEYS": "k", "LEDGERD_DATA_DIR": "/d/", "LEDGERD_BACKUP_DIR": "/d"},
		"LEDGERD_FOLLOW_POLL must be":                        {"LEDGERD_API_KEYS": "k", "LEDGERD_FOLLOW": "http://leader", "LEDGERD_DATA_DIR": "/d", "LEDGERD_FOLLOW_KEY": "follow-key-0123456789", "LEDGERD_FOLLOW_POLL": "2m"},
		"LEDGERD_BACKUP_URL needs LEDGERD_BACKUP_DIR":        {"LEDGERD_API_KEYS": "k", "LEDGERD_DATA_DIR": "/d", "LEDGERD_BACKUP_URL": "https://store/b"},
		"LEDGERD_BACKUP_URL: backup URL must be":             {"LEDGERD_API_KEYS": "k", "LEDGERD_DATA_DIR": "/d", "LEDGERD_BACKUP_DIR": "/b", "LEDGERD_BACKUP_URL": "s3://store/b"},
		"LEDGERD_BACKUP_URL: backup URL must not":            {"LEDGERD_API_KEYS": "k", "LEDGERD_DATA_DIR": "/d", "LEDGERD_BACKUP_DIR": "/b", "LEDGERD_BACKUP_URL": "https://u:p@store/b"},
		"LEDGERD_BACKUP_TOKEN is sent only over https":       {"LEDGERD_API_KEYS": "k", "LEDGERD_DATA_DIR": "/d", "LEDGERD_BACKUP_DIR": "/b", "LEDGERD_BACKUP_URL": "http://store/b", "LEDGERD_BACKUP_TOKEN": "t"},
		"LEDGERD_BACKUP_CHUNK must be":                       {"LEDGERD_API_KEYS": "k", "LEDGERD_DATA_DIR": "/d", "LEDGERD_BACKUP_DIR": "/b", "LEDGERD_BACKUP_URL": "https://store/b", "LEDGERD_BACKUP_CHUNK": "1000"},
		"LEDGERD_BACKUP_CHUNK must be ":                      {"LEDGERD_API_KEYS": "k", "LEDGERD_DATA_DIR": "/d", "LEDGERD_BACKUP_DIR": "/b", "LEDGERD_BACKUP_URL": "https://store/b", "LEDGERD_BACKUP_CHUNK": "8MiB"},
		"LEDGERD_BACKUP_TOKEN and LEDGERD_BACKUP_CHUNK need": {"LEDGERD_API_KEYS": "k", "LEDGERD_DATA_DIR": "/d", "LEDGERD_BACKUP_DIR": "/b", "LEDGERD_BACKUP_TOKEN": "t"},
		"LEDGERD_TRACE_SAMPLE must be":                       {"LEDGERD_API_KEYS": "k", "LEDGERD_TRACE_SAMPLE": "1.5"},
		"LEDGERD_TRACE_SAMPLE must be ":                      {"LEDGERD_API_KEYS": "k", "LEDGERD_TRACE_SAMPLE": "half"},
		"LEDGERD_OTLP_HEADERS needs LEDGERD_OTLP_ENDPOINT":   {"LEDGERD_API_KEYS": "k", "LEDGERD_OTLP_HEADERS": "a=b"},
		"LEDGERD_OTLP_ENDPOINT must be":                      {"LEDGERD_API_KEYS": "k", "LEDGERD_OTLP_ENDPOINT": "collector:4318"},
		"LEDGERD_OTLP_ENDPOINT must be ":                     {"LEDGERD_API_KEYS": "k", "LEDGERD_OTLP_ENDPOINT": "https://u:p@collector/v1/traces"},
		"LEDGERD_OTLP_HEADERS are sent only over https":      {"LEDGERD_API_KEYS": "k", "LEDGERD_OTLP_ENDPOINT": "http://collector:4318/v1/traces", "LEDGERD_OTLP_HEADERS": "a=b"},
		"LEDGERD_OTLP_HEADERS: \"novalue\" is not":           {"LEDGERD_API_KEYS": "k", "LEDGERD_OTLP_ENDPOINT": "https://c/v1/traces", "LEDGERD_OTLP_HEADERS": "novalue"},
		"LEDGERD_OTLP_HEADERS: \"bad name=v\" is not":        {"LEDGERD_API_KEYS": "k", "LEDGERD_OTLP_ENDPOINT": "https://c/v1/traces", "LEDGERD_OTLP_HEADERS": "bad name=v"},
		"LEDGERD_OTLP_HEADERS: the value of a is not":        {"LEDGERD_API_KEYS": "k", "LEDGERD_OTLP_ENDPOINT": "https://c/v1/traces", "LEDGERD_OTLP_HEADERS": "a=%zz"},
		"LEDGERD_OTLP_HEADERS: the value of a has":           {"LEDGERD_API_KEYS": "k", "LEDGERD_OTLP_ENDPOINT": "https://c/v1/traces", "LEDGERD_OTLP_HEADERS": "a=x%0d%0aInjected: 1"},
		"LEDGERD_OTLP_HEADERS: Content-Type is set":          {"LEDGERD_API_KEYS": "k", "LEDGERD_OTLP_ENDPOINT": "https://c/v1/traces", "LEDGERD_OTLP_HEADERS": "content-type=text/plain"},
		"LEDGERD_OTLP_HEADERS: no headers":                   {"LEDGERD_API_KEYS": "k", "LEDGERD_OTLP_ENDPOINT": "https://c/v1/traces", "LEDGERD_OTLP_HEADERS": " , "},
	}
	for want, e := range cases {
		if _, err := loadConfig(env(e)); err == nil || !strings.Contains(err.Error(), strings.TrimSpace(want)) {
			t.Errorf("env %v: err = %v, want %q", e, err, want)
		}
	}
}

const key = "integration-key-0123"

func start(t *testing.T, e map[string]string) (addr string, stop func() error, logs *bytes.Buffer) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	addrc := make(chan string, 1)
	done := make(chan error, 1)
	logs = &bytes.Buffer{}
	go func() { done <- run(ctx, env(e), logs, func(a string) { addrc <- a }) }()
	select {
	case addr = <-addrc:
	case err := <-done:
		t.Fatal(err)
	case <-time.After(5 * time.Second):
		t.Fatal("server did not start")
	}
	return addr, func() error {
		cancel()
		select {
		case err := <-done:
			return err
		case <-time.After(25 * time.Second):
			t.Fatal("server did not stop")
			return nil
		}
	}, logs
}

func call(t *testing.T, method, url, body string) (int, string) {
	t.Helper()
	req, _ := http.NewRequest(method, url, strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+key)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, string(b)
}

func TestRunServesPersistsAndShutsDown(t *testing.T) {
	dir := t.TempDir()
	e := map[string]string{"LEDGERD_ADDR": "127.0.0.1:0", "LEDGERD_API_KEYS": key, "LEDGERD_DATA_DIR": dir}
	addr, stop, logs := start(t, e)
	base := "http://" + addr
	if code, body := call(t, "POST", base+"/v1/accounts", `{"id":"cash","currency":"EUR","normal_balance":"debit"}`); code != 201 {
		t.Fatalf("create: %d %s", code, body)
	}
	if code, _ := call(t, "POST", base+"/v1/accounts", `{"id":"owner","currency":"EUR","normal_balance":"credit"}`); code != 201 {
		t.Fatal(code)
	}
	if code, body := call(t, "POST", base+"/v1/transfers", `{"currency":"EUR","postings":[{"account":"cash","direction":"debit","amount":250},{"account":"owner","direction":"credit","amount":250}]}`); code != 201 {
		t.Fatalf("transfer: %d %s", code, body)
	}
	if err := stop(); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(logs.String(), `"msg":"shutting down"`) {
		t.Fatalf("logs: %s", logs.String())
	}
	for _, name := range []string{"MANIFEST", "00000000000000000001.seg"} {
		if _, err := os.Stat(filepath.Join(dir, "wal", name)); err != nil {
			t.Fatal(err)
		}
	}

	// A restart recovers the balance from the log.
	addr, stop, logs = start(t, e)
	code, body := call(t, "GET", "http://"+addr+"/v1/accounts/cash", "")
	if code != 200 || !strings.Contains(body, `"posted":250`) {
		t.Fatalf("after restart: %d %s", code, body)
	}
	if !strings.Contains(logs.String(), `"head":1`) || !strings.Contains(logs.String(), `"log_segments":1`) || !strings.Contains(logs.String(), `Z","level"`) {
		t.Fatalf("recovery not logged: %s", logs.String())
	}
	if err := stop(); err != nil {
		t.Fatal(err)
	}
}

func TestRunErrors(t *testing.T) {
	if err := run(context.Background(), env(map[string]string{}), io.Discard, nil); err == nil {
		t.Fatal("missing keys accepted")
	}
	if err := run(context.Background(), env(map[string]string{"LEDGERD_API_KEYS": "short"}), io.Discard, nil); err == nil {
		t.Fatal("short key accepted")
	}
	file := filepath.Join(t.TempDir(), "file")
	os.WriteFile(file, nil, 0o600)
	if err := run(context.Background(), env(map[string]string{"LEDGERD_API_KEYS": key, "LEDGERD_DATA_DIR": file}), io.Discard, nil); err == nil {
		t.Fatal("bad data dir accepted")
	}
	if err := run(context.Background(), env(map[string]string{"LEDGERD_API_KEYS": key, "LEDGERD_ADDR": "256.0.0.1:x"}), io.Discard, nil); err == nil {
		t.Fatal("bad address accepted")
	}
	addr, stop, _ := start(t, map[string]string{"LEDGERD_ADDR": "127.0.0.1:0", "LEDGERD_API_KEYS": key})
	if code, _ := call(t, "GET", "http://"+addr+"/healthz", ""); code != 200 {
		t.Fatal(code)
	}
	stop()
}

// A backup directory that does not exist yet is made at start, and one
// that cannot be made stops the server before it serves.
func TestBackupDirCreatedAtStart(t *testing.T) {
	backups := filepath.Join(t.TempDir(), "not", "yet")
	addr, stop, _ := start(t, map[string]string{"LEDGERD_ADDR": "127.0.0.1:0", "LEDGERD_API_KEYS": key,
		"LEDGERD_DATA_DIR": t.TempDir(), "LEDGERD_BACKUP_DIR": backups})
	if code, body := call(t, "POST", "http://"+addr+"/v1/admin/backup", `{"name":"first"}`); code != 201 {
		t.Fatalf("backup into a new directory: %d %s", code, body)
	}
	if err := stop(); err != nil {
		t.Fatal(err)
	}
	if fi, err := os.Stat(filepath.Join(backups, "first", "backup.json")); err != nil || fi.Size() == 0 {
		t.Fatalf("backup.json: %v", err)
	}
	if fi, err := os.Stat(backups); err != nil || fi.Mode().Perm() != 0o700 {
		t.Fatalf("backup directory: %v %v", fi.Mode(), err)
	}

	file := filepath.Join(t.TempDir(), "file")
	os.WriteFile(file, nil, 0o600)
	err := run(context.Background(), env(map[string]string{"LEDGERD_ADDR": "127.0.0.1:0", "LEDGERD_API_KEYS": key,
		"LEDGERD_DATA_DIR": t.TempDir(), "LEDGERD_BACKUP_DIR": filepath.Join(file, "backups")}), io.Discard, nil)
	if err == nil || !strings.Contains(err.Error(), "LEDGERD_BACKUP_DIR") {
		t.Fatalf("a backup directory under a file: %v", err)
	}
}

func TestBadSecretsFailBeforeStorageIsTouched(t *testing.T) {
	cases := map[string]map[string]string{
		"short key":   {"LEDGERD_API_KEYS": "short"},
		"short admin": {"LEDGERD_API_KEYS": key, "LEDGERD_ADMIN_TOKEN": "short"},
		"admin reuse": {"LEDGERD_API_KEYS": key, "LEDGERD_ADMIN_TOKEN": key},
	}
	for name, e := range cases {
		dir := filepath.Join(t.TempDir(), "data")
		e["LEDGERD_DATA_DIR"] = dir
		var logs bytes.Buffer
		if err := run(context.Background(), env(e), &logs, nil); err == nil || !strings.HasPrefix(err.Error(), "api: ") {
			t.Errorf("%s: err = %v, want an api configuration error", name, err)
		}
		if _, err := os.Stat(dir); !os.IsNotExist(err) {
			t.Errorf("%s: data directory was touched (stat err = %v)", name, err)
		}
		if logs.Len() != 0 {
			t.Errorf("%s: unexpected log output: %s", name, logs.String())
		}
	}
}

func TestSnapshotsCanBeTurnedOff(t *testing.T) {
	c, err := loadConfig(env(map[string]string{"LEDGERD_API_KEYS": "k", "LEDGERD_SNAPSHOT_EVERY": "0"}))
	if err != nil || c.snapEvery >= 0 {
		t.Fatalf("snapEvery = %d, %v", c.snapEvery, err)
	}
}

// TestCursorsSurviveRestart pages through accounts across a restart: a
// cursor signed with the key derived from the API keys still works, one
// signed with an explicit secret works while that secret is configured, and
// changing the secret makes old cursors fail cleanly.
func TestCursorsSurviveRestart(t *testing.T) {
	dir := t.TempDir()
	e := map[string]string{"LEDGERD_API_KEYS": key, "LEDGERD_DATA_DIR": dir, "LEDGERD_ADDR": "127.0.0.1:0"}
	addr, stop, _ := start(t, e)
	for _, id := range []string{"a1", "a2", "a3"} {
		if code, body := call(t, "POST", "http://"+addr+"/v1/accounts", `{"id":"`+id+`","currency":"USD","normal_balance":"debit"}`); code != 201 {
			t.Fatalf("create %s: %d %s", id, code, body)
		}
	}
	page := func(addr, cursor string) (int, map[string]any) {
		t.Helper()
		u := "http://" + addr + "/v1/accounts?limit=1"
		if cursor != "" {
			u += "&cursor=" + cursor
		}
		code, body := call(t, "GET", u, "")
		var m map[string]any
		if err := json.Unmarshal([]byte(body), &m); err != nil {
			t.Fatalf("%s: %s", u, body)
		}
		return code, m
	}
	ids := func(m map[string]any) (out []string) {
		for _, a := range m["accounts"].([]any) {
			out = append(out, a.(map[string]any)["id"].(string))
		}
		return out
	}
	_, first := page(addr, "")
	cur := first["next_cursor"].(string)
	if err := stop(); err != nil {
		t.Fatal(err)
	}

	addr, stop, _ = start(t, e)
	code, second := page(addr, cur)
	if code != 200 || fmt.Sprint(ids(first), ids(second)) != "[a1] [a2]" {
		t.Fatalf("after restart: %d %v then %v", code, ids(first), ids(second))
	}
	if err := stop(); err != nil {
		t.Fatal(err)
	}

	e["LEDGERD_CURSOR_SECRET"] = "cursor-secret-0123456"
	addr, stop, _ = start(t, e)
	if code, m := page(addr, cur); code != 400 || !strings.Contains(fmt.Sprint(m["error"]), "cursor is invalid") {
		t.Fatalf("cursor from the old key: %d %v", code, m)
	}
	_, first = page(addr, "")
	cur = first["next_cursor"].(string)
	if err := stop(); err != nil {
		t.Fatal(err)
	}
	addr, stop, _ = start(t, e)
	defer stop()
	if code, m := page(addr, cur); code != 200 || fmt.Sprint(ids(m)) != "[a2]" {
		t.Fatalf("cursor under the same secret after restart: %d %v", code, m)
	}
}

func TestRunWithKeyFile(t *testing.T) {
	path := filepath.Join(t.TempDir(), "keys.json")
	file := `{"keys":[
		{"id":"ops","secret":"` + key + `","permissions":["read","write"]},
		{"id":"reports","secret":"reporting-key-0123456","permissions":["read"],"accounts":["merchant:"]}]}`
	if err := os.WriteFile(path, []byte(file), 0o600); err != nil {
		t.Fatal(err)
	}
	c, err := loadConfig(env(map[string]string{"LEDGERD_KEY_FILE": path}))
	if err != nil || len(c.keys) != 2 || len(c.apiKeys) != 0 {
		t.Fatalf("keys %+v, err %v", c.keys, err)
	}
	if err := os.WriteFile(path, []byte(`{"keys":[{"id":"ops","secret":"`+key+`","permissions":["read"],"acounts":["x"]}]}`), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := loadConfig(env(map[string]string{"LEDGERD_KEY_FILE": path})); err == nil || !strings.Contains(err.Error(), `unknown field "acounts"`) {
		t.Fatalf("misspelt field: %v", err)
	}
	if err := os.WriteFile(path, []byte(file), 0o600); err != nil {
		t.Fatal(err)
	}

	addr, stop, logs := start(t, map[string]string{"LEDGERD_ADDR": "127.0.0.1:0", "LEDGERD_KEY_FILE": path})
	base := "http://" + addr
	for _, body := range []string{`{"id":"merchant:1","currency":"EUR","normal_balance":"credit"}`, `{"id":"float","currency":"EUR","normal_balance":"debit"}`} {
		if code, out := call(t, "POST", base+"/v1/accounts", body); code != 201 {
			t.Fatalf("create: %d %s", code, out)
		}
	}
	as := func(method, url, body string) (int, string) {
		req, _ := http.NewRequest(method, url, strings.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Authorization", "Bearer reporting-key-0123456")
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		b, _ := io.ReadAll(resp.Body)
		return resp.StatusCode, string(b)
	}
	if code, out := as("GET", base+"/v1/accounts/merchant:1", ""); code != 200 {
		t.Fatalf("read in scope: %d %s", code, out)
	}
	if code, out := as("GET", base+"/v1/accounts/float", ""); code != 403 || !strings.Contains(out, "outside the scope of API key reports") {
		t.Fatalf("read out of scope: %d %s", code, out)
	}
	if code, out := as("POST", base+"/v1/transfers", `{"currency":"EUR","postings":[{"account":"float","direction":"debit","amount":1},{"account":"merchant:1","direction":"credit","amount":1}]}`); code != 403 || !strings.Contains(out, "lacks the write permission") {
		t.Fatalf("transfer with a read key: %d %s", code, out)
	}
	if err := stop(); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(logs.String(), `"key":"reports"`) || strings.Contains(logs.String(), "reporting-key-0123456") {
		t.Fatalf("the key id is not logged, or the secret is: %s", logs.String())
	}
}

func TestRunWithRateLimits(t *testing.T) {
	path := filepath.Join(t.TempDir(), "keys.json")
	file := `{"keys":[
		{"id":"ops","secret":"` + key + `","permissions":["read","write"],"rate_limit":{"per_second":0}},
		{"id":"reports","secret":"reporting-key-0123456","permissions":["read"],"rate_limit":{"per_second":0.01,"burst":2}}]}`
	if err := os.WriteFile(path, []byte(file), 0o600); err != nil {
		t.Fatal(err)
	}
	addr, stop, _ := start(t, map[string]string{"LEDGERD_ADDR": "127.0.0.1:0", "LEDGERD_KEY_FILE": path,
		"LEDGERD_API_KEYS": "env-key-0123456789abc", "LEDGERD_RATE_LIMIT": "0.01", "LEDGERD_RATE_BURST": "1"})
	base := "http://" + addr
	as := func(secret string) (int, string, string) {
		req, _ := http.NewRequest("GET", base+"/v1/accounts", nil)
		req.Header.Set("Authorization", "Bearer "+secret)
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		b, _ := io.ReadAll(resp.Body)
		return resp.StatusCode, resp.Header.Get("Retry-After"), string(b)
	}
	for i := range 20 { // per_second 0 exempts ops from the default
		if code, _, out := as(key); code != 200 {
			t.Fatalf("ops request %d: %d %s", i, code, out)
		}
	}
	for i := range 2 {
		if code, _, out := as("reporting-key-0123456"); code != 200 {
			t.Fatalf("reports request %d: %d %s", i, code, out)
		}
	}
	code, retry, out := as("reporting-key-0123456")
	if code != 429 || !strings.Contains(out, `"rate_limited"`) || retry == "" {
		t.Fatalf("reports over its burst: %d, Retry-After %q, %s", code, retry, out)
	}
	if n, err := strconv.Atoi(retry); err != nil || n < 99 || n > 100 {
		t.Fatalf("Retry-After %q, want about 100 s at 0.01 a second", retry)
	}
	if code, _, _ := as("env-key-0123456789abc"); code != 200 {
		t.Fatal("env key's first request refused")
	}
	if code, _, out := as("env-key-0123456789abc"); code != 429 || !strings.Contains(out, "burst of 1") {
		t.Fatalf("env key under the default: %d %s", code, out)
	}
	if err := stop(); err != nil {
		t.Fatal(err)
	}
}

// LEDGERD_TRACE_SAMPLE, LEDGERD_OTLP_ENDPOINT and LEDGERD_OTLP_HEADERS
// configure sampling and the exporter.
func TestLoadConfigTracing(t *testing.T) {
	c, err := loadConfig(env(map[string]string{"LEDGERD_API_KEYS": "k", "LEDGERD_TRACE_SAMPLE": "1",
		"LEDGERD_OTLP_ENDPOINT": "https://collector.example:4318/v1/traces",
		"LEDGERD_OTLP_HEADERS":  "Authorization=Bearer%20abc%3D, x-tenant = blue ,"}))
	if err != nil {
		t.Fatal(err)
	}
	if !c.sampler.Sample(trace.TraceID{15: 1}) || c.otlpEndpoint != "https://collector.example:4318/v1/traces" ||
		c.otlpHeader.Get("Authorization") != "Bearer abc=" || c.otlpHeader.Get("X-Tenant") != "blue" {
		t.Fatalf("config: %+v", c)
	}
	// Headers over plain http to a loopback collector are allowed.
	if _, err := loadConfig(env(map[string]string{"LEDGERD_API_KEYS": "k", "LEDGERD_OTLP_ENDPOINT": "http://127.0.0.1:4318/v1/traces",
		"LEDGERD_OTLP_HEADERS": "a=b"})); err != nil {
		t.Fatal(err)
	}
	// By default nothing started here is sampled and nothing is exported.
	c, err = loadConfig(env(map[string]string{"LEDGERD_API_KEYS": "k"}))
	if err != nil || c.sampler.Sample(trace.TraceID{8: 0, 15: 1}) || c.otlpEndpoint != "" {
		t.Fatalf("defaults: %+v %v", c, err)
	}
}

// The server sends its sampled requests to the collector, each write with
// its stages, and the spans of the last requests go out at shutdown.
func TestRunExportsSpans(t *testing.T) {
	var mu sync.Mutex
	var bodies []string
	var auth []string
	col := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		mu.Lock()
		bodies = append(bodies, string(b))
		auth = append(auth, r.Header.Get("Authorization"))
		mu.Unlock()
	}))
	defer col.Close()
	addr, stop, _ := start(t, map[string]string{"LEDGERD_ADDR": "127.0.0.1:0", "LEDGERD_API_KEYS": key, "LEDGERD_DATA_DIR": t.TempDir(),
		"LEDGERD_TRACE_SAMPLE": "1", "LEDGERD_OTLP_ENDPOINT": col.URL + "/v1/traces", "LEDGERD_OTLP_HEADERS": "Authorization=Bearer%20collector-token"})
	base := "http://" + addr
	for _, a := range []string{`{"id":"cash","currency":"EUR","normal_balance":"debit"}`, `{"id":"owner","currency":"EUR","normal_balance":"credit"}`} {
		if code, body := call(t, "POST", base+"/v1/accounts", a); code != 201 {
			t.Fatalf("create: %d %s", code, body)
		}
	}
	if code, body := call(t, "POST", base+"/v1/transfers", `{"currency":"EUR","postings":[{"account":"cash","direction":"debit","amount":250},{"account":"owner","direction":"credit","amount":250}]}`); code != 201 {
		t.Fatalf("transfer: %d %s", code, body)
	}
	if err := stop(); err != nil {
		t.Fatal(err)
	}
	mu.Lock()
	defer mu.Unlock()
	all := strings.Join(bodies, "\n")
	for _, want := range []string{`"key":"service.name","value":{"stringValue":"ledgerd"}`, `"name":"POST /v1/transfers"`,
		`"name":"POST /v1/accounts"`, `"name":"ledger.queue"`, `"name":"ledger.apply"`, `"name":"ledger.fsync"`, `"name":"ledger.respond"`,
		`"key":"http.response.status_code","value":{"intValue":"201"}`} {
		if !strings.Contains(all, want) {
			t.Errorf("the collector never got %s", want)
		}
	}
	for _, a := range auth {
		if a != "Bearer collector-token" {
			t.Fatalf("export sent Authorization %q", a)
		}
	}
}
