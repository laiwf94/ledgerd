package api

import (
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/laiwf94/ledgerd/internal/ledger"
)

// POST /v1/admin/backup writes a finished backup under the configured
// directory while transfers keep arriving, and the copy verifies as sound.
func TestBackupOverHTTP(t *testing.T) {
	base := t.TempDir()
	f := newFixture(t, func(o *ledger.Options, c *Config) {
		o.SegmentBytes, o.SnapshotEvery = 4096, 30
		c.BackupDir = base
	})
	f.must(201, "POST", "/v1/accounts", openCash)
	f.must(201, "POST", "/v1/accounts", openWallet)
	f.transferN(40)

	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		f.transferN(60)
	}()
	got := f.must(201, "POST", "/v1/admin/backup", `{"name":"nightly-1"}`)
	wg.Wait()
	if got["name"] != "nightly-1" || got["path"] != filepath.Join(base, "nightly-1") {
		t.Fatalf("backup: %v", got)
	}
	m := got["manifest"].(map[string]any)
	if m["format"] != ledger.BackupFormat || m["snapshot"] == nil || len(m["segments"].([]any)) == 0 {
		t.Fatalf("manifest: %v", m)
	}
	rep, err := ledger.Verify(filepath.Join(base, "nightly-1"))
	if err != nil {
		t.Fatal(err)
	}
	if rep.Status != ledger.StatusSound || rep.Head == 0 {
		t.Fatalf("backup verifies as %s at head %d: %v", rep.Status, rep.Head, rep.Damage)
	}

	// A name is used once, and only names that make one directory are taken.
	if r := f.call("POST", "/v1/admin/backup", `{"name":"nightly-1"}`); r.status != 409 || r.code() != "already_exists" {
		t.Fatalf("same name again: %d %s", r.status, r.body)
	}
	for _, body := range []string{`{"name":"../x"}`, `{"name":".hidden"}`, `{"name":"a/b"}`, `{"name":"` + strings.Repeat("a", 129) + `"}`, `{"target":"/tmp"}`} {
		if r := f.call("POST", "/v1/admin/backup", body); r.status != 400 {
			t.Fatalf("%s: %d %s", body, r.status, r.body)
		}
	}
	if r := f.call("POST", "/v1/admin/backup?x=1", ""); r.status != 400 {
		t.Fatalf("query: %d", r.status)
	}

	// Without a name the backup is named for the time; a partial copy left
	// by an interrupted backup of that name is replaced.
	f.api.backups.now = f.clock.Now
	name := "ledgerd-" + f.clock.Now().UTC().Format("20060102T150405Z")
	if err := os.MkdirAll(filepath.Join(base, "."+name+".partial", "wal"), 0o700); err != nil {
		t.Fatal(err)
	}
	got = f.must(201, "POST", "/v1/admin/backup", "")
	if got["name"] != name {
		t.Fatalf("unnamed backup: %v", got)
	}
	entries, _ := os.ReadDir(base)
	if len(entries) != 2 {
		t.Fatalf("backup directory holds %d entries, want the 2 backups", len(entries))
	}
	metrics := string(f.call("GET", "/metrics", "", "Authorization", "Bearer "+apiKey).body)
	if !strings.Contains(metrics, `ledgerd_backups_total{result="ok"} 2`) || !strings.Contains(metrics, "ledgerd_backup_bytes_total ") {
		t.Fatalf("metrics:\n%s", metrics)
	}
}

func TestBackupRefusedOverHTTP(t *testing.T) {
	f := newFixture(t, nil)
	if r := f.call("POST", "/v1/admin/backup", ""); r.status != 409 || r.code() != "backups_disabled" {
		t.Fatalf("no backup directory: %d %s", r.status, r.body)
	}
	mem := newFixture(t, func(o *ledger.Options, c *Config) { o.Dir, c.BackupDir = "", t.TempDir() })
	if r := mem.call("POST", "/v1/admin/backup", ""); r.status != 409 || r.code() != "backups_disabled" {
		t.Fatalf("in memory: %d %s", r.status, r.body)
	}
	busy := newFixture(t, func(o *ledger.Options, c *Config) { c.BackupDir = t.TempDir() })
	busy.api.backups.running <- struct{}{}
	if r := busy.call("POST", "/v1/admin/backup", ""); r.status != 409 || r.code() != "backup_in_progress" {
		t.Fatalf("while one runs: %d %s", r.status, r.body)
	}
	<-busy.api.backups.running
	tok := newFixture(t, func(o *ledger.Options, c *Config) { c.BackupDir, c.AdminToken = t.TempDir(), strings.Repeat("t", 32) })
	if r := tok.call("POST", "/v1/admin/backup", ""); r.status != 401 {
		t.Fatalf("without the admin token: %d %s", r.status, r.body)
	}
}
