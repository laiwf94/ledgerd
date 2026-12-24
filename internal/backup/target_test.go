package backup

import (
	"context"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"

	"github.com/laiwf94/ledgerd/internal/ledger"
)

var _, _ Target = (*FSTarget)(nil), (*HTTPTarget)(nil)

func TestFSTarget(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()
	tg := NewFSTarget(root)
	// Left by an interrupted backup.
	if err := os.MkdirAll(filepath.Join(root, ".n.partial", "wal"), 0o700); err != nil {
		t.Fatal(err)
	}
	dir, err := tg.Stage("n")
	if err != nil {
		t.Fatal(err)
	}
	if dir != filepath.Join(root, ".n.partial") {
		t.Fatal(dir)
	}
	if _, err := os.Stat(dir); !os.IsNotExist(err) {
		t.Fatalf("staging directory not cleared: %v", err)
	}
	if ok, err := tg.Exists(ctx, "n"); err != nil || ok {
		t.Fatalf("%v %v", ok, err)
	}
	if err := os.MkdirAll(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "backup.json"), []byte("{}"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := tg.Commit(ctx, "n", dir, nil); err != nil {
		t.Fatal(err)
	}
	if ok, err := tg.Exists(ctx, "n"); err != nil || !ok {
		t.Fatalf("%v %v", ok, err)
	}
	if _, err := os.Stat(filepath.Join(tg.Location("n"), "backup.json")); err != nil {
		t.Fatal(err)
	}
	for _, bad := range []string{"", ".", "..", "a/b"} {
		if _, err := tg.Stage(bad); err == nil {
			t.Fatalf("Stage(%q)", bad)
		}
		if _, err := tg.Exists(ctx, bad); err == nil {
			t.Fatalf("Exists(%q)", bad)
		}
	}
}

// A real backup, taken while the ledger keeps its log moving, uploaded
// through a receiver that fails often: what arrives is a data directory
// that verifies as sound and opens at the manifest's last record.
func TestHTTPTargetLedgerBackup(t *testing.T) {
	l, err := ledger.Open(ledger.Options{Dir: t.TempDir(), SegmentBytes: 4096, SnapshotEvery: 40, SweepInterval: -1})
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	ctx := context.Background()
	do := func(c ledger.Command) {
		t.Helper()
		if _, err := l.Do(ctx, c, nil); err != nil {
			t.Fatal(err)
		}
	}
	do(ledger.Command{CreateAccount: &ledger.AccountSpec{ID: "bank", Currency: "USD", NormalBalance: ledger.Debit}})
	do(ledger.Command{CreateAccount: &ledger.AccountSpec{ID: "alice", Currency: "USD", NormalBalance: ledger.Credit}})
	for i := 0; i < 150; i++ {
		do(ledger.Command{CreateTransfer: &ledger.TransferSpec{Currency: "USD", Postings: []ledger.PostingSpec{
			{Account: "bank", Direction: ledger.Debit, Amount: int64(i + 1)},
			{Account: "alice", Direction: ledger.Credit, Amount: int64(i + 1)},
		}}})
	}

	rc := newReceiver(t)
	rc.fault = func(n int, _ *http.Request) fault {
		switch n % 5 {
		case 2:
			return unavailable
		case 4:
			return drop
		}
		return none
	}
	srv := httptest.NewServer(rc)
	defer srv.Close()
	tg, err := NewHTTPTarget(srv.URL, t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	tg.ChunkBytes, tg.Backoff, tg.MaxBackoff = 1500, 0, 0
	dir, err := tg.Stage("nightly")
	if err != nil {
		t.Fatal(err)
	}
	m, err := l.Backup(ctx, dir)
	if err != nil {
		t.Fatal(err)
	}
	if err := tg.Commit(ctx, "nightly", dir, Files(m)); err != nil {
		t.Fatal(err)
	}
	if ok, err := tg.Exists(ctx, "nightly"); err != nil || !ok {
		t.Fatalf("exists: %v %v", ok, err)
	}
	if got, want := len(rc.objects), len(m.Segments)+3; got != want {
		t.Fatalf("receiver holds %d files, the backup has %d", got, want)
	}
	restored := filepath.Join(t.TempDir(), "restored")
	rc.writeTree(t, "/nightly/", restored)
	rep, err := ledger.Verify(restored)
	if err != nil {
		t.Fatal(err)
	}
	if rep.Status != ledger.StatusSound {
		t.Fatalf("uploaded backup verifies as %s: %v", rep.Status, rep.Damage)
	}
	r, err := ledger.Open(ledger.Options{Dir: restored, SweepInterval: -1, SnapshotEvery: -1})
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	if r.Position() != m.LastRecord {
		t.Fatalf("uploaded backup opens at record %d, its manifest ends at %d", r.Position(), m.LastRecord)
	}
	a, err := r.Account("alice", 0)
	if err != nil {
		t.Fatal(err)
	}
	if a.Balance.Posted != 150*151/2 {
		t.Fatalf("alice holds %d in the uploaded backup", a.Balance.Posted)
	}
}
