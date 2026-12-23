package main

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"

	"github.com/laiwf94/ledgerd/internal/ledger"
)

func runRestore(args ...string) (code int, stdout, stderr string) {
	var out, errOut bytes.Buffer
	code = restore(args, &out, &errOut)
	return code, out.String(), errOut.String()
}

// A server backs itself up through the admin API; ledgerd restore then
// rebuilds the ledger at the Ledger-Seq of one of its writes, and a server
// started on the restored directory holds exactly the writes up to it.
func TestRestoreCommand(t *testing.T) {
	dir, backups := t.TempDir(), t.TempDir()
	e := map[string]string{"LEDGERD_ADDR": "127.0.0.1:0", "LEDGERD_API_KEYS": key, "LEDGERD_DATA_DIR": dir,
		"LEDGERD_SNAPSHOT_EVERY": "0", "LEDGERD_SEGMENT_BYTES": "4096", "LEDGERD_BACKUP_DIR": backups}
	addr, stop, _ := start(t, e)
	base := "http://" + addr
	call(t, "POST", base+"/v1/accounts", `{"id":"cash","currency":"EUR","normal_balance":"debit"}`)
	call(t, "POST", base+"/v1/accounts", `{"id":"owner","currency":"EUR","normal_balance":"credit"}`)
	var seqs []uint64
	for i := 0; i < 40; i++ {
		code, body, seq := callSeq(t, "POST", base+"/v1/transfers", `{"currency":"EUR","postings":[{"account":"cash","direction":"debit","amount":100},{"account":"owner","direction":"credit","amount":100}]}`)
		if code != 201 {
			t.Fatalf("transfer: %d %s", code, body)
		}
		seqs = append(seqs, seq)
	}
	if code, body := call(t, "POST", base+"/v1/admin/backup", `{"name":"nightly"}`); code != 201 && code != 200 {
		t.Fatalf("backup: %d %s", code, body)
	}
	if err := stop(); err != nil {
		t.Fatal(err)
	}

	// The Ledger-Seq of the 15th transfer: 15 transfers of 100.
	target := filepath.Join(t.TempDir(), "restored")
	code, out, errOut := runRestore("-to-seq", strconv.FormatUint(seqs[14], 10), backups, target)
	if code != exitSound || !strings.Contains(out, "to record "+strconv.FormatUint(seqs[14], 10)) ||
		!strings.Contains(out, "2 accounts, 15 transfers") || !strings.Contains(out, "result: sound") ||
		!strings.Contains(out, filepath.Join(backups, "nightly")) {
		t.Fatalf("restore: %d\n%s%s", code, out, errOut)
	}
	if code, out, _ := runVerify(t, nil, target); code != exitSound {
		t.Fatalf("the restored directory does not verify: %d\n%s", code, out)
	}
	addr, stop, _ = start(t, map[string]string{"LEDGERD_ADDR": "127.0.0.1:0", "LEDGERD_API_KEYS": key, "LEDGERD_DATA_DIR": target})
	code, body, seq := callSeq(t, "GET", "http://"+addr+"/v1/accounts/owner", "")
	var acct struct {
		Balance struct {
			Posted int64 `json:"posted"`
		} `json:"balance"`
	}
	json.Unmarshal([]byte(body), &acct)
	if code != 200 || acct.Balance.Posted != 1500 || seq != seqs[14] {
		t.Fatalf("restored server: %d at %d\n%s", code, seq, body)
	}
	if err := stop(); err != nil {
		t.Fatal(err)
	}

	// JSON, and every point restores: the newest by default.
	code, out, errOut = runRestore("-json", filepath.Join(backups, "nightly"), filepath.Join(t.TempDir(), "r"))
	var res ledger.RestoreResult
	if err := json.Unmarshal([]byte(out), &res); err != nil || code != exitSound || res.Record < seqs[39] || !res.Exact ||
		res.From != 1 || res.Verify.Status != ledger.StatusSound || res.Verify.Transfers != 40 {
		t.Fatalf("json: %d %v\n%s%s", code, err, out, errOut)
	}
	// A time after every record is the backup's end, and says so.
	code, out, _ = runRestore("-to-time", "2999-01-01T00:00:00Z", backups, filepath.Join(t.TempDir(), "r"))
	if code != exitSound || !strings.Contains(out, "note: the backup ends before 2999-01-01T00:00:00Z") {
		t.Fatalf("restore to a later time: %d\n%s", code, out)
	}

	refused := map[string]struct {
		args []string
		code int
		msg  string
	}{
		"no args":       {nil, exitError, "usage: ledgerd restore"},
		"both targets":  {[]string{"-to-seq", "3", "-to-time", "2027-01-01T00:00:00Z", backups, "x"}, exitError, "not both"},
		"bad seq":       {[]string{"-to-seq", "0", backups, "x"}, exitError, "-to-seq must be"},
		"bad time":      {[]string{"-to-time", "yesterday", backups, "x"}, exitError, "-to-time must be"},
		"past the end":  {[]string{"-to-seq", "100000", backups, filepath.Join(t.TempDir(), "r")}, exitError, "no backup reaches"},
		"before it all": {[]string{"-to-time", "2001-01-01T00:00:00Z", backups, filepath.Join(t.TempDir(), "r")}, exitError, "no backup reaches"},
		"dir exists":    {[]string{backups, target}, exitError, "already exists"},
		"no backup":     {[]string{t.TempDir(), filepath.Join(t.TempDir(), "r")}, exitError, "no backup found"},
	}
	for name, c := range refused {
		code, out, errOut := runRestore(c.args...)
		if code != c.code || !strings.Contains(errOut, c.msg) {
			t.Errorf("%s: %d, want %d with %q\n%s%s", name, code, c.code, c.msg, out, errOut)
		}
	}

	// A damaged backup is exit 1 and leaves nothing behind.
	seg := filepath.Join(backups, "nightly", "wal", "00000000000000000001.seg")
	data, err := os.ReadFile(seg)
	if err != nil {
		t.Fatal(err)
	}
	data[len(data)/2] ^= 1
	os.WriteFile(seg, data, 0o600)
	r := filepath.Join(t.TempDir(), "r")
	if code, _, errOut := runRestore(backups, r); code != exitDamaged || !strings.Contains(errOut, "the backup is damaged") {
		t.Fatalf("damaged: %d\n%s", code, errOut)
	}
	if _, err := os.Stat(r); !os.IsNotExist(err) {
		t.Fatalf("a failed restore left %s: %v", r, err)
	}
}
