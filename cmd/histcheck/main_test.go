package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"math/rand/v2"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"
)

// ledgerdBin is a ledgerd binary built from this tree for the tests.
var ledgerdBin string

func TestMain(m *testing.M) {
	dir, err := os.MkdirTemp("", "histcheck-test-")
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	ledgerdBin = filepath.Join(dir, "ledgerd")
	build := exec.Command("go", "build", "-o", ledgerdBin, "github.com/laiwf94/ledgerd/cmd/ledgerd")
	build.Stdout, build.Stderr = os.Stderr, os.Stderr
	if err := build.Run(); err != nil {
		fmt.Fprintln(os.Stderr, "build ledgerd:", err)
		os.RemoveAll(dir)
		os.Exit(1)
	}
	code := m.Run()
	os.RemoveAll(dir)
	os.Exit(code)
}

func runHistcheck(t *testing.T, args ...string) (int, string, string) {
	t.Helper()
	var out, errOut bytes.Buffer
	code := run(context.Background(), args, &out, &errOut)
	return code, out.String(), errOut.String()
}

// TestUnderKills is the real thing, briefly: clients at full speed against
// a server killed every few hundred milliseconds. Every acknowledged
// operation must be there exactly once and the rest of the checks pass.
func TestUnderKills(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "data")
	hist := filepath.Join(t.TempDir(), "history.jsonl")
	code, out, errOut := runHistcheck(t, "-ledgerd", ledgerdBin, "-duration", "6s", "-clients", "6", "-rate", "0",
		"-kill-min", "200ms", "-kill-max", "600ms", "-abandon", "0.3", "-seed", "7", "-dir", dir,
		"-snapshot-every", "500", "-segment-bytes", "65536", "-history", hist, "-json")
	if code != exitOK {
		t.Fatalf("exit %d\n%s\n%s", code, out, errOut)
	}
	var rep report
	if err := json.Unmarshal([]byte(out), &rep); err != nil {
		t.Fatalf("%v: %s", err, out)
	}
	t.Logf("%d ops, %d kills, outcomes %v, %d retried, %d replayed, %d transfers, longest recovery %.0f ms",
		rep.Ops, rep.Kills, rep.Outcomes, rep.Retried, rep.Replayed, rep.Transfers, rep.MaxRecoveryMS)
	if !rep.OK || len(rep.Violations) != 0 || !rep.VerifySound {
		t.Fatalf("report: %+v", rep)
	}
	// The final kill comes after the load, so there is always one more
	// than the load had.
	if rep.Kills < 6 || rep.Ops < 500 || rep.Outcomes[outcomeAcked] < 500 || rep.Accounts != 10 || rep.Transfers == 0 {
		t.Fatalf("the run did too little: %+v", rep)
	}
	if rep.Seed != 7 || rep.DataDir != "" || rep.HistoryWritten != hist {
		t.Fatalf("report: %+v", rep)
	}
	f, err := os.Open(hist)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	lines := 0
	sc := bufio.NewScanner(f)
	for sc.Scan() {
		var o Op
		if err := json.Unmarshal(sc.Bytes(), &o); err != nil || o.ID == "" || o.Outcome == "" || o.Attempts < 1 {
			t.Fatalf("history line %d: %v %s", lines+1, err, sc.Text())
		}
		lines++
	}
	if lines != rep.Ops {
		t.Fatalf("history has %d lines, the run %d operations", lines, rep.Ops)
	}
}

// A server that keeps nothing across a restart loses every acknowledged
// write; the check must say so, keep the directory and exit 1.
func TestCatchesLostWrites(t *testing.T) {
	args := func(dir string) []string {
		return []string{"-ledgerd", ledgerdBin, "-duration", "1500ms", "-clients", "2", "-rate", "0",
			"-kill-min", "700ms", "-kill-max", "700ms", "-dir", dir, "-env", "LEDGERD_DATA_DIR=", "-drain", "5s"}
	}
	dir := t.TempDir()
	code, out, errOut := runHistcheck(t, args(dir)...)
	if code != exitFailed {
		t.Fatalf("exit %d\n%s\n%s", code, out, errOut)
	}
	for _, want := range []string{"FAIL:", "but the ledger does not have it", "ledgerd verify after a clean stop: false",
		"data directory kept at " + dir, "... and"} {
		if !strings.Contains(out, want) {
			t.Errorf("output lacks %q:\n%s", want, out)
		}
	}

	code, out, errOut = runHistcheck(t, append(args(dir), "-json")...)
	var rep report
	if err := json.Unmarshal([]byte(out), &rep); code != exitFailed || err != nil {
		t.Fatalf("exit %d, %v\n%s\n%s", code, err, out, errOut)
	}
	joined := strings.Join(rep.Violations, "\n")
	for _, want := range []string{"but the ledger does not have it", "account hc-000 is missing", "was refused: ledgerd: not_found (HTTP 404): account hc-",
		"ledgerd verify after a clean stop: exit 3"} {
		if !strings.Contains(joined, want) {
			t.Errorf("no violation says %q", want)
		}
	}
	if rep.OK || rep.VerifySound || rep.DataDir != dir || rep.Outcomes[outcomeRefused] == 0 {
		t.Errorf("report: ok %v sound %v dir %q outcomes %v", rep.OK, rep.VerifySound, rep.DataDir, rep.Outcomes)
	}
}

func TestUsage(t *testing.T) {
	cases := [][]string{
		{},
		{"-ledgerd", ledgerdBin, "extra"},
		{"-ledgerd", ledgerdBin, "-duration", "0s"},
		{"-ledgerd", ledgerdBin, "-clients", "0"},
		{"-ledgerd", ledgerdBin, "-accounts", "1"},
		{"-ledgerd", ledgerdBin, "-rate", "-1"},
		{"-ledgerd", ledgerdBin, "-kill-min", "2s", "-kill-max", "1s"},
		{"-ledgerd", ledgerdBin, "-kill-min", "0s"},
		{"-ledgerd", ledgerdBin, "-abandon", "1.5"},
		{"-ledgerd", ledgerdBin, "-drain", "0s"},
		{"-ledgerd", ledgerdBin, "-seed", "x"},
		{"-ledgerd", ledgerdBin, "-env", "NOEQUALS"},
		{"-ledgerd", ledgerdBin, "-nope"},
	}
	for _, args := range cases {
		if code, _, errOut := runHistcheck(t, args...); code != exitUsage || errOut == "" {
			t.Errorf("%v: exit %d, stderr %q", args, code, errOut)
		}
	}
	if code, _, _ := runHistcheck(t, "-h"); code != exitOK {
		t.Errorf("-h: exit %d", code)
	}
}

func TestServerWillNotStart(t *testing.T) {
	code, _, errOut := runHistcheck(t, "-ledgerd", filepath.Join(t.TempDir(), "missing"), "-duration", "1s")
	if code != exitError || !strings.Contains(errOut, "start ") {
		t.Errorf("missing binary: exit %d, %s", code, errOut)
	}
	dir := t.TempDir()
	code, _, errOut = runHistcheck(t, "-ledgerd", ledgerdBin, "-duration", "1s", "-dir", dir, "-env", "LEDGERD_API_KEYS=short")
	if code != exitError || !strings.Contains(errOut, "exited before listening") || !strings.Contains(errOut, "data directory kept at "+dir) {
		t.Errorf("bad key: exit %d, %s", code, errOut)
	}
}

// A server that dies without being killed ends the run as an error, not
// as a crash the checker caused.
func TestServerExitsByItself(t *testing.T) {
	addr, err := freeAddr()
	if err != nil {
		t.Fatal(err)
	}
	srv := &server{bin: ledgerdBin, dir: t.TempDir(), addr: addr, key: "0123456789abcdef0123"}
	if err := srv.start(); err != nil {
		t.Fatal(err)
	}
	if gone, _ := srv.exited(); gone {
		t.Fatal("exited right after starting")
	}
	srv.cmd.Process.Signal(syscall.SIGTERM)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	err = killLoop(ctx, srv, rand.New(rand.NewPCG(1, 2)), 300*time.Millisecond, 300*time.Millisecond)
	if err == nil || !strings.Contains(err.Error(), "exited by itself") {
		t.Fatalf("killLoop: %v", err)
	}
	if err := srv.kill(); err == nil {
		t.Fatal("kill of a stopped server succeeded")
	}
}

// stop and verify on a directory a clean stop left behind.
func TestStopAndVerify(t *testing.T) {
	addr, err := freeAddr()
	if err != nil {
		t.Fatal(err)
	}
	srv := &server{bin: ledgerdBin, dir: t.TempDir(), addr: addr, key: "0123456789abcdef0123"}
	if err := srv.stop(); err != nil {
		t.Fatalf("stop with nothing running: %v", err)
	}
	if err := srv.start(); err != nil {
		t.Fatal(err)
	}
	if err := srv.stop(); err != nil {
		t.Fatal(err)
	}
	sound, out, err := srv.verify()
	if err != nil || !sound {
		t.Fatalf("verify: %v %v %s", sound, err, out)
	}
	srv.bin = filepath.Join(t.TempDir(), "missing")
	if _, _, err := srv.verify(); err == nil {
		t.Fatal("verify with a missing binary succeeded")
	}
}
