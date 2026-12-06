package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// fakeDocker answers the docker commands the harness runs and records
// them.
type fakeDocker struct {
	mu      sync.Mutex
	calls   [][]string
	pid     int
	started time.Time
	fail    map[string]error // by first argument
	runOut  string
}

func (f *fakeDocker) cli() *dockerCLI {
	return &dockerCLI{exec: func(ctx context.Context, args ...string) ([]byte, error) {
		f.mu.Lock()
		defer f.mu.Unlock()
		f.calls = append(f.calls, args)
		if err := f.fail[args[0]]; err != nil {
			return nil, err
		}
		switch {
		case args[0] == "run":
			if f.runOut != "" {
				return []byte(f.runOut), nil
			}
			return []byte("Unable to find image locally\nabc123def4567890\n"), nil
		case args[0] == "container" && args[1] == "inspect":
			return fmt.Appendf(nil, "%d %s sha256:feed\n", f.pid, f.started.Format(time.RFC3339Nano)), nil
		case args[0] == "image" && args[1] == "history":
			return []byte("0\n12300000\n0\n7000000\n"), nil
		case args[0] == "logs":
			return []byte("listening\nfailed: disk full\n"), nil
		case args[0] == "rm":
			return nil, nil
		}
		return nil, fmt.Errorf("unexpected docker %v", args)
	}}
}

func (f *fakeDocker) commands() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	var out []string
	for _, c := range f.calls {
		out = append(out, strings.Join(c, " "))
	}
	return out
}

func TestDockerStart(t *testing.T) {
	started := time.Date(2026, 12, 5, 10, 0, 0, 123456789, time.UTC)
	f := &fakeDocker{pid: 4242, started: started}
	c, err := f.cli().Start(context.Background(), ContainerSpec{Image: "img:1", Flags: []string{"--env=A=b", "--memory=1g"}, Args: []string{"serve", "--x"}, Port: 3068})
	if err != nil {
		t.Fatal(err)
	}
	if c.ID != "abc123def4567890" || c.PID != 4242 || !c.Started.Equal(started) || c.ImageID != "sha256:feed" || c.ImageBytes != 19300000 || c.HostPort == 0 || c.Launched.IsZero() {
		t.Fatalf("container %+v", c)
	}
	cmds := f.commands()
	want := "run --detach --publish=127.0.0.1:" + strconv.Itoa(c.HostPort) + ":3068 --env=A=b --memory=1g img:1 serve --x"
	if len(cmds) != 3 || cmds[0] != want || cmds[1] != "container inspect --format {{.State.Pid}} {{.State.StartedAt}} {{.Image}} abc123def4567890" ||
		cmds[2] != "image history --no-trunc --human=false --format {{.Size}} sha256:feed" {
		t.Fatalf("commands %q", cmds)
	}
	// Without a port nothing is published.
	f2 := &fakeDocker{pid: 1, started: started}
	c, err = f2.cli().Start(context.Background(), ContainerSpec{Image: "img:1"})
	if err != nil || c.HostPort != 0 || f2.commands()[0] != "run --detach img:1" {
		t.Fatalf("%+v %v %q", c, err, f2.commands())
	}
}

func TestDockerStartFailures(t *testing.T) {
	ctx := context.Background()
	if _, err := (&fakeDocker{}).cli().Start(ctx, ContainerSpec{}); err == nil {
		t.Fatal("started without an image")
	}
	f := &fakeDocker{fail: map[string]error{"run": errors.New("no such image")}}
	if _, err := f.cli().Start(ctx, ContainerSpec{Image: "x"}); err == nil || len(f.commands()) != 1 {
		t.Fatalf("%v %q", err, f.commands())
	}
	f = &fakeDocker{runOut: "\n"}
	if _, err := f.cli().Start(ctx, ContainerSpec{Image: "x"}); err == nil || !strings.Contains(err.Error(), "no container ID") {
		t.Fatal(err)
	}
	// A container whose process exited at once is removed.
	f = &fakeDocker{pid: 0, started: time.Now()}
	_, err := f.cli().Start(ctx, ContainerSpec{Image: "x"})
	cmds := f.commands()
	if err == nil || !strings.Contains(err.Error(), "exited at once") || cmds[len(cmds)-1] != "rm --force --volumes abc123def4567890" {
		t.Fatalf("%v %q", err, cmds)
	}
	f = &fakeDocker{pid: 7, started: time.Now(), fail: map[string]error{"image": errors.New("gone")}}
	_, err = f.cli().Start(ctx, ContainerSpec{Image: "x"})
	cmds = f.commands()
	if err == nil || cmds[len(cmds)-1] != "rm --force --volumes abc123def4567890" {
		t.Fatalf("%v %q", err, cmds)
	}
}

func TestDockerCLIReportsStderr(t *testing.T) {
	if _, err := exec.LookPath("sh"); err != nil {
		t.Skip("no sh")
	}
	dir := t.TempDir()
	script := "#!/bin/sh\necho \"bad flag $1\" >&2\nexit 3\n"
	if err := os.WriteFile(dir+"/docker", []byte(script), 0o755); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", dir)
	_, err := newDockerCLI().exec(context.Background(), "run", "x")
	if err == nil || !strings.Contains(err.Error(), "docker run") || !strings.Contains(err.Error(), "bad flag run") {
		t.Fatal(err)
	}
}

// readyAfter is ready from its nth question on.
type readyAfter struct {
	n     int64
	asked atomic.Int64
}

func (r *readyAfter) Ready(ctx context.Context) error {
	if r.asked.Add(1) < r.n {
		return errors.New("connection refused")
	}
	return nil
}

func TestWaitReady(t *testing.T) {
	r := &readyAfter{n: 5}
	began := time.Now()
	at, err := WaitReady(context.Background(), r, time.Millisecond, time.Second)
	if err != nil || r.asked.Load() != 5 || at.Before(began) {
		t.Fatalf("%v asked %d", err, r.asked.Load())
	}
	never := &readyAfter{n: 1 << 40}
	_, err = WaitReady(context.Background(), never, time.Millisecond, 30*time.Millisecond)
	if err == nil || !strings.Contains(err.Error(), "not ready after 30ms: connection refused") {
		t.Fatal(err)
	}
}

func TestWithPort(t *testing.T) {
	got, err := withPort("http://localhost:8080/base", 41234)
	if err != nil || got != "http://127.0.0.1:41234/base" {
		t.Fatalf("%q %v", got, err)
	}
}

func TestBenchContainer(t *testing.T) {
	base := startLedgerd(t)
	pid := 1
	if runtime.GOOS == "linux" {
		pid = os.Getpid()
	}
	started := time.Now()
	f := &fakeDocker{pid: pid, started: started}
	o, err := parseFlags([]string{"-url", base, "-key", benchKey, "-docker", "ledgerd:test", "-docker-flag=--env=X=1",
		"-rate", "200", "-duration", "200ms", "-warmup", "0s", "-workers", "4", "-accounts", "10"}, &bytes.Buffer{})
	if err != nil {
		t.Fatal(err)
	}
	wl, _ := NewWorkload(o.workload, o.wl)
	var log bytes.Buffer
	rep, err := benchContainer(context.Background(), o, f.cli(), wl, &log)
	if err != nil {
		t.Fatalf("%v\n%s", err, &log)
	}
	c := rep.Container
	if c == nil || c.Image != "ledgerd:test" || c.ImageBytes != 19300000 || c.PID != pid || c.LaunchToReadySeconds <= 0 ||
		c.StartToReadySeconds < c.LaunchToReadySeconds || rep.Completed != 40 {
		t.Fatalf("report %+v container %+v", rep, c)
	}
	if runtime.GOOS == "linux" && (rep.RSS == nil || rep.RSS.PID != pid || rep.RSS.PeakBytes == 0) {
		t.Fatalf("rss %+v", rep.RSS)
	}
	cmds := f.commands()
	if cmds[0] != "run --detach --env=X=1 ledgerd:test" || cmds[len(cmds)-1] != "rm --force --volumes abc123def4567890" {
		t.Fatalf("commands %q", cmds)
	}
	var text bytes.Buffer
	rep.WriteText(&text)
	if !strings.Contains(text.String(), "container  image ledgerd:test 18.4 MiB, ready ") {
		t.Fatal(text.String())
	}
	b, _ := json.Marshal(rep)
	if !strings.Contains(string(b), `"container":{"image":"ledgerd:test","image_id":"sha256:feed","image_bytes":19300000`) {
		t.Fatalf("%s", b)
	}
}

func TestBenchContainerNeverReady(t *testing.T) {
	// A port nothing listens on: the run gives up after -ready-timeout,
	// shows the container's last output and still removes it.
	l, _ := net.Listen("tcp", "127.0.0.1:0")
	addr := l.Addr().String()
	l.Close()
	f := &fakeDocker{pid: 1, started: time.Now()}
	o, err := parseFlags([]string{"-url", "http://" + addr, "-key", benchKey, "-docker", "x", "-ready-timeout", "50ms"}, &bytes.Buffer{})
	if err != nil {
		t.Fatal(err)
	}
	wl, _ := NewWorkload(o.workload, o.wl)
	_, err = benchContainer(context.Background(), o, f.cli(), wl, &bytes.Buffer{})
	cmds := f.commands()
	if err == nil || !strings.Contains(err.Error(), "not ready after 50ms") || !strings.Contains(err.Error(), "failed: disk full") ||
		cmds[len(cmds)-1] != "rm --force --volumes abc123def4567890" {
		t.Fatalf("%v %q", err, cmds)
	}
	// The same when the run itself fails: the container is removed.
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/readyz" {
			return
		}
		w.WriteHeader(http.StatusForbidden)
	}))
	defer srv.Close()
	f = &fakeDocker{pid: 1, started: time.Now()}
	o, _ = parseFlags([]string{"-url", srv.URL, "-key", benchKey, "-docker", "x"}, &bytes.Buffer{})
	_, err = benchContainer(context.Background(), o, f.cli(), wl, &bytes.Buffer{})
	cmds = f.commands()
	if err == nil || !strings.Contains(err.Error(), "403") || cmds[len(cmds)-1] != "rm --force --volumes abc123def4567890" {
		t.Fatalf("%v %q", err, cmds)
	}
}

func TestDockerFlags(t *testing.T) {
	bad := map[string][]string{
		"-pid and -docker":         {"-key", "k", "-docker", "img", "-pid", "5"},
		"need -docker":             {"-key", "k", "-docker-port", "80"},
		"-docker-port must":        {"-key", "k", "-docker", "img", "-docker-port", "70000"},
		"-ready-timeout must":      {"-key", "k", "-docker", "img", "-ready-timeout", "0s"},
		"ledger name":              {"-target", "formance", "-ledger", "has space"},
		"unknown target \"other\"": {"-target", "other"},
	}
	for want, args := range bad {
		var stdout, stderr bytes.Buffer
		if code := run(context.Background(), args, &stdout, &stderr); code != 2 || !strings.Contains(stderr.String(), want) {
			t.Fatalf("%v: exit %d, stderr %q, want %q", args, code, &stderr, want)
		}
	}
	t.Setenv("LEDGERD_API_KEY", "")
	o, err := parseFlags([]string{"-target", "formance", "-docker", "img", "-docker-flag=--env=A=1", "-docker-flag", "--network=host",
		"-docker-arg", "serve", "-docker-port", "3068"}, &bytes.Buffer{})
	if err != nil {
		t.Fatal(err)
	}
	if o.key != "" || o.ledger != "ledgerbench" || o.docker.Image != "img" || !slices.Equal(o.docker.Flags, []string{"--env=A=1", "--network=host"}) ||
		!slices.Equal(o.docker.Args, []string{"serve"}) || o.docker.Port != 3068 || o.readyTimeout != time.Minute {
		t.Fatalf("%+v", o)
	}
}

// TestRealContainer runs ledgerbench against an image in a real Docker
// daemon. It needs LEDGERBENCH_TEST_IMAGE, a ledgerd image built from
// this repository's Dockerfile.
func TestRealContainer(t *testing.T) {
	image := os.Getenv("LEDGERBENCH_TEST_IMAGE")
	if image == "" {
		t.Skip("set LEDGERBENCH_TEST_IMAGE to a ledgerd image to run against Docker")
	}
	var stdout, stderr bytes.Buffer
	out := t.TempDir() + "/r.json"
	args := []string{"-docker", image, "-docker-port", "8080", "-docker-flag=--env=LEDGERD_API_KEYS=" + benchKey, "-key", benchKey,
		"-rate", "500", "-duration", "1s", "-warmup", "0s", "-accounts", "100", "-json", out}
	if code := run(context.Background(), args, &stdout, &stderr); code != 0 {
		t.Fatalf("exit %d\n%s\n%s", code, &stdout, &stderr)
	}
	b, _ := os.ReadFile(out)
	var rep Report
	json.Unmarshal(b, &rep)
	if rep.Completed != 500 || rep.Container == nil || rep.Container.ImageBytes <= 0 || rep.RSS == nil || rep.RSS.PeakBytes == 0 {
		t.Fatalf("%s", b)
	}
	t.Logf("%s", &stdout)
}

func TestSumLayerSizes(t *testing.T) {
	// The ledgerd image's layers as docker image history printed them
	// with the containerd image store, where docker image inspect said
	// 19284333 because it adds the compressed blobs.
	n, err := sumLayerSizes([]byte("0\n0\n0\n0\n0\n8192\n9191424\n319488\n16384\n12288\n8192\n12288\n16384\n12288\n4096\n151552\n4235264\n86016\n581632\n"))
	if err != nil || n != 14655488 {
		t.Fatalf("%d %v", n, err)
	}
	for _, bad := range []string{"", "0\n0\n", "12 MB\n", "-5\n10\n", "1e6\n"} {
		if n, err := sumLayerSizes([]byte(bad)); err == nil {
			t.Errorf("%q: got %d, want an error", bad, n)
		}
	}
}
