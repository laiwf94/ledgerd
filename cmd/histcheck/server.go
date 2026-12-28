package main

import (
	"bufio"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"strings"
	"sync"
	"syscall"
	"time"
)

// startTimeout is how long a server may take to recover and listen.
const startTimeout = 2 * time.Minute

// server runs ledgerd as a child process on a fixed address and data
// directory, so it can be killed and started again in its place.
type server struct {
	bin  string
	dir  string
	addr string
	key  string
	env  []string // extra variables, after the defaults so they win

	mu       sync.Mutex
	cmd      *exec.Cmd
	done     chan error
	tail     *tail
	starts   int
	kills    int
	recovers []time.Duration // how long each restart took to listen
}

// tail keeps the last lines a process printed, for error reports.
type tail struct {
	mu    sync.Mutex
	lines []string
}

const tailLines = 40

func (t *tail) add(line string) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.lines = append(t.lines, line)
	if len(t.lines) > tailLines {
		t.lines = t.lines[len(t.lines)-tailLines:]
	}
}

func (t *tail) String() string {
	t.mu.Lock()
	defer t.mu.Unlock()
	return strings.Join(t.lines, "\n")
}

// environ is the child's environment: ours without any LEDGERD_ variable,
// then the server's settings, then the caller's.
func (s *server) environ() []string {
	var env []string
	for _, kv := range os.Environ() {
		if !strings.HasPrefix(kv, "LEDGERD_") {
			env = append(env, kv)
		}
	}
	env = append(env,
		"LEDGERD_ADDR="+s.addr,
		"LEDGERD_DATA_DIR="+s.dir,
		"LEDGERD_API_KEYS="+s.key,
		"LEDGERD_ADMIN_TOKEN=", // admin endpoints answer loopback clients
		"LEDGERD_LOG_LEVEL=info",
	)
	return append(env, s.env...)
}

// start runs a new server process and waits until it listens. A port the
// killed process held can take a moment to be free again, so a start that
// fails to bind is tried again.
func (s *server) start() error {
	deadline := time.Now().Add(startTimeout)
	for {
		err := s.startOnce(deadline)
		if err == nil || !strings.Contains(err.Error(), "address already in use") || time.Now().After(deadline) {
			return err
		}
		time.Sleep(100 * time.Millisecond)
	}
}

func (s *server) startOnce(deadline time.Time) error {
	began := time.Now()
	cmd := exec.Command(s.bin)
	cmd.Env = s.environ()
	out, err := cmd.StdoutPipe()
	if err != nil {
		return err
	}
	errOut, err := cmd.StderrPipe()
	if err != nil {
		return err
	}
	if err := cmd.Start(); err != nil {
		return fmt.Errorf("start %s: %w", s.bin, err)
	}
	t := &tail{}
	listening := make(chan struct{})
	var drained sync.WaitGroup
	drained.Add(2)
	go func() {
		defer drained.Done()
		sc := bufio.NewScanner(out)
		sc.Buffer(make([]byte, 64<<10), 1<<20)
		signalled := false
		for sc.Scan() {
			t.add(sc.Text())
			var line struct {
				Msg string `json:"msg"`
			}
			if !signalled && json.Unmarshal(sc.Bytes(), &line) == nil && line.Msg == "listening" {
				close(listening)
				signalled = true
			}
		}
		io.Copy(io.Discard, out)
	}()
	go func() {
		defer drained.Done()
		sc := bufio.NewScanner(errOut)
		sc.Buffer(make([]byte, 64<<10), 1<<20)
		for sc.Scan() {
			t.add(sc.Text())
		}
		io.Copy(io.Discard, errOut)
	}()
	done := make(chan error, 1)
	go func() {
		// Wait closes the pipes, so read them to the end first.
		drained.Wait()
		done <- cmd.Wait()
	}()
	select {
	case <-listening:
	case err := <-done:
		return fmt.Errorf("ledgerd exited before listening (%v):\n%s", err, t)
	case <-time.After(time.Until(deadline)):
		cmd.Process.Kill()
		<-done
		return fmt.Errorf("ledgerd did not listen within %v:\n%s", startTimeout, t)
	}
	s.mu.Lock()
	s.cmd, s.done, s.tail = cmd, done, t
	if s.starts > 0 {
		s.recovers = append(s.recovers, time.Since(began))
	}
	s.starts++
	s.mu.Unlock()
	return nil
}

// kill sends SIGKILL and waits for the process to go.
func (s *server) kill() error {
	s.mu.Lock()
	cmd, done := s.cmd, s.done
	s.mu.Unlock()
	if cmd == nil {
		return errors.New("no server running")
	}
	if err := cmd.Process.Signal(syscall.SIGKILL); err != nil {
		return err
	}
	<-done
	s.mu.Lock()
	s.cmd, s.done = nil, nil
	s.kills++
	s.mu.Unlock()
	return nil
}

// exited reports whether the running server stopped by itself, and how.
func (s *server) exited() (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.done == nil {
		return false, nil
	}
	select {
	case err := <-s.done:
		s.done <- err
		return true, err
	default:
		return false, nil
	}
}

// stop sends SIGTERM and requires a clean exit.
func (s *server) stop() error {
	s.mu.Lock()
	cmd, done, t := s.cmd, s.done, s.tail
	s.mu.Unlock()
	if cmd == nil {
		return nil
	}
	if err := cmd.Process.Signal(syscall.SIGTERM); err != nil {
		return err
	}
	var err error
	select {
	case err = <-done:
	case <-time.After(time.Minute):
		cmd.Process.Kill()
		<-done
		err = errors.New("did not stop within a minute")
	}
	s.mu.Lock()
	s.cmd, s.done = nil, nil
	s.mu.Unlock()
	if err != nil {
		return fmt.Errorf("ledgerd did not exit cleanly: %v\n%s", err, t)
	}
	return nil
}

// verify runs "ledgerd verify -json" on the stopped server's directory. A
// cleanly stopped server's directory must be sound (exit 0); damaged (1),
// repairable (2) and unreadable (3) all fail the run. An error means the
// command could not be run at all.
func (s *server) verify() (bool, string, error) {
	cmd := exec.Command(s.bin, "verify", "-json", s.dir)
	cmd.Env = s.environ()
	out, err := cmd.CombinedOutput()
	var ee *exec.ExitError
	switch {
	case err == nil:
		return true, string(out), nil
	case errors.As(err, &ee):
		return false, fmt.Sprintf("exit %d: %s", ee.ExitCode(), out), nil
	}
	return false, string(out), fmt.Errorf("ledgerd verify: %v", err)
}
