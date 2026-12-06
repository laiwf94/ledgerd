package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net"
	"net/url"
	"os/exec"
	"strconv"
	"strings"
	"time"
)

// Readier is a target that can say when it is ready to serve, which is
// how a cold start is timed.
type Readier interface {
	Ready(ctx context.Context) error
}

// ContainerSpec is a target to run in Docker on the machine the generator
// runs on.
type ContainerSpec struct {
	Image string
	// Flags go to docker run before the image (--env=K=V, --network=host,
	// --memory=1g), one argument each.
	Flags []string
	// Args go after the image, to its entry point.
	Args []string
	// Port, when not 0, is the container port published on a free port of
	// 127.0.0.1.
	Port int
}

// Container is a started container.
type Container struct {
	ID       string
	Image    string // the image as given
	ImageID  string
	HostPort int // 0 when no port was published
	// PID is the container's main process as the host sees it.
	PID int
	// Launched is when docker run was invoked, by the generator's clock;
	// Started is when the container's process started, by Docker's.
	Launched, Started time.Time
	// ImageBytes is the uncompressed size of all the image's layers, from
	// docker image history.
	ImageBytes int64
}

// dockerCLI runs the docker command line client.
type dockerCLI struct {
	// exec runs docker with the arguments and returns its standard output;
	// tests replace it.
	exec func(ctx context.Context, args ...string) ([]byte, error)
}

func newDockerCLI() *dockerCLI {
	return &dockerCLI{exec: func(ctx context.Context, args ...string) ([]byte, error) {
		cmd := exec.CommandContext(ctx, "docker", args...)
		var stderr bytes.Buffer
		cmd.Stderr = &stderr
		out, err := cmd.Output()
		if err != nil {
			msg := strings.TrimSpace(stderr.String())
			if msg == "" {
				return nil, fmt.Errorf("docker %s: %w", args[0], err)
			}
			return nil, fmt.Errorf("docker %s: %w: %s", args[0], err, msg)
		}
		return out, nil
	}}
}

// freePort asks the kernel for a free port on 127.0.0.1.
func freePort() (int, error) {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return 0, err
	}
	defer l.Close()
	return l.Addr().(*net.TCPAddr).Port, nil
}

// Start runs the container detached and reads back its process, start
// time and image size. A container that started but could not be
// inspected is removed before the error is returned.
func (d *dockerCLI) Start(ctx context.Context, spec ContainerSpec) (*Container, error) {
	if spec.Image == "" {
		return nil, errors.New("no image")
	}
	c := &Container{Image: spec.Image}
	args := []string{"run", "--detach"}
	if spec.Port != 0 {
		p, err := freePort()
		if err != nil {
			return nil, err
		}
		c.HostPort = p
		args = append(args, "--publish=127.0.0.1:"+strconv.Itoa(p)+":"+strconv.Itoa(spec.Port))
	}
	args = append(args, spec.Flags...)
	args = append(args, spec.Image)
	args = append(args, spec.Args...)
	c.Launched = time.Now()
	out, err := d.exec(ctx, args...)
	if err != nil {
		return nil, err
	}
	lines := strings.Fields(string(out))
	if len(lines) == 0 {
		return nil, errors.New("docker run printed no container ID")
	}
	c.ID = lines[len(lines)-1]
	if err := d.inspect(ctx, c); err != nil {
		d.Remove(context.WithoutCancel(ctx), c.ID)
		return nil, err
	}
	return c, nil
}

func (d *dockerCLI) inspect(ctx context.Context, c *Container) error {
	out, err := d.exec(ctx, "container", "inspect", "--format", "{{.State.Pid}} {{.State.StartedAt}} {{.Image}}", c.ID)
	if err != nil {
		return err
	}
	f := strings.Fields(string(out))
	if len(f) != 3 {
		return fmt.Errorf("unexpected container inspect output %q", out)
	}
	if c.PID, err = strconv.Atoi(f[0]); err != nil || c.PID <= 0 {
		return fmt.Errorf("container %s has no running process (pid %q); it may have exited at once", short(c.ID), f[0])
	}
	if c.Started, err = time.Parse(time.RFC3339Nano, f[1]); err != nil {
		return fmt.Errorf("container start time %q: %w", f[1], err)
	}
	c.ImageID = f[2]
	out, err = d.exec(ctx, "image", "history", "--no-trunc", "--human=false", "--format", "{{.Size}}", c.ImageID)
	if err != nil {
		return err
	}
	c.ImageBytes, err = sumLayerSizes(out)
	return err
}

// sumLayerSizes adds up the layer sizes docker image history prints, one
// a line in bytes. They are the uncompressed sizes under both of Docker's
// image stores, where docker image inspect's Size is that total with the
// classic store but adds the compressed blobs with the containerd one.
func sumLayerSizes(out []byte) (int64, error) {
	var total int64
	for _, f := range strings.Fields(string(out)) {
		n, err := strconv.ParseInt(f, 10, 64)
		if err != nil || n < 0 {
			return 0, fmt.Errorf("unexpected layer size %q in docker image history", f)
		}
		total += n
	}
	if total <= 0 {
		return 0, fmt.Errorf("docker image history gave no layer sizes (%q)", strings.TrimSpace(string(out)))
	}
	return total, nil
}

// Logs returns the end of the container's output, for an error message.
func (d *dockerCLI) Logs(ctx context.Context, id string) string {
	out, err := d.exec(ctx, "logs", "--tail", "20", id)
	if err != nil {
		return ""
	}
	return strings.TrimSpace(string(out))
}

// Remove stops and deletes the container and its anonymous volumes.
func (d *dockerCLI) Remove(ctx context.Context, id string) error {
	_, err := d.exec(ctx, "rm", "--force", "--volumes", id)
	return err
}

func short(id string) string {
	if len(id) > 12 {
		return id[:12]
	}
	return id
}

// withPort returns base with its port replaced and its host set to
// 127.0.0.1, where a published port listens.
func withPort(base string, port int) (string, error) {
	u, err := url.Parse(base)
	if err != nil {
		return "", err
	}
	u.Host = net.JoinHostPort("127.0.0.1", strconv.Itoa(port))
	return u.String(), nil
}

// WaitReady asks r every interval until it answers nil and returns when
// that answer arrived. Each try may take at most interval*10, so a
// connection accepted by a proxy in front of a server not yet listening
// does not hold the clock.
func WaitReady(ctx context.Context, r Readier, every, limit time.Duration) (time.Time, error) {
	ctx, cancel := context.WithTimeout(ctx, limit)
	defer cancel()
	tick := time.NewTicker(every)
	defer tick.Stop()
	var last error
	for {
		try, cancelTry := context.WithTimeout(ctx, every*10)
		err := r.Ready(try)
		cancelTry()
		if err == nil {
			return time.Now(), nil
		}
		last = err
		select {
		case <-ctx.Done():
			return time.Time{}, fmt.Errorf("not ready after %s: %w", limit, last)
		case <-tick.C:
		}
	}
}

// ContainerReport describes the container a run measured.
type ContainerReport struct {
	Image      string `json:"image"`
	ImageID    string `json:"image_id"`
	ImageBytes int64  `json:"image_bytes"`
	// LaunchToReadySeconds runs from invoking docker run to the first
	// ready answer, so it includes creating the container;
	// StartToReadySeconds runs from when Docker started the process.
	LaunchToReadySeconds float64 `json:"launch_to_ready_seconds"`
	StartToReadySeconds  float64 `json:"start_to_ready_seconds"`
	PID                  int     `json:"pid"`
}
