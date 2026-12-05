package main

import (
	"bufio"
	"bytes"
	"errors"
	"fmt"
	"os"
	"strconv"
	"sync"
	"time"
)

// RSSSampler watches the resident memory of a process on Linux by reading
// /proc/<pid>/status, keeping the largest and the latest value seen and
// the kernel's own high-water mark (VmHWM), which also catches peaks
// between samples.
type RSSSampler struct {
	pid  int
	stop chan struct{}
	done chan struct{}

	mu        sync.Mutex
	peak, end uint64
	hwm       uint64
	err       error
}

// readRSS returns VmRSS and VmHWM in bytes from a /proc status file.
func readRSS(status []byte) (rss, hwm uint64, err error) {
	sc := bufio.NewScanner(bytes.NewReader(status))
	found := 0
	for sc.Scan() {
		line := sc.Bytes()
		var dst *uint64
		switch {
		case bytes.HasPrefix(line, []byte("VmRSS:")):
			dst = &rss
		case bytes.HasPrefix(line, []byte("VmHWM:")):
			dst = &hwm
		default:
			continue
		}
		f := bytes.Fields(line)
		if len(f) != 3 || string(f[2]) != "kB" {
			return 0, 0, fmt.Errorf("unexpected line %q", line)
		}
		kb, err := strconv.ParseUint(string(f[1]), 10, 64)
		if err != nil {
			return 0, 0, fmt.Errorf("unexpected line %q", line)
		}
		*dst = kb * 1024
		found++
	}
	if found != 2 {
		return 0, 0, errors.New("no VmRSS and VmHWM lines")
	}
	return rss, hwm, nil
}

func sampleRSS(pid int) (rss, hwm uint64, err error) {
	b, err := os.ReadFile("/proc/" + strconv.Itoa(pid) + "/status")
	if err != nil {
		return 0, 0, err
	}
	return readRSS(b)
}

// StartRSS takes a first sample at once, so a wrong pid fails before the
// run, and then one every interval until Stop.
func StartRSS(pid int, every time.Duration) (*RSSSampler, error) {
	rss, hwm, err := sampleRSS(pid)
	if err != nil {
		return nil, fmt.Errorf("read memory of process %d: %w", pid, err)
	}
	s := &RSSSampler{pid: pid, stop: make(chan struct{}), done: make(chan struct{}), peak: rss, end: rss, hwm: hwm}
	go func() {
		defer close(s.done)
		tick := time.NewTicker(every)
		defer tick.Stop()
		for {
			select {
			case <-s.stop:
				s.sample()
				return
			case <-tick.C:
				s.sample()
			}
		}
	}()
	return s, nil
}

func (s *RSSSampler) sample() {
	rss, hwm, err := sampleRSS(s.pid)
	s.mu.Lock()
	defer s.mu.Unlock()
	if err != nil {
		if s.err == nil {
			s.err = err
		}
		return
	}
	s.end = rss
	s.peak = max(s.peak, rss)
	s.hwm = max(s.hwm, hwm)
}

// Stop takes a last sample and returns the largest sample, the last one
// and the kernel's high-water mark, in bytes. The error is the first
// failed read, such as the process having exited.
func (s *RSSSampler) Stop() (peak, end, hwm uint64, err error) {
	close(s.stop)
	<-s.done
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.peak, s.end, s.hwm, s.err
}
