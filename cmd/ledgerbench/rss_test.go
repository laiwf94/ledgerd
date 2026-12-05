package main

import (
	"os"
	"runtime"
	"strings"
	"testing"
	"time"
)

func TestReadRSS(t *testing.T) {
	status := "Name:\tledgerd\nVmPeak:\t  900000 kB\nVmHWM:\t   20480 kB\nVmRSS:\t   10240 kB\nThreads:\t9\n"
	rss, hwm, err := readRSS([]byte(status))
	if err != nil || rss != 10240*1024 || hwm != 20480*1024 {
		t.Fatalf("rss %d hwm %d err %v", rss, hwm, err)
	}
	for _, bad := range []string{
		"Name:\tx\n",
		"VmHWM:\t1 kB\n",
		"VmHWM:\t1 kB\nVmRSS:\t1 MB\n",
		"VmHWM:\t1 kB\nVmRSS:\tlots kB\n",
	} {
		if _, _, err := readRSS([]byte(bad)); err == nil {
			t.Fatalf("%q accepted", bad)
		}
	}
}

func TestSampleOwnRSS(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("reads /proc")
	}
	s, err := StartRSS(os.Getpid(), 5*time.Millisecond)
	if err != nil {
		t.Fatal(err)
	}
	// Touch 64 MiB so the samples see it.
	buf := make([]byte, 64<<20)
	for i := 0; i < len(buf); i += 4096 {
		buf[i] = 1
	}
	time.Sleep(50 * time.Millisecond)
	runtime.KeepAlive(buf)
	peak, end, hwm, err := s.Stop()
	if err != nil {
		t.Fatal(err)
	}
	if peak < 64<<20 || end == 0 || hwm < peak {
		t.Fatalf("peak %d end %d hwm %d", peak, end, hwm)
	}
	if _, err := StartRSS(1<<30, time.Second); err == nil || !strings.Contains(err.Error(), "read memory") {
		t.Fatalf("missing process: %v", err)
	}
}
