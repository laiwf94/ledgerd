//go:build unix

package metrics

import (
	"bytes"
	"os"
	"strconv"
	"syscall"
)

// cpuSeconds is the user and system CPU time the process has used.
func cpuSeconds() (float64, bool) {
	var ru syscall.Rusage
	if err := syscall.Getrusage(syscall.RUSAGE_SELF, &ru); err != nil {
		return 0, false
	}
	tv := func(t syscall.Timeval) float64 { return float64(t.Sec) + float64(t.Usec)/1e6 }
	return tv(ru.Utime) + tv(ru.Stime), true
}

// residentBytes is the process's resident memory now, from
// /proc/self/statm (its second field, in pages). Systems without /proc
// report none: getrusage only gives the peak.
func residentBytes() (float64, bool) {
	b, err := os.ReadFile("/proc/self/statm")
	if err != nil {
		return 0, false
	}
	return parseStatm(b, os.Getpagesize())
}

// parseStatm reads the resident page count from the contents of
// /proc/self/statm ("size resident shared text lib data dt").
func parseStatm(b []byte, pageSize int) (float64, bool) {
	f := bytes.Fields(b)
	if len(f) < 2 {
		return 0, false
	}
	pages, err := strconv.ParseUint(string(f[1]), 10, 64)
	if err != nil {
		return 0, false
	}
	return float64(pages) * float64(pageSize), true
}
