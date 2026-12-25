package metrics

import (
	"bytes"
	"runtime"
	"strconv"
	"strings"
	"testing"
	"time"
)

// scrape renders reg and returns each unlabelled series' value by name.
func scrape(t *testing.T, reg *Registry) (map[string]float64, string) {
	t.Helper()
	var out bytes.Buffer
	if err := reg.Write(&out); err != nil {
		t.Fatal(err)
	}
	vals := map[string]float64{}
	for _, line := range strings.Split(out.String(), "\n") {
		if line == "" || line[0] == '#' {
			continue
		}
		name, v, ok := strings.Cut(line, " ")
		if !ok {
			t.Fatalf("bad line %q", line)
		}
		f, err := strconv.ParseFloat(v, 64)
		if err != nil {
			t.Fatalf("line %q: %v", line, err)
		}
		vals[name] = f
	}
	return vals, out.String()
}

func TestRegisterProcess(t *testing.T) {
	reg := New()
	start := time.Unix(1798163200, 250_000_000)
	reg.RegisterProcess(start)

	// Work for the counters to see: CPU time and garbage collections.
	sink := 0
	for i := 0; i < 2_000_000; i++ {
		sink += i % 7
	}
	runtime.GC()
	time.Sleep(runtimeSampleAge)
	v, text := scrape(t, reg)
	if sink < 0 {
		t.Fatal("unreachable")
	}

	if v["process_start_time_seconds"] != 1798163200.25 {
		t.Fatalf("process_start_time_seconds = %v", v["process_start_time_seconds"])
	}
	if v["go_goroutines"] < 1 {
		t.Fatalf("go_goroutines = %v", v["go_goroutines"])
	}
	heap, sys := v["go_memstats_heap_inuse_bytes"], v["go_memstats_sys_bytes"]
	if heap <= 0 || sys < heap {
		t.Fatalf("heap in use %v, from the system %v", heap, sys)
	}
	if v["go_gc_cycles_total"] < 1 {
		t.Fatalf("go_gc_cycles_total = %v after runtime.GC", v["go_gc_cycles_total"])
	}
	for _, typed := range []string{"# TYPE go_gc_cycles_total counter", "# TYPE go_goroutines gauge", "# TYPE process_start_time_seconds gauge"} {
		if !strings.Contains(text, typed) {
			t.Errorf("no %q in\n%s", typed, text)
		}
	}
	if runtime.GOOS == "linux" || runtime.GOOS == "darwin" {
		cpu, ok := v["process_cpu_seconds_total"]
		if !ok || cpu <= 0 {
			t.Fatalf("process_cpu_seconds_total = %v (%v)", cpu, ok)
		}
		if !strings.Contains(text, "# TYPE process_cpu_seconds_total counter") {
			t.Error("process_cpu_seconds_total is not a counter")
		}
	}
	if runtime.GOOS == "linux" {
		rss, ok := v["process_resident_memory_bytes"]
		// The runtime holds at least the heap in use, most of it touched.
		if !ok || rss < heap/2 || rss > 64*sys {
			t.Fatalf("process_resident_memory_bytes = %v (%v), heap in use %v, from the system %v", rss, ok, heap, sys)
		}
	}

	// GC cycles only grow, and a fresh reading follows a collection.
	runtime.GC()
	time.Sleep(runtimeSampleAge)
	if v2, _ := scrape(t, reg); v2["go_gc_cycles_total"] <= v["go_gc_cycles_total"] {
		t.Fatalf("go_gc_cycles_total went from %v to %v across a collection", v["go_gc_cycles_total"], v2["go_gc_cycles_total"])
	}
}

func TestParseStatm(t *testing.T) {
	if got, ok := parseStatm([]byte("4521 1290 803 312 0 1677 0\n"), 4096); !ok || got != 1290*4096 {
		t.Fatalf("parseStatm = %v, %v", got, ok)
	}
	for _, bad := range []string{"", "4521", "4521 x 1"} {
		if _, ok := parseStatm([]byte(bad), 4096); ok {
			t.Errorf("parseStatm(%q) succeeded", bad)
		}
	}
}

// One scrape reads runtime/metrics once for all the gauges that use it.
func TestRuntimeSamplerSharesAReading(t *testing.T) {
	s := newRuntimeSampler()
	first := s.read()
	at := s.at
	runtime.GC()
	if s.read() != first || s.at != at {
		t.Fatal("a second read within runtimeSampleAge read the runtime again")
	}
	s.at = s.at.Add(-runtimeSampleAge)
	if s.read().gcCycles <= first.gcCycles {
		t.Fatal("a stale reading was not refreshed")
	}
}
