package metrics

import (
	"runtime"
	rtm "runtime/metrics"
	"sync"
	"time"
)

// RegisterProcess adds the series a dashboard needs to show what the server
// costs to run, under the names Prometheus' own client libraries use, so
// existing dashboards and alerts recognise them:
//
//   - process_start_time_seconds: when the process started (Unix time).
//   - process_cpu_seconds_total: user and system CPU time the process has used.
//   - process_resident_memory_bytes: resident memory (Linux only).
//   - go_goroutines: goroutines that exist now.
//   - go_memstats_heap_inuse_bytes: heap spans in use, live objects and the
//     free space inside those spans.
//   - go_memstats_sys_bytes: all memory the Go runtime has from the system.
//   - go_gc_cycles_total: completed garbage collections.
//
// Everything is read at scrape time from runtime/metrics and the operating
// system; nothing stops the world and nothing runs between scrapes.
func (r *Registry) RegisterProcess(start time.Time) {
	startSec := float64(start.UnixNano()) / 1e9
	r.Gauge("process_start_time_seconds", "Start time of the process since the Unix epoch, in seconds.",
		func() float64 { return startSec })
	if _, ok := cpuSeconds(); ok {
		r.CounterFamily("process_cpu_seconds_total", "User and system CPU time the process has spent, in seconds.",
			func() []Sample {
				s, ok := cpuSeconds()
				if !ok {
					return nil
				}
				return []Sample{{Value: s}}
			})
	}
	if _, ok := residentBytes(); ok {
		r.Gauge("process_resident_memory_bytes", "Resident memory of the process, in bytes.", func() float64 {
			v, _ := residentBytes()
			return v
		})
	}
	r.Gauge("go_goroutines", "Goroutines that currently exist.", func() float64 { return float64(runtime.NumGoroutine()) })
	rs := newRuntimeSampler()
	r.Gauge("go_memstats_heap_inuse_bytes", "Bytes in heap spans in use: live objects and the free space inside their spans.",
		func() float64 { s := rs.read(); return s.heapObjects + s.heapUnused })
	r.Gauge("go_memstats_sys_bytes", "Bytes of memory the Go runtime has obtained from the system.",
		func() float64 { return rs.read().total })
	r.CounterFamily("go_gc_cycles_total", "Completed garbage collection cycles.",
		func() []Sample { return []Sample{{Value: rs.read().gcCycles}} })
}

// runtimeSampler reads the runtime/metrics samples the gauges use, at most
// once per scrape: a scrape renders every gauge within microseconds, so a
// reading younger than runtimeSampleAge is shared.
type runtimeSampler struct {
	mu      sync.Mutex
	samples []rtm.Sample
	at      time.Time
	last    runtimeReading
}

type runtimeReading struct {
	heapObjects, heapUnused, total, gcCycles float64
}

const runtimeSampleAge = 100 * time.Millisecond

func newRuntimeSampler() *runtimeSampler {
	return &runtimeSampler{samples: []rtm.Sample{
		{Name: "/memory/classes/heap/objects:bytes"},
		{Name: "/memory/classes/heap/unused:bytes"},
		{Name: "/memory/classes/total:bytes"},
		{Name: "/gc/cycles/total:gc-cycles"},
	}}
}

func (s *runtimeSampler) read() runtimeReading {
	s.mu.Lock()
	defer s.mu.Unlock()
	if now := time.Now(); s.at.IsZero() || now.Sub(s.at) >= runtimeSampleAge {
		rtm.Read(s.samples)
		v := func(i int) float64 {
			if s.samples[i].Value.Kind() != rtm.KindUint64 {
				return 0
			}
			return float64(s.samples[i].Value.Uint64())
		}
		s.last = runtimeReading{heapObjects: v(0), heapUnused: v(1), total: v(2), gcCycles: v(3)}
		s.at = now
	}
	return s.last
}
