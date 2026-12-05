package main

import (
	"math"
	"math/rand/v2"
	"slices"
	"testing"
	"time"
)

func TestBucketBoundsRoundTrip(t *testing.T) {
	vals := []uint64{0, 1, 127, 255, 256, 257, 511, 512, 1000, 1 << 20, 1<<20 + 1, 123456789, 1 << 62, math.MaxInt64, math.MaxUint64}
	rng := rand.New(rand.NewPCG(1, 2))
	for range 100_000 {
		vals = append(vals, rng.Uint64()>>rng.IntN(64))
	}
	for _, v := range vals {
		i := bucketOf(v)
		if i < 0 || i >= histBuckets {
			t.Fatalf("bucketOf(%d) = %d, outside 0..%d", v, i, histBuckets-1)
		}
		lo, hi := bucketBounds(i)
		if v < lo || v > hi {
			t.Fatalf("value %d in bucket %d with bounds [%d, %d]", v, i, lo, hi)
		}
		if v >= 256 && float64(hi-lo+1)/float64(lo) > 1.0/128 {
			t.Fatalf("bucket %d [%d, %d] is wider than 1/128 of its values", i, lo, hi)
		}
	}
	// Buckets tile the values without gaps or overlaps.
	for i := 1; i < histBuckets; i++ {
		_, prevHi := bucketBounds(i - 1)
		lo, _ := bucketBounds(i)
		if lo != prevHi+1 {
			t.Fatalf("bucket %d starts at %d, previous ends at %d", i, lo, prevHi)
		}
	}
	if _, hi := bucketBounds(histBuckets - 1); hi != math.MaxUint64 {
		t.Fatalf("last bucket ends at %d", hi)
	}
}

// exact returns the ceil(q*n)-th smallest value, the quantile the
// histogram approximates.
func exact(sorted []time.Duration, q float64) time.Duration {
	rank := int(math.Ceil(q * float64(len(sorted))))
	rank = max(1, min(rank, len(sorted)))
	return sorted[rank-1]
}

func TestQuantilesWithinResolution(t *testing.T) {
	rng := rand.New(rand.NewPCG(3, 4))
	for _, n := range []int{1, 2, 10, 999, 100_000} {
		var h Histogram
		vals := make([]time.Duration, n)
		var sum float64
		for i := range vals {
			// Log-uniform from 1 ns to about 17 s, as latencies spread.
			vals[i] = time.Duration(math.Exp(rng.Float64() * 24))
			h.Record(vals[i])
			sum += float64(vals[i])
		}
		slices.Sort(vals)
		if h.Count() != uint64(n) || h.Min() != vals[0] || h.Max() != vals[n-1] {
			t.Fatalf("n=%d: count %d min %v max %v, want %d %v %v", n, h.Count(), h.Min(), h.Max(), n, vals[0], vals[n-1])
		}
		if mean := time.Duration(sum / float64(n)); h.Mean() != mean {
			t.Fatalf("n=%d: mean %v, want %v", n, h.Mean(), mean)
		}
		for _, q := range []float64{0, 0.001, 0.25, 0.5, 0.9, 0.99, 0.999, 0.9999, 1} {
			got, want := h.Quantile(q), exact(vals, q)
			if got < want {
				t.Fatalf("n=%d q=%g: %v below the exact %v", n, q, got, want)
			}
			if float64(got-want) > float64(want)/128 && got-want > 0 && want >= 256 {
				t.Fatalf("n=%d q=%g: %v more than 1/128 above the exact %v", n, q, got, want)
			}
			if want < 256 && got != want {
				t.Fatalf("n=%d q=%g: %v, want exactly %v below 256 ns", n, q, got, want)
			}
		}
	}
}

func TestMergeEqualsRecordingTogether(t *testing.T) {
	rng := rand.New(rand.NewPCG(5, 6))
	var a, b, all Histogram
	for i := range 50_000 {
		v := time.Duration(rng.Int64N(int64(time.Second)))
		all.Record(v)
		if i%3 == 0 {
			a.Record(v)
		} else {
			b.Record(v)
		}
	}
	var m Histogram
	m.Merge(&Histogram{}) // merging nothing changes nothing
	m.Merge(&a)
	m.Merge(&b)
	if m.counts != all.counts || m.Count() != all.Count() || m.Min() != all.Min() || m.Max() != all.Max() {
		t.Fatal("merged histogram differs from one that recorded every value")
	}
	if math.Abs(float64(m.Mean()-all.Mean())) > 1 {
		t.Fatalf("merged mean %v, want %v", m.Mean(), all.Mean())
	}
	for _, q := range []float64{0.5, 0.99, 0.999} {
		if m.Quantile(q) != all.Quantile(q) {
			t.Fatalf("q=%g: merged %v, want %v", q, m.Quantile(q), all.Quantile(q))
		}
	}
}

func TestEmptyAndNegative(t *testing.T) {
	var h Histogram
	if h.Quantile(0.5) != 0 || h.Mean() != 0 || h.Count() != 0 || h.Max() != 0 {
		t.Fatal("empty histogram is not all zero")
	}
	h.Record(-time.Second)
	if h.Count() != 1 || h.Max() != 0 || h.Quantile(1) != 0 {
		t.Fatalf("negative duration not counted as zero: count %d max %v", h.Count(), h.Max())
	}
	var buckets int
	h.Buckets(func(upTo time.Duration, n uint64) {
		buckets++
		if upTo != 0 || n != 1 {
			t.Fatalf("bucket up to %v with %d", upTo, n)
		}
	})
	if buckets != 1 {
		t.Fatalf("%d buckets", buckets)
	}
}

func BenchmarkRecord(b *testing.B) {
	var h Histogram
	rng := rand.New(rand.NewPCG(7, 8))
	vals := make([]time.Duration, 1024)
	for i := range vals {
		vals[i] = time.Duration(rng.Int64N(int64(10 * time.Millisecond)))
	}
	b.ResetTimer()
	for i := range b.N {
		h.Record(vals[i&1023])
	}
}
