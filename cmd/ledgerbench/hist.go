package main

import (
	"math"
	"math/bits"
	"time"
)

// Histogram records durations in nanoseconds the way HdrHistogram does:
// values below 256 ns are counted exactly, and every power of two above
// that is cut into 128 equal sub-buckets, so a reported quantile is never
// more than 1/128 (0.79%) above the value it stands for, from a
// nanosecond to the longest time.Duration, in a fixed 58 KiB. Recording is
// a few shifts and an increment; histograms of the same shape merge by
// adding counts, so each worker keeps its own and they are summed at the
// end. A Histogram is not safe for concurrent use.
type Histogram struct {
	counts [histBuckets]uint64
	n      uint64
	sum    float64
	min    uint64
	max    uint64
}

const (
	subBits     = 7
	subBuckets  = 1 << subBits // 128 sub-buckets per power of two
	histBuckets = (64 - subBits + 1) * subBuckets
)

// bucketOf returns the bucket a value falls in.
func bucketOf(v uint64) int {
	if v < 2*subBuckets {
		return int(v)
	}
	shift := bits.Len64(v) - subBits - 1
	return (shift+1)*subBuckets + int(v>>uint(shift)) - subBuckets
}

// bucketBounds returns the smallest and largest value in bucket i.
func bucketBounds(i int) (lo, hi uint64) {
	if i < 2*subBuckets {
		return uint64(i), uint64(i)
	}
	shift := uint(i/subBuckets - 1)
	mant := uint64(i%subBuckets + subBuckets)
	lo = mant << shift
	return lo, lo + (uint64(1) << shift) - 1
}

// Record adds one duration; negative durations count as zero.
func (h *Histogram) Record(d time.Duration) {
	v := uint64(0)
	if d > 0 {
		v = uint64(d)
	}
	h.counts[bucketOf(v)]++
	if h.n == 0 || v < h.min {
		h.min = v
	}
	if v > h.max {
		h.max = v
	}
	h.n++
	h.sum += float64(v)
}

// Merge adds every value recorded in o.
func (h *Histogram) Merge(o *Histogram) {
	if o.n == 0 {
		return
	}
	for i, c := range o.counts {
		h.counts[i] += c
	}
	if h.n == 0 || o.min < h.min {
		h.min = o.min
	}
	if o.max > h.max {
		h.max = o.max
	}
	h.n += o.n
	h.sum += o.sum
}

// Count is the number of values recorded.
func (h *Histogram) Count() uint64 { return h.n }

// Min and Max are the smallest and largest values recorded, exactly.
func (h *Histogram) Min() time.Duration { return time.Duration(h.min) }
func (h *Histogram) Max() time.Duration { return time.Duration(h.max) }

// Mean is the exact mean of the values recorded.
func (h *Histogram) Mean() time.Duration {
	if h.n == 0 {
		return 0
	}
	return time.Duration(h.sum / float64(h.n))
}

// Quantile returns the value at quantile q (0 to 1): the largest value
// of the bucket holding the ceil(q*n)-th smallest value, kept within the
// exact minimum and maximum. Like HdrHistogram it errs high, never low.
func (h *Histogram) Quantile(q float64) time.Duration {
	if h.n == 0 {
		return 0
	}
	rank := uint64(math.Ceil(q * float64(h.n)))
	if rank < 1 {
		rank = 1
	}
	if rank > h.n {
		rank = h.n
	}
	var seen uint64
	for i, c := range h.counts {
		seen += c
		if seen >= rank {
			_, hi := bucketBounds(i)
			if hi > h.max {
				hi = h.max
			}
			if hi < h.min {
				hi = h.min
			}
			return time.Duration(hi)
		}
	}
	return time.Duration(h.max)
}

// Buckets calls f for every bucket that holds values, in order, with the
// bucket's largest value and its count: the raw data of a report.
func (h *Histogram) Buckets(f func(upTo time.Duration, count uint64)) {
	for i, c := range h.counts {
		if c != 0 {
			_, hi := bucketBounds(i)
			f(time.Duration(hi), c)
		}
	}
}
