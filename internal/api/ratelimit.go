package api

// Per-key rate limits. Each limited API key has a token bucket: it holds up
// to burst tokens, refills at rate tokens a second, and every request the
// key makes takes one token, a batch one per transfer up to the burst. A
// request that finds too few tokens is refused with 429 rate_limited and a
// Retry-After header saying how many seconds until it would pass, before
// its body is read or the ledger sees anything, so one client flooding the
// server cannot fill the writer's queue and the other keys' requests keep
// their latency.
//
// Buckets belong to key IDs, not to anything a client sends: requests
// without a valid key never create one, so the bucket map holds at most one
// bucket per key in the current set (MaxKeys plus the LEDGERD_API_KEYS
// keys). A reload hands each bucket on to the key with the same ID, with
// the tokens it had (cut to a lower burst), so reloading never refills a
// noisy key's bucket, and drops the buckets of keys removed.

import (
	"errors"
	"fmt"
	"math"
	"net/http"
	"strconv"
	"sync"
	"time"

	"github.com/laiwf94/ledgerd/internal/metrics"
)

// Rate limit bounds.
const (
	MaxRatePerSecond = 1_000_000
	MaxRateBurst     = 1_000_000
)

// RateLimit is a token bucket's size. PerSecond is how many requests a key
// may make each second on average and Burst how many it may make at once
// after being idle; Burst defaults to PerSecond rounded up (at least 1).
// The zero RateLimit means no limit.
type RateLimit struct {
	PerSecond float64 `json:"per_second"`
	Burst     int     `json:"burst,omitempty"`
}

// Unlimited reports whether the limit lets every request through.
func (rl RateLimit) Unlimited() bool { return rl.PerSecond == 0 }

// Check reports whether the limit is acceptable: PerSecond 0 (no limit,
// and then no Burst) or between 0 and MaxRatePerSecond, and Burst from 0
// (the default) to MaxRateBurst.
func (rl RateLimit) Check() error {
	switch {
	case math.IsNaN(rl.PerSecond) || rl.PerSecond < 0 || rl.PerSecond > MaxRatePerSecond:
		return fmt.Errorf("per_second must be between 0 and %d", MaxRatePerSecond)
	case rl.Burst < 0 || rl.Burst > MaxRateBurst:
		return fmt.Errorf("burst must be between 1 and %d", MaxRateBurst)
	case rl.PerSecond == 0 && rl.Burst != 0:
		return errors.New("burst needs a per_second above 0 (per_second 0 means no limit)")
	}
	return nil
}

// normal fills in the default burst.
func (rl RateLimit) normal() RateLimit {
	if rl.PerSecond > 0 && rl.Burst == 0 {
		rl.Burst = max(1, int(math.Ceil(rl.PerSecond)))
	}
	return rl
}

// effectiveLimit is the limit a key runs under: its own when the key file
// gives one, else the server's default.
func effectiveLimit(k KeySpec, def RateLimit) RateLimit {
	if k.RateLimit != nil {
		return k.RateLimit.normal()
	}
	return def.normal()
}

// bucket is one key's token bucket.
type bucket struct {
	mu     sync.Mutex
	limit  RateLimit
	tokens float64
	last   time.Time

	allowed, limited uint64 // requests, guarded by mu
}

// take removes n tokens if the bucket has them. Otherwise it removes none
// and returns how long until it would have them; n is cut to the burst, so
// a request never waits for more than a full bucket. extra is for tokens
// taken after the request was admitted: on success it counts nothing more,
// and on refusal it moves the request from allowed to limited.
func (b *bucket) take(now time.Time, n int, extra bool) (ok bool, wait time.Duration) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.refill(now)
	need := float64(min(n, b.limit.Burst))
	if b.tokens >= need {
		b.tokens -= need
		if !extra {
			b.allowed++
		}
		return true, 0
	}
	if extra {
		b.allowed--
	}
	b.limited++
	return false, waitFor(need-b.tokens, b.limit.PerSecond)
}

// waitFor is how long a rate of perSecond tokens a second takes to make
// missing tokens, cut to the longest Duration: for a very slow rate the
// exact wait does not fit, and converting it would overflow to a negative
// value.
func waitFor(missing, perSecond float64) time.Duration {
	ns := math.Ceil(missing / perSecond * float64(time.Second))
	if ns >= math.MaxInt64 {
		return time.Duration(math.MaxInt64)
	}
	return time.Duration(ns)
}

func (b *bucket) refill(now time.Time) {
	if d := now.Sub(b.last); d > 0 {
		b.tokens = min(float64(b.limit.Burst), b.tokens+d.Seconds()*b.limit.PerSecond)
		b.last = now
	}
}

// reconfigure gives the bucket a new limit, keeping the tokens it has up to
// the new burst.
func (b *bucket) reconfigure(now time.Time, limit RateLimit) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.refill(now)
	b.limit = limit
	b.tokens = min(b.tokens, float64(limit.Burst))
}

type bucketState struct {
	tokens           float64
	allowed, limited uint64
}

func (b *bucket) state(now time.Time) bucketState {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.refill(now)
	return bucketState{b.tokens, b.allowed, b.limited}
}

// limiter holds the buckets of the current key set by key ID.
type limiter struct {
	now func() time.Time
	def RateLimit

	mu      sync.Mutex
	buckets map[string]*bucket
}

func newLimiter(def RateLimit, now func() time.Time) *limiter {
	return &limiter{now: now, def: def.normal(), buckets: map[string]*bucket{}}
}

// attach gives every limited key of a new set its bucket, before the set is
// published: the bucket its ID had, reconfigured, or a full new one. The
// buckets of IDs no longer in the set, or no longer limited, are dropped.
func (lm *limiter) attach(ks *keyset) {
	lm.mu.Lock()
	defer lm.mu.Unlock()
	now := lm.now()
	next := make(map[string]*bucket, len(ks.keys))
	for i := range ks.keys {
		p := &ks.keys[i]
		if p.limit.Unlimited() {
			continue
		}
		b := lm.buckets[p.id]
		if b == nil {
			b = &bucket{limit: p.limit, tokens: float64(p.limit.Burst), last: now}
		} else {
			b.reconfigure(now, p.limit)
		}
		next[p.id] = b
		p.bucket = b
	}
	lm.buckets = next
}

// len is the number of buckets held.
func (lm *limiter) len() int {
	lm.mu.Lock()
	defer lm.mu.Unlock()
	return len(lm.buckets)
}

func (lm *limiter) samples(f func(id string, st bucketState) []metrics.Sample) []metrics.Sample {
	lm.mu.Lock()
	defer lm.mu.Unlock()
	now := lm.now()
	var out []metrics.Sample
	for id, b := range lm.buckets {
		out = append(out, f(id, b.state(now))...)
	}
	return out
}

func (s *Server) initRateMetrics() {
	s.m.Gauge("ledgerd_rate_limit_buckets", "Token buckets held, one per rate-limited API key.",
		func() float64 { return float64(s.rl.len()) })
	s.m.CounterFamily("ledgerd_rate_limit_requests_total", "Requests by rate-limited API keys, by key and result (allowed or limited).",
		func() []metrics.Sample {
			return s.rl.samples(func(id string, st bucketState) []metrics.Sample {
				return []metrics.Sample{
					{Labels: fmt.Sprintf(`key=%q,result="allowed"`, id), Value: float64(st.allowed)},
					{Labels: fmt.Sprintf(`key=%q,result="limited"`, id), Value: float64(st.limited)},
				}
			})
		})
	s.m.GaugeFamily("ledgerd_rate_limit_tokens", "Tokens in each rate-limited API key's bucket now.",
		func() []metrics.Sample {
			return s.rl.samples(func(id string, st bucketState) []metrics.Sample {
				return []metrics.Sample{{Labels: fmt.Sprintf(`key=%q`, id), Value: math.Floor(st.tokens*1000) / 1000}}
			})
		})
}

// errRateLimited is the 429 for a key out of tokens. It sets Retry-After to
// the whole seconds until the request would pass, at least 1.
func errRateLimited(w http.ResponseWriter, p *principal, wait time.Duration) error {
	secs := max(1, int64(math.Ceil(wait.Seconds())))
	w.Header().Set("Retry-After", strconv.FormatInt(secs, 10))
	return &apiError{http.StatusTooManyRequests, "rate_limited",
		fmt.Sprintf("API key %s is limited to %s requests a second with a burst of %d; retry in %d s",
			p.id, strconv.FormatFloat(p.limit.PerSecond, 'f', -1, 64), p.limit.Burst, secs)}
}

// admit takes one token for a request by p, or refuses it.
func (s *Server) admit(w http.ResponseWriter, p *principal) error {
	if p.bucket == nil {
		return nil
	}
	if ok, wait := p.bucket.take(s.rl.now(), 1, false); !ok {
		return errRateLimited(w, p, wait)
	}
	return nil
}

// charge takes n more tokens for a request that costs more than the one it
// was admitted with, such as a batch, which costs one token per transfer
// up to the key's burst: n is cut to the burst less the token already
// taken.
func (s *Server) charge(w http.ResponseWriter, r *http.Request, n int) error {
	p := caller(r)
	if p == nil || p.bucket == nil {
		return nil
	}
	if n = min(n, p.limit.Burst-1); n <= 0 {
		return nil
	}
	if ok, wait := p.bucket.take(s.rl.now(), n, true); !ok {
		return errRateLimited(w, p, wait)
	}
	return nil
}
