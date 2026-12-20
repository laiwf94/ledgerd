package api

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"
)

// Read-your-writes. Every response to an authenticated request carries a Ledger-Seq header: the ledger's
// position (ledger.Ledger.Position), the index of the newest log record its
// state reflects. On a write it is read once the write has committed, so it
// is at or after the write's own record; on a read it is read before the
// handler runs, so the response reflects at least that record.
//
// A read sent with min_seq=N is answered only from a state that reflects
// record N. A follower behind N holds the request until it has applied N,
// for at most Config.ReadWait, and otherwise answers 503 lagging with its
// position and how many records it is short. So a client that writes to the
// leader and passes the write's Ledger-Seq as min_seq to any follower reads
// its own write, and one that passes the newest Ledger-Seq it has seen never
// reads an older state than it saw before (monotonic reads).
//
// Positions count log records, not journal entries: opening an account or
// setting a limit moves the position but adds no entry, so they are not the
// seq of as_of_seq and after_seq.

const (
	seqHeader = "Ledger-Seq"
	minSeqKey = "min_seq"
	// DefaultReadWait is how long a read with min_seq waits for the ledger
	// to reach it when Config.ReadWait is zero.
	DefaultReadWait = 2 * time.Second
	// MaxReadWait caps Config.ReadWait.
	MaxReadWait = time.Minute
)

// takeMinSeq removes min_seq from a read's query and returns its value, 0
// when absent. Handlers parse their queries strictly, so the parameter is
// gone before they see it; everything else in the query stays as sent.
func takeMinSeq(r *http.Request) (uint64, error) {
	raw := r.URL.RawQuery
	if !strings.Contains(raw, minSeqKey) && !strings.Contains(raw, "%") {
		return 0, nil // the name cannot be there, even escaped
	}
	var kept []string
	var val string
	found := false
	for _, part := range strings.Split(raw, "&") {
		k, v, _ := strings.Cut(part, "=")
		if name, err := url.QueryUnescape(k); err != nil || name != minSeqKey {
			kept = append(kept, part)
			continue
		}
		if found {
			return 0, badRequest("%s may be given only once", minSeqKey)
		}
		found = true
		var err error
		if val, err = url.QueryUnescape(v); err != nil {
			return 0, badRequest("%s must be a log position, a whole number", minSeqKey)
		}
	}
	if !found {
		return 0, nil
	}
	n, err := strconv.ParseUint(val, 10, 64)
	if err != nil || len(val) > maxQueryValueBytes || n > 1<<63 {
		return 0, badRequest("%s must be a log position, a whole number up to %d", minSeqKey, uint64(1)<<63)
	}
	u := *r.URL
	u.RawQuery = strings.Join(kept, "&")
	r.URL = &u
	return n, nil
}

// errLagging is the 503 for a read the ledger could not serve at its
// min_seq in time.
type errLagging struct {
	pos, min uint64
	waited   time.Duration
}

func (e *errLagging) Error() string {
	return fmt.Sprintf("this server has applied the log up to record %d, %d short of min_seq %d after waiting %s; retry, or read from the leader",
		e.pos, e.min-e.pos, e.min, e.waited)
}

func (e *errLagging) write(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Retry-After", "1")
	writeJSON(w, http.StatusServiceUnavailable, map[string]any{"error": map[string]any{
		"code": "lagging", "message": e.Error(), "request_id": requestIDOf(r),
		"seq": e.pos, "min_seq": e.min, "lag_records": e.min - e.pos}})
}

// awaitMinSeq takes min_seq from a read and waits until the ledger reflects
// it, for at most the read wait and the request's own life.
func (s *Server) awaitMinSeq(r *http.Request) error {
	min, err := takeMinSeq(r)
	if err != nil || min == 0 || s.l.Position() >= min {
		return err
	}
	start := time.Now()
	ctx, cancel := context.WithTimeout(r.Context(), s.readWait)
	defer cancel()
	s.mReadWaits.Inc()
	err = s.l.WaitPosition(ctx, min)
	if err == nil {
		return nil
	}
	if errors.Is(err, context.DeadlineExceeded) && r.Context().Err() == nil {
		s.mReadLagging.Inc()
		return &errLagging{pos: s.l.Position(), min: min, waited: time.Since(start).Round(time.Millisecond)}
	}
	return err
}

// setSeq sets the Ledger-Seq header as the response starts, on requests
// the router admitted: at the position fixed before a read ran, or else at
// the position then.
func (w *statusWriter) setSeq() {
	p := w.seq
	if !w.seqFixed {
		if w.l == nil {
			return
		}
		p = w.l.Position()
	}
	w.seqHdr[0] = strconv.FormatUint(p, 10)
	w.Header()[seqHeader] = w.seqHdr[:]
}
