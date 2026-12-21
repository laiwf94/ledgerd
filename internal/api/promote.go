package api

import (
	"context"
	"net/http"
	"strconv"

	"github.com/laiwf94/ledgerd/internal/ledger"
)

// Promotion and fencing (ledger/epoch.go).
//
//	POST /v1/admin/promote         make this follower the leader at a new epoch
//	POST /v1/replication/fence     tell this server a leader at a higher epoch exists
//
// Promotion is an operator's decision, so it sits under /v1/admin with the
// admin token. Fencing is what a promoted server, or its operator, tells
// the old leader, with the same unscoped admin key followers use to copy
// the log. The replication endpoints also take the caller's epoch in a
// Ledger-Epoch request header: a server that is asked for its log by a
// node at a higher epoch fences itself, so an old leader that comes back
// is fenced by the first replication request that reaches it from the new
// leader's side. Every replication response carries the server's own epoch
// in Ledger-Epoch.

// EpochHeader carries an epoch: the caller's on a replication request, the
// server's on the response.
const EpochHeader = "Ledger-Epoch"

// Promotion is what promoting a follower did.
type Promotion struct {
	// Epoch is the epoch the server now leads at.
	Epoch uint64
	// OldLeader is the leader the follower copied, when it was told of the
	// new epoch; empty when no one was told.
	OldLeader string
	// OldLeaderFenced reports that the old leader confirmed it is fenced;
	// otherwise OldLeaderError says why not (it may be down, which is often
	// why it is being replaced).
	OldLeaderFenced bool
	OldLeaderError  string
	// CaughtUp reports that, once the old leader was fenced, the follower
	// copied the rest of its log before it appended the new epoch, so
	// every write the old leader acknowledged is on the new leader. Copied
	// is the number of records that copy brought.
	CaughtUp bool
	Copied   uint64
}

type promotionJSON struct {
	Role      string         `json:"role"`
	Epoch     uint64         `json:"epoch"`
	Seq       uint64         `json:"seq"`
	OldLeader *oldLeaderJSON `json:"old_leader,omitempty"`
}

type oldLeaderJSON struct {
	URL      string `json:"url"`
	Fenced   bool   `json:"fenced"`
	CaughtUp bool   `json:"caught_up"`
	Copied   uint64 `json:"records_copied"`
	Error    string `json:"error,omitempty"`
}

// promote serves POST /v1/admin/promote.
func (s *Server) promote(w http.ResponseWriter, r *http.Request) error {
	if r.URL.RawQuery != "" {
		return badRequest("this endpoint takes no query parameters")
	}
	var body struct{}
	if err := decode(r, &body, true); err != nil {
		return err
	}
	var p Promotion
	var err error
	if s.promoteFn != nil {
		p, err = s.promoteFn(r.Context())
	} else {
		p.Epoch, err = s.l.Promote()
	}
	if err != nil {
		return err
	}
	by := "admin-token"
	if c := caller(r); c != nil {
		by = c.id
	}
	s.log.Warn("promoted to leader", "epoch", p.Epoch, "by", by, "old_leader", p.OldLeader,
		"old_leader_fenced", p.OldLeaderFenced, "caught_up", p.CaughtUp, "records_copied", p.Copied, "old_leader_error", p.OldLeaderError)
	out := promotionJSON{Role: "leader", Epoch: p.Epoch, Seq: s.l.Position()}
	if p.OldLeader != "" {
		out.OldLeader = &oldLeaderJSON{URL: p.OldLeader, Fenced: p.OldLeaderFenced, CaughtUp: p.CaughtUp, Copied: p.Copied, Error: p.OldLeaderError}
	}
	writeJSON(w, http.StatusOK, out)
	return nil
}

type fenceJSON struct {
	Epoch    uint64 `json:"epoch"`
	FencedAt uint64 `json:"fenced_at"`
	Fenced   bool   `json:"fenced"`
}

// fence serves POST /v1/replication/fence.
func (s *Server) fence(w http.ResponseWriter, r *http.Request) error {
	if r.URL.RawQuery != "" {
		return badRequest("this endpoint takes no query parameters")
	}
	var body struct {
		Epoch *uint64 `json:"epoch"`
	}
	if err := decode(r, &body, false); err != nil {
		return err
	}
	if body.Epoch == nil || *body.Epoch == 0 {
		return badRequest("epoch must be a positive integer: the epoch of the new leader")
	}
	fenced, err := s.l.Fence(*body.Epoch)
	if err == ledger.ErrNoLog {
		return errNoLog
	}
	if err != nil {
		return err
	}
	w.Header().Set(EpochHeader, strconv.FormatUint(s.l.Epoch(), 10))
	writeJSON(w, http.StatusOK, fenceJSON{Epoch: s.l.Epoch(), FencedAt: s.l.FencedAt(), Fenced: fenced})
	return nil
}

// epochAware wraps a replication endpoint: a Ledger-Epoch above the
// server's own fences it before the request is served, and the response
// tells the server's epoch.
func (s *Server) epochAware(h handler) handler {
	return func(w http.ResponseWriter, r *http.Request) error {
		if v, ok := r.Header[EpochHeader]; ok {
			if len(v) != 1 || len(v[0]) > 20 {
				return badRequest("%s must be given once, as the caller's epoch", EpochHeader)
			}
			e, err := strconv.ParseUint(v[0], 10, 64)
			if err != nil {
				return badRequest("%s must be the caller's epoch, an integer zero or more", EpochHeader)
			}
			if e > s.l.Epoch() && e > s.l.FencedAt() {
				if _, err := s.l.Fence(e); err != nil && err != ledger.ErrNoLog {
					s.log.Error("recording a fence failed; this server refuses writes until it stops", "fenced_at", e, "error", err.Error())
				}
			}
		}
		w.Header().Set(EpochHeader, strconv.FormatUint(s.l.Epoch(), 10))
		return h(w, r)
	}
}

// PromoteFunc promotes the server's follower to leader; see Config.Promote.
type PromoteFunc func(ctx context.Context) (Promotion, error)
