package api

// Reloading API keys without a restart. A reload reads the scoped keys
// again (Config.LoadKeys, usually the key file), checks them exactly as New
// does, together with the LEDGERD_API_KEYS keys and the admin token, and
// swaps the whole set in one atomic store. Nothing is half-applied: a key
// file that fails any check leaves the running set as it was.
//
// A request looks its key up once, when it arrives, and keeps that
// principal until it finishes, so a request in flight during a reload
// finishes with the permissions it started with and a new request sees the
// new set. Entry streams are the exception, because they can stay open for
// days: when a set is replaced, every stream checks that its key is still in
// the new set with the same secret, permissions and prefixes, and ends if
// it is not. The client reconnects and authenticates against the new set.
//
// Every reload, and every failed one, writes an audit log line naming what
// started it, the key or admin token that asked, the new generation and the
// IDs of the keys added, removed and changed. Secrets never reach the log.

import (
	"errors"
	"net/http"
	"slices"
	"sync"

	"github.com/laiwf94/ledgerd/internal/metrics"
)

// Reload triggers, as the audit log names them.
const (
	ReloadBySignal = "sighup"
	ReloadByAPI    = "api"
)

// KeyReload describes a reload that was applied.
type KeyReload struct {
	// Generation is the new key set's: 1 at start, one more per reload.
	Generation uint64 `json:"generation"`
	// Keys counts every key now accepted, LEDGERD_API_KEYS keys included.
	Keys int `json:"keys"`
	// Added, Removed and Changed are key IDs, sorted. A key is changed when
	// its ID stays and its secret, permissions, account prefixes or rate
	// limit do not. A changed rate limit alone leaves entry streams open.
	Added   []string `json:"added"`
	Removed []string `json:"removed"`
	Changed []string `json:"changed"`
}

// ErrNoKeySource is returned by ReloadKeys when the server was built
// without Config.LoadKeys, so there is nothing to read again.
var ErrNoKeySource = errors.New("api: keys cannot be reloaded: no key file is configured (LEDGERD_KEY_FILE)")

// keyReloader is what a reload needs besides the current set.
type keyReloader struct {
	mu         sync.Mutex // one reload at a time, so generations and diffs are in order
	env        []KeySpec
	load       func() ([]KeySpec, error)
	adminToken string

	mOK, mFailed *metrics.Counter
}

func (s *Server) initReloadMetrics() {
	s.reload.mOK = s.m.Counter("ledgerd_api_key_reloads_total", `result="ok"`, "API key reloads, by result.")
	s.reload.mFailed = s.m.Counter("ledgerd_api_key_reloads_total", `result="failed"`, "API key reloads, by result.")
	s.m.Gauge("ledgerd_api_keys", "API keys accepted now.", func() float64 { return float64(len(s.keys.Load().keys)) })
	s.m.Gauge("ledgerd_api_key_generation", "Generation of the API key set: 1 at start, one more per reload.",
		func() float64 { return float64(s.keys.Load().generation) })
}

// ReloadKeys reads the scoped keys again and, if they pass every check
// New makes, replaces the key set. trigger and by go into the audit log
// line: what started the reload (ReloadBySignal, ReloadByAPI) and who asked.
// On error the running set is unchanged.
func (s *Server) ReloadKeys(trigger, by string) (KeyReload, error) {
	rl := &s.reload
	rl.mu.Lock()
	defer rl.mu.Unlock()
	fail := func(err error) (KeyReload, error) {
		rl.mFailed.Inc()
		s.log.Error("api key reload failed", "audit", true, "trigger", trigger, "by", by,
			"generation", s.keys.Load().generation, "error", err.Error())
		return KeyReload{}, err
	}
	if rl.load == nil {
		return fail(ErrNoKeySource)
	}
	scoped, err := rl.load()
	if err != nil {
		return fail(err)
	}
	specs := append(slices.Clone(rl.env), scoped...)
	if err := CheckKeys(specs, rl.adminToken); err != nil {
		return fail(err)
	}
	old := s.keys.Load()
	next := newKeyset(specs, old.generation+1, s.rl.def)
	s.rl.attach(next)
	s.keys.Store(next)
	close(old.replaced) // after the store, so a stream that wakes sees the new set
	rep := diffKeysets(old, next)
	rl.mOK.Inc()
	s.log.Info("api keys reloaded", "audit", true, "trigger", trigger, "by", by, "generation", rep.Generation,
		"keys", rep.Keys, "added", rep.Added, "removed", rep.Removed, "changed", rep.Changed)
	return rep, nil
}

func diffKeysets(old, next *keyset) KeyReload {
	rep := KeyReload{Generation: next.generation, Keys: len(next.keys), Added: []string{}, Removed: []string{}, Changed: []string{}}
	for i := range next.keys {
		p := &next.keys[i]
		switch q := old.byID(p.id); {
		case q == nil:
			rep.Added = append(rep.Added, p.id)
		case !q.same(p) || q.limit != p.limit:
			rep.Changed = append(rep.Changed, p.id)
		}
	}
	for i := range old.keys {
		if next.byID(old.keys[i].id) == nil {
			rep.Removed = append(rep.Removed, old.keys[i].id)
		}
	}
	slices.Sort(rep.Added)
	slices.Sort(rep.Removed)
	slices.Sort(rep.Changed)
	return rep
}

// reloadKeys serves POST /v1/admin/keys/reload.
func (s *Server) reloadKeys(w http.ResponseWriter, r *http.Request) error {
	by := "admin-token"
	if p := caller(r); p != nil {
		by = p.id
	}
	rep, err := s.ReloadKeys(ReloadByAPI, by)
	switch {
	case errors.Is(err, ErrNoKeySource):
		return &apiError{http.StatusConflict, "no_key_file", err.Error()}
	case err != nil:
		return &apiError{http.StatusUnprocessableEntity, "invalid_key_file", err.Error()}
	}
	writeJSON(w, http.StatusOK, rep)
	return nil
}

// keyWatch follows the key sets for a long-lived request, such as an entry
// stream, authenticated as p.
type keyWatch struct {
	s  *Server
	p  *principal
	ks *keyset
}

func (s *Server) watchKey(r *http.Request) *keyWatch {
	p := caller(r)
	if p == nil {
		return nil
	}
	return &keyWatch{s: s, p: p, ks: s.keys.Load()}
}

// replaced is closed when the set the watch last checked is replaced; nil
// (never ready) for a request without a key.
func (kw *keyWatch) replaced() <-chan struct{} {
	if kw == nil {
		return nil
	}
	return kw.ks.replaced
}

// valid reports whether the key is still in the current set, unchanged,
// and moves the watch to that set.
func (kw *keyWatch) valid() bool {
	if kw == nil {
		return true
	}
	kw.ks = kw.s.keys.Load()
	return kw.ks.holds(kw.p)
}
