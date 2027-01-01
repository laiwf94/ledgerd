package api

// Scoped API keys. Every key has an ID, a secret, a set of permissions and,
// optionally, account prefixes and an expiry time. A request authenticates
// with the secret; the
// route it calls names the one permission it needs; and when the key has
// prefixes, every account the request reads or changes must begin with one
// of them. The account check runs here, before the ledger sees a command:
// commands are checked in Server.do and reads in their handlers.
//
// What a request outside its scope gets back depends on what it named. An
// account ID the caller chose is refused with 403 permission_denied whether
// or not the account exists, which tells it nothing. A transfer, balance
// monitor or reconciliation named by its own ID is answered as if it did
// not exist, so a scoped key cannot learn which IDs other tenants used.
// Endpoints over the whole ledger (the metrics, the journal export and
// webhooks, which deliver every entry) need a key without prefixes.
//
// The server never needs a secret itself, only its SHA-256: a key file can
// give "secret_sha256" instead of "secret", so whoever reads the file (or a
// backup of it) cannot use the keys in it. A bearer token is hashed and its
// digest compared with every key's in constant time. Secrets are random
// strings of at least 16 characters, not passwords, so a plain digest is
// enough; ledgerd key-hash makes one, or a new secret with its digest.
//
// A key with "expires_at" authenticates until that instant and is refused
// with 401 key_expired from then on, and an entry stream it opened ends at
// that instant. An expired key stays in the file harmlessly until it is
// removed, so an expiry never makes a reload fail.

import (
	"bytes"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"slices"
	"strings"
	"time"

	"github.com/laiwf94/ledgerd/internal/ledger"
)

// Permission is what a key may do.
type Permission string

// The permissions. Each route needs exactly one; see the route table in New.
const (
	// PermRead reads accounts, transfers, the journal feed and stream,
	// monitors, alerts and saved reconciliations.
	PermRead Permission = "read"
	// PermWrite creates and changes accounts and transfers and manages
	// balance monitors.
	PermWrite Permission = "write"
	// PermReconcile reconciles statements and confirms or reopens matches.
	PermReconcile Permission = "reconcile"
	// PermAdmin manages webhooks and, without LEDGERD_ADMIN_TOKEN, calls
	// /v1/admin from loopback.
	PermAdmin Permission = "admin"
)

// AllPermissions lists every permission, in the order they are documented.
var AllPermissions = []Permission{PermRead, PermWrite, PermReconcile, PermAdmin}

// Key file limits.
const (
	MaxKeys          = 1000
	MaxKeyPrefixes   = 64
	MaxKeyFileBytes  = 1 << 20
	envKeyIDTemplate = "env-%d"
)

// KeySpec is one API key as the key file gives it.
type KeySpec struct {
	// ID names the key in logs; it is not a secret.
	ID string `json:"id"`
	// Secret is the bearer token. A key gives either Secret or
	// SecretSHA256, not both.
	Secret string `json:"secret,omitempty"`
	// SecretSHA256 is the hex SHA-256 of the bearer token, so the file
	// does not hold the token itself (see HashSecret).
	SecretSHA256 string `json:"secret_sha256,omitempty"`
	// ExpiresAt, when set, is the instant (RFC 3339) from which the key is
	// refused. Nil means it never expires.
	ExpiresAt *time.Time `json:"expires_at,omitempty"`
	// Permissions must not be empty.
	Permissions []Permission `json:"permissions"`
	// Accounts are account ID prefixes. Empty means every account.
	Accounts []string `json:"accounts,omitempty"`
	// RateLimit is the key's token bucket. Nil means the server's default
	// (Config.RateLimit); per_second 0 exempts the key from it.
	RateLimit *RateLimit `json:"rate_limit,omitempty"`
}

// keyFile is the key file's layout.
type keyFile struct {
	Keys []KeySpec `json:"keys"`
}

// ParseKeyFile reads a key file: {"keys": [KeySpec...]}. Unknown fields and
// trailing data are errors, so a misspelt "acounts" cannot silently grant
// access to every account. The keys are checked as CheckKeys does, without
// an admin token.
func ParseKeyFile(r io.Reader) ([]KeySpec, error) {
	body, err := io.ReadAll(io.LimitReader(r, MaxKeyFileBytes+1))
	if err != nil {
		return nil, fmt.Errorf("api: reading the key file: %w", err)
	}
	if len(body) > MaxKeyFileBytes {
		return nil, fmt.Errorf("api: the key file is larger than %d bytes", MaxKeyFileBytes)
	}
	dec := json.NewDecoder(bytes.NewReader(body))
	dec.DisallowUnknownFields()
	var f keyFile
	if err := dec.Decode(&f); err != nil {
		return nil, fmt.Errorf("api: the key file is not valid: %w", err)
	}
	if _, err := dec.Token(); !errors.Is(err, io.EOF) {
		return nil, errors.New("api: the key file must hold a single JSON object")
	}
	if len(f.Keys) == 0 {
		return nil, errors.New("api: the key file has no keys")
	}
	if err := CheckKeys(f.Keys, ""); err != nil {
		return nil, err
	}
	return f.Keys, nil
}

// LoadKeyFile reads and checks the key file at path.
func LoadKeyFile(path string) ([]KeySpec, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, fmt.Errorf("api: opening the key file: %w", err)
	}
	defer f.Close()
	return ParseKeyFile(f)
}

// MinSecretLength is the shortest API key secret, admin token or cursor
// secret accepted.
const MinSecretLength = minSecretLength

// HashedKeyPrefix marks a LEDGERD_API_KEYS entry that is the hex SHA-256 of
// a bearer token rather than the token.
const HashedKeyPrefix = "sha256:"

// EnvKeys turns plain bearer keys, as LEDGERD_API_KEYS gives them, into keys
// with every permission over every account, named env-1, env-2 and so on.
// An entry beginning with HashedKeyPrefix is the token's hex SHA-256.
func EnvKeys(secrets []string) []KeySpec {
	keys := make([]KeySpec, len(secrets))
	for i, s := range secrets {
		keys[i] = KeySpec{ID: fmt.Sprintf(envKeyIDTemplate, i+1), Permissions: AllPermissions}
		if h, ok := strings.CutPrefix(s, HashedKeyPrefix); ok {
			keys[i].SecretSHA256 = h
		} else {
			keys[i].Secret = s
		}
	}
	return keys
}

// HashSecret returns the hex SHA-256 of a bearer token, as secret_sha256
// and LEDGERD_API_KEYS (after HashedKeyPrefix) take it.
func HashSecret(secret string) string {
	sum := sha256.Sum256([]byte(secret))
	return hex.EncodeToString(sum[:])
}

// digest returns the SHA-256 of the key's secret, from whichever form the
// key gives. CheckKeys has made sure there is exactly one.
func (k *KeySpec) digest() ([sha256.Size]byte, error) {
	var sum [sha256.Size]byte
	switch {
	case k.Secret != "" && k.SecretSHA256 != "":
		return sum, errors.New("gives both secret and secret_sha256; keep only one")
	case k.Secret != "":
		if len(k.Secret) < minSecretLength {
			return sum, fmt.Errorf("API keys must be at least %d characters", minSecretLength)
		}
		return sha256.Sum256([]byte(k.Secret)), nil
	case k.SecretSHA256 != "":
		if len(k.SecretSHA256) != 2*sha256.Size {
			return sum, fmt.Errorf("secret_sha256 must be %d hex digits", 2*sha256.Size)
		}
		if _, err := hex.Decode(sum[:], []byte(k.SecretSHA256)); err != nil {
			return sum, fmt.Errorf("secret_sha256 must be %d hex digits", 2*sha256.Size)
		}
		return sum, nil
	}
	return sum, errors.New("has no secret (give secret or secret_sha256)")
}

// expired reports whether the key is past its expiry at now.
func (k *KeySpec) expired(now time.Time) bool {
	return k.ExpiresAt != nil && !now.Before(*k.ExpiresAt)
}

// CheckKeys reports whether a key set and admin token are acceptable to New:
// at least one key and at most MaxKeys; IDs valid and distinct; secrets at
// least 16 characters or a valid secret_sha256 (one form per key),
// distinct and different from the admin token; a set expiry time; known
// permissions without repeats; account prefixes that are valid account
// IDs, without repeats; and rate limits within bounds (RateLimit.Check).
func CheckKeys(keys []KeySpec, adminToken string) error {
	if len(keys) == 0 {
		return errors.New("api: at least one API key is required")
	}
	if len(keys) > MaxKeys {
		return fmt.Errorf("api: at most %d API keys", MaxKeys)
	}
	ids := make(map[string]bool, len(keys))
	secrets := make(map[[sha256.Size]byte]bool, len(keys))
	for i, k := range keys {
		if !ledger.ValidID(k.ID) {
			return fmt.Errorf("api: key %d: %q is not a valid key id (letters, digits and _ . : -, starting with a letter or digit)", i+1, k.ID)
		}
		if ids[k.ID] {
			return fmt.Errorf("api: key id %s is used twice", k.ID)
		}
		ids[k.ID] = true
		sum, err := k.digest()
		if err != nil {
			return fmt.Errorf("api: key %s: %w", k.ID, err)
		}
		if secrets[sum] {
			return fmt.Errorf("api: key %s: the same secret is used by two keys", k.ID)
		}
		secrets[sum] = true
		if k.ExpiresAt != nil && k.ExpiresAt.IsZero() {
			return fmt.Errorf("api: key %s: expires_at must be a time, such as 2027-06-30T00:00:00Z", k.ID)
		}
		if len(k.Permissions) == 0 {
			return fmt.Errorf("api: key %s has no permissions", k.ID)
		}
		for j, p := range k.Permissions {
			if !slices.Contains(AllPermissions, p) {
				return fmt.Errorf("api: key %s: unknown permission %q (read, write, reconcile or admin)", k.ID, p)
			}
			if slices.Contains(k.Permissions[:j], p) {
				return fmt.Errorf("api: key %s: permission %s is given twice", k.ID, p)
			}
		}
		if len(k.Accounts) > MaxKeyPrefixes {
			return fmt.Errorf("api: key %s: at most %d account prefixes", k.ID, MaxKeyPrefixes)
		}
		for j, a := range k.Accounts {
			if !ledger.ValidID(a) {
				return fmt.Errorf("api: key %s: %q is not a valid account id prefix", k.ID, a)
			}
			if slices.Contains(k.Accounts[:j], a) {
				return fmt.Errorf("api: key %s: account prefix %s is given twice", k.ID, a)
			}
		}
		if k.RateLimit != nil {
			if err := k.RateLimit.Check(); err != nil {
				return fmt.Errorf("api: key %s: rate_limit: %w", k.ID, err)
			}
		}
	}
	if adminToken == "" {
		return nil
	}
	if len(adminToken) < minSecretLength {
		return fmt.Errorf("api: the admin token must be at least %d characters", minSecretLength)
	}
	if secrets[sha256.Sum256([]byte(adminToken))] {
		return errors.New("api: the admin token must differ from every API key")
	}
	return nil
}

// principal is an authenticated key.
type principal struct {
	id string
	// scope keeps idempotency keys apart: a fingerprint of the secret, so
	// two clients never see each other's results and a key keeps its
	// idempotency space when the key file is edited around it.
	scope    string
	perms    uint8
	prefixes []string
	// hash is the secret's SHA-256, so a reload can tell whether a key
	// held by an open stream is still in the set unchanged.
	hash [sha256.Size]byte
	// expires is when the key stops authenticating; zero for never.
	expires time.Time
	// limit is the rate limit the key runs under; bucket is its token
	// bucket, nil when it is not limited. The bucket outlives the set: a
	// reload hands it to the key with the same ID.
	limit  RateLimit
	bucket *bucket
}

// same reports whether two principals are the same key with the same
// secret, permissions, prefixes and expiry.
func (p *principal) same(q *principal) bool {
	return p.id == q.id && p.hash == q.hash && p.perms == q.perms && slices.Equal(p.prefixes, q.prefixes) &&
		p.expires.Equal(q.expires)
}

// expired reports whether the key no longer authenticates at now.
func (p *principal) expired(now time.Time) bool {
	return !p.expires.IsZero() && !now.Before(p.expires)
}

func errExpired(p *principal) error {
	return &apiError{http.StatusUnauthorized, "key_expired",
		fmt.Sprintf("API key %s expired at %s", p.id, p.expires.UTC().Format(time.RFC3339))}
}

func permBit(p Permission) uint8 {
	return 1 << slices.Index(AllPermissions, p)
}

func (p *principal) has(perm Permission) bool { return p.perms&permBit(perm) != 0 }

// unscoped reports whether the key may touch every account.
func (p *principal) unscoped() bool { return len(p.prefixes) == 0 }

// allows reports whether the key may touch the account.
func (p *principal) allows(account string) bool {
	if p.unscoped() {
		return true
	}
	for _, pre := range p.prefixes {
		if strings.HasPrefix(account, pre) {
			return true
		}
	}
	return false
}

func (p *principal) scopeText() string {
	return "accounts beginning with " + strings.Join(p.prefixes, ", ")
}

// keyset is an immutable set of keys, looked up by secret. A reload
// replaces the whole set and closes the old one's replaced channel; a
// request keeps the principal it authenticated with until it finishes.
type keyset struct {
	hashes [][sha256.Size]byte
	keys   []principal
	// generation counts the sets a server has had: 1 at start.
	generation uint64
	replaced   chan struct{}
}

// newKeyset builds a set whose keys without a rate limit of their own run
// under def. Buckets are attached by limiter.attach before it is published.
// The specs must have passed CheckKeys.
func newKeyset(specs []KeySpec, generation uint64, def RateLimit) *keyset {
	ks := &keyset{hashes: make([][sha256.Size]byte, len(specs)), keys: make([]principal, len(specs)),
		generation: generation, replaced: make(chan struct{})}
	for i, k := range specs {
		sum, err := k.digest()
		if err != nil {
			panic("api: newKeyset given a key CheckKeys refuses: " + err.Error())
		}
		ks.hashes[i] = sum
		p := principal{id: k.ID, scope: hex.EncodeToString(sum[:8]), prefixes: slices.Clone(k.Accounts), hash: sum,
			limit: effectiveLimit(k, def)}
		if k.ExpiresAt != nil {
			p.expires = *k.ExpiresAt
		}
		for _, perm := range k.Permissions {
			p.perms |= permBit(perm)
		}
		ks.keys[i] = p
	}
	return ks
}

// lookup compares the token's digest with every key's in constant time, so
// the time taken says nothing about which key, if any, nearly matched.
func (ks *keyset) lookup(tok string) *principal {
	sum := sha256.Sum256([]byte(tok))
	found := -1
	for i := range ks.hashes {
		eq := subtle.ConstantTimeCompare(sum[:], ks.hashes[i][:])
		found = subtle.ConstantTimeSelect(eq, i, found)
	}
	if found < 0 {
		return nil
	}
	return &ks.keys[found]
}

// byID returns the key with the ID, or nil.
func (ks *keyset) byID(id string) *principal {
	for i := range ks.keys {
		if ks.keys[i].id == id {
			return &ks.keys[i]
		}
	}
	return nil
}

// holds reports whether the set has the key unchanged.
func (ks *keyset) holds(p *principal) bool {
	q := ks.byID(p.id)
	return q != nil && q.same(p)
}

func caller(r *http.Request) *principal {
	if i := infoOf(r); i != nil {
		return i.p
	}
	return nil
}

func errPermission(p *principal, perm Permission) error {
	return &apiError{http.StatusForbidden, "permission_denied", fmt.Sprintf("API key %s lacks the %s permission", p.id, perm)}
}

func errOutOfScope(p *principal, account string) error {
	return &apiError{http.StatusForbidden, "permission_denied",
		fmt.Sprintf("account %s is outside the scope of API key %s (%s)", account, p.id, p.scopeText())}
}

// requireAccount refuses a request naming an account outside the caller's
// scope.
func requireAccount(r *http.Request, account string) error {
	if p := caller(r); p != nil && !p.allows(account) {
		return errOutOfScope(p, account)
	}
	return nil
}

// requireFilter is for listings over many accounts: a scoped key must
// narrow them with the named filter to an account in its scope.
func requireFilter(r *http.Request, name, account string) error {
	p := caller(r)
	if p == nil || p.unscoped() {
		return nil
	}
	if account == "" {
		return &apiError{http.StatusForbidden, "permission_denied",
			fmt.Sprintf("API key %s is limited to %s; give %s= to choose one", p.id, p.scopeText(), name)}
	}
	return requireAccount(r, account)
}

// requireUnscoped refuses a scoped key on an endpoint over the whole ledger.
func requireUnscoped(r *http.Request) error {
	if p := caller(r); p != nil && !p.unscoped() {
		return &apiError{http.StatusForbidden, "permission_denied",
			fmt.Sprintf("API key %s is limited to %s and this endpoint covers every account", p.id, p.scopeText())}
	}
	return nil
}

// wholeLedger wraps a handler for an endpoint over every account, which
// only a key without account prefixes may call.
func wholeLedger(h handler) handler {
	return func(w http.ResponseWriter, r *http.Request) error {
		if err := requireUnscoped(r); err != nil {
			return err
		}
		return h(w, r)
	}
}

// hidden is the answer for an object outside the caller's scope: the same
// error the ledger gives for one that does not exist.
func hidden(kind, id string) error {
	return &ledger.Error{Code: ledger.CodeNotFound, Message: fmt.Sprintf("%s %s does not exist", kind, id)}
}

// requireTransfer refuses a transfer that has a posting outside the
// caller's scope, as if it did not exist. A transfer that does not exist
// passes, so the ledger gives its own answer.
func (s *Server) requireTransfer(r *http.Request, id string) error {
	p := caller(r)
	if p == nil || p.unscoped() {
		return nil
	}
	tr, err := s.l.Transfer(id)
	if err != nil {
		return nil
	}
	for _, ps := range tr.Postings {
		if !p.allows(ps.Account) {
			return hidden("transfer", id)
		}
	}
	return nil
}

func (s *Server) requireMonitor(r *http.Request, id string) error {
	p := caller(r)
	if p == nil || p.unscoped() {
		return nil
	}
	m, err := s.l.Monitor(id)
	if err == nil && !p.allows(m.Account) {
		return hidden("monitor", id)
	}
	return nil
}

func (s *Server) requireRecon(r *http.Request, id string) error {
	p := caller(r)
	if p == nil || p.unscoped() {
		return nil
	}
	acct, err := s.l.ReconAccount(id)
	if err == nil && !p.allows(acct) {
		return hidden("reconciliation", id)
	}
	return nil
}

// authorizeCommand checks that every account a command touches is in the
// caller's scope. It runs before the ledger sees the command. A command it
// does not know is refused for a scoped key, so a new command cannot slip
// past the check.
func (s *Server) authorizeCommand(r *http.Request, cmd *ledger.Command) error {
	p := caller(r)
	if p == nil || p.unscoped() {
		return nil
	}
	accounts := func(ids ...string) error {
		for _, id := range ids {
			if !p.allows(id) {
				return errOutOfScope(p, id)
			}
		}
		return nil
	}
	transfer := func(t *ledger.TransferSpec) error {
		for _, ps := range t.Postings {
			if err := accounts(ps.Account); err != nil {
				return err
			}
		}
		for _, pc := range t.Preconditions {
			if err := accounts(pc.Account); err != nil {
				return err
			}
		}
		return nil
	}
	switch {
	case cmd.CreateAccount != nil:
		if err := accounts(cmd.CreateAccount.ID); err != nil {
			return err
		}
		if cmd.CreateAccount.Parent != "" {
			return accounts(cmd.CreateAccount.Parent)
		}
		return nil
	case cmd.CreateTransfer != nil:
		return transfer(cmd.CreateTransfer)
	case cmd.CreateBatch != nil:
		for i := range cmd.CreateBatch.Transfers {
			if err := transfer(&cmd.CreateBatch.Transfers[i]); err != nil {
				return err
			}
		}
		return nil
	case cmd.Post != nil:
		return s.requireTransfer(r, cmd.Post.TransferID)
	case cmd.Void != nil:
		return s.requireTransfer(r, cmd.Void.TransferID)
	case cmd.IncreasePending != nil:
		return s.requireTransfer(r, cmd.IncreasePending.TransferID)
	case cmd.ExtendPending != nil:
		return s.requireTransfer(r, cmd.ExtendPending.TransferID)
	case cmd.Reverse != nil:
		return s.requireTransfer(r, cmd.Reverse.TransferID)
	case cmd.FreezeAccount != nil:
		return accounts(cmd.FreezeAccount.AccountID)
	case cmd.UnfreezeAccount != nil:
		return accounts(cmd.UnfreezeAccount.AccountID)
	case cmd.CloseAccount != nil:
		return accounts(cmd.CloseAccount.AccountID)
	case cmd.SetLimit != nil:
		return accounts(cmd.SetLimit.AccountID)
	case cmd.CreateMonitor != nil:
		return accounts(cmd.CreateMonitor.Account)
	case cmd.DeleteMonitor != nil:
		return s.requireMonitor(r, cmd.DeleteMonitor.ID)
	case cmd.SaveRecon != nil:
		return accounts(cmd.SaveRecon.Account)
	case cmd.ConfirmRecon != nil:
		return s.requireRecon(r, cmd.ConfirmRecon.Run)
	case cmd.ReopenRecon != nil:
		return s.requireRecon(r, cmd.ReopenRecon.Run)
	case cmd.ScheduleTransfer != nil:
		return transfer(&cmd.ScheduleTransfer.Transfer)
	case cmd.CancelSchedule != nil:
		return s.requireSchedule(r, cmd.CancelSchedule.ID)
	}
	return requireUnscoped(r)
}

// secretsOf returns what the cursor key is derived from when no cursor
// secret is set: each key's secret, or its digest for a hashed key, so a
// set of plain keys derives the same cursor key as before hashed keys were
// possible.
func secretsOf(keys []KeySpec) []string {
	out := make([]string, len(keys))
	for i, k := range keys {
		if k.Secret != "" {
			out[i] = k.Secret
		} else {
			out[i] = HashedKeyPrefix + strings.ToLower(k.SecretSHA256)
		}
	}
	return out
}
