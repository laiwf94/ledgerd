package main

import (
	"bufio"
	"context"
	"crypto/rand"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"hash/fnv"
	"io"
	"net"
	"net/url"
	"strconv"
	"strings"
	"sync/atomic"
	"syscall"
	"time"
)

// tigerbeetleTarget drives a TigerBeetle replica over its own binary
// protocol, spoken here in Go with the standard library (TigerBeetle's Go
// client needs cgo): 256-byte headers checksummed with AEGIS-128L, a
// session registered per connection, each request hash-chained to the
// previous reply, and bodies in the multi-batch encoding of TigerBeetle
// 0.18.
//
// Each connection is one client session with one request in flight, and
// each call is one request with one event in it, so TigerBeetle is driven
// as ledgerd and Formance are, one request per operation, without the
// client-side batching its own clients do when many callers share one
// client. The workloads map onto it directly:
//
//   - CreateAccounts creates accounts on ledger -tb-ledger without
//     balance limits, many to a request; an account that already exists
//     counts as created.
//   - Transfer is one transfer; Reserve a pending transfer with no
//     timeout; Post posts the whole pending amount and Void voids it.
//   - Balance looks up the account.
//
// A TigerBeetle 0.18 replica accepts tbConnectionsMax client connections
// and closes any more as soon as they connect, so a run has at most that
// many sessions (-tb-sessions) and workers beyond it wait for a free one,
// the wait counted in their latency.
//
// Account IDs are the FNV-128a hash of the workload's names. Transfer IDs
// are the target's start time in the high 64 bits and a counter in the
// low ones, so they rise as TigerBeetle prefers.
type tigerbeetleTarget struct {
	addr    string
	cluster [16]byte
	release uint32
	ledger  uint32
	timeout time.Duration
	dial    func(ctx context.Context, addr string) (net.Conn, error)

	// pool holds one slot per allowed session: a registered session, or
	// nil when the slot's session has not been opened or was dropped.
	pool     chan *tbSession
	sessions atomic.Uint64 // sessions registered, for tests and the log

	idHigh uint64
	idSeq  atomic.Uint64
}

// TigerBeetle wire constants (src/vsr.zig, src/tigerbeetle.zig).
const (
	tbHeaderSize      = 256
	tbMessageSizeMax  = 1 << 20
	tbProtocolVersion = 0
	// tbConnectionsMax is how many client connections a one-replica 0.18.0
	// cluster accepted when measured: the 33rd and later are closed at once.
	tbConnectionsMax = 32

	tbCmdPingClient = 3
	tbCmdPongClient = 4
	tbCmdRequest    = 5
	tbCmdReply      = 8
	tbCmdEviction   = 18

	tbOpRegister        = 2
	tbOpLookupAccounts  = 128 + 12
	tbOpCreateAccounts  = 128 + 18
	tbOpCreateTransfers = 128 + 19

	tbEventSize  = 128 // Account and Transfer
	tbIDSize     = 16  // lookup_accounts events
	tbResultSize = 16  // CreateAccountResult and CreateTransferResult

	tbStatusCreated       = 0xffff_ffff
	tbAccountStatusExists = 21

	tbFlagPending = 1 << 1
	tbFlagPost    = 1 << 2
	tbFlagVoid    = 1 << 3

	tbRegisterRequestSize = 256
	tbRegisterResultSize  = 64
)

var tbOpNames = map[byte]string{
	tbOpRegister: "register", tbOpLookupAccounts: "lookup_accounts",
	tbOpCreateAccounts: "create_accounts", tbOpCreateTransfers: "create_transfers",
}

// parseTBRelease turns "0.18.0" into TigerBeetle's release number: patch
// in the low byte, then minor, then the major in the high 16 bits.
func parseTBRelease(s string) (uint32, error) {
	parts := strings.Split(s, ".")
	if len(parts) != 3 {
		return 0, fmt.Errorf("release %q is not major.minor.patch", s)
	}
	major, err1 := strconv.ParseUint(parts[0], 10, 16)
	minor, err2 := strconv.ParseUint(parts[1], 10, 8)
	patch, err3 := strconv.ParseUint(parts[2], 10, 8)
	if err1 != nil || err2 != nil || err3 != nil || major|minor|patch == 0 {
		return 0, fmt.Errorf("release %q is not major.minor.patch", s)
	}
	return uint32(major)<<16 | uint32(minor)<<8 | uint32(patch), nil
}

// tbAddress takes the host and port from a tcp:// URL.
func tbAddress(base string) (string, error) {
	u, err := url.Parse(base)
	if err != nil || u.Scheme != "tcp" || u.Hostname() == "" || u.Port() == "" || (u.Path != "" && u.Path != "/") {
		return "", fmt.Errorf("url %q is not tcp://host:port", base)
	}
	return u.Host, nil
}

func newTigerbeetleTarget(base string, cluster uint64, release string, ledger uint32, sessions int, timeout time.Duration) (*tigerbeetleTarget, error) {
	addr, err := tbAddress(base)
	if err != nil {
		return nil, err
	}
	rel, err := parseTBRelease(release)
	if err != nil {
		return nil, err
	}
	if ledger == 0 {
		return nil, errors.New("ledger must not be 0")
	}
	if sessions < 1 {
		return nil, errors.New("need at least one session")
	}
	t := &tigerbeetleTarget{
		addr: addr, release: rel, ledger: ledger, timeout: timeout,
		pool:   make(chan *tbSession, sessions),
		idHigh: uint64(time.Now().UnixNano()),
	}
	binary.LittleEndian.PutUint64(t.cluster[:], cluster)
	t.dial = func(ctx context.Context, addr string) (net.Conn, error) {
		var d net.Dialer
		return d.DialContext(ctx, "tcp", addr)
	}
	for range sessions {
		t.pool <- nil
	}
	return t, nil
}

func (*tigerbeetleTarget) Name() string { return "tigerbeetle" }

// TBError is a result TigerBeetle gave for an event, or an eviction.
type TBError struct {
	Op     string
	Reason string
}

func (e *TBError) Error() string { return "tigerbeetle " + e.Op + ": " + e.Reason }

// Class is how reports count the error.
func (e *TBError) Class() string { return "tigerbeetle " + e.Reason }

// tbSession is one connection with a registered client session.
type tbSession struct {
	t       *tigerbeetleTarget
	conn    net.Conn
	r       *bufio.Reader
	client  [16]byte
	session uint64
	parent  [16]byte // the context of the last reply
	request uint32
	view    uint32
	// batchLimit is the largest body the cluster takes, from register.
	batchLimit uint32
	buf        []byte
	hdr        [tbHeaderSize]byte
	body       []byte
}

// get takes a session slot and opens the session if it has none.
func (t *tigerbeetleTarget) get(ctx context.Context) (*tbSession, error) {
	var s *tbSession
	select {
	case s = <-t.pool:
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	if s != nil {
		return s, nil
	}
	s, err := t.open(ctx)
	if err != nil {
		t.pool <- nil
		return nil, err
	}
	return s, nil
}

// put gives the slot back; a session whose request failed is closed, as
// its request numbers and hash chain can no longer be trusted.
func (t *tigerbeetleTarget) put(s *tbSession, err error) {
	if err != nil {
		var te *TBError
		if !errors.As(err, &te) || strings.HasPrefix(te.Reason, "evicted") {
			s.conn.Close()
			s = nil
		}
	}
	t.pool <- s
}

// open connects and registers a new session.
func (t *tigerbeetleTarget) open(ctx context.Context) (*tbSession, error) {
	conn, err := t.dial(ctx, t.addr)
	if err != nil {
		return nil, err
	}
	s := &tbSession{t: t, conn: conn, r: bufio.NewReaderSize(conn, 64<<10)}
	if _, err := rand.Read(s.client[:]); err != nil {
		conn.Close()
		return nil, err
	}
	s.client[0] |= 1 // never zero
	res, err := s.do(ctx, tbOpRegister, make([]byte, tbRegisterRequestSize))
	if err != nil {
		conn.Close()
		if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) ||
			errors.Is(err, syscall.ECONNRESET) || errors.Is(err, syscall.EPIPE) {
			// A replica closes connections beyond its limit unanswered;
			// the close is seen as EOF, or as a reset when it races the
			// register request.
			return nil, fmt.Errorf("%w (the replica closed the connection: it takes a limited number of clients, %d for 0.18, so lower -tb-sessions)", err, tbConnectionsMax)
		}
		return nil, err
	}
	if len(res) != tbRegisterResultSize {
		conn.Close()
		return nil, fmt.Errorf("tigerbeetle register: result of %d bytes, want %d", len(res), tbRegisterResultSize)
	}
	s.batchLimit = binary.LittleEndian.Uint32(res)
	if s.batchLimit < 2*tbEventSize || s.batchLimit > tbMessageSizeMax-tbHeaderSize {
		conn.Close()
		return nil, fmt.Errorf("tigerbeetle register: batch size limit %d", s.batchLimit)
	}
	t.sessions.Add(1)
	return s, nil
}

// do sends one request and waits for its reply, returning the reply's
// body, which is valid until the session's next request.
func (s *tbSession) do(ctx context.Context, op byte, body []byte) ([]byte, error) {
	deadline := time.Now().Add(s.t.timeout)
	if d, ok := ctx.Deadline(); ok && d.Before(deadline) {
		deadline = d
	}
	s.conn.SetDeadline(deadline)
	stop := context.AfterFunc(ctx, func() { s.conn.SetDeadline(time.Unix(1, 0)) })
	reply, err := s.roundTrip(op, body)
	if !stop() {
		// Cancelled while in flight: the deadline may have been moved to
		// the past, so the caller drops the session.
		return nil, ctx.Err()
	}
	return reply, err
}

func (s *tbSession) roundTrip(op byte, body []byte) ([]byte, error) {
	name := tbOpNames[op]
	size := tbHeaderSize + len(body)
	if size > tbMessageSizeMax {
		return nil, fmt.Errorf("tigerbeetle %s: request of %d bytes", name, size)
	}
	s.buf = append(s.buf[:0], make([]byte, size)...)
	h := s.buf[:tbHeaderSize]
	copy(h[80:96], s.t.cluster[:])
	binary.LittleEndian.PutUint32(h[96:], uint32(size))
	binary.LittleEndian.PutUint32(h[104:], s.view)
	binary.LittleEndian.PutUint32(h[108:], s.t.release)
	binary.LittleEndian.PutUint16(h[112:], tbProtocolVersion)
	h[114] = tbCmdRequest
	if op != tbOpRegister {
		copy(h[128:144], s.parent[:])
		binary.LittleEndian.PutUint64(h[176:], s.session)
	}
	copy(h[160:176], s.client[:])
	binary.LittleEndian.PutUint32(h[192:], s.request)
	h[196] = op
	copy(s.buf[tbHeaderSize:], body)
	sealTB(s.buf)
	var requestChecksum [16]byte
	copy(requestChecksum[:], h[0:16])
	msg := s.buf
	if op == tbOpRegister {
		// Introduce the client to the replica as its own clients do.
		ping := make([]byte, tbHeaderSize)
		copy(ping[80:96], s.t.cluster[:])
		binary.LittleEndian.PutUint32(ping[96:], tbHeaderSize)
		binary.LittleEndian.PutUint32(ping[108:], s.t.release)
		ping[114] = tbCmdPingClient
		copy(ping[128:144], s.client[:])
		binary.LittleEndian.PutUint64(ping[144:], uint64(time.Now().UnixNano()))
		sealTB(ping)
		msg = append(msg, ping...)
	}
	if _, err := s.conn.Write(msg); err != nil {
		return nil, err
	}
	for {
		cmd, err := s.read()
		if err != nil {
			return nil, fmt.Errorf("tigerbeetle %s: %w", name, err)
		}
		r := s.hdr[:]
		switch cmd {
		case tbCmdPongClient:
			continue
		case tbCmdEviction:
			if !equal16(r[128:144], s.client[:]) {
				continue
			}
			return nil, &TBError{Op: name, Reason: "evicted " + tbEvictionReason(r[255])}
		case tbCmdReply:
		default:
			continue
		}
		if !equal16(r[192:208], s.client[:]) {
			continue
		}
		if req := binary.LittleEndian.Uint32(r[232:]); req < s.request {
			continue // a late duplicate of an earlier reply
		} else if req != s.request {
			return nil, fmt.Errorf("tigerbeetle %s: reply to request %d, sent %d", name, req, s.request)
		}
		switch {
		case !equal16(r[128:144], requestChecksum[:]):
			return nil, fmt.Errorf("tigerbeetle %s: reply is for another request", name)
		case r[236] != op:
			return nil, fmt.Errorf("tigerbeetle %s: reply has operation %d", name, r[236])
		case !equal16(r[80:96], s.t.cluster[:]):
			return nil, fmt.Errorf("tigerbeetle %s: reply from another cluster", name)
		case binary.LittleEndian.Uint64(r[208:]) != binary.LittleEndian.Uint64(r[216:]) || binary.LittleEndian.Uint64(r[216:]) == 0:
			return nil, fmt.Errorf("tigerbeetle %s: reply op and commit differ", name)
		}
		copy(s.parent[:], r[160:176])
		if v := binary.LittleEndian.Uint32(r[104:]); v > s.view {
			s.view = v
		}
		if op == tbOpRegister {
			s.session = binary.LittleEndian.Uint64(r[216:])
		}
		s.request++
		return s.body, nil
	}
}

// read reads one message, checks both checksums and the frame, and keeps
// its header in s.hdr and its body in s.body.
func (s *tbSession) read() (byte, error) {
	if _, err := io.ReadFull(s.r, s.hdr[:]); err != nil {
		return 0, err
	}
	h := s.hdr[:]
	if c := tbChecksum(h[16:]); !equal16(c[:], h[0:16]) {
		return 0, errors.New("header checksum does not match")
	}
	size := binary.LittleEndian.Uint32(h[96:])
	switch {
	case size < tbHeaderSize || size > tbMessageSizeMax:
		return 0, fmt.Errorf("message size %d", size)
	case !zero(h[16:32]) || !zero(h[48:80]) || !zero(h[100:104]) || !zero(h[116:128]):
		return 0, errors.New("reserved header fields are not zero")
	case binary.LittleEndian.Uint16(h[112:]) != tbProtocolVersion:
		return 0, fmt.Errorf("protocol %d", binary.LittleEndian.Uint16(h[112:]))
	}
	n := int(size) - tbHeaderSize
	if cap(s.body) < n {
		s.body = make([]byte, n)
	}
	s.body = s.body[:n]
	if _, err := io.ReadFull(s.r, s.body); err != nil {
		return 0, err
	}
	if c := tbChecksum(s.body); !equal16(c[:], h[32:48]) {
		return 0, errors.New("body checksum does not match")
	}
	return h[114], nil
}

// sealTB sets a message's body checksum and then its header checksum.
func sealTB(msg []byte) {
	c := tbChecksum(msg[tbHeaderSize:])
	copy(msg[32:48], c[:])
	c = tbChecksum(msg[16:tbHeaderSize])
	copy(msg[0:16], c[:])
}

func equal16(a, b []byte) bool { return string(a[:16]) == string(b[:16]) }

func zero(b []byte) bool {
	for _, x := range b {
		if x != 0 {
			return false
		}
	}
	return true
}

// tbTrailerSize is the size of a one-batch multi-batch trailer for
// elements of this size: one count and the batch count, padded to a whole
// element.
func tbTrailerSize(elem int) int { return (4 + elem - 1) / elem * elem }

// tbEncodeBatch appends events (count of them, elem bytes each) with the
// trailer that makes them one batch.
func tbEncodeBatch(events []byte, elem int) []byte {
	count := len(events) / elem
	n := tbTrailerSize(elem)
	out := append(events, make([]byte, n)...)
	tr := out[len(events):]
	for i := range tr[:n-4] {
		tr[i] = 0xff
	}
	binary.LittleEndian.PutUint16(tr[n-4:], uint16(count))
	binary.LittleEndian.PutUint16(tr[n-2:], 1)
	return out
}

// tbDecodeBatch returns the elements of a one-batch reply.
func tbDecodeBatch(body []byte, elem int) ([]byte, error) {
	n := tbTrailerSize(elem)
	if len(body) < n || len(body)%elem != 0 {
		return nil, fmt.Errorf("reply body of %d bytes is not a batch of %d-byte results", len(body), elem)
	}
	tr := body[len(body)-n:]
	if batches := binary.LittleEndian.Uint16(tr[n-2:]); batches != 1 {
		return nil, fmt.Errorf("reply has %d batches, want 1", batches)
	}
	for _, x := range tr[:n-4] {
		if x != 0xff {
			return nil, errors.New("reply trailer padding is not 0xffff")
		}
	}
	count := int(binary.LittleEndian.Uint16(tr[n-4:]))
	if count*elem != len(body)-n {
		return nil, fmt.Errorf("reply trailer counts %d results in %d bytes", count, len(body)-n)
	}
	return body[:count*elem], nil
}

// tbAccountID maps a workload's account name to a 128-bit ID.
func tbAccountID(name string) [16]byte {
	h := fnv.New128a()
	h.Write([]byte(name))
	var id [16]byte
	sum := h.Sum(nil) // big-endian
	for i := range 16 {
		id[i] = sum[15-i]
	}
	if zero(id[:]) || string(id[:]) == strings.Repeat("\xff", 16) {
		id[0] ^= 1 // 0 and the largest ID are not allowed
	}
	return id
}

// nextID returns a new transfer ID.
func (t *tigerbeetleTarget) nextID() [16]byte {
	var id [16]byte
	binary.LittleEndian.PutUint64(id[0:], t.idSeq.Add(1))
	binary.LittleEndian.PutUint64(id[8:], t.idHigh)
	return id
}

// call runs one request on a pooled session.
func (t *tigerbeetleTarget) call(ctx context.Context, op byte, body []byte, check func([]byte) error) error {
	s, err := t.get(ctx)
	if err != nil {
		return err
	}
	reply, err := s.do(ctx, op, body)
	if err == nil {
		err = check(reply)
	}
	t.put(s, err)
	return err
}

// createResults checks one result per event: created, or a status that
// allowed says is fine.
func createResults(op string, n int, names map[uint32]string, allowed uint32) func([]byte) error {
	return func(reply []byte) error {
		res, err := tbDecodeBatch(reply, tbResultSize)
		if err != nil {
			return fmt.Errorf("tigerbeetle %s: %w", op, err)
		}
		if len(res) != n*tbResultSize {
			return fmt.Errorf("tigerbeetle %s: %d results for %d events", op, len(res)/tbResultSize, n)
		}
		for i := 0; i < len(res); i += tbResultSize {
			st := binary.LittleEndian.Uint32(res[i+8:])
			if st == tbStatusCreated || (allowed != 0 && st == allowed) {
				continue
			}
			name := names[st]
			if name == "" {
				name = "status_" + strconv.FormatUint(uint64(st), 10)
			}
			return &TBError{Op: op, Reason: name}
		}
		return nil
	}
}

// Ready answers nil once a session registers, and keeps that session.
func (t *tigerbeetleTarget) Ready(ctx context.Context) error {
	s, err := t.get(ctx)
	if err != nil {
		return err
	}
	t.put(s, nil)
	return nil
}

func (t *tigerbeetleTarget) CreateAccounts(ctx context.Context, ids []string) error {
	// Find the batch size limit from one session first.
	s, err := t.get(ctx)
	if err != nil {
		return err
	}
	per := min(int(s.batchLimit)/tbEventSize-1, 8189)
	t.put(s, nil)
	chunks := (len(ids) + per - 1) / per
	return parallel(ctx, chunks, cap(t.pool), func(c int) error {
		part := ids[c*per : min(len(ids), (c+1)*per)]
		events := make([]byte, len(part)*tbEventSize, len(part)*tbEventSize+tbEventSize)
		for i, name := range part {
			e := events[i*tbEventSize:]
			id := tbAccountID(name)
			copy(e[0:16], id[:])
			binary.LittleEndian.PutUint32(e[112:], t.ledger)
			binary.LittleEndian.PutUint16(e[116:], 1) // code
		}
		err := t.call(ctx, tbOpCreateAccounts, tbEncodeBatch(events, tbEventSize),
			createResults("create_accounts", len(part), tbAccountStatusNames, tbAccountStatusExists))
		if err != nil {
			return fmt.Errorf("open accounts: %w", err)
		}
		return nil
	})
}

// transfer sends one transfer event.
func (t *tigerbeetleTarget) transfer(ctx context.Context, id [16]byte, debit, credit string, amount int64, flags uint16, pending [16]byte) error {
	var buf [tbEventSize + tbEventSize]byte
	e := buf[:tbEventSize]
	copy(e[0:16], id[:])
	if flags&(tbFlagPost|tbFlagVoid) == 0 {
		d, c := tbAccountID(debit), tbAccountID(credit)
		copy(e[16:32], d[:])
		copy(e[32:48], c[:])
		binary.LittleEndian.PutUint64(e[48:], uint64(amount))
		binary.LittleEndian.PutUint32(e[112:], t.ledger)
		binary.LittleEndian.PutUint16(e[116:], 1) // code
	} else {
		copy(e[64:80], pending[:])
		if flags&tbFlagPost != 0 {
			for i := 48; i < 64; i++ {
				e[i] = 0xff // the whole pending amount
			}
		}
	}
	binary.LittleEndian.PutUint16(e[118:], flags)
	return t.call(ctx, tbOpCreateTransfers, tbEncodeBatch(e, tbEventSize),
		createResults("create_transfers", 1, tbTransferStatusNames, 0))
}

func (t *tigerbeetleTarget) Transfer(ctx context.Context, debit, credit string, amount int64) error {
	return t.transfer(ctx, t.nextID(), debit, credit, amount, 0, [16]byte{})
}

func (t *tigerbeetleTarget) Reserve(ctx context.Context, debit, credit string, amount int64) (string, error) {
	id := t.nextID()
	if err := t.transfer(ctx, id, debit, credit, amount, tbFlagPending, [16]byte{}); err != nil {
		return "", err
	}
	return hex.EncodeToString(id[:]), nil
}

func (t *tigerbeetleTarget) finish(ctx context.Context, pending string, flag uint16) error {
	var p [16]byte
	if n, err := hex.Decode(p[:], []byte(pending)); err != nil || n != 16 {
		return fmt.Errorf("pending transfer id %q is not 32 hex digits", pending)
	}
	return t.transfer(ctx, t.nextID(), "", "", 0, flag, p)
}

func (t *tigerbeetleTarget) Post(ctx context.Context, id string) error {
	return t.finish(ctx, id, tbFlagPost)
}

func (t *tigerbeetleTarget) Void(ctx context.Context, id string) error {
	return t.finish(ctx, id, tbFlagVoid)
}

func (t *tigerbeetleTarget) Balance(ctx context.Context, name string) error {
	id := tbAccountID(name)
	body := tbEncodeBatch(append(make([]byte, 0, 2*tbIDSize), id[:]...), tbIDSize)
	return t.call(ctx, tbOpLookupAccounts, body, func(reply []byte) error {
		res, err := tbDecodeBatch(reply, tbEventSize)
		if err != nil {
			return fmt.Errorf("tigerbeetle lookup_accounts: %w", err)
		}
		if len(res) == 0 {
			return &TBError{Op: "lookup_accounts", Reason: "account_not_found"}
		}
		if len(res) != tbEventSize || !equal16(res[0:16], id[:]) {
			return errors.New("tigerbeetle lookup_accounts: reply is not the account asked for")
		}
		return nil
	})
}

// Close closes every open session.
func (t *tigerbeetleTarget) Close() {
	for range cap(t.pool) {
		if s := <-t.pool; s != nil {
			s.conn.Close()
		}
	}
}

func tbEvictionReason(r byte) string {
	reasons := []string{"reserved", "no_session", "client_release_too_low", "client_release_too_high",
		"invalid_request_operation", "invalid_request_body", "invalid_request_body_size", "session_too_low",
		"session_release_mismatch"}
	if int(r) < len(reasons) {
		return reasons[r]
	}
	return "reason_" + strconv.Itoa(int(r))
}

// Result names, from CreateAccountStatus and CreateTransferStatus.
var tbAccountStatusNames = map[uint32]string{
	1: "linked_event_failed", 2: "linked_event_chain_open", 3: "timestamp_must_be_zero",
	4: "reserved_field", 5: "reserved_flag", 6: "id_must_not_be_zero", 7: "id_must_not_be_int_max",
	8: "flags_are_mutually_exclusive", 9: "debits_pending_must_be_zero", 10: "debits_posted_must_be_zero",
	11: "credits_pending_must_be_zero", 12: "credits_posted_must_be_zero", 13: "ledger_must_not_be_zero",
	14: "code_must_not_be_zero", 15: "exists_with_different_flags", 16: "exists_with_different_user_data_128",
	17: "exists_with_different_user_data_64", 18: "exists_with_different_user_data_32",
	19: "exists_with_different_ledger", 20: "exists_with_different_code", 21: "exists",
	22: "imported_event_expected", 23: "imported_event_not_expected",
	24: "imported_event_timestamp_out_of_range", 25: "imported_event_timestamp_must_not_advance",
	26: "imported_event_timestamp_must_not_regress",
}

var tbTransferStatusNames = map[uint32]string{
	1: "linked_event_failed", 2: "linked_event_chain_open", 3: "timestamp_must_be_zero", 4: "reserved_flag",
	5: "id_must_not_be_zero", 6: "id_must_not_be_int_max", 7: "flags_are_mutually_exclusive",
	8: "debit_account_id_must_not_be_zero", 9: "debit_account_id_must_not_be_int_max",
	10: "credit_account_id_must_not_be_zero", 11: "credit_account_id_must_not_be_int_max",
	12: "accounts_must_be_different", 13: "pending_id_must_be_zero", 14: "pending_id_must_not_be_zero",
	15: "pending_id_must_not_be_int_max", 16: "pending_id_must_be_different",
	17: "timeout_reserved_for_pending_transfer", 18: "amount_must_not_be_zero", 19: "ledger_must_not_be_zero",
	20: "code_must_not_be_zero", 21: "debit_account_not_found", 22: "credit_account_not_found",
	23: "accounts_must_have_the_same_ledger", 24: "transfer_must_have_the_same_ledger_as_accounts",
	25: "pending_transfer_not_found", 26: "pending_transfer_not_pending",
	27: "pending_transfer_has_different_debit_account_id", 28: "pending_transfer_has_different_credit_account_id",
	29: "pending_transfer_has_different_ledger", 30: "pending_transfer_has_different_code",
	31: "exceeds_pending_transfer_amount", 32: "pending_transfer_has_different_amount",
	33: "pending_transfer_already_posted", 34: "pending_transfer_already_voided", 35: "pending_transfer_expired",
	36: "exists_with_different_flags", 37: "exists_with_different_debit_account_id",
	38: "exists_with_different_credit_account_id", 39: "exists_with_different_amount",
	40: "exists_with_different_pending_id", 41: "exists_with_different_user_data_128",
	42: "exists_with_different_user_data_64", 43: "exists_with_different_user_data_32",
	44: "exists_with_different_timeout", 45: "exists_with_different_code", 46: "exists",
	47: "overflows_debits_pending", 48: "overflows_credits_pending", 49: "overflows_debits_posted",
	50: "overflows_credits_posted", 51: "overflows_debits", 52: "overflows_credits", 53: "overflows_timeout",
	54: "exceeds_credits", 55: "exceeds_debits", 56: "imported_event_expected", 57: "imported_event_not_expected",
	58: "imported_event_timestamp_out_of_range", 59: "imported_event_timestamp_must_not_advance",
	60: "imported_event_timestamp_must_not_regress", 61: "imported_event_timestamp_must_postdate_debit_account",
	62: "imported_event_timestamp_must_postdate_credit_account", 63: "imported_event_timeout_must_be_zero",
	64: "closing_transfer_must_be_pending", 65: "debit_account_already_closed", 66: "credit_account_already_closed",
	67: "exists_with_different_ledger", 68: "id_already_failed",
}
