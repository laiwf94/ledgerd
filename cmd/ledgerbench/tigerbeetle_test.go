package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net"
	"strings"
	"sync"
	"testing"
	"time"
)

// fakeTB is a one-replica TigerBeetle cluster speaking the wire protocol
// with the checks a real replica makes: both checksums, the header frame,
// the client release, register before anything else, the session number,
// request numbers that rise by one, each request's parent equal to the
// previous reply's context, multi-batch bodies, and the state machine's
// rules for the accounts and transfers the adapter creates. Anything the
// replica would refuse fails the test rather than being answered.
type fakeTB struct {
	t       *testing.T
	ln      net.Listener
	cluster [16]byte
	release uint32
	// corrupt flips a byte of the next reply's body after it is sealed.
	corrupt bool
	// evictAll answers every request with this eviction reason.
	evictAll byte
	// batchLimit is what register reports.
	batchLimit uint32
	// connsMax is how many client connections it serves at once; it
	// closes any more as soon as they connect, as a 0.18 replica does.
	connsMax int

	mu        sync.Mutex
	commit    uint64
	sessions  map[[16]byte]*fakeTBSession
	accounts  map[[16]byte]*fakeTBAccount
	transfers map[[16]byte]*fakeTBTransfer
	ops       map[byte]int
	events    map[byte]int
	conns     []net.Conn
	live      int // connections being served
	refused   int // connections closed for being over connsMax
}

type fakeTBSession struct {
	session uint64
	request uint32
	context [16]byte
}

type fakeTBAccount struct {
	ledger                                                     uint32
	debitsPending, debitsPosted, creditsPending, creditsPosted uint64
}

type fakeTBTransfer struct {
	debit, credit [16]byte
	amount        uint64
	pending       bool
	state         string // pending, posted, voided, or "" for single-phase
}

func newFakeTB(t *testing.T, release uint32) *fakeTB {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	f := &fakeTB{
		t: t, ln: ln, release: release, batchLimit: tbMessageSizeMax - tbHeaderSize, connsMax: tbConnectionsMax,
		sessions: map[[16]byte]*fakeTBSession{}, accounts: map[[16]byte]*fakeTBAccount{},
		transfers: map[[16]byte]*fakeTBTransfer{}, ops: map[byte]int{}, events: map[byte]int{},
	}
	go f.serve()
	t.Cleanup(f.close)
	return f
}

func (f *fakeTB) url() string { return "tcp://" + f.ln.Addr().String() }

func (f *fakeTB) close() {
	f.ln.Close()
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, c := range f.conns {
		c.Close()
	}
}

func (f *fakeTB) serve() {
	for {
		c, err := f.ln.Accept()
		if err != nil {
			return
		}
		f.mu.Lock()
		if f.live >= f.connsMax {
			f.refused++
			f.mu.Unlock()
			c.Close()
			continue
		}
		f.live++
		f.conns = append(f.conns, c)
		f.mu.Unlock()
		go func() {
			f.conn(c)
			f.mu.Lock()
			f.live--
			f.mu.Unlock()
		}()
	}
}

// fail reports a protocol violation; the replica would drop the message.
func (f *fakeTB) fail(c net.Conn, format string, args ...any) {
	f.t.Errorf("fake tigerbeetle: "+format, args...)
	c.Close()
}

func (f *fakeTB) conn(c net.Conn) {
	defer c.Close()
	for {
		var h [tbHeaderSize]byte
		if _, err := io.ReadFull(c, h[:]); err != nil {
			return
		}
		if sum := tbChecksum(h[16:]); !bytes.Equal(sum[:], h[:16]) {
			f.fail(c, "header checksum")
			return
		}
		size := binary.LittleEndian.Uint32(h[96:])
		if size < tbHeaderSize || size > tbMessageSizeMax {
			f.fail(c, "size %d", size)
			return
		}
		body := make([]byte, size-tbHeaderSize)
		if _, err := io.ReadFull(c, body); err != nil {
			return
		}
		if sum := tbChecksum(body); !bytes.Equal(sum[:], h[32:48]) {
			f.fail(c, "body checksum")
			return
		}
		switch {
		case !zero(h[16:32]), !zero(h[48:80]), !zero(h[100:104]), !zero(h[116:128]):
			f.fail(c, "padding, nonce, epoch or reserved frame not zero")
			return
		case binary.LittleEndian.Uint16(h[112:]) != 0:
			f.fail(c, "protocol")
			return
		case !bytes.Equal(h[80:96], f.cluster[:]):
			f.fail(c, "cluster %x", h[80:96])
			return
		case binary.LittleEndian.Uint32(h[108:]) == 0:
			f.fail(c, "release 0")
			return
		case h[115] != 0:
			f.fail(c, "replica %d", h[115])
			return
		}
		switch h[114] {
		case tbCmdPingClient:
			if size != tbHeaderSize || zero(h[128:144]) || !zero(h[160:256]) {
				f.fail(c, "ping_client frame")
				return
			}
			var p [tbHeaderSize]byte
			copy(p[80:96], f.cluster[:])
			binary.LittleEndian.PutUint32(p[96:], tbHeaderSize)
			binary.LittleEndian.PutUint32(p[108:], f.release)
			p[114] = tbCmdPongClient
			copy(p[128:136], h[144:152])
			sealTB(p[:])
			c.Write(p[:])
		case tbCmdRequest:
			out, ok := f.request(c, h[:], body)
			if !ok {
				return
			}
			if _, err := c.Write(out); err != nil {
				return
			}
		default:
			f.fail(c, "command %d", h[114])
			return
		}
	}
}

func evictionMsg(cluster [16]byte, release uint32, client []byte, reason byte) []byte {
	e := make([]byte, tbHeaderSize)
	copy(e[80:96], cluster[:])
	binary.LittleEndian.PutUint32(e[96:], tbHeaderSize)
	binary.LittleEndian.PutUint32(e[108:], release)
	e[114] = tbCmdEviction
	copy(e[128:144], client)
	e[255] = reason
	sealTB(e)
	return e
}

// request checks and applies one request and returns the bytes to send.
func (f *fakeTB) request(c net.Conn, h, body []byte) ([]byte, bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	client := [16]byte(h[160:176])
	op := h[196]
	session := binary.LittleEndian.Uint64(h[176:])
	reqNum := binary.LittleEndian.Uint32(h[192:])
	if zero(client[:]) || !zero(h[144:160]) || !zero(h[197:200]) || !zero(h[204:256]) {
		f.fail(c, "request client, padding or reserved")
		return nil, false
	}
	if rel := binary.LittleEndian.Uint32(h[108:]); f.evictAll != 0 || rel != f.release {
		reason := f.evictAll
		if reason == 0 {
			reason = 3 // client_release_too_high
			if rel < f.release {
				reason = 2
			}
		}
		return evictionMsg(f.cluster, f.release, client[:], reason), true
	}
	if op == tbOpRegister {
		if !zero(h[128:144]) || session != 0 || reqNum != 0 || len(body) != tbRegisterRequestSize || !zero(body) {
			f.fail(c, "register frame")
			return nil, false
		}
	} else {
		s := f.sessions[client]
		switch {
		case s == nil:
			return evictionMsg(f.cluster, f.release, client[:], 1), true // no_session
		case session != s.session:
			f.fail(c, "session %d, registered %d", session, s.session)
			return nil, false
		case reqNum != s.request+1:
			f.fail(c, "request %d after %d", reqNum, s.request)
			return nil, false
		case !bytes.Equal(h[128:144], s.context[:]):
			f.fail(c, "parent is not the previous reply's context")
			return nil, false
		}
		s.request = reqNum
	}
	f.ops[op]++
	var result []byte
	switch op {
	case tbOpRegister:
		result = make([]byte, tbRegisterResultSize)
		binary.LittleEndian.PutUint32(result, f.batchLimit)
	case tbOpCreateAccounts, tbOpCreateTransfers, tbOpLookupAccounts:
		elem := tbEventSize
		if op == tbOpLookupAccounts {
			elem = tbIDSize
		}
		events, err := tbDecodeBatch(body, elem)
		if err != nil || len(events) == 0 {
			f.fail(c, "body of %s: %v", tbOpNames[op], err)
			return nil, false
		}
		f.events[op] += len(events) / elem
		var res []byte
		for i := 0; i < len(events); i += elem {
			e := events[i : i+elem]
			switch op {
			case tbOpCreateAccounts:
				res = binary.LittleEndian.AppendUint64(res, 1)
				res = binary.LittleEndian.AppendUint32(res, f.createAccount(e))
				res = binary.LittleEndian.AppendUint32(res, 0)
			case tbOpCreateTransfers:
				res = binary.LittleEndian.AppendUint64(res, 1)
				res = binary.LittleEndian.AppendUint32(res, f.createTransfer(e))
				res = binary.LittleEndian.AppendUint32(res, 0)
			case tbOpLookupAccounts:
				if a := f.accounts[[16]byte(e)]; a != nil {
					acc := make([]byte, tbEventSize)
					copy(acc, e)
					binary.LittleEndian.PutUint32(acc[112:], a.ledger)
					res = append(res, acc...)
				}
			}
		}
		resElem := tbResultSize
		if op == tbOpLookupAccounts {
			resElem = tbEventSize
		}
		result = tbEncodeBatch(res, resElem)
	default:
		return evictionMsg(f.cluster, f.release, client[:], 4), true // invalid_request_operation
	}
	f.commit++
	r := make([]byte, tbHeaderSize+len(result))
	copy(r[80:96], f.cluster[:])
	binary.LittleEndian.PutUint32(r[96:], uint32(len(r)))
	binary.LittleEndian.PutUint32(r[108:], f.release)
	r[114] = tbCmdReply
	copy(r[128:144], h[0:16])
	copy(r[192:208], client[:])
	binary.LittleEndian.PutUint64(r[208:], f.commit)
	binary.LittleEndian.PutUint64(r[216:], f.commit)
	binary.LittleEndian.PutUint64(r[224:], uint64(time.Now().UnixNano()))
	binary.LittleEndian.PutUint32(r[232:], reqNum)
	r[236] = op
	copy(r[tbHeaderSize:], result)
	ctx := tbChecksum(r[16:tbHeaderSize])
	copy(r[160:176], ctx[:])
	sealTB(r)
	if op == tbOpRegister {
		f.sessions[client] = &fakeTBSession{session: f.commit, context: ctx}
	} else {
		f.sessions[client].context = ctx
	}
	if f.corrupt && len(result) > 0 {
		f.corrupt = false
		r[tbHeaderSize] ^= 1
	}
	// A pong the client did not ask for may arrive before a reply.
	var pong [tbHeaderSize]byte
	copy(pong[80:96], f.cluster[:])
	binary.LittleEndian.PutUint32(pong[96:], tbHeaderSize)
	binary.LittleEndian.PutUint32(pong[108:], f.release)
	pong[114] = tbCmdPongClient
	sealTB(pong[:])
	return append(pong[:], r...), true
}

func u128IsMax(b []byte) bool { return string(b[:16]) == strings.Repeat("\xff", 16) }

// u64Amount returns an amount that fits in 64 bits, or false.
func u64Amount(b []byte) (uint64, bool) {
	return binary.LittleEndian.Uint64(b), zero(b[8:16])
}

func (f *fakeTB) createAccount(e []byte) uint32 {
	id := [16]byte(e[:16])
	switch {
	case binary.LittleEndian.Uint64(e[120:]) != 0:
		return 3
	case !zero(e[108:112]):
		return 4
	case binary.LittleEndian.Uint16(e[118:]) != 0: // the adapter sets no flags
		return 5
	case zero(id[:]):
		return 6
	case u128IsMax(id[:]):
		return 7
	case f.accounts[id] != nil:
		return 21
	case !zero(e[16:80]):
		return 9
	case binary.LittleEndian.Uint32(e[112:]) == 0:
		return 13
	case binary.LittleEndian.Uint16(e[116:]) == 0:
		return 14
	}
	f.accounts[id] = &fakeTBAccount{ledger: binary.LittleEndian.Uint32(e[112:])}
	return tbStatusCreated
}

func (f *fakeTB) createTransfer(e []byte) uint32 {
	id := [16]byte(e[:16])
	flags := binary.LittleEndian.Uint16(e[118:])
	amount, fits := u64Amount(e[48:64])
	switch {
	case binary.LittleEndian.Uint64(e[120:]) != 0:
		return 3
	case flags&^(tbFlagPending|tbFlagPost|tbFlagVoid) != 0:
		return 4
	case zero(id[:]):
		return 5
	case u128IsMax(id[:]):
		return 6
	case f.transfers[id] != nil:
		return 46
	}
	n := 0
	for _, b := range []uint16{tbFlagPending, tbFlagPost, tbFlagVoid} {
		if flags&b != 0 {
			n++
		}
	}
	if n > 1 {
		return 7
	}
	if flags&(tbFlagPost|tbFlagVoid) != 0 {
		pid := [16]byte(e[64:80])
		switch {
		case zero(pid[:]):
			return 14
		case pid == id:
			return 16
		case binary.LittleEndian.Uint32(e[108:]) != 0:
			return 17
		}
		p := f.transfers[pid]
		switch {
		case p == nil:
			return 25
		case !p.pending:
			return 26
		case !zero(e[16:32]) && [16]byte(e[16:32]) != p.debit:
			return 27
		case !zero(e[32:48]) && [16]byte(e[32:48]) != p.credit:
			return 28
		case p.state == "posted":
			return 33
		case p.state == "voided":
			return 34
		}
		actual := p.amount
		if flags&tbFlagVoid != 0 {
			if !zero(e[48:64]) && !(fits && amount == p.amount) {
				return 32
			}
		} else if !u128IsMax(e[48:64]) {
			if !fits || amount > p.amount {
				return 31
			}
			actual = amount
		}
		d, cr := f.accounts[p.debit], f.accounts[p.credit]
		d.debitsPending -= p.amount
		cr.creditsPending -= p.amount
		if flags&tbFlagPost != 0 {
			d.debitsPosted += actual
			cr.creditsPosted += actual
			p.state = "posted"
		} else {
			p.state = "voided"
		}
		f.transfers[id] = &fakeTBTransfer{debit: p.debit, credit: p.credit, amount: actual}
		return tbStatusCreated
	}
	debit, credit := [16]byte(e[16:32]), [16]byte(e[32:48])
	ledger := binary.LittleEndian.Uint32(e[112:])
	switch {
	case zero(debit[:]):
		return 8
	case zero(credit[:]):
		return 10
	case debit == credit:
		return 12
	case !zero(e[64:80]):
		return 13
	case flags&tbFlagPending == 0 && binary.LittleEndian.Uint32(e[108:]) != 0:
		return 17
	case !fits || amount == 0: // the workloads never send 0 or a 128-bit amount
		return 18
	case ledger == 0:
		return 19
	case binary.LittleEndian.Uint16(e[116:]) == 0:
		return 20
	}
	d, cr := f.accounts[debit], f.accounts[credit]
	switch {
	case d == nil:
		return 21
	case cr == nil:
		return 22
	case d.ledger != cr.ledger:
		return 23
	case ledger != d.ledger:
		return 24
	}
	tr := &fakeTBTransfer{debit: debit, credit: credit, amount: amount, pending: flags&tbFlagPending != 0}
	if tr.pending {
		tr.state = "pending"
		d.debitsPending += amount
		cr.creditsPending += amount
	} else {
		d.debitsPosted += amount
		cr.creditsPosted += amount
	}
	f.transfers[id] = tr
	return tbStatusCreated
}

// check asserts that debits equal credits, nothing is left pending, and
// every named account exists.
func (f *fakeTB) check(t *testing.T, ids []string) {
	t.Helper()
	f.mu.Lock()
	defer f.mu.Unlock()
	var dr, cr uint64
	for id, a := range f.accounts {
		if a.debitsPending != 0 || a.creditsPending != 0 {
			t.Fatalf("account %x still has %d debits and %d credits pending", id, a.debitsPending, a.creditsPending)
		}
		dr += a.debitsPosted
		cr += a.creditsPosted
	}
	if dr != cr {
		t.Fatalf("debits posted %d, credits posted %d", dr, cr)
	}
	for _, name := range ids {
		if f.accounts[tbAccountID(name)] == nil {
			t.Fatalf("account %s was never created", name)
		}
	}
}

const tbTestRelease = 0x0000_1200 // 0.18.0

func newTestTB(t *testing.T, f *fakeTB, sessions int) *tigerbeetleTarget {
	t.Helper()
	tg, err := newTigerbeetleTarget(f.url(), 0, "0.18.0", 1, sessions, 5*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(tg.Close)
	return tg
}

func TestWorkloadsAgainstTigerBeetle(t *testing.T) {
	for _, name := range workloadNames {
		t.Run(name, func(t *testing.T) {
			fake := newFakeTB(t, tbTestRelease)
			tg := newTestTB(t, fake, 8)
			if err := tg.Ready(context.Background()); err != nil {
				t.Fatal(err)
			}
			wl, err := NewWorkload(name, WorkloadConfig{Accounts: 50, Prefix: "lb-x1-", Hot: 2, HotShare: 0.9, VoidShare: 0.3, MaxAmount: 1000})
			if err != nil {
				t.Fatal(err)
			}
			if err := tg.CreateAccounts(context.Background(), wl.Accounts()); err != nil {
				t.Fatal(err)
			}
			cfg := RunConfig{Rate: 400, Duration: 500 * time.Millisecond, Workers: 8, Drain: 10 * time.Second, Seed: 2}
			res, err := Run(context.Background(), cfg, tg, wl)
			if err != nil {
				t.Fatal(err)
			}
			if res.Offered != 200 || res.Completed != 200 || res.Failed != 0 || res.Unsent != 0 {
				t.Fatalf("offered %d completed %d failed %d unsent %d, ops %+v", res.Offered, res.Completed, res.Failed, res.Unsent, res.Ops)
			}
			// One transfer per arrival, two per hold, one lookup per read,
			// each its own request.
			fake.mu.Lock()
			want := map[string]int{"transfers": 200, "hot": 200, "two-phase": 400, "reads": 0}[name]
			got, reqs, lookups := fake.events[tbOpCreateTransfers], fake.ops[tbOpCreateTransfers], fake.events[tbOpLookupAccounts]
			registered := fake.ops[tbOpRegister]
			fake.mu.Unlock()
			if got != want || reqs != want {
				t.Fatalf("%d transfers in %d requests, want %d", got, reqs, want)
			}
			if name == "reads" && lookups != 200 {
				t.Fatalf("%d lookups", lookups)
			}
			if registered > 8 || int(tg.sessions.Load()) != registered {
				t.Fatalf("%d sessions registered with 8 slots (target counted %d)", registered, tg.sessions.Load())
			}
			if name == "two-phase" && (res.Ops[opPost].OK == 0 || res.Ops[opVoid].OK == 0) {
				t.Fatalf("post %d void %d", res.Ops[opPost].OK, res.Ops[opVoid].OK)
			}
			fake.check(t, wl.Accounts())

			// Accounts that exist already count as created.
			if err := tg.CreateAccounts(context.Background(), wl.Accounts()[:3]); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestTigerBeetleTwoPhase(t *testing.T) {
	fake := newFakeTB(t, tbTestRelease)
	tg := newTestTB(t, fake, 1)
	ctx := context.Background()
	if err := tg.CreateAccounts(ctx, []string{"a", "b"}); err != nil {
		t.Fatal(err)
	}
	posted, err := tg.Reserve(ctx, "a", "b", 70)
	if err != nil {
		t.Fatal(err)
	}
	voided, err := tg.Reserve(ctx, "a", "b", 30)
	if err != nil {
		t.Fatal(err)
	}
	a, b := tbAccountID("a"), tbAccountID("b")
	fake.mu.Lock()
	if posted == voided || fake.accounts[a].debitsPending != 100 || fake.accounts[b].creditsPending != 100 {
		t.Fatalf("holds %s %s, a %+v", posted, voided, fake.accounts[a])
	}
	fake.mu.Unlock()
	if err := tg.Post(ctx, posted); err != nil {
		t.Fatal(err)
	}
	if err := tg.Void(ctx, voided); err != nil {
		t.Fatal(err)
	}
	fake.mu.Lock()
	if x, y := fake.accounts[a], fake.accounts[b]; x.debitsPosted != 70 || y.creditsPosted != 70 || x.debitsPending != 0 || y.creditsPending != 0 {
		t.Fatalf("a %+v b %+v", x, y)
	}
	fake.mu.Unlock()
	// A pending transfer is finished once; the result names the reason,
	// and the session stays usable after a refused event.
	err = tg.Post(ctx, posted)
	var te *TBError
	if !errors.As(err, &te) || te.Class() != "tigerbeetle pending_transfer_already_posted" {
		t.Fatalf("post again: %v", err)
	}
	if err := tg.Void(ctx, posted); err == nil || !strings.Contains(err.Error(), "pending_transfer_already_posted") {
		t.Fatalf("void after post: %v", err)
	}
	if err := tg.Post(ctx, hex.EncodeToString(make([]byte, 15))+"07"); err == nil || !strings.Contains(err.Error(), "pending_transfer_not_found") {
		t.Fatalf("post unknown: %v", err)
	}
	if err := tg.Post(ctx, "zz"); err == nil || !strings.Contains(err.Error(), "32 hex digits") {
		t.Fatalf("post bad id: %v", err)
	}
	if err := tg.Transfer(ctx, "a", "nobody", 5); errorClass(err) != "tigerbeetle credit_account_not_found" {
		t.Fatalf("transfer to a missing account: %v (%s)", err, errorClass(err))
	}
	if err := tg.Balance(ctx, "nobody"); errorClass(err) != "tigerbeetle account_not_found" {
		t.Fatalf("balance of a missing account: %v", err)
	}
	if err := tg.Balance(ctx, "a"); err != nil {
		t.Fatal(err)
	}
	if n := tg.sessions.Load(); n != 1 {
		t.Fatalf("%d sessions registered, want 1 kept throughout", n)
	}
}

func TestTigerBeetleEvictionAndRelease(t *testing.T) {
	ctx := context.Background()
	// A replica of another release evicts the client, and says why.
	newer := newFakeTB(t, 0x0000_1300)
	tg := newTestTB(t, newer, 2)
	err := tg.Ready(ctx)
	var te *TBError
	if !errors.As(err, &te) || te.Class() != "tigerbeetle evicted client_release_too_low" {
		t.Fatalf("ready against a newer cluster: %v", err)
	}
	older := newFakeTB(t, 0x0000_1100)
	if err := newTestTB(t, older, 1).CreateAccounts(ctx, []string{"a"}); err == nil || !strings.Contains(err.Error(), "client_release_too_high") {
		t.Fatalf("against an older cluster: %v", err)
	}
	// An eviction mid-run drops the session; the next call registers a
	// new one.
	fake := newFakeTB(t, tbTestRelease)
	tg = newTestTB(t, fake, 1)
	if err := tg.CreateAccounts(ctx, []string{"a", "b"}); err != nil {
		t.Fatal(err)
	}
	fake.mu.Lock()
	fake.evictAll = 7 // session_too_low
	fake.mu.Unlock()
	if err := tg.Transfer(ctx, "a", "b", 1); errorClass(err) != "tigerbeetle evicted session_too_low" {
		t.Fatalf("evicted transfer: %v", err)
	}
	fake.mu.Lock()
	fake.evictAll = 0
	fake.mu.Unlock()
	if err := tg.Transfer(ctx, "a", "b", 1); err != nil {
		t.Fatal(err)
	}
	if n := tg.sessions.Load(); n != 2 {
		t.Fatalf("%d sessions, want a second after the eviction", n)
	}
	if tbEvictionReason(200) != "reason_200" {
		t.Fatal(tbEvictionReason(200))
	}
}

func TestTigerBeetleCorruptReplyDropsSession(t *testing.T) {
	ctx := context.Background()
	fake := newFakeTB(t, tbTestRelease)
	tg := newTestTB(t, fake, 1)
	if err := tg.CreateAccounts(ctx, []string{"a", "b"}); err != nil {
		t.Fatal(err)
	}
	fake.mu.Lock()
	fake.corrupt = true
	fake.mu.Unlock()
	if err := tg.Transfer(ctx, "a", "b", 1); err == nil || !strings.Contains(err.Error(), "body checksum") || errorClass(err) != errTransport {
		t.Fatalf("corrupt reply: %v", err)
	}
	if err := tg.Transfer(ctx, "a", "b", 1); err != nil {
		t.Fatal(err)
	}
	if n := tg.sessions.Load(); n != 2 {
		t.Fatalf("%d sessions, want the damaged one replaced", n)
	}
}

func TestTigerBeetleCancelAndTimeout(t *testing.T) {
	// A replica that accepts and never answers.
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			go io.Copy(io.Discard, c)
		}
	}()
	tg, err := newTigerbeetleTarget("tcp://"+ln.Addr().String(), 0, "0.18.0", 1, 1, 100*time.Millisecond)
	if err != nil {
		t.Fatal(err)
	}
	start := time.Now()
	if err := tg.Ready(context.Background()); err == nil || errorClass(err) != errTransport {
		t.Fatalf("silent replica: %v", err)
	}
	if d := time.Since(start); d > 2*time.Second {
		t.Fatalf("timeout of 100ms took %s", d)
	}
	tg.timeout = time.Minute
	ctx, cancel := context.WithCancel(context.Background())
	go func() { time.Sleep(50 * time.Millisecond); cancel() }()
	if err := tg.Balance(ctx, "a"); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancelled: %v", err)
	}
	// Every slot is back in the pool.
	if len(tg.pool) != 1 {
		t.Fatalf("%d of 1 slots free", len(tg.pool))
	}
	// A cancelled context waiting for a slot gives up.
	<-tg.pool
	ctx, cancel = context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	if err := tg.Transfer(ctx, "a", "b", 1); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("waiting for a slot: %v", err)
	}
	// Nothing listening.
	ln2, _ := net.Listen("tcp", "127.0.0.1:0")
	addr := ln2.Addr().String()
	ln2.Close()
	tg2, _ := newTigerbeetleTarget("tcp://"+addr, 0, "0.18.0", 1, 1, time.Second)
	if err := tg2.Ready(context.Background()); err == nil || errorClass(err) != errTransport {
		t.Fatalf("refused: %v", err)
	}
}

// TestTigerBeetleRejectsBadReplies feeds the session replies that a
// replica would never send, and checks each is refused.
func TestTigerBeetleRejectsBadReplies(t *testing.T) {
	cluster := [16]byte{}
	reply := func(mut func(h []byte), body []byte) []byte {
		r := make([]byte, tbHeaderSize+len(body))
		copy(r[80:96], cluster[:])
		binary.LittleEndian.PutUint32(r[96:], uint32(len(r)))
		binary.LittleEndian.PutUint32(r[108:], tbTestRelease)
		r[114] = tbCmdReply
		binary.LittleEndian.PutUint64(r[208:], 5)
		binary.LittleEndian.PutUint64(r[216:], 5)
		binary.LittleEndian.PutUint64(r[224:], 1)
		r[236] = tbOpLookupAccounts
		copy(r[tbHeaderSize:], body)
		mut(r)
		return r
	}
	empty := tbEncodeBatch(nil, tbEventSize)
	cases := []struct {
		name string
		mut  func(h []byte)
		body []byte
		want string
	}{
		{"wrong request checksum", func(h []byte) { h[128] ^= 1 }, empty, "another request"},
		{"wrong operation", func(h []byte) { h[236] = tbOpCreateAccounts }, empty, "operation"},
		{"op and commit differ", func(h []byte) { h[208] = 4 }, empty, "op and commit"},
		{"other cluster", func(h []byte) { h[80] = 9 }, empty, "another cluster"},
		{"later request", func(h []byte) { h[232] = 9 }, empty, "reply to request 9"},
		{"protocol", func(h []byte) { h[112] = 1 }, empty, "protocol"},
		{"reserved frame", func(h []byte) { h[120] = 1 }, empty, "reserved"},
		{"size", func(h []byte) { binary.LittleEndian.PutUint32(h[96:], 10) }, empty, "message size"},
		{"two batches", func(h []byte) {}, append(make([]byte, 126), 2, 0), "2 batches"},
		{"bad padding", func(h []byte) {}, append(make([]byte, 124), 0, 0, 1, 0), "padding"},
		{"count disagrees", func(h []byte) {}, func() []byte { b := tbEncodeBatch(nil, tbEventSize); b[124] = 3; return b }(), "counts 3"},
		{"ragged", func(h []byte) {}, make([]byte, 100), "not a batch"},
		{"wrong account", func(h []byte) {}, tbEncodeBatch(make([]byte, tbEventSize), tbEventSize), "not the account"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			client, server := net.Pipe()
			defer client.Close()
			defer server.Close()
			tg, _ := newTigerbeetleTarget("tcp://127.0.0.1:1", 0, "0.18.0", 1, 1, 2*time.Second)
			<-tg.pool
			s := &tbSession{t: tg, conn: client, r: bufio.NewReader(client), request: 1, session: 5, batchLimit: 1 << 16}
			s.client[0] = 1
			tg.pool <- s
			go func() {
				var h [tbHeaderSize]byte
				if _, err := io.ReadFull(server, h[:]); err != nil {
					return
				}
				body := make([]byte, binary.LittleEndian.Uint32(h[96:])-tbHeaderSize)
				io.ReadFull(server, body)
				r := reply(func(r []byte) {
					copy(r[128:144], h[0:16])
					copy(r[192:208], h[160:176])
					binary.LittleEndian.PutUint32(r[232:], 1)
					tc.mut(r)
				}, tc.body)
				sealTB(r)
				server.Write(r)
			}()
			err := tg.Balance(context.Background(), "a")
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("got %v, want %q", err, tc.want)
			}
		})
	}
}

func TestTigerBeetleBatchEncoding(t *testing.T) {
	// One 128-byte event: a 128-byte trailer ending in count 1, batches 1.
	b := tbEncodeBatch(make([]byte, 128), 128)
	if len(b) != 256 || !bytes.Equal(b[252:], []byte{1, 0, 1, 0}) || b[128] != 0xff || b[251] != 0xff {
		t.Fatalf("trailer % x", b[240:])
	}
	// One 16-byte ID: a 16-byte trailer.
	b = tbEncodeBatch(make([]byte, 16), 16)
	if len(b) != 32 || !bytes.Equal(b[16:], []byte{0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 1, 0, 1, 0}) {
		t.Fatalf("trailer % x", b[16:])
	}
	// Three results of 16 bytes decode back.
	res, err := tbDecodeBatch(tbEncodeBatch(bytes.Repeat([]byte{7}, 48), 16), 16)
	if err != nil || len(res) != 48 || res[47] != 7 {
		t.Fatalf("%d bytes, %v", len(res), err)
	}
	// An empty batch is only the trailer.
	if res, err := tbDecodeBatch(tbEncodeBatch(nil, 128), 128); err != nil || len(res) != 0 {
		t.Fatalf("empty: %d, %v", len(res), err)
	}
}

func TestTigerBeetleIDsAndValidation(t *testing.T) {
	if r, err := parseTBRelease("0.18.0"); err != nil || r != 0x1200 {
		t.Fatalf("%#x %v", r, err)
	}
	if r, _ := parseTBRelease("1.2.3"); r != 0x0001_0203 {
		t.Fatalf("%#x", r)
	}
	for _, bad := range []string{"", "0.18", "0.0.0", "0.256.0", "x.1.2", "65536.0.0"} {
		if _, err := parseTBRelease(bad); err == nil {
			t.Fatalf("release %q accepted", bad)
		}
	}
	for _, bad := range []string{"http://x:1", "tcp://x", "tcp://:3000", "tcp://x:1/path", "::"} {
		if _, err := tbAddress(bad); err == nil {
			t.Fatalf("url %q accepted", bad)
		}
	}
	if _, err := newTigerbeetleTarget("tcp://x:1", 0, "0.18.0", 0, 1, time.Second); err == nil {
		t.Fatal("ledger 0 accepted")
	}
	if _, err := newTigerbeetleTarget("tcp://x:1", 0, "0.18.0", 1, 0, time.Second); err == nil {
		t.Fatal("no sessions accepted")
	}
	if _, err := newTigerbeetleTarget("tcp://x:1", 0, "bad", 1, 1, time.Second); err == nil {
		t.Fatal("bad release accepted")
	}
	// Account IDs are stable, distinct and never 0.
	seen := map[[16]byte]bool{}
	for i := range 10000 {
		id := tbAccountID(fmt.Sprintf("lb-x-%d", i))
		if seen[id] || zero(id[:]) {
			t.Fatalf("id %x for %d", id, i)
		}
		seen[id] = true
	}
	if tbAccountID("a") != tbAccountID("a") {
		t.Fatal("unstable")
	}
	// Transfer IDs rise.
	tg, _ := newTigerbeetleTarget("tcp://x:1", 0, "0.18.0", 1, 1, time.Second)
	a, b := tg.nextID(), tg.nextID()
	if binary.LittleEndian.Uint64(a[8:]) != binary.LittleEndian.Uint64(b[8:]) || binary.LittleEndian.Uint64(b[:8]) != binary.LittleEndian.Uint64(a[:8])+1 {
		t.Fatalf("ids %x %x", a, b)
	}
}

func TestTigerBeetleCreateAccountsInBatches(t *testing.T) {
	fake := newFakeTB(t, tbTestRelease)
	// A batch limit of 4 accounts: each request carries at most 3 events
	// and the trailer.
	fake.mu.Lock()
	fake.batchLimit = 4 * tbEventSize
	fake.mu.Unlock()
	tg := newTestTB(t, fake, 3)
	ids := make([]string, 10)
	for i := range ids {
		ids[i] = fmt.Sprintf("acct-%d", i)
	}
	if err := tg.CreateAccounts(context.Background(), ids); err != nil {
		t.Fatal(err)
	}
	fake.mu.Lock()
	reqs, events := fake.ops[tbOpCreateAccounts], fake.events[tbOpCreateAccounts]
	fake.mu.Unlock()
	if reqs != 4 || events != 10 {
		t.Fatalf("%d accounts in %d requests, want 10 in 4", events, reqs)
	}
	fake.check(t, ids)
	// A refused account fails setup with its reason.
	fake2 := newFakeTB(t, tbTestRelease)
	tg2 := newTestTB(t, fake2, 1)
	tg2.ledger = 0
	if err := tg2.CreateAccounts(context.Background(), []string{"x"}); err == nil || !strings.Contains(err.Error(), "ledger_must_not_be_zero") {
		t.Fatalf("ledger 0: %v", err)
	}
	// A register reply with an impossible batch limit is refused.
	fake3 := newFakeTB(t, tbTestRelease)
	fake3.mu.Lock()
	fake3.batchLimit = 10
	fake3.mu.Unlock()
	if err := newTestTB(t, fake3, 1).Ready(context.Background()); err == nil || !strings.Contains(err.Error(), "batch size limit") {
		t.Fatalf("batch limit 10: %v", err)
	}
}

func TestCommandAgainstTigerBeetle(t *testing.T) {
	fake := newFakeTB(t, tbTestRelease)
	t.Setenv("LEDGERD_API_KEY", "")
	var stdout, stderr bytes.Buffer
	args := []string{"-target", "tigerbeetle", "-url", fake.url(), "-workload", "two-phase", "-rate", "200",
		"-duration", "200ms", "-warmup", "0s", "-workers", "4", "-accounts", "10"}
	if code := run(context.Background(), args, &stdout, &stderr); code != 0 {
		t.Fatalf("exit %d\nstdout: %s\nstderr: %s", code, &stdout, &stderr)
	}
	fake.mu.Lock()
	n := fake.events[tbOpCreateTransfers]
	fake.mu.Unlock()
	if !strings.Contains(stdout.String(), "tigerbeetle two-phase, open loop at 200/s") || n != 80 {
		t.Fatalf("%d transfers, summary:\n%s", n, &stdout)
	}
	fake.check(t, nil)
	// Flags.
	for _, tc := range []struct {
		args []string
		want string
	}{
		{[]string{"-target", "tigerbeetle", "-url", "http://x:1"}, "tcp://host:port"},
		{[]string{"-target", "tigerbeetle", "-tb-release", "1"}, "-tb-release"},
		{[]string{"-target", "tigerbeetle", "-tb-ledger", "0"}, "-tb-ledger"},
		{[]string{"-target", "nope"}, "ledgerd, formance or tigerbeetle"},
	} {
		o, err := parseFlags(tc.args, io.Discard)
		if err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Fatalf("%v: %v %+v", tc.args, err, o)
		}
	}
	o, err := parseFlags([]string{"-target", "tigerbeetle"}, io.Discard)
	if err != nil || o.url != "tcp://127.0.0.1:3000" {
		t.Fatalf("default url %q, %v", o.url, err)
	}
	if u, err := withPort("tcp://127.0.0.1:3000", 4567); err != nil || u != "tcp://127.0.0.1:4567" {
		t.Fatalf("withPort %q %v", u, err)
	}
}

// A replica serves a limited number of client connections and closes the
// rest unanswered. More sessions than that fail at register with an error
// that says so; the command caps its sessions at -tb-sessions, so more
// workers than a replica takes share them and nothing fails.
func TestTigerBeetleConnectionLimit(t *testing.T) {
	fake := newFakeTB(t, tbTestRelease)
	fake.mu.Lock()
	fake.connsMax = 2
	fake.mu.Unlock()
	tg := newTestTB(t, fake, 3)
	var held []*tbSession
	for range 2 {
		s, err := tg.get(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		held = append(held, s)
	}
	_, err := tg.get(context.Background())
	for _, s := range held {
		tg.put(s, nil)
	}
	if err == nil || !strings.Contains(err.Error(), "-tb-sessions") || errorClass(err) != errTransport {
		t.Fatalf("third session: %v", err)
	}
	fake.mu.Lock()
	refused := fake.refused
	fake.mu.Unlock()
	if refused != 1 || tg.sessions.Load() != 2 {
		t.Fatalf("refused %d, registered %d", refused, tg.sessions.Load())
	}

	// 64 workers against a replica taking 32 connections: the default
	// -tb-sessions keeps every arrival working.
	fake2 := newFakeTB(t, tbTestRelease)
	t.Setenv("LEDGERD_API_KEY", "")
	var stdout, stderr bytes.Buffer
	args := []string{"-target", "tigerbeetle", "-url", fake2.url(), "-workload", "reads", "-rate", "0",
		"-duration", "300ms", "-warmup", "0s", "-workers", "64", "-accounts", "10"}
	if code := run(context.Background(), args, &stdout, &stderr); code != 0 {
		t.Fatalf("exit %d\nstdout: %s\nstderr: %s", code, &stdout, &stderr)
	}
	fake2.mu.Lock()
	refused, registered := fake2.refused, fake2.ops[tbOpRegister]
	fake2.mu.Unlock()
	if refused != 0 || registered == 0 || registered > tbConnectionsMax {
		t.Fatalf("refused %d, registered %d", refused, registered)
	}
	if _, err := parseFlags([]string{"-target", "tigerbeetle", "-tb-sessions", "0"}, io.Discard); err == nil || !strings.Contains(err.Error(), "-tb-sessions") {
		t.Fatalf("-tb-sessions 0: %v", err)
	}
}
