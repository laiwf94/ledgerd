package api

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"reflect"
	"strconv"
	"testing"

	"github.com/laiwf94/ledgerd/internal/ledger"
	"github.com/laiwf94/ledgerd/internal/wal"
)

// follower copies a leader's log over HTTP the way a follower does.
type follower struct {
	f     *fixture
	segs  map[uint64][]byte
	crcs  map[uint64]uint32
	order []uint64
}

// pull asks for segment first from where the copy stopped, keeps at most
// limit bytes of the body (all of it when negative, as when a connection
// drops part way), and checks the copy against the leader's CRC once it
// holds the whole segment. It returns the response headers.
func (fl *follower) pull(first uint64, limit int) http.Header {
	t := fl.f.t
	t.Helper()
	have := fl.segs[first]
	r := fl.f.call("GET", fmt.Sprintf("/v1/replication/segments/%d?offset=%d", first, len(have)), "")
	if r.status != 200 {
		t.Fatalf("segment %d at %d: %d %s", first, len(have), r.status, r.body)
	}
	h := r.header
	end, _ := strconv.ParseInt(h.Get(segEndHeader), 10, 64)
	if got := h.Get(segOffsetHeader); got != strconv.Itoa(len(have)) || int64(len(have)+len(r.body)) != end ||
		h.Get(segFirstHeader) != strconv.FormatUint(first, 10) || h.Get("Content-Type") != "application/octet-stream" {
		t.Fatalf("segment %d: headers %v with %d body bytes", first, h, len(r.body))
	}
	body := r.body
	if limit >= 0 && limit < len(body) {
		body = body[:limit]
	}
	if _, ok := fl.segs[first]; !ok {
		fl.order = append(fl.order, first)
	}
	fl.segs[first] = append(have, body...)
	fl.crcs[first] = wal.CRC32C(fl.crcs[first], body)
	if int64(len(fl.segs[first])) == end {
		if want := h.Get(segCRCHeader); crcText(fl.crcs[first]) != want {
			t.Fatalf("segment %d: copy has crc %s, leader says %s", first, crcText(fl.crcs[first]), want)
		}
	}
	return h
}

// catchUp copies every segment from first to the end of the log.
func (fl *follower) catchUp(first uint64) {
	for {
		h := fl.pull(first, -1)
		if h.Get(segSealedHeader) != "true" {
			return
		}
		n, _ := strconv.ParseUint(h.Get(segRecordsHeader), 10, 64)
		first += n
	}
}

func (fl *follower) write(dir string) {
	t := fl.f.t
	t.Helper()
	walDir := filepath.Join(dir, "wal")
	if err := os.MkdirAll(walDir, 0o700); err != nil {
		t.Fatal(err)
	}
	for first, b := range fl.segs {
		if err := os.WriteFile(filepath.Join(walDir, fmt.Sprintf("%020d.seg", first)), b, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.WriteFile(filepath.Join(walDir, "MANIFEST"), wal.EncodeManifest(fl.order), 0o600); err != nil {
		t.Fatal(err)
	}
}

func (f *fixture) transferN(n int) {
	for i := 0; i < n; i++ {
		f.must(201, "POST", "/v1/transfers", fmt.Sprintf(
			`{"currency":"USD","postings":[{"account":"cash","direction":"debit","amount":%d},{"account":"wallet","direction":"credit","amount":%d}]}`, i+1, i+1))
	}
}

func TestReplicationCopiesTheLog(t *testing.T) {
	f := newFixture(t, func(o *ledger.Options, _ *Config) { o.SegmentBytes = 2048; o.SnapshotEvery = -1 })
	f.must(201, "POST", "/v1/accounts", `{"id":"cash","currency":"USD","normal_balance":"debit"}`)
	f.must(201, "POST", "/v1/accounts", `{"id":"wallet","currency":"USD","normal_balance":"credit"}`)
	f.transferN(30)

	var list replicationJSON
	if err := json.Unmarshal(f.must200("/v1/replication/segments"), &list); err != nil {
		t.Fatal(err)
	}
	if list.FirstIndex != 1 || len(list.Segments) < 4 || list.Segments[len(list.Segments)-1].Sealed || !list.Segments[0].Sealed {
		t.Fatalf("listing: %+v", list)
	}

	// Copy in small pieces, resuming at each offset, while the leader
	// keeps writing; then catch up and stop the leader's writes.
	fl := &follower{f: f, segs: map[uint64][]byte{}, crcs: map[uint64]uint32{}}
	first := uint64(1)
	for round := 0; round < 60; round++ {
		if round%3 == 0 {
			f.transferN(1)
		}
		h := fl.pull(first, 97)
		end, _ := strconv.ParseInt(h.Get(segEndHeader), 10, 64)
		if h.Get(segSealedHeader) == "true" && int64(len(fl.segs[first])) == end {
			n, _ := strconv.ParseUint(h.Get(segRecordsHeader), 10, 64)
			first += n
		}
	}
	fl.catchUp(first)

	// An offset at the end gives an empty body with the same checksum.
	last := fl.order[len(fl.order)-1]
	r := f.call("GET", fmt.Sprintf("/v1/replication/segments/%d?offset=%d", last, len(fl.segs[last])), "")
	if r.status != 200 || len(r.body) != 0 || r.header.Get(segCRCHeader) != crcText(fl.crcs[last]) {
		t.Fatalf("at the end: %d %q %v", r.status, r.body, r.header)
	}

	// The copy opens as a ledger in the same state.
	if err := json.Unmarshal(f.must200("/v1/replication/segments"), &list); err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	fl.write(dir)
	c, err := ledger.Open(ledger.Options{Dir: dir, SweepInterval: -1, SnapshotEvery: -1, SegmentBytes: 2048})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	st, err := c.LogStatus()
	if err != nil {
		t.Fatal(err)
	}
	if st.Next != list.NextIndex || st.Head.String() != list.Head {
		t.Fatalf("copy ends at %d with head %s, leader at %d with %s", st.Next, st.Head, list.NextIndex, list.Head)
	}
	for _, id := range []string{"cash", "wallet"} {
		want, _ := f.l.Account(id, 0)
		got, err := c.Account(id, 0)
		if err != nil || !reflect.DeepEqual(got, want) {
			t.Fatalf("account %s: copy %+v (%v), leader %+v", id, got, err, want)
		}
	}
	if v := c.CheckInvariants(); len(v) != 0 {
		t.Fatalf("copy breaks invariants: %v", v)
	}
	if f.api.mShipBytes.Value() == 0 || f.api.mShipReads.Value() == 0 {
		t.Fatal("shipping metrics did not move")
	}
}

func (f *fixture) must200(path string) []byte {
	f.t.Helper()
	r := f.call("GET", path, "")
	if r.status != 200 {
		f.t.Fatalf("GET %s: %d %s", path, r.status, r.body)
	}
	return r.body
}

func TestReplicationErrors(t *testing.T) {
	f := newFixture(t, func(o *ledger.Options, _ *Config) { o.SegmentBytes = 1024; o.SnapshotEvery = 8 })
	f.must(201, "POST", "/v1/accounts", `{"id":"cash","currency":"USD","normal_balance":"debit"}`)
	f.must(201, "POST", "/v1/accounts", `{"id":"wallet","currency":"USD","normal_balance":"credit"}`)
	f.transferN(60)
	st, err := f.l.LogStatus()
	if err != nil {
		t.Fatal(err)
	}
	if st.Segments[0].First == 1 {
		t.Fatal("no segment was dropped; the test needs one")
	}
	oldest, active := st.Segments[0], st.Segments[len(st.Segments)-1]
	for _, c := range []struct {
		path   string
		status int
		code   string
	}{
		{"/v1/replication/segments/1", 410, "segment_dropped"},
		{fmt.Sprintf("/v1/replication/segments/%d", oldest.First+1), 404, "not_found"},
		{fmt.Sprintf("/v1/replication/segments/%d?offset=%d", oldest.First, oldest.Bytes+1), 416, "out_of_range"},
		{fmt.Sprintf("/v1/replication/segments/%d?offset=%d", active.First, active.Bytes+1), 416, "out_of_range"},
		{"/v1/replication/segments/0", 400, "invalid_argument"},
		{"/v1/replication/segments/x", 400, "invalid_argument"},
		{"/v1/replication/segments/-1", 400, "invalid_argument"},
		{"/v1/replication/segments/1?offset=-1", 400, "invalid_argument"},
		{"/v1/replication/segments/1?offset=x", 400, "invalid_argument"},
		{"/v1/replication/segments/1?offset=1&offset=2", 400, "invalid_argument"},
		{"/v1/replication/segments/1?from=1", 400, "invalid_argument"},
		{"/v1/replication/segments?offset=1", 400, "invalid_argument"},
	} {
		if r := f.call("GET", c.path, ""); r.status != c.status || r.code() != c.code {
			t.Errorf("%s: %d %s, want %d %s", c.path, r.status, r.body, c.status, c.code)
		}
	}
	// The oldest kept segment is served whole and checks out.
	r := f.call("GET", fmt.Sprintf("/v1/replication/segments/%d", oldest.First), "")
	if r.status != 200 || int64(len(r.body)) != oldest.Bytes || crcText(wal.CRC32C(0, r.body)) != r.header.Get(segCRCHeader) ||
		!bytes.HasPrefix(r.body[bytes.LastIndexByte(r.body[:len(r.body)-1], '\n')+1:], []byte("#seal ")) {
		t.Fatalf("oldest segment: %d, %d bytes, headers %v", r.status, len(r.body), r.header)
	}
	// A HEAD request gets the headers alone.
	req, _ := http.NewRequest("HEAD", f.srv.URL+fmt.Sprintf("/v1/replication/segments/%d", active.First), nil)
	req.Header.Set("Authorization", "Bearer "+apiKey)
	hr, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	b, _ := io.ReadAll(hr.Body)
	hr.Body.Close()
	if hr.StatusCode != 200 || len(b) != 0 || hr.Header.Get(segEndHeader) == "" {
		t.Fatalf("HEAD: %d, %d bytes, %v", hr.StatusCode, len(b), hr.Header)
	}
}

// The newest snapshot is served whole, with the record and segment a
// follower seeded from it starts its log at.
func TestReplicationShipsTheNewestSnapshot(t *testing.T) {
	f := newFixture(t, func(o *ledger.Options, _ *Config) { o.SegmentBytes = 1024; o.SnapshotEvery = 8 })
	if r := f.call("GET", "/v1/replication/snapshot", ""); r.status != 404 || r.code() != "not_found" {
		t.Fatalf("before any snapshot: %d %s", r.status, r.body)
	}
	f.must(201, "POST", "/v1/accounts", `{"id":"cash","currency":"USD","normal_balance":"debit"}`)
	f.must(201, "POST", "/v1/accounts", `{"id":"wallet","currency":"USD","normal_balance":"credit"}`)
	f.transferN(60)
	info, body, err := f.l.OpenSnapshot()
	if err != nil {
		t.Fatal(err)
	}
	want, _ := io.ReadAll(body)
	body.Close()
	r := f.call("GET", "/v1/replication/snapshot", "")
	h := r.header
	if r.status != 200 || !bytes.Equal(r.body, want) || h.Get("Content-Type") != "application/octet-stream" ||
		h.Get(snapHeader) != strconv.FormatUint(info.Number, 10) ||
		h.Get(snapRecordHeader) != strconv.FormatUint(info.Record, 10) ||
		h.Get(snapSegmentHeader) != strconv.FormatUint(info.Segment, 10) ||
		h.Get(snapCRCHeader) != crcText(wal.CRC32C(0, r.body)) {
		t.Fatalf("snapshot: %d, %d bytes (want %d), headers %v", r.status, len(r.body), len(want), h)
	}
	// The segment named holds the record, and the leader still ships it.
	seg := f.call("GET", fmt.Sprintf("/v1/replication/segments/%d", info.Segment), "")
	if seg.status != 200 || info.Record < info.Segment || info.Record >= info.Segment+mustUint(t, seg.header.Get(segRecordsHeader)) {
		t.Fatalf("segment %d for record %d: %d %v", info.Segment, info.Record, seg.status, seg.header)
	}
	if r := f.call("GET", "/v1/replication/snapshot?x=1", ""); r.status != 400 || r.code() != "invalid_argument" {
		t.Fatalf("with a query: %d %s", r.status, r.body)
	}
	for i := 0; i < MaxConcurrentShipments; i++ {
		f.api.shipments <- struct{}{}
	}
	r = f.call("GET", "/v1/replication/snapshot", "")
	for i := 0; i < MaxConcurrentShipments; i++ {
		<-f.api.shipments
	}
	if r.status != 429 || r.header.Get("Retry-After") != "1" {
		t.Fatalf("with every slot taken: %d %s", r.status, r.body)
	}
	if m := f.call("GET", "/metrics", ""); !bytes.Contains(m.body, []byte("\nledgerd_replication_snapshot_reads_total 1\n")) {
		t.Fatalf("metrics do not count the one snapshot read:\n%s", m.body)
	}
}

func mustUint(t *testing.T, s string) uint64 {
	t.Helper()
	n, err := strconv.ParseUint(s, 10, 64)
	if err != nil {
		t.Fatal(err)
	}
	return n
}

func TestReplicationWithoutALog(t *testing.T) {
	f := newFixture(t, func(o *ledger.Options, _ *Config) { o.Dir = "" })
	for _, p := range []string{"/v1/replication/segments", "/v1/replication/segments/1", "/v1/replication/snapshot"} {
		if r := f.call("GET", p, ""); r.status != 404 || r.code() != "not_found" {
			t.Errorf("%s in memory: %d %s", p, r.status, r.body)
		}
	}
}

func TestReplicationLimitsConcurrentReads(t *testing.T) {
	f := newFixture(t, nil)
	for i := 0; i < MaxConcurrentShipments; i++ {
		f.api.shipments <- struct{}{}
	}
	r := f.call("GET", "/v1/replication/segments/1", "")
	if r.status != 429 || r.header.Get("Retry-After") != "1" {
		t.Fatalf("with every slot taken: %d %s", r.status, r.body)
	}
	for i := 0; i < MaxConcurrentShipments; i++ {
		<-f.api.shipments
	}
	if r := f.call("GET", "/v1/replication/segments/1", ""); r.status != 200 {
		t.Fatalf("with the slots free: %d %s", r.status, r.body)
	}
}

// A server over a follower answers reads as the leader does, refuses
// writes with 421 read_only, says it is a follower, and ships its own copy
// of the log.
func TestFollowerServesReadsAndRefusesWrites(t *testing.T) {
	leader := newFixture(t, func(o *ledger.Options, _ *Config) { o.SegmentBytes = 2048 })
	leader.must(201, "POST", "/v1/accounts", `{"id":"cash","currency":"USD","normal_balance":"debit"}`)
	leader.must(201, "POST", "/v1/accounts", `{"id":"wallet","currency":"USD","normal_balance":"credit"}`)
	leader.transferN(25)
	fdir := t.TempDir()
	f := newFixture(t, func(o *ledger.Options, _ *Config) { o.Dir, o.Follower = fdir, true })
	for {
		tail, _ := f.l.LogTail()
		info, r, err := leader.l.ReadLogSegment(tail.First, tail.Bytes)
		if err != nil {
			t.Fatal(err)
		}
		body, _ := io.ReadAll(r)
		r.Close()
		if len(body) == 0 && !info.Sealed {
			break
		}
		if _, err := f.l.ApplyShipped(tail.First, tail.Bytes, body); err != nil {
			t.Fatal(err)
		}
	}

	for _, path := range []string{"/v1/accounts/wallet", "/v1/accounts?limit=10", "/v1/transfers?limit=100",
		"/v1/entries?limit=100", "/v1/accounts/wallet/statement", "/v1/replication/segments"} {
		want, got := leader.must200(path), f.must200(path)
		if !bytes.Equal(want, got) {
			t.Fatalf("GET %s:\nleader   %s\nfollower %s", path, want, got)
		}
	}
	if inv := f.must(200, "GET", "/v1/admin/invariants", ""); inv["ok"] != true || inv["checked_through_seq"].(float64) != 25 {
		t.Fatalf("follower invariants: %v", inv)
	}
	if ready := f.must(200, "GET", "/readyz", ""); ready["role"] != "follower" || ready["head"].(float64) != 25 {
		t.Fatalf("follower readyz: %v", ready)
	}
	if ready := leader.must(200, "GET", "/readyz", ""); ready["role"] != "leader" {
		t.Fatalf("leader readyz: %v", ready)
	}
	for _, w := range []struct{ path, body string }{
		{"/v1/accounts", `{"id":"x","currency":"USD","normal_balance":"debit"}`},
		{"/v1/transfers", `{"currency":"USD","postings":[{"account":"cash","direction":"debit","amount":1},{"account":"wallet","direction":"credit","amount":1}]}`},
		{"/v1/accounts/wallet/freeze", `{}`},
	} {
		r := f.call("POST", w.path, w.body, "Idempotency-Key", "k-"+w.path)
		if r.status != http.StatusMisdirectedRequest || r.code() != "read_only" {
			t.Fatalf("POST %s on a follower: %d %s", w.path, r.status, r.body)
		}
	}
	if f.l.Head() != 25 {
		t.Fatalf("follower head %d after refused writes", f.l.Head())
	}

	// A follower that stopped on an error says so.
	tail, _ := f.l.LogTail()
	bogus := wal.EncodeChained(nil, tail.Head, []byte(`{"t":"nonsense"}`))
	if _, err := f.l.ApplyShipped(tail.First, tail.Bytes, bogus); err == nil {
		t.Fatal("a bogus record applied")
	}
	if r := f.call("GET", "/readyz", ""); r.status != 503 || !bytes.Contains(r.body, []byte("follower stopped")) {
		t.Fatalf("readyz of a stopped follower: %d %s", r.status, r.body)
	}
}
