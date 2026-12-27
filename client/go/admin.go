package ledgerd

import (
	"context"
	"io"
	"net/http"
	"strconv"
)

// The replication endpoints take the follower's epoch in the Ledger-Epoch
// header (WithEpoch); a leader at an older epoch refuses it.

// WithEpoch sends epoch as the Ledger-Epoch header.
func WithEpoch(epoch uint64) CallOption {
	return WithHeader("Ledger-Epoch", strconv.FormatUint(epoch, 10))
}

// Segments lists the leader's log segments.
func (c *Client) Segments(ctx context.Context, opts ...CallOption) (*SegmentList, error) {
	return call[SegmentList](ctx, c, c.get("/v1/replication/segments", nil, opts))
}

// SegmentData is a log segment's bytes from Offset, as they are on the
// leader's disk. Close it when done.
type SegmentData struct {
	io.ReadCloser
	First, Records, Offset, End uint64
	Sealed                      bool
	CRC32C                      string
}

// Segment reads the segment whose first record is first, from byte offset.
func (c *Client) Segment(ctx context.Context, first, offset uint64, opts ...CallOption) (*SegmentData, error) {
	q := query{}
	q.uint("offset", offset)
	r := c.get("/v1/replication/segments/"+strconv.FormatUint(first, 10), q.values(), opts)
	r.accept, r.stream = "application/octet-stream", true
	res, cancel, err := c.send(ctx, r)
	if err != nil {
		return nil, err
	}
	h := res.Header
	return &SegmentData{ReadCloser: &cancelBody{res.Body, cancel},
		First: headerUint(h, "Ledgerd-Segment-First"), Records: headerUint(h, "Ledgerd-Segment-Records"),
		Offset: headerUint(h, "Ledgerd-Segment-Offset"), End: headerUint(h, "Ledgerd-Segment-End"),
		Sealed: h.Get("Ledgerd-Segment-Sealed") == "true", CRC32C: h.Get("Ledgerd-Segment-Crc32c")}, nil
}

// SnapshotData is the leader's newest state snapshot. Close it when done.
type SnapshotData struct {
	io.ReadCloser
	Number, Record, Segment uint64
	CRC32C                  string
}

// Snapshot reads the newest state snapshot, which seeds a follower whose
// log is behind the oldest segment.
func (c *Client) Snapshot(ctx context.Context, opts ...CallOption) (*SnapshotData, error) {
	r := c.get("/v1/replication/snapshot", nil, opts)
	r.accept, r.stream = "application/octet-stream", true
	res, cancel, err := c.send(ctx, r)
	if err != nil {
		return nil, err
	}
	h := res.Header
	return &SnapshotData{ReadCloser: &cancelBody{res.Body, cancel},
		Number: headerUint(h, "Ledgerd-Snapshot"), Record: headerUint(h, "Ledgerd-Snapshot-Record"),
		Segment: headerUint(h, "Ledgerd-Snapshot-Segment"), CRC32C: h.Get("Ledgerd-Snapshot-Crc32c")}, nil
}

type fenceRequest struct {
	Epoch uint64 `json:"epoch"`
}

// Fence tells a leader that a follower was promoted at epoch: it refuses
// every write from then on. Fencing again at the same epoch changes
// nothing, so the call is retried like a keyed write.
func (c *Client) Fence(ctx context.Context, epoch uint64, opts ...CallOption) (*Fence, error) {
	r, err := c.write(http.MethodPost, "/v1/replication/fence", fenceRequest{epoch}, false, opts)
	if err != nil {
		return nil, err
	}
	r.safe = true
	return call[Fence](ctx, c, r)
}

// Promote makes a follower the leader at the next epoch. It is not
// retried once it may have reached the server: a second promotion would
// move the epoch again.
func (c *Client) Promote(ctx context.Context, opts ...CallOption) (*Promotion, error) {
	return callWrite[Promotion](ctx, c, http.MethodPost, "/v1/admin/promote", struct{}{}, false, opts)
}

type backupRequest struct {
	Name string `json:"name,omitempty"`
}

// Backup copies the newest snapshot and the log after it to the backup
// target under name (a timestamp when empty).
func (c *Client) Backup(ctx context.Context, name string, opts ...CallOption) (*Backup, error) {
	return callWrite[Backup](ctx, c, http.MethodPost, "/v1/admin/backup", backupRequest{name}, false, opts)
}

// Invariants recomputes every balance from the journal and checks it, and
// every transfer, against what the ledger holds.
func (c *Client) Invariants(ctx context.Context, opts ...CallOption) (*Invariants, error) {
	return call[Invariants](ctx, c, c.get("/v1/admin/invariants", nil, opts))
}

// ReloadKeys reloads the server's API key file.
func (c *Client) ReloadKeys(ctx context.Context, opts ...CallOption) (*KeyReload, error) {
	return callWrite[KeyReload](ctx, c, http.MethodPost, "/v1/admin/keys/reload", nil, false, opts)
}

func headerUint(h http.Header, k string) uint64 {
	v, _ := strconv.ParseUint(h.Get(k), 10, 64)
	return v
}
