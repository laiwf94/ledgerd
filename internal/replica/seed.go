package replica

// Seeding. A leader drops the segments its oldest kept snapshot makes
// redundant, so a follower whose copy would continue in one of those can
// no longer copy the log. Before its ledger opens, Seed compares where the
// follower's copy continues with the oldest segment the leader keeps, and
// when the leader no longer has it, fetches
//
//	GET <leader>/v1/replication/snapshot
//
// the leader's newest snapshot, with the index of its log record and the
// segment holding that record, stages it in the follower's data directory,
// copies the log from that segment on until it holds the snapshot's record,
// and installs the copy in place of the follower's own (ledger.Seed): only
// once a trial recovery of the staged copy passes every check is the old
// copy replaced. The snapshot's length and CRC-32C are checked as it
// arrives. A failed attempt leaves the follower's data as it was and is
// retried with a doubling delay.

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"net/http"
	"strconv"
	"time"

	"github.com/laiwf94/ledgerd/internal/ledger"
)

const (
	hSnap        = "Ledgerd-Snapshot"
	hSnapRecord  = "Ledgerd-Snapshot-Record"
	hSnapSegment = "Ledgerd-Snapshot-Segment"
	hSnapCRC     = "Ledgerd-Snapshot-Crc32c"
)

// Seed makes the follower's data directory opts.Dir ready to follow the
// leader before its ledger is opened, and reports whether it seeded it.
// When the leader still keeps the segment the follower's copy continues in
// (for a new follower, segment 1), nothing changes. When it does not, the
// directory is seeded from the leader's newest snapshot, which Seed retries
// until it succeeds or ctx ends. A leader that cannot be asked is logged
// and nothing changes: the follower starts from its own copy and finds out
// when the leader answers.
func Seed(ctx context.Context, cfg Config, opts ledger.Options) (bool, error) {
	cfg, err := normalize(cfg)
	if err != nil {
		return false, err
	}
	start, err := ledger.LogStart(opts)
	if err != nil {
		return false, err
	}
	c := newClient(cfg)
	oldest, err := c.oldestSegment(ctx)
	if err != nil {
		if ctx.Err() != nil {
			return false, ctx.Err()
		}
		cfg.Logger.Warn("could not ask the leader where its log starts; following from the follower's own copy", "error", err.Error())
		return false, nil
	}
	if start >= oldest {
		return false, nil
	}
	cfg.Logger.Info("the leader no longer keeps the segment the follower's copy continues in; seeding from its newest snapshot",
		"follower_segment", start, "leader_oldest_segment", oldest)
	mSeeds := cfg.Metrics.Counter("ledgerd_follower_seeds_total", `result="ok"`, "Times a follower was seeded from its leader's snapshot, by outcome.")
	mFailed := cfg.Metrics.Counter("ledgerd_follower_seeds_total", `result="failed"`, "Times a follower was seeded from its leader's snapshot, by outcome.")
	backoff := time.Duration(0)
	for {
		info, err := c.seed(ctx, opts)
		if err == nil {
			mSeeds.Inc()
			cfg.Logger.Info("seeded from the leader's snapshot", "snapshot", info.Number, "record", info.Record, "segment", info.Segment,
				"snapshot_bytes", info.Bytes)
			return true, nil
		}
		if ctx.Err() != nil {
			return false, ctx.Err()
		}
		mFailed.Inc()
		backoff = min(max(2*backoff, cfg.Poll), cfg.MaxBackoff)
		cfg.Logger.Warn("seeding from the leader's snapshot failed; retrying", "error", err.Error(), "retry_in_ms", backoff.Milliseconds())
		t := time.NewTimer(backoff)
		select {
		case <-t.C:
		case <-ctx.Done():
			t.Stop()
			return false, ctx.Err()
		}
	}
}

// oldestSegment asks the leader for the first record of the oldest segment
// it keeps.
func (c *client) oldestSegment(ctx context.Context) (uint64, error) {
	ctx, cancel := context.WithTimeout(ctx, c.cfg.IdleTimeout)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.cfg.Leader+"/v1/replication/segments", nil)
	if err != nil {
		return 0, err
	}
	req.Header.Set("Authorization", "Bearer "+c.cfg.Key)
	resp, err := c.cfg.Client.Do(req)
	if err != nil {
		return 0, fmt.Errorf("asking the leader for its segments: %w", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return 0, refused(resp, "its segments")
	}
	var list struct {
		FirstIndex uint64 `json:"first_index"`
	}
	if err := json.NewDecoder(io.LimitReader(resp.Body, 1<<20)).Decode(&list); err != nil || list.FirstIndex == 0 {
		return 0, fmt.Errorf("the leader's list of segments is not valid: %v", err)
	}
	return list.FirstIndex, nil
}

// seed makes one attempt at seeding the data directory.
func (c *client) seed(parent context.Context, opts ledger.Options) (ledger.SnapshotInfo, error) {
	ctx, cancel := context.WithCancel(parent)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.cfg.Leader+"/v1/replication/snapshot", nil)
	if err != nil {
		return ledger.SnapshotInfo{}, err
	}
	req.Header.Set("Authorization", "Bearer "+c.cfg.Key)
	watch := newWatchdog(c.cfg.IdleTimeout, cancel)
	defer watch.stop()
	resp, err := c.cfg.Client.Do(req)
	if err != nil {
		return ledger.SnapshotInfo{}, fmt.Errorf("asking the leader for its snapshot: %w", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return ledger.SnapshotInfo{}, refused(resp, "its snapshot")
	}
	info, err := snapshotHeaders(resp)
	if err != nil {
		return info, err
	}
	body := &checkedReader{r: &idleReader{r: io.LimitReader(resp.Body, info.Bytes), w: watch}, left: info.Bytes,
		want: info.CRC, crc: crc32.New(crc32.MakeTable(crc32.Castagnoli))}
	s, err := ledger.NewSeed(opts, info, body)
	if err != nil {
		return info, fmt.Errorf("staging snapshot %d: %w", info.Number, err)
	}
	resp.Body.Close()
	for !s.Ready() {
		tail := s.Tail()
		more, err := c.fetch(parent, tail, s.Mirror)
		if err != nil {
			s.Abort()
			return info, fmt.Errorf("copying the log for snapshot %d: %w", info.Number, err)
		}
		if !more && !s.Ready() {
			s.Abort()
			return info, fmt.Errorf("the leader's log ends at record %d, before snapshot %d's record %d", tail.Next, info.Number, info.Record)
		}
	}
	if err := s.Install(); err != nil {
		return info, fmt.Errorf("installing snapshot %d: %w", info.Number, err)
	}
	return info, nil
}

// snapshotHeaders reads the description of a snapshot read.
func snapshotHeaders(resp *http.Response) (ledger.SnapshotInfo, error) {
	h := resp.Header
	num, err1 := strconv.ParseUint(h.Get(hSnap), 10, 64)
	record, err2 := strconv.ParseUint(h.Get(hSnapRecord), 10, 64)
	segment, err3 := strconv.ParseUint(h.Get(hSnapSegment), 10, 64)
	crc, err4 := strconv.ParseUint(h.Get(hSnapCRC), 16, 32)
	if err := errors.Join(err1, err2, err3, err4); err != nil || len(h.Get(hSnapCRC)) != 8 || resp.ContentLength < 0 ||
		num == 0 || segment == 0 || record < segment {
		return ledger.SnapshotInfo{}, errors.New("the leader's answer for its snapshot lacks a valid description")
	}
	return ledger.SnapshotInfo{Number: num, Record: record, Segment: segment, Bytes: resp.ContentLength, CRC: uint32(crc)}, nil
}

// checkedReader fails at the end of a snapshot whose length or CRC-32C is
// not what the leader said, so nothing staged from it is kept.
type checkedReader struct {
	r    io.Reader
	left int64
	want uint32
	crc  interface {
		io.Writer
		Sum32() uint32
	}
}

func (c *checkedReader) Read(p []byte) (int, error) {
	n, err := c.r.Read(p)
	c.crc.Write(p[:n])
	c.left -= int64(n)
	if errors.Is(err, io.EOF) {
		if c.left > 0 {
			return n, fmt.Errorf("the leader's snapshot ended %d bytes early", c.left)
		}
		if got := c.crc.Sum32(); got != c.want {
			return n, fmt.Errorf("the snapshot has CRC-32C %08x, the leader said %08x", got, c.want)
		}
	}
	return n, err
}

// refused describes a refused request for what.
func refused(resp *http.Response, what string) error {
	var body struct {
		Error struct {
			Code    string `json:"code"`
			Message string `json:"message"`
		} `json:"error"`
	}
	_ = json.NewDecoder(io.LimitReader(resp.Body, 64<<10)).Decode(&body)
	return fmt.Errorf("the leader answered %d %s when asked for %s: %s", resp.StatusCode, body.Error.Code, what, body.Error.Message)
}
