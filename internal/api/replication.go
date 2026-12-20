package api

import (
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"

	"github.com/laiwf94/ledgerd/internal/ledger"
	"github.com/laiwf94/ledgerd/internal/wal"
)

// Log shipping. A follower copies the leader's log byte for byte:
//
//	GET /v1/replication/segments                       the segments, next index and head
//	GET /v1/replication/segments/{first}?offset=N      one segment's bytes from N
//	GET /v1/replication/snapshot                       the newest snapshot file
//
// The bytes are the segment file exactly: records already carry their
// CRC-32C and hash-chain link, and a sealed segment ends in its seal, so
// the copy can be checked record by record and replayed like the leader's
// own log. Each response also gives the segment's length and the CRC-32C of
// its first End bytes as they stand now. A follower that holds the bytes
// before offset continues its own checksum over the body and compares, and
// asks again from End for what was appended since. Only whole, durable
// batches are ever sent: the newest segment is read up to its length when
// the request arrived.
//
// A follower whose copy would start in a segment the leader has dropped is
// seeded instead: it takes the newest snapshot file, whose headers name
// the snapshot, the index of its log record and the segment holding that
// record, and copies the log from that segment on (ledger.Seed).
//
// The log holds every command, webhook secrets included, so the endpoints
// need the admin permission on a key without account prefixes.

const (
	// MaxConcurrentShipments bounds the segment reads served at once; each
	// holds a file open and streams up to a segment's size.
	MaxConcurrentShipments = 8
	shipBufferBytes        = 64 << 10

	segFirstHeader   = "Ledgerd-Segment-First"
	segRecordsHeader = "Ledgerd-Segment-Records"
	segOffsetHeader  = "Ledgerd-Segment-Offset"
	segEndHeader     = "Ledgerd-Segment-End"
	segSealedHeader  = "Ledgerd-Segment-Sealed"
	segCRCHeader     = "Ledgerd-Segment-Crc32c"

	snapHeader        = "Ledgerd-Snapshot"
	snapRecordHeader  = "Ledgerd-Snapshot-Record"
	snapSegmentHeader = "Ledgerd-Snapshot-Segment"
	snapCRCHeader     = "Ledgerd-Snapshot-Crc32c"
)

// segmentJSON describes one segment.
type segmentJSON struct {
	First   uint64 `json:"first"`
	Records uint64 `json:"records"`
	Bytes   int64  `json:"bytes"`
	CRC32C  string `json:"crc32c"`
	Sealed  bool   `json:"sealed"`
}

// replicationJSON is the answer of GET /v1/replication/segments.
type replicationJSON struct {
	FirstIndex uint64        `json:"first_index"`
	NextIndex  uint64        `json:"next_index"`
	Head       string        `json:"head"`
	Segments   []segmentJSON `json:"segments"`
}

func crcText(c uint32) string { return fmt.Sprintf("%08x", c) }

var errNoLog = &apiError{http.StatusNotFound, "not_found", "this ledger runs in memory and has no log to ship"}

// listSegments serves GET /v1/replication/segments.
func (s *Server) listSegments(w http.ResponseWriter, r *http.Request) error {
	if r.URL.RawQuery != "" {
		return badRequest("this endpoint takes no query parameters")
	}
	st, err := s.l.LogStatus()
	if errors.Is(err, ledger.ErrNoLog) {
		return errNoLog
	}
	if err != nil {
		return err
	}
	out := replicationJSON{FirstIndex: st.Segments[0].First, NextIndex: st.Next, Head: st.Head.String(),
		Segments: make([]segmentJSON, len(st.Segments))}
	for i, sg := range st.Segments {
		out.Segments[i] = segmentJSON{First: sg.First, Records: sg.Records, Bytes: sg.Bytes, CRC32C: crcText(sg.CRC), Sealed: sg.Sealed}
	}
	writeJSON(w, http.StatusOK, out)
	return nil
}

// parseSegmentRequest reads {first} and the optional offset.
func parseSegmentRequest(r *http.Request) (uint64, int64, error) {
	first, err := strconv.ParseUint(r.PathValue("first"), 10, 64)
	if err != nil || first == 0 {
		return 0, 0, badRequest("the segment must be named by the index of its first record, a positive integer")
	}
	vals, err := url.ParseQuery(r.URL.RawQuery)
	if err != nil {
		return 0, 0, badRequest("invalid query string: %v", err)
	}
	var offset int64
	for name, vs := range vals {
		if len(vs) != 1 {
			return 0, 0, badRequest("%s may be given only once", name)
		}
		switch name {
		case "offset":
			if len(vs[0]) > maxQueryValueBytes {
				return 0, 0, badRequest("offset is too long")
			}
			if offset, err = strconv.ParseInt(vs[0], 10, 64); err != nil || offset < 0 {
				return 0, 0, badRequest("offset must be a byte offset, zero or more")
			}
		default:
			return 0, 0, badRequest("unknown query parameter %q", name)
		}
	}
	return first, offset, nil
}

// takeShipment claims one of the concurrent shipment slots; release frees it.
func (s *Server) takeShipment(w http.ResponseWriter) (release func(), err error) {
	select {
	case s.shipments <- struct{}{}:
		return func() { <-s.shipments }, nil
	default:
		w.Header().Set("Retry-After", "1")
		return nil, &apiError{http.StatusTooManyRequests, "resource_exhausted",
			fmt.Sprintf("at most %d segment and snapshot reads run at once; retry shortly", MaxConcurrentShipments)}
	}
}

// shipSnapshot serves GET /v1/replication/snapshot.
func (s *Server) shipSnapshot(w http.ResponseWriter, r *http.Request) error {
	if r.URL.RawQuery != "" {
		return badRequest("this endpoint takes no query parameters")
	}
	release, err := s.takeShipment(w)
	if err != nil {
		return err
	}
	defer release()
	info, body, err := s.l.OpenSnapshot()
	switch {
	case errors.Is(err, ledger.ErrNoLog):
		return errNoLog
	case errors.Is(err, ledger.ErrNoSnapshot):
		return &apiError{http.StatusNotFound, "not_found", "the ledger has written no snapshot yet; its log still starts at record 1"}
	case err != nil:
		return err
	}
	defer body.Close()
	h := w.Header()
	h.Set("Content-Type", "application/octet-stream")
	h.Set("Content-Length", strconv.FormatInt(info.Bytes, 10))
	h.Set(snapHeader, strconv.FormatUint(info.Number, 10))
	h.Set(snapRecordHeader, strconv.FormatUint(info.Record, 10))
	h.Set(snapSegmentHeader, strconv.FormatUint(info.Segment, 10))
	h.Set(snapCRCHeader, crcText(info.CRC))
	w.WriteHeader(http.StatusOK)
	if r.Method == http.MethodHead {
		return nil
	}
	dw := deadlineWriter{w: w, rc: http.NewResponseController(w), timeout: s.streams.timeout}
	n, err := io.CopyBuffer(dw, body, make([]byte, shipBufferBytes))
	s.mShipBytes.Add(uint64(n))
	if err != nil {
		s.log.Warn("snapshot read ended early", "request_id", requestIDOf(r), "snapshot", info.Number, "sent", n, "error", err.Error())
		return nil
	}
	s.mShipSnaps.Inc()
	return nil
}

// shipSegment serves GET /v1/replication/segments/{first}.
func (s *Server) shipSegment(w http.ResponseWriter, r *http.Request) error {
	first, offset, err := parseSegmentRequest(r)
	if err != nil {
		return err
	}
	release, err := s.takeShipment(w)
	if err != nil {
		return err
	}
	defer release()
	info, body, err := s.l.ReadLogSegment(first, offset)
	switch {
	case errors.Is(err, ledger.ErrNoLog):
		return errNoLog
	case errors.Is(err, wal.ErrSegmentDropped):
		return &apiError{http.StatusGone, "segment_dropped",
			fmt.Sprintf("segment %d was dropped after a snapshot; start the copy from the oldest segment listed", first)}
	case errors.Is(err, wal.ErrNoSegment):
		return &apiError{http.StatusNotFound, "not_found", fmt.Sprintf("no segment starts at record %d", first)}
	case errors.Is(err, wal.ErrOffset):
		return &apiError{http.StatusRequestedRangeNotSatisfiable, "out_of_range", err.Error()}
	case err != nil:
		return err
	}
	defer body.Close()
	h := w.Header()
	h.Set("Content-Type", "application/octet-stream")
	h.Set("Content-Length", strconv.FormatInt(info.Bytes-offset, 10))
	h.Set(segFirstHeader, strconv.FormatUint(info.First, 10))
	h.Set(segRecordsHeader, strconv.FormatUint(info.Records, 10))
	h.Set(segOffsetHeader, strconv.FormatInt(offset, 10))
	h.Set(segEndHeader, strconv.FormatInt(info.Bytes, 10))
	h.Set(segSealedHeader, strconv.FormatBool(info.Sealed))
	h.Set(segCRCHeader, crcText(info.CRC))
	w.WriteHeader(http.StatusOK)
	if r.Method == http.MethodHead {
		return nil
	}
	// A segment is up to 64 MiB, longer than the server's write timeout
	// allows a response, so each write gets its own deadline instead.
	dw := deadlineWriter{w: w, rc: http.NewResponseController(w), timeout: s.streams.timeout}
	n, err := io.CopyBuffer(dw, body, make([]byte, shipBufferBytes))
	s.mShipBytes.Add(uint64(n))
	if err != nil {
		// The status is sent: the client sees fewer bytes than
		// Content-Length promised and asks again from where it stopped.
		s.log.Warn("segment read ended early", "request_id", requestIDOf(r), "segment", first, "sent", n, "error", err.Error())
		return nil
	}
	s.mShipReads.Inc()
	return nil
}
