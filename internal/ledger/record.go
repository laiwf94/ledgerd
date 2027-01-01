package ledger

import (
	"bytes"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"time"
)

// The log is a command log. Each accepted command is stored with the time it
// ran and the IDs it produced; replaying a record runs the same command
// through the same code at the same time, so the rebuilt state is identical.
// Expiries are their own records, so recovery never consults the clock.
//
// Commands that were rejected are stored only when they carried an
// idempotency key, so a retry gets the original error back even after a
// restart.

const (
	recHeader = "header"
	recCmd    = "cmd"
	recExpire = "expire"
	recReject = "reject"
	// recExecute runs a due scheduled transfer (schedule.go): ID names
	// it, and Seq is the entry its transfer made, or Err why it was refused.
	recExecute = "execute"
	// recSnapshot marks the point in the log a snapshot was taken at: Snap
	// is the snapshot's number and Seq the journal head.
	recSnapshot = "snapshot"
	// recEpoch starts a new leader's epoch (epoch.go): Epoch is the new
	// epoch and Seq the journal head.
	recEpoch = "epoch"

	logVersion = 1
)

type record struct {
	Type    string     `json:"t"`
	Version int        `json:"v,omitempty"`
	Time    time.Time  `json:"time,omitzero"`
	Seq     uint64     `json:"seq,omitempty"` // entry the record produced, if any
	ID      string     `json:"id,omitempty"`  // transfer created or expired
	IDs     []string   `json:"ids,omitempty"` // a batch's transfers, in order
	Cmd     *Command   `json:"cmd,omitempty"`
	Idem    *idemField `json:"idem,omitempty"`
	Err     *Error     `json:"err,omitempty"`
	Snap    uint64     `json:"snap,omitempty"`
	// Epoch is the new epoch of an epoch record, and the log's epoch at a
	// snapshot record (omitted while it is 0).
	Epoch uint64 `json:"epoch,omitempty"`
}

type idemField struct {
	Scope string `json:"scope,omitempty"`
	Key   string `json:"key"`
	Hash  string `json:"hash"`
}

func toIdemField(i *Idem) *idemField {
	if i == nil {
		return nil
	}
	return &idemField{Scope: i.Scope, Key: i.Key, Hash: hex.EncodeToString(i.Hash[:])}
}

func (f *idemField) idem() (*Idem, error) {
	i := &Idem{Scope: f.Scope, Key: f.Key}
	h, err := hex.DecodeString(f.Hash)
	if err != nil || len(h) != len(i.Hash) {
		return nil, errors.New("bad idempotency hash")
	}
	copy(i.Hash[:], h)
	if err := i.validate(); err != nil {
		return nil, err
	}
	return i, nil
}

func encodeRecord(r record) ([]byte, error) { return json.Marshal(r) }

// recordEncoder encodes a batch's log records into one buffer that the
// writer reuses from batch to batch. Each record is exactly what
// encodeRecord returns for it.
type recordEncoder struct {
	buf  bytes.Buffer
	enc  *json.Encoder // writes to buf
	rec  record        // what enc encodes, so the record is not boxed anew each time
	ends []int         // where each record ends in buf
}

// maxKeptRecordBuffer is the most buffer the writer keeps between batches.
// A larger one, left by an unusually big batch, is dropped and regrown.
const maxKeptRecordBuffer = 4 << 20

// reset forgets the records of the last batch. Slices records returned
// are no longer valid.
func (e *recordEncoder) reset() {
	if e.buf.Cap() > maxKeptRecordBuffer {
		e.buf, e.enc = bytes.Buffer{}, nil
	}
	e.buf.Reset()
	e.ends = e.ends[:0]
}

// add encodes one record after the others.
func (e *recordEncoder) add(r record) error {
	if e.enc == nil {
		e.enc = json.NewEncoder(&e.buf)
	}
	e.rec = r
	err := e.enc.Encode(&e.rec)
	e.rec = record{}
	if err != nil {
		return err
	}
	e.buf.Truncate(e.buf.Len() - 1) // Encode ends each value with a newline
	e.ends = append(e.ends, e.buf.Len())
	return nil
}

// records appends the encoded records to dst, in order. They share the
// encoder's buffer and are valid until the next reset.
func (e *recordEncoder) records(dst [][]byte) [][]byte {
	b := e.buf.Bytes()
	start := 0
	for _, end := range e.ends {
		dst = append(dst, b[start:end:end])
		start = end
	}
	return dst
}

func decodeRecord(p []byte) (record, error) {
	var r record
	dec := json.NewDecoder(bytes.NewReader(p))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&r); err != nil {
		return r, fmt.Errorf("bad record: %v", err)
	}
	if dec.More() {
		return r, errors.New("bad record: trailing data")
	}
	return r, nil
}
