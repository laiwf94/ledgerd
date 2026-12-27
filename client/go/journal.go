package ledgerd

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strconv"
	"strings"
)

// EntryFilter picks journal entries for ListEntries and StreamEntries.
type EntryFilter struct {
	// AfterSeq starts after this journal position.
	AfterSeq uint64
	Account  string
	Kinds    []string
	Currency string
	// Alerts is include (each entry carries the balance alerts it raised)
	// or only (just the entries that raised one).
	Alerts       string
	AlertMonitor string
	AlertAccount string
}

func (f EntryFilter) query() query {
	q := query{}
	q.uint("after_seq", f.AfterSeq)
	q.str("account", f.Account)
	q.str("kind", strings.Join(f.Kinds, ","))
	q.str("currency", f.Currency)
	q.str("alerts", f.Alerts)
	q.str("alert_monitor", f.AlertMonitor)
	q.str("alert_account", f.AlertAccount)
	return q
}

// ListEntries returns a page of up to limit journal entries (100 when
// zero); NextAfterSeq is the AfterSeq of the next page.
func (c *Client) ListEntries(ctx context.Context, f EntryFilter, limit int, opts ...CallOption) (*EntryPage, error) {
	q := f.query()
	q.int("limit", limit)
	return call[EntryPage](ctx, c, c.get("/v1/entries", q.values(), opts))
}

// StreamEvent is one event of the live entry stream: an entry, or a
// heartbeat when Entry is nil.
type StreamEvent struct {
	// Seq is the event's ID: the entry's sequence, or the position a
	// heartbeat has read to.
	Seq     uint64
	Entry   *FeedEntry
	HeadSeq uint64 // a heartbeat's journal head
}

// ErrStopStream may be returned by a StreamEntries callback to end the
// stream without an error.
var ErrStopStream = errors.New("ledgerd: stop the stream")

// StreamEntries follows the journal live, calling fn for every event in
// order. When the connection drops it reconnects with Last-Event-ID, after
// the retry policy's backoff, so no entry is missed or repeated. It returns
// when ctx ends (ctx's error), when fn returns an error (nil for
// ErrStopStream), or when the server refuses the stream or cannot be
// reached within the retry policy (that error).
func (c *Client) StreamEntries(ctx context.Context, f EntryFilter, fn func(StreamEvent) error, opts ...CallOption) error {
	last := f.AfterSeq
	resumed := false
	fails := 0
	for {
		q := f.query()
		var extra []CallOption
		if resumed {
			extra = append(extra, WithHeader("Last-Event-ID", strconv.FormatUint(last, 10)))
		}
		r := c.get("/v1/entries/stream", q.values(), append(append([]CallOption(nil), opts...), extra...))
		r.accept, r.stream = "text/event-stream", true
		res, cancel, err := c.send(ctx, r)
		if err != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			return err
		}
		got, err := readEvents(res.Body, func(ev StreamEvent) error {
			last, resumed = ev.Seq, true
			return fn(ev)
		})
		res.Body.Close()
		cancel()
		if ctx.Err() != nil {
			return ctx.Err()
		}
		var cb *callbackError
		if errors.As(err, &cb) {
			if errors.Is(cb.err, ErrStopStream) {
				return nil
			}
			return cb.err
		}
		var bad *badEvent
		if errors.As(err, &bad) {
			return bad.err
		}
		// The connection ended: reconnect, backing off while it keeps
		// ending before an event arrives.
		if got > 0 {
			fails = 0
		}
		fails++
		if err := c.sleep(ctx, c.backoff(fails)); err != nil {
			return ctx.Err()
		}
	}
}

type callbackError struct{ err error }

func (e *callbackError) Error() string { return e.err.Error() }

// badEvent is an event the client cannot read: reconnecting would read it
// again, so it ends the stream.
type badEvent struct{ err error }

func (e *badEvent) Error() string { return e.err.Error() }
func (e *badEvent) Unwrap() error { return e.err }

// readEvents reads Server-Sent Events until the body ends, returning how
// many it passed to fn.
func readEvents(body io.Reader, fn func(StreamEvent) error) (int, error) {
	sc := bufio.NewScanner(body)
	sc.Buffer(make([]byte, 64<<10), 16<<20)
	var id, event, data string
	n := 0
	for sc.Scan() {
		ln := sc.Text()
		if ln != "" {
			field, value, _ := strings.Cut(ln, ":")
			value = strings.TrimPrefix(value, " ")
			switch field {
			case "id":
				id = value
			case "event":
				event = value
			case "data":
				if data != "" {
					data += "\n"
				}
				data += value
			}
			continue
		}
		if event == "" && data == "" {
			id = ""
			continue
		}
		ev, err := parseEvent(id, event, data)
		id, event, data = "", "", ""
		if err != nil {
			return n, &badEvent{err}
		}
		n++
		if err := fn(ev); err != nil {
			return n, &callbackError{err}
		}
	}
	return n, sc.Err()
}

func parseEvent(id, event, data string) (StreamEvent, error) {
	seq, err := strconv.ParseUint(id, 10, 64)
	if err != nil {
		return StreamEvent{}, fmt.Errorf("ledgerd: stream event %q has ID %q", event, id)
	}
	ev := StreamEvent{Seq: seq}
	switch event {
	case "entry":
		ev.Entry = &FeedEntry{}
		if err := json.Unmarshal([]byte(data), ev.Entry); err != nil {
			return ev, fmt.Errorf("ledgerd: stream entry %d: %w", seq, err)
		}
	case "heartbeat":
		var hb struct {
			HeadSeq uint64 `json:"head_seq"`
		}
		if err := json.Unmarshal([]byte(data), &hb); err != nil {
			return ev, fmt.Errorf("ledgerd: stream heartbeat: %w", err)
		}
		ev.HeadSeq = hb.HeadSeq
	default:
		return ev, fmt.Errorf("ledgerd: unknown stream event %q", event)
	}
	return ev, nil
}

// ExportParams picks the period and format of an export.
type ExportParams struct {
	// Format is ndjson (the default) or csv.
	Format string
	// From and To bound the period: a date or an RFC 3339 time, From
	// inclusive and To exclusive.
	From, To string
}

// Export is a journal export being read. Close it when done.
type Export struct {
	io.ReadCloser
	// HeadSeq is the newest journal entry when the export began.
	HeadSeq     uint64
	ContentType string
}

// Export starts an export of the journal: every entry of the period, ending
// in a manifest line signed with the server's export key. The body is not
// retried once it has started; a file without its manifest is incomplete.
func (c *Client) Export(ctx context.Context, p ExportParams, opts ...CallOption) (*Export, error) {
	q := query{}
	q.str("format", p.Format)
	q.str("from", p.From)
	q.str("to", p.To)
	r := c.get("/v1/export", q.values(), opts)
	r.accept, r.stream = "*/*", true
	res, cancel, err := c.send(ctx, r)
	if err != nil {
		return nil, err
	}
	head, _ := strconv.ParseUint(res.Header.Get("Ledgerd-Export-Head-Seq"), 10, 64)
	return &Export{ReadCloser: &cancelBody{res.Body, cancel}, HeadSeq: head, ContentType: res.Header.Get("Content-Type")}, nil
}

// ExportKey returns the public key that verifies export manifests.
func (c *Client) ExportKey(ctx context.Context, opts ...CallOption) (*ExportKey, error) {
	return call[ExportKey](ctx, c, c.get("/v1/export/key", nil, opts))
}

// cancelBody releases a call's context when its body is closed.
type cancelBody struct {
	io.ReadCloser
	cancel context.CancelFunc
}

func (b *cancelBody) Close() error {
	err := b.ReadCloser.Close()
	b.cancel()
	return err
}
