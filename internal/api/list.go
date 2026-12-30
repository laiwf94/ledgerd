package api

import (
	"encoding/binary"
	"net/http"
	"net/url"
	"strings"

	"github.com/laiwf94/ledgerd/internal/ledger"
)

// listQuery reads a listing's query string. Every parameter may appear at
// most once and must be one the listing knows, so a misspelt filter is an
// error instead of a listing of everything. Filters are the parameters other
// than limit and cursor.
type listQuery struct {
	filters map[string]string // the filter parameters as given
	limit   int
	cursor  string
}

func parseListQuery(r *http.Request, known func(name string) bool) (listQuery, error) {
	q := listQuery{filters: map[string]string{}, limit: defaultLimit}
	vals, err := url.ParseQuery(r.URL.RawQuery)
	if err != nil {
		return q, badRequest("invalid query string: %v", err)
	}
	for name, vs := range vals {
		if len(vs) != 1 {
			return q, badRequest("%s may be given only once", name)
		}
		v := vs[0]
		switch name {
		case "limit":
			n, err := queryUint(r, "limit", defaultLimit, ledger.MaxListLimit)
			if err != nil {
				return q, err
			}
			if n == 0 {
				return q, badRequest("limit must be between 1 and %d", ledger.MaxListLimit)
			}
			q.limit = int(n)
		case "cursor":
			if v == "" {
				return q, badRequest("cursor must not be empty")
			}
			q.cursor = v
		default:
			if !known(name) {
				return q, badRequest("unknown query parameter %q", name)
			}
			q.filters[name] = v
		}
	}
	return q, nil
}

// metadataParam returns the key of a metadata[key] parameter.
func metadataParam(name string) (string, bool) {
	k, ok := strings.CutPrefix(name, "metadata[")
	if !ok || !strings.HasSuffix(k, "]") {
		return "", false
	}
	return k[:len(k)-1], true
}

// position decodes the listing position from q's cursor, or returns "" for
// the first page.
func (s *Server) position(kind cursorKind, q listQuery) (string, error) {
	if q.cursor == "" {
		return "", nil
	}
	pos, err := s.cursors.decode(kind, canonicalFilter(q.filters), q.cursor)
	if err != nil {
		return "", badRequest("cursor is invalid, or was issued for a different listing or different filters")
	}
	return string(pos), nil
}

func (s *Server) listAccounts(w http.ResponseWriter, r *http.Request) error {
	q, err := parseListQuery(r, func(name string) bool {
		_, meta := metadataParam(name)
		return name == "currency" || name == "prefix" || name == "type" || name == "parent" || name == "code" || meta
	})
	if err != nil {
		return err
	}
	if err := requireFilter(r, "prefix", q.filters["prefix"]); err != nil {
		return err
	}
	var f ledger.AccountFilter
	for name, v := range q.filters {
		if k, ok := metadataParam(name); ok {
			if f.Metadata == nil {
				f.Metadata = map[string]string{}
			}
			f.Metadata[k] = v
			continue
		}
		if v == "" {
			return badRequest("%s must not be empty", name)
		}
		switch name {
		case "prefix":
			f.Prefix = v
		case "type":
			f.Type = ledger.AccountType(v)
		case "parent":
			f.Parent = v
		case "code":
			f.Code = v
		default:
			f.Currency = v
		}
	}
	after, err := s.position(cursorAccounts, q)
	if err != nil {
		return err
	}
	page, err := s.l.ListAccounts(f, after, q.limit)
	if err != nil {
		return err
	}
	resp := struct {
		Accounts   []ledger.AccountState `json:"accounts"`
		HasMore    bool                  `json:"has_more"`
		NextCursor string                `json:"next_cursor,omitempty"`
		AsOfSeq    uint64                `json:"as_of_seq"`
	}{Accounts: page.Accounts, AsOfSeq: page.AsOfSeq}
	if resp.Accounts == nil {
		resp.Accounts = []ledger.AccountState{}
	}
	if page.Next != "" {
		resp.HasMore = true
		resp.NextCursor = s.cursors.encode(cursorAccounts, canonicalFilter(q.filters), []byte(page.Next))
	}
	writeJSON(w, http.StatusOK, resp)
	return nil
}

// transferFilterParams are the filters GET /v1/transfers takes besides
// metadata[key].
var transferFilterParams = map[string]bool{"account": true, "state": true, "currency": true, "reference": true}

func (s *Server) listTransfers(w http.ResponseWriter, r *http.Request) error {
	q, err := parseListQuery(r, func(name string) bool {
		_, meta := metadataParam(name)
		return meta || name == "order" || transferFilterParams[name]
	})
	if err != nil {
		return err
	}
	// The order picks the cursor kind rather than joining the filters, so
	// leaving it out and giving order=asc continue the same listing.
	kind, desc := cursorTransfers, false
	if o, ok := q.filters["order"]; ok {
		switch o {
		case "asc":
		case "desc":
			kind, desc = cursorTransfersDesc, true
		default:
			return badRequest("order must be asc or desc")
		}
		delete(q.filters, "order")
	}
	if err := requireFilter(r, "account", q.filters["account"]); err != nil {
		return err
	}
	var f ledger.TransferFilter
	for name, v := range q.filters {
		if k, ok := metadataParam(name); ok {
			if f.Metadata == nil {
				f.Metadata = map[string]string{}
			}
			f.Metadata[k] = v
			continue
		}
		if v == "" {
			return badRequest("%s must not be empty", name)
		}
		switch name {
		case "account":
			f.Account = v
		case "state":
			f.State = ledger.TransferState(v)
		case "currency":
			f.Currency = v
		case "reference":
			f.Reference = v
		}
	}
	var from uint64
	if q.cursor != "" {
		pos, err := s.position(kind, q)
		if err != nil {
			return err
		}
		// A correctly signed position is one this server encoded.
		if len(pos) != 8 {
			return badRequest("cursor is invalid, or was issued for a different listing or different filters")
		}
		from = binary.BigEndian.Uint64([]byte(pos))
	}
	page, err := s.l.ListTransfers(f, from, desc, q.limit)
	if err != nil {
		return err
	}
	resp := struct {
		Transfers  []*ledger.Transfer `json:"transfers"`
		HasMore    bool               `json:"has_more"`
		NextCursor string             `json:"next_cursor,omitempty"`
		AsOfSeq    uint64             `json:"as_of_seq"`
	}{Transfers: page.Transfers, AsOfSeq: page.AsOfSeq}
	if resp.Transfers == nil {
		resp.Transfers = []*ledger.Transfer{}
	}
	if page.Next != 0 {
		resp.HasMore = true
		resp.NextCursor = s.cursors.encode(kind, canonicalFilter(q.filters), binary.BigEndian.AppendUint64(nil, page.Next))
	}
	writeJSON(w, http.StatusOK, resp)
	return nil
}

// listEntries serves the journal feed: entries after after_seq in sequence
// order. The position is a plain sequence number rather than a signed
// cursor, so a consumer stores it as the last entry it processed and may
// change its filters when it resumes; next_after_seq is always present, and
// has_more says whether entries the page did not examine already exist.
func (s *Server) listEntries(w http.ResponseWriter, r *http.Request) error {
	f, after, limit, err := parseEntryQuery(r, true)
	if err != nil {
		return err
	}
	page, err := s.l.Entries(f, after, limit)
	if err != nil {
		return err
	}
	resp := struct {
		Entries      any    `json:"entries"`
		HasMore      bool   `json:"has_more"`
		NextAfterSeq uint64 `json:"next_after_seq"`
		HeadSeq      uint64 `json:"head_seq"`
	}{Entries: page.Entries, HasMore: page.HasMore(), NextAfterSeq: page.Next, HeadSeq: page.Head}
	switch {
	case page.Alerts != nil:
		// Each entry with the alerts it raised.
		resp.Entries = page.Items()
	case page.Entries == nil:
		resp.Entries = []ledger.Entry{}
	}
	writeJSON(w, http.StatusOK, resp)
	return nil
}

// parseEntryQuery reads the journal feed's query string: after_seq, the
// account, kind and currency filters and the alerts subscription
// (alerts=include|only, alert_monitor, alert_account), plus limit when paged is set. The live
// stream sends what it has, so it takes no limit.
func parseEntryQuery(r *http.Request, paged bool) (ledger.EntryFilter, uint64, int, error) {
	var f ledger.EntryFilter
	q, err := parseListQuery(r, func(name string) bool {
		switch name {
		case "after_seq", "account", "kind", "currency", "alerts", "alert_monitor", "alert_account":
			return true
		}
		return false
	})
	if err != nil {
		return f, 0, 0, err
	}
	if q.cursor != "" {
		return f, 0, 0, badRequest("the entry feed resumes from after_seq, not a cursor")
	}
	if !paged && r.URL.Query().Has("limit") {
		return f, 0, 0, badRequest("the entry stream takes no limit")
	}
	var after uint64
	for name, v := range q.filters {
		if v == "" {
			return f, 0, 0, badRequest("%s must not be empty", name)
		}
		switch name {
		case "after_seq":
			n, err := queryUint(r, "after_seq", 0, 1<<63)
			if err != nil {
				return f, 0, 0, err
			}
			after = n
		case "account":
			f.Account = v
		case "kind":
			kinds, err := ledger.ParseEntryKinds(v)
			if err != nil {
				return f, 0, 0, err
			}
			f.Kinds = kinds
		case "currency":
			f.Currency = v
		case "alerts":
			f.Alerts = ledger.AlertMode(v)
		case "alert_monitor":
			f.AlertMonitor = v
		case "alert_account":
			f.AlertAccount = v
		}
	}
	if err := requireFilter(r, "account", f.Account); err != nil {
		return f, 0, 0, err
	}
	if f.Alerts != "" {
		// Alerts select entries of their own, so a scoped key names the
		// account whose monitors it wants.
		if err := requireFilter(r, "alert_account", f.AlertAccount); err != nil {
			return f, 0, 0, err
		}
	}
	return f, after, q.limit, nil
}
