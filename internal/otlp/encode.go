package otlp

import (
	"crypto/rand"
	"encoding/json"
	"strconv"
	"time"

	"github.com/laiwf94/ledgerd/internal/trace"
)

// The OTLP/JSON encoding of ExportTraceServiceRequest
// (opentelemetry-proto, collector/trace/v1): field names in lowerCamelCase,
// trace and span IDs in hex rather than base64, 64-bit integers as
// decimal strings, and enums as their numbers.
type exportRequest struct {
	ResourceSpans []resourceSpans `json:"resourceSpans"`
}

type resourceSpans struct {
	Resource   resource     `json:"resource"`
	ScopeSpans []scopeSpans `json:"scopeSpans"`
}

type resource struct {
	Attributes []attr `json:"attributes"`
}

type scopeSpans struct {
	Scope scope  `json:"scope"`
	Spans []span `json:"spans"`
}

type scope struct {
	Name    string `json:"name"`
	Version string `json:"version,omitempty"`
}

type span struct {
	TraceID           string `json:"traceId"`
	SpanID            string `json:"spanId"`
	TraceState        string `json:"traceState,omitempty"`
	ParentSpanID      string `json:"parentSpanId,omitempty"`
	Flags             uint32 `json:"flags"`
	Name              string `json:"name"`
	Kind              int    `json:"kind"`
	StartTimeUnixNano string `json:"startTimeUnixNano"`
	EndTimeUnixNano   string `json:"endTimeUnixNano"`
	Attributes        []attr `json:"attributes,omitempty"`
	Status            status `json:"status"`
}

type status struct {
	Code int `json:"code,omitempty"`
}

type attr struct {
	Key   string   `json:"key"`
	Value anyValue `json:"value"`
}

// anyValue is an AnyValue holding a string or an integer.
type anyValue struct {
	StringValue *string `json:"stringValue,omitempty"`
	IntValue    *string `json:"intValue,omitempty"`
}

type exportResponse struct {
	PartialSuccess *struct {
		// RejectedSpans is an int64, so a string in OTLP/JSON, though
		// some collectors write a number; json.Number takes either.
		RejectedSpans json.Number `json:"rejectedSpans"`
		ErrorMessage  string      `json:"errorMessage"`
	} `json:"partialSuccess"`
}

// Span kinds and status codes of the OTLP protocol.
const (
	kindInternal    = 1
	kindServer      = 2
	statusCodeError = 2
	// flagHasIsRemote is SPAN_FLAGS_CONTEXT_HAS_IS_REMOTE_MASK and
	// flagIsRemote SPAN_FLAGS_CONTEXT_IS_REMOTE_MASK: bits 8 and 9 of a
	// span's flags say whether its parent was in another process.
	flagHasIsRemote = 1 << 8
	flagIsRemote    = 1 << 9
)

// ScopeName is the instrumentation scope every span is reported under.
const ScopeName = "github.com/laiwf94/ledgerd"

func strAttr(k, v string) attr { return attr{Key: k, Value: anyValue{StringValue: &v}} }

func intAttr(k string, v int64) attr {
	s := strconv.FormatInt(v, 10)
	return attr{Key: k, Value: anyValue{IntValue: &s}}
}

func unixNano(t time.Time) string { return strconv.FormatInt(t.UnixNano(), 10) }

// stageNames are the names of the child spans of a write's stages.
var stageNames = [trace.NumStages]string{"ledger.queue", "ledger.apply", "ledger.fsync", "ledger.respond"}

// encode builds the request body for a batch of finished requests: each
// request's server span, and for a request that wrote through the ledger,
// a child span for each stage of the writer it went through, back to
// back, ending when it had the reply. It returns the body and the number
// of spans in it.
func (e *Exporter) encode(recs []trace.Record) ([]byte, int, error) {
	spans := e.spans[:0]
	for i := range recs {
		spans = appendSpans(spans, &recs[i])
	}
	e.spans = spans
	req := exportRequest{ResourceSpans: []resourceSpans{{
		Resource:   e.resource,
		ScopeSpans: []scopeSpans{{Scope: scope{Name: ScopeName, Version: e.scopeVersion}, Spans: spans}},
	}}}
	e.buf.Reset()
	if err := json.NewEncoder(&e.buf).Encode(&req); err != nil {
		return nil, len(spans), err
	}
	return e.buf.Bytes(), len(spans), nil
}

// appendSpans appends a request's server span and its stage spans.
func appendSpans(dst []span, r *trace.Record) []span {
	sp := &r.Span
	tid := sp.TraceID.String()
	server := span{TraceID: tid, SpanID: sp.SpanID.String(), TraceState: sp.State,
		Flags: uint32(sp.Flags) | flagHasIsRemote, Name: r.Method + " " + r.Route, Kind: kindServer,
		StartTimeUnixNano: unixNano(sp.Start), EndTimeUnixNano: unixNano(r.End),
		Attributes: []attr{
			strAttr("http.request.method", r.Method),
			strAttr("http.route", r.Route),
			intAttr("http.response.status_code", int64(r.Status)),
			strAttr("ledgerd.request_id", r.RequestID),
		}}
	if sp.Parent.IsValid() {
		server.ParentSpanID = sp.Parent.String()
		server.Flags |= flagIsRemote
	}
	if r.Status >= 500 {
		// A server span is an error for a 5xx only; a 4xx is the client's.
		server.Status.Code = statusCodeError
		server.Attributes = append(server.Attributes, strAttr("error.type", strconv.Itoa(r.Status)))
	}
	dst = append(dst, server)
	if !sp.Wrote {
		return dst
	}
	w := &sp.Write
	for st := range trace.NumStages {
		if st == trace.StageFsync && !w.Synced {
			continue
		}
		var id trace.SpanID
		_, _ = rand.Read(id[:])
		if !id.IsValid() {
			id[7] = 1
		}
		start := w.StageStart(st)
		dst = append(dst, span{TraceID: tid, SpanID: id.String(), ParentSpanID: server.SpanID, TraceState: sp.State,
			Flags: uint32(sp.Flags) | flagHasIsRemote, Name: stageNames[st], Kind: kindInternal,
			StartTimeUnixNano: unixNano(start), EndTimeUnixNano: unixNano(start.Add(w.D[st]))})
	}
	return dst
}
