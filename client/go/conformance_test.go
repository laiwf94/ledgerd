package ledgerd

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http/httptest"
	"net/url"
	"strconv"
	"strings"
	"testing"

	"github.com/laiwf94/ledgerd/client/conformance"
)

// TestConformance runs the shared client conformance suite: for every step
// of every case the client makes the typed call the step's operation names,
// against a replay that checks the request on the wire and answers with
// the recorded response. The result, encoded again, must equal that
// response, so the client neither sends nor drops anything it should not.
// Every SDK runs the same cases the same way.
func TestConformance(t *testing.T) {
	cases, err := conformance.Load()
	if err != nil {
		t.Fatal(err)
	}
	for _, cs := range cases {
		t.Run(cs.Name, func(t *testing.T) {
			p, err := conformance.NewReplay(cs, testKey)
			if err != nil {
				t.Fatal(err)
			}
			srv := httptest.NewServer(p)
			defer srv.Close()
			clients := map[string]*Client{
				conformance.AuthToken:   newTestClient(t, srv.URL, WithRetry(RetryPolicy{MaxAttempts: 1})),
				conformance.AuthNone:    newTestClient(t, srv.URL, WithToken(""), WithRetry(RetryPolicy{MaxAttempts: 1})),
				conformance.AuthInvalid: newTestClient(t, srv.URL, WithToken(conformance.InvalidToken), WithRetry(RetryPolicy{MaxAttempts: 1})),
			}
			ctx := context.Background()
			for i, s := range cs.Steps {
				got, info, err := conformanceCall(ctx, clients[s.Request.Auth], s, p.Vars(i))
				if err != nil {
					t.Fatalf("step %d (%s): %v", i, s.Name, err)
				}
				if p.Next() != i+1 {
					t.Fatalf("step %d (%s): the replay refused the request: %v", i, s.Name, p.Err())
				}
				if info.Status != s.Response.Status {
					t.Errorf("step %d (%s): status %d, want %d", i, s.Name, info.Status, s.Response.Status)
				}
				if want := s.Response.Headers["Idempotent-Replayed"] == "true"; info.Replayed != want {
					t.Errorf("step %d (%s): replayed %v, want %v", i, s.Name, info.Replayed, want)
				}
				if h, ok := s.Response.Headers["Ledger-Seq"]; ok && strconv.FormatUint(info.LedgerSeq, 10) != h {
					t.Errorf("step %d (%s): Ledger-Seq %d, want %s", i, s.Name, info.LedgerSeq, h)
				}
				want, err := p.Vars(i + 1).Expand(s.Response.Body)
				if err != nil {
					t.Fatal(err)
				}
				for _, d := range conformance.Compare(want, got, conformance.CompareOptions{Vary: s.Vary, AbsentIsZero: true}) {
					t.Errorf("step %d (%s): %s", i, s.Name, d)
				}
			}
			if err := p.Err(); err != nil {
				t.Fatal(err)
			}
		})
	}
}

// conformanceCall makes the call a step's operation names, with arguments
// taken from the step's request, and returns the result as JSON the way
// the server would have sent it: a value, or an error body.
func conformanceCall(ctx context.Context, c *Client, s *conformance.Step, vars conformance.Vars) (any, ResponseInfo, error) {
	var info ResponseInfo
	rawPath, err := vars.ExpandString(s.Request.Path)
	if err != nil {
		return nil, info, err
	}
	segs := strings.Split(rawPath, "/")
	id := ""
	if len(segs) > 3 {
		if id, err = url.PathUnescape(segs[3]); err != nil {
			return nil, info, err
		}
	}
	q := map[string]string{}
	for k, v := range s.Request.Query {
		if q[k], err = vars.ExpandString(v); err != nil {
			return nil, info, err
		}
	}
	num := func(k string) int { n, _ := strconv.Atoi(q[k]); return n }
	unum := func(k string) uint64 { n, _ := strconv.ParseUint(q[k], 10, 64); return n }
	opts := []CallOption{WithResponseInfo(&info)}
	if key, ok := s.Request.Headers["Idempotency-Key"]; ok {
		k, err := vars.ExpandString(key)
		if err != nil {
			return nil, info, err
		}
		opts = append(opts, WithIdempotencyKey(k))
	}
	var body []byte
	if s.Request.Body != nil {
		b, err := vars.Expand(s.Request.Body)
		if err != nil {
			return nil, info, err
		}
		if body, err = json.Marshal(b); err != nil {
			return nil, info, err
		}
	}
	// decode reads the request body into the client's request type,
	// strictly: a fixture member the type lacks is a gap in the client.
	decode := func(v any) error {
		if body == nil {
			return nil
		}
		dec := json.NewDecoder(strings.NewReader(string(body)))
		dec.DisallowUnknownFields()
		return dec.Decode(v)
	}
	var out any
	switch s.Operation {
	case "getHealth":
		out, err = c.Health(ctx, opts...)
	case "getReadiness":
		out, err = c.Ready(ctx, opts...)
	case "createAccount":
		var a AccountRequest
		if err := decode(&a); err != nil {
			return nil, info, err
		}
		out, err = c.CreateAccount(ctx, a, opts...)
	case "listAccounts":
		out, err = c.ListAccounts(ctx, ListAccountsParams{Currency: q["currency"], Prefix: q["prefix"],
			Limit: num("limit"), Cursor: q["cursor"]}, opts...)
	case "getAccount":
		if _, ok := q["as_of_seq"]; ok {
			out, err = c.GetAccountAsOf(ctx, id, unum("as_of_seq"), opts...)
		} else {
			out, err = c.GetAccount(ctx, id, opts...)
		}
	case "getStatement":
		out, err = c.Statement(ctx, id, StatementParams{AfterSeq: unum("after_seq"), Limit: num("limit")}, opts...)
	case "freezeAccount", "unfreezeAccount", "closeAccount":
		var r statusRequest
		if err := decode(&r); err != nil {
			return nil, info, err
		}
		f := map[string]func(context.Context, string, string, ...CallOption) (*Account, error){
			"freezeAccount": c.FreezeAccount, "unfreezeAccount": c.UnfreezeAccount, "closeAccount": c.CloseAccount}[s.Operation]
		out, err = f(ctx, id, r.Reason, opts...)
	case "setLimit":
		var l LimitRequest
		if err := decode(&l); err != nil {
			return nil, info, err
		}
		out, err = c.SetLimit(ctx, id, l, opts...)
	case "getLimits":
		out, err = c.Limits(ctx, id, opts...)
	case "createTransfer":
		var tr TransferRequest
		if err := decode(&tr); err != nil {
			return nil, info, err
		}
		out, err = c.CreateTransfer(ctx, tr, opts...)
	case "createTransferBatch":
		var b batchRequest
		if err := decode(&b); err != nil {
			return nil, info, err
		}
		var items []BatchItem
		if items, err = c.CreateTransferBatch(ctx, b.Transfers, opts...); err == nil {
			out = batchResult{Results: items}
		}
	case "listTransfers":
		out, err = c.ListTransfers(ctx, ListTransfersParams{Account: q["account"], State: q["state"], Currency: q["currency"],
			Reference: q["reference"], Order: q["order"], Limit: num("limit"), Cursor: q["cursor"]}, opts...)
	case "getTransfer":
		out, err = c.GetTransfer(ctx, id, opts...)
	case "postTransfer":
		var a *Amounts
		if body != nil {
			a = new(Amounts)
			if err := decode(a); err != nil {
				return nil, info, err
			}
		}
		out, err = c.PostTransfer(ctx, id, a, opts...)
	case "voidTransfer":
		out, err = c.VoidTransfer(ctx, id, opts...)
	case "increaseTransfer":
		var a Amounts
		if err := decode(&a); err != nil {
			return nil, info, err
		}
		out, err = c.IncreaseTransfer(ctx, id, a, opts...)
	case "extendTransfer":
		var e extendRequest
		if err := decode(&e); err != nil {
			return nil, info, err
		}
		out, err = c.ExtendTransfer(ctx, id, e.TimeoutSeconds, opts...)
	case "reverseTransfer":
		var r *ReverseRequest
		if body != nil {
			r = new(ReverseRequest)
			if err := decode(r); err != nil {
				return nil, info, err
			}
		}
		out, err = c.ReverseTransfer(ctx, id, r, opts...)
	case "listEntries":
		var kinds []string
		if q["kind"] != "" {
			kinds = strings.Split(q["kind"], ",")
		}
		out, err = c.ListEntries(ctx, EntryFilter{AfterSeq: unum("after_seq"), Account: q["account"], Kinds: kinds,
			Currency: q["currency"], Alerts: q["alerts"], AlertMonitor: q["alert_monitor"], AlertAccount: q["alert_account"]},
			num("limit"), opts...)
	case "createMonitor":
		var m MonitorRequest
		if err := decode(&m); err != nil {
			return nil, info, err
		}
		out, err = c.CreateMonitor(ctx, m, opts...)
	case "listMonitors":
		out, err = c.ListMonitors(ctx, q["account"], opts...)
	case "getMonitor":
		out, err = c.GetMonitor(ctx, id, opts...)
	case "deleteMonitor":
		out, err = c.DeleteMonitor(ctx, id, opts...)
	case "scheduleTransfer":
		var sr ScheduleRequest
		if err := decode(&sr); err != nil {
			return nil, info, err
		}
		out, err = c.ScheduleTransfer(ctx, sr, opts...)
	case "getScheduledTransfer":
		out, err = c.GetScheduledTransfer(ctx, id, opts...)
	case "listScheduledTransfers":
		out, err = c.ListScheduledTransfers(ctx, ListScheduledTransfersParams{State: q["state"], Account: q["account"],
			After: unum("after"), Limit: num("limit")}, opts...)
	case "cancelScheduledTransfer":
		var cb struct {
			Reason string `json:"reason"`
		}
		if err := decode(&cb); err != nil {
			return nil, info, err
		}
		out, err = c.CancelScheduledTransfer(ctx, id, cb.Reason, opts...)
	case "listAlerts":
		out, err = c.ListAlerts(ctx, ListAlertsParams{AfterSeq: unum("after_seq"), Monitor: q["monitor"],
			Account: q["account"], Limit: num("limit")}, opts...)
	default:
		return nil, info, fmt.Errorf("the client has no call for operation %s", s.Operation)
	}
	if err != nil {
		var e *Error
		if !errors.As(err, &e) {
			return nil, info, err
		}
		// An error answer: the client keeps its status, its body and, for
		// a batch, every transfer's result.
		info.Status, info.Replayed = e.Status, e.Replayed
		wire := map[string]any{"error": e}
		if e.Results != nil {
			wire["results"] = e.Results
		}
		out = wire
	}
	b, err := json.Marshal(out)
	if err != nil {
		return nil, info, err
	}
	got, err := conformance.Decode(b)
	return got, info, err
}
