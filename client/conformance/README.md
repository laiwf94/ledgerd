# Client conformance suite

Every ledgerd client library runs these cases. Each file in
[cases/](cases) is one case: a sequence of HTTP requests and the responses
a real ledgerd gave them, starting from an empty ledger. The same files
check both sides:

- **The server.** `go test ./client/conformance` runs every case against
  ledgerd on a fresh ledger on every build. If the server changes what it
  answers, the test fails until the fixtures are rewritten
  (`go test ./client/conformance -update`) and the diff reviewed.
- **A client.** The library's test makes, for each step, the call the
  step's `operation` names, with arguments taken from the step's request.
  It makes the call against a replay server that checks the request on the
  wire and answers with the recorded response. It then encodes the result
  again and compares it with that response, so the library neither sends
  nor drops anything it should not. [client/go](../go/conformance_test.go)
  does this with `conformance.NewReplay`; a library in another language
  can read the files directly, as described below.

## Cases

| File | What it covers |
| --- | --- |
| `auth.json` | Liveness and readiness without a key; `unauthenticated` for a missing or unknown key |
| `accounts.json` | Open, read, list with cursors and prefix, limits and their history, statements, `as_of_seq`, freeze, unfreeze and close; `already_exists`, `invalid_argument`, `not_found`, `account_frozen`, `failed_precondition`, `account_closed` |
| `transfers.json` | Idempotent replays, `idempotency_key_reused`, `limit_exceeded`, `currency_mismatch`, unbalanced postings, version preconditions, `overflow`, partial and full reversals, `invalid_state`, balancing transfers, listings and the journal |
| `holds.json` | A hold that is increased, extended and captured in part, a hold voided, and a second post or void refused |
| `batch.json` | An atomic payout batch, and a batch refused whole with each item's result |
| `monitors.json` | A balance monitor that clears and triggers, its alerts, and deleting it |
| `scheduled.json` | A transfer scheduled with a key and replayed, a past time and a missing account refused, reading, listing by state, account and page, and a cancel that is refused the second time |

The suite's tests check every step against [api/openapi.yaml](../../api/openapi.yaml).
Each operation must exist, with the step's method and path, and every
error code must be one the spec lists. Together the cases must cover every
operation tagged accounts, transfers or monitors, plus health, readiness
and the journal listing, and the error codes a client can get for its own
requests from a healthy leader.

## Format

```json
{
  "name": "holds",
  "description": "...",
  "steps": [
    {
      "name": "hold one night",
      "operation": "createTransfer",
      "request": {
        "method": "POST",
        "path": "/v1/transfers",
        "headers": {"Idempotency-Key": "hold-1"},
        "body": {"currency": "USD", "pending": true, "postings": [...]}
      },
      "response": {
        "status": 201,
        "headers": {"Content-Type": "application/json", "Ledger-Seq": "6"},
        "body": {"id": "tr_0318bc424a3e506869a1ef06", "state": "pending", ...}
      },
      "capture": {"hold": "/id"},
      "vary": ["/created_at", "/expires_at", "/id"]
    },
    {
      "name": "capture part of it",
      "operation": "postTransfer",
      "request": {"method": "POST", "path": "/v1/transfers/{{hold}}/post", "body": {"amount": 20000}},
      "response": {"status": 200, "body": {"id": "{{hold}}", "state": "posted", ...}}
    }
  ]
}
```

- **`operation`** is the `operationId` in the spec. A library maps it to
  the call it makes.
- **`request`** has `method`, `path`, an optional `query` (name to value),
  optional `headers`, an optional JSON `body`, and `auth`. `auth` is
  absent for the suite's API key as a bearer token, `"none"` for no
  `Authorization` header, or `"invalid"` for
  `Bearer conformance-invalid-token-0000`. A library under test is given
  the `Idempotency-Key` the step lists; a step that lists none lets the
  library choose its own.
- **`response`** has the `status`, the headers of `Content-Type`,
  `Idempotent-Replayed`, `Ledger-Seq`, `Retry-After` and
  `WWW-Authenticate` that the server sent, and the JSON `body`.
- **`capture`** names values of the response body for later steps:
  variable name to JSON pointer (RFC 6901).
- **`{{name}}`** in a request's path, query, headers or body, or in a
  response body, is a captured value. A string that is only `{{name}}`
  stands for the value with its JSON type; inside a longer string it
  stands for its text, as in an error message that names a transfer.
- **`vary`** lists the JSON pointers of the response body whose values
  change from one run to the next: times, request IDs and IDs the server
  generates. Compare only that the member is there with the same JSON
  type, and that it is an RFC 3339 time if the recorded value is one.

Numbers are integers in minor units. Read them as 64-bit integers, or as
arbitrary precision, never as doubles: `transfers.json` sends
9223372036854775807.

## Checking a client

For each case, start a replay of it, then for each step in order:

1. Bind the variables the earlier steps captured, using the values in
   their recorded responses.
2. Make the step's call through the library, against the replay.
3. The replay accepts the request only if it is the step's: the same
   method, path and query, the headers the step lists, the
   `Authorization` that `auth` implies, and a JSON body equal to the
   step's. The library may leave out members whose value is empty (false,
   0, "", null, [] or {}), and may send `{}` where the step has no body;
   the server reads both the same way. It answers with the recorded
   status, headers and body, variables expanded. A request that repeats
   the step just answered is answered again, so retries are allowed. Any
   other request is answered with status 418 and a body that says what
   differed.
4. Encode what the call returned (the value, or the error with its code,
   message, request ID and details) as JSON, and compare it with the
   response body. Apply `vary`. A member the library leaves out because
   its value is empty counts as equal to that empty value. Also check the
   status, the replayed flag and the journal position the library reports.

When the case ends, every step must have been requested. In Go:

```go
cases, _ := conformance.Load()
for _, c := range cases {
	p, _ := conformance.NewReplay(c, token)
	srv := httptest.NewServer(p)
	for i, s := range c.Steps {
		got := callTheLibrary(srv.URL, s, p.Vars(i)) // the result as JSON
		want, _ := p.Vars(i + 1).Expand(s.Response.Body)
		diffs := conformance.Compare(want, got, conformance.CompareOptions{Vary: s.Vary, AbsentIsZero: true})
		...
	}
	err := p.Err() // requests that did not match, steps never made
}
```

To run the cases against a server of your own, pass a fresh, empty
ledger and a key with every permission to `conformance.Target.Run`.
