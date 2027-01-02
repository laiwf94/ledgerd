# ledgerd

A double-entry payments ledger that runs as an HTTP service. Every movement
of money is a balanced journal entry that is never edited, and a crash at
any moment loses nothing that was acknowledged.

Written in Go with the standard library only (no third-party dependencies);
runs on Linux and macOS.

```console
$ curl -s localhost:8080/v1/transfers -H "$AUTH" -H 'Content-Type: application/json' \
    -H 'Idempotency-Key: order-1042' -d '{
      "currency": "USD", "pending": true, "timeout_seconds": 604800, "reference": "order-1042",
      "postings": [
        {"account": "alice", "direction": "debit",  "amount": 5000},
        {"account": "shop",  "direction": "credit", "amount": 4850},
        {"account": "fees",  "direction": "credit", "amount": 150}]}'
{"id":"tr_2f6c...","state":"pending","currency":"USD","postings":[...],"expires_at":"...","entries":[{"seq":7,"kind":"pending"}]}

$ curl -s localhost:8080/v1/accounts/alice -H "$AUTH"
{"id":"alice","currency":"USD","exponent":2,"normal_balance":"credit","non_negative":true,"version":2,
 "balance":{"debits_posted":0,"credits_posted":10000,"debits_pending":5000,"credits_pending":0,
            "posted":10000,"pending":-5000,"available":5000},"as_of_seq":7, ...}
```

## Accounts and transfers

Accounts have an ISO 4217 currency, a normal balance side (debit for assets
like cash at the bank, credit for wallets and revenue) and optional limits:
`non_negative` for a wallet that can't be overdrawn, `non_positive` for its
mirror. Those are the opening values of two balance limits that can be
changed at any time as amounts: an overdraft limit (how far below zero the
available balance may go) and a credit limit (how high the balance may go),
each logged with the journal sequence it takes effect at and kept in a
history. Each account reports a posted, pending and available balance, now or
as of any point in the journal, plus a paged statement with running balances.
An account can be frozen, which stops money moving through it while its
existing holds can still be voided or expire, unfrozen again, or closed once
its balance is zero and it holds no reservations; a closed account takes no
more entries.

Accounts can form a chart of accounts. An account may have a `type`
(`asset`, `liability`, `equity`, `revenue` or `expense`, which implies the
normal balance unless one is given, as for a contra account), a `code` no
other account has, such as `1100`, and a `parent` in the same currency.
A child takes its parent's type, and a chart is at most 8 levels deep. An
account with children reports `children` and a `rollup`: the balance of
the account and all its descendants together, kept up to date by every
entry rather than summed when read, and available as of any point in the
journal too. `GET /v1/accounts?parent=cash`, `?type=asset` and
`?code=1100` list the chart. See
[the chart of accounts](docs/DESIGN.md#the-chart-of-accounts).

Every entry has an `effective_at` time and a `value_date`, by default when
it is recorded and that time's UTC day. A single-phase transfer or a
reversal may give either, to book late what happened earlier or to
forward-date it. `POST /v1/periods/close {"through":"2027-01-31"}` closes
every value date through a day that has ended, and periods close only
forward; from then on an entry dated into a closed period is refused with
`period_closed`, or, with `"next_open_period": true`, moved to the first
open day with the date it asked for kept in `adjusted_from`, so a closed
period never changes. Balances are bi-temporal: `GET /v1/accounts/{id}`
takes `as_of_seq` or `recorded_at` for what the ledger held at a point,
and `effective_at` to count only the entries effective by a time, so
`?recorded_at=2027-01-31T23:59:59Z&effective_at=2027-01-15` is "what we
believed at month end the balance was on the 15th". See
[accounting periods and value dates](docs/DESIGN.md#accounting-periods-and-value-dates).

The books come straight from the journal. `GET /v1/reports/trial-balance`
lists every account's posted debits and credits before a period, in it and
through its end, in chart order with roll-ups, and its closing balance in
the debit or the credit column, with totals per currency that balance for
the whole ledger. `GET /v1/reports/balance-sheet` gives assets,
liabilities, equity and unclosed earnings at the end of a day, and
`GET /v1/reports/income-statement` revenue, expenses and net income for a
period. Each takes `from` and `to` (value dates, inclusive), `branch` (an
account and its descendants), `currency`, `as_of_seq` and `include_zero`,
and says `closed` when its days are all in closed periods, so its figures
are final. A year of a million entries folds in about 16 ms. See
[trial balance and financial statements](docs/DESIGN.md#trial-balance-and-financial-statements).

Any report can be exported for a run of calendar periods (a trial balance
for each month of the year, the balance sheet at each quarter end) as CSV
or JSON, with a header listing the periods, a header per period saying
whether it is closed, and a manifest whose SHA-256 digest of the file is
signed with the server's Ed25519 export key (`internal/ledger/reports`).
The journal is folded once for all the periods: twelve monthly trial
balances of 10 million entries export in 0.22 s. `cmd/ledgerverify`, a
small standalone binary, checks a report or journal export offline: the
digest, the signature, the periods, and that every total, roll-up and
closing balance adds up. See
[report exports](docs/DESIGN.md#report-exports).

A transfer can be scheduled: `POST /v1/scheduled-transfers
{"execute_at":"2027-02-01T00:00:00Z","transfer":{...}}` checks the
transfer as `POST /v1/transfers` would and stores it, and the writer
creates it at its time, under the schedule's ID, exactly once across
restarts: each run is a log record, and a schedule that fell due while
the server was down runs when it comes back. A run the rules refuse fails
the schedule with the error. `POST /v1/scheduled-transfers/{id}/cancel`
takes one back before it runs. See
[scheduled transfers](docs/DESIGN.md#scheduled-transfers).

A transfer has 2 to 64 postings in one currency (or two, for a conversion), debits must equal credits in each,
and either every posting applies or none does. Amounts are `int64` minor
units and every addition is overflow-checked; there is no floating point
anywhere. A transfer can be pending: it reserves funds until it is posted
(all of it or part, as with a card capture), voided, or times out. Nothing
in the journal is ever edited. A refund is a reversal entry linked to the
original, and you can reverse part of a transfer as many times as there is
something left to send back.

Up to 8,190 transfers can be sent as one atomic batch, such as a
marketplace payout split between sellers and fees. They run in order, each
seeing the effects of the ones before it, and are written as one log record
with one fsync: all of them happen or none does. If one is refused, the
response names it and gives its error, and every other transfer is reported
as not applied.

A transfer with `"balance_debit": true` or `"balance_credit": true` is a
balancing transfer: it moves the lesser of the amount asked for and what
the debit (or credit) account can take without crossing its limits, a limit
that is not set counting as zero. A sweep of "everything up to 1,000" moves
what is there, a loan repayment stops at what is owed, and the response's
`balancing` gives `requested_amount` and the `amount` that moved.

A hold can grow while it is open, as when a hotel adds a night to a card
hold, and its timeout can move later. Each change is checked against the
limits like a new hold, logged, and listed in the transfer's `entries`
(`increase_pending`, `extend_pending`); an extension moves no money, so
balances and versions stay as they are.

A currency conversion is one transfer with postings in two currencies, so a
crash can never split it. It balances in each currency on its own and
carries an `fx` block (`rate` as a decimal string, `source`, `quoted_at`),
stored with its journal entry. The conversion goes through exchange
accounts (opened with `"exchange": true`, one per currency), and the rate
is checked exactly against what they move, rounded either way to a minor
unit, so fees and spreads can sit on other accounts in the same entry. See
[multi-currency transfers](docs/DESIGN.md#multi-currency-transfers).

## Retries, crashes and audits

Retries are safe. An `Idempotency-Key` gets you Stripe's behaviour: the same
request returns the original result, errors included; a different request
under the same key is refused; a duplicate that arrives mid-flight waits for
the first. The transfer and its key are written in the same log record, so
neither can survive a crash without the other. For read-then-write logic, a
transfer can require that an account's version or balance hasn't changed.

Storage is a checksummed command log, fsynced before anything is
acknowledged. Each record carries the SHA-256 of the record before it, so
changing any record, even with a recomputed checksum, breaks the next
record's link and stops startup, and every snapshot stores the hash of its
own log record. The log is split into fixed-size segments; a full one is
sealed with a checksummed footer, and segments that only hold records
already in a kept snapshot are deleted. On Linux the segment taking appends is
preallocated and synced with fdatasync, so a flush writes data only (44 µs
instead of 77 µs on an ext4 VM); macOS keeps F_FULLFSYNC. Concurrent transfers share one fsync (group commit), a torn
tail is dropped on recovery, and the tests cut the log at every byte to
prove it. If the disk returns an error the service stops taking writes
rather than guess. Periodic checksummed snapshots let a restart load the
state and replay only the log written since: a million-entry ledger opens in
2.5 s instead of 9.4 s.

Reconciliation takes a bank or processor statement, as CSV or as an ISO
20022 camt.053 file, and reports what
matched, what matched by reference but with a different amount, and what is
missing on either side. One statement line can match a payout batch: the
set of movements that carry its reference, or that fall in its date window,
and sum to it exactly, found by a bounded subset-sum search that proposes a
batch only when exactly one set fits. With a tolerance (an amount, a
percentage of the line, or both), fees and rounding become labelled
near-matches that record the difference, proposed only when the line and
the movement are each other's only candidate. A run can be saved in the log, listed, and reviewed
match by match (confirm or reopen); the ledger checks every saved run
against the journal before it accepts it. Open breaks are reported by age
(0-2, 3-7, 8-30 and over 30 days), with a Prometheus gauge per bucket. An invariant checker (debits equal credits per
currency, every balance equals the fold of its entries, limits hold,
reservations match open pending transfers) runs at startup and on demand;
it checks a frozen copy-on-write view of the ledger, so commits keep going
while it scans.
`ledgerd verify` checks a stopped server's data directory offline: every
checksum in every segment and snapshot, every link of the hash chain,
segment continuity, every invariant, and that replaying the log reproduces
each snapshot exactly and its record hashes to the chain head the snapshot
holds. It prints the chain head, which an operator can keep elsewhere. It exits 0 for
sound, 1 for damaged and 2 for repairable (a normal start fixes it without
losing an acknowledged write).

The HTTP layer checks API keys in constant time, limits each key to its
permissions and account prefixes, rejects loose JSON, bounds
every size and wait, and emits JSON logs with request IDs and Prometheus
metrics.

### Where a write spends its time

Every request joins the caller's W3C trace when it sends a `traceparent`
header, or starts a new trace when it does not, and its log line names it
(`trace_id`, `span_id`, and `parent_span_id` for a continued trace). A
request that wrote through the ledger also logs how long its write spent in
each stage of the writer: `queue_ms` (waiting for the writer to take its
batch), `apply_ms` (running the batch against the state), `fsync_ms`
(writing and syncing the log) and `respond_ms` (publishing the batch and
handing back the reply).

```json
{"msg":"request","route":"/v1/transfers","status":201,"duration_ms":2.71,"trace_id":"4bf92f3577b34da6a3ce929d0e0e4736","span_id":"9b1c2d0e5f6a7b8c","parent_span_id":"00f067aa0ba902b7","queue_ms":0.912,"apply_ms":0.004,"fsync_ms":1.48,"respond_ms":0.019}
```

The same stages are the histogram `ledgerd_write_stage_seconds{stage=...}`.
A scrape that asks for OpenMetrics (`Accept: application/openmetrics-text`,
which Prometheus sends with `--enable-feature=exemplar-storage`) gets each
latency bucket's newest exemplar from a sampled trace (`traceparent` flags
`01`), so a slow bucket links to a trace that shows the slow write:

```text
ledgerd_write_stage_seconds_bucket{stage="fsync",le="0.005"} 1734 # {trace_id="4bf92f3577b34da6a3ce929d0e0e4736",span_id="9b1c2d0e5f6a7b8c"} 0.00148 1798163200.123
```

Sampled requests can also be sent to an OpenTelemetry collector as traces,
over OTLP/HTTP with JSON bodies. Each request is a server span named for
its route (`POST /v1/transfers`), with its method, route, status and request
ID, under the caller's span when it sent a `traceparent`; a write adds a
child span for each stage it went through (`ledger.queue`, `ledger.apply`,
`ledger.fsync`, `ledger.respond`), so the trace shows where its time went.

```console
LEDGERD_OTLP_ENDPOINT=http://collector:4318/v1/traces \
LEDGERD_TRACE_SAMPLE=0.01 \
ledgerd
```

A request continuing a caller's trace is sampled when the caller sampled it
(`traceparent` flags `01`); `LEDGERD_TRACE_SAMPLE` picks the fraction of the
traces that start at ledgerd (default 0), from the trace ID as
OpenTelemetry's ratio sampler does. `LEDGERD_OTLP_HEADERS` adds headers to
every export, such as `Authorization=Bearer%20<token>` (values
percent-encoded; https, or plain http to a loopback collector). Spans wait
in a bounded queue and go out in batches every second; a collector that is
slow or down never slows a request: when the queue is full spans are
dropped and counted in `ledgerd_otlp_spans_dropped_total{reason=...}`, and
a refused batch is retried with backoff, honouring `Retry-After`. Spans
still queued at shutdown are sent before the process exits.

### A monitoring stack

[deploy/monitoring](deploy/monitoring) runs a leader and a follower with
Prometheus, Grafana and Jaeger, and a client writing 200 transfers a
second:

```console
docker compose -f deploy/monitoring/compose.yml up -d --build
```

Grafana (http://127.0.0.1:3000) opens on the `ledgerd` dashboard:
requests and their p99 by route, each stage of the write path with
exemplars that open the trace in Jaeger, commands, group commit, storage,
snapshots and backups, replication lag and throughput, webhooks, entry
streams, trace export, rate limits, API key expiry, aged reconciliation
breaks, and what the process costs (resident memory, Go heap, CPU,
goroutines). Prometheus scrapes with a read-only key and loads
[ledgerd.rules.yml](deploy/monitoring/prometheus/ledgerd.rules.yml) and
[replication.rules.yml](deploy/monitoring/prometheus/replication.rules.yml):
recording rules for the dashboard, and alerts labelled `page`, `warn` or
`info` for a server that is down or fenced, 5xx above 1%, slow fsyncs,
writes queueing, refusals at a cap, failed snapshots, failed or missing
backups, webhook dead letters and backlog, dropped spans, keys about to
expire, rate-limited clients, slow stream consumers, breaks over 30 days
old, and a lagging follower. The files work without Compose too: point
`prometheus.yml`'s targets at your servers and import the dashboard JSON.

`/metrics` also exposes `process_start_time_seconds`,
`process_cpu_seconds_total`, `process_resident_memory_bytes` (Linux),
`go_goroutines`, `go_memstats_heap_inuse_bytes`, `go_memstats_sys_bytes` and
`go_gc_cycles_total`, under the names Prometheus' client libraries use, read
at scrape time without stopping the world.
`cmd/ledgerd/monitoring_test.go` checks that every metric and label value
the rules and the dashboard name is exposed by a running leader or
follower, `promtool test rules` runs the alerts' unit tests, and
`deploy/monitoring/check.sh` (CI's `monitoring-stack` job) starts the
stack and checks it end to end.

## Getting started

```console
$ export LEDGERD_API_KEYS=local-dev-key-0123456
$ LEDGERD_DATA_DIR=./data go run ./cmd/ledgerd    # omit LEDGERD_DATA_DIR to keep everything in memory
$ ./examples/demo.sh                              # card payment, refund, retry, overdraft, reconciliation,
                                                  # then open, fund, freeze, list, raise a limit, close,
                                                  # then a camt.053 payout statement with fees: batch,
                                                  # near-match, review, aging, closing the break,
                                                  # then the wallet example on the Go client
```

Or with Docker (data in a volume; set an admin token, since requests from the
host do not arrive on the container's loopback):

```console
$ docker build -t ledgerd .
$ docker run -p 8080:8080 -v ledgerd-data:/data -e LEDGERD_API_KEYS=local-dev-key-0123456 \
    -e LEDGERD_ADMIN_TOKEN=local-admin-token-0123 ledgerd
$ LEDGERD_ADMIN_TOKEN=local-admin-token-0123 ./examples/demo.sh
```

Step 16 of the demo runs [`examples/wallet`](examples/wallet/main.go) with
`go run` (or `LEDGERD_WALLET`, a built copy), and skip it without Go. Its
webhook receiver listens on loopback. A server in a container reaches it
on the host after `--add-host=host.docker.internal:host-gateway` on
`docker run` and
`LEDGERD_WALLET_LISTEN=0.0.0.0:9090 LEDGERD_WALLET_HOOK_URL=http://host.docker.internal:9090/hook`
for the demo.

To check a data directory while the server is stopped (a backup or a copy works too):

```console
$ go run ./cmd/ledgerd verify ./data          # or -json for the full report
```

To move or restore a server, copy its whole data directory while no server
has it open (after a stop, or after the process or machine died), run
`ledgerd verify` on the copy (0 or 2 means every acknowledged write is
there) and start `ledgerd` on it. Clients then retry unanswered requests
with the same `Idempotency-Key`. A running server's directory is not a
consistent copy. The file formats are documented in
[docs/DESIGN.md](docs/DESIGN.md#on-disk-formats).

To back up a running server, start it with `LEDGERD_BACKUP_DIR` (an
absolute directory outside the data directory, created at start if it does
not exist) and ask for a backup:

```console
$ curl -s -X POST localhost:8080/v1/admin/backup -H "$ADMIN" -d '{"name":"nightly-1"}'
{"name":"nightly-1","path":"/backups/nightly-1","duration_ms":41,"manifest":{"format":"ledgerd-backup 1",...}}
$ go run ./cmd/ledgerd verify /backups/nightly-1
```

Writes go on while it runs. A leader first takes a fresh snapshot; the
backup is that snapshot and the log segments from the one holding its
record to the end of the log, copied byte for byte and laid out as a data
directory, with `backup.json` listing every file's length, CRC-32C and
SHA-256. It is written under a hidden name and renamed once complete, so a
directory with the backup's name is a finished backup; `ledgerd verify`
checks it like any data directory. A follower can be backed up the same
way, taking the load off the leader. See
[docs/DESIGN.md](docs/DESIGN.md#online-backups).

To keep backups off the machine, also set `LEDGERD_BACKUP_URL` to an
http or https base URL: each backup is staged under `LEDGERD_BACKUP_DIR`,
then every file is uploaded with PUT to `<url>/<name>/<path>`,
`backup.json` last, and the staged copy removed.

```console
$ LEDGERD_BACKUP_DIR=/var/tmp/ledgerd-staging LEDGERD_BACKUP_URL=https://store.example/ledgerd \
  LEDGERD_BACKUP_TOKEN=... ledgerd
```

Each request carries the file's SHA-256 as an RFC 9530 `Repr-Digest` and
its body's as `Content-Digest`; failures that may pass are retried with
backoff, and files larger than `LEDGERD_BACKUP_CHUNK` (8 MiB) are sent in
chunks with `Content-Range`, so an interrupted upload resumes from what
the receiver holds. `LEDGERD_BACKUP_CHUNK=0` sends each file in one PUT
for servers without range support. See
[docs/DESIGN.md](docs/DESIGN.md#backup-targets).

To restore, build a new data directory from a backup at a point in time
and start a server on it:

```console
$ ledgerd restore -to-seq 48211 /backups /var/lib/ledgerd-restored
$ ledgerd restore -to-time 2027-01-02T15:04:05Z /backups/nightly-1 /var/lib/ledgerd-restored
```

`-to-seq` is a log record, the `Ledger-Seq` a write answered with;
`-to-time` keeps every record written at or before the time; with neither,
the newest point. The source is one backup or a directory of them, from
which the backup that reaches the point with the least to replay is used.
Every file is checked against `backup.json`, and the new directory is
verified and kept only when sound. A backup restores to any record from its
snapshot's to its last. To check a restore against a server that is still
running, read an account on the restored server, then read it on the live
one with `?as_of_seq=` set to the `as_of_seq` the restored server answered
with: the balances, version, status and limits match. See
[docs/DESIGN.md](docs/DESIGN.md#point-in-time-restore).

To run a read-only follower, point it at the leader with an unscoped key
that has the `admin` permission there:

```console
$ LEDGERD_DATA_DIR=./follower LEDGERD_ADDR=:8081 LEDGERD_FOLLOW=http://localhost:8080 \
    LEDGERD_FOLLOW_KEY=local-dev-key-0123456 go run ./cmd/ledgerd
```

It copies the leader's log byte for byte, serves every read endpoint and
the invariant checker, refuses writes with 421 `read_only`, writes its own
snapshots where the leader does and resumes from its own log after a
restart. `/readyz` reports `"role": "follower"`. When the leader no longer
holds the log segment the follower's copy continues in (a new follower of a
leader that has dropped old segments, or one that fell behind), the
follower seeds itself from the leader's newest snapshot and the log from
there on, checks the copy by recovering it, and only then replaces its own;
a follower that falls behind while running closes and does this in place.
See
[docs/DESIGN.md](docs/DESIGN.md#following-the-leader).

Every authenticated response carries `Ledger-Seq`, the log position the
server's state reflects. To read your own write from a follower, pass the
write's `Ledger-Seq` as `min_seq` on any read: the follower waits until it
has applied that record, up to `LEDGERD_READ_WAIT` (default 2s), or answers
503 `lagging` with how many records it is short. Positions count log
records, so they also cover writes that add no journal entry, such as
opening an account. See
[docs/DESIGN.md](docs/DESIGN.md#reading-your-writes-from-a-follower).

A follower measures its lag from the leader's position in every answer:
`ledgerd_follower_lag_records` (records short of the leader),
`ledgerd_follower_lag_seconds` (seconds since it last held everything the
leader had; about one poll interval when keeping up, and growing while the
leader does not answer) and `ledgerd_follower_leader_seq`, gone once the
follower is promoted. `ledgerd_follower_apply_seconds` times each piece of
shipped log it makes durable and applies, and the
`ledgerd_follower_{records,bytes}_applied_total` and leader-side
`ledgerd_replication_shipped_bytes_total` counters give shipping
throughput. [deploy/monitoring/prometheus/replication.rules.yml](deploy/monitoring/prometheus/replication.rules.yml)
has recording rules for the throughput and alerts for a lagging follower,
failing fetches, slow applies and reads answered `lagging`. See
[docs/DESIGN.md](docs/DESIGN.md#replication-lag).

To replace a leader, promote a follower:

```console
$ curl -s -X POST localhost:8081/v1/admin/promote -H "$ADMIN"
{"role":"leader","epoch":1,"seq":4212,"old_leader":{"url":"http://localhost:8080","fenced":true,"caught_up":true,"records_copied":37}}
```

The follower stops copying and first tells the old leader the new epoch
(`POST /v1/replication/fence` with the follow key); the old leader writes
it to `FENCE` in its data directory and from then on refuses every write
with 421 `fenced`, also after a restart, while `/readyz` answers 503
`fenced`. The follower then copies the rest of the fenced leader's log
(`caught_up`, `records_copied`), so every write the old leader
acknowledged is on the new leader, appends an epoch record one past any
epoch it has seen and takes writes from then on, webhooks included. An old
leader that cannot be reached is reported with `error`, and the follower is
promoted with what it copied: writes the old leader acknowledged after that
are not on the new leader. The old leader fences itself when the first
replication request carrying the new epoch (`Ledger-Epoch`) reaches it, or
when the call is made by hand; until then, keep clients away from it. Remove `LEDGERD_FOLLOW` from the promoted server's
configuration before it restarts, and point the other followers at it.
See [docs/DESIGN.md](docs/DESIGN.md#promoting-a-follower-and-fencing-the-old-leader).

To try this on one machine, [examples/replication](examples/replication)
has a leader and two followers in Docker Compose (`node1` leads, `node2`
and `node3` follow it; `NODEn_FOLLOWS` sets whom each node follows, empty
for a leader) and a failover drill that runs against them:

```console
$ examples/replication/drill.sh        # KEEP=1 leaves the cluster running
```

It writes through `node1` and reads each write back from both followers
with `min_seq`, promotes `node2` while a client is writing to `node1`, and
checks that every write `node1` acknowledged is on `node2` (a retry with
the same `Idempotency-Key` replays it) and that `node1` refuses writes with
421 `fenced`, also after a restart. It then rebuilds the cluster around
`node2` as described above: `node3` is pointed at it, `node1` rejoins as
its follower, and `node2` restarts without `LEDGERD_FOLLOW`. Finally all
three must hold the same log, chain head and balances, pass the invariant
checker and pass `ledgerd verify` once stopped. CI runs the drill on every
push. See [docs/DESIGN.md](docs/DESIGN.md#the-compose-drill).

Configuration is environment variables, listed in
[cmd/ledgerd/main.go](cmd/ledgerd/main.go).

## Endpoints

All `/v1` endpoints take `Authorization: Bearer <key>`. Write endpoints take
JSON bodies and an optional `Idempotency-Key` header.

[api/openapi.yaml](api/openapi.yaml) describes every endpoint, field,
query parameter and error code in OpenAPI 3.1. A test holds it to the
server, so it cannot fall behind ([docs/DESIGN.md](docs/DESIGN.md#the-openapi-contract)).

### Go client

[client/go](client/go) is a typed client for every endpoint, with no
dependencies beyond the standard library:

```go
import ledgerd "github.com/laiwf94/ledgerd/client/go"

c, _ := ledgerd.New("http://localhost:8080", ledgerd.WithToken(key), ledgerd.WithReadYourWrites())
t, err := c.CreateTransfer(ctx, ledgerd.Move("USD", "cash", "alice", 5000))
if ledgerd.IsCode(err, ledgerd.CodeLimitExceeded) { /* refused, and stays refused on retry */ }
for a, err := range c.AllAccounts(ctx, ledgerd.ListAccountsParams{Prefix: "wallet:"}) { ... }
```

Every keyed write gets a generated `Idempotency-Key` (or the caller's,
with `WithIdempotencyKey`) that every attempt reuses, so a lost answer, a
timeout or a 5xx is retried without making a transfer twice. Reads are
retried the same way; the webhook, replication and admin writes only when
they cannot have run. Retries back off exponentially with jitter, wait at
least as long as `Retry-After` and stop at the context's deadline (30 s
for a call without one). `StreamEntries` follows the live journal and
reconnects with `Last-Event-ID`. Errors are `*ledgerd.Error` with the
code, request ID and details such as a batch's item and results. Contract
tests run it against a real server with the first answer to every request
lost on the way back ([docs/DESIGN.md](docs/DESIGN.md#the-go-client)).

### Client conformance suite

[client/conformance](client/conformance) holds the cases every client
library runs: JSON files of requests and the responses a real server gave
them, step by step from an empty ledger. They cover accounts, transfers,
holds, batches, monitors, authentication and the common error codes. The
suite's tests run every case against ledgerd on each build, so the
fixtures cannot drift from the server. A library runs the same cases
against a replay server, which checks each request on the wire and
answers with the recorded response; the Go client passes them all. The
format is documented for libraries in other languages
([client/conformance/README.md](client/conformance/README.md)).

### ledgerctl

[cmd/ledgerctl](cmd/ledgerctl) is the command line for operators, built on
the Go client. It covers accounts, transfers, statements, reconciliation,
accounting periods, scheduled transfers, backups, replication (segments, fencing, promotion) and verification. It
prints tables, or the API's JSON with `-o json`:

```sh
go install github.com/laiwf94/ledgerd/cmd/ledgerctl@latest
export LEDGERD_URL=http://localhost:8080 LEDGERD_TOKEN=$KEY

ledgerctl accounts create cash -currency USD -normal debit
ledgerctl accounts create alice -currency USD -normal credit -meta tier=gold
ledgerctl accounts create assets -currency USD -type asset -code 1000
ledgerctl accounts create bank -currency USD -parent assets -code 1100
ledgerctl transfers create -from cash -to alice -amount 5000 -currency USD -key topup-42
ledgerctl transfers create -from alice -to cash -amount 900 -currency USD -pending -hold-timeout 10m
ledgerctl transfers post tr_... -amount 700
ledgerctl transfers create -from cash -to alice -amount 120 -currency USD -effective-at 2027-01-30T16:00:00Z
ledgerctl periods close -through 2027-01-31 -reason "January"
ledgerctl schedules create -at 2027-02-01 -from alice -to cash -amount 900 -currency USD -reference rent
ledgerctl schedules list -state scheduled
ledgerctl accounts get alice -effective-at 2027-01-31 -recorded-at 2027-02-03
ledgerctl reports trial-balance -from 2027-01-01 -to 2027-01-31
ledgerctl reports balance-sheet -to 2027-01-31 -branch assets
ledgerctl accounts statement alice -all
ledgerctl recon run alice -file bank.csv -save -id march
ledgerctl recon confirm march -all -note "checked"
ledgerctl backup -name nightly
ledgerctl export -file journal.ndjson     # written only if it verifies against the server's key
ledgerctl verify                          # every invariant, recomputed on the server
ledgerctl -server http://follower:8080 replication promote
ledgerctl -server http://old-leader:8080 replication fence -epoch 1
```

Writes take `-key` to choose the `Idempotency-Key`, so running a command
again after the process itself was lost moves money once. Amounts are
integers in the minor unit. Exit status: 0 done, 1 refused by the server
or a check failed (`verify`, a refused batch, a fenced `status`), 2 bad
usage, 3 no answer from the API. `ledgerctl help` lists every command
([docs/DESIGN.md](docs/DESIGN.md#the-command-line)).

### API keys and scopes

Keys in `LEDGERD_API_KEYS` can do everything. For anything narrower, put
keys in a JSON file named by `LEDGERD_KEY_FILE` (either or both may be set):

```json
{"keys": [
  {"id": "ops",     "secret": "...", "permissions": ["read", "write", "reconcile", "admin"]},
  {"id": "reports", "secret": "...", "permissions": ["read"], "accounts": ["merchant:42:", "fees:42"]}
]}
```

Each route needs one permission: `read` for every `GET` except webhooks and log shipping,
`write` for accounts, limits, transfers and balance monitors, `reconcile` for
`.../reconcile` and confirming or reopening matches, and `admin` for
webhooks, log shipping and, without `LEDGERD_ADMIN_TOKEN`, `/v1/admin` from loopback. A key
without the permission gets 403 `permission_denied`. `accounts`, when given,
are ID prefixes: every account a request reads or changes, including every
posting and precondition of a transfer or batch, must begin with one of
them, or the request gets 403 before the ledger sees it. A scoped key must
narrow listings and feeds to its accounts (`?prefix=` on `GET /v1/accounts`,
`?account=` on transfers, entries, the stream, monitors, alerts and
reconciliations, and `alert_account=` with `alerts=`); a transfer, monitor or
run outside its scope answers 404 as if it did not exist; and the metrics,
the export, webhooks and `/v1/admin`, which cover every account, need a
key without prefixes. Request logs name the key by `id`, never its secret.
The file is strict JSON (an unknown field such as a misspelt `acounts` stops the server
from starting); secrets are at least 16 characters and distinct; at most
1,000 keys of 64 prefixes each.

The server only needs each secret's SHA-256, so the file can hold that
instead: give `"secret_sha256": "<64 hex digits>"` in place of `"secret"`,
and whoever reads the file or a backup of it still cannot call the API.
`ledgerd key-hash -new` makes a random secret and prints it with its
digest (hand the secret to the client, put the digest in the file);
`echo "$SECRET" | ledgerd key-hash` hashes an existing one. A
`LEDGERD_API_KEYS` entry written `sha256:<hex>` is hashed the same way.
Secrets should be random, as these are: a digest of a guessable secret can
be reversed by guessing. Bearer tokens are hashed and compared with every
key's digest in constant time, so neither form changes the cost of a
request. A key can also carry `"expires_at": "2027-06-30T00:00:00Z"`: from
that instant it gets 401 `key_expired` (naming the key and the time), an
entry stream it opened ends, and
`ledgerd_api_key_expiry_timestamp_seconds{key}` lets an alert fire before
it happens. An expired key left in the file is harmless; the server warns
about it at start and lists it under `expired` on a reload.

To add, rotate or retire keys without a restart, edit the file (writing a
new file and renaming it over the old one, so a reload never reads half of
it) and send `SIGHUP`, or call `POST /v1/admin/keys/reload`. The file is
checked exactly as at start, together with `LEDGERD_API_KEYS`, which a
reload keeps; a file that fails any check changes nothing, and the endpoint
answers 422 `invalid_key_file` with the reason. A good file replaces the
whole key set at once and the endpoint answers with the new `generation`
and the IDs `added`, `removed`, `changed` (same ID, new secret,
permissions, prefixes, expiry or rate limit) and `expired` (in the file but
past `expires_at`). Requests already admitted finish with the key
they were admitted with; the next request sees the new set. A live entry
stream whose key is removed or changed is closed, and its client
reconnects with the new key. Every reload, and every failed one, writes an
audit log line (`"audit":true`, with what started it and who) naming the
keys by ID. Rotating a secret: add the new secret under a new ID, reload,
move clients over, remove the old ID and reload again; or give the old key
an `expires_at` and let it lapse on its own. `ledgerd_api_keys`,
`ledgerd_api_key_generation` and `ledgerd_api_key_reloads_total{result}`
show the state; a reload of 1,000 keys takes about 3 ms.

### Rate limits

Each key can have a token bucket, so one client flooding the server cannot
fill the writer's queue for everyone else. `LEDGERD_RATE_LIMIT` sets the
default for every key, `LEDGERD_API_KEYS` keys included: requests a second
on average, decimals allowed. `LEDGERD_RATE_BURST` sets how many a key may
make at once after being idle; it defaults to the rate rounded up. A key
in the file can carry its own `"rate_limit": {"per_second": 50, "burst":
200}`, or `{"per_second": 0}` to be exempt from the default. Without
either there is no limit. Every authenticated request takes one token
(reads, writes and refused requests alike), and a batch one per transfer,
up to the burst. A request that finds too few tokens gets 429
`rate_limited` with `Retry-After` in whole seconds, before its body is read
or the ledger sees it; a batch refused for its size has changed nothing.
Requests without a valid key never reach a bucket, and the server holds at
most one bucket per limited key. A reload hands each key's bucket on with
the tokens it had, so editing the file never refills a noisy key, and a
change to a key's `rate_limit` alone leaves its entry streams open.
`ledgerd_rate_limit_requests_total{key,result}` (`allowed` or `limited`),
`ledgerd_rate_limit_tokens{key}` and `ledgerd_rate_limit_buckets` show the
buckets, by key ID.

| Endpoint | Purpose |
|---|---|
| `POST /v1/accounts` | Open an account; `"exchange": true` for a currency exchange account. |
| `GET /v1/accounts` | List accounts in ID order with balances; `?prefix=&currency=&metadata[key]=value&limit=&cursor=`, where `prefix=` walks only the IDs that begin with it. Pages carry `has_more` and an opaque, signed `next_cursor`. |
| `GET /v1/accounts/{id}` | Account, balance, `status` (`open`, `frozen`, `closed`, with `status_reason` and `status_changed_at`) and `limits` (`overdraft`, `credit`, null where none); `?as_of_seq=N` for all of them as of entry N. |
| `GET /v1/accounts/{id}/statement` | Entries touching the account with running balances; `?after_seq=&limit=`. |
| `POST /v1/accounts/{id}/limits` | Set one balance limit: `{"kind":"overdraft"\|"credit","amount":N}`, or `"unlimited":true` to remove it; optional reason. Takes effect from the next journal entry (`limits.effective_seq`); an account already past a lowered limit can only move back towards it. |
| `GET /v1/accounts/{id}/limits` | The limits in force and every change made to them, oldest first. |
| `POST /v1/accounts/{id}/freeze` | Freeze an open account; optional `{"reason":"..."}`. New transfers, posts of its holds and reversals that touch it get `account_frozen`; voids and expiries still apply. |
| `POST /v1/accounts/{id}/unfreeze` | Return a frozen account to open; optional reason. |
| `POST /v1/accounts/{id}/close` | Close an account whose posted balance is zero and that holds no reservations (else `failed_precondition`); optional reason. Final: anything touching it afterwards gets `account_closed`. |
| `POST /v1/accounts/{id}/reconcile` | Match a `text/csv` statement, or an ISO 20022 camt.053 file as `application/xml` (any version; `statement_account=` picks one account's statements from a file holding several, and the response's `camt053` lists the statements and the pending entries skipped); `?window_days=&from=&to=`, and `tolerance=` (an amount such as `0.05`) and `tolerance_pct=` (up to `10`) for near-matches (`reference_near`, `amount_date_near`, with `difference`). Read only, unless `save=true` (with optional `id=`): then the result is stored as a reconciliation run, returned as `reconciliation` with a 201. |
| `GET /v1/reconciliations` | Saved runs, oldest first, with their summaries; `?account=&after=&limit=`, paged by `next_after`. |
| `GET /v1/reconciliations/{id}` | One run with every match (`status` `proposed`, `confirmed` or `reopened`, `status_changed_at`, `note`) and every break (`amount_mismatch`, `missing_in_ledger`, `missing_in_statement`). |
| `POST /v1/reconciliations/{id}/confirm` | Confirm matches: `{"matches":[1,2]}` or `{"all":true}`, optional `note`. Returns `changed` and the run's summary. |
| `POST /v1/reconciliations/{id}/reopen` | Reopen matches, the same way; their line and movement are open items again. |
| `GET /v1/reconciliations/breaks/aging` | Open breaks of the saved runs in age buckets (`0-2`, `3-7`, `8-30`, `30+` days), each with counts by kind, the oldest date and totals per currency; a break is open until a later run names its line or movement, and reopened matches count. `?account=&as_of=` (a date; today by default). The same counts are the gauge `ledgerd_recon_open_breaks{bucket=...}`. |
| `POST /v1/transfers` | Create a transfer; `"pending": true` for two-phase. `"balance_debit"` / `"balance_credit"` (two postings only) cut the amount to what that account's limits allow, an unset limit counting as zero; `balancing` in the response has `requested_amount` and `amount`, and nothing to move is 422 `limit_exceeded`. A posting with its own `currency` makes a multi-currency transfer: two currencies at most, balanced in each, with `"fx":{"rate":"0.9234","source":"...","quoted_at":"..."}` checked against the exchange accounts' amounts. |
| `POST /v1/transfers/batch` | Create up to 8,190 transfers atomically: `{"transfers":[...]}`, each as for `POST /v1/transfers`. 201 with `results` in order, each `{"status":"created","transfer":{...}}`. If one is refused, nothing happens: the status and `error` are that transfer's, `error.item` is its index, and `results` has it as `failed` and the rest as `not_applied`. One `Idempotency-Key` covers the whole batch. Bodies up to 16 MiB. |
| `GET /v1/transfers` | List transfers in creation order, `order=desc` for newest first; `?account=&state=&currency=&reference=&metadata[key]=value&limit=&cursor=`. `reference=` finds the transfers that carry an external reference. Same cursors as accounts. |
| `GET /v1/transfers/{id}` | A transfer with its postings, state, links and entries. |
| `POST /v1/scheduled-transfers` | Schedule a transfer: `{"execute_at","transfer"}`, the transfer as for `POST /v1/transfers`. `execute_at` must be in the future and at most ten years away, and the accounts must exist; the rest is checked when it runs. 201 with the schedule, whose `id` is the ID its transfer will have. Outstanding schedules count against `LEDGERD_MAX_OPEN_TRANSFERS`. |
| `GET /v1/scheduled-transfers` | Scheduled transfers in the order they were made, with `number`, `state` (`scheduled`, `executed`, `failed`, `cancelled`) and `outstanding`; `?state=&account=&after=&limit=`, paged by `next_after`. |
| `GET /v1/scheduled-transfers/{id}` | One scheduled transfer: once it ran, `ran_at` and the `seq` of the entry that created its transfer, or the `error` it was refused with. |
| `POST /v1/scheduled-transfers/{id}/cancel` | Take back a scheduled transfer that has not run; optional `{"reason":"..."}`. `invalid_state` once it ran or was cancelled. |
| `GET /v1/entries` | The journal feed: entries in sequence order with their lines; `?after_seq=&account=&kind=posted,pending&currency=&limit=`. Every page has `next_after_seq` (pass it back as `after_seq` to resume exactly where you stopped), `has_more` and `head_seq`. `alerts=include` adds the entries that raised a balance alert and `alerts=only` keeps only those, each with its `alerts`; `alert_monitor=` and `alert_account=` narrow the alerts. Reads never hold up writes. |
| `GET /v1/entries/stream` | The journal feed live, as Server-Sent Events: one `entry` event per entry with its sequence as the event id, the same filters and `after_seq`; resumes after `Last-Event-ID` on reconnect, sends `heartbeat` events carrying its position while idle, and disconnects consumers that stop reading. Takes the feed's `alerts=` subscription too. |
| `GET /v1/export` | Stream the journal as a file: `?from=&to=` (dates or RFC 3339 times, `[from, to)` by entry time, either end open) and `format=ndjson` (default) or `csv`. The last line is a manifest (`{"manifest":...,"signature":...}`, in CSV a `#ledgerd-export` comment line) with the head the export was taken at, entry and row counts, the sequence range, the SHA-256 of everything before it with a checkpoint every 65,536 entries, and an Ed25519 signature. A file without one was cut short. Holds no lock and keeps no more than one entry in memory; at most 4 run at once. |
| `GET /v1/export/key` | The Ed25519 public key (`public_key`, base64) and `key_id` that verify export manifests. |
| `GET /v1/reports/trial-balance` | Every account's posted `opening`, `period` and `closing` debits, credits and balance, its `debit_balance` or `credit_balance`, and a `rollup` for a parent, in chart order with `depth`; `totals` per currency with `balanced`. `?from=&to=` (value dates, inclusive; the beginning and today by default), `branch=` (an account and its descendants), `currency=`, `as_of_seq=`, `include_zero=true`. `closed` is true when every day through `to` is closed. Needs an unscoped key. |
| `GET /v1/reports/balance-sheet` | Per currency, `assets`, `liabilities` and `equity` sections (accounts with balance and roll-up, and a `total` on the section's side) at the end of `to`, with `earnings` (revenue less expenses), `unclassified` (accounts without a type) and `balanced`. Same parameters but `from`. |
| `GET /v1/reports/income-statement` | Per currency, `revenue` and `expenses` sections dated in the period and `net_income`. Same parameters as the trial balance. |
| `POST /v1/webhooks` | Register a webhook endpoint: `{"id","url"}`, optional `secret` (generated and returned when left out), the feed's `account`, `kinds` and `currency` filters and its `alerts` (`include` or `only`), `alert_monitor` and `alert_account` subscription, `max_batch` (1 to 1,000, default 100) and `after_seq` (default: the journal head, so only new entries). |
| `GET /v1/webhooks` | Every endpoint with its `delivered_through_seq` and `dead_letter_count`, without secrets. |
| `GET /v1/webhooks/{id}` | One endpoint with its secret, position and dead letters. |
| `DELETE /v1/webhooks/{id}` | Remove an endpoint; delivery to it stops. |
| `POST /v1/webhooks/{id}/replay` | Deliver again: `{"after_seq":N}` moves the position back, `{"dead_letters":[1,2]}` or `{"all_dead_letters":true}` redelivers dead letters. |
| `POST /v1/balance-monitors` | Watch an account's balance: `{"id","account","condition":{"field","operator","value"}}` with `field` `posted`, `pending` or `available` and `operator` `less_than`, `less_than_or_equals`, `equals`, `not_equals`, `greater_than_or_equals` or `greater_than`; optional `description`. Returns `condition_met` as of now. |
| `GET /v1/balance-monitors` | Every monitor, `?account=` for one account's, with `alert_head_seq`. |
| `GET /v1/balance-monitors/{id}` | One monitor: `condition_met`, `alerts` and `last_alert_seq`. |
| `DELETE /v1/balance-monitors/{id}` | Stop watching; the monitor's alerts stay in the feed. |
| `GET /v1/balance-alerts` | The balance alert feed: one `triggered` or `cleared` alert each time an entry crosses a monitor's condition, with the entry, transfer and balance after it; `?after_seq=&monitor=&account=&limit=`, paged like the journal feed. |
| `POST /v1/transfers/{id}/post` | Post a pending transfer: all, `{"amount":n}`, or per-posting amounts. |
| `POST /v1/transfers/{id}/void` | Release a pending transfer. |
| `POST /v1/transfers/{id}/increase` | Reserve more on a pending transfer: `{"amount":n}` for two postings, or balanced per-posting `postings`. Checked against limits; balancing holds can't grow. |
| `POST /v1/transfers/{id}/extend` | Move a pending transfer's timeout to `{"timeout_seconds":n}` from now; it must be later than the current one. |
| `POST /v1/transfers/{id}/reverse` | Reverse a posted transfer, fully or partly, as a new linked transfer. |
| `GET /v1/replication/segments` | Log shipping, for followers: the log's segments oldest first (`first`, `records`, `bytes`, `crc32c`, `sealed`) with `first_index`, `next_index` and the chain `head`. `admin` key without account prefixes, since the log holds every command. |
| `GET /v1/replication/snapshot` | The newest snapshot file, for seeding a follower, with `Ledgerd-Snapshot` (number), `-Record` (its log record), `-Segment` (the segment holding that record, where the follower's log starts) and `-Crc32c` headers. 404 before the first snapshot. Same key and limit as the segments. |
| `GET /v1/replication/segments/{first}` | One segment's bytes exactly as on disk, from `?offset=` (default 0) to its length now, so a copy resumes where it stopped. Headers give `Ledgerd-Segment-End`, `-Records`, `-Sealed` and `-Crc32c` (CRC-32C of bytes 0 to End); only whole, durable batches are sent. 410 `segment_dropped` for a segment dropped after a snapshot, 416 `out_of_range` for an offset past the end; at most 8 run at once. |
| `POST /v1/replication/fence` | `{"epoch":N}`: a leader at epoch N exists. Above this server's own epoch, it writes N to `FENCE` and refuses every write from then on (421 `fenced`). Answers `epoch`, `fenced_at` and `fenced`. Same key as the segments, which also take the caller's epoch in a `Ledger-Epoch` header, fence the same way, and give the server's epoch in `Ledger-Epoch`. |
| `POST /v1/admin/promote` | Promote this follower to leader at a new epoch: fence the old leader, copy the rest of its log, then append the epoch, and answer `role`, `epoch`, `seq` and `old_leader` (`url`, `fenced`, `caught_up`, `records_copied`, `error` when it could not be fenced or copied to the end). 409 `invalid_state` on a leader or a follower that has copied nothing. Admin token, or loopback with an `admin` key without one. |
| `POST /v1/admin/backup` | Copy the ledger into `LEDGERD_BACKUP_DIR/<name>` while it keeps serving: a fresh snapshot (on a leader), the log segments from the one holding its record on, and `backup.json`. Body `{"name": ...}` (optional; 1 to 128 letters, digits, `.`, `-`, `_`, default `ledgerd-<UTC time>`). 201 with `name`, `path`, `duration_ms` and the `manifest`. 409 `backups_disabled` without `LEDGERD_BACKUP_DIR` or a data directory, `already_exists` for a name in use, `backup_in_progress` while another runs; 502 `backup_target_failed` when the upload target refuses or cannot be reached. With `LEDGERD_BACKUP_URL`, `path` is the backup's URL. Admin token, or loopback with an `admin` key without one. |
| `GET /v1/admin/invariants` | Run the invariant checker. Admin token, or loopback with an `admin` key without one. |
| `POST /v1/admin/keys/reload` | Read `LEDGERD_KEY_FILE` again and swap the key set, as `SIGHUP` does; 409 `no_key_file` without one, 422 `invalid_key_file` for a file that fails a check. Admin token, or loopback with an `admin` key without one. |
| `GET /healthz`, `GET /readyz`, `GET /metrics` | Liveness, readiness (fails after a storage error; gives the journal `head`, the log position `seq`, the `role`, `leader` or `follower`, and the `epoch`; 503 `fenced` on a leader that has been replaced), Prometheus metrics (OpenMetrics with exemplars when the `Accept` header asks for it). |

Listings return one page at a time. Pass `next_cursor` back unchanged with
the same filters to get the next page; it is signed and bound to those
filters, so an edited cursor or one used with other filters is refused:

```console
$ curl -s "localhost:8080/v1/accounts?metadata%5Bcohort%5D=march&limit=1" -H "$AUTH"
{"accounts":[{"id":"acme","status":"frozen",...}],"has_more":true,"next_cursor":"AQEm...","as_of_seq":6}
$ curl -s "localhost:8080/v1/accounts?metadata%5Bcohort%5D=march&limit=1&cursor=AQEm..." -H "$AUTH"
{"accounts":[{"id":"zenith","status":"open",...}],"has_more":false,"as_of_seq":6}
```

To follow every journal entry, keep the last sequence you processed and
ask for what comes after it. `next_after_seq` can be past the last entry
returned when a filter skipped entries; resume from it, and poll again once
`has_more` is false:

```console
$ curl -s "localhost:8080/v1/entries?account=alice&after_seq=0&limit=2" -H "$AUTH"
{"entries":[{"seq":1,"kind":"posted","transfer_id":"tr_...","lines":[...]},{"seq":7,"kind":"pending",...}],
 "has_more":true,"next_after_seq":7,"head_seq":12}
```

Or keep a connection open and receive entries as they commit. A
reconnecting client sends the id of the last event it processed as
`Last-Event-ID`, which `EventSource` does on its own:

```console
$ curl -sN "localhost:8080/v1/entries/stream?account=alice" -H "$AUTH" -H "Last-Event-ID: 7"
retry: 2000

id: 9
event: entry
data: {"seq":9,"kind":"post_pending","transfer_id":"tr_...","lines":[...]}

event: heartbeat
id: 12
data: {"head_seq":12}
```

Or register a webhook endpoint and receive entries as signed POSTs. Each
delivery carries up to `max_batch` entries in sequence order and a
`Ledgerd-Signature: t=<unix>,v1=<hex>` header, an HMAC-SHA256 of the
timestamp, a full stop and the body under the endpoint's secret; check it
in constant time and refuse old timestamps (`webhook.Verify` in
`internal/webhook` does both). Delivery is at least once and in order per
endpoint: the position moves only after a 2xx, failures are retried with
exponential backoff for about nine hours, and then kept as dead letters you
can replay:

```console
$ curl -s localhost:8080/v1/webhooks -H "$AUTH" -H 'Content-Type: application/json' \
    -d '{"id":"payouts","url":"https://example.com/ledger-hook","account":"shop","kinds":["posted"]}'
{"id":"payouts","url":"https://example.com/ledger-hook","secret":"whsec_...","account":"shop","kinds":["posted"],
 "max_batch":100,"version":1,"delivered_through_seq":12,"dead_letters":[],"head_seq":12, ...}
```

[`examples/webhook`](examples/webhook/main.go) is a complete receiver in
about 400 lines of standard-library Go: it checks each signature, appends
the entries it has not seen to an NDJSON file and fsyncs it before
answering 200, skips entries it already holds, and on start cuts off a line
a crash left half written. That turns at-least-once delivery into each
entry applied exactly once, across crashes of the receiver and the server:

```console
$ go run ./examples/webhook -addr 127.0.0.1:9090 -secret "$SECRET" -out entries.ndjson
{"time":"...","level":"INFO","msg":"recovered","file":"entries.ndjson","entries":0,"highest_seq":0,"truncated_bytes":0}
{"time":"...","level":"INFO","msg":"listening","addr":"127.0.0.1:9090","path":"/hook"}
{"time":"...","level":"INFO","msg":"delivery","delivery":"payouts.13.37","endpoint":"payouts","replay":false,"entries":25,"applied":25,"duplicates":0}
```

[`examples/wallet`](examples/wallet/main.go) puts the pieces together in
one program on the Go client: a marketplace's wallets topped up in an
atomic batch, orders held, captured in full, in part or voided, merchants
paid out in a batch of pending transfers the bank settles or rejects, a
webhook receiver whose own view of every account must equal the ledger's
balances to the cent, and the bank's statement reconciled until it has no
breaks. Its tests run it against the real API with the dispatcher
delivering, including with every other webhook answer lost, and
`examples/demo.sh` runs it as its step 16:

```console
$ go run ./examples/wallet -server http://localhost:8080 -token "$KEY"
```

To hear when a balance crosses a line, put a monitor on it. Every journal
entry that makes the condition true raises a `triggered` alert and every
entry that makes it false again a `cleared` one, in a feed of their own
that pages like the journal feed:

```console
$ curl -s localhost:8080/v1/balance-monitors -H "$AUTH" -H 'Content-Type: application/json' \
    -d '{"id":"float-low","account":"shop","condition":{"field":"available","operator":"less_than","value":10000}}'
{"id":"float-low","account":"shop","condition":{"field":"available","operator":"less_than","value":10000},
 "from_seq":13,"condition_met":false,"last_alert_seq":0,"alerts":0, ...}
$ curl -s "localhost:8080/v1/balance-alerts?after_seq=0" -H "$AUTH"
{"alerts":[{"seq":1,"time":"...","event":"triggered","monitor":"float-low","monitor_from_seq":13,"account":"shop","currency":"USD",
  "condition":{...},
  "entry_seq":14,"transfer_id":"tr_...","balance":{...,"posted":8500,"pending":0,"available":8500}}],
 "has_more":false,"next_after_seq":1,"head_seq":1}
```

To be told of alerts as they happen, subscribe a stream or a webhook
endpoint to them. Each entry then carries the alerts it raised, so the
stream's `Last-Event-ID` and the endpoint's position, dead letters and
replays cover alerts exactly as they cover entries; `alerts=only` sends
nothing else:

```console
$ curl -s localhost:8080/v1/webhooks -H "$AUTH" -H 'Content-Type: application/json' \
    -d '{"id":"treasury","url":"https://example.com/alerts","alerts":"only","alert_account":"shop"}'
$ curl -sN "localhost:8080/v1/entries/stream?alerts=only&alert_monitor=float-low" -H "$AUTH"
id: 14
event: entry
data: {"seq":14,...,"lines":[...],"alerts":[{"seq":1,"event":"triggered","monitor":"float-low",...}]}
```

To hand a period to an accounting system or an auditor, export it. The
file streams as NDJSON (one entry per line, as the feed returns them) or
CSV (one row per entry line) and ends in a manifest of counts and running
SHA-256 hashes, signed with the server's Ed25519 export key; check it with
the key from `GET /v1/export/key`:

```console
$ curl -s "localhost:8080/v1/export?from=2026-11-01&to=2026-12-01&format=csv" -H "$AUTH" -o november.csv
$ KEY=$(curl -s localhost:8080/v1/export/key -H "$AUTH" | jq -r .public_key)
$ ledgerd verify-export -key "$KEY" november.csv
ledgerd verify-export: verified
manifest: csv, [2026-11-01T00:00:00Z, 2026-12-01T00:00:00Z), head 4211, entries 7 to 4198, key c32de43a3701c641, created 2026-12-01T00:00:03Z
file: 3917 entries in 7834 rows, 1290412 bytes; signature valid
```

Errors look like `{"error":{"code":"limit_exceeded","message":"...","request_id":"..."}}`
with stable codes: `invalid_argument` 400, `unauthenticated` / `key_expired` 401,
`permission_denied` 403, `not_found` 404, `already_exists` / `invalid_state` /
`transfer_expired` / `idempotency_in_progress` / `account_frozen` /
`account_closed` 409, `failed_precondition` 412,
`read_only` / `fenced` 421 (a write sent to a follower, or to a leader that has been replaced), `currency_mismatch` / `limit_exceeded` / `overflow` / `idempotency_key_reused` 422,
`resource_exhausted` 429, `unavailable` / `lagging` 503, `deadline_exceeded` 504.
A `lagging` error (a read whose `min_seq` the server did not reach in time)
also gives `seq`, `min_seq` and `lag_records`.

## Verification

| What | How |
|---|---|
| Ledger logic | Random concurrent workloads (transfers, two-phase, partial posts, voids, expiries, reversals, atomic batches, balancing transfers, hold increases and extensions, USD/EUR/JPY conversions through exchange accounts, freezes, unfreezes, closes, limit changes, accounts placed in a chart of accounts, back- and forward-dated entries, period closes, idempotent retries, key reuse, crash-restarts) run against the real ledger; a separate single-threaded model with `big.Int` balances and its own rate arithmetic replays the writer's order from the log. Every result (including a refused batch's item), returned transfer, balance, version, status, limit, roll-up, point-in-time read, invariant and listing walk (every filter, both orders, changing page sizes) must agree after every round, and in each currency debits must equal credits, posted and pending. Every roll-up must equal the sum of its children, and every trial balance, balance sheet and income statement (random periods, branches, currencies and earlier entries) must equal the model's own fold of its journal by value date, line for line. Deliberately broken versions of the ledger and of its indexes fail this test. |
| Crash safety | The log is truncated at every byte offset, including across segment boundaries and seals, with and without snapshots beside it (and with the newest snapshot never renamed); recovery must produce exactly the state after some prefix of acknowledged commands, the same state with or without snapshots, and every invariant must hold. Corruption in the middle of the log stops startup. |
| Power loss | The log and snapshots run on an in-memory file system that, on a simulated power cut, keeps what was synced plus a random selection of unsynced writes and directory changes: dropped, torn, reordered. The log survives thousands of cuts inside Open, appends, rolls, drops and legacy adoption with every acknowledged record intact; the reference-model workload survives thousands more mid-command, mid-snapshot and mid-drop, with every acknowledged command and result intact and the model agreeing on every balance. |
| Snapshots | A snapshot plus the log after it must rebuild exactly the state (accounts, history rows, transfers, journal, expiries, idempotency results) that replaying the whole log does, across random workloads, crashes mid-snapshot, concurrent load and dropped log segments. A snapshot cut at every byte or with a flipped bit in any byte is refused, and recovery falls back to an older snapshot or the log. |
| Segments | Every byte of a sealed segment is cut and bit-flipped and must be refused; a missing, unlisted or out-of-order segment and a damaged manifest stop startup; a crash at each step of sealing, dropping and adopting an old single-file log reopens to exactly the acknowledged records. The reference-model test runs with segments of 256 bytes to 4 KiB, so it rolls and drops segments and crashes across them. |
| Kill and restore | The real binary is loaded by 8 concurrent clients and killed with `SIGKILL` three times, each time once it has written a snapshot and dropped segments. Its directory is copied, `ledgerd verify` must pass on the copy, and the next server runs on the copy: every acknowledged request resent with its key must replay its original answer, every balance must equal the acknowledged history, and after a clean stop the copy verifies as sound and restarts to the same balances. |
| History checker | `cmd/histcheck` is a black-box checker: it runs the real binary, drives it over HTTP with concurrent clients making moves, holds, posts, voids and reversals, each with its own `Idempotency-Key` and resent with it after a lost answer, and kills the server with `SIGKILL` at random moments. After a final kill and restart, every acknowledged transfer must exist exactly once under the ID it was acknowledged with, in the state its history allows; an unanswered one at most once; a refused one not at all; no transfer may exist that no client asked for; every balance must equal the sum of its transfers; the server's invariant check must pass; and after a clean stop `ledgerd verify` must find the directory sound. The tests run it against the real binary under kills every 200 to 600 ms, and against a server with no data directory, which it must fail for lost writes. Every night CI runs it for 30 minutes at 500 operations a second with a kill every 0.5 to 5 s (`.github/workflows/nightly.yml`), and keeps the data directory and the history when it fails. |
| Richer transfers end to end | Against the real binary: a marketplace payout split in one batch with a balancing sweep of the remainder, and an over-promised payout refused at its third transfer with nothing applied; a hotel hold that grows, is refused an upgrade past the card, is extended and is posted for less at checkout; a USD to EUR conversion with a fee, and the same conversion off the rate refused. The same three run under load from 6 clients (two converting only) while the server is killed with `SIGKILL` twice, with batches and conversions in flight. On each restored copy `ledgerd verify` must pass, every acknowledged request must replay its answer byte for byte, every balance must equal the acknowledged requests, debits must equal credits in each currency, and every conversion through the exchange accounts must be whole: one entry, both currencies, the rate. |
| Online backups | Backups are taken while four writers commit, with snapshots, segment rolls and drops happening during each copy. Every backup must match its manifest file by file (length, CRC-32C, SHA-256), verify as sound, open at exactly its manifest's last record with every invariant holding, and hold each writer's transfers up to a point: no fewer than the previous backup, no more than had been acknowledged when it finished. Followers, ledgers without snapshots, existing targets, in-memory ledgers and cancelled backups are covered too. |
| Backup targets | A resumable PUT receiver in the tests fails on purpose (503s, 429 with `Retry-After`, connections cut halfway through a body, chunks half kept). Every upload must arrive byte for byte with `backup.json` last, resume a half-sent file from what the receiver holds, send nothing again for files it holds, replace a different file under the name, wait with capped doubling backoff and read at most a chunk more per failure; it gives up after the retry budget, at once on 403 or a wrong digest, and before sending when a staged file does not match its manifest. A real backup uploaded through a failing receiver verifies and opens at its last record. |
| Point-in-time restore | A backup of the whole log is restored to every record in it and to the time of every command, and each restored ledger opens at that record with every invariant holding and the balances the live ledger had there. A follower's backup restores to every record from its snapshot's on, matching the leader, and refuses earlier ones; a cut inside a sealed segment takes new writes and verifies; a directory of backups picks the one that reaches the point, passing over unfinished and damaged ones; damaged files, bad manifests and existing targets are refused with nothing left behind. Through the real binary, a restore to the `Ledger-Seq` of a write serves exactly the writes up to it. |
| Backup and restore end to end | The real binary is backed up twice over the admin API while 8 clients send keyed transfers, holds, posts, voids and reversals, and the clients keep writing afterwards. `ledgerd restore` from the directory of backups is run for each backup's snapshot record, its last record, two records in between and a time. Each restore must come from the backup that reaches its point, verify as sound and start at that record. At the restored journal head, every account (balances, version, status, limits) and the journal feed must equal the live server's, byte for byte, read with `as_of_seq` there. Every balance must equal the clients' answered requests up to that head, each of those requests must replay by its key as the same transfer, nothing created later may exist, and every invariant must hold. |
| Offline verify | `ledgerd verify` is run on sound ledgers (with and without dropped segments), on each kind of crash debris the server repairs, and on each kind of damage it refuses: flipped bytes, missing segments, lost snapshots, a snapshot rewritten with valid checksums that disagrees with the log or breaks an invariant, and a newest snapshot the log does not mark. Each must get the right verdict, a repairable directory must then open to the same head, and verify must never change a file. |
| Hash chain | Each record of a log spread over sealed segments is edited the careful way (same length, link kept, checksum and seal recomputed): every edit but the newest record's is refused by Open, `Read` and `Inspect`, and the newest changes the chain head. Through the ledger, after a clean shutdown every record edited is refused at startup and verify reports the directory damaged; rewriting every link after a swapped record is caught by the snapshot's stored head. A broken link on the last line is never taken for a torn write, unlinked records after linked ones are refused, a log written before the chain carries on chained, and the chain survives dropped segments. |
| Access control end to end | Every registered route is called with a key holding each of the 15 sets of permissions, and with a scoped key inside and outside its scope. Against the real binary, a read-only reporting key whose file entry is a SHA-256 digest reads balances but is refused a transfer, a hold, a batch, an account and a key reload with 403 before the ledger sees them, so the journal and every balance stay as they were. Both the reporting and the writing key are then rotated live (new IDs added by `SIGHUP`, clients moved, old IDs removed by `POST /v1/admin/keys/reload`) while three writers and two readers keep sending: no request is refused, the retired secrets get 401, and the balances equal every acknowledged transfer. Last, one transfer record of the cleanly stopped directory is inflated in both postings with its checksum recomputed and its link kept: the server refuses to start on it (`hash chain broken`), `ledgerd verify` reports it damaged, and the untouched directory restarts to the same balances with only the new keys. A key flooding batches is held to its rate in transfers while three steady keys are never refused. |
| Invariant checker | Every kind of damage is reported, including damage only a copy saved for the check still holds. Transfers, reservations, captures, voids, reversals and new accounts committed at every point the checker pauses must leave it reporting the head it froze and no violation, and checks run back to back under a concurrent mixed workload must all be clean. On a large ledger, commit latency during a check must stay a small fraction of the check's duration (a commit that waited for the scan fails it). |
| Storage failures | Injected write and fsync errors, also at each step of a segment roll: the ledger stops accepting writes, keeps serving reads, and after a restart a keyed retry reports what actually reached the disk. A failure or power cut at any step of a snapshot write (including between the rename and the directory fsync) loses nothing and drops no segment early. |
| Idempotency | Replays across restarts, errors replayed, key reuse, scope per API key, retention expiry, concurrent duplicates held in flight by a blocked fsync. |
| Balancing transfers | Debit and credit balancing on credit- and debit-normal accounts, with and without limits, both flags at once, holds, batches and refusals each move exactly the expected amount; the room saturates at the int64 limits; a keyed retry, the log and a snapshot all return the original amount after balances change; the checker refuses a balancing record its postings do not match. Deliberately wrong rooms fail these tests. |
| Hold changes | Holds grow by an amount or per posting, up to and not past each limit, and refusals change nothing; extensions change no balance, version or statement, the old timeout never fires and the newest does; keyed retries, a restart from the log and one from a snapshot give the same holds and schedule, and `ledgerd verify` reports sound. The checker refuses a hold whose amounts, entries or timeout its journal entries do not bear out. Deliberately dropped amount updates and timeout schedules fail these tests. |
| Multi-currency | Conversions balance in each currency and record their rate on the transfer and its entry; the rate is checked against the exchange accounts' amounts with exact arithmetic across exponents (USD to JPY), any rounding passes and a unit further does not, fees and spreads stay outside it, and every misuse (three currencies, no rate, wrong account currency, no exchange account, both sides in) is refused without a trace. Multi-currency holds, partial posts, increases and reversals are held to the rate; voids and expiries release both currencies. Keyed retries, batches, a restart from the log and one from a snapshot give the same state, and `ledgerd verify` reports sound. The checker refuses every kind of rate or currency damage. A disabled rate check, a dropped reversal line currency and a dropped snapshot rate each fail these tests. |
| Atomic batches | A batch refused at any transfer, after earlier transfers moved money in and out, created holds or changed versions, must leave every account, transfer, index, timeout and the journal exactly as before, also when it shares a group commit with other commands and inside one transaction, where its generated IDs must be free again. Deliberately broken rollbacks fail these tests. The largest batch (8,190 transfers, a log record over a megabyte) is one fsync and survives a restart from the log alone and `ledgerd verify`; any batch that passes validation fits in one log record. |
| Journal feed | The reference model walks the feed with every kind of filter from random positions with changing page sizes and must get exactly its own journal, entry for entry; consumers that follow the feed while clients write, in-process and over HTTP, see every entry once and in order; a commit is made at every entry the feed examines and must never wait for it; the feed is unchanged after a restart that dropped the segments holding its first entries. |
| Live entry stream | Consumers read history and then live entries over Server-Sent Events, drop, and resume with `Last-Event-ID`, also while 4 clients write, and must see every entry once and in order; a filtered stream hears heartbeats whose ids follow the head; a consumer that never reads is disconnected within the write timeout and its slot freed, which fails without the per-write deadline; a stream outlives the server's read and write timeouts and ends on shutdown. |
| Webhooks | Real HTTP receivers check every signature: entries from concurrent writers arrive exactly once and in order, filtered endpoints skip what they do not match, failures retry with growing delays under the same delivery ID, timeouts and unreachable endpoints become dead letters that survive restarts and replay, a replay made during a delivery wins over it, positions survive restarts and snapshots while the receiver is down, a delivery whose position the disk failed to log is sent again, and a full dead-letter list holds entries rather than dropping them. Snapshots with every kind of endpoint state are cut at every byte and bit-flipped. |
| Webhook delivery under faults | The real binary delivers to four endpoints (unfiltered, by account, by kind, one entry per request) behind receivers that answer 503, reset connections before or during the body, accept and never answer, answer after the timeout or stop listening, while it is killed with `SIGKILL` three times under load. Every matching entry must reach every endpoint at least once, in order, identical to the journal and with a valid signature, with no dead letters. |
| Webhook receiver example | `examples/webhook`, built and run as a separate process, receives from the real binary while writers post transfers; each of three rounds kills the receiver with `SIGKILL` mid-delivery, keeps it down until a delivery is dead-lettered, restarts it on its file and then kills the server. Forged deliveries (wrong secret, stale timestamp, tampered body, no signature) are refused with 401 throughout. After the dead letters are replayed its file must hold every journal entry exactly once, identical to the feed and in order apart from the replayed ranges, and moving the position back to 0 must redeliver the whole journal without applying anything. The example's own tests check its verifier against the server's signer and cut its file at a torn last line. |
| Balance monitors | Alerts derived from the journal alone (folding each account's lines and evaluating every monitor after each entry) must equal the ledger's, field for field, for random reference-model workloads with 27 monitors over every field and operator, and again after a restart from the log and from a snapshot. A batch that dips and recovers raises both alerts; a refused one raises none; monitors created and deleted inside one group commit see exactly the entries between them, as replay does; a monitor recreated under its ID starts over. The checker refuses nine kinds of damage to monitors and alerts, and monitors changed while it runs are checked as of its frozen head. Feeds, streams and webhook endpoints subscribed to alerts must carry, on every entry, exactly the alerts brute force finds for it, for every mode and filter, page size and scan budget; real receivers get each alert with its entry across a dead letter, its replay, a full replay and a restart. A stored alert is 24 bytes; one transfer crossing 1,000 monitors commits in about 0.1 to 0.26 ms with no extra allocations (`BenchmarkMonitorFanout`). Snapshots with monitors and alerts are cut at every byte and bit-flipped. |
| Export | Exports in both formats read back to exactly the entries written (no lines, several lines, two currencies, an FX source with a comma, quotes and a newline). Every cut and every flipped bit of a signed export is reported as damaged; a manifest rebuilt and signed with another key, or claiming the trusted key, is refused; out-of-order, repeated, out-of-period and past-the-head entries, wrong counts and a changed CSV header are each reported, and damage is narrowed to the span between two checkpoints. Live heap stays flat (under 10 KiB of growth) across a 110 MiB export. Over HTTP the export equals the journal feed line for line, a client that stops reading is cut off with no manifest while commits carry on, and `ledgerd verify-export` returns its exit codes against files from the real binary, whose key survives a restart. |
| Report exports | Every report, in both formats, by month, quarter and year, for the whole ledger, a branch, one currency and an earlier entry, is read back by the verifier (CSV into the same structures as JSON), and each period must equal the report of that period read on its own. The one-pass multi-period fold is checked against the reference model's report of each period for random histories, queries and splits, and a deliberately wrong opening balance fails it. Every flipped byte, every cut at a line and anything appended is damage, as are the wrong key and a journal export's signature on a report manifest; a figure, total, net income, balanced flag or depth changed and the manifest signed again by the key still fails the arithmetic checks. `cmd/ledgerverify` returns its exit codes for report and journal exports. |
| Reconciliation | The amount-and-date pass is compared with a maximum bipartite matching on random inputs, with and without a tolerance. Whole reports, with exact, batch and near-matches by reference and by date, mismatches and ambiguity counts, must equal those of a naive model that scans everything and tries every subset, on 30,000 random statements; the one-to-one matches in them must never exceed a maximum matching of what batches leave. A worst case of 10,000 lines against 100,000 identical movements must stay fast. The batch search is compared with an exhaustive subset count on random sets, must give the same report for shuffled inputs, and must stay within its step budget on statements built so that no subset ever fits. |
| Parsers | Go fuzzing of the decimal amount parser, the log reader, the CSV and camt.053 statement parsers, the journal and report export verifiers, the transfer, freeze, close and limit endpoints, and the listing and feed query strings with every cursor and position they return followed: accepted input round-trips; nothing returns a 500, breaks an invariant or an index, and no walk repeats an item or fails to end. |
| API | Every endpoint and error code over real HTTP, a full card-payment flow, auth and admin rules, body limits, timeouts and request IDs. `examples/demo.sh` runs in CI against the real binary, twice and across a restart, and every step's outcome is checked (each refusal with its error code), including a camt.053 statement reconciled as a payout batch, a fee near-match and a break that closes once booked, and the wallet example (built beforehand in one run, through `go run` in the other) ending with its webhook receiver agreeing with the ledger and no endpoint left behind; the saved runs must survive the restart, followed by `ledgerd verify` on the data directory. |
| Replication and failover | A leader and a follower run as processes: the leader is killed mid-batch, restarted under stale clients while its follower is partitioned off, and the follower is promoted; every acknowledged request must replay on the new leader and the old leader must accept nothing after the fence. Catch-up is checked with responses cut at random bytes, and every metric the example Prometheus rules name is read from a running pair. `examples/replication/drill.sh` runs a leader and two followers in Docker Compose in CI: read-your-writes on both followers, a promotion under a writing client, the cluster rebuilt around the new leader and checked node by node. |
| Concurrency | The whole suite runs under the race detector in CI. |

To run the suite and the ledger benchmarks:

```console
$ go test -race ./...                 # full suite
$ go test -run=^$ -bench=. ./internal/ledger/
$ go test -run=^$ -bench=Recovery -benchtime=3x ./internal/ledger/   # restart time at 1 million entries
$ go test -run=^$ -bench=Batch -benchtime=3s ./internal/ledger/ ./internal/api/   # batches of 1, 100 and 8,190
```

To check a built server from the outside, with random kills:

```console
$ go build -o ledgerd ./cmd/ledgerd
$ go run ./cmd/histcheck -ledgerd ./ledgerd -duration 3m -rate 0 -seed 20261228
PASS: 631849 operations by seed 20261228 over 3m29.881s, 53 kills (longest recovery 3291 ms)
  outcomes: 631247 acked, 602 unknown (80 of them applied), 0 refused; 795 retried, 57 answered by replay
  kinds: 316975 move, 126181 hold, 62693 post, 62434 void, 63566 reverse
  server: 506330 transfers on 10 accounts; ledgerd verify after a clean stop: true
```

It exits 0 when the history checks out and 1 when it does not, keeping the
data directory and listing every violation; see
[docs/DESIGN.md](docs/DESIGN.md#the-history-checker). CI runs it every
night for 30 minutes (about 800,000 operations through some 600 kills),
seeded with the date, and on demand with another duration or seed.

## Numbers

Apple M4 Max, single-phase transfers, every acknowledged transfer fsynced
(`F_FULLFSYNC`, about 4 ms per flush):

| Concurrent clients | fsync per transfer | Group commit | Transfers per fsync |
|---|---|---|---|
| 1 | 248 /s | 245 /s | 1 |
| 16 | 244 /s | 1,984 /s | 8 |
| 64 | 249 /s | 7,954 /s | 32 |
| 256 | 247 /s | 39,687 /s | 165 |

With one client there is nothing to batch, so both modes are bound by the
flush. The gain grows with the number of transfers that queue up while a
flush is in progress. Without the disk, the writer and state machine run
about 390,000 transfers/s, and a balance-as-of read takes 0.11 µs.

One client sending atomic batches of 8,190 transfers commits about 218,000
transfers/s on disk with one fsync per batch, against 4,850/s sending
single transfers, at about 5 allocations and 167 log bytes per transfer (4
vCPU 2.3 GHz Xeon VM; batches of 1 and 100 and the HTTP figures are in
[docs/DESIGN.md](docs/DESIGN.md#what-a-batch-costs)). The writer reuses
its transaction, requests and encode buffers, so a single transfer makes 6
allocations in the ledger, down from 26, all of them for what the ledger
or the caller keeps
([docs/DESIGN.md](docs/DESIGN.md#what-the-write-path-allocates)).

The whole ledger lives in memory: about 215 bytes of heap per journal
entry for single-phase transfers, so 5 million entries run in 1.8 GB of
resident memory and start from their snapshot in 13 s, and 50 million run
on a 16 GB machine in 12.9 GB and start in 147 s
([docs/DESIGN.md](docs/DESIGN.md#what-a-large-ledger-costs)).
`LEDGERD_MAX_ACCOUNTS`, `LEDGERD_MAX_OPEN_TRANSFERS` and
`LEDGERD_MAX_IDEMPOTENCY_KEYS` cap what it holds; a request past a cap
gets 429 `resource_exhausted`, writes nothing and does not spend its
idempotency key
([docs/DESIGN.md](docs/DESIGN.md#caps-on-what-the-ledger-holds)).

### Load testing over HTTP

`cmd/ledgerbench` drives a running server over its API and reports what a
client sees: throughput, latency percentiles of each kind of request and,
with `-pid`, the server's resident memory (Linux). It offers arrivals on a
fixed timetable (an open loop), so a stall is charged to every request that
queued behind it, as it would be for real clients, rather than to the one
request that saw it; `-rate 0` runs a closed loop to find the most the
server can take.

```console
$ go build ./cmd/ledgerbench
$ ./ledgerbench -url http://localhost:8080 -key "$KEY" -workload transfers -rate 5000 -duration 30s -pid "$(pidof ledgerd)" -json run.json
```

Workloads are `transfers` (between two accounts chosen uniformly),
`two-phase` (a pending transfer, then posting it, or voiding a share),
`hot` (90% of transfers touching one of 10 hot accounts) and `reads`
(balance lookups). Each run opens its own accounts (`-accounts`, 10,000 by
default), and `-json` writes the report with the raw histogram buckets. On a
4 vCPU 2.3 GHz Xeon VM, with the generator on the same machine and every
transfer fsynced, a closed loop of 64 workers committed 25,000 transfers/s
(p50 2.2 ms, p99 9.3 ms), and an open loop of balance reads at 10,000/s had a
p99 of 3.7 ms. The method and the rest of the figures are in
[docs/DESIGN.md](docs/DESIGN.md#measuring-under-load).

The same workloads drive Formance Ledger's v2 API (`-target formance
-ledger NAME`) and a TigerBeetle replica over its binary protocol
(`-target tigerbeetle -url tcp://host:3000`, spoken in Go without cgo, one
event per request from a session per worker), and `-docker IMAGE` starts the target in a container on the
same machine first, so each ledger is measured the same way: the report
adds the image size, the time from `docker run` and from the process
starting to the first ready answer, and the resident memory of the
container's process, and the container is removed afterwards.

```console
$ docker build -t ledgerd:bench .
$ ./ledgerbench -docker ledgerd:bench -docker-port 8080 -docker-flag=--env=LEDGERD_API_KEYS="$KEY" -key "$KEY" -rate 0 -duration 30s
```

`bench/run.sh` runs all three ledgers this way with the same settings,
and [bench/RESULTS.md](bench/RESULTS.md) records the machine, versions,
method and figures, with the raw reports beside it. On a 4 vCPU VM through
Docker's published port, a closed loop of 64 workers committed 17,000
fsynced transfers/s on ledgerd (p99 11.1 ms), 2,200/s on TigerBeetle driven
one event per request, and 481/s on Formance with PostgreSQL. A TigerBeetle
0.18 replica takes 32 client connections, so ledgerbench opens at most
`-tb-sessions` (32) sessions and more workers share them.

Every pull request against main is benchmarked against main on the same
CI runner (`.github/workflows/bench.yml`, running `bench/gate.sh`), as is
every push to main against the commit before it, and the check fails if it is more than 5% worse in closed-loop throughput, in p99
latency of an open loop at 4,000 transfers/s, or in the server's peak
resident memory. The median of five alternating runs of each build is
compared, and `ledgerbench compare BASE_DIR HEAD_DIR` does the judging
from the two sets of reports. With the same commit on both sides, the
medians on a 4 vCPU VM agreed within 2.6%; the targets the benchmark
tracks and where each stands are in
[bench/RESULTS.md](bench/RESULTS.md#targets).

The ledgerd image is 14.0 MiB; on the VM above an empty server answered
ready about 170 to 290 ms after Docker started its container (37 ms as a
plain process).

## Further reading

The design notes in [docs/DESIGN.md](docs/DESIGN.md) cover the data model,
the writer and group commit, the log format and recovery, idempotency,
reconciliation, the invariants, the reference-model test, limits, security,
the OpenAPI contract, the Go client, the conformance suite, ledgerctl, the
history checker, the on-disk formats and what would change to run this across many machines.
Changes are listed in [CHANGELOG.md](CHANGELOG.md). The code is laid
out as follows:

```text
cmd/ledgerd        server entry point and configuration
bench              head-to-head benchmark script, pinned TigerBeetle and Formance images, results and raw reports
cmd/ledgerctl      command line for operators over the Go client: accounts, transfers, reconciliation, backups, replication, verify
api/openapi.yaml   OpenAPI 3.1 description of every endpoint and error code, held to the server by a test
cmd/histcheck      black-box history checker: concurrent clients over HTTP, SIGKILL and restart at random, every acknowledged transfer exactly once
client/go          typed Go client: every endpoint, idempotency keys, retries with backoff, the live stream
client/conformance client conformance suite: request and response fixtures every SDK runs, held to the server
cmd/ledgerbench    HTTP load generator: open-loop arrivals, latency histograms, workloads, ledgerd, Formance and TigerBeetle targets, Docker runs
internal/money     currency table, checked arithmetic, exact decimal parsing
internal/wal       checksummed, hash-chained append-only log in sealed segments: batched append, replay, segment drop, shipping and mirroring
internal/ledger    accounts, transfers, journal, writer with group commit, idempotency, snapshots, queries, invariants
internal/recon     statement CSV parser and matcher
internal/replica   follower: copies the leader's log over HTTP, applies it and measures its lag
internal/webhook   webhook dispatcher: signed deliveries, retries with backoff, dead letters
internal/api       HTTP API, auth, errors, logging, metrics wiring
internal/metrics   Prometheus text and OpenMetrics exposition, with exemplars
internal/trace     W3C traceparent, server spans, sampling and the writer's stages
internal/otlp      OTLP/HTTP JSON trace exporter: bounded queue, batches, retries
examples/demo.sh   walkthrough against a running server
examples/webhook   webhook receiver: verifies signatures, applies each entry once across crashes
examples/wallet    wallet and payout application: holds, captures, batches, webhooks and reconciliation
examples/replication a leader and two followers in Docker Compose, and a failover drill against them
deploy/monitoring  Prometheus rules and alerts, a Grafana dashboard and a Compose stack with Jaeger
```

## License

MIT
