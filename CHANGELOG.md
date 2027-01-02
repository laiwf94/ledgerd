# Changelog

All notable changes to ledgerd. Each entry names the roadmap issue it came
from. Versions follow [Semantic Versioning](https://semver.org/) once 1.0 is
released; until then the API and the on-disk formats may change between
releases, and [docs/DESIGN.md](docs/DESIGN.md#on-disk-formats) documents the
current formats.

## Unreleased

### A retried keyed account command keeps its roll-up after a restart (#104)

#### Fixed

- Snapshots dropped `children` and `rollup` from the account that a keyed
  account command (`create_account`, `freeze_account`, `unfreeze_account`,
  `close_account`, `set_limit`) returned. After a restart, a retry of that
  request was answered without them. Snapshot format 18 keeps both. Files
  in older formats still load.

### Client ecosystem: OpenAPI, Go client, CLI and history checker (#33)

#### Added

- `api/openapi.yaml` describes every endpoint, request and response
  field, query parameter and error code in OpenAPI 3.1. Tests hold it to
  the server: they fail on any route, field, parameter or code the spec
  lacks or the server does not have. They use a test observer of decoded
  bodies and JSON responses, reflection over the Go types, validation of
  real responses, probing for query parameters and `go/ast` for error
  codes.
- A typed Go client in `client/go` for every endpoint, on the standard
  library alone:
  - every keyed write gets a generated `Idempotency-Key` (or the
    caller's, `WithIdempotencyKey`) that every attempt reuses;
  - lost answers, timeouts, 5xx and retryable codes are retried with
    capped, jittered doubling backoff that honours `Retry-After` and stops
    at the context's deadline (30 s for a call without one). Webhook,
    replication and admin writes are retried only when they cannot have
    run;
  - read-your-writes through `min_seq` (`WithReadYourWrites`), typed
    errors (`*ledgerd.Error` with the code, request ID and details),
    iterators over every page, and `StreamEntries`, which follows the live
    journal and resumes with `Last-Event-ID`.
- `ledgerctl` (`cmd/ledgerctl`), the command line for operators over the
  Go client: `status`, accounts, transfers, statements, reconciliation,
  backups, replication segments, fencing and promotion, `verify` (on the
  server, or an export offline) and `export`, which keeps a download only
  if it verifies against the server's key. Output is a table or, with
  `-o json`, exactly the API's JSON. `-key` sets the `Idempotency-Key` so
  a command run again after a lost terminal moves money once. Exit codes:
  0 done, 1 refused or a check failed, 2 bad usage, 3 no answer from the
  API.
- `cmd/histcheck`, a black-box history checker. It runs the real binary,
  drives it over HTTP with concurrent clients making keyed moves, holds,
  posts, voids and reversals, and kills it with `SIGKILL` at random. After
  a final kill and restart, every acknowledged transfer must exist exactly
  once, an unanswered one at most once and a refused one not at all. No
  transfer may exist that no client asked for, every balance must equal
  its transfers, the invariant check must pass, and `ledgerd verify` must
  find the directory sound after a clean stop. Exit codes 0 to 3; `-seed`,
  `-history` and `-json`.
- A nightly CI job (`.github/workflows/nightly.yml`) runs histcheck for
  30 minutes: 8 clients at 500 operations a second, a kill every 0.5 to
  5 s, 256 KiB segments and the date as the seed. The report goes to the
  job summary, and a failed run keeps its data directory, history and log
  as an artifact. It can also be started by hand with another duration or
  seed.
- `examples/wallet`, a wallet and payout application on the Go client:
  top-ups in an atomic batch, orders held then captured in full, in part
  or voided, merchant payouts as a batch of pending transfers the bank
  settles or rejects, a signed webhook receiver whose own view of every
  account must equal the ledger to the cent, and the bank statement
  reconciled until no break is left.
- `client/conformance`, the conformance suite every client library runs:
  six cases of requests and recorded responses from an empty ledger
  (accounts, transfers, holds, batches, monitors, authentication). They
  cover every accounts, transfers and monitors operation and twelve error
  codes, with a replay server that checks each request on the wire. The
  format is documented for libraries in other languages.

#### Changed

- `examples/demo.sh` runs the wallet example as step 16 (invariants are
  now step 17): a built copy from `LEDGERD_WALLET`, otherwise `go run`, and
  skipped without Go. `LEDGERD_WALLET_LISTEN` and `LEDGERD_WALLET_HOOK_URL`
  let a server in a container reach its webhook receiver.

#### Fixed

- `examples/wallet` registered its webhook with the admin token, which
  only `/v1/admin` takes, so it was refused (401) by any server with
  `LEDGERD_ADMIN_TOKEN` set, as in the Docker setup. The API key, which
  needs the `admin` permission, now registers it; the admin token is used
  only for the invariant check. Found by running the demo against the
  container.
- The spec left `Idempotency-Key` out on the saved reconciliation and the
  three webhook writes, although the server keeps their results under the
  key. Found by the Go client's contract tests.
- `TestAlertsMatchTheJournal` used random transfer IDs, so its seeded
  workload varied between runs and sometimes crossed the monitors fewer
  than the 20 times the test asks for (#103). It now uses sequential IDs.

#### Tests

- The client's contract tests call all 49 operations on a real server
  with the first answer to every request lost on the way back; each keyed
  write must come back as a replay of its first run. Eight clients make
  320 transfers while every third write's answer is lost, and every
  balance, version and the transfer count must come out exactly once.
- Every `ledgerctl` command runs against the real API on a ledger on
  disk, in both output formats, including a promotion and a fence, and the
  paths where `export` keeps a bad download out of place (#102).
- histcheck's checker is broken 23 ways a faulty server could break a
  history, and must name each. End to end it must pass under kills every
  200 to 600 ms, and must fail a server with no data directory for lost
  writes. `TestNightlyWorkflow` parses the nightly job's command line with
  histcheck's own flags.
- The conformance cases run against a real server on every build, against
  the spec and against a fresh recording, and the Go client passes them
  all.
- The wallet example runs against the real API and dispatcher, also with
  every other webhook answer lost, against a server with an admin token,
  and with a key lacking the `admin` permission, which must stop it before
  it writes anything. `TestDemoScript` runs it as part of the
  demo against the real binary twice, built and through `go run`, and
  requires that no webhook endpoint is left behind.

### Backups, point-in-time restore and observability (#32)

#### Added

- Online backups: `POST /v1/admin/backup` (body `{"name": ...}`, optional)
  copies the running ledger into `LEDGERD_BACKUP_DIR/<name>` without
  pausing writes (`Ledger.Backup`). The log is pinned so no needed segment
  is dropped. A leader takes a fresh snapshot between two batches. The
  backup then copies the snapshot and the segments from the one holding its
  record on, each up to its length when opened, with lengths and CRC-32C
  checked. The result is a data directory that `Open` and `ledgerd verify`
  accept as it is. Its `backup.json` (`ledgerd-backup 1`) lists every
  file's length, CRC-32C and SHA-256. The copy is built under
  `.<name>.partial` and renamed into place when complete. Followers and
  ledgers with snapshots off can be backed up too. The answer is 201 with
  `name`, `path`, `duration_ms` and the manifest. It is 409
  `backups_disabled`, `already_exists` or `backup_in_progress` when it
  cannot run, and 502 `backup_target_failed` when an upload fails. Metrics
  `ledgerd_backups_total{result}` and `ledgerd_backup_bytes_total`.
- Point-in-time restore: `ledgerd restore [-to-seq N | -to-time T] [-json]
  <backup or directory of backups> <new dir>` (`ledger.Restore`). It
  checks the manifest's layout and every file's length, CRC-32C and
  SHA-256. From a directory of backups it uses the one that reaches the
  point with the least log to replay. It copies the snapshot and the log
  cut just after the chosen record, without re-encoding anything, and keeps
  the new directory only when it verifies as sound and ends at that record.
  `-to-seq` is the `Ledger-Seq` a write answered with. `-to-time` keeps
  every record written at or before T, and reports `exact: false` when the
  backup ends first. Exit codes: 0 restored, 1 damaged or unsound
  (directory removed), 3 could not run. `wal.ScanRecords` gives each
  record's end offset.
- Backup targets (`internal/backup`): `backup.Target` with a directory
  target, which renames the staged copy into place, and an HTTP PUT target
  (`LEDGERD_BACKUP_URL`, `LEDGERD_BACKUP_TOKEN`, `LEDGERD_BACKUP_CHUNK`).
  The HTTP target stages under `LEDGERD_BACKUP_DIR`, checks each staged
  file against the manifest, and uploads every file to
  `<url>/<name>/<path>`, `backup.json` last. Each request carries RFC 9530
  `Repr-Digest` and `Content-Digest`. Network errors, 408, 425, 429 and 5xx
  are retried with jittered doubling backoff that honours `Retry-After`.
  Files over a chunk (8 MiB) go up in `Content-Range` chunks and resume
  from what the receiver holds. The token is sent only over https or to
  loopback.
- Where a write spends its time: the histogram
  `ledgerd_write_stage_seconds{stage=queue|apply|fsync|respond}`, recorded
  by the writer (queue, apply, fsync, once per batch) and the caller
  (respond). New `internal/trace` parses W3C `traceparent` and
  `tracestate` and continues the caller's trace under a new server span.
  Request logs carry `trace_id`, `span_id`, `parent_span_id` and, for a
  write, `queue_ms`, `apply_ms`, `fsync_ms` and `respond_ms`. `/metrics`
  serves OpenMetrics 1.0 when the scrape asks for it, with exemplars from
  sampled traces on the stage and request histograms. The write path still
  makes 6 allocations.
- OTLP trace export (`internal/otlp`, on `net/http` and `encoding/json`
  alone): each sampled request is a server span named for its route, with
  method, route, status and request ID, and a write adds a child span per
  stage. Spans go into a bounded queue, never blocking a request. They are
  sent in batches of 512 or every second, retried with backoff and
  `Retry-After`, and flushed at shutdown. `LEDGERD_OTLP_ENDPOINT` and
  `LEDGERD_OTLP_HEADERS` configure the collector. `LEDGERD_TRACE_SAMPLE`
  (default 0) samples the traces that start at ledgerd by trace ID, as
  OpenTelemetry's ratio sampler does. Metrics
  `ledgerd_otlp_spans_exported_total`, `ledgerd_otlp_exports_total`,
  `ledgerd_otlp_spans_dropped_total{reason}`,
  `ledgerd_otlp_export_failures_total` and
  `ledgerd_otlp_export_duration_seconds`. Handing a span over costs 17 to
  29 ns without allocating, and only sampled requests pay it.
- A monitoring stack in `deploy/monitoring`:
  - `ledgerd.rules.yml` has the recording rules the dashboard reads and 16
    alerts labelled `page`, `warn` or `info`, with promtool unit tests.
  - A Grafana dashboard covers requests, the write stages with exemplars
    that open the trace in Jaeger, storage, backups, replication,
    integrations, reconciliation and process cost.
  - A Compose stack runs a leader, a follower, Prometheus, Grafana, Jaeger
    and a load client.
  - `cmd/ledgerd/monitoring_test.go` checks that every metric and label
    value they name is exposed by a running leader and follower.
  - `deploy/monitoring/check.sh` (CI job `monitoring-stack`) starts the
    stack and checks it live.
- `/metrics` exposes `process_start_time_seconds`,
  `process_cpu_seconds_total`, `process_resident_memory_bytes` (Linux),
  `go_goroutines`, `go_memstats_heap_inuse_bytes`, `go_memstats_sys_bytes`
  and `go_gc_cycles_total`, read at scrape time without stopping the world.

#### Changed

- The replication alert rules moved from `examples/prometheus` to
  `deploy/monitoring/prometheus`.
- `LEDGERD_BACKUP_DIR` is created (mode 0700) at start when it does not
  exist. A directory that cannot be made stops the server at start (#101).

#### Fixed

- A missing `LEDGERD_BACKUP_DIR` was found only at the first backup, which
  answered a bare 500 (#101). Found by the end-to-end backup test.
- `ledgerd_idempotent_replays_total` existed only after the first replay,
  so a panel showing its rate had no data. It is now registered at start.
- `LedgerdNoRecentBackup` fired at once on a node backed up before its
  first scrape. It now waits until the counter has been watched for its
  whole 26-hour window.
- `TestBackupUnderLoad` let its writers keep committing while each backup
  was checked, which ran the ledger package past the test timeout on a slow
  machine. The writers now pause during those checks.

#### Tests

- `TestBackupUnderLoadRestoreCompare` takes two backups of the real binary
  over the admin API while 8 clients send keyed transfers, holds, posts,
  voids and reversals. It restores from the directory of backups to each
  backup's snapshot record, last record, two records in between and a
  time. At each restored journal head:
  - every account and the journal feed must equal the live server's read
    with `as_of_seq` there, byte for byte;
  - every balance must equal the clients' answered requests up to that
    head;
  - each of those requests must replay by its key as the same transfer;
  - nothing created later may exist;
  - every invariant must hold.
- Backups taken while 4 writers commit, with segment rolls and drops
  during each copy, must match their manifests, verify, open at their last
  record and hold a consistent prefix of each writer's transfers. A backup
  of the whole log is restored to every record and to every command's
  time, and each restore must equal the live ledger there.
- A resumable PUT receiver that fails on purpose (503s, 429 with
  `Retry-After`, cut connections, half-kept chunks, wrong digests). Every
  upload must arrive byte for byte with `backup.json` last, resume from
  what is held, and give up after the retry budget or at once on 403.

### Read replicas and fenced failover (#31)

#### Added

- A leader and two followers in Docker Compose
  (`examples/replication/compose.yml`, whom each node follows set by
  `NODEn_FOLLOWS`) and a failover drill against them
  (`examples/replication/drill.sh`): read-your-writes on both followers,
  `node2` promoted while a client writes to `node1`, every write `node1`
  acknowledged found on `node2` and replayed by its idempotency key,
  `node1` fenced across a restart, the cluster rebuilt around `node2`
  (`node3` repointed, `node1` back as a follower, `node2` restarted
  without `LEDGERD_FOLLOW`), and the same log, balances and invariants on
  all three with `ledgerd verify` passing on each volume. CI runs it as
  the `replication-drill` job.
- Replication lag metrics and alerts: a follower reads the leader's
  position from every segment read (`Ledger-Seq` and the segment's
  records) and exposes `ledgerd_follower_lag_records`,
  `ledgerd_follower_lag_seconds` (time since it last held everything the
  leader had; it keeps growing while the leader does not answer) and
  `ledgerd_follower_leader_seq`, removed once it is promoted, plus the
  histogram `ledgerd_follower_apply_seconds`. New
  `deploy/monitoring/prometheus/replication.rules.yml` records shipping throughput
  and alerts on a lagging follower, failing fetches, slow applies and
  reads answered `lagging`; a test checks every metric it names. In Go:
  `replica.Follower.Lag`.
- Promotion loses nothing a reachable old leader acknowledged: the
  follower fences the old leader first, then copies the rest of its log
  (`replica.CatchUp`, each request carrying the new epoch) and only then
  appends its epoch record. The answer's `old_leader` adds `caught_up` and
  `records_copied`. A failover drill kills a leader with SIGKILL mid-batch,
  restarts it while stale clients keep writing to it and its follower is
  partitioned off, promotes the follower, and proves that every
  acknowledged request replays on the new leader and that the old leader
  accepted nothing after the fence.
- Manual promotion with fencing: `POST /v1/admin/promote` makes a
  follower the leader in place. It stops copying, appends an `epoch`
  record one past any epoch it has seen, takes writes, runs expiries and
  snapshots and delivers webhooks, and tells the old leader with the new
  `POST /v1/replication/fence` (same unscoped `admin` key as the log). A
  fenced leader writes the epoch to `FENCE`, appends nothing more, not even
  after a restart, and answers writes with 421 and the new code `fenced`
  and `/readyz` with 503 `fenced`. Replication requests carry the
  caller's epoch in `Ledger-Epoch` and fence a server behind it; responses
  carry the server's. Snapshot records carry the log's epoch so it
  survives segment drops. `/readyz` and `ledgerd verify` report the epoch
  and the fence. Metrics `ledgerd_epoch`, `ledgerd_fenced` and
  `ledgerd_promotions_total`. In Go: `Ledger.Promote`, `Ledger.Fence`,
  `Ledger.Epoch`, `replica.Fence` and `api.Config.Promote`.
- Log shipping: `GET /v1/replication/segments` lists the log's segments
  with their lengths, CRC-32C and seal state, the next index and the chain
  head; `GET /v1/replication/segments/{first}?offset=N` streams one
  segment's bytes exactly as on disk from offset N, so a copy resumes where
  it stopped, with the segment's length and the CRC-32C of everything up
  to it in `Ledgerd-Segment-*` headers. Only whole, durable batches are
  sent, reads never wait for the writer, and a dropped segment is 410
  `segment_dropped`. Needs an unscoped `admin` key. Counted in
  `ledgerd_replication_shipped_bytes_total` and
  `ledgerd_replication_segment_reads_total`.
- Follower mode: `LEDGERD_FOLLOW=<leader url>` with `LEDGERD_FOLLOW_KEY`
  (and optionally `LEDGERD_FOLLOW_POLL`, default 100ms) runs a read-only
  copy of a leader. It copies the leader's log byte for byte through the
  shipping endpoints, checking every record's checksum and chain link and
  every seal before an fsync, applies the records as recovery does while
  serving every read endpoint and the invariant checker, writes a snapshot
  wherever the leader's log records one and drops its own old segments,
  and resumes from its own log after a restart or SIGKILL. Writes get 421
  with the new code `read_only`; expiry sweeps and webhook deliveries run
  only on the leader. A broken response is resumed after its last whole
  line; a diverged log, a refused key or a segment the leader dropped
  changes nothing and is logged. `/readyz` reports `role`. Counted in
  `ledgerd_follower_fetches_total{result}`,
  `ledgerd_follower_records_applied_total` and
  `ledgerd_follower_bytes_applied_total`. In Go: `ledger.Options.Follower`,
  `Ledger.ApplyShipped`, `Ledger.LogTail`, `wal.Log.Mirror` and
  `internal/replica`.
- Seeding a follower from the leader's snapshot: `GET
  /v1/replication/snapshot` streams the newest snapshot with its number,
  log record, the segment holding that record and its CRC-32C in
  `Ledgerd-Snapshot-*` headers (`ledgerd_replication_snapshot_reads_total`).
  A follower whose copy would continue in a segment the leader has dropped
  (a new one, or one that fell behind) stages the snapshot and the log from
  that segment in `<data>/seed/`, checks the copy with a full trial
  recovery and only then swaps it in for its old log and snapshots; an
  install interrupted by a crash is finished or discarded on the next
  start, never left half done. At start this happens before the ledger
  opens; a follower that falls behind while running closes, seeds itself
  and serves again in the same process. Failed attempts are retried and
  counted in `ledgerd_follower_seeds_total{result}`. Copying a stopped
  leader's data directory is no longer needed. In Go: `Ledger.OpenSnapshot`,
  `ledger.Seed`, `ledger.LogStart`, `wal.Create`, `wal.NewestSegment`,
  `replica.Seed` and `Follower.Behind`.
- Read-your-writes: every authenticated response carries `Ledger-Seq`,
  the index of the newest log record the server's state reflects, and every
  read endpoint takes `min_seq=N`. A follower behind N holds the read until
  it has applied record N, for at most `LEDGERD_READ_WAIT` (default 2s, up
  to 1m, 0 for no wait), and otherwise answers 503 with the new code
  `lagging`, `Retry-After: 1` and its `seq`, the `min_seq` and
  `lag_records`. Positions count log records, so writes that add no journal
  entry, such as opening an account, are covered too. `/readyz` reports
  `seq`. Counted in `ledgerd_read_waits_total` and
  `ledgerd_read_lagging_total`. In Go: `Ledger.Position`,
  `Ledger.WaitPosition` and `api.Config.ReadWait`.

### Performance baseline and the leader benchmark (#30)

#### Added

- Caps on what the ledger holds in memory: `LEDGERD_MAX_ACCOUNTS`,
  `LEDGERD_MAX_OPEN_TRANSFERS` and `LEDGERD_MAX_IDEMPOTENCY_KEYS`
  (`ledger.Options.MaxAccounts` and the like), off by default. A request
  past a cap gets 429 with the new code `resource_exhausted`; it is not
  written to the log and does not spend its idempotency key, so the same
  request runs once there is room. Recovery ignores the caps, so lowering
  one below what a ledger holds only refuses new work. Refusals are counted
  in `ledgerd_capacity_refusals_total{cap=...}`.
- `BenchmarkScale` builds, closes and reopens a ledger of N entries and
  reports live heap per entry, peak RSS, snapshot size and startup time,
  with a heap profile on request. At 5 million entries: 789 bytes of heap
  per entry after a reopen, 5.8 GB peak RSS and 28.7 s to start from the
  snapshot (DESIGN.md, "What a large ledger costs").
- Preallocated log segments and `fdatasync` on Linux. The newest segment
  is reserved 4 MiB at a time ahead of the write position with
  `fallocate` (`wal.Options.Preallocate`, never past the segment size),
  and log, manifest and snapshot files sync with `fdatasync`, so an append
  flushes data only. One durable 200-byte append costs 44 µs instead of
  77 µs, and one client commits 14,200 transfers/s on disk instead of
  9,400 (ext4, 4 vCPU VM). macOS keeps `F_FULLFSYNC` and does not
  preallocate. Zeros at the end of the newest segment are reserved space,
  never log data; a seal cuts them off, and `ledgerd verify` shows them as
  `+N reserved` (`reserved` in JSON). `BenchmarkFlush` measures the four
  combinations, and CI prints it on Linux and macOS, where the log's tests
  now also run.

- `cmd/ledgerbench`, an HTTP load generator. Arrivals are offered on a
  fixed timetable (`-rate`, evenly or `-arrival poisson`) and each latency
  runs from the arrival's due time, so stalls are charged to every request
  queued behind them; `-rate 0` runs a closed loop. Latencies go into
  HdrHistogram-style histograms (within 0.79%, about 2 ns a record) and are
  reported as p50, p90, p99, p99.9 and max per arrival and per kind of
  request, with failures counted by status and code and every offered
  arrival accounted for as completed, failed or unsent. Workloads:
  `transfers`, `two-phase`, `hot` and `reads`, behind a `Target` interface
  other ledgers can implement. `-pid` samples the server's resident memory
  on Linux; `-json` writes the full report with raw histogram buckets.
- `ledgerbench -target formance` drives Formance Ledger's v2 API with the
  same workloads: accounts are created by setting metadata, transfers are
  one forced posting, and holds move the amount to an escrow account and
  on to the credit account or back.
- `ledgerbench -docker IMAGE` runs the target in a container on the same
  machine (`-docker-flag`, `-docker-arg`, `-docker-port`), times its cold
  start from `docker run` and from the process starting to the first ready
  answer, reports the image size, samples the container process's
  resident memory and removes the container afterwards. The image size is
  the sum of its uncompressed layers from `docker image history`; `docker
  image inspect` also counted the compressed blobs under Docker's
  containerd image store, so ledgerd's image was first given as 18.4 MiB
  rather than 14.0 MiB (#90).
- `ledgerbench -target tigerbeetle -url tcp://host:port` drives a
  TigerBeetle 0.18 replica over its binary protocol, written in Go with the
  standard library: AEGIS-128L header and body checksums (checked against
  TigerBeetle's test vectors, about 2.6 µs a request), a registered session
  per worker with request numbers and the reply hash chain, multi-batch
  bodies, and evictions reported by reason. Transfers, pending transfers,
  posts and voids are one event per request, and balances are
  `lookup_accounts`. `-tb-cluster`, `-tb-ledger` and `-tb-release` match
  the cluster under test. A failed or cancelled request replaces its
  session; a refused event is counted by its result name.
- `bench/run.sh` runs the head-to-head benchmark. ledgerd, TigerBeetle
  0.18.0 and Formance Ledger v2.4.19 each run in Docker on the same
  machine, Formance with a fresh PostgreSQL 16.6 for every run whose
  memory is counted as summed PSS. Each target gets five workloads, and
  `bench/run.sh table` turns the raw reports into tables. The TigerBeetle
  and Formance images are built from the release archives, checked
  against pinned SHA-256 sums.
- `bench/RESULTS.md` gives the hardware, versions, method and all three
  ledgers' figures from one machine, with the raw reports in
  `bench/raw/`. Through Docker's published port with every write synced,
  a closed loop of 64 workers committed 17,000 transfers/s on ledgerd
  (p99 11.1 ms), 2,200/s on TigerBeetle one event per request (p99 53 ms)
  and 481/s on Formance with PostgreSQL (p99 302 ms); ledgerd served
  29,800 balance reads/s at 27.7 MiB. At 2,000 arrivals/s offered,
  ledgerd and TigerBeetle kept up and Formance served 10,094 of 60,000.
- `ledgerbench -tb-sessions` (32 by default) caps the TigerBeetle
  sessions, and workers beyond it share them.
- A benchmark gate in CI. `.github/workflows/bench.yml` runs
  `bench/gate.sh` on every pull request against main, and on every push to
  main against the commit before it: it builds ledgerd at the base and at
  the change, runs both on the same runner from
  fresh processes with every transfer fsynced, five rounds in alternating
  order, and fails when the median closed-loop throughput, the median p99
  of an open loop at 4,000 transfers/s or the median peak RSS is more
  than 5% worse, or when any arrival fails. It can also be run by hand
  against any commit. `ledgerbench compare BASE_DIR HEAD_DIR` judges two
  sets of `-json` reports (`-threshold`, `-markdown`). On a 4 vCPU VM an
  A/A run agreed within 2.6%, and 12 µs of extra work per transfer was
  caught as a 12.3% throughput loss.
- `bench/RESULTS.md` lists the roadmap's performance targets and where
  each stands.

#### Changed

- The journal is held compactly in memory: 64 bytes per entry and 24 per
  line instead of 128 and 64, with accounts and currencies numbered and
  rare fields (timeouts, rates, lines in a second currency) behind one
  pointer. A single-phase transfer's entry costs 112 bytes instead of 252,
  so at 5 million entries the heap falls from 789 to 637 bytes per entry
  and peak RSS from 5.8 GB to 4.47 GB, with startup at 26.3 s. The API,
  the feed, the export and the snapshot format are unchanged, and the
  write path is no slower. A ledger holds at most 4,294,967,295
  accounts and refuses more with `resource_exhausted` (DESIGN.md, "The
  compact journal").

- Transfers are held compactly in memory. A single-phase transfer, which
  says nothing its journal entry does not, is now one 8-byte slot in a
  sharded hash index of creating entries, built back from the entry when
  read; references and metadata sit in a small side record, and every other
  transfer is kept whole as before. At 5 million entries the heap falls from
  637 to 214 bytes per entry and peak RSS from 4.47 GB to 2.32 GB; startup
  is 28.5 s against 26.3 s, since the invariant check now builds each
  transfer. 20 million entries run in 8.87 GB peak RSS and start in 132 s;
  50 million do not fit 16 GB yet. The API, the snapshot format and the write
  path's 6 allocations per transfer are unchanged. A snapshot whose plain
  transfer disagrees with the entry that created it is refused on load
  (DESIGN.md, "Compact transfers").

- 50 million entries run on one 16 GB machine: 12.86 GB peak RSS for the
  whole build, close and reopen, and 147 s to start from the snapshot. The
  journal's slots and long account histories are stored in fixed-size
  chunks, so nothing the size of the ledger is copied to grow; the
  invariant checker visits transfers and history rows in one ordered pass
  over the journal instead of sorting every transfer ID and reading at
  random; and snapshots (format 14) list transfers in the order of their
  creating entries, so writing one sorts nothing and loading one reads in
  order. Startup is linear again: 2.66 µs per entry at 5 million and 2.67
  µs at 20 million (53 s, down from 132 s, with peak RSS 7.16 GB down from
  8.87 GB). Format 13 snapshots still load (DESIGN.md, "What a large
  ledger costs").

- The write path allocates only what it hands on. The writer reuses one
  transaction from batch to batch, including the account copies whose
  fields commit copied back into the state, along with its batch, result
  and record slices. `Do` takes requests and their reply channels from a
  pool. A batch's log records are encoded into one kept buffer (still
  byte for byte what `json.Marshal` gives), and the log frames them in
  another. A single transfer through `Do` now makes 6 allocations and
  1,800 heap bytes, down from 26 and 4,260 (`BenchmarkWritePath`, and
  `TestWritePathAllocs` holds it there). One client in memory runs 84,000
  transfers/s, up from 64,000, and a batch of 8,190 runs at 5.0
  allocations and 2.3 KB per transfer, down from 6.1 and 4.0 KB.
- Account history is stored compactly: each row is the difference from
  the row before (a header byte, a varint sequence step and a zig-zag
  varint for each total that changed), with a mark every 32 rows holding
  the full sequence and balance. Over 200,000 commands a row takes 7.6
  bytes on 1,000 accounts and 6.6 on a hot account, down from 61.4 and
  56.5 (`BenchmarkHistory`); a balance as of an entry takes up to 0.15 µs
  longer to read. Formats on disk are unchanged.
- The HTTP router makes one allocation per request for its response
  wrapper, request ID and principal, sets fixed headers from shared
  values, caches each route's request counters by status code, logs with
  typed attributes, and reads bodies into pooled buffers. A single
  transfer through the handler makes 52 allocations, down from 89, about
  19 of them the test harness's (`BenchmarkBatchHTTP`).

#### Fixed

- Against a live TigerBeetle 0.18.0 replica, ledgerbench opened a session
  per worker, but the replica serves 32 client connections and closes the
  rest as they connect, so with 64 workers about 3,000 requests a run
  failed at register with EOF. Sessions are now capped at `-tb-sessions`,
  a register the replica closes says so, and the test replica enforces
  the same limit.

### Access control and tamper evidence (#29)

#### Added

- Scoped API keys: `LEDGERD_KEY_FILE` names a JSON file of keys, each with
  an `id`, a `secret`, `permissions` (`read`, `write`, `reconcile`,
  `admin`) and optional `accounts` prefixes. Every route needs one
  permission (403 `permission_denied` without it), and with prefixes every
  account a request reads or changes, including each posting and
  precondition of a transfer or batch and the postings of a transfer being
  posted, voided, increased, extended or reversed, must begin with one of
  them. The check runs in the API layer before the ledger sees a command.
  Scoped keys must narrow listings and feeds to their accounts, see
  transfers, monitors and runs outside their scope as not found, and cannot
  call the metrics, the export or webhooks. The file is strict JSON and
  checked whole before storage opens. `LEDGERD_API_KEYS` keys keep every
  permission and are named `env-1`, `env-2`...; either source may be used
  alone. Request logs carry the key's `id`.
- Key reload without a restart: `SIGHUP` or `POST /v1/admin/keys/reload`
  reads `LEDGERD_KEY_FILE` again, checks it as at start and swaps the whole
  key set atomically; a bad file changes nothing (422 `invalid_key_file`).
  Requests in flight finish on the key they were admitted with, entry
  streams whose key is removed or changed are closed, and every reload or
  failed reload writes an audit log line naming the keys added, removed and
  changed. New metrics `ledgerd_api_keys`, `ledgerd_api_key_generation`,
  `ledgerd_api_key_reloads_total{result}` and
  `ledgerd_entry_stream_revoked_total`. A reload of 1,000 keys takes about
  3 ms.
- Hashed key storage and key expiry: a key in `LEDGERD_KEY_FILE` can give
  `secret_sha256` (the hex SHA-256 of its secret) instead of `secret`, and
  a `LEDGERD_API_KEYS` entry `sha256:<hex>` likewise, so the server never
  stores a secret; `ledgerd key-hash` hashes a secret from standard input
  and `ledgerd key-hash -new` makes a random one with its digest. Tokens are
  compared with every key's digest in constant time as before. A key's
  optional `expires_at` makes it answer 401 `key_expired` from that instant
  and ends entry streams it opened; expired keys are warned about at start,
  listed under `expired` by a reload, and
  `ledgerd_api_key_expiry_timestamp_seconds{key}` exposes each expiry.
- Per-key rate limits: token buckets set by `LEDGERD_RATE_LIMIT` and
  `LEDGERD_RATE_BURST` for every key, or a key's own `rate_limit`
  (`per_second`, `burst`; `per_second` 0 exempts it) in the key file. Every
  authenticated request takes a token and a batch one per transfer up to
  the burst; a key out of tokens gets 429 `rate_limited` with
  `Retry-After` before the ledger sees the request. At most one bucket per
  limited key, kept with its tokens across reloads. New metrics
  `ledgerd_rate_limit_requests_total{key,result}`,
  `ledgerd_rate_limit_tokens{key}` and `ledgerd_rate_limit_buckets`.
- `GET /v1/accounts?prefix=` lists the accounts whose ID begins with the
  prefix, walking only those.
- Hash-chained log: every record now carries the SHA-256 of the previous
  record's line (`<crc32c>:<sha256 of the previous line> <json>`), so a
  careful edit of any record, checksum and seal recomputed, breaks the next
  record's link. A broken link stops startup even on the last line, where a
  bad checksum would pass for a torn write. Snapshots (format 13) store the
  hash of their own log record, which startup and `ledgerd verify` compare
  with the log, so after a clean shutdown an edit of any record is refused;
  rewriting every link after an edit is refused at the next snapshot
  record. `ledgerd verify` reports each link, the chain head
  (`log.head`, `chain head:`), where the chain starts (`log.chained_from`)
  and each snapshot's stored head (`snapshots[].chain`). The chain costs
  about 0.33 µs per 300-byte record; a full replay of 1 million entries
  takes 9.0 s instead of 8.7 s and opening from a snapshot is unchanged.

#### Changed

- The log manifest is version 2 (`ledgerd-wal 2`). Logs written before the
  chain keep their unchained records and still read back; the first start
  of this version rewrites the manifest, and every record after links to
  the newest old one, so an older binary refuses the log instead of taking
  a chained last record for a torn write.
- Without `LEDGERD_ADMIN_TOKEN`, `/v1/admin` from loopback needs a key with
  the `admin` permission (every `LEDGERD_API_KEYS` key has it).

#### Fixed

- A key scoped to account prefixes and holding `admin` could call
  `/v1/admin/invariants`, whose violations and counts cover every account,
  and `/v1/admin/keys/reload` from loopback. Both now need a key without
  prefixes (403 `permission_denied`), like the metrics, the export and
  webhooks. Found by the new scope matrix.

#### Tests

- `TestPermissionMatrix` calls every keyed route with a key holding each
  of the 15 non-empty sets of permissions (615 calls) and with no key or
  an unknown one: a key passes exactly when its set holds the route's
  permission. It replaces the single-permission test.
- `TestScopeMatrix` runs a key holding every permission but scoped to
  `t1:` against every keyed route, each on a fresh ledger, and fails if a
  route has no case: 77 calls outside the scope (other tenants' accounts,
  missing and too-short prefixes, unnarrowed listings and feeds, transfers
  with one posting outside, other tenants' monitors and runs, endpoints
  over every account) must be refused with 403, or with the ledger's own
  404 byte for byte as for an ID that does not exist, without the log
  moving; then 32 calls inside the scope must succeed.
- Chain tampering: at every position of a log, a record deleted, copied
  after itself, swapped with the next or followed by a well-linked forged
  record is damage that `wal.Open`, `Read` and `Inspect` refuse and cannot
  repair as a torn write; deleting the newest record leaves a sound log
  with a different head. After a clean shutdown the same rewrites of every
  ledger record, the snapshot record included, stop startup and `verify`
  reports the directory damaged (deleting the snapshot record leaves the
  snapshot with no record in the log). This adds to the careful edit of
  every record already tested.
- `TestRateLimitFairnessUnderABatchFlood`: one key floods with batches of
  20 transfers from 12 connections while three keys write steadily under
  the same limit. Every steady write lands, and the flood's admitted
  transfers stay within burst + rate x time counted in transfers; a flood
  that ignores `Retry-After` mostly starves itself (4 or 5 batches in
  about 1.8 s against a bound of about 800 transfers).
- `TestAccessControlEndToEnd` runs the real binary with a key file of
  digests only. A read-only reporting key reads balances and is refused a
  transfer, a hold, a batch, an account and a key reload with 403, with the
  journal and balances unchanged. The reporting and writing keys are then
  rotated live (new IDs by `SIGHUP`, clients moved, old IDs removed by the
  reload endpoint) while three writers and two readers keep sending: no
  request fails, the retired secrets get 401 and the balances equal every
  acknowledged transfer. After a clean stop, one transfer record inflated
  in both postings with its checksum recomputed and its link kept stops
  startup with `hash chain broken` and `ledgerd verify` reports the copy
  damaged; the untouched directory restarts to the same balances.

### Reconciliation v2 (#28)

#### Added

- Saved reconciliation runs: `POST /v1/accounts/{id}/reconcile?save=true`
  (optionally `&id=`) stores the report as a run in the log with a
  `save_reconciliation` command: the period, the window, the journal head it
  was computed against and every match and break with its statement line
  and ledger movements. `GET /v1/reconciliations` lists runs with their
  summaries (`?account=&after=&limit=`) and `GET /v1/reconciliations/{id}`
  returns one with its matches and breaks. `POST .../confirm` and
  `POST .../reopen` review matches by id or all at once, with a note, and
  are logged as `confirm_matches` and `reopen_matches`. The writer checks
  every run against the journal before accepting it (each movement is a
  posted change on the account with the journal's amount, transfer and
  date; nothing appears twice; each match and break is what its kind says),
  and the same check runs on snapshot load and in the invariant checker
  (rule 11). Runs survive replay and are carried in snapshots (format 11)
  and compared by `ledgerd verify`. Limits: 10,000 runs, 2,000,000 matches
  and breaks in all.
- Many-to-one matching for payout batches: a statement line left unmatched
  by the one-to-one passes can match two or more movements that sum to it
  exactly, those whose transfers carry its reference (`reference_batch`)
  or, after the amount-and-date pass, those within the window
  (`amount_date_batch`). A batch match lists its `postings`. A bounded
  subset-sum search finds the set and proposes it only when it is the only
  one; lines with two or more are counted in `batch_ambiguous`, and lines
  whose search ran out of its step budget (50,000 per line, 2,000,000 per
  reconciliation) or had more than 256 candidates in `batch_searches_cut`.
  Saved runs keep batches of up to 1,000 movements, and the ledger checks
  that they move the line's way, sum to it, are in journal order and carry
  its reference or lie within the window.
- Amount tolerances: `tolerance=` (an amount in the account's currency) and
  `tolerance_pct=` (a percentage of each statement line, up to 10%, with
  at most two decimals) let a line match one movement that differs from it
  by up to the larger of the two, after every exact match and batch. Such
  a match is labelled `reference_near` (a movement with the line's
  reference, tried before amount mismatches are reported) or
  `amount_date_near` (a movement within the window) and records
  `difference`, the line's amount minus the movement's. It is proposed only
  when the line and the movement are each other's only candidate; lines
  with a candidate but no unique one stay breaks counted in
  `near_ambiguous`, and lines whose search ran out of its step budget
  (10,000 per search, 1,000,000 per reconciliation) in `near_searches_cut`.
  The summary counts `near_matches`. Saved runs keep `tolerance` and
  `tolerance_bp`, and the ledger checks each near-match against the run's
  own tolerance. Snapshots move to format 12, which adds a run's
  tolerances; format 11 snapshots still load.
- ISO 20022 camt.053 statements: `POST /v1/accounts/{id}/reconcile` takes
  `application/xml` (or `text/xml`) as well as CSV. Every version of the
  message is read (`recon.ParseCamt053`); each booked entry is one line
  (amount signed by `CdtDbtInd`, booking or value date, the bank's entry
  reference as the external ID, and the batch `PmtInfId`, `EndToEndId`,
  creditor reference or remittance text as the reference), pending and
  information entries are skipped and counted, and `statement_account=`
  picks one account from a file holding several. The response's `camt053`
  lists the statements. The parser streams, is limited to 4 MiB, 10,000
  entries, 32 levels and 1,024 bytes of text per element read, refuses
  DTDs, and is fuzzed in CI (`FuzzCamt053`).
- Aging of open breaks: `GET /v1/reconciliations/breaks/aging`
  (`?account=&as_of=`) puts the open breaks of the saved runs into buckets
  of 0-2, 3-7, 8-30 and 30+ days since the item's date, each with counts by
  kind, the oldest date and totals per currency. A break stays open until a
  later run on the account names its statement line or movement; reopened
  matches count. The gauge `ledgerd_recon_open_breaks{bucket=...}` reports
  the same counts as of the clock. The report is computed from a summary
  rebuilt only when a run is saved or reviewed, so nothing new is stored.
  `metrics.Registry.LabeledGauge` registers one labelled gauge series.

- `examples/demo.sh` step 15 reconciles a bank's camt.053 statement for an
  operating account end to end: a card payout batch matched by its
  `PmtInfId`, a processing fee the bank charged 0.03 above the ledger's
  estimate matched as `reference_near` with `tolerance=0.05`, a wire matched
  by `EndToEndId`, a pending entry skipped and an unbooked bank charge left
  as a break. The run is saved and confirmed, the aging report and the
  `ledgerd_recon_open_breaks` gauge show the break, and once the charge is
  booked a second run closes it. `TestDemoScript` checks every line on two
  runs across a restart and that both saved runs survive it; see
  [docs/DESIGN.md](docs/DESIGN.md#a-camt053-payout-statement-end-to-end).

#### Changed

- `Ledger.Movements` also returns the journal head the movements were read
  at.
- Reference matching takes exact amounts for every line before it reports
  any amount mismatch, so a mismatch no longer takes a movement that a later
  line matches exactly.

#### Fixed

- A zero movement is no longer a near-match by reference for a line that
  takes money out: reference near-matching counted zero as moving a
  negative line's way, while near-matching by amount and date never did.
  The ledger only posts positive amounts, so this reached only callers of
  `recon.ReconcileWith` with zero movements.
- Reference matching no longer rescans every movement with a reference for
  each statement line: 10,000 lines against 100,000 movements under one
  reference took about 2 to 4 seconds and now take about 60 ms (#85).

#### Tests

- `TestMatchingAgreesWithModel` compares whole reconciliation reports with
  a naive model of the matching rules (`modelReconcile`: every search a
  scan of all lines and movements, every batch search a try of every
  subset) on 30,000 random statements mixing references, refunds, zero
  amounts, payout batches, fees and clusters of repeated amounts, with and
  without a tolerance. Every match, mismatch and break and every summary
  count must agree, and each kind of match and both ambiguity rules must
  be exercised hundreds of times. In each report the exact matches by
  amount and date must equal a maximum bipartite matching of what pass 1
  left, and the one-to-one matches, exact and near, must not exceed a
  maximum matching of the lines and movements outside batches.
  `TestAmountDateMatchingIsMaximal` now also runs with tolerances, where
  batches and near-matches must leave the maximum exact matching intact.

### Change feed, live stream, webhooks and export (#27)

#### Added

- The journal feed: `GET /v1/entries?after_seq=` returns journal entries
  in sequence order with their lines, filtered by `account=`, `kind=` (a
  comma-separated list) and `currency=`. Every page carries
  `next_after_seq`, the last sequence it examined, so a consumer resumes
  exactly where it stopped and never rescans entries a filter skipped, plus
  `has_more` and `head_seq`. A request holds the state lock only to note the
  journal's length, so feed readers never hold up commits. The feed serves
  the whole journal, also after the segments holding its first entries have
  been dropped behind snapshots.
- The live entry stream: `GET /v1/entries/stream` sends journal entries as
  Server-Sent Events with the feed's filters, each with its sequence as the
  event id, and resumes after `Last-Event-ID` when a client reconnects.
  Idle streams send `heartbeat` events whose id is the stream's position;
  each write has its own deadline (`StreamWriteTimeout`, 10 s), so a
  consumer that stops reading is disconnected; at most `MaxStreams` (1,024)
  are open. Streams read the in-memory journal themselves and wait on a
  wake-up the writer closes after each commit that appends entries, so the
  writer does no work per stream. Metrics: `ledgerd_entry_streams`,
  `ledgerd_entry_stream_events_total`,
  `ledgerd_entry_stream_slow_disconnects_total` and
  `ledgerd_entry_stream_refused_total`. Shutdown ends open streams instead
  of waiting for them.
- Signed webhooks: `POST /v1/webhooks` registers an endpoint with the
  feed's filters, a batch size and a starting position; `GET`, `DELETE` and
  `POST /v1/webhooks/{id}/replay` read, remove and replay it. Each delivery
  POSTs up to `max_batch` entries in sequence order with a
  `Ledgerd-Signature` header, HMAC-SHA256 over the timestamp and body under
  the endpoint's secret (generated when not given). The position moves only
  after a 2xx, with a logged `webhook_progress` command, so delivery is at
  least once and in order per endpoint across crashes and restarts.
  Failures are retried with jittered exponential backoff
  (`LEDGERD_WEBHOOK_TIMEOUT`, `LEDGERD_WEBHOOK_BACKOFF`,
  `LEDGERD_WEBHOOK_BACKOFF_MAX`, `LEDGERD_WEBHOOK_MAX_ATTEMPTS`), then kept
  as dead letters (up to 1,000 per endpoint, after which entries are held
  rather than dropped) that a replay redelivers. Endpoints, positions and
  dead letters are ledger state: logged, in snapshots (format 8), compared
  by `ledgerd verify` and checked by the invariant checker. Metrics:
  `ledgerd_webhook_attempts_total`, `ledgerd_webhook_dead_letters_total`,
  `ledgerd_webhook_redeliveries_total`,
  `ledgerd_webhook_entries_delivered_total`,
  `ledgerd_webhook_attempt_duration_seconds`, `ledgerd_webhook_endpoints`
  and `ledgerd_webhook_backlog_entries`.
- Journal export: `GET /v1/export?from=&to=&format=ndjson|csv` streams
  every entry of a period (dates or RFC 3339 times, either end open)
  without holding a lock or loading the period into memory, and ends with a
  manifest of the head, entry and row counts, the sequence range and the
  SHA-256 of the file with a checkpoint every 65,536 entries, signed with
  Ed25519. The key is `LEDGERD_EXPORT_KEY`, else `<data>/export.key` (made
  on first start), and `GET /v1/export/key` publishes the public half.
  `ledgerd verify-export` checks a file: exit 0 verified, 1 damaged, 2
  intact but no key given, 3 could not run. At most 4 exports run at once;
  a client that stops reading is cut off. Metrics:
  `ledgerd_exports_total`, `ledgerd_exports_failed_total`,
  `ledgerd_export_entries_total` and `ledgerd_export_bytes_total`.
- Balance monitors: `POST /v1/balance-monitors` watches an account's
  `posted`, `pending` or `available` balance with `less_than`,
  `less_than_or_equals`, `equals`, `not_equals`, `greater_than_or_equals`
  or `greater_than` a value; `GET` lists or reads them and `DELETE` stops
  one. Each entry that makes a condition true raises a `triggered` balance
  alert and each that makes it false a `cleared` one, carrying the entry,
  transfer and balance after it; `GET /v1/balance-alerts?after_seq=` pages
  through them like the journal feed, filtered by `monitor=` and
  `account=`, without holding the state lock. Alerts are derived from each
  commit's entries in journal order, so replay rebuilds them exactly;
  monitors and alerts are in snapshots (format 9), compared by
  `ledgerd verify` and checked by the invariant checker (item 10). Up to
  100,000 monitors, 1,000 per account. Metrics: `ledgerd_balance_monitors`
  and `ledgerd_balance_alerts`.
- Balance alerts through the feed, the live stream and webhooks:
  `alerts=include` or `alerts=only` (with `alert_monitor=` and
  `alert_account=`) on `GET /v1/entries`, `GET /v1/entries/stream` and
  `POST /v1/webhooks` makes every entry sent carry the alerts it raised.
  Positions, `Last-Event-ID`, dead letters and replays are journal ranges,
  so they cover alerts with nothing extra stored. Webhook endpoints keep
  their subscription in snapshots (format 10; format 9 files still load,
  with none). Metrics: `ledgerd_webhook_alerts_delivered_total` and
  `ledgerd_entry_stream_alerts_total`. `BenchmarkAlertFanout` delivers each
  alert to 1,000 subscribed endpoints at about 26,000 signed HTTP
  deliveries per second on 4 vCPUs.
- `examples/webhook`: a webhook receiver in standard-library Go that
  verifies each signature (several secrets during a rotation, a five-minute
  timestamp tolerance), appends the entries it does not yet hold to an
  NDJSON file and fsyncs it before answering 200, and on start cuts off a
  last line a crash left half written, so each entry is applied exactly
  once across crashes of the receiver and the server, replayed dead letters
  included. Documented in the README and in DESIGN.md under signed
  webhooks.

#### Tests

- `TestWebhookDeliveryUnderKillNineAndNetworkFaults` runs the real binary
  with four endpoints (everything, one account, hold entries only, and
  everything one entry per delivery) behind receivers that answer 503,
  reset the connection before or during the body, accept a delivery and
  never answer, answer after the sender's timeout, or stop listening for a
  while. Concurrent clients write while the server is killed with `SIGKILL`
  three times, once with a receiver down. Once the faults stop, every
  journal entry must have reached every endpoint it matches at least once,
  in order per endpoint and identical to the journal, with valid signatures
  and stable delivery IDs, no dead letters and every acknowledged request
  still held.
- `TestWebhookExampleReceiverAcrossCrashes` builds `examples/webhook` and
  runs it against the real binary under load, killing the receiver with
  `SIGKILL` mid-delivery and keeping it down until a delivery is
  dead-lettered, then killing the server, three times, while forged
  deliveries are refused with 401. After the dead letters are replayed its
  file must hold every journal entry exactly once, identical to the feed,
  and a full redelivery from position 0 must apply nothing.

#### Fixed

- Webhook workers no longer resend the same batch every backoff interval
  while the ledger is stopped after a storage error. The position of such a
  delivery cannot be logged until a restart, so workers now wait for the
  restart and deliver the entries once more then (#82).

### Batches, balancing transfers, holds and multi-currency (#26)

#### Added

- Atomic batches: `POST /v1/transfers/batch` creates up to 8,190 linked
  transfers as one `create_batch` command, written as one log record with
  one fsync. The transfers run in order, each seeing the effects of the ones
  before it; if any is refused, none happens. The response has one result
  per transfer (`created`, or `failed` and `not_applied`); a refusal carries
  the failing transfer's status and error, with its index in `error.item`.
  One `Idempotency-Key` covers the whole batch, and its result, including a
  refusal, replays across restarts. A batch is rolled back out of a group
  commit it shares with other commands without affecting them.
- Balancing transfers: `balance_debit` and `balance_credit` on a
  two-posting transfer cut its amount to what the flagged account can take
  without crossing its limits, a limit that is not set counting as zero
  (TigerBeetle's rule), for posted transfers and holds alike. The transfer's
  `balancing` records `requested_amount` and the `amount` that moved; with
  nothing to move it is refused with `limit_exceeded`. The invariant checker
  verifies the record against the postings.
- Growing and extending holds: `POST /v1/transfers/{id}/increase`
  (`increase_pending`) reserves more on a pending transfer, by `amount` or
  balanced per-posting `postings`, checked against limits like a new hold;
  `POST /v1/transfers/{id}/extend` (`extend_pending`) moves its timeout to
  `timeout_seconds` from now, later only. Both are logged, keyed and listed
  in the transfer's `entries`; an extension's journal entry has no lines
  and carries the new `expires_at`. Balancing holds cannot grow, and
  neither change applies while one of the hold's accounts is frozen. The
  invariant checker ties each hold's amounts and timeout to its entries.
- Multi-currency transfers: a posting may name its own `currency`, so one
  transfer, one journal entry and one log record can convert between two
  currencies. It must balance in each currency and carry `fx` (`rate` as a
  plain decimal string, `source`, `quoted_at`), stored on the transfer and
  on the entry that creates it. Accounts opened with `"exchange": true` are
  exchange accounts; the rate is checked exactly (`math/big`) against what
  moves through them, rounded either way to a minor unit, so fees and
  spreads can be posted elsewhere in the entry. Explicit amounts for a
  partial post, an increase or a partial reversal of a multi-currency
  transfer are held to its rate; a reversal of both sides carries it.
  Transfers are listed under both their currencies, and the invariant
  checker verifies per-currency balance, rates and posting currencies.

#### Changed

- The log's record limit is 16 MiB, up from 1 MiB, so the largest batch
  fits in one record. Lines over 1 MiB are assembled in a buffer of their
  own, so the pooled replay readers stay at 1 MiB.
- Snapshot format 4 stores batch results and the failing item of a batch
  refusal for kept idempotency keys. Format 1 to 3 files still load.
- Snapshot format 5 stores each transfer's balancing record. Format 1 to 4
  files still load.
- Snapshot format 6 allows `increase_pending` and `extend_pending` entries
  and stores an extension's timeout. Format 1 to 5 files still load.
- Snapshot format 7 stores the exchange flag, posting and line currencies
  and rates. Format 1 to 6 files still load.
- Amounts given per posting are summed with overflow checks, returning
  `overflow` instead of relying on the transfer's own totals.
- Ledger errors carry `item` when they are about one transfer of a batch.

#### Tests

- The reference model covers atomic batches (with rollback and the refused
  item), balancing transfers, hold increases and extensions, and
  conversions between USD, EUR and JPY through exchange accounts, including
  partial posts, increases and reversals of them. It checks every returned
  transfer in full (currencies, rate, balancing record, timeout, entries,
  reversals) and, after every round, that debits equal credits in each
  currency, posted and pending. The power-cut and snapshot tests run the
  same workload.
- `BenchmarkBatch` and `BenchmarkBatchHTTP` measure throughput, allocations,
  heap bytes and log bytes per transfer for batches of 1, 100 and 8,190
  transfers against a plain transfer, in memory, on disk and through the
  HTTP handler. One client reaches about 156,000 transfers/s on disk with
  batches of 8,190, against 3,650/s with single transfers.
- `TestRicherTransfersSurviveKillNine` runs a split payout batch with a
  balancing sweep, a hotel hold that grows, is extended and is posted at
  checkout, and a USD to EUR conversion through the real binary, then runs
  them under load while the server is killed with `SIGKILL` twice. On each
  restored copy `ledgerd verify` passes, every acknowledged request replays
  its answer byte for byte, balances match the acknowledged requests,
  debits equal credits in each currency and every conversion is whole.

### Listings, indexes and account lifecycle (#25)

#### Added

- Ordered secondary indexes of accounts (by currency and metadata pair) and
  transfers (by state, currency, account, reference and metadata pair),
  kept up to date on every commit and rebuilt when a snapshot loads, in
  about 0.28 s for 1 million entries at 47 bytes per transfer.
  `ledgerd verify` checks them against a full scan.
- `GET /v1/accounts`: accounts in ID order with their balances, filtered by
  `currency` and `metadata[key]=value` pairs, up to 1,000 per page. Pages
  are consistent as of one journal entry (`as_of_seq`) and stable while
  other clients write. Cursors are opaque, bound to their filters and
  signed with HMAC-SHA256 using `LEDGERD_CURSOR_SECRET`, or a key derived
  from the API keys when it is unset. Each request scans a bounded number
  of candidates, so rare filter combinations return short pages instead of
  holding the read lock.
- `GET /v1/transfers`: transfers in creation order, or newest first with
  `order=desc`, filtered by `account`, `state`, `currency`, `reference` and
  `metadata[key]=value` pairs, with the same signed cursors (bound to the
  order too), limits and scan budget as accounts. Filtering by `reference`
  is a direct lookup by external reference that reads only that
  reference's index set.
- Account freeze, unfreeze and close: `POST /v1/accounts/{id}/freeze`,
  `/unfreeze` and `/close`, logged as the new `freeze_account`,
  `unfreeze_account` and `close_account` commands, each with an optional
  reason. A frozen account refuses new transfers, posts of its holds and
  reversals with `account_frozen` (409), while its holds can still be
  voided or expire. Closing needs a zero posted balance and no open
  reservations (`failed_precondition` otherwise) and is final; a closed
  account refuses everything with `account_closed` (409). Accounts report
  `status`, `status_reason` and `status_changed_at`, also as of any journal
  entry, and the invariant checker proves no entry moved money through a
  frozen or closed account.
- Balance limits as amounts: an overdraft limit (how far below zero the
  available balance may go) and a credit limit (how high the balance
  including incoming holds may go). `POST /v1/accounts/{id}/limits` logs a
  new `set_limit` command that sets one of them or removes it
  (`"unlimited":true`), with an optional reason; it takes effect from the
  next journal entry, reported as `effective_seq`. `non_negative` and
  `non_positive` are now the opening limits of 0. Lowering a limit below
  what an account uses is allowed; the account can then only move back
  towards it. Accounts report `limits`, also as of any journal entry, and
  `GET /v1/accounts/{id}/limits` lists every change. The writer enforces
  the limit in force inside the batch, and the invariant checker checks
  every entry against the limit of its time.

- `examples/demo.sh` walks an account's lifecycle over HTTP after the card
  payment: open two tagged wallets and fund one, freeze it (a payout is
  refused with `account_frozen`), list the cohort one page at a time by
  following the signed cursor, look up a transfer by reference, unfreeze
  and raise the overdraft limit so a larger payout goes through, then close
  it (refused while it owes money, accepted at zero, and closed for good).
  `LEDGERD_DEMO_RUN` sets the suffix of its account IDs.

#### Changed

- A snapshot listing a transfer with no journal entries is refused.
- Snapshot format 2 stores each account's status history and the status in
  stored idempotent results. Format 1 snapshots still load, with every
  account open.
- Snapshot format 3 stores each account's limit history and the limits in
  stored idempotent results. Format 1 and 2 snapshots still load, with the
  limits the account flags give.
- The invariant checker's limit check (invariant 4) now judges each entry
  against the limit in force at its sequence instead of only the final
  balance against the flags.

#### Tests

- The reference model covers freeze, unfreeze, close and `set_limit`,
  accounts with metadata and transfers with references and metadata. After
  every round it checks every account's status, limits and limit history,
  a point-in-time read, and walks of both listings across every kind of
  filter, both orders and changing page sizes against its own answers.
  Eight broken-index variants must each be caught by those walks alone.
- `FuzzCreateTransfer` also posts its input to the freeze, unfreeze, close
  and limit endpoints and checks the indexes; the new `FuzzListQuery`
  fuzzes listing query strings and follows every cursor. CI runs both.
- `TestDemoScript` runs `examples/demo.sh` against the real binary twice,
  across a restart, checks every step's outcome in order and then runs
  `ledgerd verify` on the data directory, so the walkthrough cannot drift
  from the API.

### Fast recovery and storage safety (#24)

#### Added

- Checksummed snapshots (`snapshot-<n>.snap`) of accounts, transfers, the
  journal and kept idempotency keys, written in the background via a
  temporary file, fsync, rename and directory fsync. Startup loads the newest
  intact snapshot and replays only the log after it, falling back to an older
  snapshot or the full log when one is damaged. Configured with
  `LEDGERD_SNAPSHOT_EVERY` (default 100,000 records; 0 turns snapshots off).
  A 1 million entry ledger opens in 2.5 s instead of 9.4 s.
- The log is now a directory, `wal/`, of fixed-size segments listed by a
  checksummed `MANIFEST`. A full segment is sealed with a footer carrying its
  record count, length and checksum, so it can be checked and copied on its
  own. Segments whose records all precede the oldest kept snapshot are
  deleted, so disk use follows the snapshot interval. Configured with
  `LEDGERD_SEGMENT_BYTES` (default 64 MiB).
- `ledgerd verify [-json] [dir]` checks a stopped server's data directory
  offline: every checksum in every segment and snapshot, segment continuity,
  every invariant, and that replaying the log reproduces each snapshot
  exactly. Exit 0 sound, 1 damaged, 2 repairable, 3 could not run.
- Metrics: `ledgerd_log_segments`, `ledgerd_log_segments_dropped_total` and
  `ledgerd_snapshots_total`; `log_segments` in stats and the startup log.
- `internal/wal/faultfs`, an in-memory file system that simulates power loss
  by dropping, tearing or reordering unsynced writes and directory changes.
- Tests: thousands of simulated power cuts on the log and on the reference
  model workload; cuts at every byte across segments and snapshots; storage
  failures at every step of a segment roll and a snapshot write; and an
  end-to-end test that kills a loaded server with `SIGKILL` three times,
  restores each time from a copied directory, runs `ledgerd verify` and
  compares every balance with the acknowledged history.
- docs/DESIGN.md documents the segment, manifest and snapshot formats and
  how to restore a copied data directory.

#### Changed

- The invariant checker (startup and `GET /v1/admin/invariants`) checks a
  frozen copy-on-write view of the ledger, so commits continue during a
  scan. On a 10 million entry ledger a commit used to wait 14.8 s for a
  check; it now waits at most a few milliseconds.
- A data directory with the old single-file `ledger.wal` is adopted as
  segment 1 on first start.
- Expired idempotency keys leave the disk with the segments that held them,
  replacing the startup compaction that rewrote the whole log.

#### Fixed

- The data directory and `wal/` were created without fsyncing their parent
  directories, so a power cut could lose a new ledger's whole log, including
  acknowledged transfers.
- Short API keys and an admin token equal to an API key are now rejected
  before the ledger is opened, so a bad configuration no longer creates the
  data directory or replays the log first (#76).
