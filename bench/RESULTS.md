# Benchmark results: ledgerd, TigerBeetle and Formance Ledger

This file holds the head-to-head figures for the roadmap's
[week 7](https://github.com/laiwf94/ledgerd/issues/30). Each ledger runs
in Docker on one machine and is driven by `cmd/ledgerbench` with the same
workloads. Every run starts a fresh container, and for Formance a fresh
PostgreSQL. `bench/run.sh` runs everything. The raw reports are in
[raw/](raw/): every latency histogram bucket, plus one `env-<target>.json`
for each target recording the machine, versions and images.

**Status, 7 December 2026:** all three ledgers measured on one machine,
in one session, with the same settings. Every run completed every
arrival except Formance's open loop at 2,000/s, which it could not keep
up with (see below).

## Machine and versions

| | |
|---|---|
| CPU | Intel Xeon @ 2.30 GHz, 4 vCPUs (a virtual machine) |
| Memory | 15.7 GiB |
| Disk | ext4 on a virtual block device; Docker data on the same file system |
| Kernel | Linux 6.18.44 |
| Docker | 29.9.3, containerd image store, overlayfs |
| ledgerd | commit f10a8af, image built from this repository's `Dockerfile` (Go 1.27.4, distroless static) |
| TigerBeetle | 0.18.0, `bench/tigerbeetle/Dockerfile` |
| Formance Ledger | v2.4.19, `bench/formance/Dockerfile`, with PostgreSQL 16.6 (`postgres:16.6-alpine3.20`) |
| Load generator | `cmd/ledgerbench` at commit f10a8af with `-tb-sessions` added (the commit that publishes these figures), on the same machine |

## Method

- Each run lasts 30 s after 5 s of warmup, with 64 workers, 10,000 accounts and seed 1. The settings are `DURATION=30s WARMUP=5s WORKERS=64 ACCOUNTS=10000 OPEN_RATE=2000 SEED=1`.
- There are five runs per target:
  - `transfers` as a closed loop, to find the most each target can take.
  - `transfers` as an open loop at 2,000 arrivals a second, timed from each arrival's due time.
  - `two-phase`: reserve, then post, with 10% voided.
  - `hot`: 90% of transfers touch one of 10 accounts.
  - `reads`: balance lookups.
- Each target keeps its own durability defaults:
  - ledgerd fsyncs every group commit before it answers.
  - TigerBeetle writes its data file with direct I/O and syncs before it replies.
  - PostgreSQL runs with `fsync` and `synchronous_commit` on.
- Every target is reached through a port that Docker publishes on 127.0.0.1. ledgerd and Formance are reached over HTTP with one connection per worker. TigerBeetle is reached over its own binary protocol, one event per request, which is the same per-request work as the HTTP targets, not TigerBeetle's batching.
- A TigerBeetle 0.18.0 replica serves 32 client connections and closes the 33rd and later as soon as they connect. So TigerBeetle gets 32 sessions (`-tb-sessions`, one connection each), and the 64 workers share them. A worker waiting for a free session is counted in its latency, as a worker waiting on a busy HTTP server is.
- **Server RSS peak** is the largest resident set of the container's main process, sampled every 100 ms. For Formance, that process is the ledger service only, so **Database PSS peak** adds PostgreSQL's memory. It is the proportional set size summed over all of PostgreSQL's processes, so shared buffers are counted once.
- **Image** is the uncompressed size of the image's layers, from `docker image history`.
- **Ready after docker run** runs from invoking `docker run` to the target's first ready answer. For TigerBeetle, this includes formatting its data file on first start, as the entry point does.

### The TigerBeetle and Formance images

TigerBeetle and Formance publish their images only on ghcr.io, and the
network policy here refuses that registry's blob host. So each Dockerfile
adds the project's official release archive, checked against a pinned
SHA-256, to `alpine:3.20`. The binary is the one the vendor ships. The base
image may differ from theirs. For reference, the official amd64 images'
compressed sizes, read from their ghcr.io manifests:

| Image | Official, compressed | Built here, uncompressed layers |
|---|--:|--:|
| `ghcr.io/tigerbeetle/tigerbeetle:0.18.0` | 10.6 MiB | 27.9 MiB |
| `ghcr.io/formancehq/ledger:v2.4.19` | 67.5 MiB | 86.1 MiB |
| ledgerd (this repository) | | 14.0 MiB |

## Targets

The [roadmap](../ROADMAP.md) sets these targets for ledgerd. Where this
run measures them:

| Target | Measured here | Status |
|---|---|---|
| Container image under 20 MB | 14.0 MiB of layers | met |
| Cold start under 100 ms from a snapshot | 37 ms as a plain process and 177 to 215 ms through Docker, both for an empty ledger; a 5 million entry ledger starts from its snapshot in 13 s ([DESIGN.md](../docs/DESIGN.md#what-a-large-ledger-costs)) | met for an empty ledger outside Docker only |
| Resident memory under 1 GB for 10 million accounts | not measured: the runs here open 10,000 accounts | open (week 14 moves state to disk) |
| p99 under 5 ms at 50,000 transfers/s on a three-node cluster | single node only: p99 2.65 ms at 2,000/s open loop, 17,000/s closed loop through Docker | open (needs the cluster) |
| Single-node throughput within 2x of TigerBeetle | 17,000/s against TigerBeetle's 2,200/s, both one event per request | met for one event per request; TigerBeetle's batched clients are not measured yet |
| No change regresses throughput, p99 or RSS by more than 5% | `.github/workflows/bench.yml` on every pull request (below) | in place |

## The regression gate

`bench/gate.sh BASE_REF` builds ledgerd at `BASE_REF` and from the working
tree and runs both on one machine with the same `ledgerbench`: in each of
five rounds, a closed loop of transfers (judged on throughput) and an
open loop at 4,000/s (judged on p99 and the server's peak RSS), each from
a fresh process on an empty data directory. The order alternates between
rounds, and `ledgerbench compare` judges the median of each figure and
fails beyond 5%. `.github/workflows/bench.yml` runs it on every pull
request against main, comparing with the pull request's base, and on
every push to main, comparing with the commit it replaced, and puts the
table in the job summary. [DESIGN.md](../docs/DESIGN.md#the-regression-gate)
explains the choices.

On the 4 vCPU VM, with the same commit on both sides (an A/A run):

| Run | Metric | Base median | Head median | Change |
|---|---|--:|--:|--:|
| transfers, closed loop | throughput | 32,507/s | 32,393/s | +0.3% |
| transfers, open loop at 4,000/s | p99 | 1.57 ms | 1.61 ms | +2.6% |
| transfers, open loop at 4,000/s | peak RSS | 40.3 MiB | 39.9 MiB | -0.9% |

With 12 µs of busy work and a 256-byte leak added to every transfer
(three rounds), it failed: throughput 31,787/s to 27,883/s (12.3% worse)
and peak RSS 40.1 to 63.5 MiB (58% worse). A positive change is worse.

On a GitHub Actions runner (4 CPUs), [run 49447870303](https://github.com/laiwf94/ledgerd/actions/runs/49447870303)
compared two commits with the same ledgerd and passed: throughput -0.5%
(31,279/s against 31,448/s), p99 -3.4% (1.22 ms against 1.18 ms) and peak
RSS +1.2% (39.8 against 40.3 MiB). One base run's p99 was 77.6 ms, a disk
stall on the runner, which the median of five set aside.

```console
$ bench/gate.sh origin/main            # about 5 minutes
$ ROUNDS=3 THRESHOLD=10 bench/gate.sh HEAD~5
```

## Reproducing

```console
$ bench/run.sh                         # all three targets, about 12 minutes
$ bench/run.sh ledgerd                 # one target
$ DURATION=60s OPEN_RATE=5000 bench/run.sh
$ bench/run.sh table                   # the tables below, from bench/raw
```

The script needs Docker, Go and jq. It reads `/proc` for memory, so the
generator must run on the same Linux machine as the Docker daemon.

## Results

#### transfers, closed loop of 64 workers

| Target | Throughput/s | p50 | p99 | p99.9 | Max | Failed | Server RSS peak | Database PSS peak | Image | Ready after docker run |
|---|--:|--:|--:|--:|--:|--:|--:|--:|--:|--:|
| formance | 481 | 122.68 ms | 301.99 ms | 383.78 ms | 457.55 ms | 0 | 151.7 MiB | 1211.1 MiB | 86.1 MiB | 494 ms |
| ledgerd | 16997 | 3.34 ms | 11.08 ms | 42.99 ms | 192.64 ms | 0 | 1061 MiB | none | 14 MiB | 213 ms |
| tigerbeetle | 2198 | 27.92 ms | 53.22 ms | 70.78 ms | 82 ms | 0 | 3098.6 MiB | none | 27.9 MiB | 1734 ms |

#### transfers, open loop at 2000/s

| Target | Throughput/s | p50 | p99 | p99.9 | Max | Failed | Server RSS peak | Database PSS peak | Image | Ready after docker run |
|---|--:|--:|--:|--:|--:|--:|--:|--:|--:|--:|
| formance | 252 | 26038.24 ms | 34896.61 ms | 34955.35 ms | 34955.35 ms | 49906 | 153.1 MiB | 1207.1 MiB | 86.1 MiB | 430 ms |
| ledgerd | 2000 | 0.85 ms | 2.65 ms | 10.22 ms | 33.5 ms | 0 | 148.8 MiB | none | 14 MiB | 187 ms |
| tigerbeetle | 2000 | 1.64 ms | 42.99 ms | 69.73 ms | 72.39 ms | 0 | 3098.6 MiB | none | 27.9 MiB | 1520 ms |

#### two-phase, closed loop of 64 workers

| Target | Throughput/s | p50 | p99 | p99.9 | Max | Failed | Server RSS peak | Database PSS peak | Image | Ready after docker run |
|---|--:|--:|--:|--:|--:|--:|--:|--:|--:|--:|
| formance | 219 | 278.92 ms | 536.87 ms | 658.51 ms | 702.44 ms | 0 | 152.5 MiB | 1205.5 MiB | 86.1 MiB | 432 ms |
| ledgerd | 8485 | 6.88 ms | 19.4 ms | 87.56 ms | 259.86 ms | 0 | 835.6 MiB | none | 14 MiB | 177 ms |
| tigerbeetle | 1141 | 54.26 ms | 93.32 ms | 108 ms | 114.6 ms | 0 | 3098.6 MiB | none | 27.9 MiB | 1502 ms |

#### hot, closed loop of 64 workers

| Target | Throughput/s | p50 | p99 | p99.9 | Max | Failed | Server RSS peak | Database PSS peak | Image | Ready after docker run |
|---|--:|--:|--:|--:|--:|--:|--:|--:|--:|--:|
| formance | 392 | 148.9 ms | 402.65 ms | 549.45 ms | 765.08 ms | 0 | 153.2 MiB | 1209.3 MiB | 86.1 MiB | 450 ms |
| ledgerd | 16666 | 3.41 ms | 11.14 ms | 39.58 ms | 303.19 ms | 0 | 1032.4 MiB | none | 14 MiB | 215 ms |
| tigerbeetle | 2307 | 26.87 ms | 46.92 ms | 70.78 ms | 74.75 ms | 0 | 3098.6 MiB | none | 27.9 MiB | 1519 ms |

#### reads, closed loop of 64 workers

| Target | Throughput/s | p50 | p99 | p99.9 | Max | Failed | Server RSS peak | Database PSS peak | Image | Ready after docker run |
|---|--:|--:|--:|--:|--:|--:|--:|--:|--:|--:|
| formance | 1418 | 41.94 ms | 103.28 ms | 128.45 ms | 190.55 ms | 0 | 164.5 MiB | 1208.6 MiB | 86.1 MiB | 474 ms |
| ledgerd | 29774 | 1.84 ms | 7.93 ms | 12.19 ms | 32.06 ms | 0 | 27.7 MiB | none | 14 MiB | 194 ms |
| tigerbeetle | 2536 | 25.03 ms | 33.42 ms | 48.23 ms | 67.08 ms | 0 | 3098.6 MiB | none | 27.9 MiB | 1483 ms |

## Reading the figures

- **ledgerd** commits 17,000 fsynced transfers a second through Docker's published port, with p99 11.1 ms. That is 7.7 times TigerBeetle and 35 times Formance in this setting. Reads reach 29,800/s. The same binary does about 25,000 transfers/s as a plain process (see the [README](../README.md#load-testing-over-http)); the rest goes to Docker's userland proxy and NAT on this 4 vCPU machine, which the other targets pass through too.
- **ledgerd's memory** still grows with the journal: 1,061 MiB after the 510,000 transfers of the closed loop plus warmup, about 2 KiB per transfer. Reads alone stay at 27.7 MiB. This is the number the compact per-account history and the allocation work later in week 7 are aimed at.
- **TigerBeetle** handles 2,200 transfers a second here, at p50 28 ms. Each request carries one event, and the replica prepares, writes and syncs each request in turn, with at most 8 prepares in its pipeline. That caps it at a few thousand requests a second whatever each holds. Its own clients avoid this by packing the events of concurrent callers into one request, up to about 8,000 transfers. So these figures measure TigerBeetle doing the same per-request work as the others, not its peak. At 2,000/s offered it kept up, with p50 1.6 ms but p99 43 ms, as requests queued behind the pipeline.
- **TigerBeetle's memory** is allocated up front: 3.0 GiB resident from the moment it starts, whatever the load. TigerBeetle allocates all its memory at startup by design; its default grid cache alone is 1 GiB. Its cold start (1.5 to 1.7 s) includes formatting the data file.
- **Formance** commits 481 transfers a second at p50 123 ms, and reads 1,418 balances a second. Every request is a PostgreSQL transaction. Its ledger service stays near 152 MiB, and PostgreSQL adds 1.2 GiB of PSS summed over its processes.
- **Formance's open loop at 2,000/s** offered 60,000 arrivals in 30 s. Formance served 10,094 of them: the 64 workers stayed busy for the 30 s window and its 10 s drain, and arrivals that waited in the queue saw latencies of 17 to 35 s. When the drain ran out, 64 were in flight and were cancelled, and 49,842 had never been sent. `ledgerbench` exits 1 for that run, as it does for any run with failed or unsent arrivals.
- **Cold start**, from `docker run` to the first ready answer: ledgerd 177 to 215 ms, Formance 430 to 494 ms (with PostgreSQL already running), TigerBeetle 1.5 to 1.7 s.
- **Images**: ledgerd 14.0 MiB, TigerBeetle 27.9 MiB, Formance 86.1 MiB plus PostgreSQL.
