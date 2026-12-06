# Benchmark results: ledgerd, TigerBeetle and Formance Ledger

This file holds the head-to-head figures for the roadmap's
[week 7](https://github.com/laiwf94/ledgerd/issues/30). Each ledger runs
in Docker on one machine and is driven by `cmd/ledgerbench` with the same
workloads. Every run starts a fresh container, and for Formance a fresh
PostgreSQL. `bench/run.sh` runs everything. The raw reports are in
[raw/](raw/): every latency histogram bucket, plus one `env-<target>.json`
for each target recording the machine, versions and images.

**Status, 6 December 2026:** only ledgerd has been measured so far. The
TigerBeetle and Formance images below build from their pinned release
archives, but the environment that produced these figures was not allowed
to run third-party binaries. Their rows will be added by the next run of
`bench/run.sh tigerbeetle formance` on the same machine type.

## Machine and versions

| | |
|---|---|
| CPU | Intel Xeon @ 2.10 GHz, 4 vCPUs (a virtual machine) |
| Memory | 15.7 GiB |
| Disk | ext4 on a virtual block device; Docker data on the same file system |
| Kernel | Linux 6.18.44 |
| Docker | 29.9.3, containerd image store, overlayfs |
| ledgerd | commit 6ff342f, image built from this repository's `Dockerfile` (Go 1.27.4, distroless static) |
| TigerBeetle | 0.18.0, `bench/tigerbeetle/Dockerfile` |
| Formance Ledger | v2.4.19, `bench/formance/Dockerfile`, with PostgreSQL 16.6 (`postgres:16.6-alpine3.20`) |
| Load generator | `cmd/ledgerbench` at the same commit, on the same machine |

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
- Every target is reached through a port that Docker publishes on 127.0.0.1. ledgerd and Formance are reached over HTTP. TigerBeetle is reached over its own binary protocol, one event per request, with a session per worker. This is the same per-request work as the HTTP targets, not TigerBeetle's batching.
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
| ledgerd | 11209 | 5.24 ms | 14.35 ms | 42.21 ms | 152.56 ms | 0 | 721.5 MiB | none | 14 MiB | 267 ms |

#### transfers, open loop at 2000/s

| Target | Throughput/s | p50 | p99 | p99.9 | Max | Failed | Server RSS peak | Database PSS peak | Image | Ready after docker run |
|---|--:|--:|--:|--:|--:|--:|--:|--:|--:|--:|
| ledgerd | 2000 | 2.61 ms | 8.59 ms | 33.55 ms | 44.53 ms | 0 | 149.3 MiB | none | 14 MiB | 270 ms |

#### two-phase, closed loop of 64 workers

| Target | Throughput/s | p50 | p99 | p99.9 | Max | Failed | Server RSS peak | Database PSS peak | Image | Ready after docker run |
|---|--:|--:|--:|--:|--:|--:|--:|--:|--:|--:|
| ledgerd | 5594 | 10.68 ms | 25.82 ms | 77.07 ms | 161.69 ms | 0 | 604 MiB | none | 14 MiB | 304 ms |

#### hot, closed loop of 64 workers

| Target | Throughput/s | p50 | p99 | p99.9 | Max | Failed | Server RSS peak | Database PSS peak | Image | Ready after docker run |
|---|--:|--:|--:|--:|--:|--:|--:|--:|--:|--:|
| ledgerd | 11619 | 5.05 ms | 14.48 ms | 41.42 ms | 149.38 ms | 0 | 787.5 MiB | none | 14 MiB | 315 ms |

#### reads, closed loop of 64 workers

| Target | Throughput/s | p50 | p99 | p99.9 | Max | Failed | Server RSS peak | Database PSS peak | Image | Ready after docker run |
|---|--:|--:|--:|--:|--:|--:|--:|--:|--:|--:|
| ledgerd | 23433 | 2.33 ms | 9.83 ms | 15.07 ms | 31.12 ms | 0 | 27.5 MiB | none | 14 MiB | 267 ms |

## Reading the ledgerd figures

- Through Docker's published port, a closed loop commits 11,200 fsynced transfers a second, about half of what the same binary does as a plain process (25,000/s, in the [README](../README.md#load-testing-over-http)). The difference is the cost of Docker's userland proxy and NAT on this 4 vCPU machine. The other targets go through the same path.
- Memory grows with the journal: about 2 KiB per committed transfer in these runs (722 MiB after 336,000 transfers plus the warmup). Reads alone stay at 27.5 MiB. The compact per-account history and the allocation work later in week 7 are aimed at this number.
- Two-phase does two writes per arrival, so it has about half the arrival rate of transfers and twice the latency.
