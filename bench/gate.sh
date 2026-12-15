#!/usr/bin/env bash
# The benchmark gate: builds ledgerd at BASE_REF and from the working tree,
# runs both on this machine with the same load from one ledgerbench build,
# and fails when the working tree is more than THRESHOLD percent worse.
#
#   bench/gate.sh BASE_REF      e.g. bench/gate.sh origin/main
#
# Each round runs both builds, in alternating order (base then head, then
# head then base), so drift in the machine over the run falls on both
# alike. In a round each build serves, from a fresh process and an empty
# data directory on disk with every transfer fsynced:
#   - transfers as a closed loop of WORKERS workers, judged on throughput;
#   - transfers as an open loop at OPEN_RATE a second, judged on p99
#     latency and on the server's peak resident memory, which then cover
#     the same amount of work for both builds.
# `ledgerbench compare` judges the median of the ROUNDS runs of each.
#
# Settings come from the environment: ROUNDS (5), DURATION (10s), WARMUP
# (2s), WORKERS (64), ACCOUNTS (2000), OPEN_RATE (4000), SEED (1),
# THRESHOLD (5, in percent) and OUT (a new temporary directory), which
# receives base/ and head/ with every report, and summary.md. It needs
# Go, git, curl, jq and python3, and Linux for the memory samples. The summary
# is also appended to $GITHUB_STEP_SUMMARY when that is set.
set -euo pipefail

if [ $# -ne 1 ]; then
	echo "usage: bench/gate.sh BASE_REF" >&2
	exit 2
fi
BASE_REF=$1
cd "$(dirname "$0")/.."
ROUNDS=${ROUNDS:-5}
DURATION=${DURATION:-10s}
WARMUP=${WARMUP:-2s}
WORKERS=${WORKERS:-64}
ACCOUNTS=${ACCOUNTS:-2000}
OPEN_RATE=${OPEN_RATE:-4000}
SEED=${SEED:-1}
THRESHOLD=${THRESHOLD:-5}
OUT=${OUT:-$(mktemp -d)}
KEY=gate-key-0123456789abcdef

log() { printf '%s %s\n' "$(date -u +%H:%M:%S)" "$*" >&2; }

WORK=$(mktemp -d)
SERVER_PID=
cleanup() {
	if [ -n "$SERVER_PID" ]; then
		kill "$SERVER_PID" 2>/dev/null || true
		wait "$SERVER_PID" 2>/dev/null || true
	fi
	git worktree remove --force "$WORK/base-src" 2>/dev/null || true
	rm -rf "$WORK"
}
trap cleanup EXIT

base_sha=$(git rev-parse --verify "$BASE_REF^{commit}")
head_desc=$(git rev-parse HEAD)
if [ -n "$(git status --porcelain --untracked-files=no)" ]; then
	head_desc="$head_desc with uncommitted changes"
fi
log "base $base_sha, head $head_desc"

mkdir -p "$WORK/bin" "$OUT/base" "$OUT/head"
go build -o "$WORK/bin/ledgerbench" ./cmd/ledgerbench
go build -o "$WORK/bin/ledgerd-head" ./cmd/ledgerd
git worktree add --quiet --detach "$WORK/base-src" "$base_sha"
(cd "$WORK/base-src" && go build -o "$WORK/bin/ledgerd-base" ./cmd/ledgerd)

# free_port prints a TCP port nothing listens on.
free_port() {
	python3 -c 'import socket; s = socket.socket(); s.bind(("127.0.0.1", 0)); print(s.getsockname()[1])'
}

# bench_one starts build $1 on a fresh data directory and runs ledgerbench
# at rate $2 against it, writing $3.
bench_one() {
	local build=$1 rate=$2 out=$3 port data i
	port=$(free_port)
	data=$(mktemp -d "$WORK/data.XXXXXX")
	LEDGERD_ADDR=127.0.0.1:$port LEDGERD_DATA_DIR=$data LEDGERD_API_KEYS=$KEY LEDGERD_LOG_LEVEL=error \
		"$WORK/bin/ledgerd-$build" &
	SERVER_PID=$!
	for i in $(seq 1 200); do
		curl -fs "http://127.0.0.1:$port/readyz" >/dev/null 2>&1 && break
		if ! kill -0 "$SERVER_PID" 2>/dev/null; then
			echo "bench/gate.sh: ledgerd ($build) exited before it was ready" >&2
			return 1
		fi
		sleep 0.05
	done
	local status=0
	"$WORK/bin/ledgerbench" -url "http://127.0.0.1:$port" -key "$KEY" -workload transfers -rate "$rate" \
		-duration "$DURATION" -warmup "$WARMUP" -workers "$WORKERS" -accounts "$ACCOUNTS" -seed "$SEED" \
		-pid "$SERVER_PID" -json "$out" >"$out.txt" 2>&1 || status=$?
	kill "$SERVER_PID"
	wait "$SERVER_PID" 2>/dev/null || true
	SERVER_PID=
	rm -rf "$data"
	# Exit 1 with a report is a run with failed or unsent arrivals, which
	# compare judges; anything else is the harness failing.
	if [ ! -s "$out" ]; then
		echo "bench/gate.sh: ledgerbench against $build wrote no report (exit $status):" >&2
		cat "$out.txt" >&2
		return 1
	fi
	log "$(jq -r '"\(.throughput | round)/s, p99 \(.latency.p99_us | round) µs, peak RSS \(.rss.peak_bytes / 1048576 | round) MiB, \(.failed + .unsent) failed or unsent"' "$out")"
}

for round in $(seq 1 "$ROUNDS"); do
	order="base head"
	[ $((round % 2)) -eq 0 ] && order="head base"
	for build in $order; do
		log "round $round/$ROUNDS: $build closed loop"
		bench_one "$build" 0 "$OUT/$build/closed-$round.json"
		log "round $round/$ROUNDS: $build open loop at $OPEN_RATE/s"
		bench_one "$build" "$OPEN_RATE" "$OUT/$build/open-$round.json"
	done
done

{
	echo "Base \`$base_sha\` against head \`$head_desc\`, $ROUNDS rounds of $DURATION after $WARMUP of warmup,"
	echo "$WORKERS workers, $ACCOUNTS accounts, open loop at $OPEN_RATE/s, on $(nproc) CPUs."
	echo
} >"$OUT/summary.md"
status=0
"$WORK/bin/ledgerbench" compare -threshold "$THRESHOLD" "$OUT/base" "$OUT/head" >>"$OUT/summary.md" || status=$?
cat "$OUT/summary.md"
if [ -n "${GITHUB_STEP_SUMMARY:-}" ]; then
	cat "$OUT/summary.md" >>"$GITHUB_STEP_SUMMARY"
fi
log "reports in $OUT"
exit "$status"
