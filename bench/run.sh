#!/usr/bin/env bash
# Runs the head-to-head benchmark behind bench/RESULTS.md: ledgerd,
# TigerBeetle and Formance Ledger (with its PostgreSQL), each in Docker on
# this machine, each driven by cmd/ledgerbench with the same workloads, a
# fresh container (and database) for every run.
#
#   bench/run.sh [target...]   run targets (ledgerd tigerbeetle formance; all by default)
#   bench/run.sh table         print the results tables from the raw reports
#
# Settings come from the environment: DURATION (30s), WARMUP (5s),
# WORKERS (64), ACCOUNTS (10000), OPEN_RATE (arrivals a second for the
# open-loop run, 2000), SEED (1) and OUT (bench/raw). Each run writes
# OUT/<target>-<workload>-<closed|open>.json; OUT/env-<target>.json records
# the machine, versions and images. A run that fails keeps going with the
# next one and the script exits 1 at the end.
set -euo pipefail

cd "$(dirname "$0")/.."
DURATION=${DURATION:-30s}
WARMUP=${WARMUP:-5s}
WORKERS=${WORKERS:-64}
ACCOUNTS=${ACCOUNTS:-10000}
OPEN_RATE=${OPEN_RATE:-2000}
SEED=${SEED:-1}
OUT=${OUT:-bench/raw}

LEDGERD_IMAGE=ledgerd:bench
TB_IMAGE=ledgerbench-tigerbeetle:0.18.0
FORMANCE_IMAGE=ledgerbench-formance:v2.4.19
POSTGRES_IMAGE=postgres:16.6-alpine3.20
NETWORK=ledgerbench
KEY=bench-key-0123456789abcdef

# Each run is "workload rate"; rate 0 is a closed loop.
RUNS=("transfers 0" "transfers $OPEN_RATE" "two-phase 0" "hot 0" "reads 0")

log() { printf '%s %s\n' "$(date -u +%H:%M:%S)" "$*" >&2; }

# table prints, from every report in OUT, one Markdown table for each
# workload and mode, a row per target.
table() {
	local f
	for run in "${RUNS[@]}"; do
		read -r wl rate <<<"$run"
		local mode=closed
		[ "$rate" = 0 ] || mode=open
		local files=()
		for f in "$OUT"/*-"$wl"-"$mode".json; do
			[ -e "$f" ] && files+=("$f")
		done
		[ ${#files[@]} -gt 0 ] || continue
		if [ "$mode" = closed ]; then
			printf '\n#### %s, closed loop of %s workers\n\n' "$wl" "$WORKERS"
		else
			printf '\n#### %s, open loop at %s/s\n\n' "$wl" "$rate"
		fi
		echo '| Target | Throughput/s | p50 | p99 | p99.9 | Max | Failed | Server RSS peak | Database PSS peak | Image | Ready after docker run |'
		echo '|---|--:|--:|--:|--:|--:|--:|--:|--:|--:|--:|'
		jq -r '
			def ms: (. / 1000 * 100 | round / 100 | tostring) + " ms";
			def mib: (. / 1048576 * 10 | round / 10 | tostring) + " MiB";
			"| \(.target) | \(.throughput | round) | \(.latency.p50_us | ms) | \(.latency.p99_us | ms) | \(.latency.p99_9_us | ms) | \(.latency.max_us | ms) | \(.failed + .unsent) | \(.rss.peak_bytes | mib) | \(if .database then (.database.peak_pss_bytes | mib) else "none" end) | \(.container.image_bytes | mib) | \(.container.launch_to_ready_seconds * 1000 | round) ms |"
		' "${files[@]}"
	done
}

# pss sums the proportional set size of every process in a container, so
# memory shared between PostgreSQL's processes is counted once.
pss() {
	local total=0 pid kb
	for pid in $(docker top "$1" -eo pid 2>/dev/null | tail -n +2); do
		kb=$(awk '/^Pss:/ {print $2}' "/proc/$pid/smaps_rollup" 2>/dev/null || true)
		total=$((total + ${kb:-0}))
	done
	echo $((total * 1024))
}

# sample_pss records the largest pss of container $1 in file $2 every
# half second until it is killed.
sample_pss() {
	local peak=0 v
	while :; do
		v=$(pss "$1")
		[ "$v" -gt "$peak" ] && peak=$v && echo "$peak" >"$2"
		sleep 0.5
	done
}

env_report() {
	local target=$1 image=$2
	jq -n \
		--arg target "$target" \
		--arg date "$(date -u +%Y-%m-%dT%H:%M:%SZ)" \
		--arg cpu "$(awk -F': ' '/^model name/ {print $2; exit}' /proc/cpuinfo)" \
		--argjson cpus "$(nproc)" \
		--argjson mem "$(awk '/^MemTotal:/ {print $2 * 1024}' /proc/meminfo)" \
		--arg kernel "$(uname -r)" \
		--arg docker "$(docker version --format '{{.Server.Version}}')" \
		--arg storage "$(docker info --format '{{.Driver}}')" \
		--arg fs "$(stat -f -c %T "$(docker info --format '{{.DockerRootDir}}')")" \
		--arg commit "$(git rev-parse HEAD)" \
		--arg image "$image" \
		--arg image_id "$(docker image inspect --format '{{.Id}}' "$image")" \
		--argjson image_bytes "$(docker image inspect --format '{{.Size}}' "$image")" \
		--arg settings "DURATION=$DURATION WARMUP=$WARMUP WORKERS=$WORKERS ACCOUNTS=$ACCOUNTS OPEN_RATE=$OPEN_RATE SEED=$SEED" \
		'{target: $target, date: $date, cpu: $cpu, cpus: $cpus, memory_bytes: $mem,
		  kernel: $kernel, docker: $docker, storage_driver: $storage, docker_root_fs: $fs,
		  ledgerd_commit: $commit, image: $image, image_id: $image_id, image_bytes: $image_bytes,
		  settings: $settings}' >"$OUT/env-$target.json"
}

# bench_one runs ledgerbench for target $1, workload $2 at rate $3, with the
# remaining arguments passed to ledgerbench.
bench_one() {
	local target=$1 wl=$2 rate=$3
	shift 3
	local mode=closed
	[ "$rate" = 0 ] || mode=open
	local out="$OUT/$target-$wl-$mode.json"
	log "$target $wl $mode"
	"$BIN" -target "$target" -workload "$wl" -rate "$rate" -duration "$DURATION" \
		-warmup "$WARMUP" -workers "$WORKERS" -accounts "$ACCOUNTS" -seed "$SEED" \
		-json "$out" "$@" >&2
}

run_ledgerd() {
	docker build -q -t "$LEDGERD_IMAGE" . >/dev/null
	env_report ledgerd "$LEDGERD_IMAGE"
	local run
	for run in "${RUNS[@]}"; do
		read -r wl rate <<<"$run"
		bench_one ledgerd "$wl" "$rate" -key "$KEY" -docker "$LEDGERD_IMAGE" -docker-port 8080 \
			-docker-flag=--env=LEDGERD_API_KEYS="$KEY" || failed=1
	done
}

run_tigerbeetle() {
	docker build -q -t "$TB_IMAGE" bench/tigerbeetle >/dev/null
	env_report tigerbeetle "$TB_IMAGE"
	local run
	for run in "${RUNS[@]}"; do
		read -r wl rate <<<"$run"
		# io_uring is refused by Docker's default seccomp profile.
		bench_one tigerbeetle "$wl" "$rate" -url tcp://127.0.0.1:3000 -docker "$TB_IMAGE" -docker-port 3000 \
			-docker-flag=--security-opt=seccomp=unconfined -ready-timeout 2m || failed=1
	done
}

run_formance() {
	docker build -q -t "$FORMANCE_IMAGE" bench/formance >/dev/null
	docker network inspect "$NETWORK" >/dev/null 2>&1 || docker network create "$NETWORK" >/dev/null
	env_report formance "$FORMANCE_IMAGE"
	local run pg sampler peak_file out
	for run in "${RUNS[@]}"; do
		read -r wl rate <<<"$run"
		# A fresh database for every run, with PostgreSQL's durable defaults.
		pg=$(docker run --detach --network "$NETWORK" --network-alias postgres \
			--env POSTGRES_PASSWORD=bench --env POSTGRES_DB=ledger "$POSTGRES_IMAGE")
		until docker exec "$pg" pg_isready -U postgres -d ledger -h 127.0.0.1 >/dev/null 2>&1; do sleep 0.2; done
		peak_file=$(mktemp)
		echo 0 >"$peak_file"
		sample_pss "$pg" "$peak_file" &
		sampler=$!
		out="$OUT/formance-$wl-$([ "$rate" = 0 ] && echo closed || echo open).json"
		bench_one formance "$wl" "$rate" -url http://127.0.0.1:3068 -docker "$FORMANCE_IMAGE" -docker-port 3068 \
			-docker-flag=--network="$NETWORK" \
			-docker-arg=--postgres-uri=postgres://postgres:bench@postgres:5432/ledger?sslmode=disable || failed=1
		kill "$sampler" 2>/dev/null || true
		wait "$sampler" 2>/dev/null || true
		if [ -s "$out" ]; then
			jq --argjson peak "$(cat "$peak_file")" --arg image "$POSTGRES_IMAGE" \
				'.database = {image: $image, peak_pss_bytes: $peak}' "$out" >"$out.tmp" && mv "$out.tmp" "$out"
		fi
		rm -f "$peak_file"
		docker rm --force --volumes "$pg" >/dev/null
	done
}

if [ "${1:-}" = table ]; then
	table
	exit 0
fi

targets=("$@")
[ ${#targets[@]} -gt 0 ] || targets=(ledgerd tigerbeetle formance)
for t in "${targets[@]}"; do
	case $t in
	ledgerd | tigerbeetle | formance) ;;
	*)
		echo "bench/run.sh: unknown target $t (want ledgerd, tigerbeetle or formance)" >&2
		exit 2
		;;
	esac
done

mkdir -p "$OUT"
BIN=$(mktemp -d)/ledgerbench
trap 'rm -rf "$(dirname "$BIN")"' EXIT
go build -o "$BIN" ./cmd/ledgerbench
failed=0
for t in "${targets[@]}"; do
	"run_$t"
done
exit "$failed"
