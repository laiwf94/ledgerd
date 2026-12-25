#!/usr/bin/env bash
# Checks the monitoring stack of compose.yml against real containers:
#  1. promtool, from the Prometheus image the stack runs, checks the config
#     and the rules and runs the rules' unit tests;
#  2. the stack starts: a leader and a follower, Prometheus, Grafana, Jaeger
#     and the load client;
#  3. Prometheus scrapes both nodes with the read-only key and loads every
#     rule with none failing to evaluate, and no page or warn alert fires
#     while the load runs;
#  4. the recording rules the dashboard reads carry the load, an online
#     backup is counted, and write latency buckets carry exemplars whose
#     trace is in Jaeger;
#  5. Grafana has provisioned the dashboard and both data sources, and
#     answers a query through its Prometheus data source.
# Needs docker with compose, curl and python3. The stack is removed with its
# volumes at the end; KEEP=1 leaves it running.
set -euo pipefail

cd "$(dirname "$0")"
export COMPOSE_PROJECT_NAME="${COMPOSE_PROJECT_NAME:-ledgerd-monitoring}"
compose() { docker compose -f compose.yml "$@"; }

PROMETHEUS_IMAGE=$(awk '/image: prom\/prometheus:/ {print $2}' compose.yml)
NODE1="http://127.0.0.1:${NODE1_PORT:-18091}"
NODE2="http://127.0.0.1:${NODE2_PORT:-18092}"
PROM="http://127.0.0.1:${PROMETHEUS_PORT:-9090}"
GRAFANA="http://127.0.0.1:${GRAFANA_PORT:-3000}"
JAEGER="http://127.0.0.1:${JAEGER_PORT:-16686}"
ADMIN=monitor-admin-token-0123
GRAFANA_ADMIN=admin:monitor-grafana-admin

cleanup() {
  local status=$?
  if [[ $status -ne 0 ]]; then
    echo "check failed; the services' last log lines:" >&2
    compose logs --tail=30 >&2 || true
  fi
  if [[ ${KEEP:-} == 1 ]]; then
    echo "KEEP=1: the stack is still running (docker compose -p $COMPOSE_PROJECT_NAME -f $PWD/compose.yml down -v removes it)"
  else
    compose down -v --remove-orphans > /dev/null 2>&1 || true
  fi
}
trap cleanup EXIT

fail() { echo "FAIL: $*" >&2; exit 1; }
step() { echo "== $*"; }

# json URL PYTHON [curl args...]: fetches URL and prints the Python expression
# evaluated with the answer as d; prints nothing if the fetch fails.
json() {
  local url=$1 expr=$2
  shift 2
  local body
  body=$(curl -sS -m 10 -f "$@" "$url" 2> /dev/null) || return 0
  python3 -c "import sys, json; d = json.loads(sys.argv[1]); print($expr)" "$body" 2> /dev/null || true
}
# query PROMQL: the instant query's result vector, as JSON.
query() {
  json "$PROM/api/v1/query" 'json.dumps(d["data"]["result"])' -G --data-urlencode "query=$1"
}
# until_true SECONDS WHAT COMMAND...: runs COMMAND every 2 seconds until it
# prints "True", failing after SECONDS.
until_true() {
  local limit=$1 what=$2
  shift 2
  local deadline=$((SECONDS + limit))
  until [[ $("$@") == True ]]; do
    ((SECONDS < deadline)) || fail "$what (waited ${limit}s)"
    sleep 2
  done
}

step "promtool: config, rules and their unit tests ($PROMETHEUS_IMAGE)"
promtool() { docker run --rm -v "$PWD/prometheus:/etc/prometheus:ro" --entrypoint promtool "$PROMETHEUS_IMAGE" "$@"; }
promtool check config /etc/prometheus/prometheus.yml
promtool test rules /etc/prometheus/ledgerd.rules.test.yml

step "starting the stack"
compose up -d --build

ready() { json "$1/readyz" "d['role'] == '$2'"; }
until_true 120 "node1 is not ready as the leader" ready "$NODE1" leader
until_true 120 "node2 is not ready as a follower" ready "$NODE2" follower

step "an online backup of node1"
code=$(curl -sS -m 60 -o /dev/null -w '%{http_code}' -X POST "$NODE1/v1/admin/backup" \
  -H "Authorization: Bearer $ADMIN" -H 'Content-Type: application/json' -d '{"name":"monitoring-check"}')
[[ $code == 201 ]] || fail "backup answered $code"

step "Prometheus scrapes both nodes and loads every rule"
targets() {
  json "$PROM/api/v1/targets" \
    'sorted((t["labels"]["instance"], t["health"]) for t in d["data"]["activeTargets"]) == [("node1:8080", "up"), ("node2:8080", "up")]'
}
until_true 120 "both nodes are not scraped" targets
rules() {
  json "$PROM/api/v1/rules" \
    'len([r for g in d["data"]["groups"] for r in g["rules"]]) >= 30 and all(r["health"] == "ok" for g in d["data"]["groups"] for r in g["rules"])'
}
until_true 120 "the rules are not all loaded and evaluating" rules

step "the load reaches the recording rules (the load client compiles first)"
committed() { query 'sum(ledgerd:commands:rate1m{result="committed"})' | python3 -c 'import sys, json; r = json.load(sys.stdin); print(bool(r) and float(r[0]["value"][1]) > 100)'; }
until_true 300 "node1 does not commit the load's 200 transfers a second" committed
has() { query "$1" | python3 -c 'import sys, json; print(len(json.load(sys.stdin)) > 0)'; }
until_true 120 "no write stage p99" has 'ledgerd:write_stage_seconds:p99_5m{instance="node1:8080",stage="fsync"} > 0'
until_true 120 "no request p99 for /v1/transfers" has 'ledgerd:http_request_seconds:p99_5m{instance="node1:8080",route="/v1/transfers"} > 0'
until_true 120 "the follower does not apply the leader's log" has 'ledgerd:follower_applied_records:rate1m{instance="node2:8080"} > 0'
until_true 60 "the backup is not counted" has 'ledgerd_backups_total{instance="node1:8080",result="ok"} >= 1'
until_true 60 "no spans reach Jaeger" has 'ledgerd_otlp_spans_exported_total{instance="node1:8080"} > 0'
until_true 60 "no resident memory" has 'process_resident_memory_bytes{instance="node1:8080"} > 0'

step "exemplars link write latency to traces in Jaeger"
exemplar_trace() {
  json "$PROM/api/v1/query_exemplars" \
    '[e["labels"]["trace_id"] for s in d["data"] for e in s["exemplars"]][-1]' \
    -G --data-urlencode 'query=ledgerd_write_stage_seconds_bucket{instance="node1:8080"}' \
    --data-urlencode "start=$(($(date +%s) - 600))" --data-urlencode "end=$(date +%s)"
}
has_exemplar() { [[ -n $(exemplar_trace) ]] && echo True; }
until_true 120 "no exemplars on the write stage buckets" has_exemplar
trace=$(exemplar_trace)
in_jaeger() { json "$JAEGER/api/traces/$trace" 'any(s["operationName"] for t in d["data"] for s in t["spans"])'; }
until_true 60 "trace $trace from an exemplar is not in Jaeger" in_jaeger
[[ $(json "$JAEGER/api/services" '"ledgerd" in d["data"]') == True ]] || fail "Jaeger has no ledgerd service"

step "no page or warn alert fires"
firing=$(json "$PROM/api/v1/alerts" '[a["labels"]["alertname"] for a in d["data"]["alerts"] if a["state"] == "firing" and a["labels"]["severity"] != "info"]')
[[ $firing == "[]" ]] || fail "alerts firing: $firing"

step "Grafana provisions the dashboard and its data sources"
until_true 120 "Grafana is not healthy" json "$GRAFANA/api/health" 'd["database"] == "ok"'
[[ $(json "$GRAFANA/api/dashboards/uid/ledgerd" 'd["dashboard"]["title"] == "ledgerd" and len(d["dashboard"]["panels"]) > 25' -u "$GRAFANA_ADMIN") == True ]] ||
  fail "the ledgerd dashboard is not provisioned"
[[ $(json "$GRAFANA/api/datasources" 'sorted(s["uid"] for s in d)' -u "$GRAFANA_ADMIN") == "['jaeger', 'prometheus']" ]] ||
  fail "the data sources are not provisioned"
[[ $(json "$GRAFANA/api/datasources/proxy/uid/prometheus/api/v1/query?query=ledgerd_journal_head" 'len(d["data"]["result"]) == 2' -u "$GRAFANA_ADMIN") == True ]] ||
  fail "Grafana's Prometheus data source does not answer for both nodes"

echo "monitoring stack: OK"
