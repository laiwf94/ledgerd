#!/usr/bin/env bash
# A failover drill on the three nodes of compose.yml, against real containers:
#  1. start node1 as the leader and node2 and node3 following it;
#  2. write through the leader and read each write back from both followers
#     with min_seq, and watch the followers' lag reach zero;
#  3. promote node2 while a client is writing to node1, and check that every
#     write node1 acknowledged is on node2, with its idempotency key, and
#     that node1 refuses every write from the fence on, also after a restart;
#  4. rebuild the cluster around node2: point node3 at it, bring node1 back
#     as its follower and restart node2 without LEDGERD_FOLLOW;
#  5. check that the three nodes hold the same log and balances, pass the
#     invariant checker, and that `ledgerd verify` passes on every stopped
#     data directory.
# Needs docker with compose, curl and python3. The cluster is removed with
# its volumes at the end; KEEP=1 leaves it running. NODE{1,2,3}_PORT move the
# published ports (default 18081 to 18083).
set -euo pipefail

cd "$(dirname "$0")"
export COMPOSE_PROJECT_NAME="${COMPOSE_PROJECT_NAME:-ledgerd-drill}"
compose() { docker compose -f compose.yml "$@"; }

KEY=drill-key-0123456789
ADMIN=drill-admin-token-0123
# url NODE: the node's published address.
url() {
  case $1 in
    node1) echo "http://127.0.0.1:${NODE1_PORT:-18081}" ;;
    node2) echo "http://127.0.0.1:${NODE2_PORT:-18082}" ;;
    node3) echo "http://127.0.0.1:${NODE3_PORT:-18083}" ;;
  esac
}
RUN=$(date -u +%s)
WORK=$(mktemp -d)

cleanup() {
  local status=$?
  [[ -n ${WRITER:-} ]] && kill "$WRITER" 2> /dev/null || true
  if [[ $status -ne 0 ]]; then
    echo "drill failed; the nodes' last log lines:" >&2
    compose logs --tail=20 >&2 || true
  fi
  if [[ ${KEEP:-} == 1 ]]; then
    echo "KEEP=1: the cluster is still running (docker compose -p $COMPOSE_PROJECT_NAME -f $PWD/compose.yml down -v removes it)"
  else
    compose down -v --remove-orphans > /dev/null 2>&1 || true
  fi
  rm -rf "$WORK"
}
trap cleanup EXIT

fail() { echo "FAIL: $*" >&2; exit 1; }

# req NODE METHOD PATH [JSON] [curl args...]: sets STATUS, BODY and SEQ (the
# Ledger-Seq header). AUTH replaces the API key, for the admin token.
req() {
  local node=$1 method=$2 path=$3 body=${4:-}
  shift 4 || shift $#
  local hdr="$WORK/headers"
  BODY=$(curl -sS -m 30 -D "$hdr" -w '\n%{http_code}' -X "$method" "$(url "$node")$path" \
    -H "Authorization: Bearer ${AUTH:-$KEY}" -H 'Content-Type: application/json' ${body:+-d "$body"} "$@") ||
    fail "$method $node$path: no answer"
  STATUS=${BODY##*$'\n'}
  BODY=${BODY%$'\n'*}
  BODY=${BODY%$'\n'}
  SEQ=$(tr -d '\r' < "$hdr" | awk -F': ' 'tolower($1) == "ledger-seq" {print $2}')
}
# must NODE STATUS METHOD PATH [JSON] [curl args...]: req, failing on any other status.
must() {
  local node=$1 want=$2
  shift 2
  req "$node" "$@"
  [[ $STATUS == "$want" ]] || fail "$2 $node$3: $STATUS $BODY (want $want)"
}
admin() { AUTH=$ADMIN must "$@"; }
# get FIELD: reads a field of BODY, written as a Python subscript.
get() { python3 -c "import sys, json; d = json.loads(sys.argv[2]); print(eval('d' + sys.argv[1]))" "$1" "$BODY"; }

# ready NODE ROLE EPOCH: waits up to a minute for the node to be ready in that role.
ready() {
  local node=$1 role=$2 epoch=$3 i
  for i in $(seq 1 120); do
    if BODY=$(curl -sf -m 2 "$(url "$node")/readyz" 2> /dev/null) &&
      [[ $(get "['role']") == "$role" && $(get "['epoch']") == "$epoch" ]]; then
      return
    fi
    sleep 0.5
  done
  fail "$node is not ready as $role at epoch $epoch: $(curl -s -m 2 "$(url "$node")/readyz")"
}

# balances NODE [min_seq]: prints every drill account's posted balance, one per line.
balances() {
  must "$1" 200 GET "/v1/accounts?prefix=drill-$RUN-&limit=100${2:+&min_seq=$2}"
  python3 -c "import sys, json
for a in json.loads(sys.argv[1])['accounts']: print(a['id'], a['balance']['posted'], a['balance']['pending'])" "$BODY"
}

# caught_up NODE SEQ: waits until the node's lag gauge is zero and it holds SEQ.
caught_up() {
  local node=$1 seq=$2 i lag
  for i in $(seq 1 100); do
    req "$node" GET /metrics
    lag=$(awk '$1 == "ledgerd_follower_lag_records" {print $2}' <<< "$BODY")
    req "$node" GET /readyz
    if [[ $lag == 0 && $(get "['seq']") -ge $seq ]]; then return; fi
    sleep 0.2
  done
  fail "$node did not catch up to $seq (lag ${lag:-unreported}, at $(get "['seq']"))"
}

echo "1. Start node1 as the leader, node2 and node3 following it"
compose down -v --remove-orphans > /dev/null 2>&1 || true
compose up -d --build --quiet-pull > "$WORK/up.log" 2>&1 || { cat "$WORK/up.log" >&2; fail "docker compose up"; }
ready node1 leader 0
ready node2 follower 0
ready node3 follower 0
echo "   node1 leader, node2 follower, node3 follower, epoch 0"

# A valid transfer, for checking that a node refuses writes.
probe="{\"currency\":\"USD\",\"postings\":[{\"account\":\"drill-$RUN-bank\",\"direction\":\"debit\",\"amount\":1},
  {\"account\":\"drill-$RUN-wallet-1\",\"direction\":\"credit\",\"amount\":1}]}"

echo "2. Write through the leader, read each write back from both followers"
must node1 201 POST /v1/accounts "{\"id\":\"drill-$RUN-bank\",\"currency\":\"USD\",\"normal_balance\":\"debit\"}"
for w in 0 1 2 3 4 5 6 7; do
  must node1 201 POST /v1/accounts "{\"id\":\"drill-$RUN-wallet-$w\",\"currency\":\"USD\",\"normal_balance\":\"credit\",\"non_negative\":true}"
done
# Enough transfers to fill several 256 KiB segments and pass a snapshot.
for b in $(seq 1 6); do
  must node1 201 POST /v1/transfers/batch "$(python3 -c "import json, sys
b, run = int(sys.argv[1]), sys.argv[2]
print(json.dumps({'transfers': [{'currency': 'USD', 'reference': f'load-{run}-{b}-{i}', 'postings': [
  {'account': f'drill-{run}-bank', 'direction': 'debit', 'amount': 100 + i},
  {'account': f'drill-{run}-wallet-{i % 8}', 'direction': 'credit', 'amount': 100 + i}]} for i in range(400)]}))" "$b" "$RUN")"
done
must node1 201 POST /v1/transfers "{\"currency\":\"USD\",\"reference\":\"ryw-$RUN\",\"postings\":[
  {\"account\":\"drill-$RUN-bank\",\"direction\":\"debit\",\"amount\":4200},
  {\"account\":\"drill-$RUN-wallet-0\",\"direction\":\"credit\",\"amount\":4200}]}"
written=$SEQ tid=$(get "['id']")
must node1 200 GET "/v1/accounts/drill-$RUN-wallet-0"
want=$(get "['balance']['posted']")
for f in node2 node3; do
  must "$f" 200 GET "/v1/transfers/$tid?min_seq=$written"
  [[ $SEQ -ge $written ]] || fail "$f answered at $SEQ, before $written"
  must "$f" 200 GET "/v1/accounts/drill-$RUN-wallet-0?min_seq=$written"
  [[ $(get "['balance']['posted']") == "$want" ]] || fail "$f has wallet-0 at $(get "['balance']['posted']"), the leader $want"
  must "$f" 421 POST /v1/transfers "$probe"
  [[ $(get "['error']['code']") == read_only ]] || fail "$f took a write: $BODY"
done
echo "   $tid at Ledger-Seq $written: read back from node2 and node3 with min_seq; both refuse writes (read_only)"
for f in node2 node3; do caught_up "$f" "$written"; done
cmp <(balances node1) <(balances node2 "$written") > /dev/null || fail "node2's balances differ from node1's"
cmp <(balances node1) <(balances node3 "$written") > /dev/null || fail "node3's balances differ from node1's"
echo "   both followers at lag 0 with the leader's balances"

echo "3. Promote node2 while a client writes to node1"
# The client sends one transfer at a time with an idempotency key and keeps
# each one node1 acknowledges, until node1 refuses one.
(
  i=0
  while :; do
    i=$((i + 1))
    out=$(curl -sS -m 30 -w '\n%{http_code}' -X POST "$(url node1)/v1/transfers" -H "Authorization: Bearer $KEY" \
      -H 'Content-Type: application/json' -H "Idempotency-Key: drill-$RUN-$i" \
      -d "{\"currency\":\"USD\",\"reference\":\"fo-$RUN-$i\",\"postings\":[
        {\"account\":\"drill-$RUN-bank\",\"direction\":\"debit\",\"amount\":$i},
        {\"account\":\"drill-$RUN-wallet-$((i % 8))\",\"direction\":\"credit\",\"amount\":$i}]}") || continue
    status=${out##*$'\n'}
    case $status in
      201) python3 -c "import sys, json; print(sys.argv[1], json.loads(sys.argv[2])['id'])" "$i" "${out%$'\n'*}" >> "$WORK/acked" ;;
      421) echo "$i ${out%$'\n'*}" > "$WORK/refused"; exit 0 ;;
      *) echo "$i $status ${out%$'\n'*}" > "$WORK/unexpected"; exit 1 ;;
    esac
  done
) &
WRITER=$!
for i in $(seq 1 100); do
  [[ -s $WORK/acked && $(wc -l < "$WORK/acked") -ge 200 ]] && break
  kill -0 "$WRITER" 2> /dev/null || fail "the client stopped before the promotion: $(cat "$WORK"/unexpected 2> /dev/null)"
  sleep 0.1
done
[[ -s $WORK/acked ]] || fail "node1 acknowledged nothing before the promotion"
admin node2 200 POST /v1/admin/promote
promoted=$BODY
[[ $(get "['role']") == leader && $(get "['epoch']") == 1 ]] || fail "promotion: $promoted"
[[ $(get "['old_leader']['fenced']") == True && $(get "['old_leader']['caught_up']") == True ]] ||
  fail "node1 was not fenced and copied to its end: $promoted"
echo "   $promoted"
wait "$WRITER" || fail "the client got an unexpected answer: $(cat "$WORK"/unexpected)"
WRITER=
BODY=$(cut -d' ' -f2- "$WORK/refused")
[[ $(get "['error']['code']") == fenced ]] || fail "node1 refused a write with $BODY"
acked=$(wc -l < "$WORK/acked")
echo "   the client had $acked writes acknowledged by node1, then got 421 fenced"

missing=0
while read -r i id; do
  req node2 GET "/v1/transfers/$id"
  [[ $STATUS == 200 ]] || { echo "   lost: request $i, $id ($STATUS)" >&2; missing=$((missing + 1)); }
done < "$WORK/acked"
[[ $missing == 0 ]] || fail "$missing acknowledged writes are not on node2"
# A client retrying an acknowledged request against the new leader gets the
# same transfer, not a second one.
read -r i id < <(tail -1 "$WORK/acked")
must node2 201 POST /v1/transfers "{\"currency\":\"USD\",\"reference\":\"fo-$RUN-$i\",\"postings\":[
  {\"account\":\"drill-$RUN-bank\",\"direction\":\"debit\",\"amount\":$i},
  {\"account\":\"drill-$RUN-wallet-$((i % 8))\",\"direction\":\"credit\",\"amount\":$i}]}" \
  -H "Idempotency-Key: drill-$RUN-$i"
[[ $(get "['id']") == "$id" ]] || fail "retrying request $i on node2 made $(get "['id']"), not $id"
grep -qi '^idempotent-replayed: true' "$WORK/headers" || fail "retrying request $i on node2 was not a replay"
cmp <(balances node1) <(balances node2) > /dev/null || fail "node2's balances differ from the fenced node1's"
echo "   all $acked are on node2 with node1's balances; a retry of the last replays $id"

must node1 421 POST /v1/transfers "$probe"
[[ $(get "['error']['code']") == fenced ]] || fail "node1 after the fence: $BODY"
[[ $(curl -s -o /dev/null -w '%{http_code}' "$(url node1)/readyz") == 503 ]] || fail "node1's /readyz is not 503"
compose restart node1 > /dev/null 2>&1
for i in $(seq 1 120); do
  [[ $(curl -s -o /dev/null -w '%{http_code}' -m 2 "$(url node1)/readyz") == 503 ]] && break
  sleep 0.5
done
must node1 421 POST /v1/transfers "$probe"
[[ $(get "['error']['code']") == fenced ]] || fail "node1 after a restart: $BODY"
echo "   node1 refuses writes with 421 fenced and /readyz 503, also after a restart"

echo "4. Rebuild the cluster around node2"
# node2 keeps running as the leader it was promoted to; its configuration
# drops LEDGERD_FOLLOW before its restart below.
export NODE1_FOLLOWS=http://node2:8080 NODE2_FOLLOWS= NODE3_FOLLOWS=http://node2:8080
compose up -d node3 2> /dev/null
ready node3 follower 1
must node2 201 POST /v1/transfers "{\"currency\":\"USD\",\"reference\":\"epoch1-$RUN\",\"postings\":[
  {\"account\":\"drill-$RUN-bank\",\"direction\":\"debit\",\"amount\":700},
  {\"account\":\"drill-$RUN-wallet-7\",\"direction\":\"credit\",\"amount\":700}]}"
written=$SEQ tid=$(get "['id']")
must node3 200 GET "/v1/transfers/$tid?min_seq=$written"
echo "   node3 follows node2 at epoch 1 and reads $tid at Ledger-Seq $written"
# Every record node1 wrote reached node2 (caught_up), so node1's log is a
# prefix of node2's and it continues as a follower; its fence, epoch 1, is
# not above the log's epoch once it has copied the epoch record.
compose up -d node1 2> /dev/null
ready node1 follower 1
must node1 200 GET "/v1/transfers/$tid?min_seq=$written"
echo "   node1 rejoins as node2's follower at epoch 1 and reads $tid"
compose up -d node2 2> /dev/null
ready node2 leader 1
must node2 201 POST /v1/transfers "{\"currency\":\"USD\",\"reference\":\"restart-$RUN\",\"postings\":[
  {\"account\":\"drill-$RUN-bank\",\"direction\":\"debit\",\"amount\":900},
  {\"account\":\"drill-$RUN-wallet-6\",\"direction\":\"credit\",\"amount\":900}]}"
written=$SEQ tid=$(get "['id']")
for f in node1 node3; do must "$f" 200 GET "/v1/transfers/$tid?min_seq=$written"; done
echo "   node2 restarted without LEDGERD_FOLLOW is still the leader; $tid at $written is on node1 and node3"

echo "5. Check the three nodes agree"
heads=()
for f in node1 node3; do caught_up "$f" "$written"; done
for n in node1 node2 node3; do
  must "$n" 200 GET /readyz
  echo "   $n: $(get "['role']") epoch $(get "['epoch']") seq $(get "['seq']") head $(get "['head']")"
  [[ $(get "['seq']") == "$written" ]] || fail "$n is at $(get "['seq']"), node2 at $written"
  cmp <(balances node2) <(balances "$n") > /dev/null || fail "$n's balances differ from node2's"
  admin "$n" 200 GET /v1/admin/invariants
  [[ $(get "['ok']") == True ]] || fail "$n's invariants: $BODY"
  must "$n" 200 GET /v1/replication/segments
  heads+=("$(get "['head']")")
done
[[ ${heads[0]} == "${heads[1]}" && ${heads[1]} == "${heads[2]}" ]] || fail "the logs' chain heads differ: ${heads[*]}"
echo "   same position, balances and log (chain head ${heads[0]:0:16}) everywhere; invariants ok on all three"
# A leader stopped cleanly writes one last snapshot record, which its
# followers, stopped with it, need not have copied.
compose stop > /dev/null 2>&1
for n in node1 node2 node3; do
  # Exit 0: sound. A stopped server leaves nothing for a start to repair.
  report=$(compose run --rm --no-deps -T "$n" verify /data 2> "$WORK/verify.err") ||
    fail "ledgerd verify on $n: $report $(cat "$WORK/verify.err")"
  echo "   $n verify: $(awk '/^(log|epoch|result):/' <<< "$report" | paste -sd ';' | sed 's/;/; /g')"
done
echo "Drill passed."
