#!/usr/bin/env bash
# Walk a control plane through two plans on two nodes that share one Redis, over
# real HTTP, and assert every answer. Needs the stack up (`docker compose up
# --build -d --wait`) on a fresh volume, curl, jq and docker compose. Prints
# every request and its answer; exits 0 with an OK line, or 1 with the
# services' last log lines on the first surprise.
#
#    1  two plans PUT on node A, in force on node B
#    2  free-co (reject): five 201, then three 429 quota_exceeded
#    3  pro-co (quarantine): five 201, then three 202 quarantined
#    4  pro-co's usage, read on B: the fleet's count, and what each node holds
#    5  the ten accepted hooks at the receiver
#    6  pro-co upgraded, its three held hooks released by one fleet replay
#    7  free-co suspended through B, refused 403 on A, lifted through A
#    8  free-co's quota reset: accepted again
#    9  tiny-co fills its one-hook share on node A
#   10  the five lifecycle event types at the receiver
#   11  ankusa_quota_exceeded_total on the nodes' /metrics
#   12  dead-co's five dead letters cut to its share of two, three at the receiver's /dead
#   13  ankusa_dlq_overflow_total on node A's /metrics
#   14  node A's /ready names its local archive with no retention
set -euo pipefail
cd "$(dirname "$0")"

# The host ports docker-compose.yml publishes.
INGEST_A="http://localhost:${INGEST_PORT_A:-4000}"
INGEST_B="http://localhost:${INGEST_PORT_B:-4010}"
ADMIN_A="http://localhost:${ADMIN_PORT_A:-4002}"
ADMIN_B="http://localhost:${ADMIN_PORT_B:-4012}"
# How long a write through one node may take to reach the other (each node reads
# the fleet store's changes every second), and a delivery to reach the receiver.
SYNC_SECONDS="${SYNC_SECONDS:-5}"
WAIT_SECONDS="${WAIT_SECONDS:-60}"
RUN="$(date +%s)$RANDOM"   # makes this run's hook bodies unique
N=0

fail() {
  echo "FAIL: $*" >&2
  for service in ankusa-a ankusa-b receiver; do
    echo "--- $service" >&2
    docker compose logs --no-log-prefix --tail 30 "$service" >&2 || true
  done
  exit 1
}

step() { printf '\n== %s\n' "$*"; }

node_url() {
  case "$1" in
    A) echo "$ADMIN_A" ;;
    B) echo "$ADMIN_B" ;;
  esac
}

# call <A|B> <METHOD> <path> [json]: one admin API request, printed with its
# answer; sets STATUS and BODY.
call() {
  local node=$1 method=$2 path=$3 json=${4:-} out
  local args=(-sS -w '\n%{http_code}' -X "$method" "$(node_url "$node")$path")
  [ -z "$json" ] || args+=(-H 'content-type: application/json' -d "$json")
  out=$(curl "${args[@]}") || fail "$method $path on $node did not connect"
  BODY=$(printf '%s' "$out" | sed '$d')
  STATUS=$(printf '%s' "$out" | tail -n 1)
  echo "$node: $method $path${json:+ $json} -> $STATUS $BODY"
}

# hook <A|B> <tenant>: one hook to the tenant's catch URL on that node's ingest
# port; sets STATUS and BODY.
hook() {
  local node=$1 tenant=$2 url out
  case "$node" in
    A) url=$INGEST_A ;;
    B) url=$INGEST_B ;;
  esac
  N=$((N + 1))
  out=$(curl -sS -w '\n%{http_code}' -X POST "$url/webhooks/$tenant/orders" \
    -H 'content-type: application/json' -d "{\"order\":\"$RUN-$N\"}") \
    || fail "POST /webhooks/$tenant/orders on $node did not connect"
  BODY=$(printf '%s' "$out" | sed '$d')
  STATUS=$(printf '%s' "$out" | tail -n 1)
  echo "$node: POST /webhooks/$tenant/orders -> $STATUS $BODY"
}

# expect_hook <A|B> <tenant> <status> <jq filter>: a hook whose answer must be
# that status with a body the filter holds for.
expect_hook() {
  hook "$1" "$2"
  [ "$STATUS" = "$3" ] || fail "$2 on $1: expected $3, got $STATUS $BODY"
  printf '%s' "$BODY" | jq -e "$4" >/dev/null || fail "$2 on $1: expected $4 in $BODY"
}

expect() {
  [ "$STATUS" = "$1" ] || fail "expected $1, got $STATUS $BODY"
  [ -z "${2:-}" ] || printf '%s' "$BODY" | jq -e "$2" >/dev/null || fail "expected $2 in $BODY"
}

# until_hook <seconds> <A|B> <tenant> <status> <jq filter>: send hooks until one
# is answered that way. A write through one node reaches the other within about
# a second; the answers before it are the old state's.
until_hook() {
  local deadline=$((SECONDS + $1))
  while :; do
    hook "$2" "$3"
    if [ "$STATUS" = "$4" ] && printf '%s' "$BODY" | jq -e "$5" >/dev/null; then return 0; fi
    [ "$SECONDS" -lt "$deadline" ] || fail "$3 on $2: no $4 $5 within $1s"
    sleep 1
  done
}

# until_admin <seconds> <A|B> <path> <jq filter>: poll a GET until its body holds.
until_admin() {
  local deadline=$((SECONDS + $1))
  while :; do
    call "$2" GET "$3"
    if [ "$STATUS" = 200 ] && printf '%s' "$BODY" | jq -e "$4" >/dev/null; then return 0; fi
    [ "$SECONDS" -lt "$deadline" ] || fail "$2 $3: no $4 within $1s"
    sleep 1
  done
}

receiver_log() { docker compose logs --no-log-prefix receiver 2>&1; }

# The distinct hook ids the receiver printed for a tenant (a retried delivery
# prints its id again).
hook_ids() { receiver_log | grep "^hook tenant=$1 " | awk '{print $3}' | sort -u; }
count_hooks() { hook_ids "$1" | wc -l | tr -d ' '; }
count_replayed() {
  receiver_log | grep "^hook tenant=$1 " | grep -v ' replay=none$' | awk '{print $3}' | sort -u \
    | wc -l | tr -d ' '
}

# until_receiver <what> <command…>: wait until the command holds.
until_receiver() {
  local what=$1 deadline=$((SECONDS + WAIT_SECONDS))
  shift
  until "$@"; do
    [ "$SECONDS" -lt "$deadline" ] || fail "receiver: $what not seen within ${WAIT_SECONDS}s"
    sleep 1
  done
}

at_least() { [ "$(count_hooks "$1")" -ge "$2" ] && [ "$(count_replayed "$1")" -ge "$3" ]; }
seen_event() { receiver_log | grep -qx "event type=$1"; }

# The distinct ids of the hooks the receiver answered 410 (`gone`), and of the
# dead letters it got on /dead (`dead`), for a tenant.
line_ids() { receiver_log | awk -v kind="$1" -v tenant="tenant=$2" '$1 == kind && $2 == tenant {print $3}' | sort -u; }
count_ids() { line_ids "$1" "$2" | grep -c . || true; }
at_least_ids() { [ "$(count_ids "$1" "$2")" -ge "$3" ]; }

FREE='{"rate":50,"burst":100,"quota":{"period":"day","hooks":5}}'
PRO='{"rate":50,"burst":100,"quota":{"period":"day","hooks":5,"on_exceed":"quarantine"},"hold":{"max_hooks":100}}'
PRO_UPGRADED='{"rate":50,"burst":100,"quota":{"period":"day","hooks":100,"on_exceed":"quarantine"},"hold":{"max_hooks":100}}'
TINY='{"rate":50,"burst":100,"quota":{"period":"day","hooks":1,"on_exceed":"quarantine"},"hold":{"max_hooks":1}}'

# A walk counts from zero: a second walk on the same volumes would find the
# plans already in force (a PUT of the limit a tenant already has changes
# nothing) and today's counts already spent.
call A GET /v1/tenants/free-co/rate-limit
[ "$STATUS" = 200 ] || fail "node A's admin API: expected 200, got $STATUS"
if printf '%s' "$BODY" | jq -e '.source == "override"' >/dev/null; then
  fail "this stack has been walked already: docker compose down -v, then up again"
fi

step "1. Two plans, put on node A, in force on node B"
call A PUT /v1/tenants/free-co/rate-limit "$FREE"
expect 200 '.source == "override" and .quota.hooks == 5'
call A PUT /v1/tenants/pro-co/rate-limit "$PRO"
expect 200 '.quota.on_exceed == "quarantine" and .hold.max_hooks == 100'
until_admin "$SYNC_SECONDS" B /v1/tenants/free-co/rate-limit '.source == "override" and .quota.hooks == 5'
until_admin "$SYNC_SECONDS" B /v1/tenants/pro-co/rate-limit '.source == "override" and .quota.on_exceed == "quarantine"'

step "2. free-co, on_exceed reject: five accepted, then refused (alternating A and B)"
for i in 1 2 3 4 5 6 7 8; do
  node=$([ $((i % 2)) = 1 ] && echo A || echo B)
  if [ "$i" -le 5 ]; then
    expect_hook "$node" free-co 201 '.status == "accepted"'
  else
    expect_hook "$node" free-co 429 '.error == "quota_exceeded"'
  fi
done

step "3. pro-co, on_exceed quarantine: five accepted, then held (alternating A and B)"
for i in 1 2 3 4 5 6 7 8; do
  node=$([ $((i % 2)) = 1 ] && echo A || echo B)
  if [ "$i" -le 5 ]; then
    expect_hook "$node" pro-co 201 '.status == "accepted"'
  else
    expect_hook "$node" pro-co 202 '.status == "quarantined" and .reason == "quota_exceeded"'
  fi
done

step "4. pro-co's usage: the fleet's count, read on B; the holds, per node"
call B GET /v1/tenants/pro-co/usage
expect 200 '.quota.hooks.used == 5 and .quota.state == "exceeded" and .quota.scope == "fleet"'
held_b=$(printf '%s' "$BODY" | jq '.held.hooks')
call A GET /v1/tenants/pro-co/usage
expect 200
held_a=$(printf '%s' "$BODY" | jq '.held.hooks')
echo "held: A $held_a + B $held_b"
[ $((held_a + held_b)) = 3 ] || fail "expected 3 pro-co hooks held across the nodes, got A $held_a + B $held_b"

step "5. The ten accepted hooks at the receiver"
until_receiver "five free-co hooks" at_least free-co 5 0
until_receiver "five pro-co hooks" at_least pro-co 5 0
sleep 2   # a hook that should not have been delivered had time to show up
[ "$(count_hooks free-co)" = 5 ] || fail "expected 5 free-co hooks at the receiver, got $(count_hooks free-co)"
[ "$(count_hooks pro-co)" = 5 ] || fail "expected 5 pro-co hooks at the receiver, got $(count_hooks pro-co)"
receiver_log | grep '^hook '

step "6. pro-co upgrades: its held hooks released by one replay on both nodes"
call A PUT /v1/tenants/pro-co/rate-limit "$PRO_UPGRADED"
expect 200 '.quota.hooks == 100'
echo "$ docker compose exec ankusa-a docker-entrypoint replay --nodes ankusa-a:4002,ankusa-b:4002 --expect-nodes 2 --kind quarantine --filter class=policy,tenant=pro-co --timeout 60"
replay_out=$(docker compose exec -T ankusa-a docker-entrypoint replay \
  --nodes ankusa-a:4002,ankusa-b:4002 --expect-nodes 2 \
  --kind quarantine --filter class=policy,tenant=pro-co --timeout 60 2>&1) \
  || { echo "$replay_out"; fail "the fleet replay did not finish on both nodes"; }
echo "$replay_out"
printf '%s\n' "$replay_out" | grep -qE '^replay .* nodes=2 done=2 ' || fail "the replay's summary has no done=2"
job_id=$(printf '%s\n' "$replay_out" | awk '/^replay .* nodes=2 /{print $2}')
until_receiver "eight pro-co hooks, three of them replayed" at_least pro-co 8 3
[ "$(count_hooks pro-co)" = 8 ] || fail "expected 8 pro-co hooks at the receiver, got $(count_hooks pro-co)"
[ "$(count_replayed pro-co)" = 3 ] || fail "expected 3 replayed pro-co hooks, got $(count_replayed pro-co)"
receiver_log | grep '^hook tenant=pro-co ' | grep -v ' replay=none$'
if receiver_log | grep '^hook tenant=pro-co ' | grep -v ' replay=none$' | grep -qv " replay=$job_id\$"; then
  fail "a released pro-co hook carries a replay id other than the job's, $job_id"
fi
call A GET /v1/tenants/pro-co/usage
expect 200 '.held.hooks == 0'
call B GET /v1/tenants/pro-co/usage
expect 200 '.held.hooks == 0'

step "7. free-co suspended through B: refused on A; lifted through A"
call B PUT /v1/tenants/free-co/suspension '{"mode":"reject","reason":"demo"}'
expect 200 '.mode == "reject" and .reason == "demo"'
until_hook "$SYNC_SECONDS" A free-co 403 '.error == "tenant_suspended"'
call A DELETE /v1/tenants/free-co/suspension
expect 204
# Still past its quota; until B has seen the lift it answers 403.
until_hook "$SYNC_SECONDS" B free-co 429 '.error == "quota_exceeded"'

step "8. free-co's quota reset: accepted again"
call A POST /v1/tenants/free-co/quota/reset
expect 200 '.reset == true and .previous.hooks == 5'
expect_hook B free-co 201 '.status == "accepted"'

step "9. tiny-co fills its one-hook share, all on node A (a share is per node)"
call A PUT /v1/tenants/tiny-co/rate-limit "$TINY"
expect 200 '.quota.hooks == 1 and .hold.max_hooks == 1'
until_admin "$SYNC_SECONDS" A /v1/tenants/tiny-co/rate-limit '.source == "override" and .quota.hooks == 1'
expect_hook A tiny-co 201 '.status == "accepted"'
expect_hook A tiny-co 202 '.status == "quarantined" and .reason == "quota_exceeded"'
expect_hook A tiny-co 429 '.error == "quota_exceeded"'

step "10. Lifecycle events at the receiver"
events=(
  "io.ankusa.tenant.quota_warning subject=free-co"
  "io.ankusa.tenant.quota_exceeded subject=free-co"
  "io.ankusa.tenant.suspended subject=free-co"
  "io.ankusa.tenant.resumed subject=free-co"
  "io.ankusa.tenant.quota_exceeded subject=pro-co"
  "io.ankusa.tenant.hold_full subject=tiny-co"
)
for event in "${events[@]}"; do
  until_receiver "event type=$event" seen_event "$event"
done
receiver_log | grep '^event ' | sort -u
types=$(receiver_log | grep '^event type=io.ankusa.tenant\.' | awk '{print $2}' | sort -u | wc -l | tr -d ' ')
[ "$types" = 5 ] || fail "expected 5 tenant lifecycle event types, got $types"

step "11. Refusals and holds on the nodes' /metrics"
series=""
for node in A B; do
  echo "$ curl -s $(node_url "$node")/metrics | grep 'ankusa_quota_exceeded_total{'"
  lines=$(curl -sS "$(node_url "$node")/metrics" | grep 'ankusa_quota_exceeded_total{' || true)
  printf '%s\n' "$lines"
  series+="$lines"$'\n'
done
# total <action> <tenant>: the counter summed over both nodes.
total() {
  printf '%s' "$series" | grep "action=\"$1\"" | grep "tenant_id=\"$2\"" \
    | awk '{sum += $NF} END {print sum + 0}'
}
[ "$(total quarantined pro-co)" = 3 ] || fail "expected 3 pro-co holds counted, got $(total quarantined pro-co)"
[ "$(total hold_full tiny-co)" = 1 ] || fail "expected 1 tiny-co hold_full counted, got $(total hold_full tiny-co)"
# Three in step 2 and the last answer of step 7; step 7 may count a few more
# while the suspension reaches node A.
[ "$(total rejected free-co)" -ge 4 ] || fail "expected at least 4 free-co refusals counted, got $(total rejected free-co)"

step "12. dead-co's endpoint is gone: five dead letters, two kept on node A, three at the receiver's /dead"
accepted=""
for i in 1 2 3 4 5; do
  expect_hook A dead-co 201 '.status == "accepted"'
  accepted+="id=$(printf '%s' "$BODY" | jq -r '.id')"$'\n'
  [ "$i" = 5 ] || sleep 0.2
done
until_receiver "five dead-co hooks answered 410" at_least_ids gone dead-co 5
# The reaper passes every 10 s; its first pass after the five died publishes
# the three oldest to the overflow sink and evicts them.
until_receiver "three dead-co dead letters" at_least_ids dead dead-co 3
sleep 2   # a fourth dead letter, which should not come, had time to show up
receiver_log | grep '^gone tenant=dead-co '
receiver_log | grep '^dead tenant=dead-co '
[ "$(count_ids gone dead-co)" = 5 ] || fail "expected 5 dead-co hooks answered 410, got $(count_ids gone dead-co)"
[ "$(count_ids dead dead-co)" = 3 ] || fail "expected 3 dead-co dead letters at the receiver, got $(count_ids dead dead-co)"
if receiver_log | grep '^dead tenant=dead-co ' | grep -qv ' sink=0 class=permanent attempts=1$'; then
  fail "a dead-co dead letter did not die at sink 0, permanent, on its first attempt"
fi
until_admin "$WAIT_SECONDS" A '/v1/dlq?tenant=dead-co' '.total == 2'
kept=$(printf '%s' "$BODY" | jq -r '.entries[] | "id=\(.id)"' | sort -u)
overflowed=$(line_ids dead dead-co)
# Every one of the five accepted hooks is either kept or overflowed, never both.
[ "$(printf '%s\n%s\n' "$kept" "$overflowed" | sort)" = "$(printf '%s' "$accepted" | sort)" ] \
  || fail "the kept ($kept) and overflowed ($overflowed) dead letters are not the five accepted hooks"

step "13. The overflow sink's confirms on node A's /metrics"
echo "$ curl -s $ADMIN_A/metrics | grep 'ankusa_dlq_overflow_total{'"
lines=$(curl -sS "$ADMIN_A/metrics" | grep 'ankusa_dlq_overflow_total{' || true)
printf '%s\n' "$lines"
published=$(printf '%s' "$lines" | awk '/result="published"/ {sum += $NF} END {print sum + 0}')
[ "$published" = 3 ] || fail "expected 3 dead letters published to the overflow sink, got $published"

step "14. Node A's /ready: ready, and its archive has no retention"
out=$(curl -sS -w '\n%{http_code}' "$INGEST_A/ready") || fail "GET /ready on A did not connect"
BODY=$(printf '%s' "$out" | sed '$d')
STATUS=$(printf '%s' "$out" | tail -n 1)
echo "A: GET /ready -> $STATUS $BODY"
expect 200 '.status == "ready" and .archive == "failing" and .reasons == {"archive": "no_retention"}'

echo
echo "OK: free-co 5 accepted, 3 refused; pro-co 5 accepted, 3 held and released; suspension 403 then lifted; quota reset; 5 lifecycle event types; dead-co 3 dead letters overflowed, 2 kept"
