#!/usr/bin/env bash
# Check the console in front of the example's two nodes over real HTTP, as a
# browser and a control plane would. Needs the stack up (`docker compose up
# --build -d --wait`), curl, jq and docker compose. Prints every request and
# its answer; exits 0 with an OK line, or 1 with the services' last log lines
# on the first surprise. It may be run again on the same stack.
#
#   1  the console's /health is 200
#   2  / without a session is 302 to /sign-in
#   3  signing in with the operator token is 302 to /
#   4  the overview shows node a
#   5  the overview shows node b
#   6  a limit put through node a's API is in force on node b
#   7  the overview says limits are shared (through the fleet's Redis)
#   8  the overview says routes are in each node's memory
set -euo pipefail
cd "$(dirname "$0")"

# The host ports docker-compose.yml publishes.
CONSOLE="http://localhost:${CONSOLE_PORT:-4005}"
ADMIN_A="http://localhost:${ADMIN_PORT_A:-4002}"
ADMIN_B="http://localhost:${ADMIN_PORT_B:-4012}"
# The demo operator token of ankusa.yml.
OPERATOR_TOKEN="${OPERATOR_TOKEN:-example-operator-token}"
# How long a limit written through one node may take to reach the other (each
# node reads the fleet store's changes every second), and the console to have
# read every node's config.
SYNC_SECONDS="${SYNC_SECONDS:-5}"
WAIT_SECONDS="${WAIT_SECONDS:-30}"

WORK="$(mktemp -d)"
trap 'rm -rf "$WORK"' EXIT
JAR="$WORK/cookies"
CHECKS=0

fail() {
  echo "FAIL: $*" >&2
  for service in console ankusa-a ankusa-b; do
    echo "--- $service" >&2
    docker compose logs --no-log-prefix --tail 30 "$service" >&2 || true
  done
  exit 1
}

ok() {
  CHECKS=$((CHECKS + 1))
  echo "ok $CHECKS: $*"
}

step() { printf '\n== %s\n' "$*"; }

# request <label> <curl args…>: one request, printed with its status and
# location; sets STATUS, LOCATION and BODY (the body is in $WORK/body).
request() {
  local label=$1
  shift
  STATUS=$(curl -sS --max-time 10 -o "$WORK/body" -D "$WORK/headers" -w '%{http_code}' "$@") \
    || fail "$label did not connect"
  LOCATION=$(sed -n 's/^[Ll]ocation: *//p' "$WORK/headers" | tr -d '\r')
  BODY=$(cat "$WORK/body")
  echo "$label -> $STATUS${LOCATION:+ location: $LOCATION}"
}

# node_ids: the distinct data-node-id values of the page in $WORK/body.
node_ids() { grep -o 'data-node-id="[^"]*"' "$WORK/body" | sort -u | sed 's/data-node-id=//; s/"//g'; }

# overview_until <seconds> <fixed string>: read the overview until its HTML
# holds the string.
overview_until() {
  local deadline=$((SECONDS + $1))
  while :; do
    request "GET $CONSOLE/ (signed in)" -b "$JAR" "$CONSOLE/"
    if [ "$STATUS" = 200 ] && grep -qF "$2" "$WORK/body"; then return 0; fi
    [ "$SECONDS" -lt "$deadline" ] || fail "the overview has no $2 within $1s"
    sleep 1
  done
}

step "1. The console answers its probe"
request "GET $CONSOLE/health" "$CONSOLE/health"
echo "$BODY"
[ "$STATUS" = 200 ] || fail "/health: expected 200, got $STATUS"
printf '%s' "$BODY" | jq -e '.status == "ok"' >/dev/null || fail "/health's body: $BODY"
ok "/health is 200 $BODY"

step "2. A browser without a session is sent to sign in"
request "GET $CONSOLE/ (no cookie)" "$CONSOLE/"
[ "$STATUS" = 302 ] && [ "$LOCATION" = /sign-in ] \
  || fail "/ without a session: expected 302 to /sign-in, got $STATUS ${LOCATION:-no location}"
ok "/ is 302 to /sign-in"

step "3. Sign in with the operator token"
request "GET $CONSOLE/sign-in" -c "$JAR" "$CONSOLE/sign-in"
[ "$STATUS" = 200 ] || fail "/sign-in: expected 200, got $STATUS"
csrf=$(sed -n 's/.*name="_csrf_token"[^>]*value="\([^"]*\)".*/\1/p' "$WORK/body" | head -n 1)
[ -n "$csrf" ] || fail "the sign-in form has no _csrf_token"
request "POST $CONSOLE/sign-in _csrf_token=… token=<operator token>" -b "$JAR" -c "$JAR" \
  -X POST "$CONSOLE/sign-in" --data-urlencode "_csrf_token=$csrf" \
  --data-urlencode "token=$OPERATOR_TOKEN"
[ "$STATUS" = 302 ] && [ "$LOCATION" = / ] \
  || fail "sign-in: expected 302 to /, got $STATUS ${LOCATION:-no location}: $(grep -o 'id="sign-in-error"[^<]*<[^<]*<[^<]*<span>[^<]*' "$WORK/body" || true)"
ok "sign-in is 302 to /"

step "4 and 5. The overview shows both nodes"
request "GET $CONSOLE/ (signed in)" -b "$JAR" "$CONSOLE/"
[ "$STATUS" = 200 ] || fail "the overview: expected 200, got $STATUS ${LOCATION:-}"
grep -o 'data-node-id="[^"]*" *data-status="[^"]*"' "$WORK/body" || true
grep -qF 'data-node-id="a"' "$WORK/body" || fail "the overview has no tile for node a"
ok "the overview has node a"
grep -qF 'data-node-id="b"' "$WORK/body" || fail "the overview has no tile for node b"
NODES=$(node_ids | wc -l | tr -d ' ')
[ "$NODES" = 2 ] || fail "expected 2 nodes on the overview, got $NODES: $(node_ids | tr '\n' ' ')"
ok "the overview has node b ($NODES nodes)"

step "6. A limit put through node a is in force on node b"
# A rate of its own each run, so a second run proves the sync again.
rate=$((100 + RANDOM % 900))
limit="{\"rate\":$rate,\"burst\":$((rate * 2))}"
request "PUT $ADMIN_A/v1/tenants/acme/rate-limit $limit" -X PUT \
  -H "authorization: Bearer $OPERATOR_TOKEN" -H 'content-type: application/json' \
  -d "$limit" "$ADMIN_A/v1/tenants/acme/rate-limit"
echo "$BODY"
[ "$STATUS" = 200 ] || fail "PUT on node a: expected 200, got $STATUS $BODY"
printf '%s' "$BODY" | jq -e --argjson rate "$rate" '.source == "override" and .rate == $rate' >/dev/null \
  || fail "PUT on node a: expected the override, got $BODY"
deadline=$((SECONDS + SYNC_SECONDS))
while :; do
  request "GET $ADMIN_B/v1/tenants/acme/rate-limit" \
    -H "authorization: Bearer $OPERATOR_TOKEN" "$ADMIN_B/v1/tenants/acme/rate-limit"
  echo "$BODY"
  if [ "$STATUS" = 200 ] \
    && printf '%s' "$BODY" | jq -e --argjson rate "$rate" '.source == "override" and .rate == $rate' >/dev/null; then
    break
  fi
  [ "$SECONDS" -lt "$deadline" ] || fail "node b does not read acme's rate $rate within ${SYNC_SECONDS}s"
  sleep 1
done
ok "node b reads acme's override, rate $rate"

step "7 and 8. The overview says how the fleet shares state"
overview_until "$WAIT_SECONDS" 'data-sharing="limits:shared"'
grep -o 'data-sharing="[^"]*"' "$WORK/body"
ok "limits are shared"
grep -qF 'data-sharing="routes:memory"' "$WORK/body" \
  || fail "the overview does not say routes are in each node's memory"
ok "routes are in each node's memory"

echo
echo "OK: console example ($NODES nodes, $CHECKS checks)"
