#!/usr/bin/env bash
#
# The soak gate: run the built image at a steady rate for DURATION seconds with
# tools/loadgen, sample /metrics and the container's resident memory every
# SAMPLE_INTERVAL seconds, let the queue drain, and fail when an accepted hook
# never reached the sink (`missing > 0`), a /metrics scrape held more than
# MAX_SERIES (10 000) lines, or the samples fail the memory gate
# (scripts/soak-gate.sh, which says what it checks and why): resident memory
# less the store's block cache and memtables grew by more than MAX_RSS_GROWTH
# (5 %) from the middle of the run to its end, the block cache or the memtables
# passed their ceiling, or `ankusa_dlq_rows` or `ankusa_claim_leases` was higher
# late in the run than early.
#
#   packages/ankusa_server/scripts/soak.sh jamescarr/ankusa:dev
#
# Used by `mise run bench:soak` and .github/workflows/soak.yml. Needs docker,
# curl, awk, and the Elixir toolchain from .mise.toml (for tools/loadgen).
#
# The image runs its baked demo config: one `demo` source, `verify: none`, one
# `log` sink. A hook is delivered when `ankusa_dispatch_deliveries_total{result="ok"}`
# counts it, so on a fresh container `missing = accepted - delivered`.
#
# Env knobs:
#
#   DURATION=3600         seconds of load
#   RATE=200              requests per second (open loop)
#   CONCURRENCY=64        loadgen workers
#   BODY_BYTES=1024       pad size of each body
#   SAMPLE_INTERVAL=15    seconds between /metrics + RSS samples (the gauges
#                         are sampled every `admin.gauge_interval_ms`, 15 s)
#   DRAIN_TIMEOUT=600     seconds to wait for the queue to empty after the load
#   MAX_RSS_GROWTH=0.05   allowed growth of resident memory less the block
#                         cache and memtables, fourth sixth to last sixth
#   MAX_BLOCK_CACHE_BYTES the block cache's ceiling (default: the running
#                         node's `queue.rocksdb.block_cache_bytes`, read from
#                         GET /v1/config)
#   MAX_MEMTABLE_BYTES=268435456   the memtables' ceiling (the store's fixed
#                         `db_write_buffer_size`)
#   MAX_SERIES=10000      allowed lines in the largest /metrics scrape of the run
#   SOAK_OUT=<dir>        where samples, metrics scrapes and soak.json go
#                         (default: <repo>/soak-out)
#   SOAK_HTTP_PORT=4000, SOAK_ADMIN_PORT=4002   host ports
#
# The first part of the run is warm-up for the memory gate (on the CI runner it
# lasted about 40 minutes), so a run much shorter than the hour is judged inside
# it: MAX_RSS_GROWTH=1 turns that one check off.
set -euo pipefail

IMAGE="${1:?usage: soak.sh IMAGE}"
NAME=ankusa-soak
DURATION="${DURATION:-3600}"
RATE="${RATE:-200}"
CONCURRENCY="${CONCURRENCY:-64}"
BODY_BYTES="${BODY_BYTES:-1024}"
SAMPLE_INTERVAL="${SAMPLE_INTERVAL:-15}"
DRAIN_TIMEOUT="${DRAIN_TIMEOUT:-600}"
MAX_RSS_GROWTH="${MAX_RSS_GROWTH:-0.05}"
MAX_MEMTABLE_BYTES="${MAX_MEMTABLE_BYTES:-268435456}"
MAX_SERIES="${MAX_SERIES:-10000}"
HTTP_PORT="${SOAK_HTTP_PORT:-4000}"
ADMIN_PORT="${SOAK_ADMIN_PORT:-4002}"
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../../.." && pwd)"
GATE="$ROOT/packages/ankusa_server/scripts/soak-gate.sh"
OUT="${SOAK_OUT:-$ROOT/soak-out}"
ADMIN_URL=http://127.0.0.1:$ADMIN_PORT
# Off loopback the admin API needs a credential: a throwaway token for this run.
ADMIN_TOKEN="$(od -An -N16 -tx1 /dev/urandom | tr -d ' \n')"

fail() { echo "FAIL: $*" >&2; exit 1; }

rm -rf "$OUT"
mkdir -p "$OUT"
LOADGEN_PID=""

cleanup() {
  rc=$?
  if [ -n "$LOADGEN_PID" ]; then kill "$LOADGEN_PID" >/dev/null 2>&1 || true; fi
  if [ "$rc" -ne 0 ]; then
    echo "--- container logs ($NAME, last 100 lines) ---" >&2
    docker logs --tail 100 "$NAME" >&2 || true
  fi
  docker rm -f "$NAME" >/dev/null 2>&1 || true
  exit "$rc"
}
trap cleanup EXIT

# Sum of /metrics lines `<name>{...<label filter>...} <value>`; 0 when none.
metric_sum() { # FILE NAME [LABEL_SUBSTRING]
  awk -v name="$2" -v want="${3:-}" '
    index($0, name "{") == 1 && (want == "" || index($0, want) > 0) { s += $NF }
    END { printf "%d\n", s }
  ' "$1"
}

# Total RSS (kB) of every process in the container: the BEAM and tini.
container_rss_kb() {
  docker exec "$NAME" sh -c "awk '/^VmRSS:/ { s += \$2 } END { print s }' /proc/[0-9]*/status"
}

docker rm -f "$NAME" >/dev/null 2>&1 || true

echo "==> starting $IMAGE"
docker run -d --name "$NAME" \
  --log-opt max-size=10m --log-opt max-file=2 \
  -p "127.0.0.1:$HTTP_PORT:4000" -p "127.0.0.1:$ADMIN_PORT:4002" \
  -e ANKUSA_ADMIN_IP=0.0.0.0 -e ANKUSA_ADMIN_TOKEN="$ADMIN_TOKEN" "$IMAGE" >/dev/null

echo "==> waiting for /health"
ready=false
for _ in $(seq 1 30); do
  if [ "$(curl -s -o /dev/null -w '%{http_code}' "$ADMIN_URL/health")" = "200" ]; then
    ready=true
    break
  fi
  [ "$(docker inspect -f '{{.State.Running}}' "$NAME")" = "true" ] || fail "the container exited during startup"
  sleep 1
done
[ "$ready" = "true" ] || fail "/health never returned 200 within 30s"

# The block cache's ceiling is the running node's own setting, not a copy of the
# default.
if [ -z "${MAX_BLOCK_CACHE_BYTES:-}" ]; then
  MAX_BLOCK_CACHE_BYTES=$(curl -s -H "Authorization: Bearer $ADMIN_TOKEN" "$ADMIN_URL/v1/config" |
    sed -n 's/.*"block_cache_bytes":\([0-9]*\).*/\1/p') || true
  [ -n "$MAX_BLOCK_CACHE_BYTES" ] || fail "GET /v1/config named no queue.rocksdb.block_cache_bytes"
fi
export MAX_RSS_GROWTH MAX_BLOCK_CACHE_BYTES MAX_MEMTABLE_BYTES

echo "==> loadgen: $RATE req/s, $CONCURRENCY workers, ${BODY_BYTES}B bodies, ${DURATION}s"
(cd "$ROOT/tools/loadgen" && mix deps.get --check-locked >/dev/null)
(
  cd "$ROOT/tools/loadgen"
  exec mix loadgen.run --url "http://127.0.0.1:$HTTP_PORT/webhooks/demo" \
    --concurrency "$CONCURRENCY" --duration "$DURATION" --rate "$RATE" --body-bytes "$BODY_BYTES" \
    --out "$OUT/acked.csv" --report "$OUT/loadgen-report.json"
) &
LOADGEN_PID=$!

echo "elapsed_s,rss_kb,dlq_rows,claim_leases,block_cache_bytes,memtable_bytes" >"$OUT/samples.csv"
start=$SECONDS
next=$((SECONDS + SAMPLE_INTERVAL))
n=0
while kill -0 "$LOADGEN_PID" 2>/dev/null; do
  sleep 1
  if [ "$SECONDS" -ge "$next" ]; then
    n=$((n + 1))
    next=$((next + SAMPLE_INTERVAL))
    m="$OUT/metrics-$n.prom"
    curl -s -H "Authorization: Bearer $ADMIN_TOKEN" "$ADMIN_URL/metrics" >"$m"
    rss=$(container_rss_kb)
    cache=$(metric_sum "$m" ankusa_store_block_cache_bytes)
    memtables=$(metric_sum "$m" ankusa_store_memtable_bytes)
    echo "$((SECONDS - start)),$rss,$(metric_sum "$m" ankusa_dlq_rows),$(metric_sum "$m" ankusa_claim_leases),$cache,$memtables" >>"$OUT/samples.csv"
    echo "    sample $n at $((SECONDS - start))s: rss ${rss} kB, block cache $((cache / 1024)) kB, memtables $((memtables / 1024)) kB, delivered $(metric_sum "$m" ankusa_dispatch_deliveries_total 'result="ok"')"
  fi
done
loadgen_rc=0
wait "$LOADGEN_PID" || loadgen_rc=$?
LOADGEN_PID=""
[ "$loadgen_rc" -eq 0 ] || fail "loadgen exited $loadgen_rc"

field() { sed -n "s/.*\"$1\":\([0-9]*\).*/\1/p" "$OUT/loadgen-report.json"; }
accepted=$(field accepted)
errors=$(field errors)
shed=$(field shed)

echo "==> draining (accepted $accepted)"
drain_deadline=$((SECONDS + DRAIN_TIMEOUT))
while :; do
  curl -s -H "Authorization: Bearer $ADMIN_TOKEN" "$ADMIN_URL/metrics" >"$OUT/metrics-final.prom"
  backlog=$(($(metric_sum "$OUT/metrics-final.prom" ankusa_queue_pending) + $(metric_sum "$OUT/metrics-final.prom" ankusa_queue_scheduled) + $(metric_sum "$OUT/metrics-final.prom" ankusa_queue_inflight)))
  delivered=$(metric_sum "$OUT/metrics-final.prom" ankusa_dispatch_deliveries_total 'result="ok"')
  if [ "$backlog" -eq 0 ] && [ "$delivered" -ge "$accepted" ]; then break; fi
  [ "$SECONDS" -lt "$drain_deadline" ] || break
  sleep 2
done

missing=$((accepted - delivered))
[ "$missing" -ge 0 ] || missing=0
dead=$(metric_sum "$OUT/metrics-final.prom" ankusa_queue_dead)
# The largest scrape of the run, in lines (`curl /metrics | wc -l`): the series
# budget per node, which must not grow with the load or the number of tenants.
series=$(for f in "$OUT"/metrics-*.prom; do wc -l <"$f"; done | tr -d ' ' | sort -n | tail -1)

# Without the store's two memory gauges every sample would subtract nothing and
# the gate would read the block cache filling as growth.
grep -q '^ankusa_store_block_cache_bytes{' "$OUT/metrics-final.prom" ||
  fail "the image exports no ankusa_store_block_cache_bytes: build it from this checkout (mise run docker:build)"

gate_json=$("$GATE" --json "$OUT/samples.csv")
cat >"$OUT/soak.json" <<EOF
{"image":"$IMAGE","duration_s":$DURATION,"rate":$RATE,"accepted":$accepted,"shed":$shed,"errors":$errors,"delivered":$delivered,"missing":$missing,"dead":$dead,$gate_json,"metrics_lines":$series}
EOF

echo
echo "soak summary"
echo "------------"
echo "accepted     $accepted (shed $shed, errors $errors)"
echo "delivered    $delivered"
echo "missing      $missing"
echo "dead         $dead"
gate_rc=0
"$GATE" "$OUT/samples.csv" || gate_rc=$?
echo "metrics      $series lines at most (limit $MAX_SERIES)"

[ "$missing" -eq 0 ] || fail "missing $missing: accepted hooks that no sink delivered"
[ "$series" -le "$MAX_SERIES" ] || fail "/metrics grew to $series lines > $MAX_SERIES"
[ "$gate_rc" -eq 0 ] || exit 1

echo "soak OK: $IMAGE"
