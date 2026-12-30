#!/usr/bin/env bash
#
# The console image gate: start the built image and check what an operator
# checks in the first minute — the probe answers and the HEALTHCHECK turns
# healthy, a browser without a session is sent to sign in, the container is not
# root and listens off loopback on its HTTP port alone, the entrypoint's
# commands answer, and a bad environment exits 78 instead of crash-looping. No
# node answers the console here: it boots and serves without them. A published
# image (a `repo@sha256:…` reference, or any image named by SMOKE_COSIGN_IMAGE)
# is first checked for the keyless cosign signature .github/workflows/docker.yml
# makes.
#
#   packages/ankusa_console/scripts/smoke.sh jamescarr/ankusa-console:dev
#   packages/ankusa_console/scripts/smoke.sh jamescarr/ankusa-console@sha256:…   # + cosign verify
#
# Used by both `mise run docker:smoke ankusa_console` and
# .github/workflows/docker.yml, so it depends on nothing but docker, curl, and
# bash (and cosign, to verify one).
set -euo pipefail

IMAGE="${1:?usage: smoke.sh IMAGE}"
NAME=ankusa-console-smoke
# Host port; override when 4005 is taken on this machine.
PORT="${SMOKE_CONSOLE_PORT:-4005}"
URL=http://127.0.0.1:$PORT
# Throwaway: signs the session cookies of this run only.
SECRET="$(od -An -N48 -tx1 /dev/urandom | tr -d ' \n')"
# Two nodes nobody answers on: the console polls them and keeps serving.
NODES=a=127.0.0.1:4102,b=127.0.0.1:4112
# Who may have signed a published image: this repo's docker.yml, on main or on a
# console tag, with GitHub's OIDC issuer. Override for a fork.
COSIGN_IDENTITY="${SMOKE_COSIGN_IDENTITY:-^https://github\.com/jamescarr/ankusa/\.github/workflows/docker\.yml@refs/(heads/main|tags/ankusa_console-v.+)$}"
COSIGN_ISSUER="${SMOKE_COSIGN_ISSUER:-https://token.actions.githubusercontent.com}"

WORK="$(mktemp -d)"

cleanup() {
  rc=$?
  if [ "$rc" -ne 0 ]; then
    echo "--- container logs ($NAME) ---" >&2
    docker logs "$NAME" >&2 || true
  fi
  docker rm -f "$NAME" >/dev/null 2>&1 || true
  rm -rf "$WORK"
  exit "$rc"
}
trap cleanup EXIT

fail() { echo "FAIL: $*" >&2; exit 1; }

# http_code OUT CURL_ARGS... — body to OUT, status code to stdout.
http_code() {
  local out=$1
  shift
  curl -s -o "$out" -w '%{http_code}' "$@"
}

# check_config OUT ENV_ARGS... — `check-config` in a fresh container, its
# output to OUT, its exit status to stdout.
check_config() {
  local out=$1 rc=0
  shift
  docker run --rm "$@" "$IMAGE" check-config >"$out" 2>&1 || rc=$?
  echo "$rc"
}

# The signature first: nothing below should run an image nobody signed.
cosign_target="${SMOKE_COSIGN_IMAGE:-}"
case "$IMAGE" in
  *@sha256:*) cosign_target="${cosign_target:-$IMAGE}" ;;
esac
if [ -n "$cosign_target" ]; then
  command -v cosign >/dev/null || fail "cosign is not installed, so $cosign_target cannot be verified"
  # Docker Hub can serve a just-pushed signature tag late: up to 30 attempts,
  # 10 s apart.
  attempt=1
  until cosign verify --certificate-identity-regexp "$COSIGN_IDENTITY" \
    --certificate-oidc-issuer "$COSIGN_ISSUER" "$cosign_target" >"$WORK/cosign" 2>&1; do
    [ "$attempt" -lt 30 ] || fail "cosign verify failed for $cosign_target: $(cat "$WORK/cosign")"
    echo "cosign verify: attempt $attempt/30 failed: $(tail -n 1 "$WORK/cosign"); retrying in 10 s" >&2
    attempt=$((attempt + 1))
    sleep 10
  done
  echo "cosign verify: OK ($cosign_target)"
else
  echo "cosign verify: skipped (a locally built image is unsigned; pass a repo@sha256: reference or SMOKE_COSIGN_IMAGE)"
fi

# A leftover container from an interrupted run would make every check below lie.
docker rm -f "$NAME" >/dev/null 2>&1 || true

echo "==> starting $IMAGE"
docker run -d --name "$NAME" -p "127.0.0.1:$PORT:4005" \
  -e SECRET_KEY_BASE="$SECRET" -e ANKUSA_CONSOLE_NODES="$NODES" "$IMAGE" >/dev/null

echo "==> waiting for /health"
ready=false
for _ in $(seq 1 30); do
  if [ "$(http_code "$WORK/health" "$URL/health")" = "200" ]; then
    ready=true
    break
  fi

  if [ "$(docker inspect -f '{{.State.Running}}' "$NAME")" != "true" ]; then
    fail "the container exited during startup"
  fi

  sleep 1
done

[ "$ready" = "true" ] || fail "/health never returned 200 within 30s"
grep -q '"status":"ok"' "$WORK/health" || fail "/health's body: $(cat "$WORK/health")"
version=$(sed -n 's/.*"version":"\([^"]*\)".*/\1/p' "$WORK/health")
[ -n "$version" ] || fail "/health names no version: $(cat "$WORK/health")"

echo "==> the image's HEALTHCHECK (docker-entrypoint healthcheck) turns healthy"
health=""
for _ in $(seq 1 40); do
  health=$(docker inspect -f '{{.State.Health.Status}}' "$NAME")
  [ "$health" = "healthy" ] && break
  sleep 1
done
[ "$health" = "healthy" ] || fail "container health is '$health' after 40s"

echo "==> / without a session redirects to /sign-in"
code=$(http_code "$WORK/root" -D "$WORK/root.headers" "$URL/")
[ "$code" = "302" ] || fail "/ returned $code, expected 302"
grep -qi '^location: /sign-in' "$WORK/root.headers" ||
  fail "/ does not redirect to /sign-in: $(grep -i '^location:' "$WORK/root.headers" || echo 'no location')"

echo "==> the container runs as ankusa, not root"
user=$(docker exec "$NAME" id -un | tr -d '\r')
uid=$(docker exec "$NAME" id -u | tr -d '\r')
[ "$user" = "ankusa" ] || fail "the container runs as '$user'"
[ "$uid" != "0" ] || fail "the container runs as uid 0"

echo "==> remote and rpc: the node answers, as ankusa_console@127.0.0.1"
node=$(docker exec "$NAME" /usr/local/bin/docker-entrypoint rpc 'IO.puts(node())' | tr -d '\r' | tail -n 1)
[ "$node" = "ankusa_console@127.0.0.1" ] || fail "rpc printed '$node', expected ankusa_console@127.0.0.1"

echo "==> nothing but the HTTP port listens off loopback (distribution is loopback only)"
docker exec "$NAME" netstat -ltn >"$WORK/listen"
exposed=$(awk 'NR > 2 && $6 == "LISTEN" { print $4 }' "$WORK/listen" |
  grep -vE '^(127\.[0-9.]+|::1|::ffff:127\.[0-9.]+):[0-9]+$' |
  grep -vE ':4005$' || true)
[ -z "$exposed" ] || fail "listening off loopback: $(echo "$exposed" | tr '\n' ' ')"
grep -qE ':4005 .*LISTEN' "$WORK/listen" || fail "nothing listens on 4005: $(cat "$WORK/listen")"

echo "==> version: one line, the version /health reports"
printed=$(docker run --rm "$IMAGE" version 2>&1 | tr -d '\r')
[ "$printed" = "ankusa_console $version" ] || fail "version printed '$printed', expected 'ankusa_console $version'"

echo "==> check-config: the environment above is accepted"
rc=$(check_config "$WORK/ok" -e SECRET_KEY_BASE="$SECRET" -e ANKUSA_CONSOLE_NODES="$NODES")
[ "$rc" = "0" ] || fail "check-config exited $rc: $(cat "$WORK/ok")"
grep -qx 'config ok: 2 nodes, auth token, events none' "$WORK/ok" ||
  fail "check-config printed: $(cat "$WORK/ok")"

echo "==> check-config: no ANKUSA_CONSOLE_NODES exits 78"
rc=$(check_config "$WORK/nodes" -e SECRET_KEY_BASE="$SECRET")
[ "$rc" = "78" ] || fail "check-config without ANKUSA_CONSOLE_NODES exited $rc: $(cat "$WORK/nodes")"
grep -q '^config error: ANKUSA_CONSOLE_NODES is required' "$WORK/nodes" ||
  fail "check-config did not name ANKUSA_CONSOLE_NODES: $(cat "$WORK/nodes")"

echo "==> check-config: ANKUSA_CONSOLE_AUTH=none on 0.0.0.0 exits 78 without the override"
rc=$(check_config "$WORK/none" -e SECRET_KEY_BASE="$SECRET" -e ANKUSA_CONSOLE_NODES="$NODES" \
  -e ANKUSA_CONSOLE_AUTH=none)
[ "$rc" = "78" ] || fail "check-config with auth none on 0.0.0.0 exited $rc: $(cat "$WORK/none")"
grep -q '^config error: ANKUSA_CONSOLE_AUTH=none needs a loopback ANKUSA_CONSOLE_IP' "$WORK/none" ||
  fail "check-config did not refuse auth none: $(cat "$WORK/none")"
rc=$(check_config "$WORK/insecure" -e SECRET_KEY_BASE="$SECRET" -e ANKUSA_CONSOLE_NODES="$NODES" \
  -e ANKUSA_CONSOLE_AUTH=none -e ANKUSA_CONSOLE_ALLOW_INSECURE=true)
[ "$rc" = "0" ] || fail "check-config with ANKUSA_CONSOLE_ALLOW_INSECURE=true exited $rc: $(cat "$WORK/insecure")"
grep -qx 'config ok: 2 nodes, auth none, events none' "$WORK/insecure" ||
  fail "check-config printed: $(cat "$WORK/insecure")"

echo "smoke OK: $IMAGE"
