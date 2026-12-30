#!/usr/bin/env bash
#
# Which images a diff can change: reads the changed paths on stdin, one per
# line, and prints the `packages` list .github/workflows/docker.yml builds on a
# branch or pull-request run, as comma-separated JSON strings (the workflow puts
# the brackets around it):
#
#   packages/ankusa_console/**, packages/sdk-elixir/**   "ankusa_console"
#   any other packages/ankusa*/**, packages/async_api_spex/**
#                                                        "ankusa_server","ankusa_gateway_server"
#   .dockerignore, .github/workflows/docker.yml, this script, or no input at all
#                                                        all three
#
# The console path-depends on sdk-elixir and on nothing else here; the two node
# images build on core, the adapters, the gateway packages and async_api_spex.
# Like ci.yml's `changes` job, it fails towards building: a diff that could not
# be read reaches it as no input, and so does one with no path it knows, and
# both build every image.
#
#   printf 'packages/ankusa_console/lib/a.ex\n' | scripts/ci/docker-packages.sh   # "ankusa_console"
set -euo pipefail

nodes=false
console=false
any=false

# `|| [ -n "$path" ]`: a last line without its newline still counts.
while IFS= read -r path || [ -n "$path" ]; do
  [ -n "$path" ] || continue
  case "$path" in
    packages/ankusa_console/* | packages/sdk-elixir/*)
      console=true
      any=true
      ;;
    packages/ankusa*/* | packages/async_api_spex/*)
      nodes=true
      any=true
      ;;
    .dockerignore | .github/workflows/docker.yml | scripts/ci/docker-packages.sh)
      nodes=true
      console=true
      any=true
      ;;
  esac
done

if [ "$any" = false ]; then
  nodes=true
  console=true
fi

list=""
if [ "$nodes" = true ]; then list='"ankusa_server","ankusa_gateway_server"'; fi
if [ "$console" = true ]; then list="$list${list:+,}\"ankusa_console\""; fi
printf '%s\n' "$list"
