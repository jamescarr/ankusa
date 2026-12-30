# syntax=docker/dockerfile:1.7@sha256:a57df69d0ea827fb7266491f2813635de6f17269be881f696fbfdf2d83dda33e
#
# The Ankusa console (jamescarr/ankusa-console): a Phoenix LiveView app that
# administers an Ankusa fleet over its nodes' HTTP APIs and lifecycle events.
# No Ankusa node runs in it.
#
# The build context is the repo root, not packages/ankusa_console/, so the
# path dependency (`../sdk-elixir`) resolves to this checkout. Only the two
# packages are copied.
#
# Every image reference here is pinned by the digest of its multi-arch index
# (`mise run lint:pins` fails a bare tag), the same pins as
# packages/ankusa_gateway_server/Dockerfile. To bump one, change tag and digest
# together in every Dockerfile, in a PR:
#   docker buildx imagetools inspect elixir:1.20.4-alpine --format '{{json .Manifest.Digest}}'
FROM elixir:1.20.4-alpine@sha256:f95251968625b0b61716355b372b58b1916bb618b949de3d2e62fb803ad68784 AS build

# cmake builds brod's crc32cer NIF; git fetches the heroicons and daisyUI deps.
RUN apk add --no-cache build-base cmake git && mix local.hex --force && mix local.rebar --force
ENV MIX_ENV=prod
WORKDIR /repo

# The deps layer: mix.exs and mix.lock alone let `deps.get` resolve, and the
# download is cached until one of these lockfiles changes.
COPY packages/sdk-elixir/mix.exs packages/sdk-elixir/mix.lock ./packages/sdk-elixir/
COPY packages/ankusa_console/mix.exs packages/ankusa_console/mix.lock ./packages/ankusa_console/

WORKDIR /repo/packages/ankusa_console
RUN mix deps.get --only prod

WORKDIR /repo
COPY packages/sdk-elixir ./packages/sdk-elixir
COPY packages/ankusa_console ./packages/ankusa_console

# `compile` before the assets: the JS bundle imports the colocated hooks the
# LiveView compiler writes under _build.
WORKDIR /repo/packages/ankusa_console
RUN mix deps.get --only prod && mix compile && mix assets.deploy && mix release ankusa_console

# Alpine 3.24 to match the build stage. curl is for the healthcheck, tini reaps
# the BEAM's children as PID 1, and liblksctp silences the warning ERTS prints
# on every `check-config`, `version`, `remote` and `rpc` when it cannot dlopen
# libsctp.
FROM alpine:3.24@sha256:f59abe656b692d901e184be3445e084786602108599d2a51d229c0f5a48c71bf

RUN apk add --no-cache libstdc++ libgcc ncurses-libs openssl ca-certificates tini curl liblksctp \
 && addgroup -S ankusa && adduser -S -G ankusa -h /opt/ankusa-console ankusa

COPY --from=build --chown=ankusa:ankusa /repo/packages/ankusa_console/_build/prod/rel/ankusa_console /opt/ankusa-console
COPY --chmod=0755 packages/ankusa_console/rel/docker-entrypoint.sh /usr/local/bin/docker-entrypoint

# Never root.
USER ankusa

# Distribution is on, bound to loopback only (`rel/env.sh.eex`,
# `rel/vm.args.eex`, `rel/remote.vm.args.eex`), so `docker exec …
# docker-entrypoint remote|rpc` works and nothing outside the container can
# reach it. Under `--network host` the host's loopback is the container's, and
# the cookie is the same in every copy of the image: set RELEASE_DISTRIBUTION=none
# there.
# ANKUSA_CONSOLE_IP=0.0.0.0: a container is reached through its published port.
ENV PHX_SERVER=true LANG=C.UTF-8 ANKUSA_CONSOLE_IP=0.0.0.0

EXPOSE 4005

HEALTHCHECK --interval=10s --timeout=3s --start-period=15s \
  CMD /usr/local/bin/docker-entrypoint healthcheck || exit 1

ENTRYPOINT ["/sbin/tini", "--", "/usr/local/bin/docker-entrypoint"]
CMD ["start"]
