# jamescarr/ankusa-console

The Ankusa console: a Phoenix LiveView app for administering an Ankusa fleet.
It reaches the nodes only through what every node already serves, the
operator API, the route-management API and the lifecycle events the fleet
publishes, and holds no database. Running it in front of a fleet, the tokens
it needs, how a write reaches every node and how changes arrive are in
[`docs/console.md`](https://github.com/jamescarr/ankusa/blob/main/docs/console.md);
[`examples/console`](https://github.com/jamescarr/ankusa/tree/main/examples/console)
runs the image in front of two nodes. How it looks and behaves is
[`DESIGN.md`](DESIGN.md). The plan it is built from is
[`ANKUSA_CONSOLE_PLAN.md`](https://github.com/jamescarr/ankusa/blob/main/ANKUSA_CONSOLE_PLAN.md).

## What is in it

| Page | Address |
| --- | --- |
| Overview: every node, the fleet's numbers, how it shares state | `/` |
| A node: its checks, queue, rates and config | `/nodes/<id>` |
| Tenants, and one tenant's usage, limit, suspension, routes, sources and activity | `/tenants`, `/tenants/<id>` |
| Routes, the IP rules and the dry run | `/routes` |
| Sources | `/sources` |
| Dead letters | `/dlq` |
| Replays | `/replays` |
| Quarantine | `/quarantine` |
| Activity: changes and lifecycle events | `/activity` |

## Run it from the checkout

```sh
mix setup        # deps, the esbuild and tailwind binaries, the assets
mix phx.server   # http://localhost:4005, GET /health answers {"status":"ok",…}
```

Against the fleet the console is built and tested on: two Ankusa nodes, `a`
and `b`, and the three brokers their lifecycle events go to (NATS and Kafka
for node `a`, Redis for node `b`), from this package's `docker-compose.yml`.
`dev/seed.exs` writes four tenants, two API-made sources, three dead letters
and two held hooks through the nodes' APIs, and may run again:

```sh
docker compose up -d --wait
mix run --no-start dev/seed.exs   # last line: SEEDED tenants=4 routes_a=4 …
mix phx.server
```

The development console reads node `a`'s lifecycle events from that NATS
(`console.lifecycle` on `localhost:4233`) and that Kafka (the topic
`console.lifecycle` on `localhost:19192`), and node `b`'s from that Redis (the
channel `console.lifecycle` on `localhost:6409`), so a change made there shows
at once rather than at the next read of the node's audit trail.

| | node `a` | node `b` |
| --- | --- | --- |
| ingest | `localhost:4100` | `localhost:4110` |
| operator API | `localhost:4102` | `localhost:4112` |
| route-management API | `localhost:4103` | `localhost:4113` |

NATS is on `4233`, Redpanda on `19192` and Redis on `6409`. The nodes' tokens
are in `test/fleet/node-a.yml`: `alice-operator-token` may do everything,
`bob-readonly-token` and `console-service-token` read everything, and
`acme-tenant-token` reads only tenant `acme`'s limits. `mise run check:package
ankusa_console` brings the fleet up and down around the suite.

What the console does is proved by the drill, one self-asserting case per
feature (`dev/drill/case_<name>.exs`), run against that fleet once it is
seeded. Each case prints `PASS <name>: k=v …` or `FAIL <name>: <why>`, and
the run exits 1 when one failed:

```sh
mix run dev/drill.exs                   # every case
CASE=harness mix run dev/drill.exs      # one, or several comma-separated
```

## The image

```sh
mise run docker:build ankusa_console   # jamescarr/ankusa-console:dev
docker run --rm -p 4005:4005 -e SECRET_KEY_BASE="$(mix phx.gen.secret)" \
  -e ANKUSA_CONSOLE_NODES=a=node-a.internal,b=node-b.internal \
  jamescarr/ankusa-console:dev
```

The environment is checked when the console starts; a bad one prints one
`config error:` line and exits 78. The variables most deployments set (every
one is in `AnkusaConsole.Config`, and in the table of
[`docs/console.md`](https://github.com/jamescarr/ankusa/blob/main/docs/console.md#environment),
which the drill's `docs_env` case holds to it):

| Variable | |
| --- | --- |
| `ANKUSA_CONSOLE_NODES` | required: the nodes, `[label=][scheme://]host[:port[:routes-port]]`, comma-separated (port `4002`) |
| `SECRET_KEY_BASE` | required, at least 64 bytes: signs and encrypts the session cookie |
| `ANKUSA_CONSOLE_SERVICE_TOKEN` | the read-only token the background polling uses |
| `ANKUSA_CONSOLE_URL` | the address browsers use, `http://localhost:<port>`; an https one turns on the redirect to https and HSTS |
| `ANKUSA_CONSOLE_IP`, `ANKUSA_CONSOLE_PORT` | the listener, `0.0.0.0` in the image and `4005` |
| `ANKUSA_CONSOLE_EVENTS` | `nats`, `kafka`, `redis`: where the fleet's lifecycle events are read |

The image's entrypoint takes one command (`start` when none is given):

| Command | Does |
| --- | --- |
| `start` | runs the console |
| `check-config` | checks the environment and prints `config ok: <n> nodes, auth <mode>, events <sources or none>`, or the `config error:` line and exits 78 |
| `version` | prints `ankusa_console <version>` |
| `healthcheck` | exits 0 when `GET /health` answers on `ANKUSA_CONSOLE_PORT`: the image's `HEALTHCHECK` |
| `remote` | an IEx shell attached to the running console (`docker exec -it <container> docker-entrypoint remote`) |
| `rpc EXPR` | evaluates `EXPR` inside the running console and prints what it prints |

Anything else runs as given (`docker run --rm -it jamescarr/ankusa-console:dev
sh`). Erlang distribution, which `remote` and `rpc` use, listens on loopback
only, so nothing outside the container can reach it; the container runs as the
user `ankusa`. `mise run docker:smoke ankusa_console` builds the image and
checks all of this (`scripts/smoke.sh`).

## Signing in

An operator signs in at `/sign-in` with an Ankusa admin token; against the
test fleet, `alice-operator-token`. The token must hold `tenant:*`, one of
`rate_limits:read`, `dlq:read`, `replays:read` or `quarantine:read`, and
`audit:read`, `metrics:read`, `config:read` and `replays:read`, because every
page shows what the console's own polling reads with the service token. The
console keeps the token in memory on the server and sends every request it
makes for that operator under it; the browser's cookie holds only a session
id. A session unused for `ANKUSA_CONSOLE_SESSION_TTL_S` (12 hours) ends, and
ten attempts a minute are allowed from one address. With
`ANKUSA_CONSOLE_AUTH=none` (a loopback `ANKUSA_CONSOLE_IP`, or
`ANKUSA_CONSOLE_ALLOW_INSECURE=true`) there is no sign-in and the service
token does everything.

The checks it must pass: `mise run check:package ankusa_console`. Its suite
also runs the shell's browser script (`test/js/shell_test.mjs`: the theme and
the rail) under Node, which `mise install` provides.
