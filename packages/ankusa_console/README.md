# jamescarr/ankusa-console

The Ankusa console: a Phoenix LiveView app for administering an Ankusa fleet.
It reaches the nodes only through what every node already serves, the
operator API, the route-management API and the lifecycle events the fleet
publishes, and holds no database. The plan it is built from is
[`ANKUSA_CONSOLE_PLAN.md`](https://github.com/jamescarr/ankusa/blob/main/ANKUSA_CONSOLE_PLAN.md).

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

## The image

```sh
mise run docker:build ankusa_console   # jamescarr/ankusa-console:dev
docker run --rm -p 4005:4005 -e SECRET_KEY_BASE="$(mix phx.gen.secret)" \
  jamescarr/ankusa-console:dev
```

| Variable | |
| --- | --- |
| `SECRET_KEY_BASE` | required: signs and encrypts the session cookie |
| `PORT` | the listener's port, `4005` |
| `PHX_HOST` | the host of the URLs the console generates, `localhost` |

The checks it must pass: `mise run check:package ankusa_console`.
