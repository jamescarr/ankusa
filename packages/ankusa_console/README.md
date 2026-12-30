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

Against the fleet the console is built and tested on (two Ankusa nodes and
three brokers, from this package's `docker-compose.yml` and `dev/seed.exs`,
which arrive with the plan's bullet 4):

```sh
docker compose up -d --wait
mix run --no-start dev/seed.exs
mix phx.server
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
one is in `AnkusaConsole.Config`):

| Variable | |
| --- | --- |
| `ANKUSA_CONSOLE_NODES` | required: the nodes, `[label=][scheme://]host[:port[:routes-port]]`, comma-separated (port `4002`) |
| `SECRET_KEY_BASE` | required, at least 64 bytes: signs and encrypts the session cookie |
| `ANKUSA_CONSOLE_SERVICE_TOKEN` | the read-only token the background polling uses |
| `ANKUSA_CONSOLE_URL` | the address browsers use, `http://localhost:<port>`; an https one turns on the redirect to https and HSTS |
| `ANKUSA_CONSOLE_IP`, `ANKUSA_CONSOLE_PORT` | the listener, `0.0.0.0` in the image and `4005` |
| `ANKUSA_CONSOLE_EVENTS` | `nats`, `kafka`, `redis`: where the fleet's lifecycle events are read |

The checks it must pass: `mise run check:package ankusa_console`.
