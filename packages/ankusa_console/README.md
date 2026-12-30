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
  jamescarr/ankusa-console:dev
```

| Variable | |
| --- | --- |
| `SECRET_KEY_BASE` | required: signs and encrypts the session cookie |
| `PORT` | the listener's port, `4005` |
| `PHX_HOST` | the host of the URLs the console generates, `localhost` |

The checks it must pass: `mise run check:package ankusa_console`.
