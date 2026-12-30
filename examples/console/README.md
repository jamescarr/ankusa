# Example: the console in front of a fleet

The Ankusa console (`jamescarr/ankusa-console`) is a web UI for operating an
Ankusa fleet. It reaches the nodes only through their operator APIs and the
lifecycle events they publish, and it holds no database. Here it runs in front
of two Ankusa nodes. The nodes share their limits, suspensions and quota counts
through Redis, keep their routes in memory, and publish every change to a NATS
JetStream subject that the console subscribes to. `run.sh` checks the stack
over real HTTP, as a browser and a control plane would. After that, sign in
from a browser and look around. The package is
[`packages/ankusa_console`](../../packages/ankusa_console/), and
[`DESIGN.md`](../../packages/ankusa_console/DESIGN.md) describes how it looks and behaves.

## What's here

| File | What it is |
| --- | --- |
| `docker-compose.yml` | Redis (the fleet store), NATS with JetStream, a one-shot `nats-init` that creates the stream, two Ankusa nodes built from this checkout (`ankusa-a` and `ankusa-b`, each with its own store), and the console, also built from this checkout |
| `ankusa.yml` | The one config both nodes run: token auth on the operator and route APIs, limits and quota counts shared through Redis, routes in memory from `routes.seed`, lifecycle events to NATS, two sources |
| `run.sh` | The eight checks: every request and its answer, an `OK` line at the end, or a non-zero exit with the services' logs |

## The config

```yaml
admin:
  auth:
    mode: token
    tokens:
      - {id: console-svc, token: example-service-token, scopes: [… every :read scope …, "tenant:*"]}
      - {id: operator, token: example-operator-token, scopes: [… every scope …, "tenant:*"]}

routes:
  enabled: true
  seed:                            # each node's routes, in its memory
    - {id: orders, path: "/webhooks/:tenant/orders", source_id: orders}
    - {id: dead, path: "/webhooks/:tenant/dead", source_id: dead}

rate_limits:
  scope: fleet                     # a tenant's quota counted once, in fleet.store
  overrides: fleet                 # a limit or a suspension written once, in force on both nodes
  default: {rate: 50, burst: 100}

fleet:
  store: {type: redis, url: redis://redis:6379, namespace: ankusa:fleet:console}

lifecycle:
  sinks:
    - {type: nats, servers: ["nats:4222"], subject: ankusa.lifecycle}
```

The console's side is environment variables in `docker-compose.yml`:

```yaml
ANKUSA_CONSOLE_NODES: a=ankusa-a:4002,b=ankusa-b:4002
ANKUSA_CONSOLE_SERVICE_TOKEN: example-service-token   # what its pollers read with
ANKUSA_CONSOLE_AUTH: token                            # an operator signs in with their own token
ANKUSA_CONSOLE_EVENTS: nats
ANKUSA_CONSOLE_NATS_SERVERS: nats:4222
ANKUSA_CONSOLE_NATS_SUBJECT: ankusa.lifecycle
```

The console polls each node's audit trail every 2 s, so it sees every change
without events. The NATS subscription makes a lifecycle change (a route, a
source, a suspension) show up at once. A node's NATS sink waits for
JetStream's ack, so the subject needs a stream, which `nats-init` creates.
The console subscribes to the subject directly and does not read the stream.

Both tokens and `SECRET_KEY_BASE` are literals for the demo, and the APIs and
the console are published on loopback only. A real deployment keeps the tokens
out of the file and makes its own secret key base.

## Run it

```sh
docker compose up --build -d --wait
./run.sh
docker compose down -v
```

(The first build compiles the Ankusa and console releases from this checkout,
so it takes a few minutes.) The console is on `localhost:4005`. The nodes'
ingest ports are 4000 (`ankusa-a`) and 4010 (`ankusa-b`), and their operator
APIs are on 4002 and 4012, all on loopback. If one of these ports is taken on
your machine, set `CONSOLE_PORT`, `INGEST_PORT_A`, `INGEST_PORT_B`,
`ADMIN_PORT_A` and `ADMIN_PORT_B` for both commands. To run published images
instead of building, set `ANKUSA_IMAGE` and `CONSOLE_IMAGE` (for example
`jamescarr/ankusa:edge` and `jamescarr/ankusa-console:edge`) and leave out
`--build`.

You can run `run.sh` again on the same stack. Each run writes a new rate, so
it proves the write reached the other node again.

## The checks

1. **The console's probe.** `GET /health` answers
   `200 {"status":"ok","version":"…"}`, with the console's version.
2. **No session, no console.** `GET /` without a cookie is `302` to
   `/sign-in`.
3. **Sign in.** The script reads the sign-in form's CSRF token and posts it
   with `example-operator-token`. The answer is `302` to `/`. The console
   checks the token against a node first: it must hold `tenant:*` and the
   read scopes its shared pages show.
4. and 5. **Both nodes on the overview.** The signed-in overview has a tile
   for each node:

   ```
   data-node-id="a" data-status="healthy"
   data-node-id="b" data-status="healthy"
   ```

6. **One write, two nodes.** A limit for `acme` is put through node `a`'s API
   and read back from node `b` within 5 s:

   ```
   PUT http://localhost:4002/v1/tenants/acme/rate-limit {"rate":927,"burst":1854} -> 200
   {"source":"override","tenant":"acme","rate":927,"burst":1854}
   GET http://localhost:4012/v1/tenants/acme/rate-limit -> 200
   {"source":"override","tenant":"acme","burst":1854,"rate":927}
   ```

7. and 8. **How the fleet shares state.** The overview's "How this fleet
   shares state" table, as its rows mark it:

   ```
   data-sharing="limits:shared"
   data-sharing="quota:shared"
   data-sharing="routes:memory"
   data-sharing="sources:node"
   data-sharing="lifecycle:same"
   ```

   Limits are written once and in force on both nodes. Routes and sources have
   one copy per node, so the console writes them to each node and shows
   whether the nodes agree.

The last line `run.sh` prints:

```
OK: console example (2 nodes, 8 checks)
```

## In a browser

Open <http://localhost:4005> and sign in with `example-operator-token`. The
overview shows both nodes, healthy, and that limits and suspensions are
Shared through `redis://redis:6379`. From there, try these:

- **Tenants**: open `acme`; its Limit tab shows the override `run.sh` wrote,
  marked Shared, and on both nodes.
- **Suspensions from the outside**: suspend a tenant with `curl` on node `b`,

  ```sh
  curl -X PUT localhost:4012/v1/tenants/globex/suspension \
    -H 'authorization: Bearer example-operator-token' \
    -d '{"mode":"reject","reason":"demo"}'
  ```

  and the open console raises an alert, "globex was suspended". The change
  reaches it twice: as a lifecycle event from NATS, and from node `b`'s audit
  trail.
- **Dead letters**: a hook to the `dead` source,
  `curl -X POST localhost:4000/webhooks/umbrella/dead -d '{}'`, is
  dead-lettered at once on node `a` (its sink is refused by the egress
  policy).
- **Routes**: the two seeded routes, In sync on both nodes. A route made here
  is kept in each node's memory and is gone when that node restarts.
