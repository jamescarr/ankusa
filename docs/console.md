# The console

The Ankusa console is a web UI for operating a fleet of Ankusa nodes. It shows
every node on one screen and lets an operator read and change tenants'
limits and suspensions, routes, IP rules, sources, dead letters, replay jobs
and the quarantine pen. Each change goes to every node that needs it. The
console runs as its own image, `jamescarr/ankusa-console`, and talks to the
nodes only through the APIs they already serve and the lifecycle events they
publish.

![The overview of a two-node fleet: a strip of fleet numbers, one tile per node with its status, roles, ingest sparkline, pending and dead letters, a table of how the fleet shares limits, routes and sources, and the newest changes.](images/console/overview.png)

## What it is, and what it is not

The console is a Phoenix LiveView application in its own package,
[`packages/ankusa_console`](https://github.com/jamescarr/ankusa/tree/main/packages/ankusa_console).
It has no database. It keeps what it learns from the nodes in memory and
rebuilds it from them when it starts, so it runs as **one replica** in front of
**one fleet** of at most 50 nodes. It reaches a node through three things the
node already has: the operator API (`admin.port`, 4002), the route-management
API (`routes.admin.port`, 4003), and the lifecycle events the fleet publishes
to NATS, Kafka or Redis. There is no clustering, no agent on the nodes, and no
endpoint added to Ankusa for it.

What it does:

- the fleet's overview, and each node's checks, queue, rates and config;
- tenants: usage on every node, the rate limit, quota and hold share,
  suspension and resume, quota reset;
- routes: list, create, edit, enable, disable and delete; the IP rules; a dry
  run of a request;
- sources: list, create, edit and delete;
- dead letters, and replay jobs started, paused, resumed and cancelled across
  the nodes;
- the quarantine pen and its held hooks: list, purge, release;
- the activity feed: every change on every node, and the lifecycle events as
  they arrive.

What it does not do: node operations (the log level, a config reload), a
tenant erase, the Helm chart, OIDC sign-in, RabbitMQ as an event source,
archive and lifecycle replays, a DLQ purge, bulk limit writes, more than one
fleet per console, or more than one console replica.

## Running the image

```bash
# The https URL assumes a TLS-terminating proxy in front of port 4005; without
# one, give http://localhost:4005, or every request is redirected to https.
docker run --rm -p 4005:4005 \
  -e ANKUSA_CONSOLE_NODES=a=node-a.internal,b=node-b.internal \
  -e ANKUSA_CONSOLE_SERVICE_TOKEN="$CONSOLE_SERVICE_TOKEN" \
  -e ANKUSA_CONSOLE_URL=https://console.example.com \
  -e SECRET_KEY_BASE="$(head -c 64 /dev/urandom | base64 | tr -d '\n')" \
  jamescarr/ankusa-console:edge
```

The environment is checked before anything starts. A bad one prints a single
`config error: <message>` line and the container exits 78. `docker run …
jamescarr/ankusa-console:edge check-config` checks it without starting:
`config ok: 2 nodes, auth token, events none`. The image's other commands
(`version`, `healthcheck`, `remote`, `rpc`) are in the package's
[README](https://github.com/jamescarr/ankusa/blob/main/packages/ankusa_console/README.md).
[`examples/console`](https://github.com/jamescarr/ankusa/tree/main/examples/console)
runs the image in front of two nodes that share their limits through Redis.

Keep `SECRET_KEY_BASE` the same across restarts. It signs and encrypts the
session cookie, so a new one signs every operator out.

### Environment

| Variable | Default | What it is |
| --- | --- | --- |
| `ANKUSA_CONSOLE_NODES` | required | The nodes, comma-separated, each `[label=][scheme://]host[:port[:routes-port]]`. The scheme is `http` or `https`, the port is the operator API's (`4002`). The routes port is the route-management listener as the console reaches it; without it the console uses the `routes.admin.port` the node reports. A label is 1 to 32 of `A-Z a-z 0-9 _ -` and defaults to `host-port`. An `http` name that resolves to several addresses is one node per address (`<label>@<address>`), looked up again every 30 s. |
| `ANKUSA_CONSOLE_SERVICE_TOKEN` | none | The bearer token the console's background polling reads every node with. Without one it sends no `authorization` header. |
| `ANKUSA_CONSOLE_AUTH` | `token` | `token`: operators sign in with their own token. `none`: no sign-in, and the service token does everything; allowed only on a loopback `ANKUSA_CONSOLE_IP` or with the next variable. |
| `ANKUSA_CONSOLE_ALLOW_INSECURE` | `false` | `true` allows `ANKUSA_CONSOLE_AUTH=none` on any address, because something in front of the console authenticates every caller. |
| `ANKUSA_CONSOLE_IP` | `127.0.0.1` | The address it listens on, IPv4 or IPv6. The image sets `0.0.0.0`. |
| `ANKUSA_CONSOLE_PORT` | `4005` | The port it listens on. |
| `ANKUSA_CONSOLE_URL` | `http://localhost:<port>` | The address browsers use. Generated URLs and the websocket's origin check take it. When it is `https`, plain requests are redirected to https, responses carry HSTS, and the cookie is `Secure`; `localhost` and `127.0.0.1` stay plain, for probes. |
| `SECRET_KEY_BASE` | required | At least 64 bytes. Signs and encrypts the session cookie. |
| `ANKUSA_CONSOLE_SESSION_TTL_S` | `43200` | Seconds a session may stay unused before it ends. |
| `ANKUSA_CONSOLE_CACERTFILE` | none | A CA bundle for `https` nodes. |
| `ANKUSA_CONSOLE_EVENTS` | none | Where to read the fleet's lifecycle events: `nats`, `kafka`, `redis`, comma-separated. |
| `ANKUSA_CONSOLE_NATS_SERVERS`, `ANKUSA_CONSOLE_NATS_SUBJECT` | required with `nats` | `host:port[,host:port]`, and the subject the nodes publish to. |
| `ANKUSA_CONSOLE_NATS_USERNAME`, `ANKUSA_CONSOLE_NATS_PASSWORD`, `ANKUSA_CONSOLE_NATS_TOKEN`, `ANKUSA_CONSOLE_NATS_TLS` | none, `false` | NATS credentials, and TLS. |
| `ANKUSA_CONSOLE_KAFKA_BROKERS`, `ANKUSA_CONSOLE_KAFKA_TOPIC` | required with `kafka` | `host:port[,host:port]`, and the topic the nodes produce to. |
| `ANKUSA_CONSOLE_KAFKA_TLS`, `ANKUSA_CONSOLE_KAFKA_SASL_MECHANISM`, `ANKUSA_CONSOLE_KAFKA_SASL_USERNAME`, `ANKUSA_CONSOLE_KAFKA_SASL_PASSWORD` | `false`, none | TLS, and SASL with the mechanism `plain`, `scram_sha_256` or `scram_sha_512`. |
| `ANKUSA_CONSOLE_REDIS_URL`, `ANKUSA_CONSOLE_REDIS_CHANNEL` | required with `redis` | A `redis://` or `rediss://` URL, and the pub/sub channel the nodes publish to. |

A variable set to an empty value counts as unset.

### Tokens and scopes

The console uses two kinds of token, and every one of them is an ordinary
admin token of the nodes ([Control-plane authentication](configuration.md#control-plane-authentication)).

**The service token** feeds the background polling every operator shares:
`/health` and `/ready` every 5 s, `/v1/wal` every 5 s, `/metrics` every 15 s,
`/v1/config` every 60 s, `/v1/audit` every 2 s, and `/v1/replays` every 5 s
while a job runs (else every 30 s). It needs `metrics:read`, `config:read`,
`audit:read`, `replays:read` and `tenant:*`, and nothing that writes. Without
`config:read` the console does not know a node's roles or stores, and treats
it as a node of its own for every write; without `audit:read` it sees that
node's changes only through lifecycle events.

**An operator's token** is what someone pastes at `/sign-in`. The console keeps
it on the server, in memory, and sends every request it makes for that
operator under it, so the nodes enforce its scopes and their audit trails name
its `id`. The browser's cookie holds only a session id. To sign in, a token
needs:

- `tenant:*`: a token limited to some tenants is refused, because every page
  spans tenants;
- one of `rate_limits:read`, `dlq:read`, `replays:read` or `quarantine:read`;
- `audit:read`, `metrics:read`, `config:read` and `replays:read`, because the
  pages show what the service token's polling read, and an operator must be
  allowed to read it.

Past that, each page and action asks for the node's own scope, and a missing
one is shown as `This token lacks <scope>.` and nothing is written:

| To | Scope |
| --- | --- |
| read a tenant's limit and usage, list custom limits | `rate_limits:read` |
| change a limit, reset a quota | `rate_limits:write` |
| suspend or resume a tenant | `tenants:write` |
| read routes and IP rules, dry-run a request | `routes:read` |
| change routes and IP rules | `routes:write` |
| read sources | `sources:read` |
| change sources | `sources:write` |
| read dead letters | `dlq:read` |
| start a dead-letter replay | `replays:write` and `dlq:write` |
| release the quarantine pen | `replays:write` and `quarantine:write` |
| pause, resume or cancel a replay | `replays:write` |
| read the pen | `quarantine:read` |
| purge the pen | `quarantine:write` |

Sign-in allows ten attempts a minute from one address. A node answering `401`
to an operator's request ends that session. With `ANKUSA_CONSOLE_AUTH=none`
there is no sign-in page, and the service token is the operator, so it then
needs every write scope the console should be able to use.

### What each node must serve

The console needs the operator API on, with `admin.auth`, and, for the Routes
page, route management on with `routes.admin.auth` accepting the same tokens.
YAML anchors keep the two blocks one:

```yaml
admin:
  enabled: true
  port: 4002
  ip: 0.0.0.0                      # reachable from the console
  auth: &auth
    mode: token
    tokens:
      - id: console-svc
        token: "${CONSOLE_SERVICE_TOKEN}"
        scopes: [metrics:read, config:read, audit:read, replays:read, "tenant:*"]
      - id: alice
        token: "${ALICE_ADMIN_TOKEN}"
        scopes: [metrics:read, config:read, audit:read, rate_limits:read, rate_limits:write,
                 tenants:write, routes:read, routes:write, sources:read, sources:write,
                 dlq:read, dlq:write, replays:read, replays:write,
                 quarantine:read, quarantine:write, "tenant:*"]

routes:
  enabled: true
  admin:
    port: 4003
    ip: 0.0.0.0                    # the console must reach this listener too
    auth: *auth
```

Bind the route-management listener where the console can reach it. A node
reports the port it listens on, which is not always the one the console
reaches (a published port, a proxy): give that one as the third field of the
node's entry, `a=node-a.internal:4002:14003`. A node with route management off
is shown as such, and the Routes page leaves it out.

## One write, every node

A limit, a suspension, a route or a source lives on the node that took it,
unless the fleet shares it through a store. The console reads each node's
`/v1/config` to learn which, and spreads a write accordingly:

| What | Written to |
| --- | --- |
| a limit, a suspension | every `edge` node, once per shared store when `rate_limits.overrides: fleet` |
| a quota reset | every `edge` node |
| a route, the IP rules | every `edge` node with route management on, once per shared route store |
| a source | every node whose source store is not the config file, once per shared source store |
| a dead-letter replay | every `dispatch` node, under one job id |
| a quarantine release | every node with the `edge` and `dispatch` roles and a disk queue, under one job id |
| a quarantine purge | every `edge` node |

Every request of one write carries the same `X-Request-Id`, so the nodes'
audit trails tie their rows together, and the Activity page shows them as one
row. The page shows each node's answer: Applied, No change, Not applicable
(the node does not run the role) or Failed with the node's own sentence, and
Retry on the nodes that failed. A node the console has not reached since it
started is never left out silently: it is a target of every write, and its
answer says why it was not written.

Through a shared store the write goes to one node of the group. It moves to
the next only when the first provably did not take it: the connection was
never made, a `503` carrying one of the node's own codes, or `409
policy_unreadable`. A timeout, a dropped connection or any other `5xx` may
have been applied, so it is reported as "The node may have applied this; read
it again before repeating" and never sent again behind the operator's back.
A `409 policy_conflict` (another node wrote the tenant at the same moment) is
repeated once.

### Shared, In sync, Drifted

Beside each limit, suspension, route, source and the IP rules the console says
where it lives and whether the nodes agree:

| Word | Means |
| --- | --- |
| Shared | one copy, in a store the nodes share |
| In sync | one copy per node, and every node answered the same |
| Drifted | one copy per node, and two of them differ, or a node lacks it; the console names the nodes of each value |
| Unknown | a node did not answer, and the ones that did agree |

A drifted object offers one action that repairs it: apply one node's value to
all.

## Routes on the default store do not survive a restart

A node's default route store keeps definitions in its memory. A route or the
IP rules written through the API, by the console or anyone else, are gone when
that node restarts; it comes back with its `routes.seed` and its configured
`routes.ip_rules`. The console says so before each route write, and after such
a restart the node shows as Drifted from the others. Limits, suspensions and
the sources of a `persistent` source store survive a restart.

There are two ways out ([Route management](configuration.md#route-management)):

- put the routes a fleet always needs in `routes.seed`, on every node, and use
  the console for the rest knowing they last until a restart;
- keep routes in Redis, which every node shares and which survives restarts:

  ```yaml
  routes:
    enabled: true
    store: {type: redis, url: redis://cache:6379, namespace: ankusa:routes}
  ```

  The console then writes a route once and shows it as Shared.

## How changes arrive

A change made anywhere, by anyone (the console, `curl`, a deploy script, a
quota crossing), reaches every open page in two ways.

### The audit trail

The console reads every node's audit trail (`GET /v1/audit`) every 2 s. It is
complete: limit writes, quota resets, purges and replays are in it, which
lifecycle events do not carry. It needs nothing configured beyond the service
token's `audit:read`. A changed tenant, route or source refreshes the pages
that show it within about two seconds, and a tenant suspended, resumed, near
or over its quota or with a full hold share raises an alert.

### Lifecycle events

With lifecycle events the same refresh is immediate. Point the console at the
broker the nodes publish their [lifecycle events](asyncapi.md#lifecycle-events)
to. It subscribes from the moment it starts and takes every event, with no
consumer group and no durable consumer, so a second console gets every event
too and takes nothing from another reader. Events published while the console
is down are not sent to it later; it reads each node's audit trail when it
starts. An event that two sources deliver is counted once.

| Broker | On each node (`lifecycle.sinks`) | On the console |
| --- | --- | --- |
| NATS JetStream | `{type: nats, servers: ["nats:4222"], subject: ankusa.lifecycle}` | `ANKUSA_CONSOLE_EVENTS=nats`, `ANKUSA_CONSOLE_NATS_SERVERS=nats:4222`, `ANKUSA_CONSOLE_NATS_SUBJECT=ankusa.lifecycle` |
| Kafka | `{type: kafka, brokers: ["kafka:9092"], topic: ankusa.lifecycle}` | `ANKUSA_CONSOLE_EVENTS=kafka`, `ANKUSA_CONSOLE_KAFKA_BROKERS=kafka:9092`, `ANKUSA_CONSOLE_KAFKA_TOPIC=ankusa.lifecycle` |
| Redis pub/sub | `{type: redis, url: "redis://redis:6379", channel: ankusa.lifecycle}` | `ANKUSA_CONSOLE_EVENTS=redis`, `ANKUSA_CONSOLE_REDIS_URL=redis://redis:6379`, `ANKUSA_CONSOLE_REDIS_CHANNEL=ankusa.lifecycle` |

What each costs:

- **NATS.** A NATS subject needs a stream that covers it. While the console is
  subscribed, a subject with no stream no longer fails fast as `no_stream`:
  each attempt times out after the sink's `timeout_ms` and holds the node's
  cursor. Create the stream before pointing the nodes at the subject. The
  console reads the subject with a plain subscription and never acknowledges
  a message.
- **Kafka.** The nodes never create the topic, and the console never creates
  it either; a missing topic is reported on the Activity page. The console
  reads every partition from the newest offset and commits nothing, so it
  costs the topic one more reader and no consumer group.
- **Redis.** A Redis sink with no subscriber fails its publish
  (`no_subscribers`) and the node retries it under `dispatch.retry`, by default
  for 24 hours with no attempt limit. While it retries, that node's lifecycle
  cursor does not move: later events wait for every lifecycle sink of the node
  (NATS and Kafka too), the audit trail is not pruned past it, and once
  `audit.outbox_max_backlog` (100 000) rows wait the node answers every change
  `503 audit_backlog`. An event whose retries run out is dropped for Redis
  only. Use a Redis sink only when something always subscribes, and watch
  `ankusa_audit_outbox_backlog` and `ankusa_lifecycle_dropped_total`. Prefer
  NATS JetStream or Kafka for the console: both keep the event whether or not
  anyone is subscribed, so never make the console the only subscriber of a
  Redis lifecycle channel.

The Activity page's Events tab shows each source's state, and for each node
where it publishes and whether a source here listens. A node that publishes to
a Redis channel no source listens on is a warning there.

## What it cannot know

- **Every tenant.** No endpoint lists a fleet's tenants or its suspensions.
  The Tenants page opens any tenant by id, and lists what the nodes can give:
  the tenants with a limit of their own, the busiest ones by the nodes'
  metrics, and the tenants suspended recently according to each node's newest
  10 000 audit rows. An older suspension is found by opening the tenant.
- **Quota and hold thresholds on a node without lifecycle sinks.** A node
  writes a tenant's quota warning, quota exceeded and full hold share to its
  audit trail only while it has lifecycle sinks, so without them the console
  cannot alert on them.
- **The sources of a node's config file through the sources API.** The API
  never lists them. The Sources page names them from each node's
  `/v1/config`, read-only.
- **A hook path without a route.** With route management on, a new source
  takes no hook until an enabled route admits its path. The Sources page
  offers the route after a create.
- **A release on an edge node without the dispatch role.** Such a node cannot
  release its own pen; the Quarantine page names it instead of offering
  Release there.

## The pages

A rail on the left reaches every page; `g` then a letter, or `Cmd/Ctrl+K` and a
name, does the same from the keyboard (`?` lists every key). Every list keeps
its filters, tab and open row in the address, so a link shows what you saw.
Light and dark themes follow the system, with a toggle.

### A node

Each node's readiness checks with the reason in words, its queue, dead-letter
and quarantine numbers, six series of the last 120 samples, its busiest
tenants, and its config as the node redacts it, as a tree with a filter.

![Node a's Queue tab: the queue and store numbers, three dead letters, two held hooks in the pen, six sparklines with their values, and an empty list of busy tenants.](images/console/node.png)

### Tenants

Open any tenant by id. Below: the tenants with a limit of their own, page by
page, each In sync or Drifted; the busiest tenants now; and, on request, the
tenants suspended recently.

![The Tenants page: a field to open a tenant by id, three tenants with custom limits each In sync, no tenant busy right now, and each node's count of suspended tenants.](images/console/tenants.png)

### A tenant

Where a tenant stands on every edge node: the limit in force and where it
comes from, the quota's count and window, the queue, held hooks against its
share, the suspension, and the fleet's totals. The Limit tab edits the rate,
quota and hold, reviewed key by key before it is written; Suspension suspends,
resumes and resets the quota; Routes, Sources and Activity show the tenant's.

![Tenant initech's overview: Over quota on node a with two hooks held there, within quota on node b, the same override on both, and the held hooks and quota used added up.](images/console/tenant.png)

### Routes

The fleet's routes in id order, each with where it lives or whether the nodes
agree. A route opens in a panel with its definition and the nodes that lack
it; New route and Edit write it to every node. The IP rules tab edits the
global rules, and Test a request shows what each node would do with a method,
a path and a client address.

![The Routes page with a route's panel open: its definition, each node's revision, and a Drifted route naming the node that lacks it.](images/console/routes.png)

### Sources

A tenant's sources made through the API, each with the path a hook for it is
posted to and whether the nodes agree, and the sources the nodes' config files
define. New source and Edit take the source's JSON spec; a value a node hides
(`[REDACTED]`) must be replaced before the write.

![The Sources page for tenant acme: two API-made sources, one In sync and one Drifted, and the config-file sources below.](images/console/sources.png)

### Dead letters

A tab per dispatch node with its count, and that node's dead letters newest
first, filtered by tenant, source, sink, error class and time. "Replay these"
carries the filters to a new replay.

![The Dead letters page: node a's tab with three dead letters, each with its tenant, source, sink number, error class and reason.](images/console/dead-letters.png)

### Replays

Every replay job of the fleet, with each node's state and what it moved,
delivered and dead-lettered again. A new replay runs on every node that can
run it under one job id; Pause, Resume and Cancel go to every node that has
the job.

![The Replays page: a dead-letter replay that ran on both nodes, done on each, with its counters.](images/console/replays.png)

### Quarantine

The hooks each edge node holds: those that failed verification, and those held
for a tenant past its quota or while suspended. Purge deletes the matching
hooks after a confirmation that repeats the filter; Release starts one
quarantine replay on every node that can release its pen.

![The Quarantine page's policy class on node a: two hooks held for tenant initech past its quota.](images/console/quarantine.png)

### Activity

Every change on every node, newest first and live; a console write that
reached several nodes is one row with a chip per node. Load older reads
further back from each node. The Events tab lists the lifecycle events as
they arrive and the state of each event source.

![The Activity page: the newest changes of both nodes, a replay started by the console on both shown as one row with two node chips.](images/console/activity.png)
