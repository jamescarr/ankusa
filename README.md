# Ankusa

<p align="center">
  <img src="./static/ankusa.png" alt="Ankusa" width="300">
</p>

[![Docker pulls](https://img.shields.io/docker/pulls/jamescarr/ankusa.svg)](https://hub.docker.com/r/jamescarr/ankusa)
[![CI](https://github.com/jamescarr/ankusa/actions/workflows/ci.yml/badge.svg)](https://github.com/jamescarr/ankusa/actions/workflows/ci.yml)
[![Hex version](https://img.shields.io/hexpm/v/ankusa.svg)](https://hex.pm/packages/ankusa)
[![License: Apache 2.0](https://img.shields.io/hexpm/l/ankusa.svg)](https://github.com/jamescarr/ankusa/blob/main/LICENSE)

_**Don't fight the traffic. Steer it.**_

Ankusa is webhook ingestion infrastructure. Deploy it as a container in front
of your workers, point Stripe, GitHub, Shopify, or your own services at it, and
every webhook becomes a message on the broker you already run: Kafka,
RabbitMQ, NATS JetStream, SQS, Google Pub/Sub, or Redis pub/sub. Prefer HTTP?
It POSTs signed deliveries to your service instead. Each hook is verified and
written to durable storage before the provider gets its `2xx`; publishing comes
after, with retries, a dead-letter queue, and replay.

Each source and tenant gets the combination it needs, set in YAML:

- **[Deliver](docs/delivery.md)** each source to one sink or several, every
  delivery retried on its own, with a retry policy per source and a dead-letter
  queue you can replay. A body too large for a queue message travels by claim
  check.
- **[Verify](docs/configuration.md#sources)** the way each provider signs:
  HMAC presets for Stripe, GitHub, Shopify, Slack, and Standard Webhooks, any
  other HMAC scheme described in config, Ed25519 or RSA signatures, bearer
  tokens, or mTLS client certificates. A failed check is rejected, quarantined
  for later release, or accepted with a flag.
- **[Throttle](docs/configuration.md#rate-limits)** per tenant, per client IP,
  per source, and per node, in hooks or bytes per second, with a tenant's quota
  shared across the whole fleet when you want it. Delivery is shared fairly
  between tenants too. A plan's period quota refuses or holds what comes past
  it ([two plans on two nodes](https://github.com/jamescarr/ankusa/tree/main/examples/tenant-quotas/)).
- **[Dedupe](docs/configuration.md#sources)** provider retries on the
  provider's own event id, on one node or across the fleet.
- **[Route](docs/multi-tenancy.md)** one catch URL per customer, pin a route to
  a provider's published IP ranges, add sources through the admin API
  without a redeploy, filter each sink on the event type, and name topics and
  URLs by it ([routing by content](docs/delivery.md#routing-by-content)).

One container is a complete receiver: the image ships a health check, serves
Prometheus `/metrics`, and keeps its working state in one data volume. A fleet
is more of the same container behind a load balancer, not a rewrite. Your
workers can be written in any language.

Whatever the combination, one promise holds: **a `2xx` means the hook is
stored somewhere that survives the failure you are worried about.** Which
"somewhere" is one config key, `wal.type`:

| `wal.type` | `201 accepted` means | An acked hook survives | Needs |
| --- | --- | --- | --- |
| `disk` (default) | fsynced in this node's local store | process crash and power loss on this host. A lost host loses the hooks acked since the last backup — all of them if backup is off. | local disk |
| `dual` | fsynced here **and** confirmed in the Kafka intake log | loss of this host, unless every in-sync replica of the log is lost with it | Kafka with `replication.factor ≥ 3`, `min.insync.replicas ≥ 2`; backup on |
| `none` | every sink confirmed, in the request | whatever the sink durably holds; the provider is the retry | a sink whose confirm means durable |

Under every mode, a node that cannot keep that promise answers `503` with
`Retry-After` instead of a `2xx`. Hooks are delivered at least once; consumers
dedupe on the idempotency key. [`docs/architecture.md`](docs/architecture.md)
walks the request path and the failure modes.

## Run it

```sh
export ANKUSA_ADMIN_TOKEN=$(openssl rand -hex 32)   # the admin API needs a credential off loopback
docker run -d --name ankusa \
  -p 4000:4000 -p 127.0.0.1:4002:4002 -e ANKUSA_ADMIN_IP=0.0.0.0 -e ANKUSA_ADMIN_TOKEN \
  -v ankusa-data:/var/lib/ankusa \
  jamescarr/ankusa:edge

# the image ships a healthcheck: wait for it rather than racing the listener
until [ "$(docker inspect --format '{{.State.Health.Status}}' ankusa)" = healthy ]; do sleep 1; done

curl -XPOST localhost:4000/webhooks/demo -H 'content-type: application/json' -d '{"id":"evt_1"}'
# => {"id":"01a0...","status":"accepted"}   (returned only after the store fsync)
```

4000 is ingest, 4002 is the operator API (`/health`, `/metrics`), and
`/var/lib/ankusa` holds the only state worth keeping. The image's default
config declares a `demo` source that accepts anything and logs it, so this
works before you have any provider credentials. Done? `docker rm -f ankusa`.

## Deliver to your worker

![Dispatch gives every selected sink its own delivery row and sends Sink.Message v1 (for HTTP, the raw signed body) to a Kafka topic, RabbitMQ exchange, JetStream subject, SQS queue, Pub/Sub topic, Redis channel or HTTP receiver, counting it delivered only when the destination confirms.](https://raw.githubusercontent.com/jamescarr/ankusa/main/docs/diagrams/sinks.png)

Give a source a `kafka`, `rabbitmq`, or `nats` sink and every hook becomes a
message on the broker your workers already consume from. Ankusa publishes; the
consumer owns its topic, queue, or stream. A broker outage is retried, and a
long one lands in a dead-letter queue you can replay with one call. The
quickstart produces to a Kafka topic on Redpanda, a Redpanda Connect bridge
carries the records into an SQS FIFO queue (floci stands in for AWS), and a
Python worker polls the queue:

```sh
git clone https://github.com/jamescarr/ankusa
cd ankusa/examples/quickstart
docker compose up --build -d --wait
curl -XPOST localhost:4000/webhooks/demo -H 'content-type: application/json' -d '{"id":"evt_1","type":"invoice.paid"}'
sleep 2 && docker compose logs worker
# received id=01a0... source=demo via=inline bytes=36 body={"id":"evt_1","type":"invoice.paid"}
```

The wiring is one sink in [`ankusa.yml`](https://github.com/jamescarr/ankusa/blob/main/examples/quickstart/ankusa.yml).
The topic, the bridge, and the queue belong to the consumer side, declared in
[`docker-compose.yml`](https://github.com/jamescarr/ankusa/blob/main/examples/quickstart/docker-compose.yml),
and Ankusa never touches them:

```yaml
sources:
  demo:
    verify: {type: none}
    on_verify_failure: accept_flag
    sinks:
      - type: kafka
        brokers: [redpanda:9092]
        topic: ankusa.events     # exists before the first hook: the sink never creates a topic
        inline_max_bytes: 8192   # a larger body travels by claim check
```

Each record is one JSON message, keyed by tenant and source so a source's hooks
share a partition and, through the bridge, a FIFO group: `id`, `source_id`,
`idempotency_key`, `sha256`, and the body inline as `body_base64` or as a
`claim` to redeem from the node's claim-check gateway. The worker is
[a small Python consumer](https://github.com/jamescarr/ankusa/blob/main/examples/quickstart/worker.py)
on [`boto3`](https://boto3.amazonaws.com/v1/documentation/api/latest/index.html),
built with [`uv`](https://docs.astral.sh/uv/), that uses the `ankusa` Python SDK
([`packages/sdk-python`](https://github.com/jamescarr/ankusa/tree/main/packages/sdk-python))
to decode each message, dedupe on its idempotency key, and fetch a large body;
replace it with your own service. RabbitMQ and NATS carry the same message, so
the decoding carries over. Prefer HTTP? A `type: http` sink POSTs each hook,
signed, to your endpoint instead:
[`examples/http-consumer`](https://github.com/jamescarr/ankusa/tree/main/examples/http-consumer/).
[`docs/quickstart.md`](docs/quickstart.md) stops the worker, stops the broker,
replays the dead letters, and points a real provider at it.

## How it works

A POST is accepted only after a durable write, and the accepted write is the
only thing `201` ever means. Each accepted POST is a new hook with a fresh
`id`, unless the source sets [`dedupe`](docs/configuration.md#sources) on a
provider event key; then a repeat within the TTL is `201 duplicate` with the
original `id` and nothing new is stored. Verification runs before the write,
and its failure policy is per source: reject, quarantine in a durable,
rate-limited pen, or accept flagged.

After the accept, ingest and delivery are fully decoupled. A commit writes the
hook and one delivery row per sink in one store batch. Dispatch is a scheduler
over the due rows; the compactor packs archived hooks into immutable segments
in an object store. Neither is an RPC caller of the other, so a slow sink, a
dead compactor, or a paused dispatch node never stops the edge from acking.
`wal.type: none` skips the hook store and the retry machinery entirely: one
request, one concurrent publish, and the provider's retry is the only retry.
(The store still opens for the quarantine pen, API-managed sources and
rate-limit overrides.)

![Provider posts to the edge; the batcher group-commits the hook to the local store and the provider gets 201 only after the fsync. Dispatch delivers due rows to sinks, dead-lettering give-ups, and writes bodies too large for a queue message to the blob store as claim packs; the compactor archives hooks to the same blob store as segments.](https://raw.githubusercontent.com/jamescarr/ankusa/main/docs/diagrams/overview.png)

## Operating it

The control plane is the admin API on `admin.port` (4002 in the image), and it
is authenticated: bearer tokens with scopes, OIDC/JWT, or mTLS. It serves
`/health`, `/metrics`, the redacted effective config, source management, the
dead-letter queue, replay jobs, quarantine release/purge, and a durable audit
trail of every change and replay. When `source_store` keeps sources in the
store or Redis, their secrets are encrypted at rest with `secrets.kek`;
`check-config` and `print-config` validate and show the effective config
without starting the node.

Backups are off by default and worth turning on. With `backup.enabled`, a
checkpoint of the store and its `intake_offset` goes to an object store every
`backup.interval_ms`, with a manifest that `backup.signing_key` signs; a node
starting on an empty `data_dir` restores the latest checkpoint before opening
the store, checks it, and refuses to start on a corrupt or unreadable backup
rather than starting empty. A clean stop writes a final checkpoint.

Tenants are a first-class scope: the tenant id is in the store key, rate
limits and dispatch fairness are per tenant, routes and source definitions can
be shared through Redis, and a tenant can be erased. [`docs/multi-tenancy.md`](docs/multi-tenancy.md)
has the URL schemes and the isolation rules.

The console (`jamescarr/ankusa-console`) is a web UI in front of a fleet: every
node's health, queue and rates on one screen, and tenants' limits and
suspensions, routes, sources, dead letters, replays and the quarantine pen,
read and changed on every node at once under the operator's own token. It
reaches the nodes only through their APIs and lifecycle events, and holds no
database. [`docs/console.md`](https://github.com/jamescarr/ankusa/blob/main/docs/console.md) runs it.

Observability is `/metrics` (Prometheus). Gauges cover the store, queue depth,
oldest due age, quarantine bytes, disk free, and open dispatch breakers —
enough to alert on a backlog before a provider sees a `503`. There is no
OpenTelemetry tracing or structured-JSON logging yet.

## Run a fleet

When one box is not enough, run N independent all-role nodes behind a load
balancer. Each node has its own data volume, its own store, and its own
admin/replay API; they share nothing but the provider's traffic, and optionally
Redis for routes, sources, and fleet-scoped rate limits and dedupe. `edge`,
`dispatch`, and `storage` must stay in one node because they share the one
local store — a node is the unit of scale. The one thing you may split out is
the claim-check gateway, its own library (`ankusa_gateway`) and image
(`jamescarr/ankusa-gateway`), which never opens the store.

Give each node its own `intake.node_id` (or archive prefix `storage.key_prefix`, or
its own bucket): segment keys are
`archive/v1/dt=<day>/<node>/seg-<first_seq>-<last_seq>.seg` and remote blob stores
ignore the instance, so two nodes with one name overwrite each other's
segments. Claim keys are never prefixed, so one claim-check gateway can serve
the whole fleet.

Under `wal.type: dual`, the intake log also survives a lost host: restore that
node's backup under its stable `intake.node_id` and run `recover` to replay
whatever the backup does not hold.

![A load balancer lands each hook on one of N all-role nodes; each node fsyncs to its own store and volume, publishes to the shared broker after the commit, archives under its own prefix in one bucket, optionally shares routes, sources and fleet limits through Redis, and workers redeem claims at one gateway.](https://raw.githubusercontent.com/jamescarr/ankusa/main/docs/diagrams/fleet.png)

Your workers can be written in anything. A TypeScript, Python, Ruby, or Go
consumer reads from the queue and fetches large payloads over the claim-check
gateway without ever holding storage credentials. Roles, the container, and
fleet operations: [`docs/deployment.md`](docs/deployment.md).

## Examples

Each example is runnable, ends with a worker you could replace, and picks a
different transport.

| Example | Delivers via | Worker | Shows |
| --- | --- | --- | --- |
| [quickstart](https://github.com/jamescarr/ankusa/tree/main/examples/quickstart/) | Kafka → SQS FIFO | Python | a consumer-owned FIFO queue fed from the topic, large payloads via the claim-check gateway, dead letters, replay |
| [http-consumer](https://github.com/jamescarr/ankusa/tree/main/examples/http-consumer/) | HTTP | Python | signed HTTP deliveries to your own service, retries, dead letters, replay |
| [rabbitmq-consumer](https://github.com/jamescarr/ankusa/tree/main/examples/rabbitmq-consumer/) | RabbitMQ | TypeScript | consumer-owned queues, large payloads via the claim-check gateway |
| [kafka-sqs-consumer](https://github.com/jamescarr/ankusa/tree/main/examples/kafka-sqs-consumer/) | Kafka → SQS FIFO | TypeScript | SQS FIFO handoff, failure drills |
| [event-routing](https://github.com/jamescarr/ankusa/tree/main/examples/event-routing/) | Kafka topic by event type, filtered HTTP | TypeScript | an event type read once, a per-sink filter, a templated topic, a hook no sink selects answered `filtered: true` |
| [nats-consumer](https://github.com/jamescarr/ankusa/tree/main/examples/nats-consumer/) | NATS JetStream | Rust | a consumer-owned stream, claim-check redemption with the published Rust crate |
| [oban-consumer](https://github.com/jamescarr/ankusa/tree/main/examples/oban-consumer/) | HTTP → Oban on Kubernetes | Elixir | a fleet of independent nodes, each with its own on-disk store, load-tested with pods killed mid-run |
| [fleet-e2e](https://github.com/jamescarr/ankusa/tree/main/examples/fleet-e2e/) | RabbitMQ, two nodes behind nginx | TypeScript | shared routes, sources, bucket prefixes, and a node killed mid-run; run nightly in CI |
| [tenant-quotas](https://github.com/jamescarr/ankusa/tree/main/examples/tenant-quotas/) | HTTP, two nodes sharing one Redis | TypeScript | two plans past their period quota (refused, held and released), a tenant's usage, a suspension, a quota reset, the lifecycle events a control plane reads, a tenant's share of the dead-letter queue and the overflow sink |
| [jetstream-k8s](https://github.com/jamescarr/ankusa/tree/main/examples/jetstream-k8s/) | NATS JetStream on kind | TypeScript | an autoscaling direct-mode fleet and a durable fleet, with a browser control panel |

How to pick one, and what each proves:
[`examples/README.md`](https://github.com/jamescarr/ankusa/blob/main/examples/README.md).

## Documentation

Read them as a site: <https://jamescarr.github.io/ankusa/>.

- [Quickstart](docs/quickstart.md)
- [Architecture and guarantees](docs/architecture.md)
- [Configuration](docs/configuration.md)
- [Deployment and scaling](docs/deployment.md)
- [Delivery, retries, and dead letters](docs/delivery.md)
- [Storage and backup](docs/storage.md)
- [Multi-tenancy](docs/multi-tenancy.md)
- [The console](https://github.com/jamescarr/ankusa/blob/main/docs/console.md)
- [Claim check](docs/claim-check.md)
- [Integrations: Oban, Celery, queues](docs/integrations.md)

Everything else, including the contributing docs:
[`docs/README.md`](docs/README.md). Past what the YAML covers, Ankusa is also
an Elixir library: embed it in your own app and implement custom verifiers,
sinks, and route resolvers as behaviours ([`docs/elixir.md`](docs/elixir.md) ·
[HexDocs](https://hexdocs.pm/ankusa)).

## The name

अंकुश (aṅkuśa) is Sanskrit for "hook" or "goad": the curved tool a mahout uses
to steer an elephant. Its root, aṅka, means "to bend" or "curve".

Webhook traffic behaves like the elephant. It is large, it arrives on its own
schedule, and it will not wait for you. So the framework takes the same shape:
absorb the traffic durably and fast through the store and batcher, then steer
where it goes next through routing and dispatch.

## License

Apache 2.0. See [LICENSE](https://github.com/jamescarr/ankusa/blob/main/LICENSE).
