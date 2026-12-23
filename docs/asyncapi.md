# AsyncAPI and lifecycle events

A running Ankusa publishes delivered hooks to Kafka, RabbitMQ, NATS, Redis,
SQS, or Google Cloud Pub/Sub. It describes where, in
[AsyncAPI 3.0](https://www.asyncapi.com/docs/reference/specification/v3.0.0),
so a consumer can ask the instance instead of reading its YAML. It can also
announce when a webhook endpoint or route is created, updated, or deleted, on a
channel the same document describes.

## The document

With `admin.enabled: true`:

```sh
curl -s localhost:4002/asyncapi.json
# content-type: application/asyncapi+json
```

It is built from the configuration as it is *now*: a source created through the
admin API a second ago is in it. It carries no credentials: no URL userinfo, no
SASL password, no header value.

| AsyncAPI part | One per | Example |
| --- | --- | --- |
| server | distinct broker (`protocol`, `host`, `pathname`) | `kafka` at `redpanda:9092` |
| channel | distinct address on a server | topic `ankusa.hooks` |
| message | source publishing to the channel | `stripe`, with its tenant and Kafka record key |
| operation | channel | `send`: Ankusa is the publisher |

Every message's payload is [`SinkMessageV1`](delivery.md): the `Ankusa.Sink.Message`
envelope (`id`, `source_id`, `tenant_id`, `received_at`, `content_type`, `size`,
`sha256`, `dedupe_key`, `event_type`, `replay_id`, `idempotency_key`, `verification`, `headers`,
`instance`, `region`, and `body_base64` or `claim`), narrowed to the source. The
provider's own body is opaque bytes inside it; the document does not describe it.
`event_type` is the provider's event name as the source's
[`event_type`](configuration.md#sources) reads it, or `null`; it is not required.
`dead_letter` is not required either: only a dead letter carries it, the hook
published because its delivery died, with the `sink`, `error_class`, `reason`,
`attempts` and `dead_lettered_at` it died with
([`delivery.md`](delivery.md#dead-letters-on-the-wire)). The DLQ's overflow
sink (`queue.dlq.overflow_sink`, [`delivery.md`](delivery.md#the-overflow-sink)),
when it describes a channel, has one of its own: its message is named
`ankusa:dead-letters`, and its payload is `SinkMessageV1` with `dead_letter`
required (a dead letter's `source_id` and `tenant_id` are its hook's, so
neither is narrowed).
`instance` is the name of the instance that publishes and `region` the one its
config sets (`node.region`; `null` when it sets none). An instance that sets a
region also says so once for the whole document, in its top-level `x-ankusa-region`
extension:

```sh
curl -s localhost:4002/asyncapi.json | jq '."x-ankusa-region"'   # "eu-west-1"
```

What a consumer learns per transport:

| Sink | Address | Bindings and headers |
| --- | --- | --- |
| `kafka` | the `topic` | record key (`<tenant>/<source_id>` unless `key:` is set), five always-present headers (`ankusa_id`, `ankusa_source_id`, `ankusa_message_version`, `ankusa_idempotency_key`, `content_type`), `ankusa_tenant_id` (`""` without a tenant), plus optional `ankusa_dedupe_key`, `ankusa_replay_id`, `ankusa_ordering_key` and `ankusa_event_type` |
| `rabbitmq` | the routing key (`ankusa.<source_id>` unless `routing_key:` is set) | exchange name, type, vhost; the document advertises no headers, though the wire carries AMQP `message_id` and an `ankusa_idempotency_key` header (plus optional `ankusa_dedupe_key`, `ankusa_replay_id`, `ankusa_ordering_key` and `ankusa_event_type`), which it does not describe |
| `nats` | the `subject` | the same headers as Kafka, plus `Nats-Msg-Id` |
| `redis` | the `channel` | none: pub/sub has no headers |
| `sqs` | the queue name (`hooks.fifo`) | the `sqs` channel binding (`queue.name`, `queue.fifoQueue`); the Kafka header set as SQS message attributes, except that `ankusa_tenant_id` is absent when the hook has no tenant (SQS refuses an empty value) |
| `google_pubsub` | `projects/<project>/topics/<topic>` | the `googlepubsub` channel binding, plus the `orderingKey` message binding when a static `ordering_key` is set; the Kafka header set as Pub/Sub message attributes, `ankusa_tenant_id` absent without a tenant |

Kafka, NATS, SQS and Pub/Sub messages reference one header schema,
`SinkMessageHeadersV1`. It requires the names every one of them sends
(`ankusa_id`, `ankusa_source_id`, `ankusa_message_version`,
`ankusa_idempotency_key`, `content_type`) and lists `ankusa_tenant_id` as
optional, because the transports differ on it; a consumer that needs the tenant
reads `tenant_id` from the body. The `http` sink is not in the document: its
`x-ankusa-*` request headers (`x-ankusa-id`, `x-ankusa-source`,
`x-ankusa-idempotency-key`, `x-ankusa-verification`, `x-ankusa-received-at`,
`x-ankusa-body-sha256`, and the optional tenant, dedupe, replay, ordering,
dead-letter and trace headers) are described in [`integrations.md`](integrations.md#http-handoff-any-language).

Kafka is one topic with the source in the record key, not a topic per source, so
two Kafka sources on one topic are one channel with two messages. When a
function (an embedding-only option) or a `{{ var }}` template
([`delivery.md`](delivery.md#templated-addresses), e.g. `events.{{ event_type }}`)
computes the address per hook, there is
nothing to advertise: the channel has no address and says so. `log` and `http`
sinks are not channels and are left out (an `http` sink's description says it
carries the provider's raw body, not the envelope this document describes).

A sink with a [`filter`](configuration.md#sink-filters) receives only the hooks
its filter selects, so its channel's description says so: `Filter: event_type in
[invoice.paid, invoice.failed]` (a channel several sources share names the source
each filter belongs to). The messages themselves are described as for any hook.

Validate it with the AsyncAPI CLI:

```sh
curl -s localhost:4002/asyncapi.json -o asyncapi.json
docker run --rm -v "$PWD/asyncapi.json:/app/asyncapi.json" asyncapi/cli validate /app/asyncapi.json
```

AsyncAPI Studio and the AsyncAPI generators read the file as is: JSON is YAML 1.2.

## Lifecycle events

Off by default. Give the instance sinks to deliver them to:

```yaml
lifecycle:
  sinks:
    - {type: kafka, brokers: ["redpanda:9092"], topic: ankusa.lifecycle}
```

(`config.lifecycle.sinks` in Elixir: the same `[{module, opts}]` a source takes.)
Every change made through the admin API's source endpoints, the
route-management API, or `Ankusa.SourceStore.put/5`, `delete/3` and
`Ankusa.Routes`, every tenant erase and suspension write, and every threshold a
tenant's quota or hold share crosses becomes one event:

| `type` | When | `subject` |
| --- | --- | --- |
| `io.ankusa.source.created` / `updated` / `deleted` | a webhook endpoint (source) changes | `<tenant>.<name>` |
| `io.ankusa.route.created` / `updated` / `deleted` | a route changes (`PUT` on a new id is `created`) | the route id |
| `io.ankusa.tenant.deleted` | a tenant was erased ([`multi-tenancy.md`](multi-tenancy.md#erasing-a-tenant)), after the `deleted` event of each of its sources and routes; `data` is `{"tenant": <id>}`, no entity | the tenant id |
| `io.ankusa.tenant.suspended` / `resumed` | a tenant's suspension was set or changed, or lifted ([`multi-tenancy.md`](multi-tenancy.md#suspending-a-tenant)); `data` is `tenant`, `mode`, `reason` and `since` for `suspended`, `{"tenant": <id>}` for `resumed`; the event's `revision` is the write's | the tenant id |
| `io.ankusa.tenant.quota_warning` | the hook that first brought a capped dimension of the tenant's quota to its `warn_percent` (default 80) in a count | the tenant id |
| `io.ankusa.tenant.quota_exceeded` | the first hook past the tenant's quota in a count | the tenant id |
| `io.ankusa.tenant.hold_full` | the first hook the tenant's hold share refused since it last had room | the tenant id |
| `io.ankusa.instance.restored` | the store was restored from a backup, before any new change | the instance name |

![A source, route or tenant change commits with an audit row flagged for publication; the lifecycle publisher reads those rows in order, wraps each as a CloudEvents 1.0 event inside Sink.Message v1 and delivers it at least once to every lifecycle sink; replay re-emits a window and the AsyncAPI document describes the channel.](diagrams/lifecycle-events.png)

The body is a [CloudEvents 1.0](https://cloudevents.io) structured-mode event:
`specversion`, `id`, `source` (`urn:ankusa:instance:<instance>`), `type`,
`subject`, `time` (when the change committed), `datacontenttype`, and `data`:
the entity exactly as the admin API returns it, secrets redacted
(`"secret": "[REDACTED]"`), as the change left it. For a deletion, `data` is
the whole entity as it was the moment before (a source's last view, the
route's definition). These attributes say which change an event is:

| attribute | |
| --- | --- |
| `id` | derived from the change, never minted: the same event has the same `id` however often it is sent. A restored store re-issues `sequence` numbers the lost node already published, under different `id`s |
| `revision` | the subject's change counter, `1` at creation; absent for a store that keeps none (the Redis source store) |
| `actor` | the principal id that made the change (`system` for code) |
| `instance` | the instance name |
| `sequence` | the instance's audit sequence number, a decimal string: events of one instance are totally ordered by it |
| `replayid` | only on an event a replay job re-sent |

The two quota events carry the count as the node saw it: `tenant`, `period`,
`window_start` and `resets_at` (UTC, to the second; `null` for a `manual`
quota), `counted_since` (when this count began, to the millisecond: the
window's first charge, or the first after a reset), `hooks` and `bytes` (each
`{"limit", "used"}`, or `null` when the quota does not cap it), `warn_percent`
and `on_exceed`. `hold_full` carries `tenant`, `held` (`{"hooks", "bytes"}`),
`max_hooks` and `max_bytes`. What a receiver of the five tenant events can
rely on ([ADR 0007](https://github.com/jamescarr/ankusa/blob/main/docs/adr/0007-tenant-quotas-and-policy-quarantine.md)
§9):

- **How often.** A node announces each quota crossing exactly once per count:
  the event's audit row and the stored count that records the crossing as
  announced are one synced batch, so a node killed in between announces it
  when the next hook crosses again, and never twice. Dedupe `quota_warning`
  and `quota_exceeded` on `subject`, `type` and `data.counted_since`, not on
  `data.window_start`: after a quota reset the same window has a new count, a
  new `counted_since`, and a new announcement. `hold_full` is a level, not a
  count: it is announced each time the tenant's share on a node goes from
  having room to refusing, and again after a restart of a node whose share is
  still full. Nothing is announced while lifecycle events are off, and turning
  them on later does not announce a crossing the count already passed.
- **In what order.** `suspended` and `resumed` carry the write's `revision`,
  which rises with every suspension write of the tenant: keep the highest per
  `subject` and ignore a lower one. The threshold events carry no `revision`;
  they are facts about a count, not states.
- A tenant's events are its own: a replay filtered by `tenant` re-emits them,
  and its erase deletes their entities.

`io.ankusa.instance.restored` carries `incarnation` (the fresh id later event
ids are keyed with) and `restored_sequence` (the last `sequence` the restored
trail held) in `data`. `sequence` and per-subject `revision` restart after it:
a consumer that ignores updates whose `revision` is not above the highest it
has seen must reset that state for the instance when it receives this event.

The event travels as the `body_base64` of an ordinary `SinkMessageV1` (so the
`content_type` is `application/cloudevents+json`, and the document names the
decoded shape, `LifecycleEventV1`, under the message's `x-ankusa-body`):

```sh
rpk topic consume ankusa.lifecycle -n 1 -f '%v\n' | jq -r .body_base64 | base64 -d | jq .type
# "io.ankusa.source.created"
```

Lifecycle events are durable and ordered. They are not hooks and do not go
through dispatch; each one is the change's audit row
([`Ankusa.Audit`](architecture.md)), flagged for publication and committed in
the same synced batch as the change, with the redacted entity beside it. A
supervised publisher, on every node that has the store, reads those rows in
commit order, keeps the last one that every lifecycle sink has dealt with in the
store (`m:lifecycle_cursor`, synced on every advance), and hands each row to
every lifecycle sink independently:

- A `kill -9` right after the change returns loses neither: the event is
  delivered after the restart. Delivery is **at least once**: a node killed
  after a sink confirmed an event and before the cursor moved sends it again,
  and so does a replay. Every send of one event carries the same `id`, so
  dedupe on it.
- Events arrive in the order the changes committed, and each carries the
  subject's `revision`: three rapid updates of one source arrive as revisions
  *n*, *n*+1, *n*+2. A consumer that keeps the highest `revision` it has seen
  per `subject` and ignores a lower one is never moved backwards by a late
  duplicate.
- A failed delivery is retried with the `dispatch.retry` policy, exponential by
  default. The cursor moves only once every sink confirmed the event or gave up
  on it, so one failing sink holds back the events behind it, for every sink,
  until it confirms or its retries run out. Then the event is dropped *for that
  sink*, logged, and counted as `ankusa_lifecycle_dropped_total` (label
  `reason`: `gave_up`, or `unreadable` for an audit row or entity that could not
  be read). `ankusa_lifecycle_delivered_total` counts the rest. The caller
  always gets the success of its change.
- `POST /v1/replays` with `{"kind": "lifecycle", "since": <ms>, "until": <ms>,
  "tenant": "<tenant>"}` (every key optional; route events belong to tenant
  `default`) re-emits the events the trail held when the job started, over the
  window of the changes' own time. It is how a sink that was down longer than
  the retries wait, or lost events, catches up. A replayed event keeps its `id`
  and adds `replayid`. The job runs on a node with the `dispatch` role and a
  lifecycle sink, at `rate` events per second, and tries a sink three times
  before it counts the delivery as `dead`.
- Turning lifecycle events on starts at the end of the trail: what changed
  while they were off is not announced. The trail, and the entity of each
  event, are kept for `audit.retention_days`; a sink that is offline for longer
  than that loses the older events.
- A source in the Redis store, a route, and a tenant's suspension under
  `rate_limits.overrides: fleet` are a dual write (the change lives outside
  the node's store). A node killed halfway leaves a pending audit row, and the
  next boot settles it from the subject's present state, not by guess: if the
  state is the one the change was heading to, it is announced; if it is the
  one it started from, it is not; if it is neither (someone changed it
  meanwhile) a state-refresh event carrying what is there now is announced:
  `updated` (or `deleted`) for a source or route, `suspended` (or `resumed`)
  for a suspension, never `io.ankusa.tenant.deleted`, which only an erase
  sends. A suspension is read from the node's copy of the fleet store once the
  node has loaded it (a minute at most after boot, else the row stays
  `interrupted` with no event); a `suspended` event settled this way carries
  the `revision` of the write that set the suspension, and a `resumed` one the
  version of the store the node had read up to, which is at least the lift's.
- The edge never resolves `ankusa:lifecycle`: `POST /webhooks/ankusa:lifecycle`
  is a `404`, and a configured source of that id is a boot error.
- The event is not listed by `GET /v1/tenants/{tenant}/sources`, never passes
  through ingest (so the tenant rate limiter and the quarantine never see it and
  `ankusa_ingest_*` does not count it), and is not archived. Source events carry
  the source's tenant; route events carry the route's tenant (`tenant_id`, which
  is `default` for a route that belongs to none), and a claim-checked body needs
  a real tenant. An event over a sink's
  `inline_max_bytes` goes through the claim check inside the sink, like a hook.

Only the node that served the change emits, so a route written on one node of a
Redis-backed fleet is announced once, from that node's trail.

## Describing your own sink

A messaging sink advertises its channel by implementing the optional
`c:Ankusa.Sink.describe/2` callback, returning an `Ankusa.Sink.Description`:

```elixir
@impl true
def describe(%{source_id: source_id, tenant_id: _tenant}, opts) do
  %Ankusa.Sink.Description{
    protocol: "mqtt",
    host: "broker.internal:1883",
    address: "hooks/#{source_id}",
    ankusa_headers: false
  }
end
```

`tenant_id` is `nil` when the tenant varies per hook (a resolver that reads it
from the URL). A description must not carry credentials.

## The library: `async_api_spex`

The document is built with [`async_api_spex`](https://hexdocs.pm/async_api_spex),
a small, dependency-free library in this repo for any Elixir app: AsyncAPI 3.0
structs, `use AsyncApiSpex.Schema` and `use AsyncApiSpex.Message` to declare
payloads once and reference them by name (`Schema` can also derive a schema from
an existing struct), `use AsyncApiSpex.Channel` and `use AsyncApiSpex.Spec` to
declare a publishing module's topic and broker and assemble the document from
those modules, a validator, a Plug
(`AsyncApiSpex.Plug.RenderSpec`) that serves a document as
`application/asyncapi+json`, another (`AsyncApiSpex.Plug.Viewer`) that renders
it as a browsable HTML page, and `mix async_api_spex.gen` to write one to a file.
Its README shows an app declaring its channels.

`Ankusa.AsyncApi.document/1` returns the `%AsyncApiSpex.Document{}` for an
instance; an embedder can serve it from their own router with
`AsyncApiSpex.Plug.RenderSpec.send_spec/2`, or extend it before encoding.
