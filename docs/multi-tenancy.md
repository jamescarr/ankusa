# Multi-tenancy and catch-URL routing

This is the seam that makes the framework fit three different products with
no code change: a single-tenant standalone gateway, a multi-tenant SaaS
where every customer gets their own catch URL, and a product minting opaque
per-integration URLs, in whatever shape it wants, at runtime.

## The problem this solves

A webhook framework's URL scheme is not one thing. `POST /webhooks/:source_id`
is fine for a single operator with a handful of known providers. It's wrong
for a SaaS handing each of thousands of customers their own endpoint, and
wrong again for a product minting unguessable tokens on demand. Hardcoding
any one scheme into the router would force every other use case to fork the
router.

![A per-customer catch URL is resolved into a route with a tenant, bound to its source, charged to that tenant's quota and stored under it; dispatch delivers with the tenant in context to that tenant's own destination, and erasing a tenant deletes its rows and claims behind a tombstone.](diagrams/multi-tenancy.png)

## `Ankusa.Route` and `Ankusa.RouteResolver`

`Ankusa.Route` is the resolved identity of a request:

```elixir
%Ankusa.Route{source_id: "stripe", tenant_id: "acme", params: %{}}
```

`Ankusa.RouteResolver` is the behaviour that produces one from a raw
`Plug.Conn`:

```elixir
@callback resolve(instance :: atom(), conn :: Plug.Conn.t(), opts :: keyword()) ::
            {:ok, Ankusa.Route.t()} | :error
```

The router (`Ankusa.Edge.Router`) is a catch-all `POST`. In order it: runs the
route guard (when routes are enabled), calls the configured resolver, checks
`Content-Length` against `max_body_bytes` (`413`), looks the source up before
reading any body (`404`), checks header bytes (`400 invalid_header`), reads
the body within the bound, then hands the result to `Ankusa.Edge.Ingest`. A
resolver does **URL-scheme work only**: it never reads the body, verifies a
signature, or touches storage. It answers "which endpoint is this?" and
nothing else; policy (verify/sinks) still comes from `Ankusa.SourceStore`
keyed by the returned `source_id`.

## Shipped resolvers

**`Ankusa.RouteResolver.Path`** (default) resolves `POST /webhooks/:source_id`.
`tenant_id` is left `nil`, so `Ankusa.Edge.Ingest` falls back to the resolved
source's own `tenant_id` (default `"default"`). This is the single-tenant
case: one operator, a handful of sources, tenancy doesn't vary by URL.

```elixir
config :ankusa, route_resolver: {Ankusa.RouteResolver.Path, prefix: ["webhooks"]}  # prefix is the default
```

**`Ankusa.RouteResolver.TenantPath`** resolves `POST /webhooks/:tenant_id/:source_id`.
The tenant is carried in the URL and names the tenant a *shared* source (one
whose `tenant_id` is `"default"`) stores the hook under: one instance serves
many tenants over one path scheme. A source that belongs to a tenant answers
only that tenant's URL; see [binding](#tenant-scoping-what-tenant_id-actually-does).

```elixir
config :ankusa,
  route_resolver: {Ankusa.RouteResolver.TenantPath, prefix: ["webhooks"]},
  rate_limits: %{default: %{rate: 50, burst: 100}}
```

The URL names the tenant, so a sender can invent as many tenants as it likes.
`TenantPath` therefore refuses to boot without a finite `rate_limits.default`:
every tenant the config does not list gets that limit rather than none. Give a
tenant that needs more its own entry, and add `max_queue` (and
`max_queue_bytes`) so that one tenant cannot fill the batchers for the others
(`429 tenant_overload`, not `503`); see
[`configuration.md#rate-limits`](configuration.md#rate-limits).

```
POST /webhooks/acme/stripe    →  %Route{tenant_id: "acme", source_id: "stripe"}
POST /webhooks/globex/stripe  →  %Route{tenant_id: "globex", source_id: "stripe"}
```

## Writing your own scheme

This is the extension point for a real product's catch-URL story. An
opaque-token scheme (`POST /webhooks/catch/:app_id/:token`), a
host-routed scheme (`https://<tenant>.hooks.example.com/:source`), or
anything else. Implement the one callback:

```elixir
defmodule MyApp.RouteResolver.OpaqueToken do
  @behaviour Ankusa.RouteResolver
  alias Ankusa.Route

  @impl true
  def resolve(_instance, conn, _opts) do
    case conn.path_info do
      ["webhooks", "catch", app_id, token] ->
        # look up `token` in your own endpoint table/cache here.
        # This is exactly where a control-plane-backed SourceStore.Ecto
        # would live too
        {:ok, %Route{source_id: token, params: %{app_id: app_id}}}

      _ ->
        :error
    end
  end
end
```

An unresolvable URL shape returns `:error`, which the router turns into a
`404`, the same response an unknown `source_id` gets, so a probe can't tell
"malformed URL" from "URL shape is fine but nothing's registered there."

## Tenant scoping: what `tenant_id` actually does

![Every bound one tenant meets from ingest to delivery: its body cap, its quota in hooks and bytes per second (per node or fleet-wide in Redis), its share of the batchers, its dedupe entries and its dispatch window, each with the status code or behaviour past it, so no tenant can spend another's capacity.](diagrams/tenant-bounds.png)

`tenant_id` on a `%Ankusa.Source{}` (default `"default"`) is the
**storage/retention scope**. It also travels with every delivery. Concretely:

- **Storage**: `tenant_id` is a field of `Ankusa.Envelope`, so it is inside
  every stored hook and every segment's bytes. The store's segment catalogue is
  keyed by `seq` and event-id range, not by tenant, so it cannot answer "which
  segments hold tenant X" — a per-tenant retention rule has to read the
  segments. Claim packs are the exception: their keys are tenant-prefixed
  (`claims/tenant=acme/...`), so a tenant's claims are deletable by prefix.
- **Delivery**: `tenant_id` is in every `Ankusa.Sink`'s `ctx` map
  (`ctx.tenant_id`), so a sink can route, tag, or partition by it. For
  example, `Ankusa.Sink.RabbitMQ`'s default routing key doesn't include it, but a
  custom `:routing_key` function easily can (`"ankusa.#{env.tenant_id}.#{env.source_id}"`).
  An HTTP sink can route by it too: `Sink.Http`'s `url`, `headers` and `secret`
  take a function of the envelope, so one shared source delivers each tenant's
  hooks to that tenant's receiver (see
  [`delivery.md`](delivery.md#sinkhttp-per-tenant-destinations)).
- **Filtering**: `tenant` is a field of a sink's [`filter`](configuration.md#sink-filters)
  (`filter: {tenant: acme}`, or `{tenant: {not_in: [globex]}}`), read from the
  hook's tenant (`default` without one). On a shared source behind
  `routing: tenant_path` it lets one sink take some tenants' hooks and another
  sink the rest; a hook no sink selects is answered `201 filtered` and not stored.
- **Dead letters**: the node's dead-letter queue is shared, and each tenant has
  a share of it, `queue.dlq.max_rows_per_tenant` and `max_bytes_per_tenant`
  (30 % of the node's `max_rows` and `max_bytes` by default; ADR 0009). A tenant
  whose destination is dead fills its own share: the reaper evicts that
  tenant's oldest dead rows whose hooks are archived, and while it is still
  over its share only that tenant's new hooks are refused, `503
  dlq_tenant_full` with `Retry-After: 60`. Every other tenant keeps getting
  `201`; `503 dlq_full`, which answers everyone, means the node's own ceilings
  ([delivery](delivery.md#retention-and-the-dlq-ceilings)).
  [`examples/tenant-quotas/`](https://github.com/jamescarr/ankusa/tree/main/examples/tenant-quotas/)
  shows a tenant's dead letters cut to a share of two, the rest published to
  the [overflow sink](delivery.md#the-overflow-sink) first.

Resolution order for a given request: `route.tenant_id` (if the resolver set
one) wins; otherwise `source.tenant_id` (if the source's config set one);
otherwise `"default"`.

**A tenant's source answers only its tenant.** A source whose `tenant_id` is
anything but `"default"` is bound to that tenant: a route naming another
tenant (`POST /webhooks/globex/acme-stripe` for a source owned by `acme`) is
the same `404` as a source that does not exist, so one tenant cannot write
into another's storage scope and the URL reveals nothing about which sources
other tenants have. A `"default"` source is shared — the one `stripe` source
behind `/webhooks/:tenant/stripe` for every customer — and stores each hook
under the URL's tenant. (`"default"` is what a source gets when none is set,
which is why it means "shared" rather than "owned by a tenant called
default".)

A shared source trusts the URL's tenant: anyone who can post to
`/webhooks/<victim>/stripe` files hooks under `<victim>`'s storage scope and
spends its rate limit. Give a shared source a real verifier (the provider's
signature), so only the provider's hooks get in, or give each tenant a source
of its own, which the binding above then protects. A source created through
the admin API under the tenant `default` is shared the same way.

When the tenant comes from the request (any resolver but `RouteResolver.Path`),
a shared source with no verifier (`verify: {type: none}`, or
`Ankusa.Verifier.None`) has to say that it means it: `trust_url_tenant: true`,
the same key in YAML, an admin API spec and the Elixir source options.
Without it:

- a source in the config refuses to boot, and the image's `check-config`
  exits 78, naming the source — on every node that reads that config,
  whatever its roles;
- an admin API write (`POST`/`PUT` under `/v1/tenants/default/sources`) is
  `400 invalid_source` with the same message;
- a source the store already held from before the rule (an API-managed one
  written by an older node) keeps serving as it did, and the node logs a
  warning naming it at boot. Saving it again needs the flag, or a verifier.

A source that sets the flag behaves exactly as an unflagged one did before:
the request's tenant is taken as given.

The rule does not cover a shared source that has a verifier but
`on_verify_failure: accept_flag`: a request that fails verification is still
committed, flagged, under whatever tenant the URL names. It spends the
source's quarantine bucket rather than that tenant's rate limit, but it lands
in the tenant's storage scope. Every delivery says so: the message's
`verification.flagged` is `true` and `Sink.Http` sends
`x-ankusa-verification-flagged: true` (see
[`delivery.md`](delivery.md#idempotent-receivers)), so a consumer can refuse
or set aside a hook that was not verified, and the tenant it names with it.
Under tenant routing, give a shared source `reject` or `quarantine` instead if
nothing downstream checks the flag.

## Quotas

A tenant's limit is a rate (hooks and bytes per second, with a burst). A
product that sells plans also needs a cap over a period, "100 000 hooks a
month", and a rate cannot say that. A limit may therefore carry a `quota`:
hooks and/or body bytes per UTC day, per UTC month, or `manual` (until it is
reset), on top of its rate, never instead of it
([ADR 0007](https://github.com/jamescarr/ankusa/blob/main/docs/adr/0007-tenant-quotas-and-policy-quarantine.md)). Give
`rate_limits.default` the quota every tenant starts on and a tenant in
`rate_limits.tenants` a plan of its own:

```yaml
rate_limits:
  default: {rate: 50, burst: 100, quota: {period: month, hooks: 10000}}
  tenants:
    acme: {rate: 500, burst: 1000, quota: {period: month, hooks: 1000000}}
```

The keys and their checks are in
[`configuration.md#rate-limits`](configuration.md#rate-limits). Changing the
default plan's cap is a config reload (`SIGHUP` or `POST /v1/config/reload`),
not a restart: the new numbers apply at once and the counts tenants have
already used in the window are kept.

What counts is what a tenant got stored: one hook and its body's bytes, charged
once the rate buckets admitted it, for a hook that verified cleanly and that a
sink selects. A forged hook spends nothing, so nobody can use up another
tenant's quota by posting to its URL, and a hook whose commit fails, or that is
a duplicate of one already stored, is given back. Windows are fixed, in UTC: a
`day` quota starts again at midnight UTC and a `month` quota on the first.

Past the quota the sender gets `429 {"error":"quota_exceeded"}` and nothing is
stored, unless the quota says to hold it ([below](#past-the-quota-refuse-or-hold)).
`Retry-After` points at the window's end plus up to 899 seconds that
depend on the tenant, so the senders of a thousand capped tenants do not all
come back in the same second. Each refusal is counted on
`ankusa_quota_exceeded_total{tenant_id, action="rejected"}`.

The count is kept per node, in memory, and written to the node's store every
second and when the node stops: a restart keeps it, and a `kill -9` loses at
most the last second's charges, in the tenant's favour. A fleet of N edge nodes
counts N quotas, unless it counts them in Redis ([below](#in-a-fleet)).

[`examples/tenant-quotas/`](https://github.com/jamescarr/ankusa/tree/main/examples/tenant-quotas/)
runs all of this over HTTP against two nodes and one Redis: a plan refused past
its quota and one held, the usage read, a fleet release, a suspension, a reset
and the lifecycle events, each answer asserted by its `run.sh`.

### In a fleet

A product in front of N edge nodes sells one cap, not N. With
`rate_limits.scope: fleet` (and a `fleet.store`, Redis from `ankusa_redis`) the
quota is counted once, in Redis, inside the one call a hook already makes for
the tenant's rate:

```yaml
rate_limits:
  scope: fleet
  default: {rate: 50, burst: 100, quota: {period: month, hooks: 10000}}
fleet:
  store: {type: redis, url: "${REDIS_URL}", namespace: ankusa:fleet}
```

Two nodes on one namespace then admit a tenant's 10 000 hooks a month between
them. Everything else about the quota stays as it is on one node: what counts,
the `429` and its `Retry-After`, and `on_exceed: quarantine`, which holds the
hook in the pen of the node that received it. `GET …/usage` on any node reads
the fleet's count (`"scope": "fleet"`), and `POST …/quota/reset` on any node
resets it for all of them. `quota_warning` and `quota_exceeded` are announced
once for the fleet, by the node whose hook crossed the threshold; a node that
dies before it has announced leaves it to the next hook past the threshold, on
any node, 30 s later, so a receiver deduping on `subject`, `type` and
`data.counted_since` may see an announcement twice and never misses one.

When Redis does not answer within `fleet.timeout_ms`, each node counts on its
own (from zero: the node's count holds only what it admitted alone), so the
fleet admits up to N × the quota until Redis is back. No hook is refused for
it. `ankusa_fleet_fallback_total{kind="quota"}` counts those hooks, the usage
read says `"scope": "node"` and `"degraded": true`, and a reset is
`503 store_unavailable`
([runbook](https://github.com/jamescarr/ankusa/blob/main/docs/runbooks/fleet-limiter.md)).

Overrides and suspensions are each node's unless `rate_limits.overrides:
fleet`:

```yaml
rate_limits:
  scope: fleet
  overrides: fleet
fleet:
  store: {type: redis, url: "${REDIS_URL}", namespace: ankusa:fleet}
```

With it every tenant's override and suspension is one record in
`fleet.store`, and a control plane sets a tenant's plan, or suspends it,
with one call to any node: the store takes the write first (`503
store_unavailable` and nothing changed when it cannot), and every other edge
node has it about a second later. Two nodes that write one tenant in the same
second do not undo each other: a write made against a copy of the tenant that
another node has changed since is retried once, over that change, so a
suspension set on one node and a limit written on another are both kept, and
is `409 policy_conflict`, naming the tenants and changing nothing, only when
the tenant changed again meanwhile. Read the tenant again and repeat the
call. A node that cannot read a tenant's stored record whole (a later release
wrote a part of it, or it holds a quota with `on_exceed: quarantine` that a
`wal.type: none` node cannot) refuses to write it, `409 policy_unreadable`,
rather than drop what it could not read: send that call to another node
instead of repeating it. A node that boots while the store is down
serves the overrides it last knew (`ankusa_fleet_limiter_degraded{kind="policy"}`
is 1), and a store that lost its data is filled again from the nodes'
copies. A suspension or a lift that the store took but whose node died
before it recorded the write is settled when that node boots again, from what
the store holds once the node has loaded it: the write that took effect is
announced as `io.ankusa.tenant.suspended` or `resumed`, one that did not is
not, and a suspension changed meanwhile by another node is announced as what
it is now ([lifecycle events](asyncapi.md#lifecycle-events)). See
[Fleet scope](https://github.com/jamescarr/ankusa/blob/main/docs/configuration.md#fleet-scope).

### Telling the product: lifecycle events

A control plane that tells a customer "you are at 80 % of your plan" need not
poll. With [lifecycle sinks](asyncapi.md#lifecycle-events) configured, a node
announces, with the tenant as the event's `subject`:

- `io.ankusa.tenant.quota_warning`: the hook that first brings a capped
  dimension to the quota's `warn_percent` (default 80) of its cap;
- `io.ankusa.tenant.quota_exceeded`: the first hook past the quota;
- `io.ankusa.tenant.hold_full`: the first hook the tenant's hold share
  refuses since it last had room ([below](#how-much-is-held-and-for-how-long));
- `io.ankusa.tenant.suspended` and `resumed` ([Suspending a
  tenant](#suspending-a-tenant)).

Each quota event is sent once per count and node, and carries the count's
`counted_since`: dedupe on `subject`, `type` and `data.counted_since`, so the
warning after a [reset](#billing-cycles-that-are-not-calendar-months) of the
same window is a new one. The usage read says the same thing without the
event: its `state` is `warning` from `warn_percent` on.

### Past the quota: refuse or hold

One plan's hooks past the cap are refused; another's must not be lost. The
quota's `on_exceed` chooses:

```json
{"rate": 500, "burst": 1000,
 "quota": {"period": "month", "hooks": 100000, "on_exceed": "quarantine"}}
```

- `reject`, the default: `429 quota_exceeded`, nothing stored, and the
  sender retries after `Retry-After`.
- `quarantine`: the hook is verified, held for the tenant in its own share of
  the quarantine pen ([below](#how-much-is-held-and-for-how-long)) and
  answered `202 {"status":"quarantined","reason":"quota_exceeded"}` once it
  is on disk. A `2xx` tells the provider not to retry: the hook is kept until
  the control plane releases it ([Releasing what was
  held](#releasing-what-was-held)) or purges it, or until it is older than
  the tenant's `hold.days`. A held hook does not count against the quota, and
  neither does its release, so the tenant's usage stays what its plan
  allowed.

Holding is a promise with a ceiling. When the tenant's share is full, or the
node's ceiling for every tenant's holds (`quarantine.hold_total_bytes`), the
hook is refused with the same `429 quota_exceeded` and the quota's
`Retry-After`; when the tenant sends faster past its quota than its
`hold.rate` lets it write, or too many holds wait for the disk, the `429`'s
`Retry-After` is the seconds until the next hold may be written. The sender's
retry is what brings those back. `ankusa_quota_exceeded_total{tenant_id,
action}` counts each outcome: `rejected`, `quarantined`, `hold_full` (no room)
and `hold_limited` (room, not now). Another tenant's hooks never wait for
this: a tenant flooding past its quota writes to the pen at its `hold.rate`
and no faster, and the hooks that failed verification keep half of the pen's
waiting writes for themselves. A tenant refused with `hold_full` for 10
minutes raises `AnkusaTenantHoldFull`, and held hooks past 80 % of
`quarantine.hold_total_bytes` raise `AnkusaHoldsNearFull`
([runbook](https://github.com/jamescarr/ankusa/blob/main/docs/runbooks/tenant-quota.md)).

A hold needs a queue writer to release it through, so `on_exceed: quarantine`
is refused at boot and through the admin API on a node with `wal.type: none`.

### Setting a tenant's plan

Ankusa has no plan or tier object. A control plane sets each tenant's plan by
writing the tenant's whole limit, quota included, with
`PUT /v1/tenants/{tenant}/rate-limit`:

```json
{"rate": 500, "burst": 1000, "quota": {"period": "month", "hooks": 100000}}
```

The override replaces the configured limit whole: one without a `quota` leaves
the tenant with no quota, even when `rate_limits.default` has one. Changing a
plan's numbers keeps the count the tenant has used in the window, so raising
`hooks` lets a refused tenant in at once; changing its `period` starts a new
count. `DELETE` hands the tenant back to the configured limit. The override and
its quota are stored on the node that accepted them and survive a restart; a
node rolled back to a release without quotas keeps the override's rate and
enforces no quota until it is upgraded again. The keys, their checks and the
`400` messages are in
[`configuration.md#rate-limits`](configuration.md#rate-limits).

A `PUT` of the limit a tenant already has changes nothing: it answers `200`
and writes no store row and no audit row, and the tenant's buckets are left as
they are. A control plane can therefore reconcile every tenant's plan on a
timer without handing each one a fresh burst on every pass.

### Changing a plan for many tenants

When a plan's numbers change, every tenant on it changes at once. One
`PUT /v1/rate-limits` writes up to 1 000 tenants' limits, `null` deleting a
tenant's override:

```sh
curl -X PUT http://127.0.0.1:4002/v1/rate-limits \
  -H "authorization: Bearer $ADMIN_TOKEN" \
  -d '{"tenants": {"acme": {"rate": 500, "burst": 1000, "quota": {"period": "month", "hooks": 200000}},
                   "globex": {"rate": 500, "burst": 1000, "quota": {"period": "month", "hooks": 200000}},
                   "initech": null}}'
# {"put":2,"deleted":1,"unchanged":0}
```

Every limit is checked before anything is written: one bad entry is
`400 invalid_rate_limit` with its `tenant` and `message`, and no tenant of the
body changes. The tenants whose limit changes are written together, in one
synced batch with one `rate_limit.bulk` audit row naming them, and only their
buckets are reset; a tenant whose limit is already the one sent counts as
`unchanged`. The call needs `rate_limits:write` and `tenant:*`. To read the
limits back, page `GET /v1/rate-limits` with `limit` and `cursor` until
`next_cursor` is `null`. Like every override, the write is this node's: in a
fleet, send it to every edge node, or share the overrides with
`rate_limits.overrides: :fleet` (see [In a fleet](#in-a-fleet)).

### Billing cycles that are not calendar months

A `day` quota starts again at midnight UTC and a `month` quota on the first,
by themselves. A plan whose cycle starts on the day the customer signed up
uses `period: manual`, which never resets by itself, and the control plane
resets the count when the customer's cycle turns:

```sh
curl -X POST http://127.0.0.1:4002/v1/tenants/acme/quota/reset \
  -H "authorization: Bearer $ADMIN_TOKEN"
# {"tenant":"acme","reset":true,"previous":{"hooks":100000,"bytes":20480000}}
```

The answer carries the count it cleared, for the invoice. The same call resets
a `day` or `month` quota mid-window: the tenant is let in at once and its next
hook begins a new count. A tenant refused with `429 quota_exceeded` is
answered `201` again from the next hook. The reset is audited (`quota.reset`)
and survives a restart. It needs `rate_limits:write` and the tenant's own
scope, so a tenant's token can reset its own count; a control plane that must
keep that to itself gives tenants no `rate_limits:write`. A tenant whose limit
carries no quota answers `409 no_quota`. The count, and so the reset, is this
node's: in a fleet, reset it on every edge node.

### How much is held, and for how long

A plan that must not lose hooks past its quota has them held for the
tenant instead of refused, in its own share of the quarantine pen, until the
control plane releases or purges them, or until they are older than the
plan's hold period. Plans differ in how much they hold and for how long, so
the numbers sit on the tenant's limit beside its quota, as `hold`:

```json
{"rate": 500, "burst": 1000,
 "quota": {"period": "month", "hooks": 100000},
 "hold": {"max_hooks": 100000, "days": 30}}
```

`max_hooks` and `max_bytes` are how much the tenant may have held at once,
`days` how long a held hook is kept, and `rate` and `burst` how fast its holds
may be written, so a tenant flooding past its quota cannot take the pen's disk
from the others. Each key is optional, and one left out is the node's
(`quarantine.hold_max_hooks`, `hold_max_bytes`, `retention_days`, `hold_rate`
and `hold_burst`: 10 000 hooks, 64 MiB, 14 days, 20 a second after a burst of
100), so `rate_limits.default` with no `hold` gives every tenant the node's
share. The share is per node, like the pen. The quota's `on_exceed:
quarantine` is what fills it; the keys, their checks and the `400` messages
are in [`configuration.md#rate-limits`](configuration.md#rate-limits).

### Releasing what was held

When the tenant upgrades, or its quota resets, the control plane releases what
was held for it with one replay job per edge node:

```sh
curl -XPOST localhost:4002/v1/replays \
  -d '{"kind":"quarantine","class":"policy","tenant":"acme"}'
# in a fleet: docker-entrypoint replay --nodes … --kind quarantine --filter class=policy,tenant=acme
```

The hooks are delivered with their original ids and the job's id as
`replay_id`, paced like every replay so live traffic keeps its capacity. They
verified when they arrived, so they are not verified again (a secret rotated
since cannot strand them), and a release charges nothing against the quota:
the tenant's usage is what it was. The tenant's share of the pen is free again
once they leave. `reason` (`quota_exceeded` or `suspended`) releases only one
kind of hold. A hook whose source was deleted meanwhile stays held, and what
nobody releases is deleted once it is older than the tenant's `hold.days`
(audited as `quarantine.retention`), except what a running release can still
reach. The job's API and its counters are in
[`delivery.md#quarantine`](delivery.md#quarantine).

## Suspending a tenant

A quota stops a tenant at its plan's cap. Non-payment and abuse need a switch
that stops everything a tenant sends, whatever its usage, and gives it back
with one call ([ADR 0007](https://github.com/jamescarr/ankusa/blob/main/docs/adr/0007-tenant-quotas-and-policy-quarantine.md)
§6):

```sh
curl -X PUT http://127.0.0.1:4002/v1/tenants/acme/suspension \
  -H 'authorization: Bearer <token>' \
  -d '{"mode":"reject","reason":"non-payment"}'
# {"tenant":"acme","mode":"reject","reason":"non-payment",
#  "since":"2026-12-14T09:30:00.000Z","revision":1797240600000}

curl -X DELETE http://127.0.0.1:4002/v1/tenants/acme/suspension \
  -H 'authorization: Bearer <token>'
# 204
```

| `mode` | A hook that verified | A hook accepted flagged |
| --- | --- | --- |
| `reject` | `403 {"error":"tenant_suspended"}` | `403` |
| `quarantine` | held in the tenant's share of the pen and answered `202 {"status":"quarantined","reason":"suspended"}`; `403` when the share, the node's ceiling for holds or the tenant's hold rate has no room | `403`: it did not verify, so it is never held |

The switch is read after verification, so a forged hook is still `401` and
learns nothing, and before routing, rate and quota, so a suspended tenant's
hooks spend none of its budget: once the suspension is lifted the tenant has
its whole burst and its quota count is what it was. A hook no sink selects is
still `201 filtered` under `mode: quarantine`. Hooks accepted before the
suspension are delivered as usual. What was held is released like a quota's
holds, with `"reason":"suspended"` to release only these
([Releasing what was held](#releasing-what-was-held)); lifting the suspension
does not release them. `mode: quarantine` needs `wal.type` `disk` or `dual`,
which can release a held hook (`400 invalid_suspension` otherwise).

A `PUT` on a suspended tenant changes its mode or reason and keeps `since`;
one with the mode and reason already in force changes nothing: it answers the
suspension as it is, with the same `revision`, and writes no audit row and no
event.
Every write, the lift included, carries a `revision` higher than the tenant's
last (the write's time in milliseconds, or one more than the last when the clock has not moved past it), and is one synced batch with its audit row,
`tenant.suspend` (with the mode and reason) or `tenant.resume`, which with
lifecycle sinks is the event `io.ankusa.tenant.suspended` or `resumed`
carrying that `revision`. Both routes
need `tenants:write` and `tenant:*`: a tenant's own token can neither suspend
nor lift. `400 invalid_suspension` carries the reason in `message`
(`mode must be one of reject, quarantine`, `reason must be a string of at most
256 bytes`, `unknown field "<key>"`); a `DELETE` of a tenant that is not
suspended is `404 not_suspended`.

The suspension is stored with the tenant's rate-limit override, in its
`p:<tenant>` row, so it survives a restart, and an erase lifts it. Like an
override it is this node's: in a fleet, suspend the tenant on every edge
node, or share suspensions with `rate_limits.overrides: fleet` ([In a
fleet](#in-a-fleet)), where its `revision` is the fleet store's version of the
write. `ankusa_tenants_suspended` is how many tenants a node has suspended,
and its refusals are `ankusa_ingest_requests_total{outcome="tenant_suspended"}`.

## Reading a tenant's usage

A control plane or a customer page that wants to know where a tenant stands
reads it in one call:

```sh
curl http://127.0.0.1:4002/v1/tenants/acme/usage \
  -H 'authorization: Bearer <token>'
```

```json
{
  "tenant": "acme",
  "limit": {"source": "override", "rate": 500, "burst": 1000,
            "quota": {"period": "month", "hooks": 100000, "on_exceed": "quarantine"}},
  "quota": {"period": "month", "scope": "node",
            "window_start": "2026-12-01T00:00:00Z", "resets_at": "2027-01-01T00:00:00Z",
            "hooks": {"limit": 100000, "used": 4211, "remaining": 95789},
            "bytes": null, "state": "ok"},
  "queue": {"hooks": 0, "bytes": 0},
  "held": {"hooks": 12, "bytes": 3456, "max_hooks": 10000, "max_bytes": 67108864},
  "suspension": null
}
```

| Key | What |
| --- | --- |
| `limit` | the limit in force, as `GET /v1/tenants/{tenant}/rate-limit` answers it without `tenant`; `{"rate":null,"burst":null,"source":"none"}` for an unlimited tenant |
| `quota` | `null` when the limit has no quota. Otherwise the count in the current window: `window_start` and `resets_at` in UTC (`null` for `manual`), and for `hooks` and `bytes` each the `limit`, what is `used` and what is `remaining`, or `null` when the quota does not cap that dimension. `state` is `exceeded` once a capped dimension's `used` reaches its `limit`, `warning` once one reaches the quota's `warn_percent` (default 80) of it, else `ok`. `scope` is `node` (the count is this node's) or, under `rate_limits.scope: fleet`, `fleet` (the fleet's count in Redis); `"degraded": true` beside `"scope": "node"` says Redis could not answer and this node's own count is shown |
| `queue` | the hooks and bytes the tenant holds in the node's batchers now, counted when its limit sets `max_queue` or `max_queue_bytes` (zeros otherwise) |
| `held` | what is held for the tenant in the pen's policy class, beside its share (`max_hooks`, `max_bytes`: the limit's `hold`, else the node's) |
| `suspension` | `{"mode","reason","since"}`, or `null` when the tenant is not suspended |

It needs `rate_limits:read` and the tenant's own scope, so a tenant's token can
read its own usage and no other tenant's (`403`). It reads the node's memory
only (and, under `rate_limits.scope: fleet`, the quota's count in Redis): it
writes no audit row and waits on no process, so a control plane may poll it.
Its other counts are this node's: in a fleet, read every edge node and add up
`held`, and `used` too when the quota is counted per node.

## Routes are owned by a tenant and bound to a source

With route management on (`routes.enabled`), the route that admitted a request
is part of the answer, not only a gate in front of it. A route has a `tenant_id`
(default `"default"`, the shared tenant) and an optional `source_id`
([configuration](configuration.md#route-management)), and the edge holds them
against what the resolver and the source store say. A disagreement is the
`404` an unknown source gets, so it tells the sender nothing:

| Route | Request | Result |
| --- | --- | --- |
| `tenant_id: acme` | resolves to a source owned by `globex` | `404` |
| `tenant_id: acme` | `TenantPath` names `globex` | `404` |
| `tenant_id: acme` | resolves to a shared (`default`) source, no tenant in the URL | `201`, stored under `acme` |
| `tenant_id: acme` | resolves to a source owned by `acme` | `201`, stored under `acme` |
| `source_id: acme.billing` | resolves to another source | `404` |
| `tenant_id: default`, no `source_id` | anything | as without routes: the source and the URL decide |

That makes a route the place a tenant is resolved for a shared source whose URL
carries none; where a per-tenant source and a shared source could both apply,
the per-tenant source's owner wins, and the route has to agree with it. A route
owned by a tenant is also what a tenant-scoped principal manages:
`/v1/tenants/<tenant>/routes` needs `tenant:<tenant>` and cannot see or change
another tenant's routes, and a route's lifecycle events and audit rows carry its
tenant, so a replay or an audit read filtered to one tenant sees its own route
changes.

## Erasing a tenant

`DELETE /v1/tenants/{tenant}?confirm={tenant}` (scope `tenants:write` **and**
`tenant:*`: a token for one tenant cannot erase even its own) or
`Ankusa.Tenant.delete/3` removes everything this node holds for one tenant, as
a resumable, audited background job. `?confirm` is the tenant typed again, so a
wrong path in a script is a `400`, not a deleted customer. The request answers
`202` once the job's progress row (`m:erase:<tenant>`) is synced, `200` if one
is already running; `GET /v1/tenants/{tenant}/erase` reports the `stage` or the
`erased_at` time. `default` and a tenant that a configured (static or seeded)
source names are `409`.

The tenant is **closed first**: its new hooks are `503 tenant_erasing`, the
quarantine pen refuses them, dispatch stops claiming its rows, and the queue
stage waits (bounded, retried) until the tenant's `inflight` counter is 0, so
an attempt that is running cannot write a delivery row back after its row was
deleted. Then, in order and each recorded before the next: its sources and
routes (audited, each a `deleted` lifecycle event), its rate-limit override
with the quota it carries, its suspension (lifted with a `tenant.resume` row),
and its quota count,
its pending, in-flight and dead rows and archive obligations (reclaiming the
hooks nobody else holds), its quarantine rows of both classes (the hooks that
failed verification and the hooks held for it; the audit row counts the held
ones as `holds` and `hold_bytes`), every object under
`claims/tenant=<tenant>/` in every claim store, its dedupe keys, and the
redacted entities its lifecycle events carry (after the publisher has
delivered those events). The last stage is one synced batch: the tombstone
`m:erased:<tenant>`, the tenant's ordinal and counters, and one `tenant.delete`
audit row, which is the lifecycle event `io.ankusa.tenant.deleted`. A kill
between stages resumes at the next boot; a kill inside the batch leaves either
all of it or none.

What stays: the audit rows (hashes, counts, names, never a body), the
multi-tenant segments in the archive until the bucket's lifecycle rule expires
them — `Ankusa.Storage.fetch/2` answers `{:error, :gone}` (a `410` where it is
served) for every hook of the tenant received before the tombstone, and archive
replay skips them — and any backup that predates the erase (restore, then erase
again). A lifecycle replay after an erase emits the one `tenant.deleted` event
and nothing else of the tenant. Ordinals are never reused, so an erased tenant
still counts towards `tenants.max`. A tenant that sends again is a new tenant.
With `rate_limits.scope: fleet` the tenant's Redis rate-limit buckets and its
quota counts of the current day, the current month and `manual` are deleted
too (an older day's count expires within two days); its fleet dedupe claims in
Redis (`dedupe.scope: fleet`) are not
removed, they expire on their own TTL (Redis has no prefix delete to take them
by). With `rate_limits.overrides: fleet` its override and suspension are
deleted through the fleet store and its record there is removed, so no node
mirrors it again; each node drops its own copy when it runs the erase, so
erase the tenant on every edge node as before (a node that has not keeps its
copy until it restarts). The
sources and routes of a Redis source or route store are erased, because they
go through the same store API. Proof:
`test/ankusa/tenant_test.exs` (`erase leaves no trace`, `resumes after kill -9`,
`a running attempt cannot put a row back`).

## Dynamic sources

Everything above is a store decision, not a boot-time one: the router resolves
a `source_id` and asks the configured `Ankusa.SourceStore` for it, so a source
can appear at runtime with no redeploy. Core ships two stores, and
`ankusa_redis` a third (below):

- **`SourceStore.Static`** (the default) reads sources declared in `config.exs`
  and nothing else. The admin API's write routes answer
  `409 source_store_read_only` against it.
- **`SourceStore.Persistent`** (the image's `source_store.type: persistent`)
  seeds the same `sources:` map and adds tenant-scoped ones through the admin
  API: `GET|POST /v1/tenants/{tenant}/sources` and
  `GET|PUT|DELETE /v1/tenants/{tenant}/sources/{name}`, with the same spec
  validation as the YAML file. Each source is one synced key in the node's
  store, so a created or updated source works immediately and survives a
  restart. That is what makes a product minting per-customer catch URLs
  possible without a redeploy: `RouteResolver`/`Route` gave you the URL shape,
  this gives you the runtime endpoint. Deleting a source that still has
  undelivered hooks on the node is `409 source_has_deliveries`; add
  `?deliveries=dead_letter` to dead-letter them first, so a source re-created
  under the same name starts with an empty queue.

`SourceStore.Persistent` keeps its sources in this node's store, so it is
node-local like the rest of it: that node's admin API writes, that node's edge
reads. A fleet whose nodes all serve the source API uses
**`SourceStore.Redis`** (package `ankusa_redis`; the image's
`source_store.type: redis` with `url`, and optionally `namespace` and
`tick_ms`): the same API and validation, but API-managed sources live in
Redis, and every node configured with the same `namespace` serves them. Each
node reads from an in-memory mirror, never from Redis on the request path; a
write bumps a version and publishes it, and the other nodes reload within a
pub/sub round trip (or the `tick_ms` check, if they missed it). Seeds from
`sources:` stay this node's config and are never written to Redis. A node
that cannot reach Redis on its first boot refuses to start rather than run
with no sources; once running, an outage leaves the mirror serving hooks, and
source writes fail until Redis is back.

**A stored source's secrets rest encrypted** when `secrets.kek` is set (either
store): its `verify.secret` and its sinks' credentials are AES-256-GCM
encrypted before the row or the Redis entry is written, so a backup of the
store or a dump of Redis holds none of them in the clear, while the
source's type, topics and the like stay readable. The admin API and the
in-memory mirror still see the plain spec, and an update that omits the
secret keeps the stored one as before. A source no configured key opens
refuses the node's boot rather than `404`ing its hooks; rotate with
`secrets.kek_previous` and `rewrap`. See
[`storage.md#encryption-at-rest`](storage.md#encryption-at-rest).

One consequence for `wal.type: none`: every source needs at least one sink
whose `:ok` means durable (`c:Ankusa.Sink.durable?/1`). Boot enforces it for
sources in the config (`Ankusa.Queue.validate_config!/1`), and a source
write enforces it for the rest: the admin API refuses to create a source, or
update one, into a source with no durable sink (`400 invalid_source`), whichever
writable store holds it. A source that arrives without that check — stored
before it existed, or written to a shared Redis source store by a node that
runs `wal.type: disk` — is answered `503` at ingest until it is updated to have
a durable sink.
