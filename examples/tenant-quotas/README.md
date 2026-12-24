# Example: two plans, two nodes, one control plane

A product that sells plans sets each customer's limit and period quota in
Ankusa, and decides what happens past it: one plan's hooks are refused, another's
are held until the customer upgrades. Here two Ankusa edge nodes count every
tenant's quota once, in Redis, and share the plans and suspensions a control
plane writes through either node. A tenant whose endpoint is gone fills only
its own share of a node's dead-letter queue, and what the node evicts from it
goes to an overflow sink first. `run.sh` plays the control plane over real
HTTP and asserts every answer. The reference is
[Quotas](../../docs/multi-tenancy.md#quotas),
[ADR 0007](../../docs/adr/0007-tenant-quotas-and-policy-quarantine.md) and,
for the dead letters,
[ADR 0009](../../docs/adr/0009-dlq-tenant-share-and-overflow-sink.md).

## What's here

| File | What it is |
| --- | --- |
| `docker-compose.yml` | Redis (the fleet store), two Ankusa nodes built from this checkout, `ankusa-a` and `ankusa-b`, each with its own store, and the receiver |
| `ankusa.yml` | The one config both nodes run: tenant URLs, quotas and overrides shared through Redis, a lifecycle sink, a tenant's share of the dead-letter queue and its overflow sink, one `orders` source |
| `receiver/` | TypeScript: a plain `node:http` server that verifies each delivery's signature with `receiveDelivery` and prints one line per hook, per lifecycle event and per dead letter; it answers the tenant `dead-co`'s hooks `410 Gone` |
| `run.sh` | The walk-through: every request and its answer, an `OK` line at the end, or a non-zero exit with the services' logs |

## The config

```yaml
http:
  routing: tenant_path           # POST /webhooks/<tenant>/<source>

rate_limits:
  scope: fleet                   # the quota counted once, in fleet.store
  overrides: fleet               # a plan or a suspension written through one node is in force on both
  default: {rate: 50, burst: 100}

fleet:
  store: {type: redis, url: redis://redis:6379, namespace: ankusa:fleet:tenant-quotas}
  timeout_ms: 200

lifecycle:
  sinks:
    - {type: http, url: http://receiver:3000/lifecycle, secret: ${SINK_WHSEC}, allow_unsigned: false}

queue:
  dlq:
    max_rows_per_tenant: 2       # a tenant's share of the node's dead-letter queue
    overflow_sink: {type: http, url: http://receiver:3000/dead, secret: ${SINK_WHSEC}, allow_unsigned: false}

sources:
  orders:
    verify: {type: none}
    trust_url_tenant: true
    sinks:
      - {type: http, url: http://receiver:3000/hooks, secret: ${SINK_WHSEC}, allow_unsigned: false}
```

There is no plan object in Ankusa: the control plane writes each tenant's whole
limit, quota included, with `PUT /v1/tenants/{tenant}/rate-limit`. The shared
overrides need Redis 6.2 or later; `docker-compose.yml` pins the image
`packages/ankusa_redis` tests against.

A share of two dead rows is tiny on purpose (the default is 30 % of
`queue.dlq.max_rows`): five dead letters are enough to see the cut. The
[overflow sink](../../docs/delivery.md#the-overflow-sink) gets every row the
reaper evicts on its own account, before it is evicted. There is no `storage`
or `archive` section, so each node archives to its own disk and keeps every
segment; its `/ready` says so.

## Run it

```sh
docker compose up --build -d --wait
./run.sh
docker compose down -v
```

(The first build compiles the Ankusa release from this checkout, so it takes a
few minutes.) The nodes' ingest ports are 4000 (`ankusa-a`) and 4010
(`ankusa-b`), their admin ports 4002 and 4012, on loopback. If one is taken on
your machine, set `INGEST_PORT_A`, `INGEST_PORT_B`, `ADMIN_PORT_A` and
`ADMIN_PORT_B` for both commands.

A walk counts from zero, so run it on fresh volumes: a second `./run.sh` on the
same stack stops at once and asks for `docker compose down -v`. A `PUT` of the
limit a tenant already has changes nothing, and today's counts are already
spent.

## The walk-through

1. **Two plans, put on node A, in force on node B.** `free-co` gets five hooks a
   day and is refused past them; `pro-co` gets five a day, and past them its
   hooks are held, up to 100:

   ```sh
   curl -X PUT localhost:4002/v1/tenants/free-co/rate-limit \
     -d '{"rate":50,"burst":100,"quota":{"period":"day","hooks":5}}'
   curl -X PUT localhost:4002/v1/tenants/pro-co/rate-limit \
     -d '{"rate":50,"burst":100,"quota":{"period":"day","hooks":5,"on_exceed":"quarantine"},"hold":{"max_hooks":100}}'
   ```

   Node B reads the same plans (`"source":"override"`) about a second later.

2. **`free-co`, eight hooks alternating between the nodes.** Five `201`, then
   three answers of

   ```
   429 {"error":"quota_exceeded"}
   ```

   with nothing stored. The fleet admits five, not five per node.

3. **`pro-co`, the same eight.** Five `201`, then three answers of

   ```
   202 {"reason":"quota_exceeded","status":"quarantined"}
   ```

   Each held hook is on disk in the pen of the node that received it, in
   `pro-co`'s own share.

4. **`pro-co`'s usage, read on B.** The count is the fleet's (`"scope":"fleet"`);
   `held` is this node's, so the script adds both nodes' (2 on B, 1 on A):

   ```json
   {
     "tenant": "pro-co",
     "limit": {"source": "override", "rate": 50, "burst": 100,
               "quota": {"period": "day", "hooks": 5, "on_exceed": "quarantine"},
               "hold": {"max_hooks": 100}},
     "quota": {"period": "day", "scope": "fleet", "state": "exceeded",
               "window_start": "2026-12-15T00:00:00Z", "resets_at": "2026-12-16T00:00:00Z",
               "hooks": {"limit": 5, "used": 5, "remaining": 0}, "bytes": null},
     "queue": {"hooks": 0, "bytes": 0},
     "held": {"hooks": 2, "bytes": 1576, "max_hooks": 100, "max_bytes": 67108864},
     "suspension": null
   }
   ```

5. **The receiver** has printed the ten accepted hooks,
   `hook tenant=free-co id=… replay=none` and `hook tenant=pro-co …`.

6. **`pro-co` upgrades.** The control plane raises its quota to 100 and releases
   what was held with one replay job, started on both nodes under one id:

   ```sh
   docker compose exec ankusa-a docker-entrypoint replay \
     --nodes ankusa-a:4002,ankusa-b:4002 --expect-nodes 2 \
     --kind quarantine --filter class=policy,tenant=pro-co
   # replay 01a2… kind=quarantine nodes=2 done=2 … moved=3 scanned=3 skipped=0 …
   ```

   The three hooks reach the receiver with their original ids and the job's id
   as `x-ankusa-replay-id` (`hook tenant=pro-co id=… replay=01a2…`). They are
   not verified again and charge nothing: `quota.hooks.used` stays 5, and
   `held.hooks` is 0 on both nodes.

7. **A suspension.** `PUT /v1/tenants/free-co/suspension
   {"mode":"reject","reason":"demo"}` through node B; node A answers `free-co`'s
   next hook `403 {"error":"tenant_suspended"}`. `DELETE` through node A lifts
   it, and B answers `429 quota_exceeded` again: `free-co` is still past its
   quota.

8. **A quota reset**, for a billing cycle that is not a calendar day or month:
   `POST /v1/tenants/free-co/quota/reset` on A answers the count it cleared,
   `{"previous":{"hooks":5,…},"reset":true,…}`, and B accepts `free-co`'s next
   hook with `201`.

9. **A full hold share.** `tiny-co` gets one hook a day and a share of one held
   hook. All three of its hooks go to node A, because a share is per node:
   `201`, `202` (held), then `429 quota_exceeded` (the share is full).

10. **Lifecycle events** at the receiver, one per crossing, with the tenant as
    `subject`:

    ```
    event type=io.ankusa.tenant.quota_warning subject=free-co
    event type=io.ankusa.tenant.quota_exceeded subject=free-co
    event type=io.ankusa.tenant.quota_exceeded subject=pro-co
    event type=io.ankusa.tenant.suspended subject=free-co
    event type=io.ankusa.tenant.resumed subject=free-co
    event type=io.ankusa.tenant.hold_full subject=tiny-co
    ```

11. **Metrics.** Each node counts what it refused and held itself, so the
    script adds the two nodes' counters: 3 holds for `pro-co`, 1 `hold_full`
    for `tiny-co`, and at least 4 refusals for `free-co` (the probes of step 7
    that reached node A before the suspension add theirs). Node B's, for
    example:

    ```
    ankusa_quota_exceeded_total{action="quarantined",instance="default",tenant_id="pro-co"} 2
    ankusa_quota_exceeded_total{action="rejected",instance="default",tenant_id="free-co"} 3
    ```

12. **A dead endpoint.** Five `dead-co` hooks to node A, all `201`. The
    receiver answers each delivery `410 Gone`, which is permanent, so each hook
    dies on its first attempt and node A holds five dead letters, three past
    `dead-co`'s share of two. Within one pass of the DLQ reaper (every 10 s) it
    publishes the three oldest to the overflow sink and evicts them:

    ```
    dead tenant=dead-co id=01a2a57a-3c1d-… sink=0 class=permanent attempts=1
    ```

    A dead letter is the hook's own body, signed like any delivery, with what
    the delivery died with in five headers:

    ```
    x-ankusa-dead-sink: 0
    x-ankusa-dead-error-class: permanent
    x-ankusa-dead-reason: {:sink, Ankusa.Sink.Http, {:permanent, {:status, 410}}}
    x-ankusa-dead-attempts: 1
    x-ankusa-dead-lettered-at: 1766500000000
    ```

    `GET /v1/dlq?tenant=dead-co` on A answers `"total": 2`: the two newest
    stay, replayable with a `kind: dlq` job. A tenant still over its share
    after a pass, with nothing more the reaper may evict, is refused alone,
    `503 dlq_tenant_full`; every other tenant keeps getting `201`.

13. **The overflow sink's confirms** on node A's `/metrics`, summed over the
    `result="published"` samples: 3.

    ```
    ankusa_dlq_overflow_total{instance="default",result="published",tenant_id="dead-co"} 3
    ```

14. **A label on `/ready`.** Node A archives to its own disk with no
    `archive.retention_days`, so its archive only grows. `/ready` stays `200`
    and says so:

    ```
    {"status":"ready","archive":"failing","instance":"default","store":"ok","reasons":{"archive":"no_retention"}}
    ```

The last line `run.sh` prints:

```
OK: free-co 5 accepted, 3 refused; pro-co 5 accepted, 3 held and released; suspension 403 then lifted; quota reset; 5 lifecycle event types; dead-co 3 dead letters overflowed, 2 kept
```
