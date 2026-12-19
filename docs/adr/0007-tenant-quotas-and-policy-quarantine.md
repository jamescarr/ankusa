# ADR 0007: Tenant quotas, policy quarantine and suspension

- Status: accepted, 2026-12-12
- Plan: `ADR-1` of `ANKUSA_TENANT_PLAN.md`; implemented by `QUO-1` to `FLT-5` of the same plan
- Store format: unchanged (8). Four additive key families, no migration; the rollback boundary is in §7
- Builds on: [ADR 0001](0001-tenant-key-layout.md) (the tenant as a scheduling key)
- Amended: 2026-12-15, `ADR-3` of `ANKUSA_FLEET_POLICY_CAS_PLAN.md`: §10, a policy write conditional on the version it was computed from; implemented by `CAS-1` and `CAS-2` of that plan
- Amended: 2026-12-19, `ADR-4` of `ANKUSA_FLEET_POLICY_UNREADABLE_PLAN.md`: §10, a node refuses to write a tenant whose record it cannot read whole; implemented by `UNR-1` of that plan

## Context

A tenant's limit is a rate: hooks and body bytes per second with a burst, a body cap and a share of the batchers (`Ankusa.Edge.RateLimiter`). It comes from `rate_limits.default`, `rate_limits.tenants` or a runtime override, and past it the answer is always `429`. The quarantine pen (`Ankusa.Edge.Quarantine`) holds hooks that failed verification under `on_verify_failure: quarantine`, and a release verifies them again.

A product that sells plans needs five things this cannot express:

1. **A cap over a period.** "10 000 hooks a month" is not a rate. A bucket sized to a month would live in ETS on the monotonic clock and be forgotten by a restart.
2. **A choice past the cap.** One plan's hooks are refused. Another's must not be lost: they are answered `2xx` and kept until the customer upgrades.
3. **A place to keep them.** The pen is bounded per source and per node, never per tenant. Its keys lead with time, so anything per tenant is a scan of the whole pen. And a release verifies again, which is wrong for a hook that already verified.
4. **A switch.** Nothing refuses or holds one tenant's hooks whatever its usage (non-payment, abuse).
5. **One answer in a fleet.** An override lives on the node that accepted it, and `rate_limits.scope: fleet` shares only the per-second buckets.

Constraints from the code on main, all checked:

- **The tenant is charged after verification** (`Ankusa.Edge.Ingest.admit/3`), so a forged flood spends nobody's budget. Quotas, holds and suspension keep that.
- **The request path owns no process but its own** (ground rule 6): admission is ETS compare-and-swap and `:ets.update_counter/4`, never a `GenServer.call`. The pen is the one exception main already has: a hook that is quarantined waits for the pen's group commit, one synced write for every hook that queued meanwhile, where an accepted hook waits for its batcher's. That wait is the hook's store commit, and what it can cost others is bounded per source (a token bucket) and per node (1 000 waiting writes).
- **A tenant can only exhaust its own share** (ground rule 4). The pen's process, its disk write and its 1 000 waiting writes are shared by every source and tenant of the node, so anything new that writes to the pen needs a bound per tenant.
- **The ack path is not touched** (`queue/writer.ex`, `store.ex`, `edge/batcher.ex`). A quota is counted beside the commit, not inside it.
- **An override row is parsed strictly.** `RateLimiter.parse_limit/2` refuses an unknown key and the loader then skips the whole row with a warning: a 0.8 node that met a new key in `r:<tenant>` would drop that tenant's override.
- **Scanned key families need sentinels** (`Ankusa.Store.Keys.sentinels/0`).
- **`wal.type: none` runs no queue writer**, so nothing held there could be released.
- **There is no tier object.** A product's control plane writes each tenant's whole limit; `rate_limits.default` is what a tenant gets until it does.

## Decision

### §1. A limit carries a quota and a hold share

Two optional keys join a tenant limit, wherever a limit is written (`rate_limits.default`, `rate_limits.tenants.<id>`, `PUT /v1/tenants/{tenant}/rate-limit`). Precedence is unchanged: an override replaces the config's limit whole.

| Key | Values | Default |
| --- | --- | --- |
| `quota.period` | `day`, `month`, `manual` | required |
| `quota.hooks` | integer ≥ 1 | at least one of `hooks` and `bytes` |
| `quota.bytes` | integer ≥ 1 (body bytes) | |
| `quota.on_exceed` | `reject`, `quarantine` | `reject` |
| `quota.warn_percent` | integer 1 to 99 | `80` |
| `hold.max_hooks` | integer ≥ 1 | `quarantine.hold_max_hooks` (`10_000`) |
| `hold.max_bytes` | integer ≥ 1 | `quarantine.hold_max_bytes` (`67_108_864`) |
| `hold.days` | integer 1 to 365 | `quarantine.retention_days` |
| `hold.rate` | number > 0 (holds written per second) | `quarantine.hold_rate` (`20`) |
| `hold.burst` | integer ≥ 1 | `quarantine.hold_burst` (`100`) |

In memory a limit has atom keys and `period` and `on_exceed` are atoms; a default is never written into the map, its readers apply it. `rate` and `burst` stay required: a quota does not replace the rate, and a tenant that should only be capped by period gets a high rate.

What a bad value says, after the limit's own name (`rate_limits.tenants.acme.` in a config, nothing in the admin API's `invalid_rate_limit` message):

- `quota must be a map, got <term>`; `quota: unknown field "<key>"`
- `quota.period must be one of day, month, manual, got <term>`
- `quota needs at least one of hooks and bytes`
- `quota.hooks must be an integer of at least 1, got <term>` (and the same for `quota.bytes`)
- `quota.on_exceed must be one of reject, quarantine, got <term>`
- `quota.on_exceed: quarantine needs wal.type disk or dual`
- `quota.warn_percent must be an integer from 1 to 99, got <term>`
- `hold must be a map, got <term>`; `hold: unknown field "<key>"`
- `hold.max_hooks must be an integer of at least 1, got <term>` (and the same for `hold.max_bytes`)
- `hold.days must be an integer from 1 to 365, got <term>`
- `hold.rate must be a positive number, got <term>`
- `hold.burst must be an integer of at least 1, got <term>`

### §2. What a quota counts

One hook is one charge of 1 hook and its body's bytes, made after the rate buckets admitted it, for a hook that verified cleanly and that at least one sink selects. Not charged: a hook accepted flagged (`accept_flag`), one quarantined for verification, one no sink selects (`201 filtered`), one of a suspended tenant, and one the rate refused.

The charge is given back when the commit did not make the hook durable: every result but `{:ok, env}` and, under `wal.type: dual`, `{:error, {:half, _, _}}` (the reconciler completes that hook). A duplicate is given back.

Windows are fixed, in UTC: `day` is a calendar day, `month` a calendar month, `manual` has no end and is reset through the API. A limit whose `period` changes starts a new count. Past the quota:

- `on_exceed: reject`: `429 {"error":"quota_exceeded"}` and nothing stored. `Retry-After` is the seconds to the window's end, at most 86 400, plus the tenant's own spread of 0 to 899 seconds (`:erlang.phash2(tenant, 900)`), so the senders of every capped tenant do not all come back in the second the window turns; 3 600 for `manual`.
- `on_exceed: quarantine`: the hook is held (§5) and answered `202`.

A hook that is refused or held has spent its rate token, as a hook denied on bytes after hooks has. Releasing a held hook charges nothing.

The count is exact: a charge is `:ets.update_counter/4`, compared, and undone on refusal, so concurrent charges never pass the quota.

### §3. `Ankusa.Edge.Quota`

One process per edge instance, started after the rate limiter and before the batchers and the listener. It owns three ETS tables and never sits on the request path:

- `counters`: `{{tenant, window}, hooks, bytes, warned, refused, counted_since}`, public, written by request processes. `window` is `{:day, div(now_ms, 86_400_000)}`, `{:month, year * 12 + month - 1}` or `:manual`. `counted_since` is the time in milliseconds of the charge that created the row, and nothing else writes it: the charge that finds no row creates it with `update_counter/4`'s default tuple, so the creation and its time are one step.
- `dirty`: the keys charged or refunded since the last checkpoint.
- `states`: `{{:warning | :exceeded, window}, tenants}`: how many tenants crossed each threshold in each live window. The gauges read it; nothing scans `counters` for them.

`charge/4` adds the hook and its bytes and reads the two flags in one `update_counter`. Over a cap: it undoes the charge, and the first refusal of the window (the request that wins `refused`) counts the tenant as exceeded and tells the process. Under: it marks the key dirty, and the charge that first reaches `warn_percent` of a capped dimension (and wins `warned`) counts the tenant as warned and tells the process. `refund/2` subtracts, never below zero, and deletes a row that is all zeros. A reset deletes the tenant's row, and its `q:` row in the batch of its `quota.reset` audit row, and takes the tenant out of `states`. A *count* therefore begins with a window's first charge, or the first charge after a reset (or after a refund emptied the row), and `counted_since` is what tells two counts of one window apart: a `day` or `month` quota reset mid-window, which is how a billing cycle that is not a calendar month is run, has the same `window` before and after, and a `manual` quota has no window at all.

**Durability.** Every second the process takes the dirty keys and writes their rows in one unsynced store batch; when it stops (it traps exits) and on `flush/1` it writes them synced. A stop is exact. A `kill -9` loses at most the charges of the last second, in the tenant's favour, never against it. A checkpoint that fails re-marks its keys and emits `[:ankusa, :quota, :checkpoint_failed]`.

**A crossing and its announcement are one write.** In `counters` the `warned` and `refused` columns say a threshold was *detected*; in the stored row the same two bytes say it was *settled*: announced (§9), or in need of no announcement because lifecycle events are off. The process settles a crossing in the synced batch of the event's own audit row (`Ankusa.Audit.commit/4`, with the tenant's `q:` row as its ops), and no checkpoint writes a flag that is not settled. A node killed between the two therefore announces nothing twice and loses nothing: a settled crossing loads as detected, and one that was only detected is detected again by the next charge past the threshold.

The row is `q:<tenant>` in the default column family (family `quota_usage`, sentinels `"q:"` and `<<"q:", 0xFF>>`): `<<1, period::8, id::64, counted_since::64, hooks::64, bytes::64, warned::8, refused::8>>`, `period` being `0` day, `1` month, `2` manual (`id` 0), `counted_since` in milliseconds. One row per tenant, the window last written. At boot the family is folded into `counters`; a store that cannot be read stops the process, as it stops the rate limiter. Every 60 s, in steps of 1 000 rows, rows of windows that have ended are deleted, with their `q:` row when it still names that window.

| | |
| --- | --- |
| Cap | one `counters` row per tenant per live window, about 100 bytes; a tenant has more than one only across a change of `period` |
| Sweep | every 60 s, 1 000 rows a step: ended windows, and their store rows |
| Gauge | `ankusa_quota_rows`, `ankusa_quota_tenants_warning`, `ankusa_quota_tenants_exceeded` |
| Refusal | none: a missing row is a count of zero |

### §4. The order at ingest, and what the sender sees

After verification, in `Ankusa.Edge.Ingest.admit/3`:

1. the tenant's suspension (§6);
2. routing (event type, filters): a hook no sink selects is `201 filtered`, as before;
3. `Ankusa.Edge.Fleet.admit/3`: the rate buckets, then the quota, then the fleet dedupe claim. In a fleet scope they are one store call, in that order;
4. the commit, and the quota's refund when it did not make the hook durable.

`Fleet.admit/3` answers `{:ok, claim, receipt}`, `{:duplicate, hook_id}`, `{:error, {:rate_limited, ms}}`, `{:error, {:dedupe_pending, ms}}` or `{:error, {:quota_exceeded, ms, on_exceed}}`.

| Ingest result | Status | Body |
| --- | --- | --- |
| `{:error, {:quota_exceeded, ms}}` | `429`, `Retry-After` | `{"error":"quota_exceeded"}` |
| `{:quarantined, :quota_exceeded}` | `202` | `{"status":"quarantined","reason":"quota_exceeded"}` |
| `{:quarantined, :suspended}` | `202` | `{"status":"quarantined","reason":"suspended"}` |
| `{:error, :tenant_suspended}` | `403` | `{"error":"tenant_suspended"}` |

The ingest span's outcomes gain `:quota_exceeded` and `:tenant_suspended`; a held hook is `:quarantined`.

### §5. The pen's policy class

The pen has two classes. `verification` is what it has always held, untouched: keys that lead with time, a bucket per source, a release that verifies again. `policy` is new: verified hooks held for a tenant, with the reason `quota_exceeded` or `suspended`.

**Keys**, in the `quarantine` column family: the summary at `<<?h, tenant, 0, received_at::64, id>>` and the envelope at `<<?g, tenant, 0, received_at::64, id>>`; family `holds`, sentinels `<<?h>>` and `<<?h, 0xFF>>`. A tenant's holds are one contiguous range, oldest first. The values are the verification class's: a summary term (`id`, `source_id`, `tenant_id`, `received_at`, `reason`, `size`) and `Envelope.to_binary/1` of the envelope after the stored-header policy, which carries the verification it passed, its `dedupe_key` and its `event_type`.

**Bounds.** The two classes share the pen's process and its disk write, and nothing else. `quarantine.max_bytes` stays the verification class's alone; the policy class has its own ceiling, `quarantine.hold_total_bytes`. Tenants past their quotas cannot take the room a bad secret rotation needs, and a forged flood cannot take theirs.

A policy hold is refused, in this order, by:

1. **the tenant's share**: `hold.max_hooks` and `hold.max_bytes`. A hook bigger than `max_bytes` on its own is admitted when the tenant holds nothing, as in the batchers.
2. **the tenant's write bucket**: `hold.burst` holds back to back, refilled `hold.rate` a second (GCRA, one row keyed `{:hold, tenant}` in the pen's bucket table). A tenant that floods past its quota writes to the pen at that rate and no faster, whatever its `rate` is.
3. **the class's ceiling**: `quarantine.hold_total_bytes` for the node.
4. **the class's waiting writes**: of the 1 000 writes that may wait for the pen's disk write, at most 500 are policy holds, so the verification class always has the other half.
5. **the pen's 1 000 waiting writes.**

Each is charged, compared and undone in the request's own process (ETS), and a refusal gives back what the steps before it took. There is no bucket per source: these hooks verified. The share is one ETS row per tenant (`{tenant, hooks, bytes, full}`), rebuilt at boot with the class's totals by one fold of the family. The one thing a held hook waits for is the pen's group commit: its store commit (ground rule 6).

A hook that cannot be held gets its reason's refusal, `429 quota_exceeded` or `403 tenant_suspended`. For a quota the `Retry-After` is the bucket's after step 2, one second after steps 4 and 5, and the quota's own (§2) after steps 1 and 3; `[:ankusa, :quota, :exceeded]` carries `action: :hold_full` after steps 1 and 3 (there is no room) and `action: :hold_limited` after steps 2, 4 and 5 (there is room, not now).

The node's keys, beside the pen's own in `quarantine`:

| Key | Values | Default |
| --- | --- | --- |
| `quarantine.hold_total_bytes` | integer ≥ 1 | `1_073_741_824` |
| `quarantine.hold_max_hooks` | integer ≥ 1 | `10_000` |
| `quarantine.hold_max_bytes` | integer ≥ 1 | `67_108_864` |
| `quarantine.hold_rate` | number > 0 | `20` |
| `quarantine.hold_burst` | integer ≥ 1 | `100` |

A bad one fails boot with `quarantine.<key> must be a positive integer, got <term>` (`a positive number` for `hold_rate`).

| | |
| --- | --- |
| Cap | per tenant `hold.max_hooks`, `hold.max_bytes` and the write bucket; for the node `quarantine.hold_total_bytes` and 500 waiting writes. The share table has one row per tenant that holds something; a bucket row lives until the pen's 60 s sweep finds it full again |
| Sweep | hourly: entries older than the tenant's `hold.days` |
| Gauge | `ankusa_quarantine_held_hooks`, `ankusa_quarantine_held_bytes`, `ankusa_quarantine_held_tenants`, `ankusa_quarantine_hold_total_bytes` |
| Refusal | the reason's own (`429 quota_exceeded`, `403 tenant_suspended`) |

**Reading and purging.** `GET` and `DELETE /v1/quarantine` take `class` (`verification`, the default, so every existing caller sees what it saw, or `policy`). The policy class adds `reason`; it lists tenants in name order, each newest first, and purges oldest first.

**Release.** `POST /v1/replays {"kind":"quarantine","class":"policy"}`, with the usual `tenant`, `source_id`, `id`, `since`, `until`, `rate`, `max_lag_ms`, `job_id`, and `reason`. Nothing is verified again. The hook's current source decides its sinks, filters and lanes; the hook keeps its `id`, `dedupe_key` and `event_type`; the commit, the pen deletes and the job's cursor are one synced batch through the queue writer; every delivery carries the job's id as `replay_id`. A hook whose source is gone stays held and is counted skipped. A hook no sink selects, and a duplicate of one already accepted, leave the pen and are counted skipped. Like every replay it takes only the dispatch capacity live traffic leaves.

**Expiry.** Hourly, for each tenant with holds: entries older than `hold.days` of the tenant's limit *as it is now* are deleted in audited batches (`quarantine.retention`), except those a live policy-class replay job can still reach.

**Per node.** The pen is this node's. In a fleet each node holds what it answered `202` for, a tenant's share is per node, and a release is one job per node with one `job_id` (`docker-entrypoint replay --kind quarantine --filter class=policy,tenant=<t>`).

`wal.type: none` cannot release, so `on_exceed: quarantine` and a suspension with `mode: quarantine` are refused there, at boot and at the admin API.

### §6. Suspension

`PUT /v1/tenants/{tenant}/suspension {"mode": "reject" | "quarantine", "reason": "<up to 256 bytes>"}` suspends a tenant; `DELETE` resumes it. Both need `tenants:write` and `tenant:*`: a tenant's own token cannot lift it.

- `reject`: every hook of the tenant is `403 tenant_suspended`.
- `quarantine`: a verified hook is held in the tenant's share with the reason `suspended`, and `403` when it cannot be held. A hook accepted flagged is always `403`: it did not verify, so it is never held.

It is checked after verification, so a forged request learns nothing and fills nothing, and before routing, rate and quota, so a suspended tenant's hooks spend no budget. It does not touch hooks already accepted: dispatch goes on. The request path reads it from one ETS row per suspended tenant.

A suspension is `{mode, reason, since, revision}`. `revision` orders a tenant's suspension writes (set, change, lift) and is what their events carry (§9): every write takes a number higher than the tenant's last. On one node it is the write's time in milliseconds, or the last revision plus one when the clock has not moved past it; in a fleet it is the store's version of the write (§10), which starts from the store's clock, so the numbers keep rising when a deployment moves from one to the other.

### §7. What is stored, and the rollback boundary

An override is two rows, written in the audited batch of its change:

- `r:<tenant>`: the rate keys (`rate`, `burst`, `bytes_per_second`, `burst_bytes`, `max_body_bytes`, `max_queue`, `max_queue_bytes`), exactly what 0.8 writes and reads.
- `p:<tenant>` (family `tenant_policy`, sentinels `"p:"` and `<<"p:", 0xFF>>`): a JSON object with any of `quota`, `hold` and `suspension`; absent when it would be empty. A tenant that is only suspended has this row and no `r:` row.

The four new families are `quota_usage` (`q:`), `tenant_policy` (`p:`), `holds` (`?h` in the quarantine column family) and the unscanned `?g` beside it. The store format stays 8.

**Rollback.** A 0.8 node that opens this store reads every override's rate keys as before and ignores the rest: no quota and no suspension is enforced, and held hooks are neither released nor expired while it runs. 0.8 never scans their keys, so they count against nothing there, and nothing is deleted. Upgrading again restores all of it. A quota's count restarts from what its last checkpoint held.

### §8. The control plane

| Route | Scope | Audit action |
| --- | --- | --- |
| `PUT /v1/tenants/{tenant}/rate-limit` (the body gains `quota` and `hold`) | `rate_limits:write` + `tenant:<tenant>` | `rate_limit.put` |
| `POST /v1/tenants/{tenant}/quota/reset` | `rate_limits:write` + `tenant:<tenant>` | `quota.reset` |
| `GET /v1/tenants/{tenant}/usage` | `rate_limits:read` + `tenant:<tenant>` | none |
| `PUT`, `DELETE /v1/tenants/{tenant}/suspension` | `tenants:write` + `tenant:*` | `tenant.suspend`, `tenant.resume` |
| `GET`, `DELETE /v1/quarantine?class=policy` | `quarantine:read` / `quarantine:write`, filtered by tenant | `quarantine.purge` |
| `POST /v1/replays` with `kind: quarantine`, `class: policy` | `replays:write` + `quarantine:write`, filtered by tenant | `replay.create` |
| `GET /v1/rate-limits?limit=&cursor=` | `rate_limits:read`, filtered by tenant | none |
| `PUT /v1/rate-limits` (at most 1 000 tenants) | `rate_limits:write` + `tenant:*` | `rate_limit.bulk`, one row |

A write that changes nothing writes no row and resets no bucket.

The usage read:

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

`quota` is `null` for a limit without one; `state` is `ok`, `warning` (a capped dimension at or past `warn_percent`) or `exceeded` (one at its cap); `resets_at` is `null` for `manual`; `scope` is `node` or `fleet`, with `"degraded": true` beside it when a fleet's store could not answer and the node's own count is shown. `held` is this node's.

### §9. Telemetry, metrics and events

| Event | Measurements | Metadata | Metric |
| --- | --- | --- | --- |
| `[:ankusa, :quota, :exceeded]` | none | `:instance`, `:tenant_id`, `:source_id`, `:action` (`:rejected`, `:quarantined`, `:hold_full`, `:hold_limited`) | `ankusa_quota_exceeded_total{tenant_id, action}`, under the cardinality policy |
| `[:ankusa, :quota, :state]` | `:warning`, `:exceeded`, `:rows` | `:instance` | `ankusa_quota_tenants_warning`, `ankusa_quota_tenants_exceeded`, `ankusa_quota_rows` |
| `[:ankusa, :quota, :checkpoint_failed]` | `:rows` | `:instance` | `ankusa_quota_checkpoint_failures_total` |
| `[:ankusa, :quarantine, :state]` | also `:max_bytes`, `:held_hooks`, `:held_bytes`, `:held_tenants`, `:hold_total_bytes` | `:instance` | `ankusa_quarantine_max_bytes`, `ankusa_quarantine_held_hooks`, `ankusa_quarantine_held_bytes`, `ankusa_quarantine_held_tenants`, `ankusa_quarantine_hold_total_bytes` |
| `[:ankusa, :suspension, :state]` | `:tenants` | `:instance` | `ankusa_tenants_suspended` |
| `[:ankusa, :fleet, :fallback]` | none | `:kind` also `:quota` | `ankusa_fleet_fallback_total{kind}` |
| `[:ankusa, :fleet, :degraded]` | `:degraded` | `:kind` also `:policy` | `ankusa_fleet_limiter_degraded{kind}` |

No per-tenant gauge is added: per-tenant detail is the usage read and the policed counter.

Lifecycle events, delivered to `lifecycle.sinks` like every other, with the tenant as `subject`. The three threshold events are audit rows the node writes itself (`Context.system/0`), and only when lifecycle events are on; the two suspension events ride on the audit row of the suspension write:

| Type | Audit action | When | `data` |
| --- | --- | --- | --- |
| `io.ankusa.tenant.quota_warning` | `tenant.quota_warning` | the charge that first reaches `warn_percent` in a window | `tenant`, `period`, `window_start`, `resets_at`, `counted_since` (when this count began: the window's first charge, or the first charge after a reset), `hooks` and `bytes` (each `{limit, used}` or `null`), `warn_percent`, `on_exceed` |
| `io.ankusa.tenant.quota_exceeded` | `tenant.quota_exceeded` | the first hook past the quota in a window | the same |
| `io.ankusa.tenant.hold_full` | `tenant.hold_full` | the first hook the tenant's share refuses since it last had room | `tenant`, `held` (`{hooks, bytes}`), `max_hooks`, `max_bytes` |
| `io.ankusa.tenant.suspended` | `tenant.suspend` | a suspension is set or changed | `tenant`, `mode`, `reason`, `since`; the event's `revision` is the write's |
| `io.ankusa.tenant.resumed` | `tenant.resume` | a suspension is lifted | `tenant`; the event's `revision` is the lift's |

**How often.** In node scope a quota crossing is announced exactly once per count per node: the event's audit row and the `q:` row that settles the crossing are one synced batch (§3). In fleet scope the store hands a crossing to one node under a 30 s lease, and that node confirms it once its audit row is committed (§10); a node that dies in between leaves the crossing to the next charge past the threshold, on any node. A fleet therefore announces at least once, and twice only when a confirmation was lost. A receiver dedupes `quota_warning` and `quota_exceeded` on `subject`, `type` and `data.counted_since`: the time the count began, so two announcements of one count are one, and the announcement after a quota reset is a new one even when the window is the same one (a `day` or `month` quota reset mid-window, or a `manual` quota, which has no window). `data.window_start` is not a key for that reason. `hold_full` is a level, not a count: it is announced each time a tenant's share on a node goes from having room to refusing, and again after a restart of a node whose share is still full.

**In what order.** One node's events arrive in its commit order (`sequence`). A fleet's suspension writes are announced by the node each was made through, so `suspended` and `resumed` for one tenant can come from two publishers and arrive in either order. Both carry `revision`, the extension attribute source and route events carry: a receiver keeps the highest it has seen per `subject` and ignores a lower one. `time` is when the write committed.

### §10. Fleets

**The quota** follows `rate_limits.scope`. Under `fleet` it is counted in `fleet.store`, inside the hook's one call: the key `<ns>:qt:{<tenant>}:<window>` is a hash of `h` (hooks), `b` (bytes), `c` (when the count began: the store's clock in milliseconds, written once by the hit that creates the key), `w` (the warning's announcement) and `x` (the refusal's), with the tenant's hash tag so the script stays valid on a cluster. It expires after 2 days (`day`) or 32 days (`month`); a `manual` key lives until its reset, and a reset deletes the key, so the next hit begins a new count with a new `c`. A hook that is a duplicate or in flight elsewhere spends nothing. `w` and `x` are absent until their threshold is crossed, then a lease (a deadline 30 s ahead on the store's clock) held by the node whose charge crossed it, then `1` once that node has confirmed that its announcement is committed (`quota_announced`); a lease that runs out is taken by the next charge past the threshold, from any node. A store that cannot answer inside `fleet.timeout_ms` is answered from the node's own counter, which under fleet scope holds only what the node admitted alone: N nodes then admit up to N × the quota until the store is back (`ankusa_fleet_fallback_total{kind="quota"}`, `ankusa_fleet_limiter_degraded`). The usage read and the reset go to the store.

**Overrides and suspensions** follow a new key, `rate_limits.overrides` (`node`, the default, or `fleet`; not reloadable). Under `fleet` they live in `fleet.store` as one record per tenant, `{"limit": …, "suspension": …}`, in four keys that share a hash tag:

| Key | What |
| --- | --- |
| `<ns>:{policy}:h` | hash: tenant → record |
| `<ns>:{policy}:v` | the version counter. Created at the store's clock in milliseconds and only ever incremented, one step per changed tenant: every change has a version of its own, and a counter that had to be created again starts above every version handed out before |
| `<ns>:{policy}:log` | sorted set: tenant → the version of its last change. One member per tenant, so it is bounded by the number of tenants; it is read in pages by version, which no two members share |
| `<ns>:{policy}:id` | a random id, created with the counter: a node that meets another id knows the store lost its data |

A write on any node is one script and an audit row on that node (a dual write, `Ankusa.Audit.record/4`); a suspension write's version is its `revision` (§6). Every node mirrors the records into the ETS tables it already reads on the request path and keeps the mirror in its own `r:` and `p:` rows as a cache. Every second it reads the changes above the version it has, page after page of 1 000 until a page comes back short, so a burst of bulk writes arrives whole. A node that boots without the store serves what it last knew and says so (`ankusa_fleet_limiter_degraded{kind="policy"}`); its first load runs before its listener starts, bounded at 10 s.

**A write is conditional on what its node has read.** `policy_put_many/3` takes entries `{tenant, record | nil, expected}`. `expected` is a store version: the version the node's mirror is current to (`Ankusa.Edge.PolicySync.version/1`) or, when higher, the version the store gave this node's own last write to the tenant, or answered it in a conflict, in the last minute (`0` for none). The script checks every entry before it writes any: the tenant's last change in the store, the score of its member of `<ns>:{policy}:log` (a write and a delete both set it, an erase removes it, and no member counts as 0), must not be above `expected`. A tenant the node holds no record of takes the same rule, so a record or a delete another node made after this node's mirror is a conflict, and so is a create that raced a create. If any entry fails, nothing is written and no version is taken, and the answer is `{:conflict, [{tenant, record | nil, version}]}`: each conflicting tenant with the record the store holds (`nil` for a deleted one) and the version of its last change. A write that passes is what it was: one `INCRBY`, one version per entry.

A node that has not loaded the store (`PolicySync.version/1` is `:error`) cannot say what its copy is current to and writes nothing: `503 store_unavailable`, as when the store is down. On a conflict the node applies the answered records as it applies a read of the changes (a tenant whose limit changed has its buckets reset), runs the whole operation again from its first line against what it now has, with `expected` of each conflicting tenant raised to its answered version, and tries once more (the node records an answered version as it records its own writes, so the raise needs no extra argument and a page of changes read before the conflict cannot put an older record back); a `PUT` that is by then the limit in force is a no-op and writes no audit row. A second conflict changes nothing on any node, writes no audit row, and answers `409 policy_conflict` with `{"error": "policy_conflict", "tenants": […], "message": "…"}`, `tenants` sorted. A bulk `PUT /v1/rate-limits` is all or nothing: one tenant's conflict retries, and then refuses, the whole batch. The answer is safe to repeat.

**A node writes only what it has read whole.** A tenant's record is written whole from the node's copy, so any part of the stored record that the node did not take would be dropped by the write. A node therefore marks a tenant *unreadable* when a record it reads from the store (a page of the changes, the boot load, or a conflict's answer) has a part it cannot take: a limit it cannot parse or that its configuration cannot hold (`quota.on_exceed: quarantine` on `wal: none`), a suspension it cannot parse or that carries a key other than `mode`, `reason`, `since` and `revision` (a mode or field of a later release), a key other than `limit` and `suspension`, or a record that is not a JSON object. It applies the parts it can, as before, and what it enforces does not change; only its writes do. A write for a marked tenant (a limit or a suspension put or deleted, alone or in a bulk write) is refused before the store is called: `409 policy_unreadable`, naming the tenants, with nothing written, no audit row, and no retry, because repeating the call on the same node cannot help; the write has to go to a node that reads the record (a later release, or for a limit its configuration cannot hold, one with `wal.type` `disk` or `dual`), or this node has to be upgraded or reconfigured. A bulk write is all or nothing, and a conflict whose answered record is unreadable here ends in this refusal, not in `policy_conflict`. The mark is held in the node's memory, one entry per such tenant, at the version of the record that set it. A later read of the tenant at that version or above that takes whole (a rewritten record, a deleted or erased one) clears it, a read below it changes nothing, and a record the node skips as older than its own write neither sets nor clears it. The boot load reads every record, so a restart finds the same marks. A tenant's erase deletes the record whole, so it is not refused, and it drops the mark on the node that runs it.

A node remembers the store's id with its version. A node that has never followed this store (the key was just switched from `node`, or the store came back empty) first offers its own rows, where the store has none, in calls of at most 1 000 tenants, and only then loads: a deployment that turns the key on keeps its overrides, and a store that lost its data is filled again from the nodes' caches instead of emptying them. With the id it knows, a node's boot load also drops what the store no longer holds. A tenant's erase removes its record and its log member (`policy_forget`), so the store keeps no trace of it; each node drops its own copy when it runs the erase.

A suspension write that its node did not see finish (it died between the store's answer and its audit row) is settled as source and route changes are (`Ankusa.Lifecycle.reconcile/2`), from the tenant's present suspension, once the node has loaded the store: applied, it is announced; not applied, it is not; and when somebody changed it meanwhile, what is there now is announced, as `suspended` or `resumed`.

The pen is not shared (§5).

## Consequences

- A tenant with a quota costs each of its hooks one `update_counter` and one ETS insert more; a tenant without one costs nothing more. Nothing is added to the ack path.
- A quota survives a restart exactly and a `kill -9` to within a second, in the tenant's favour.
- Holding is per node: a fleet's usage of the pen for one tenant is the sum of its nodes', and its share is per node.
- The pen can hold `quarantine.max_bytes` plus `quarantine.hold_total_bytes` on a node's disk: 2 GiB at the defaults, where 0.8 held 1 GiB.
- A held hook was answered `2xx`, so the policy class is a promise with a ceiling: past a tenant's share, its write bucket or the node's ceiling a hook is refused with its reason's answer, and the sender's retry is what brings it back.
- A fleet whose store is down admits up to N × a quota, and its nodes serve cached overrides. Both are visible and neither refuses a hook.
- A fleet store that loses its data is filled again from the nodes' caches, never the other way round; an override deleted just before the loss can come back from a node that had not seen the deletion.
- A fleet announces a quota crossing at least once, and orders its suspension events by `revision`, not by arrival (§9).
- Two nodes that write one tenant within the sync window no longer undo each other: the later write is applied over the earlier one when it can be and refused with `409 policy_conflict` when it cannot, so a suspension is not lost to a limit written elsewhere that its node can read (§10, a node writes only what it has read whole). A control plane that sends one tenant's writes to several nodes must repeat a `409`. A node that has not loaded the store refuses writes. The callback's entries gained a third element; the policy callbacks are `[Unreleased]`, so no released store breaks.
- A rolling upgrade that adds a part to a tenant's record is safe for the tenants that upgraded nodes write: a node that cannot read a record refuses to write the tenant, `409 policy_unreadable`, instead of writing back its own copy and dropping what it could not read. Until every node is upgraded, those tenants' writes have to go to an upgraded node. A `wal: none` node cannot hold a limit with `quota.on_exceed: quarantine` and refuses writes for tenants that have one, where before it took the quota out of the stored record; an upgrade does not help it, `wal.type` `disk` or `dual` does.
- `GET /v1/rate-limits` is paged (1 000 entries by default): a caller that ignored `next_cursor` sees the first page only.
- A rollback to 0.8 keeps rate limits and stops enforcing quotas and suspensions (§7).
- Later work must keep: the charge after verification; nothing unverified ever held in the policy class; the two classes' separate ceilings and the write bucket per tenant; no per-tenant scan on the request path or behind a gauge; the `r:` row readable by 0.8.

## Proof

- `packages/ankusa/bench/tenant_policy_drill.exs`, one case per decision, each over the real routers: `quota_engine` (§2, §3), `quota_reject`, `quota_override` and `quota_reset` (§1, §2, §4, §7), `hold_limit` (§1), `hold_shelf`, `hold_admin`, `hold_release`, `quota_quarantine` and `hold_isolation` (§5), `suspension` (§6), `usage` and `limits_bulk` (§8), `lifecycle_quota` (§3, §9), `policy_sync` and `policy_reconcile` (§10).
- `packages/ankusa/bench/hold_isolation_bench.exs`: a tenant flooding the policy class at 99:1 costs the verification class no refusal and at most 2× its p99 (§5, ground rule 4).
- `packages/ankusa/bench/quota_bench.exs`: a charge's cost is flat from 10³ to 10⁵ tenants, and concurrent charges never pass a quota.
- `packages/ankusa_redis/bench/quota_store_drill.exs`, `fleet_quota_drill.exs` and `fleet_policy_drill.exs`: §10 against a real Redis.
- `packages/ankusa/bench/tenant_drill/case_policy_cas.exs` and `case_policy_cas_retry.exs`: the rule and the retry over the real routers and a stub store (§10).
- `packages/ankusa_redis/test/ankusa/rate_limiter/store/redis_test.exs` (`fleet policy`): the script's check, all or nothing, against a real Redis; `packages/ankusa_redis/bench/fleet_policy_drill.exs`: two nodes racing a suspension and a limit write.
- `test/ankusa/tenant_test.exs`, `erase leaves no trace`: an erase removes the tenant's quota count, policy row, holds and suspension.
- `test/ankusa/edge_rate_limit_test.exs`: an override written with a quota leaves an `r:` row that 0.8's parser accepts (§7).
- `examples/tenant-quotas/run.sh`: the whole story over HTTP, two nodes and one Redis.
- `packages/ankusa/bench/tenant_drill/case_policy_unreadable.exs`: the marks, the refusal, the clearing and the erase over the real routers and a stub store (§10); `packages/ankusa_redis/bench/fleet_policy_drill.exs`: a record with a key this release does not know, written to a real Redis, survives a limit write.
