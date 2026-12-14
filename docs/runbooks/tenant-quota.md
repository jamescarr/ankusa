# A tenant's hooks past its quota cannot be held, held hooks near the node's ceiling, or quota counts are not reaching the disk

Alerts: `AnkusaTenantHoldFull`, `AnkusaHoldsNearFull`, `AnkusaQuotaCheckpointFailing`

## Symptom

`AnkusaTenantHoldFull`: for 10 minutes a tenant whose quota says `on_exceed: quarantine` has had hooks past its quota refused with `429 quota_exceeded` and the quota's `Retry-After`, because there was no room to hold them ([past the quota](../multi-tenancy.md#past-the-quota-refuse-or-hold)). Either the tenant's own share is full (its limit's `hold.max_hooks` and `hold.max_bytes`, else the node's `quarantine.hold_max_hooks` and `quarantine.hold_max_bytes`: 10 000 hooks, 64 MiB), or the node's ceiling for every tenant's holds is (`quarantine.hold_total_bytes`). The tenant's plan promises to keep these hooks, and right now it does not: a hook is kept only if its sender retries after room was made. Nothing already held is lost.

`AnkusaHoldsNearFull`: for 15 minutes the hooks held for tenants (past their quota, or while suspended with `mode: quarantine`) have taken more than 80 % of `quarantine.hold_total_bytes` (1 GiB by default). Nothing is refused for it yet. At the ceiling every hold on the node is refused, whatever room a tenant's own share has: a hook past a quota gets `429 quota_exceeded`, one from a suspended tenant `403 tenant_suspended`. The hooks that failed verification have a cap of their own (`quarantine.max_bytes`, the [quarantine-full](quarantine-full.md) page) and are not affected.

`AnkusaQuotaCheckpointFailing`: for 5 minutes the node has failed to write its tenants' quota counts to its store. The counts are kept in memory and written every second; a checkpoint that fails keeps its rows to write and the next one tries again. Quotas are still enforced, from memory. What is at stake is a restart: the node comes back with the counts it last wrote, so the tenants get back what they used since, in their favour.

The pen, the shares and the quota counts (without `rate_limits.scope: fleet`) are per node, and each alert names the node.

## Metric

- `sum by (tenant_id) (rate(ankusa_quota_exceeded_total{action="hold_full"}[5m]))`: who is refused for want of room to hold. The `tenant_id` label is present at `metrics.detail: tenant` (the default) and `source`; at `none` the alert is per node.
- `ankusa_quota_exceeded_total` by `action`: what happens to hooks past a quota. `rejected` is `on_exceed: reject` (the plan says refuse); `quarantined` is held, answered `202`; `hold_full` is refused with no room to hold; `hold_limited` is refused with room, but not now (the tenant's write bucket, or too many holds waiting for the disk).
- `GET /v1/tenants/{tenant}/usage` (scope `rate_limits:read`) on the alerting node: `held` against `max_hooks` and `max_bytes` says whether the tenant's share is full, and `quota` what it has used ([reading a tenant's usage](../multi-tenancy.md#reading-a-tenants-usage)). A tenant refused while its `held` is below its share is refused by the node's ceiling.
- `ankusa_quarantine_held_bytes / ankusa_quarantine_hold_total_bytes`: how full the node's ceiling is; `ankusa_quarantine_held_hooks` and `ankusa_quarantine_held_tenants`: how many hooks that is, for how many tenants. All are read from counters every `admin.gauge_interval_ms`.
- `ankusa_quota_tenants_warning`, `ankusa_quota_tenants_exceeded`: how many tenants passed their quota's `warn_percent` and their quota in the current windows. They count the crossings this node detected in its own counts, not a fleet's (`rate_limits.scope: fleet`).
- `ankusa_tenants_suspended`, and `ankusa_ingest_requests_total{outcome="tenant_suspended"}`: a suspended tenant's hold that is refused is a `403`, counted there and not on `ankusa_quota_exceeded_total`, so it never raises `AnkusaTenantHoldFull`.
- `rate(ankusa_quota_checkpoint_failures_total[5m])`, and `ankusa_store_write_failures_total{class}`: why the store refuses the checkpoint's writes.

## Action

### A tenant's hooks cannot be held (`AnkusaTenantHoldFull`)

Work through these in order.

1. Read the tenant's usage: `GET /v1/tenants/{tenant}/usage` on the alerting node. If `held` is below its `max_hooks` and `max_bytes`, the tenant's share is not what is full: the node's ceiling is, and the next section applies.
2. If the tenant's plan now allows the hooks (it upgraded, or its quota was reset), release them: `POST /v1/replays {"kind":"quarantine","class":"policy","tenant":"<id>"}` (scopes `replays:write` and `quarantine:write`), on every edge node that holds some ([releasing what was held](../multi-tenancy.md#releasing-what-was-held)). They are delivered with their original ids, nothing is verified again and nothing is charged to the quota. If the plan does not allow them, purge them: `DELETE /v1/quarantine?class=policy&tenant=<id>` (scope `quarantine:write`), repeated while `deleted` equals `limit` or `more` is `true`. A purge frees the share at once; a release frees it as the job moves the hooks, paced like every replay (watch `moved` in `GET /v1/replays/{id}`).
3. Raise the tenant's `hold.max_hooks` or `hold.max_bytes` only if its plan promises a larger hold: `PUT /v1/tenants/{tenant}/rate-limit` with its whole limit (scope `rate_limits:write`), or `rate_limits.tenants.<id>.hold` in the config, which is reloadable ([configuration](../configuration.md#rate-limits)).
4. Tell the product: the tenant's hooks are being refused, not held, and its senders may give up on them. With lifecycle events on it was sent one `io.ankusa.tenant.hold_full` when the share first refused.

`action="hold_limited"` is a different refusal: the tenant has room but sends faster past its quota than its write bucket lets holds in (`hold.burst` back to back, then `hold.rate` a second; by default `quarantine.hold_burst`, 100, and `quarantine.hold_rate`, 20), or 500 holds already wait for the pen's disk write. Its `Retry-After` is the seconds until the next hold may be written, and the sender's retries bring the hooks in. Raise the tenant's `hold.rate` if its plan should hold faster, or accept the `429`s: the bucket is what keeps a tenant flooding past its quota from taking the pen's disk from everyone else.

### Held hooks near the node's ceiling (`AnkusaHoldsNearFull`)

1. See whose hooks fill it: `GET /v1/quarantine?class=policy&limit=100` on the node (scope `quarantine:read`). It lists held hooks tenant by tenant, each with its `tenant_id`, `reason` (`quota_exceeded` or `suspended`) and `size`.
2. Release or purge tenant by tenant, the largest first, as in step 2 above. `reason=suspended` on the release or the purge takes only what a suspended tenant sent.
3. What nobody releases leaves on its own once it is older than its tenant's `hold.days` (by default `quarantine.retention_days`, 14), so a ceiling that fills faster than that drains stays full.
4. Only when the ceiling is full of hooks the plans promise to keep, raise `quarantine.hold_total_bytes`. It is read at boot, so it needs a restart, and the data volume must have room for it ([disk-full](disk-full.md)).

### Quota counts are not reaching the disk (`AnkusaQuotaCheckpointFailing`)

1. It is the store refusing writes: follow [store-write-failed](store-write-failed.md). The node's other writes are most likely failing with it, and `ankusa_store_write_failures_total{class}` says why.
2. Do not restart the node to clear it. The counts are in memory and every checkpoint tries again; a restart would come back with the counts last written and give the tenants back what they used since.
3. Nothing needs doing for the hooks themselves. Under `rate_limits.scope: fleet` the fleet's counts are in `fleet.store`, not in this node's store ([fleet-limiter](fleet-limiter.md)).

## Verification

- `rate(ankusa_quota_exceeded_total{action="hold_full",tenant_id="<id>"}[5m])` is 0, and a hook past the tenant's quota is answered `202 {"status":"quarantined","reason":"quota_exceeded"}` again.
- `GET /v1/tenants/{tenant}/usage` shows `held` below the tenant's `max_hooks` and `max_bytes`.
- A release job is `done` in `GET /v1/replays/{id}`, and its `moved` count is what reached the sinks.
- `ankusa_quarantine_held_bytes / ankusa_quarantine_hold_total_bytes` is below 0.8 and falling or flat.
- `rate(ankusa_quota_checkpoint_failures_total[5m])` is 0 on the node.
