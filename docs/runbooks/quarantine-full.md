# The quarantine pen is filling, or full and refusing hooks

Alerts: `AnkusaQuarantineNearFull`, `AnkusaQuarantineRefusing`

## Symptom

`AnkusaQuarantineNearFull`: for 15 minutes the pen has held more than 80 % of `quarantine.max_bytes` (1 GiB by default). Nothing is refused yet. The pen holds the hooks that failed verification on a source with `on_verify_failure: quarantine`, answered `202` and kept until they are released or purged ([delivery](../delivery.md#quarantine)).

`AnkusaQuarantineRefusing`: the pen is at its cap and has been refusing hooks for 5 minutes. Every hook that fails verification on a quarantining source, whichever source or tenant sent it, is answered `503 quarantine_full` with `Retry-After: 60` and nothing is stored. Providers retry. A real hook sent during a bad secret rotation is then kept only if a retry arrives after you made room or fixed the secret. A full pen never evicts an entry it already answered `202` for. Hooks that verify are not affected.

The pen is per node: each node of a fleet has its own, and the alert names the node.

## Metric

- `ankusa_quarantine_bytes / ankusa_quarantine_max_bytes`: how full the pen is. Both are gauges read from counters every `admin.gauge_interval_ms`; the cap is `quarantine.max_bytes` as configured.
- `ankusa_quarantine_entries`: how many hooks that is. A few large bodies and a flood of small ones need different purges.
- `ankusa_quarantine_full_total`, by `source_id` and `tenant_id` (at `metrics.detail: source`; `tenant` keeps the tenant only): who is being refused.
- `ankusa_verify_failures_total` by source: where the failures come from. One source with a sudden rise means a forged flood or a secret that changed on one side only.
- `ankusa_quarantine_rate_limited_total`: a different refusal, `429 quarantine_rate_limited`. It means one source spent its bucket (`quarantine.burst`, `quarantine.rate`), which caps how fast that source can fill the pen.
- `ankusa_quarantine_pruned_total`: what the hourly retention sweep deletes (entries older than `quarantine.retention_days`, 14). A pen that fills faster than retention empties it stays full.
- `ankusa_quarantine_pending`: writes waiting for the pen's disk write. Past 1 000 the answer is `503 overload`, which is the [ack-slo](ack-slo.md) page, not this one.

## Action

Work through these in order. Raising the cap is the last step, never the first.

1. See whose hooks fill the pen: `GET /v1/quarantine?limit=100` on the node's admin API (scope `quarantine:read`). It lists the newest entries first, without bodies, each with its `source_id`, `tenant_id`, `reason` and `size`; `tenant=<id>` narrows it to one tenant.
2. A forged flood on one source (many entries, one source, a signature that never verified): purge it with `DELETE /v1/quarantine?source_id=<id>` (scope `quarantine:write`). It deletes oldest first, `limit` per call (default 1 000, at most 10 000), and answers `{"deleted", "bytes", "more"}`. Repeat while `deleted` equals `limit` or `more` is `true`. Each call frees its bytes against the cap at once and writes one `quarantine.purge` audit row.
3. A bad secret rotation (real hooks from a provider whose secret changed): fix the source's secret first, with a window so both secrets verify while the provider switches: `secret: [new, old]`. A static source's secret is reloadable ([configuration](../configuration.md#reloading-the-config)). Then release what was held: `POST /v1/replays {"kind":"quarantine","source_id":"<id>"}` (scopes `replays:write` and `quarantine:write`). The job verifies each entry again against the current secret, delivers those that pass with their original id, and leaves those that still fail in the pen, counted `skipped`. It runs on the node that holds the pen, which needs the `:edge` and `:dispatch` roles.
4. Only when the pen is full of hooks you mean to keep, raise `quarantine.max_bytes`. It is read at boot, so it needs a restart, and the data volume must have room for it ([disk-full](disk-full.md)). A shorter `quarantine.retention_days` empties the pen sooner, but it also deletes hooks nobody has released yet.

## Verification

- `ankusa_quarantine_bytes / ankusa_quarantine_max_bytes` is below 0.8 and falling or flat.
- `rate(ankusa_quarantine_full_total[5m])` is 0 on the node.
- A forged probe hook to a quarantining source is answered `202` again, not `503 quarantine_full`.
- A release job is `done` in `GET /v1/replays/{id}`, and its `moved` count is what reached the sinks.
