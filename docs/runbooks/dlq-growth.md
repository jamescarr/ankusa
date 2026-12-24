# The dead-letter queue is growing or full

Alerts: `AnkusaDLQGrowing`, `AnkusaDLQFull`, `AnkusaDLQTenantFull`, `AnkusaDLQOverflowFailing`

## Symptom

`AnkusaDLQGrowing`: for 15 minutes the number of dead-lettered deliveries has gone up. Deliveries are giving up after their retry horizon, or being dead-lettered at once as a permanent failure (a refused credential, a deleted source).

`AnkusaDLQFull`: the DLQ is over `queue.dlq.max_rows` or `max_bytes`, with no row whose hook is archived left to evict. New hooks are refused `503 dlq_full` with `Retry-After: 60`: an acked hook is never deleted to make room.

`AnkusaDLQTenantFull`: for 10 minutes at least one tenant has been over its share of the DLQ (`queue.dlq.max_rows_per_tenant` or `max_bytes_per_tenant`) with nothing more evicted for it. Its hooks, and only its, are refused `503 dlq_tenant_full` with `Retry-After: 60`; every other tenant still gets `201`, and `ankusa_dlq_full` stays 0. The summary says how many tenants are refused. `AnkusaDLQGrowing` usually comes first.

`AnkusaDLQOverflowFailing`: for 15 minutes the overflow sink (`queue.dlq.overflow_sink`) has failed to confirm the dead letters the reaper offers it: down, timing out, or refusing them. The reaper keeps ingest open over the overflow stream: a row whose hook is archived leaves without its dead letter, and a row whose hook is not archived stays. On a node that archives nothing (no `storage` role) nothing leaves, so `AnkusaDLQTenantFull` or `AnkusaDLQFull` follows.

## Metric

- `ankusa_dlq_rows`, `ankusa_dlq_bytes`, `ankusa_dlq_full` (1 while refusing hooks).
- `ankusa_dlq_tenants_full`: how many tenants are over their share and refused, the series `AnkusaDLQTenantFull` reads; `ankusa_ingest_requests_total{outcome="dlq_tenant_full"}` (with `tenant_id` from `metrics.detail: tenant`) names them, and the log has one warning per tenant as it enters the set.
- `ankusa_dispatch_dead_lettered_total{sink}`: which sink is giving up; `ankusa_dispatch_config_errors_total{sink}` is the share that is a refused credential or destination.
- `ankusa_dlq_evicted_total{reason}` (with `tenant_id` from `metrics.detail: tenant`): eviction by `retention`, `max_rows`, `max_bytes`, `max_rows_per_tenant`, `max_bytes_per_tenant` or `purge`. The two share reasons rising means the reaper is evicting a tenant's own rows down to its share.
- With an overflow sink (`queue.dlq.overflow_sink`): `ankusa_dlq_overflow_total{result}`, the dead letters it confirmed (`published`) and those it did not (`failed`: down, timed out, refused); `AnkusaDLQOverflowFailing` reads the rate of `failed`. `ankusa_dlq_overflow_refused`, the rows it refused for good, not offered again for an hour. `published` on each `dlq.evict` audit row (`GET /v1/audit?action=dlq.evict`) says how many of that batch's `count` rows reached it.
- For `dlq_full`: `ankusa_queue_archive_pending` and `ankusa_archive_oldest_unarchived_age_seconds` show whether the compactor is archiving. A DLQ row is evicted only once its hook is archived and `Storage.fetch/2` finds it, so the archive stalling stalls the DLQ.
- `ankusa_compact_failures_total{stage}` and `ankusa_archive_failures_total`: the compactor failing.

## Action

1. Growth: list what is dying and why. `GET /v1/dlq` (scope `dlq:read`) gives the reason per row. Fix the cause (the sink, a credential, a deleted source), then revive the rows: `POST /v1/replays` with `{"kind":"dlq","source_id":"<id>"}` ([delivery](../delivery.md#dead-letters-and-replay)).
2. Full, archive not draining: the node needs the `storage` role and a working object store. Read `ankusa_compact_failures_total{stage="segment"}` and the log for the blob store error (credentials, bucket, network); see [storage](../storage.md). Once segments are written the reaper evicts and `dlq_full` clears itself. A node that does not archive (no `storage` role) evicts only what an overflow sink confirmed: configure `queue.dlq.overflow_sink` ([delivery](../delivery.md#the-overflow-sink)) or replay the rows. With one configured and failing, see steps 6 and 7.
3. Full, rows archived: lower the ceilings' pressure with `DELETE /v1/dlq?tenant=<id>&source_id=<id>&until=<time>&limit=<n>` (scope `dlq:write`; it runs the same archived-only eviction and answers `{deleted, bytes, unarchived, more}`), or raise `queue.dlq.max_rows` / `max_bytes`, or shorten `queue.dlq.retention_days` (30).
4. Rows that are garbage (a source that no longer exists): purge them after confirming nothing needs replaying.
5. One tenant refused at its share (`AnkusaDLQTenantFull`, `503 dlq_tenant_full`), in this order:
   1. Find the tenant and why its rows died: `ankusa_ingest_requests_total{outcome="dlq_tenant_full"}` by `tenant_id`, or the log's warning, then `GET /v1/dlq?tenant=<id>` for the reason per row. Its destination is usually failing.
   2. Fix its destination and replay its rows: `POST /v1/replays` with `{"kind":"dlq","tenant":"<id>"}`. Purge what it does not need (`DELETE /v1/dlq?tenant=<id>`; archived rows only), or, on a node that archives, wait for the compactor: the reaper evicts its archived rows down to its share.
   3. Or configure `queue.dlq.overflow_sink` ([delivery](../delivery.md#the-overflow-sink)), so the rows it evicts leave as dead letters even when their hooks are not archived.
   4. Only then raise `queue.dlq.max_rows_per_tenant` (or `max_bytes_per_tenant`): a larger share lets a failing destination keep more of the node's DLQ. A node whose hooks all belong to one tenant sets both to `max_rows` and `max_bytes`.

   The refusal clears at the first pass (every 10 s) that finds the tenant under its share.
6. Overflow sink failing (`AnkusaDLQOverflowFailing`): a pass that stalls (its round confirmed nothing and one of its failures is not a refusal the reaper remembers) logs one warning, at most one every 10 s: `[ankusa] dlq overflow sink <module> confirmed no dead letter this pass (attempts failed: <n>), first reason: <reason>`. The reason is the first failure's, the same text `GET /v1/dlq` shows for a row's reason, cut to 1 024 bytes; the line names the sink's module and never its opts. For the other attempts and the destination's view, look on the sink's side: its broker's or endpoint's log and status codes. Whatever the sink module itself logs while it delivers carries `sink`, `tenant_id` and `hook_id` under `log.format: json`. Fix the sink: its credentials, its destination, `egress` for an `Ankusa.Sink.Http`. A failing sink sees one round of at most 8 attempts every 10 s, so it is not hammered while it recovers. Meanwhile archived rows leave without their dead letter: the `dlq.evict` audit rows whose `published` is below their `count` say which batches, by their seqs and ids. Rows that are not archived stay until the sink confirms them.
7. Rows the sink refuses for good (`ankusa_dlq_overflow_refused` above 0 while `ankusa_dlq_overflow_total{result="failed"}` is flat): the sink refuses these dead letters permanently, a body it answers `413` to or a queue's size limit. The reaper offers them again only after an hour, and on a node that archives nothing they cannot leave, a purge included. It reads past them within the pass, so rows behind them that the sink accepts still leave: a tenant or the node is refused only while its share or the ceiling is made of such rows. A sink that answers `401` or `403` for every row is in this case too (`Ankusa.Sink.Http` classes both as permanent): fix its credential as in step 6; the rows it refused are offered again within the hour. Name them with `GET /v1/dlq?tenant=<id>` (the reason per row), then one of: raise the sink's `inline_max_bytes` or configure a claim store (`claim_check`) so the body travels as a claim; fix the sink's limit; replay them (`POST /v1/replays` with `{"kind":"dlq","tenant":"<id>"}`); or give the node the `storage` role, which lets them leave without their dead letter once archived. A tenant whose whole share is such rows stays refused until one of these; no other tenant is.

## Verification

- `ankusa_dlq_full` is 0 and `ankusa_dlq_rows` is flat or falling; `delta(ankusa_dlq_rows[1h]) > 0` no longer holds.
- Ingest answers `201` again for a probe hook (no `503 dlq_full`); `ankusa_ingest_requests_total{outcome="dlq_full"}` stops rising.
- For one tenant: `ankusa_dlq_tenants_full` falls back to 0, `ankusa_ingest_requests_total{outcome="dlq_tenant_full"}` stops rising, and the tenant's probe hook gets `201`; `AnkusaDLQTenantFull` resolves.
- For a failing overflow sink: `rate(ankusa_dlq_overflow_total{result="failed"}[5m])` is 0 and `published` moves; the newest `dlq.evict` audit rows have `published` equal to `count`; `AnkusaDLQOverflowFailing` resolves.
- For refused rows: `ankusa_dlq_overflow_refused` falls to 0 within the hour, and those rows are out of `GET /v1/dlq?tenant=<id>` (published, replayed or evicted).
- A replayed row is delivered: `GET /v1/replays/{id}` shows it finished, and the sink's delivery counter moves.
