# ADR 0009: A tenant's share of the dead-letter queue, and an overflow sink

- Status: accepted, 2026-12-22
- Plan: epic #367 of `jamescarr/ankusa`; implemented by its issues `DLQ-1` to `DLQ-4`
- Store format: unchanged (8). No new key family and no persisted state; one ETS table
- Builds on: [ADR 0001](0001-tenant-key-layout.md) (the tenant ordinal, the `?X` index, the per-tenant counters)
- Amended: 2026-12-23, issue #385 of `jamescarr/ankusa`: §3, a round of refusals the reaper remembers does not stall the pass; §1, the shares step reads past a chunk the overflow sink refused

## Context

The dead-letter queue is the set of dead delivery rows in the node's store. `Ankusa.Queue.DlqReaper` bounds it with `queue.dlq` (30 days, 10 000 000 rows, 50 GiB) and evicts a row only when its hook is archived and the catalogue can find it; a DLQ over a ceiling with nothing it may evict refuses new hooks with `503 dlq_full`. An acked hook is never deleted to make room. That holds, and three things around it do not:

1. **The ceilings are the node's.** One tenant whose destination is dead can fill the DLQ, and the `503` then answers every tenant's provider. Ground rule 4 asks for a cap per tenant on whatever tenants share.
2. **An evicted row takes its failure with it.** The archive keeps the hook. The sink it died for, the reason, the class and the attempts survive only as a range of ids in a `dlq.evict` audit row.
3. **A node that does not archive cannot evict.** Without the `:storage` role the writer adds no archive obligation and nothing is archived, so no dead row ever passes the test. At a ceiling such a node refuses hooks until an operator replays; `DELETE /v1/dlq` runs the same test and deletes nothing.

## Decision

### §1. A tenant's share

`queue.dlq.max_rows_per_tenant` (default 3 000 000) and `queue.dlq.max_bytes_per_tenant` (default 16 106 127 360) cap one tenant's dead rows and their stored bytes on this node. Integers of at least 1, each at most the node's ceiling of its kind (boot refuses a larger one). The defaults are 30 % of the node's, the ratio `dedupe.max_entries_per_tenant` has to `dedupe.max_entries`. They are compared with the tenant's own `dead` and `dead_bytes` counters (ADR 0001 §4). Hooks with no tenant are the tenant `default`'s, which has a share like any other: a node whose hooks all belong to one tenant sets both keys to the node's ceilings to keep what 0.8 did.

**The pass.** Every 10 s, in this order: tenants over a share, the node's ceilings, rows past `retention_days`. The first two decide whether a hook is refused and the third only tidies, so they go first. (Until now retention went first, and its walk spends a chunk on every 500 rows it passes that may not go: on a node that archives nothing, an aged backlog of 20 000 rows took the pass's budget before a ceiling was looked at.) The three share the pass's budget of 40 chunks of 500 rows and, with an overflow sink, its 30 s of publishing (§3): shares and ceilings may spend three quarters of each between them, and retention always has the last quarter, plus whatever they left. In the shares step the tenants take turns, one chunk each a round, so a tenant a few rows over is under after the first round however far over another one is. For a tenant over a share the reaper evicts that tenant's oldest dead rows, read from its own index (`?X`), until it is under or no row is left that may go (§3); a turn whose chunk evicted nothing, because the overflow sink refused its rows for good, is followed by one that reads the rows after it, while the sink may still be offered rows. The reasons in the audit row and in `ankusa_dlq_evicted_total` are `max_rows_per_tenant` and `max_bytes_per_tenant`.

**When the next pass runs.** After 100 ms when the pass has more to do, evicted something and did not stall (§3); after the 10 s otherwise, a pass that spent its budget on rows that may not go included. (Until now such a pass ran again after 100 ms: a node over a ceiling with more than 20 000 rows that may not go rescanned them ten times a second.)

**Which tenants a pass looks at.** Never all of them. A pass examines the tenants it found over a share before (a set of at most 10 000 ordinals, in memory), then the next 1 000 ordinals that have dead rows, from a cursor that walks the `?X` index with one seek per tenant and wraps at its end. One read of two counters per tenant examined. A tenant over its share is therefore seen within (tenants with dead rows ÷ 1 000) passes: by the next pass on a node where a thousand tenants have dead letters, in under two minutes where ten thousand do. Nothing is persisted: after a restart the walk starts over.

**The refusal.** A tenant that is still over a share when the shares step ends is *full*, whether the step ran out of rows that may go or out of budget: fullness is read from the counters, not from what the pass managed to evict. Its name is in an ETS set the reaper owns, and ingest answers that tenant's new hooks `503` with `{"error":"dlq_tenant_full"}` and `Retry-After: 60`, at the point where it answers `dlq_full` (after verification, before the commit; one `:ets.member/2`, no call to a process). It leaves the set at the first pass that finds it under. The set holds at most 10 000 names: a tenant that does not fit keeps being admitted, and the node's own ceilings bound the DLQ then. While the reaper is restarting the set is gone and nobody is full. `ankusa_dlq_tenants_full` is the set's size. The refusals count as `outcome="dlq_tenant_full"` on `ankusa_ingest_requests_total`, which is not in the ack SLO's error set: it is one tenant's share, as `dedupe_quota` is.

`503 dlq_full` keeps its meaning: the node's DLQ is over a node ceiling with nothing it may evict.

### §2. A dead letter on the wire

A dead letter is the hook it is about, published as any delivery of that hook is, plus what the delivery died with. The queue message (`Ankusa.Sink.Message`, `v: 1`) gains one additive field, present only on a dead letter:

```json
"dead_letter": {"sink": 0, "error_class": "permanent", "reason": "{:sink, Ankusa.Sink.Http, {:status, 410}}", "attempts": 3, "dead_lettered_at": 1737500000000}
```

| Field | What |
| --- | --- |
| `sink` | the index of the sink in its source's list, as `GET /v1/dlq` reports it |
| `error_class` | `"permanent"`, `"throttled"`, `"transient"`, or `null` for a row written before rows carried a class |
| `reason` | the row's error text, as `GET /v1/dlq` returns it, cut to 1 024 bytes on a character boundary |
| `attempts` | the row's attempt count |
| `dead_lettered_at` | when the row died, in milliseconds |

Everything else in the message is the hook's: its `id`, its `idempotency_key`, its body or its claim; `replay_id` is `null`. `v` stays 1 (ground rule 9: the field is additive, and every SDK ignores a key it does not know, `message.decode.unknown_keys_ignored`), and the producer vector `producer.dead_letter` pins the field. The transport metadata (`attributes/2`, `headers/2`) does not change: SQS takes ten attributes a message.

`Ankusa.Sink.Http` posts the hook's body as it is, so there the five facts are headers: `x-ankusa-dead-sink`, `x-ankusa-dead-error-class` (absent for `null`), `x-ankusa-dead-reason` (bytes outside `0x20`–`0x7E` replaced by `?`, then cut to 1 024 bytes), `x-ankusa-dead-attempts` and `x-ankusa-dead-lettered-at`.

A consumer dedupes dead letters on `idempotency_key` and `dead_letter.sink`: one hook can die for two sinks, and §3 publishes at least once.

### §3. The overflow sink

`queue.dlq.overflow_sink` is `nil` (the default) or one sink, `{module, opts}`: any `Ankusa.Sink`. It has no source, so it takes no template, no filter and no ordering, like a lifecycle sink; an `Ankusa.Sink.Http` there is checked against the egress policy at boot, and `/v1/config` redacts it, like a lifecycle sink. It is not reloadable, like the rest of `queue.dlq`.

**The rule.** A dead row may be evicted when its hook is archived and findable (the rule until now) **or when the overflow sink confirmed its dead letter**. With a sink configured the reaper publishes every row it is about to evict on its own account (retention, a tenant's share, a node ceiling), archived or not, and deletes it in the batch that follows the confirm. Without one nothing changes but the order of a pass (§1).

**Publishing.** For the rows of one chunk the delivery rows and the hooks are read (two multi-gets), and each hook's envelope goes to the sink with the ctx `%{instance, source_id, tenant_id, attempt: 1, dead_letter: …}`, through `Sink.attempt/5` and `Sink.safe_deliver/4` as a lifecycle event does: in rounds of at most 8 at a time, each attempt under `dispatch.attempt_timeout_ms`, once a row a pass. A row the sink did not confirm (an error, a timeout, a hook or a row that does not decode) falls back to the archived test, so it leaves without its dead letter when its hook is archived and stays otherwise. A row that failed permanently (a body the sink always answers `413` to) is remembered in memory for an hour, at most 10 000 rows, and is not offered again before then; it is kept like any row the sink did not confirm. A round in which the sink confirmed nothing ends the publishing for the rest of the pass when one of its failures is not such a remembered refusal, and the pass is *stalled*: a sink that is down, hangs or throttles costs a pass one round, and the next pass waits the full 10 s (§1), so the sink sees at most 8 attempts, one attempt timeout long, every 10 s. A round with a confirm goes on, and so does a round of remembered refusals only: those are rows the sink will never take, not a sink that is down. A chunk that may evict fewer rows than it wants tries the rows behind them, and the shares step goes on past a chunk that evicted nothing while the sink may still be offered rows (§1), so a cluster of refused rows is walked past within the pass and never holds up the rows behind it. A sink that refuses every row for good (a `401` for a revoked credential) is offered each row once an hour until the 10 000 are remembered; a refusal that does not fit is not remembered, stalls the pass, and is offered again next pass. `ankusa_dlq_overflow_refused` is the count. A pass publishes for 30 s at most, counted from its start; the shares and ceilings steps stop at 22.5 s, so retention always has 7.5 s. A pass that stops for time says `more`, and the next one, 100 ms later, continues. A node that archived nothing may hold millions of rows past `retention_days` when its sink is first configured, and the sink's rate bounds the drain (8 in flight ÷ the attempt's latency: about 160 rows/s at 50 ms, so 10 000 000 rows take about 17 hours); the order of §1 is what keeps a tenant over its share from waiting for them.

**A large body** travels as a claim when the sink's `inline_max_bytes` says so (`Sink.Message.encode/4` checks it in). The claim lives as long as claims do, so drain the overflow sink within the claim retention or raise its `inline_max_bytes`. With no claim store the publish fails and the row falls back to the archived test.

**The delete.** The batch is built and committed inside the Replayer's exclusive section, and keeps only the rows whose dead key is still there, so a row a replay job revived while its dead letter was being published is not deleted. (Until now the batch was built just before that section; publishing would have stretched that window from microseconds to seconds.) The `dlq.evict` audit row gains `published`, the number of its rows the sink confirmed. `[:ankusa, :dlq, :overflow]` (`count`; `result`: `published` or `failed`) is the counter `ankusa_dlq_overflow_total{result}`.

**An operator's purge** (`DELETE /v1/dlq`) publishes nothing and keeps the archived test.

**The hook.** An evicted row leaves a cleared marker, and `Ankusa.Queue.Reclaim` deletes the hook once nothing else owes it: at once on a node that does not archive, after its segment is written on one that does. On the second kind the hook stays replayable from the archive (`kind: archive`).

### §4. What stays as it is

- The DLQ is the node's. In a fleet each node has its own shares and publishes its own dead letters.
- A share is two node-wide keys, not a key of a tenant's limit.
- No SDK gains an accessor for `dead_letter` here; a consumer reads the key.

## Consequences

- A dead letter that overflowed is out of `GET /v1/dlq`, and a `kind: dlq` replay cannot revive it. Whoever consumes the overflow sink owns it from there; the hook itself can be sent again with a `kind: archive` replay on a node that archives.
- Publishing is at least once: a pass that dies, or whose batch fails, between the confirm and the delete publishes the same dead letters again.
- While the overflow sink fails, an archived row still leaves, without its dead letter: keeping ingest open wins over a complete overflow stream. `published` in the audit row and `ankusa_dlq_overflow_total{result="failed"}` say when that happened.
- The default share changes a node whose hooks all belong to one tenant: eviction starts at 30 % of the node's ceilings. The changelog carries the upgrade note.
- A tenant over its share is refused only after a pass saw it, so it can overshoot by what dies in between; the node's ceilings are the bound that always holds.
- A pass that publishes is slower: 8 attempts at a time, for at most 30 s, shared as §1 says. It is one process and holds no lock while it publishes.
- The order of a pass changes on every node, with a sink or without: retention goes last and keeps a quarter of the budget. While a tenant stays over its share, aged rows are drained at that quarter and no faster; the node's ceilings, which evict oldest first, still bound the DLQ.
- A row the overflow sink refuses for good stays unless its hook is archived: an acked hook is never deleted for the sake of an overflow stream. On a node that archives nothing it can only be replayed (`kind: dlq`), made acceptable at the sink (a claim store, a larger `inline_max_bytes`), or left; a tenant whose share is all such rows stays refused, and no other tenant is. The node's ceilings still bound the DLQ.
- Rollback to 0.8: nothing is stored. Remove the three keys from the config first (0.8 refuses unknown keys); every consumer ignores the queue message's new field.

## Proof

- `packages/ankusa/bench/tenant_drill/case_dlq_share.exs`: §1 over the real routers, with and without an archive, and across a restart.
- `packages/ankusa/bench/tenant_drill/case_dead_letter_message.exs` and the producer vector `producer.dead_letter` in `conformance/cases/producer.json`: §2.
- `packages/ankusa/bench/tenant_drill/case_dlq_overflow.exs`: §3, with a sink that records and one that fails.
- `test/ankusa/queue/deliveries_test.exs`, `dlq reaper`: a tenant over its share loses only its own rows; a row revived between the publish and the batch stays; a purge publishes nothing; a tenant whose 600 oldest rows the sink refuses for good is brought under its share on a node that archives nothing; a round of remembered refusals goes on while a transient or throttled one stalls.
- `examples/tenant-quotas/run.sh`: a tenant's dead letters cut to its share, the rest at the receiver.
