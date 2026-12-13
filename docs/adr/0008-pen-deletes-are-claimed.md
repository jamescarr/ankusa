# ADR 0008: Pen deletes are claimed, and the pen settles its own counters

- Status: accepted, 2026-12-13
- Plan: `ADR-2` of `ANKUSA_TENANT_PLAN.md`; implemented by `PEN-2` and `PEN-3`, and reused for the policy class by `HLD-4` and `HLD-5`
- Store format: unchanged. One in-memory table, no key family, nothing on the ack path
- Builds on: [ADR 0007](0007-tenant-quotas-and-policy-quarantine.md) (§5, the pen's two classes)

## Context

Four paths delete entries from the quarantine pen, and none of them knows about the others:

| Path | Where | Checks the entry is still there | Gives its bytes back |
| --- | --- | --- | --- |
| a purge | the scan in the caller, `purge_commit/4` in the pen | yes, in the pen | in the caller, after the call returns |
| the retention sweep | `prune_hits/2`, in its own process | no | in that process, after its commit |
| a tenant erase | `Tenant.Erase.sweep_pen/5` | no | in the erase process, after its commit |
| a release | `Dispatch.Replayer.step/3`: read, verify, then one `Queue.release/3` batch holding the hooks, the pen deletes and the cursor | no | in the replayer, after the batch |

Two defects follow.

*The counters leak.* `:bytes` is the counter `reserve_and_write/4` compares with `quarantine.max_bytes`. A caller that gives up (`purge_commit/4` has a 60 s call timeout and turns the exit into `{:error, :store_unavailable}`) or dies after the pen committed its delete never gives the bytes back, because a call timeout does not cancel the pen's `handle_call`. The pen then counts bytes it no longer holds until a restart folds the store again, and a retried purge finds nothing to give back. Each leak narrows the cap, and the policy class (ADR 0007 §5) would inherit the shape.

*A release can deliver what an operator purged.* The release reads an entry, verifies it, and commits delete ops that are blind: the store's delete does not check the key exists. A purge that commits between the read and the batch leaves the release enqueueing a hook that was just deleted, and both give the same bytes back. The retention sweep cannot do this to a release (it keeps what a live replay job can reach, `live_floor/3`), and an erase cannot: `Queue.release/3` refuses a tenant being erased as a whole (`{:error, :tenant_erasing}`), in the writer and atomically with its batch, so nothing commits and the pen keeps its entries.

*A release's outcome can be unknown.* `Queue.release/3` is not deadline-bound (`:infinity`): the replayer waits as long as the writer takes. But the replayer can die mid-call (the writer still runs the batch it was sent), and the writer can exit (`{:error, {:writer_down, _}}`). Either way nobody gives the bytes back.

## Decision

### §1. Every pen delete is one call into the pen

`Quarantine.delete(instance, class, hits, attrs, context) :: {:ok, deleted} | {:error, :store_unavailable}`, `@doc false`, replaces `purge_commit/4`. `class` is `:verification` or, from HLD-4, `:policy`. In one `handle_call` the pen marks its hits (§2) and keeps the ones it won, `Store.multi_get`s them, keeps those still present, commits their delete ops in one synced batch (with the audit row `attrs` describes, or none when `attrs` is `nil`), and gives back the class's counters for what it deleted, before it replies. The purge, the retention sweep and the erase call it, and none gives anything back itself. `opts` (optional, last) takes `claims: :skip` (the default) or `claims: :override` (§2). A caller that times out or dies changes nothing: the delete and its give-back are one step of the pen.

For `:policy` the give-back is the class's: `:held_bytes` and `:held_hooks`, and the share row of each tenant, found by decoding the keys.

A node without the `:edge` role runs no pen, so it has no counters and no claims; an erase there still removes the entries its store holds from when it had the role, and `delete/5` then makes the same presence check and synced batch in its caller.

### §2. A release claims, then moves, then settles

A claim is a row `{key, size, class, claimant}` in a public ETS table the pen owns; `claimant` is the pid that took it. Taking one is an ETS insert in the claimant's own process, so a release adds nothing to the pen's mailbox, which is the pen's write path (ADR 0007 §5).

- `Quarantine.claim(instance, class, hits) :: {:ok, [{key, size}]} | {:error, :overload | :store_unavailable}`: runs in the claimant. A pen that is not running (its table went with it) is `{:error, :store_unavailable}`, and the page fails as it does for `:overload`. For each `{key, size}` of the page (the size is the summary's, already in hand) it `:ets.insert_new/2`s `{key, size, class, self()}` and returns the hits it won. A key that is already claimed, by another release job or by a delete in flight (below), is not returned. Every `claim` call first sends the pen one cast naming `self()`, before any insert; the pen monitors a pid it does not yet monitor and ignores one it does (a map lookup). A claimant that dies between the cast and the inserts is still monitored (a monitor on a dead pid delivers `:DOWN` at once), and a pen that restarted, and so lost its monitors with its table, learns its claimants again on their next claim. A claim reads no store and so says nothing about presence: the release's own read of the entry does, and an entry a purge removed first reads `:not_found`. The cap is checked against `:ets.info(table, :size)` before inserting; a page that would take the table past `@max_claims` (10 000) claims nothing and is `{:error, :overload}`. The check is approximate: concurrent claimants can overshoot it by a page each.
- `Quarantine.settle(instance, class, keys) :: :ok`: for each key, take the caller's own claim and give back the recorded size and one entry. A key with no claim of the caller's is ignored, so a claim is settled once, by whoever takes it first (its claimant, the pen's reconcile, or an erase).
- `Quarantine.unclaim(instance, keys) :: :ok`: take the caller's own claims without giving back.
- `Quarantine.reconcile(instance, keys) :: :ok`: for an outcome nobody saw (§3).

`delete/5` marks its hits the same way before its `multi_get`: `:ets.insert_new/2` of `{key, size, class, self()}` (the pen's pid) for each, keeps only the hits it won, and drops its marks after the commit. A claimed key is therefore deleted by its claimant or not at all, and a key being deleted is not claimed. The one exception is an erase, which passes `claims: :override`: it neither marks nor skips, and after its commit takes the claim of each key it deleted (a key it found already gone keeps its claim for the claimant to settle). That is safe because `Queue.release/3` refuses a tenant being erased as a whole, so a claimant's batch for that tenant cannot commit, and the claimant unclaims. The release (the replayer's `step/3`) pages, claims the page's hits, reads and verifies only the claimed ones, commits as it does today, then settles the keys it deleted and unclaims the rest. A key it could not claim, or whose read is `:not_found`, is counted skipped (and unclaimed); a page that hit the cap fails and the tick retries it.

A purge that commits first removes the entry, and the release's read does not find it. A release that claims first keeps the entry from the purge. Each entry ends up purged or released, never both, except for the one `wal.type: dual` failure in Consequences.

### §3. A claim ends with its claimant, never with a timer

`Queue.release/3` waits as long as the writer takes, and the claim is held that long. A timer that expired a live claim would let a purge delete the key and the release's blind delete land afterwards. So a claim ends in one of three ways:

1. the claimant settles or unclaims it, having seen the outcome of `commit_release/5`;
2. the claimant exits and the pen's monitor fires: the pen reconciles that claimant's claims;
3. `commit_release/5` answers `{:error, {:writer_down, _}}`: the claimant calls `reconcile/2` for its keys.

To reconcile is to wait until the queue writer is past everything the claimant sent it, then `Store.multi_get` the summary keys. The wait is a barrier that changes no writer code and never suspends the writer: a sys-level request the writer handles after the calls already queued, `:sys.get_state(writer, 5_000)` (it copies the writer's state to the pen's task, once per reconciled claimant) or `:sys.statistics(writer, :get)` (a small reply, nothing copied). A request that times out stays in the writer's mailbox and is answered to nobody, which is harmless. `:sys.suspend/2` is not a barrier: after a timeout its message is still handled, the writer suspends itself later, and nobody is left to resume it, which stops every hook's store commit on the node. The timeout is 5 s. A writer that is not running (`noproc`) counts as past everything: a dead writer has nothing in flight. Key gone: the batch landed and nobody gave back, so settle it. Key still there: no batch landed, so drop the claim and give nothing back. The wait runs in a task the pen owns and monitors, never in the pen. The task is retried with backoff (1 s doubling to 30 s) on any failure: a barrier timeout, a store error, an exit. The claims go on blocking deletes until a run finishes, and no claim is ever dropped for having waited. A restart of the pen drops every claim and folds the counters, which it already does.

### §4. Bounds

| | |
| --- | --- |
| Cap | `@max_claims`, 10 000 a node |
| Sweep | none on a timer: a claim ends when its claimant settles it, unclaims it or exits |
| Gauge | `ankusa_quarantine_claims` |
| Refusal | a claim past the cap is `{:error, :overload}`: the release page fails and the tick retries it |

Nothing on the ack path changes: no edit to `queue/writer.ex`, `store.ex` or `edge/batcher.ex`, no store key, no format change.

## Consequences

- A purge, a retention sweep and an erase cost the pen the `multi_get` and the synced batch they cost before, plus one ETS insert and delete per hit; a release adds no call to the pen per page (a claim is ETS in the claimant), so a release never queues work ahead of the pen's writes.
- A caller that dies mid-purge no longer shrinks `quarantine.max_bytes`.
- A claim is not durable. A restart of the pen drops the claims while a release step may still be in flight in the replayer: a purge that starts after the restart can then delete an entry the step already read, and the hook is delivered although the purge counted it gone. The step's `settle` finds no claim and gives nothing back, and the boot fold's counters are right, unless the step's batch lands after the fold read its keys: the pen then counts the moved entries until the next restart.
- A claimant that stays alive and never settles holds its keys against purges until it does. The replayer's contract is to settle or unclaim on every exit of `step/3`; `ankusa_quarantine_claims` that does not return to 0 while no release job runs is the symptom.
- A replayer that dies mid-step leaves its keys undeletable by a purge for as long as the writer's backlog takes to clear and the pen to reconcile them. A job that pages over them again before then (after a restart of the replayer, or the tick after a `writer_down`) counts them skipped; they stay held for a later job.
- Two overlapping release jobs over one range each move what they claim; the other's keys count as skipped.
- Under `wal.type: dual` a release whose local half fails after its record reached the intake log is retried by the replayer; if a purge deletes the pen entry meanwhile, boot recovery still delivers the hook from the log, so that hook is both purged and delivered. This was already so and needs the local write to fail; reconcile cannot see the log half.
- An erase deletes what a release has claimed, and takes the claim; the release's batch for that tenant is refused by the writer.
- Later work must keep: every delete of a pen entry through `delete/5` or a claim; no give-back in a caller; no durable claim.

## Proof

- `packages/ankusa/bench/quarantine_giveback_bench.exs`: a purge whose caller was killed after the pen committed leaves the counters equal to a fold of the store; so do a purge, a restart and an erase (§1).
- `packages/ankusa/bench/quarantine_claims_bench.exs`: a purge cannot delete a claimed key, a claim finds only present keys, a release job racing a looping purge moves each hook or loses it to the purge and never both, a claim ends with its claimant and never with a timer, and an erase after a release's claim delivers nothing (§2, §3).
- `test/ankusa/tenant_test.exs`, `erase leaves no trace`: the erase's pen sweep still empties the pen and its counters.
