defmodule Ankusa.RateLimiter.Store do
  @moduledoc """
  A shared store for the tenant quota, the provider-event claim and the
  runtime overrides and suspensions, behind `rate_limits.scope: :fleet`,
  `dedupe.scope: :fleet` and `rate_limits.overrides: :fleet` (`fleet.store`).

  The default scope, `:node`, needs none: `Ankusa.Edge.RateLimiter` keeps its
  buckets in this node's ETS, and the queue writer keeps its dedupe index in the
  node's store. A fleet store makes both shared by every edge node of a fleet.
  `Ankusa.RateLimiter.Store.Redis` (the `ankusa_redis` package) is the
  implementation; the same module also implements `Ankusa.Dedupe.Store`, which
  settles the claims made here.

  ## One round trip per hook

  `hit/5` takes the tenant's charges, its period quota and the dedupe claim
  together, so a fleet that scopes them costs one call per hook, never two. The
  charges are GCRA, the algorithm `Ankusa.Edge.RateLimiter` runs in ETS: a denied
  charge writes nothing, and a hook that is a duplicate or in flight elsewhere
  spends none of the tenant's budget.

  ## A period quota

  A `t:quota_charge/0` counts one hook and its body's bytes against a tenant's
  quota in one window (ADR 0007 §10). The order inside the call is fixed: the
  buckets, then the quota, then the claim, then the writes. A hook a bucket
  denies, one the quota refuses and one whose claim is taken change no count.

  `window` names the count: `"d<day id>"` (`div(now_ms, 86_400_000)`),
  `"m<month id>"` (`year * 12 + month - 1`) or `"manual"`. A window's count
  expires after `ttl_ms` (2 days for a day, 32 for a month); a `manual` one
  (`ttl_ms: nil`) lives until `c:quota_reset/4`, which deletes it, so the next
  hit begins a new count. `counted_since` is the store's own time, in
  milliseconds, of the hit that began the count; nothing else writes it, so it
  tells two counts of one window apart.

  Each threshold (the warning at `warn_percent`, and the refusal) is announced
  by one node. The charge that crosses it takes a lease of `lease_ms` and is told
  so: `{:ok, :warning}` or `{:quota_exceeded, true}`. That node announces the
  crossing, then confirms with `c:quota_announced/5`, after which no hit takes
  the lease again. A lease that runs out unconfirmed (the node died, or its
  announcement failed) is taken by the next charge past the threshold, on any
  node. A hit with `quota: nil` never answers either.

  ## The claim is two-phase

  A claim is *pending* until the hook that made it is durable on its node. Only
  `c:Ankusa.Dedupe.Store.settle/3` makes it *committed*, after the synced commit;
  a node that fails to commit releases it. Until then another node that meets the
  key is told `{:pending, retry_after_ms}` (the sender retries), never "duplicate":
  a duplicate answer is a `2xx`, and a `2xx` for a hook nobody stored is a lost
  webhook. A node that dies holding a claim leaves it to expire after
  `fleet.pending_ttl_ms`.

  ## Overrides and suspensions

  Under `rate_limits.overrides: :fleet` the store also keeps every tenant's
  runtime override and suspension (ADR 0007 §10), through five optional
  callbacks: `c:policy_put_many/3`, `c:policy_changes/4`, `c:policy_load/3`,
  `c:policy_import/3` and `c:policy_forget/3`. A store that does not implement
  them cannot be used for that key (`Ankusa.Edge.RateLimiter.validate_config!/1`
  checks for `policy_put_many/3`).

  A tenant's **record** is the JSON of `{"limit": {…} | null, "suspension":
  {…} | null}`; the store keeps it as it is given and never reads it. Every
  change of a tenant's record (a write, a delete, an import) takes a
  **version**: a positive integer no two changes share, higher than every
  version handed out before, even after the store lost its data. A store that
  lost its data is told apart by its **store id**, a binary it keeps for as long
  as it keeps its data. A delete leaves the tenant's version behind (with no
  record) so `c:policy_changes/4` can report it; `c:policy_forget/3` removes
  that too.

  Every edge node mirrors the records (`Ankusa.Edge.PolicySync`): one full
  `c:policy_load/3` at boot, then `c:policy_changes/4` every second.

  A write is conditional on what its node has read. Each entry of
  `c:policy_put_many/3` carries `expected`, a store version: the version the
  node's mirror is current to or, when higher, the version of this node's own
  last write to the tenant (`0` for none). The store checks every entry before
  it writes any: the tenant's last change (its version, a delete's included;
  none at all after `c:policy_forget/3` counts as `0`) must not be above
  `expected`. A tenant the node holds no record of takes the same rule, so a
  record or a delete another node made after the node's mirror is a conflict,
  and so is a create that raced a create. If any entry fails, nothing is
  written and no version is taken: the answer is `{:conflict, entries}`, each
  conflicting tenant with the record the store holds (`nil` when it holds none)
  and the version of its last change.

  ## Failure is a value

  A store that cannot answer within `timeout_ms` returns `{:error, reason}`. The
  edge then limits and dedupes from this node's own state (`Ankusa.Edge.Fleet`),
  so an implementation must honour the budget: it is a hard per-call limit, not a
  hint.
  """

  @typedoc """
  One bucket to charge: `kind` (`:hooks` or `:bytes`), the tenant, the GCRA
  `increment` and `capacity`, both in microseconds.
  """
  @type charge ::
          {kind :: :hooks | :bytes, tenant :: String.t(), increment :: pos_integer(),
           capacity :: pos_integer()}

  @typedoc """
  A provider event key to claim: scoped by `tenant` and `source_id`, claimed by
  `hook_id` on `node`, committed for `ttl_ms` once the hook is durable and
  pending for at most `pending_ttl_ms` before that.
  """
  @type claim :: %{
          tenant: String.t(),
          source_id: String.t(),
          key: String.t(),
          hook_id: String.t(),
          node: node(),
          ttl_ms: pos_integer(),
          pending_ttl_ms: pos_integer()
        }

  @typedoc """
  One hook charged to `tenant`'s period quota in `window` (see "A period quota"):
  `size` body bytes against the `hooks` and `bytes` caps (`nil`: that dimension
  has none), the count's `ttl_ms` (`nil` for `manual`), the `warn_percent` of a
  capped dimension that crosses the warning, and how long a taken announcement
  lease lasts without `c:quota_announced/5` (`lease_ms`; core passes 30 000).
  """
  @type quota_charge :: %{
          tenant: String.t(),
          window: String.t(),
          hooks: pos_integer() | nil,
          bytes: pos_integer() | nil,
          size: non_neg_integer(),
          ttl_ms: pos_integer() | nil,
          warn_percent: 1..99,
          lease_ms: pos_integer()
        }

  @typedoc "A quota count as the store holds it."
  @type quota_usage :: %{
          hooks: non_neg_integer(),
          bytes: non_neg_integer(),
          counted_since: integer() | nil
        }

  @typedoc """
  A tenant's override and suspension as the store keeps them: the JSON of
  `{"limit": {…} | null, "suspension": {…} | null}` (see "Overrides and
  suspensions").
  """
  @type policy_record :: String.t()

  @typedoc "The version of one change to a tenant's record: unique, and above every earlier one."
  @type policy_version :: pos_integer()

  @typedoc "What the store keeps for as long as it keeps its data: another id means it lost it."
  @type store_id :: binary()

  @type result ::
          :ok
          | {:ok, :warning}
          | {:duplicate, hook_id :: String.t()}
          | {:pending, retry_after_ms :: pos_integer()}
          | {:rate_limited, retry_after_ms :: pos_integer()}
          | {:quota_exceeded, announce? :: boolean()}
          | {:error, term()}

  @doc """
  Start the store's processes. `opts` is `[instance: atom]` and the instance's
  `fleet.store` options are read from its config. Must not fail, or block, on a
  store that is unreachable: a fleet store outage degrades the edge, it never
  stops it.
  """
  @callback start_link(keyword()) :: Supervisor.on_start()

  @doc """
  Charge every bucket in `charges`, then, when `quota` is not `nil`, the quota,
  then, when `claim` is not `nil`, claim its key — in one call that returns
  within `timeout_ms`. A denied charge returns `{:rate_limited, ms}` and writes
  nothing; a quota over a cap returns `{:quota_exceeded, announce?}` and counts
  nothing (`announce?` is `true` when this refusal took the announcement's
  lease); a claim that is taken returns `{:duplicate, hook_id}` (committed) or
  `{:pending, ms}` (in flight) and spends no charge and no quota. `:ok` means
  every charge was taken, the hook counted, and the claim, if any, is now this
  hook's; `{:ok, :warning}` says the same and that this charge reached
  `warn_percent` and took the warning's lease.
  """
  @callback hit(
              instance :: atom(),
              charges :: [charge()],
              quota :: quota_charge() | nil,
              claim :: claim() | nil,
              timeout_ms :: pos_integer()
            ) :: result()

  @doc """
  Give back one admitted quota charge (its commit did not make the hook
  durable): one hook and `size` bytes, never below zero. A count that is gone
  (reset, or expired) stays gone.
  """
  @callback quota_refund(
              instance :: atom(),
              quota :: quota_charge(),
              timeout_ms :: pos_integer()
            ) :: :ok | {:error, term()}

  @doc "Read `tenant`'s count in `window`: zeros and `counted_since: nil` when there is none."
  @callback quota_usage(
              instance :: atom(),
              tenant :: String.t(),
              window :: String.t(),
              timeout_ms :: pos_integer()
            ) :: {:ok, quota_usage()} | {:error, term()}

  @doc "Delete `tenant`'s count in `window`: the next hit begins a new one."
  @callback quota_reset(
              instance :: atom(),
              tenant :: String.t(),
              window :: String.t(),
              timeout_ms :: pos_integer()
            ) :: :ok | {:error, term()}

  @doc """
  Confirm that the crossing whose lease this node took (`:warning` or
  `:exceeded`) is announced: no later hit takes its lease again. A no-op when the
  count is gone.
  """
  @callback quota_announced(
              instance :: atom(),
              tenant :: String.t(),
              window :: String.t(),
              threshold :: :warning | :exceeded,
              timeout_ms :: pos_integer()
            ) :: :ok | {:error, term()}

  @doc "Forget `tenant`'s buckets (a limit override changed), best effort."
  @callback reset(instance :: atom(), tenant :: String.t(), timeout_ms :: pos_integer()) ::
              :ok | {:error, term()}

  @doc """
  Set (`json`) or delete (`nil`) the records of up to 1 000 tenants, all of
  them or none, and answer one version per entry, in order: each entry is a
  change of its own.

  Each entry is written only if the tenant's last change is not above its
  `expected` (no change, or one removed by `c:policy_forget/3`, counts as `0`;
  see "Overrides and suspensions"). Every entry is checked before any is
  written: one that fails makes the call `{:conflict, entries}`, with nothing
  written and no version taken, naming every tenant that failed with the
  record the store holds (`nil` for none) and the version of its last change.
  """
  @callback policy_put_many(
              instance :: atom(),
              entries :: [
                {tenant :: String.t(), policy_record() | nil, expected :: non_neg_integer()}
              ],
              timeout_ms :: pos_integer()
            ) ::
              {:ok, [policy_version()]}
              | {:conflict, [{String.t(), policy_record() | nil, policy_version()}]}
              | {:error, term()}

  @doc """
  The tenants whose last change is above `since`, lowest version first, at most
  `limit` of them: each with its record (`nil` when that change deleted it) and
  the version of that change, and the store's id.
  """
  @callback policy_changes(
              instance :: atom(),
              since :: non_neg_integer(),
              limit :: pos_integer(),
              timeout_ms :: pos_integer()
            ) ::
              {:ok, store_id(), [{String.t(), policy_record() | nil, policy_version()}]}
              | {:error, term()}

  @doc """
  One page of a scan of every record the store holds, from `cursor` (`nil`
  starts it), with each record's version and the cursor of the next page
  (`:done` after the last). The first page (`cursor: nil`) also answers the
  store's id and its version as they were *before* the scan began: a change made
  during the scan may or may not be in it, and is above that version, so the
  changes read from it after the scan see it. The caller takes both from the
  first page and ignores a later page's.
  """
  @callback policy_load(instance :: atom(), cursor :: term() | nil, timeout_ms :: pos_integer()) ::
              {:ok, store_id(), [{String.t(), policy_record(), policy_version()}], term() | :done,
               non_neg_integer()}
              | {:error, term()}

  @doc """
  Set the records of up to 1 000 tenants where the store holds none, each with
  a version of its own; answers how many it set. A node offers its own copy
  with it when it meets a store it has not followed before.
  """
  @callback policy_import(
              instance :: atom(),
              entries :: [{tenant :: String.t(), policy_record()}],
              timeout_ms :: pos_integer()
            ) :: {:ok, non_neg_integer()} | {:error, term()}

  @doc "Remove every trace of `tenant`: its record and its version (a tenant erase)."
  @callback policy_forget(instance :: atom(), tenant :: String.t(), timeout_ms :: pos_integer()) ::
              :ok | {:error, term()}

  @optional_callbacks policy_put_many: 3,
                      policy_changes: 4,
                      policy_load: 3,
                      policy_import: 3,
                      policy_forget: 3
end
