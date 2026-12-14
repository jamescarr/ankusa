defmodule Ankusa.RateLimiter.Store do
  @moduledoc """
  A shared store for the tenant quota and the provider-event claim, behind
  `rate_limits.scope: :fleet` and `dedupe.scope: :fleet` (`fleet.store`).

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
end
