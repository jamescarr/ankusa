defmodule Ankusa.Tenant.Suspension do
  @moduledoc """
  A tenant's suspension switch (ADR 0007 §6): every hook it sends is refused,
  or held, whatever its usage, until the switch is lifted.

    * `mode: :reject` — every hook of the tenant is `403 tenant_suspended`.
    * `mode: :quarantine` — a hook that verified cleanly is held in the
      tenant's share of the pen's policy class (`Ankusa.Edge.Hold`, reason
      `:suspended`) and answered `202`; one that cannot be held, and one
      accepted flagged (`accept_flag`: it did not verify, so it is never held),
      is `403`. Needs `wal.type` `disk` or `dual`, which can release it.

  `Ankusa.Edge.Ingest` reads it after verification, so a forged request learns
  nothing and fills nothing, and before routing, rate and quota, so a suspended
  tenant's hooks spend no budget. It does not touch hooks already accepted:
  dispatch goes on.

  A suspension is `%{mode, reason, since, revision}`. `since` is when the
  tenant became suspended, kept by a later `put/4` that changes the mode or the
  reason. `revision` orders the tenant's suspension writes (set, change, lift):
  every write takes `max(System.os_time(:millisecond), last + 1)`, so the
  numbers rise even when the clock does not move between two writes. A `put/4`
  of the mode and reason already in force is no write: it answers the
  suspension in force, its `revision` unchanged, and writes no row and no audit
  row, so it announces nothing.

  The state lives with the rate-limit overrides: `Ankusa.Edge.RateLimiter`'s
  process owns the ETS table (one row per suspended tenant, read by the
  request path with one lookup) and makes the writes, each one synced batch of
  the tenant's `p:<tenant>` row (ADR 0007 §7: its `suspension` key beside the
  override's `quota` and `hold`) and its audit row, `tenant.suspend` or
  `tenant.resume`, carrying the write's `revision`. With lifecycle events on
  (`Ankusa.Lifecycle`) those rows are announced as `io.ankusa.tenant.suspended`
  and `io.ankusa.tenant.resumed`, with that `revision`. A tenant that is only
  suspended has a `p:` row and no `r:` row. It survives a restart, and a
  tenant erase lifts it. Like the overrides it is this node's, unless
  `rate_limits.overrides: :fleet`: then it is kept in `fleet.store` with the
  tenant's override and mirrored on every edge node, the `p:` row is this
  node's cache of it, and its `revision` is the store's version of the write
  that set it (ADR 0007 §6, §10; `Ankusa.Edge.RateLimiter`, "Overrides in a
  fleet"). A write there is a dual write, and one its node did not see finish
  is settled from the fleet's state once this node has loaded it, and
  announced (`Ankusa.Lifecycle.reconcile/2`).

  The admin API is `PUT` and `DELETE /v1/tenants/{tenant}/suspension`
  (`tenants:write` and `tenant:*`: a tenant's own token cannot lift it).
  """

  alias Ankusa.Audit
  alias Ankusa.Audit.Context

  @type mode :: :reject | :quarantine

  @type t :: %{
          mode: mode(),
          reason: String.t() | nil,
          since: pos_integer(),
          revision: pos_integer()
        }

  @modes %{"reject" => :reject, "quarantine" => :quarantine}
  @max_reason_bytes 256

  @doc """
  Suspend `tenant`, or change its suspension's mode or reason. `attrs` is the
  request's JSON object: `"mode"` (`"reject"` or `"quarantine"`, required) and
  `"reason"` (a string of at most 256 bytes, optional). Options: `audit:`, the
  `Ankusa.Audit.Context` of the change.

  Under `rate_limits.overrides: :fleet`, a write another node's change to the
  tenant got in ahead of is made again over that change, once;
  `{:error, {:conflict, [tenant]}}` when the tenant changed again meanwhile:
  nothing changed. `{:error, {:unreadable, [tenant]}}` when this node cannot
  read the tenant's stored record whole: nothing changed, and the same call on
  this node cannot succeed (`Ankusa.Edge.RateLimiter`, "Overrides in a fleet").
  """
  @spec put(atom(), term(), term(), keyword()) ::
          {:ok, t()}
          | {:error, :invalid, String.t()}
          | {:error, :store_unavailable | :audit_backlog}
          | {:error, {:conflict | :unreadable, [String.t()]}}
  def put(instance, tenant, attrs, opts \\ []) do
    if Ankusa.ClaimCheck.Ref.valid_tenant?(tenant) do
      with {:ok, parsed} <- parse(attrs, Ankusa.config(instance).wal) do
        GenServer.call(
          Ankusa.via(instance, :rate_limiter),
          {:suspend, tenant, parsed, Context.from_opts(opts)}
        )
      end
    else
      {:error, :invalid, "tenant #{inspect(tenant)} must match [A-Za-z0-9_-]{1,64}"}
    end
  end

  @doc """
  Lift `tenant`'s suspension. `{:error, :not_found}` when it is not suspended.
  Under `rate_limits.overrides: :fleet`, `{:error, {:conflict, [tenant]}}` and
  `{:error, {:unreadable, [tenant]}}` as `put/4` answers them. Options:
  `audit:`; `overwrite_unreadable: true`, which only a tenant's erase passes,
  writes the tenant even when this node cannot read its stored record whole
  (the erase removes that record next).
  """
  @spec delete(atom(), term(), keyword()) ::
          :ok
          | {:error, :not_found | :store_unavailable | :audit_backlog}
          | {:error, {:conflict | :unreadable, [String.t()]}}
  def delete(instance, tenant, opts \\ []) do
    GenServer.call(
      Ankusa.via(instance, :rate_limiter),
      {:resume, tenant, Context.from_opts(opts), Keyword.get(opts, :overwrite_unreadable, false)}
    )
  end

  @doc false
  # `get/2` that tells a table that is gone (the rate limiter is restarting)
  # from a tenant that is not suspended: what a reconciliation may judge by.
  @spec fetch(atom(), String.t()) :: {:ok, t() | nil} | :error
  def fetch(instance, tenant) do
    case :ets.lookup(table(instance), tenant) do
      [{^tenant, suspension}] -> {:ok, suspension}
      [] -> {:ok, nil}
    end
  rescue
    ArgumentError -> :error
  end

  @doc false
  # The keyed hash an audit row of a fleet suspension write carries
  # (`Ankusa.Audit.digest/2`): the suspension without its `revision`, which the
  # store hands out only once the write is done, so the pending row and the
  # state a reconciliation reads hash alike. `nil` for none; a suspension about
  # to be written has a `nil` revision.
  @spec digest(
          atom(),
          %{
            :mode => mode(),
            :reason => String.t() | nil,
            :since => pos_integer(),
            optional(:revision) => pos_integer() | nil
          }
          | nil
        ) ::
          String.t() | nil
  def digest(_instance, nil), do: nil
  def digest(instance, suspension), do: Audit.digest(instance, Map.delete(suspension, :revision))

  @doc "`tenant`'s suspension on this node, `nil` when it is not suspended."
  @spec get(atom(), String.t()) :: t() | nil
  def get(instance, tenant) do
    case :ets.lookup(table(instance), tenant) do
      [{^tenant, suspension}] -> suspension
      [] -> nil
    end
  rescue
    ArgumentError -> nil
  end

  @doc """
  What ingest does with `tenant`'s hooks: `:reject`, `:quarantine`, or `nil`
  when it is not suspended. One ETS lookup; `nil` while the table is gone (the
  rate limiter is restarting), in the tenant's favour like every other gap.
  """
  @spec mode(atom(), String.t()) :: mode() | nil
  def mode(instance, tenant) do
    case :ets.lookup(table(instance), tenant) do
      [{^tenant, %{mode: mode}}] -> mode
      [] -> nil
    end
  rescue
    ArgumentError -> nil
  end

  @doc "How many tenants are suspended on this node (`0` while the table is gone)."
  @spec count(atom()) :: non_neg_integer()
  def count(instance) do
    case :ets.info(table(instance), :size) do
      :undefined -> 0
      size -> size
    end
  end

  # ── shared with Ankusa.Edge.RateLimiter ─────────────────────────────────────

  @doc false
  # The table `Ankusa.Edge.RateLimiter` creates and writes. The instance name is
  # operator config: one atom per instance, never request input.
  # sobelow_skip ["DOS.BinToAtom"]
  @spec table(atom()) :: atom()
  def table(instance), do: :"ankusa_suspensions_#{instance}"

  @doc false
  # A suspension as the `p:` row's `suspension` key holds it.
  @spec to_stored(t()) :: map()
  def to_stored(%{mode: mode, reason: reason, since: since, revision: revision}) do
    %{
      "mode" => Atom.to_string(mode),
      "reason" => reason,
      "since" => since,
      "revision" => revision
    }
  end

  @doc false
  # The `data` of `io.ankusa.tenant.suspended` (ADR 0007 §9): the event's
  # `revision` is the audit row's own.
  @spec event(String.t(), t()) :: map()
  def event(tenant, %{mode: mode, reason: reason, since: since}) do
    %{
      "tenant" => tenant,
      "mode" => Atom.to_string(mode),
      "reason" => reason,
      "since" => since |> DateTime.from_unix!(:millisecond) |> DateTime.to_iso8601()
    }
  end

  @doc false
  # The keys `to_stored/1` writes: a stored suspension with any other is one a
  # write of this node's copy would drop a key of (ADR 0007 §10).
  @spec stored_keys() :: [String.t()]
  def stored_keys, do: ["mode", "reason", "since", "revision"]

  @doc false
  # The `p:` row's `suspension` key read back: `{:error, why}` for a value this
  # release does not take, which is skipped with a warning.
  @spec from_stored(term()) :: {:ok, t()} | {:error, String.t()}
  def from_stored(%{"mode" => mode, "since" => since, "revision" => revision} = stored)
      when is_map_key(@modes, mode) and is_integer(since) and since > 0 and
             is_integer(revision) and revision > 0 do
    case Map.get(stored, "reason") do
      reason
      when is_nil(reason) or (is_binary(reason) and byte_size(reason) <= @max_reason_bytes) ->
        {:ok, %{mode: Map.fetch!(@modes, mode), reason: reason, since: since, revision: revision}}

      _other ->
        {:error, "reason must be a string of at most #{@max_reason_bytes} bytes"}
    end
  end

  def from_stored(_stored),
    do: {:error, "it is not a mode, a since and a revision"}

  # ── parsing ─────────────────────────────────────────────────────────────────

  defp parse(attrs, wal) when is_map(attrs) do
    with :ok <- known_keys(attrs),
         {:ok, mode} <- parse_mode(Map.get(attrs, "mode")),
         {:ok, reason} <- parse_reason(Map.get(attrs, "reason")),
         :ok <- releasable(mode, wal) do
      {:ok, %{mode: mode, reason: reason}}
    else
      {:error, message} -> {:error, :invalid, message}
    end
  end

  defp parse(_attrs, _wal), do: {:error, :invalid, "body must be a JSON object"}

  defp known_keys(attrs) do
    case attrs |> Map.keys() |> Enum.reject(&(&1 in ["mode", "reason"])) |> Enum.sort() do
      [] -> :ok
      [key | _] -> {:error, "unknown field #{inspect(key)}"}
    end
  end

  defp parse_mode(mode) when is_map_key(@modes, mode), do: {:ok, Map.fetch!(@modes, mode)}
  defp parse_mode(_mode), do: {:error, "mode must be one of reject, quarantine"}

  defp parse_reason(nil), do: {:ok, nil}

  defp parse_reason(reason) when is_binary(reason) and byte_size(reason) <= @max_reason_bytes,
    do: {:ok, reason}

  defp parse_reason(_reason),
    do: {:error, "reason must be a string of at most #{@max_reason_bytes} bytes"}

  # `wal: :none` has no queue writer to release a held hook through (ADR 0007 §5).
  defp releasable(:quarantine, :none),
    do: {:error, "mode: quarantine needs wal.type disk or dual"}

  defp releasable(_mode, _wal), do: :ok
end
