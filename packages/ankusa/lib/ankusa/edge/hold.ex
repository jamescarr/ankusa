defmodule Ankusa.Edge.Hold do
  @moduledoc """
  The quarantine pen's policy class (ADR 0007 §5): verified hooks held for a
  tenant, with the reason `:quota_exceeded` or `:suspended`, until they are
  released or purged.

  A hold is two keys in the pen's column family, written by the pen's group
  commit like a verification quarantine: the summary at
  `Keys.hold_summary(tenant, received_at, id)` and the envelope at
  `Keys.hold_body/3`. They lead with the tenant, so a tenant's holds are one
  contiguous range, oldest first.

  A hold is bounded by, in this order (ADR 0007 §5):

    1. the tenant's **share**, `max_hooks` and `max_bytes`: one row per tenant
       in the pen's share table, charged, compared and undone in the caller. A
       hook bigger than `max_bytes` on its own is admitted when the tenant holds
       nothing, as in the batchers;
    2. the tenant's **write bucket**: `burst` holds back to back, refilled
       `rate` a second (GCRA, one row keyed `{:hold, tenant}` in the pen's
       bucket table, dropped by the pen's sweep once it is full again), so a
       tenant flooding past its quota writes to the pen at that rate and no
       faster, whatever its own `rate` limit is;
    3. the class's **ceiling**, `quarantine.hold_total_bytes` for the node, of
       its own: the verification class's `quarantine.max_bytes` neither counts
       these bytes nor is counted by them;
    4. the class's **waiting writes**: of the pen's #{1_000}, at most #{500}
       are holds, so the verification class always has the other half;
    5. the pen's #{1_000} **waiting writes**, which both classes share.

  Whatever refuses the hook after the share took it gives the share back, and
  after the bucket took its token gives the token back. The only wait is the
  pen's group commit, which is the hold's store commit.
  """

  alias Ankusa.Edge.Quarantine
  alias Ankusa.Envelope
  alias Ankusa.Queue.Tenants
  alias Ankusa.Store.Keys
  alias Ankusa.Tenant.Gate

  @type reason :: :quota_exceeded | :suspended
  @type share :: %{
          required(:max_hooks) => pos_integer(),
          required(:max_bytes) => pos_integer(),
          optional(:rate) => number(),
          optional(:burst) => pos_integer(),
          optional(atom()) => term()
        }

  @doc """
  Durably hold `env` for its tenant. `:ok` once both keys are on disk;
  `:hold_full` when the tenant's share has no room for it; `{:rate_limited,
  retry_after_ms}` when the tenant's write bucket is empty; `:full` when the
  class's ceiling (`quarantine.hold_total_bytes`) has none; `{:error,
  :overload}` when #{500} holds, or #{1_000} writes of either class, already
  wait for the pen; `{:error, :tenant_erasing}` while the tenant is being
  erased; `{:error, :store_unavailable}` when the store refused the write, or
  the pen is not running or did not answer. A refusal leaves every count and
  the bucket as it found them, except a pen that did not answer in time: the
  write may still land, so the share, the token and the class keep it counted,
  as `Ankusa.Edge.Quarantine.put/3` does.

  `share` is the tenant's `max_hooks` and `max_bytes`, and its write bucket's
  `rate` (holds a second) and `burst`, which default to the node's
  `quarantine.hold_rate` and `quarantine.hold_burst`; other keys are ignored.
  `Ankusa.Edge.RateLimiter.hold_share/2` is the tenant's: its limit's `hold`
  over the node's values. The caller applies the stored-header policy to `env`
  first.
  """
  @spec put(atom(), Envelope.t(), reason(), share()) ::
          :ok
          | :hold_full
          | :full
          | {:rate_limited, pos_integer()}
          | {:error, :overload | :store_unavailable | :tenant_erasing}
  def put(instance, %Envelope{} = env, reason, %{max_hooks: _, max_bytes: _} = share)
      when reason in [:quota_exceeded, :suspended] do
    tenant = Tenants.normalize(env.tenant_id)

    if Gate.closed?(instance, tenant),
      do: {:error, :tenant_erasing},
      else: shared_put(instance, env, reason, tenant, share)
  rescue
    # The pen's tables went with the pen: it is restarting.
    ArgumentError -> {:error, :store_unavailable}
  catch
    :exit, _reason -> {:error, :store_unavailable}
  end

  defp shared_put(instance, env, reason, tenant, share) do
    %{max_hooks: max_hooks, max_bytes: max_bytes} = share
    held = Envelope.to_binary(%{env | seq: nil})

    {summary, size} =
      Quarantine.sized_summary(
        %{
          id: env.id,
          source_id: env.source_id,
          tenant_id: tenant,
          received_at: env.received_at,
          reason: reason
        },
        held
      )

    shares = Quarantine.shares_table(instance)

    # Charge, compare, undo: two racers at the edge of a share see different
    # counts, so a tenant never holds more than its share.
    [hooks, bytes] =
      :ets.update_counter(shares, tenant, [{2, 1}, {3, size}], {tenant, 0, 0, 0})

    if hooks > max_hooks or (bytes > max_bytes and hooks > 1) do
      uncharge(shares, tenant, 1, size, false)
      :hold_full
    else
      ops = [
        {:put, :quarantine, Keys.hold_summary(tenant, env.received_at, env.id), summary},
        {:put, :quarantine, Keys.hold_body(tenant, env.received_at, env.id), held}
      ]

      case bucketed_write(instance, tenant, share, ops, size) do
        :ok ->
          :ok

        refused ->
          uncharge(shares, tenant, 1, size, false)
          refused
      end
    end
  end

  # The tenant's write bucket, then the pen (the class's ceiling and waiting
  # writes, the pen's waiting writes, the group commit). A refusal after the
  # token was taken gives it back; one that did not answer keeps it.
  defp bucketed_write(instance, tenant, share, ops, size) do
    limits = Ankusa.config(instance).quarantine
    bucket = {:hold, tenant}
    rate = Map.get(share, :rate, limits.hold_rate)
    burst = Map.get(share, :burst, limits.hold_burst)

    case Quarantine.charge_bucket(instance, bucket, rate, burst) do
      {:error, {:rate_limited, retry_after_ms}} ->
        {:rate_limited, retry_after_ms}

      {:ok, increment} ->
        case Quarantine.write(instance, :policy, ops, size) do
          :ok ->
            :ok

          refused ->
            Quarantine.refund_bucket(instance, bucket, increment)
            refused
        end
    end
  end

  @doc """
  What `tenant` holds on this node: `%{hooks: n, bytes: n}`, from its share
  row. A tenant holding nothing, or a pen that is not running, is zeros.
  """
  @spec held(atom(), String.t()) :: %{hooks: non_neg_integer(), bytes: non_neg_integer()}
  def held(instance, tenant) do
    case :ets.lookup(Quarantine.shares_table(instance), tenant) do
      [{^tenant, hooks, bytes, _full}] -> %{hooks: hooks, bytes: bytes}
      [] -> %{hooks: 0, bytes: 0}
    end
  rescue
    ArgumentError -> %{hooks: 0, bytes: 0}
  end

  @doc false
  # Holds left the pen (a purge, a release, an expiry, an erase): each
  # `{tenant, hooks, bytes}` comes off that tenant's share, never below zero,
  # which clears the row's `full` flag and deletes a row left at zero, and their
  # sum comes off the class's counts.
  @spec released(atom(), [{String.t(), non_neg_integer(), non_neg_integer()}]) :: :ok
  def released(instance, rows) when is_list(rows) do
    shares = Quarantine.shares_table(instance)

    {hooks, bytes} =
      Enum.reduce(rows, {0, 0}, fn {tenant, hooks, bytes}, {all_hooks, all_bytes} ->
        uncharge(shares, tenant, hooks, bytes, true)
        {all_hooks + hooks, all_bytes + bytes}
      end)

    Quarantine.released(instance, :policy, bytes, hooks)
  end

  # Takes `hooks` and `bytes` off a share row, floored at zero (a give-back of
  # 0 is left out: with an increment of 0 the threshold is an upper bound, and
  # any count above it would be reset), clears `full` when holds left (not when
  # a refusal undoes its own charge), and deletes the row once both are zero.
  # The select-delete matches the zero row exactly, so a charge that lands in
  # between keeps it.
  defp uncharge(_shares, _tenant, 0, 0, _clear_full?), do: :ok

  defp uncharge(shares, tenant, hooks, bytes, clear_full?) do
    ops = for {pos, n} <- [{2, hooks}, {3, bytes}], n > 0, do: {pos, -n, 0, 0}
    :ets.update_counter(shares, tenant, ops, {tenant, 0, 0, 0})
    if clear_full?, do: :ets.update_element(shares, tenant, {4, 0})
    :ets.select_delete(shares, [{{tenant, 0, 0, :_}, [], [true]}])
    :ok
  rescue
    ArgumentError -> :ok
  end
end
