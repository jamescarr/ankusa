defmodule Ankusa.Edge.PolicySync do
  @moduledoc """
  This node's mirror of the fleet's overrides and suspensions
  (`rate_limits.overrides: :fleet`, ADR 0007 §10).

  Under that key every tenant's runtime override and suspension is one record
  in `fleet.store` (`Ankusa.RateLimiter.Store`'s policy callbacks), and a write
  on any node goes there first (`Ankusa.Edge.RateLimiter`). This process copies
  the records into the rate limiter's tables, which the request path reads, and
  so into the `r:` and `p:` rows the rate limiter keeps as a cache
  (`Ankusa.Edge.RateLimiter.apply_remote/2`).

  ## Boot

  It starts after the rate limiter, which has loaded the cache, and before the
  batchers and the listener, and spends at most 10 s on its first load:

    1. It reads which store it followed last and up to which version (the
       store row `m:policy_store`).
    2. When it has followed none, or the store answers with another id (the
       key was just switched on, or the store lost its data), it first offers
       this node's own overrides and suspensions (`policy_import`, 1 000
       tenants a call): the store takes each one only where it holds none, so a
       deployment that turns the key on keeps its overrides, and a store that
       lost its data is filled again from the nodes' caches.
    3. It loads the whole store (`policy_load`) and applies it. Only when the
       store's id is the one it followed does it also drop the overrides and
       suspensions the store no longer holds.
    4. It writes the store's id and the version from before the load.

  A store that does not answer leaves the cache in force; the sequence is run
  again every second until it finishes. `loaded?/1` says whether it has, and
  `version/1` up to which version of the store the rate limiter's tables are
  current: what `Ankusa.Lifecycle.reconcile/2` waits for before it settles a
  suspension write this node did not see finish, and what a write on this node
  is conditional on (`Ankusa.Edge.RateLimiter`, "Overrides in a fleet"): a
  node that has not loaded writes nothing.

  ## Every second

  Once loaded it reads the changes above its version (`policy_changes`), page
  after page of 1 000 until a page comes back short (100 pages a tick at most),
  so a burst of bulk writes arrives whole, and moves its version to each
  page's highest. A store with an id it does not know sends it through the boot
  sequence again. A change made on another node is in force here within about
  a second.

  `[:ankusa, :fleet, :degraded]` with `kind: :policy` is emitted every second:
  `1` while the mirror is not loaded or its last call to the store failed (the
  node serves what it last knew), else `0`. A warning is logged at most once a
  minute while it is `1`.
  """

  use GenServer

  require Logger

  alias Ankusa.Edge.RateLimiter
  alias Ankusa.Store
  alias Ankusa.Store.Keys
  alias Ankusa.Tenant.Suspension

  @tick_ms 1_000
  @page 1_000
  @max_pages 100
  @import_batch 1_000
  @call_timeout_ms 1_000
  @boot_budget_ms 10_000
  @log_every_ms 60_000
  @row_version 1

  # ── API ─────────────────────────────────────────────────────────────────────

  @spec start_link(keyword()) :: GenServer.on_start()
  def start_link(opts) do
    instance = Keyword.fetch!(opts, :instance)
    GenServer.start_link(__MODULE__, opts, name: Ankusa.via(instance, :policy_sync))
  end

  @spec child_spec(keyword()) :: Supervisor.child_spec()
  def child_spec(opts) do
    %{id: {__MODULE__, Keyword.fetch!(opts, :instance)}, start: {__MODULE__, :start_link, [opts]}}
  end

  @doc """
  Whether this node has loaded the fleet's records since it booted, and still
  follows the store it loaded them from. `false` while the process is not
  running.
  """
  @spec loaded?(atom()) :: boolean()
  def loaded?(instance) do
    :ets.lookup(table(instance), :loaded) == [{:loaded, true}]
  rescue
    ArgumentError -> false
  end

  @doc """
  The version of the fleet store this node's mirror is current to, while it is
  loaded into the rate limiter's tables as they are now: `:error` before the
  first load, while it loads again, and once the rate limiter restarted (its
  tables, read from the cache, are then the store's as of no known version
  until this process has loaded them again).
  """
  @spec version(atom()) :: {:ok, pos_integer()} | :error
  def version(instance) do
    with [{:loaded, true}] <- :ets.lookup(table(instance), :loaded),
         [{:mirror, version, tid}] <- :ets.lookup(table(instance), :mirror),
         ^tid <- :ets.whereis(Suspension.table(instance)) do
      {:ok, version}
    else
      _not_current -> :error
    end
  rescue
    ArgumentError -> :error
  end

  @doc """
  Remove every trace of `tenant` from the fleet store (its erase): its record
  and its version, so no node mirrors it again. `:ok` without anything to do
  unless `rate_limits.overrides: :fleet`; `{:error, :store_unavailable}` when
  the store does not answer.
  """
  @spec forget(atom(), String.t()) :: :ok | {:error, :store_unavailable}
  def forget(instance, tenant) do
    case Ankusa.config(instance) do
      %{rate_limits: %{overrides: :fleet}, fleet: %{store: {store, _opts}}} ->
        case guarded(fn -> store.policy_forget(instance, tenant, @call_timeout_ms) end) do
          :ok ->
            :ok

          other ->
            Logger.error(
              "[ankusa] could not remove tenant #{inspect(tenant)} from the fleet store: " <>
                inspect(other)
            )

            {:error, :store_unavailable}
        end

      _node ->
        :ok
    end
  end

  @doc false
  # Run a tick now and wait for it: what a test calls instead of sleeping.
  @spec sync(atom()) :: :ok
  def sync(instance), do: GenServer.call(Ankusa.via(instance, :policy_sync), :sync, 60_000)

  # ── process ─────────────────────────────────────────────────────────────────

  @impl true
  def init(opts) do
    instance = Keyword.fetch!(opts, :instance)
    %{fleet: %{store: {store, _opts}}} = Ankusa.config(instance)

    :ets.new(table(instance), [:named_table, :protected, :set, read_concurrency: true])
    :ets.insert(table(instance), {:loaded, false})

    {store_id, version} = read_row(instance)

    state = %{
      instance: instance,
      store: store,
      store_id: store_id,
      version: version,
      loaded: false,
      failed: false,
      last_log_at: nil,
      tables: nil
    }

    state = boot(state, System.monotonic_time(:millisecond) + @boot_budget_ms)
    Process.send_after(self(), :tick, @tick_ms)
    {:ok, report(state)}
  end

  @impl true
  def handle_info(:tick, state) do
    state = tick(state)
    Process.send_after(self(), :tick, @tick_ms)
    {:noreply, state}
  end

  def handle_info(_message, state), do: {:noreply, state}

  @impl true
  def handle_call(:sync, _from, state), do: {:reply, :ok, tick(state)}

  defp tick(%{loaded: true} = state), do: state |> poll(0) |> report()
  defp tick(state), do: state |> boot(:infinity) |> report()

  # ── boot ────────────────────────────────────────────────────────────────────

  defp boot(state, deadline) do
    case boot_once(state, deadline) do
      {:ok, state} ->
        # The rate limiter's tables this load went into: a restart of it
        # starts them again from the cache (`version/1`).
        tables = :ets.whereis(Suspension.table(state.instance))

        :ets.insert(table(state.instance), [
          {:mirror, state.version, tables},
          {:loaded, true}
        ])

        %{state | loaded: true, failed: false, tables: tables}

      # The store's id changed between the probe and the load: it lost its
      # data meanwhile, so the offer has to be made again.
      :changed ->
        if past?(deadline), do: failed(state, :deadline), else: boot(state, deadline)

      {:error, reason} ->
        failed(state, reason)
    end
  end

  defp boot_once(state, deadline) do
    with {:ok, id} <- probe(state),
         :ok <- offer(state, id),
         {:ok, version, seen} <- load(state, id, nil, nil, MapSet.new(), deadline),
         :ok <- prune(state, id, seen, version),
         :ok <- write_row(state.instance, id, version, sync: true) do
      {:ok, %{state | store_id: id, version: version}}
    end
  end

  # The store's id: one change at most, from the version this node knows.
  defp probe(state) do
    case call(state, :policy_changes, [state.version, 1]) do
      {:ok, id, _entries} -> {:ok, id}
      other -> {:error, other}
    end
  end

  # A store this node has not followed gets this node's own records where it
  # holds none: the overrides of a deployment that turns the key on, or the
  # cache of a node whose store lost its data.
  defp offer(%{store_id: id}, id), do: :ok

  defp offer(%{instance: instance} = state, _id) do
    instance
    |> RateLimiter.policy_tenants()
    |> Enum.chunk_every(@import_batch)
    |> Enum.reduce_while(:ok, fn tenants, :ok ->
      entries =
        Enum.flat_map(tenants, fn tenant ->
          case RateLimiter.policy_record(instance, tenant) do
            nil -> []
            record -> [{tenant, record}]
          end
        end)

      case call(state, :policy_import, [entries]) do
        {:ok, _imported} -> {:cont, :ok}
        other -> {:halt, {:error, other}}
      end
    end)
  end

  # The whole store, page after page, each page applied as it comes. The id
  # and the version are the first page's: the version from before the scan.
  defp load(state, id, cursor, version, seen, deadline) do
    case call(state, :policy_load, [cursor]) do
      {:ok, page_id, _entries, _next, _version} when cursor == nil and page_id != id ->
        :changed

      {:ok, _page_id, entries, next, page_version} ->
        version = version || page_version
        :ok = RateLimiter.apply_remote(state.instance, entries)

        seen =
          Enum.reduce(entries, seen, fn {tenant, _json, _v}, acc -> MapSet.put(acc, tenant) end)

        cond do
          next == :done -> {:ok, version, seen}
          past?(deadline) -> {:error, :deadline}
          true -> load(state, id, next, version, seen, deadline)
        end

      other ->
        {:error, other}
    end
  end

  # Only a store this node followed may take overrides away from it: one it
  # has not followed may be one that lost its data, and the nodes' caches are
  # what fills it again. Either way a tenant this node could not read whole
  # and the store no longer holds loses its mark: with the overrides and
  # suspensions offered first, such a tenant has none here to take away.
  defp prune(%{store_id: followed, instance: instance}, id, seen, version) do
    marked = Map.keys(RateLimiter.unreadable(instance))
    held = if followed == id, do: RateLimiter.policy_tenants(instance) ++ marked, else: marked

    gone =
      for tenant <- Enum.uniq(held),
          not MapSet.member?(seen, tenant),
          do: {tenant, nil, version}

    RateLimiter.apply_remote(instance, gone)
  end

  # ── every second ────────────────────────────────────────────────────────────

  defp poll(state, pages) do
    case call(state, :policy_changes, [state.version, @page]) do
      {:ok, id, entries} when id == state.store_id ->
        state = apply_page(state, entries)

        if length(entries) < @page or pages + 1 >= @max_pages,
          do: %{state | failed: false},
          else: poll(state, pages + 1)

      {:ok, _other_id, _entries} ->
        Logger.warning(
          "[ankusa] the fleet's policy store has another id: it lost its data; " <>
            "offering this node's overrides and suspensions to it, then loading it again"
        )

        :ets.insert(table(state.instance), {:loaded, false})
        boot(%{state | loaded: false}, :infinity)

      other ->
        failed(state, other)
    end
  end

  defp apply_page(state, []), do: state

  defp apply_page(%{instance: instance} = state, entries) do
    :ok = RateLimiter.apply_remote(instance, entries)
    version = entries |> Enum.map(&elem(&1, 2)) |> Enum.max()

    if version > state.version do
      # Published first: a write on this node checks its tenants against it
      # (`version/1`), and until it moves a tenant just applied reads as
      # unread there, so the write would be refused for nothing.
      :ets.insert(table(instance), {:mirror, version, state.tables})
      _ = write_row(instance, state.store_id, version, sync: false)
      %{state | version: version}
    else
      state
    end
  end

  # ── the row ─────────────────────────────────────────────────────────────────

  defp read_row(instance) do
    case Store.get(instance, :default, Keys.meta("policy_store")) do
      {:ok, <<@row_version, version::64, store_id::binary>>} -> {store_id, version}
      _none -> {nil, 0}
    end
  end

  defp write_row(instance, store_id, version, opts) do
    row = <<@row_version, version::64, store_id::binary>>

    case Store.write(instance, [{:put, :default, Keys.meta("policy_store"), row}], opts) do
      :ok -> :ok
      {:error, reason} -> {:error, {:store, reason}}
    end
  end

  # ── helpers ─────────────────────────────────────────────────────────────────

  defp call(%{instance: instance, store: store}, fun, args) do
    guarded(fn -> apply(store, fun, [instance | args] ++ [@call_timeout_ms]) end)
  end

  defp guarded(fun) do
    fun.()
  catch
    kind, reason -> {:error, {kind, reason}}
  end

  defp failed(state, reason) do
    Logger.debug("[ankusa] fleet policy store call failed: #{inspect(reason)}")
    %{state | failed: true}
  end

  defp past?(:infinity), do: false
  defp past?(deadline), do: System.monotonic_time(:millisecond) >= deadline

  # The gauge says what is true now; the log says it once a minute.
  defp report(%{instance: instance} = state) do
    degraded? = not state.loaded or state.failed

    Ankusa.Telemetry.emit([:fleet, :degraded], %{degraded: if(degraded?, do: 1, else: 0)}, %{
      instance: instance,
      kind: :policy
    })

    now = System.monotonic_time(:millisecond)

    if degraded? and (state.last_log_at == nil or now - state.last_log_at >= @log_every_ms) do
      Logger.warning(
        "[ankusa] the fleet's policy store is not answering: serving the overrides and " <>
          "suspensions this node last knew (loaded: #{state.loaded})"
      )

      %{state | last_log_at: now}
    else
      state
    end
  end

  # The instance name is operator config: one atom per instance, never request input.
  # sobelow_skip ["DOS.BinToAtom"]
  defp table(instance), do: :"ankusa_policy_sync_#{instance}"
end
