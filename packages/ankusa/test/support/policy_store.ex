defmodule Ankusa.Test.PolicyStore do
  @moduledoc """
  An in-memory fleet store with the policy callbacks of
  `Ankusa.RateLimiter.Store` (ADR 0007 §10), for `rate_limits.overrides:
  :fleet` without Redis: every instance whose `fleet.store` is
  `{Ankusa.Test.PolicyStore, agent: pid}` shares the agent `start/0` returned,
  so two instances in one VM are one fleet.

  It keeps what the Redis store keeps: the records by tenant, the version of
  each tenant's last change (a delete leaves its version with no record), a
  counter that starts at the clock in milliseconds and moves one step per
  change, and an id. `reset/1` loses everything as a flushed Redis would: a new
  id, and a counter that starts again above every version handed out. A write
  is checked as the Redis script checks it: every entry's `expected` against
  its tenant's last change, all of them before any is written, and a
  `{:conflict, …}` writes nothing and takes no version. A test makes it refuse
  every call (`down/1`, `up/1`), counts its calls (`calls/2`), reads what it
  holds (`records/1`, `versions/1`, `version/1`), can make a load page smaller
  (`start(page: n)`), and can hold a node's mirror behind without a sleep:
  after `hold_changes(agent, version)` a read of the changes answers none above
  `version` until `release_changes/1`. After `change_on_conflict(agent,
  records)` the next write it refuses is followed at once by those records
  written as another node's, so the node's retry of that write conflicts too.
  `write(agent, records)` stores records as they are, unchecked, each with a
  version of its own: what another release (a key this one does not know, a
  record that is not a JSON object) would have written.

  It counts no quota and claims no key: a hit is admitted, so it is no
  stand-in for `rate_limits.scope: :fleet` or `dedupe.scope: :fleet`. Under
  `MIX_ENV=test` it is compiled with the library, so the tenant policy drill
  uses it too.
  """

  @behaviour Ankusa.RateLimiter.Store

  @doc "Starts a store, linked to the caller. `page:` is a load page's size (1 000)."
  @spec start(keyword()) :: {:ok, pid()}
  def start(opts \\ []) do
    page = Keyword.get(opts, :page, 1_000)

    Agent.start_link(fn ->
      %{
        id: new_id(),
        version: System.os_time(:millisecond),
        records: %{},
        versions: %{},
        down: false,
        page: page,
        hold: nil,
        race: nil,
        calls: %{}
      }
    end)
  end

  @doc "`policy_changes/4` answers no change above `version` until `release_changes/1`."
  def hold_changes(agent, version), do: Agent.update(agent, &%{&1 | hold: version})

  @doc """
  The next `policy_put_many/3` answered `{:conflict, …}` is followed, in the
  same step, by `records` (`[{tenant, json | nil}]`) written as another node's
  write, each with a version of its own: a node that runs the write again over
  what the conflict answered meets a newer change. Once.
  """
  def change_on_conflict(agent, records), do: Agent.update(agent, &%{&1 | race: records})

  @doc """
  Store `records` (`[{tenant, json | nil}]`) as given, each with a version of
  its own, as another node or another release wrote them: no check of
  `expected`, no check of the JSON. Returns their versions, in order.
  """
  def write(agent, records) do
    Agent.get_and_update(agent, fn state ->
      Enum.map_reduce(records, state, fn {tenant, json}, state ->
        version = state.version + 1
        {version, state |> Map.put(:version, version) |> put_record(tenant, json, version)}
      end)
    end)
  end

  @doc "`policy_changes/4` answers every change again."
  def release_changes(agent), do: Agent.update(agent, &%{&1 | hold: nil})

  @doc "Every later call answers `{:error, :econnrefused}`."
  def down(agent), do: Agent.update(agent, &%{&1 | down: true})

  @doc "Calls are answered again."
  def up(agent), do: Agent.update(agent, &%{&1 | down: false})

  @doc "Lose every record and version, under a new id; the counter starts above the last one."
  def reset(agent) do
    Agent.update(agent, fn state ->
      %{
        state
        | id: new_id(),
          version: max(System.os_time(:millisecond), state.version + 1),
          records: %{},
          versions: %{}
      }
    end)
  end

  @doc "`%{tenant => json}`: every record held."
  def records(agent), do: Agent.get(agent, & &1.records)

  @doc "`%{tenant => version}`: the version of every tenant's last change, deletes included."
  def versions(agent), do: Agent.get(agent, & &1.versions)

  @doc "The store's id."
  def id(agent), do: Agent.get(agent, & &1.id)

  @doc "The version counter: the last version handed out."
  def version(agent), do: Agent.get(agent, & &1.version)

  @doc "How many times `callback` was called (refused calls included)."
  def calls(agent, callback), do: Agent.get(agent, &Map.get(&1.calls, callback, 0))

  # ── the behaviour ───────────────────────────────────────────────────────────

  def child_spec(opts), do: %{id: __MODULE__, start: {__MODULE__, :start_link, [opts]}}

  @impl true
  def start_link(_opts), do: :ignore

  @impl true
  def hit(_instance, _charges, _quota, _claim, _timeout_ms), do: :ok

  @impl true
  def quota_refund(_instance, _quota, _timeout_ms), do: :ok

  @impl true
  def quota_usage(_instance, _tenant, _window, _timeout_ms),
    do: {:ok, %{hooks: 0, bytes: 0, counted_since: nil}}

  @impl true
  def quota_reset(_instance, _tenant, _window, _timeout_ms), do: :ok

  @impl true
  def quota_announced(_instance, _tenant, _window, _threshold, _timeout_ms), do: :ok

  @impl true
  def reset(_instance, _tenant, _timeout_ms), do: :ok

  @impl true
  def policy_put_many(instance, entries, timeout_ms) do
    call(instance, :policy_put_many, timeout_ms, fn state ->
      conflicts =
        Enum.flat_map(entries, fn {tenant, _json, expected} ->
          last = Map.get(state.versions, tenant, 0)
          if last > expected, do: [{tenant, Map.get(state.records, tenant), last}], else: []
        end)

      if conflicts == [] do
        {versions, state} =
          Enum.map_reduce(entries, state, fn {tenant, json, _expected}, state ->
            version = state.version + 1
            {version, state |> Map.put(:version, version) |> put_record(tenant, json, version)}
          end)

        {{:ok, versions}, state}
      else
        {{:conflict, conflicts}, race(state)}
      end
    end)
  end

  @impl true
  def policy_changes(instance, since, limit, timeout_ms) do
    call(instance, :policy_changes, timeout_ms, fn state ->
      held = state.hold

      changes =
        state.versions
        |> Enum.filter(fn {_tenant, version} ->
          version > since and (held == nil or version <= held)
        end)
        |> Enum.sort_by(&elem(&1, 1))
        |> Enum.take(limit)
        |> Enum.map(fn {tenant, version} -> {tenant, Map.get(state.records, tenant), version} end)

      {{:ok, state.id, changes}, state}
    end)
  end

  @impl true
  def policy_load(instance, cursor, timeout_ms) do
    call(instance, :policy_load, timeout_ms, fn state ->
      page =
        state.records
        |> Enum.filter(fn {tenant, _json} -> cursor == nil or tenant > cursor end)
        |> Enum.sort()
        |> Enum.take(state.page)
        |> Enum.map(fn {tenant, json} -> {tenant, json, Map.fetch!(state.versions, tenant)} end)

      next = if length(page) < state.page, do: :done, else: page |> List.last() |> elem(0)
      {{:ok, state.id, page, next, state.version}, state}
    end)
  end

  @impl true
  def policy_import(instance, entries, timeout_ms) do
    call(instance, :policy_import, timeout_ms, fn state ->
      Enum.reduce(entries, {{:ok, 0}, state}, fn {tenant, json}, {{:ok, n}, state} ->
        if Map.has_key?(state.records, tenant) do
          {{:ok, n}, state}
        else
          version = state.version + 1
          {{:ok, n + 1}, state |> Map.put(:version, version) |> put_record(tenant, json, version)}
        end
      end)
    end)
  end

  @impl true
  def policy_forget(instance, tenant, timeout_ms) do
    call(instance, :policy_forget, timeout_ms, fn state ->
      {:ok,
       %{
         state
         | records: Map.delete(state.records, tenant),
           versions: Map.delete(state.versions, tenant)
       }}
    end)
  end

  # ── internals ───────────────────────────────────────────────────────────────

  defp race(%{race: nil} = state), do: state

  defp race(%{race: records} = state) do
    Enum.reduce(records, %{state | race: nil}, fn {tenant, json}, state ->
      version = state.version + 1
      state |> Map.put(:version, version) |> put_record(tenant, json, version)
    end)
  end

  defp put_record(state, tenant, nil, version) do
    %{
      state
      | records: Map.delete(state.records, tenant),
        versions: Map.put(state.versions, tenant, version)
    }
  end

  defp put_record(state, tenant, json, version) do
    %{
      state
      | records: Map.put(state.records, tenant, json),
        versions: Map.put(state.versions, tenant, version)
    }
  end

  defp call(instance, callback, timeout_ms, fun) do
    {_mod, opts} = Ankusa.config(instance).fleet.store

    Agent.get_and_update(
      Keyword.fetch!(opts, :agent),
      fn state ->
        state = %{state | calls: Map.update(state.calls, callback, 1, &(&1 + 1))}
        if state.down, do: {{:error, :econnrefused}, state}, else: fun.(state)
      end,
      timeout_ms
    )
  end

  defp new_id, do: Base.encode16(:crypto.strong_rand_bytes(8), case: :lower)
end
