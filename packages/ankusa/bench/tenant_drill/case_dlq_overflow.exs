# DLQ-3 (ADR 0009 §3): the overflow sink, through the real edge and admin
# routers, on nodes with roles `[:edge, :dispatch]` (nothing is archived) and
# `queue.dlq.max_rows_per_tenant: 2`, whose source `dead` has a sink that fails
# every delivery for good.
#
#   * with an overflow sink that records: tenant `noisy`'s five hooks die and
#     one `DlqReaper.reap/1` evicts three. The sink received exactly the three
#     oldest, each with the hook's own id and body and a `dead_letter` naming
#     sink 0, the class `permanent`, the reason `GET /v1/dlq` showed for it and
#     the row's attempts; `GET /v1/dlq?tenant=noisy` has `total` 2; the
#     `dlq.evict` audit row says `published` 3; the three hooks are gone from
#     the store and the other two are not; `noisy`'s next hook is `201`;
#   * with an overflow sink that answers `{:error, :down}`: a pass evicts
#     nothing, `ankusa_dlq_overflow_total{result="failed"}` is above 0 and
#     `noisy`'s next hook is `503 dlq_tenant_full`;
#   * with one that answers `{:error, {:permanent, :unauthorized}}` for every
#     row and twenty rows over the share: a pass offers each of the twenty-two
#     rows once, evicts nothing, is not `stalled` (every refusal is remembered,
#     so none of them is offered again for an hour), and `next_delay/1` is
#     10 000 ms;
#   * with `retention_days: 1` and the recording sink: twelve rows three days
#     old, two for each of six tenants (all within their share), and `noisy`'s
#     five rows; one `reap(chunk: 2, max_chunks: 4)` publishes and evicts
#     `noisy`'s three oldest first, then four of the aged rows, and leaves
#     eight; `noisy`'s next hook is `201`.
#
# `DlqReaper.reap/2` is called directly, so nothing waits on a timer. The aged
# rows die through the real pipeline and are then moved three days back by the
# case's own helper, which rewrites their two dead keys (`?x`, `?X`) in one
# synced batch, as `deliveries_test.exs`'s retention cases write rows with an
# old death time.

alias Ankusa.Queue.{Deliveries, DlqReaper, Tenants}
alias Ankusa.Queue.Deliveries.Counters
alias Ankusa.Store
alias Ankusa.Store.Keys
alias Bench.TenantDrill, as: Drill

defmodule Bench.TenantDrill.DlqOverflow.GoneSink do
  @moduledoc false
  # The source's sink: every delivery fails for good, as a `410` does.
  @behaviour Ankusa.Sink

  @impl true
  def deliver(_env, _ctx, _opts), do: {:error, {:permanent, :gone}}
end

defmodule Bench.TenantDrill.DlqOverflow.Recorder do
  @moduledoc false
  # An overflow sink that confirms, telling the case what it was given.
  @behaviour Ankusa.Sink

  @impl true
  def deliver(env, ctx, opts) do
    send(Keyword.fetch!(opts, :pid), {:overflow, env.id, env.body, ctx.dead_letter})
    :ok
  end
end

defmodule Bench.TenantDrill.DlqOverflow.Down do
  @moduledoc false
  # An overflow sink that is down.
  @behaviour Ankusa.Sink

  @impl true
  def deliver(_env, _ctx, _opts), do: {:error, :down}
end

defmodule Bench.TenantDrill.DlqOverflow.Unauthorized do
  @moduledoc false
  # An overflow sink whose credential was revoked: every row refused for good.
  @behaviour Ankusa.Sink

  @impl true
  def deliver(_env, _ctx, opts) do
    send(Keyword.fetch!(opts, :pid), :unauthorized_call)
    {:error, {:permanent, :unauthorized}}
  end
end

fn ->
  alias Bench.TenantDrill.DlqOverflow.{Down, GoneSink, Recorder, Unauthorized}

  sources = %{
    "dead" => [
      verifier: {Ankusa.Verifier.None, []},
      trust_url_tenant: true,
      sinks: [{GoneSink, []}]
    ]
  }

  node = fn dlq ->
    Drill.edge(
      roles: [:edge, :dispatch],
      queue: %{dlq: Map.merge(%{max_rows_per_tenant: 2}, dlq)},
      sources: sources
    )
  end

  # `n` of `tenant`'s hooks into the dead sink, settled; their bodies by id.
  kill = fn config, tenant, n ->
    bodies =
      for i <- 1..n, into: %{} do
        body = ~s({"tenant":"#{tenant}","n":#{i}})
        {201, %{"id" => id}, _headers} = Drill.post(config, tenant, "dead", body)
        {id, body}
      end

    Drill.delivered(config)
    bodies
  end

  dead_of = fn config, tenant ->
    {:ok, ord} = Tenants.ord(config.instance, tenant)
    {:ok, %{dead: dead}} = Counters.read(config.instance, ord)
    dead
  end

  # The ids of `tenant`'s hooks the store holds.
  hook_ids = fn config, tenant ->
    %{lo: lo, hi: hi} = Keys.family(:hooks)

    {:ok, ids} =
      Store.fold(config.instance, :hooks, {lo, hi}, [], fn _key, bin, acc ->
        {:ok, env} = Ankusa.Envelope.from_binary(bin)
        {:cont, if(env.tenant_id == tenant, do: [env.id | acc], else: acc)}
      end)

    MapSet.new(ids)
  end

  # Moves every dead row of `tenant` three days back: its two dead keys are
  # rewritten with the older time, in one synced batch.
  age = fn config, tenant ->
    {:ok, ord} = Tenants.ord(config.instance, tenant)
    {:ok, candidates, _last, true} = Deliveries.dead_candidates_of(config.instance, ord, 1_000)
    shift = 3 * 86_400_000

    ops =
      Enum.flat_map(candidates, fn {key, seq, sink, ^ord, _source, _id} ->
        {at, ^seq, ^sink} = Keys.decode_dead(key)
        {:ok, owner} = Store.get(config.instance, :index, key)

        [
          {:delete, :index, key},
          {:delete, :index, Keys.dead_by_tenant(ord, at, seq, sink)},
          {:put, :index, Keys.dead(at - shift, seq, sink), owner},
          {:put, :index, Keys.dead_by_tenant(ord, at - shift, seq, sink), <<>>}
        ]
      end)

    :ok = Store.write(config.instance, ops, sync: true)
  end

  overflowed = fn ->
    Stream.repeatedly(fn ->
      receive do
        {:overflow, id, body, dead_letter} -> {id, body, dead_letter}
      after
        0 -> nil
      end
    end)
    |> Enum.take_while(& &1)
  end

  # ── a recording overflow sink ──────────────────────────────────────────
  config = node.(%{overflow_sink: {Recorder, pid: self()}})
  bodies = kill.(config, "noisy", 5)
  dead = dead_of.(config, "noisy")
  {200, listed, _headers} = Drill.admin(config, :get, "/v1/dlq?tenant=noisy")

  # The rows oldest first, with the reason the DLQ listing gave and the row's
  # attempts.
  rows =
    listed["entries"]
    |> Enum.sort_by(&{&1["dead_lettered_at"], &1["seq"]})
    |> Enum.map(fn entry ->
      {:ok, row} = Deliveries.row(config.instance, entry["seq"], entry["sink"])
      Map.put(entry, "attempts", row.attempts)
    end)

  oldest_ids = rows |> Enum.take(3) |> Enum.map(& &1["id"])
  {:ok, %{evicted: evicted}} = DlqReaper.reap(config.instance)
  sent = overflowed.()
  sent_ids = Enum.map(sent, &elem(&1, 0))

  context_keys = ~w(sink error_class reason attempts dead_lettered_at)a

  context_ok? =
    sent != [] and
      Enum.all?(sent, fn {id, body, dead_letter} ->
        row = Enum.find(rows, &(&1["id"] == id))

        body == bodies[id] and Enum.sort(Map.keys(dead_letter)) == Enum.sort(context_keys) and
          dead_letter.sink == 0 and dead_letter.error_class == :permanent and
          dead_letter.reason == row["reason"] and dead_letter.attempts == row["attempts"] and
          dead_letter.dead_lettered_at == row["dead_lettered_at"]
      end)

  {200, after_dlq, _headers} = Drill.admin(config, :get, "/v1/dlq?tenant=noisy")
  {:ok, %{entries: audit}} = Ankusa.Audit.list(config.instance, action: "dlq.evict")
  audit_published = audit |> Enum.map(& &1.detail["published"]) |> Enum.sum()
  stored = hook_ids.(config, "noisy")
  kept_ids = MapSet.new(Map.keys(bodies)) |> MapSet.difference(MapSet.new(oldest_ids))
  {next, _body, _headers} = Drill.post(config, "noisy", "demo", ~s({"n":6}))
  Drill.stop(config)

  # ── an overflow sink that is down ──────────────────────────────────────
  down = node.(%{overflow_sink: {Down, []}})
  kill.(down, "noisy", 5)
  {:ok, %{evicted: down_evicted}} = DlqReaper.reap(down.instance)
  down_failed = Drill.metric(down, "ankusa_dlq_overflow_total", result: "failed")
  {down_next, down_body, _headers} = Drill.post(down, "noisy", "demo", ~s({"n":6}))
  Drill.stop(down)

  # ── an overflow sink that refuses every row ────────────────────────────
  unauthorized = node.(%{overflow_sink: {Unauthorized, pid: self()}})
  kill.(unauthorized, "noisy", 22)
  {:ok, unauthorized_result} = DlqReaper.reap(unauthorized.instance)

  unauthorized_calls =
    Stream.repeatedly(fn ->
      receive do
        :unauthorized_call -> true
      after
        0 -> nil
      end
    end)
    |> Enum.take_while(& &1)
    |> length()

  unauthorized_next_ms = DlqReaper.next_delay({:ok, unauthorized_result})
  Drill.stop(unauthorized)

  # ── an aged backlog bigger than a pass's budget ─────────────────────────
  aged = node.(%{retention_days: 1, overflow_sink: {Recorder, pid: self()}})
  aged_tenants = for t <- 1..6, do: "aged#{t}"

  aged_ids =
    for tenant <- aged_tenants, reduce: MapSet.new() do
      acc ->
        ids = kill.(aged, tenant, 2) |> Map.keys()
        age.(aged, tenant)
        MapSet.union(acc, MapSet.new(ids))
    end

  aged_before = aged_tenants |> Enum.map(&dead_of.(aged, &1)) |> Enum.sum()
  kill.(aged, "noisy", 5)
  {200, noisy_listed, _headers} = Drill.admin(aged, :get, "/v1/dlq?tenant=noisy")

  noisy_oldest =
    noisy_listed["entries"]
    |> Enum.sort_by(&{&1["dead_lettered_at"], &1["seq"]})
    |> Enum.take(3)
    |> Enum.map(& &1["id"])

  {:ok, _result} = DlqReaper.reap(aged.instance, chunk: 2, max_chunks: 4)
  aged_sent = overflowed.() |> Enum.map(&elem(&1, 0))
  {first, rest} = Enum.split(aged_sent, 3)

  aged_order =
    if Enum.sort(first) == Enum.sort(noisy_oldest) and rest != [] and
         Enum.all?(rest, &MapSet.member?(aged_ids, &1)),
       do: "noisy_first",
       else: "other"

  aged_left = aged_tenants |> Enum.map(&dead_of.(aged, &1)) |> Enum.sum()
  {aged_noisy_next, _body, _headers} = Drill.post(aged, "noisy", "demo", ~s({"n":6}))
  Drill.stop(aged)

  checks = [
    {dead == 5, "noisy's five hooks left #{dead} dead rows, not 5"},
    {length(sent) == 3, "the overflow sink received #{length(sent)} dead letters, not 3"},
    {Enum.sort(sent_ids) == Enum.sort(oldest_ids),
     "the overflow sink received #{inspect(sent_ids)}, not the three oldest #{inspect(oldest_ids)}"},
    {context_ok?, "a dead letter's body or context is not its row's: #{inspect(sent)}"},
    {evicted == 3, "the pass evicted #{evicted} rows, not 3"},
    {after_dlq["total"] == 2,
     "GET /v1/dlq?tenant=noisy has total #{inspect(after_dlq["total"])}"},
    {audit_published == 3, "the dlq.evict audit rows say published #{audit_published}"},
    {stored == kept_ids,
     "the store holds noisy's hooks #{inspect(MapSet.to_list(stored))}, not the two kept"},
    {next == 201, "noisy's next hook answered #{next}"},
    {down_evicted == 0, "with the overflow sink down a pass evicted #{down_evicted} rows"},
    {is_number(down_failed) and down_failed > 0,
     "ankusa_dlq_overflow_total{result=failed} is #{inspect(down_failed)}"},
    {down_next == 503 and is_map(down_body) and down_body["error"] == "dlq_tenant_full",
     "with the overflow sink down noisy's next hook answered #{down_next} #{inspect(down_body)}"},
    {unauthorized_calls == 22,
     "a sink refusing every row was offered #{unauthorized_calls} attempts, not 22"},
    {unauthorized_result.evicted == 0 and not unauthorized_result.stalled,
     "the refused pass answered #{inspect(unauthorized_result)}"},
    {unauthorized_next_ms == 10_000, "the refused pass's next_delay is #{unauthorized_next_ms}"},
    {aged_before == 12, "the aged backlog holds #{aged_before} rows, not 12"},
    {aged_order == "noisy_first",
     "the aged pass published #{inspect(aged_sent)}; noisy's oldest are #{inspect(noisy_oldest)}"},
    {aged_noisy_next == 201, "after the aged pass noisy's next hook answered #{aged_noisy_next}"},
    {aged_before - aged_left == 4, "the aged pass evicted #{aged_before - aged_left} aged rows"},
    {aged_left == 8, "the aged pass left #{aged_left} aged rows, not 8"}
  ]

  case Enum.find(checks, fn {ok?, _why} -> not ok? end) do
    nil ->
      {:ok,
       dead: dead,
       published: length(sent),
       oldest: Enum.sort(sent_ids) == Enum.sort(oldest_ids),
       context: Enum.map(context_keys, &Atom.to_string/1),
       evicted: evicted,
       left: after_dlq["total"],
       audit_published: audit_published,
       hooks_left: MapSet.size(stored),
       next: next,
       down_evicted: down_evicted,
       down_failed: "counted",
       down_next: down_next,
       unauthorized_calls: unauthorized_calls,
       unauthorized_next_ms: unauthorized_next_ms,
       aged_order: aged_order,
       aged_noisy_next: aged_noisy_next,
       aged_evicted: aged_before - aged_left,
       aged_left: aged_left}

    {false, why} ->
      {:error, why}
  end
end
