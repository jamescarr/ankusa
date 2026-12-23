# DLQ-1 (ADR 0009 §1): a tenant's share of the dead-letter queue, through the
# real edge and admin routers.
#
#   * a node with roles `[:edge, :dispatch]` (nothing is archived) and
#     `queue.dlq.max_rows_per_tenant: 2`: tenant `noisy` sends three hooks to a
#     source whose sink fails permanently, and all three die; one
#     `DlqReaper.reap/1` evicts nothing, so `noisy`'s next hook is `503
#     dlq_tenant_full` with `Retry-After: 60` while tenant `quiet`'s is `201`;
#     `ankusa_dlq_full` is 0 and `ankusa_dlq_tenants_full` is 1. After a restart
#     and one pass `noisy` is still refused;
#   * the same with the `:storage` role (`storage.roll_ms: 0`, the compactor
#     ticked until `ankusa_queue_archive_pending` is 0): the pass evicts the
#     oldest of the three (`ankusa_dlq_evicted_total{reason="max_rows_per_tenant"}`
#     is 1, `GET /v1/dlq?tenant=noisy` has `total` 2) and `noisy`'s next hook is
#     `201`.
#
# `DlqReaper.reap/1` and `Storage.Compactor.tick/1` are called directly, so
# nothing waits on a timer.

alias Ankusa.Queue.DlqReaper
alias Ankusa.Queue.Deliveries.Counters
alias Ankusa.Storage.Compactor
alias Bench.TenantDrill, as: Drill

defmodule Bench.TenantDrill.DlqShare.GoneSink do
  @moduledoc false
  # Every delivery fails for good, as a destination answering `410` does.
  @behaviour Ankusa.Sink

  @impl true
  def deliver(_env, _ctx, _opts), do: {:error, {:permanent, :gone}}
end

fn ->
  sources = %{
    "dead" => [
      verifier: {Ankusa.Verifier.None, []},
      trust_url_tenant: true,
      sinks: [{Bench.TenantDrill.DlqShare.GoneSink, []}]
    ]
  }

  share = %{dlq: %{max_rows_per_tenant: 2}}

  # Three of `noisy`'s hooks into the dead sink, settled: the node's dead count.
  kill_three = fn config ->
    for n <- 1..3, do: {201, _, _} = Drill.post(config, "noisy", "dead", ~s({"n":#{n}}))
    Drill.delivered(config)
    {:ok, %{dead: dead}} = Counters.read(config.instance, 0)
    dead
  end

  retry_after = fn headers ->
    case List.keyfind(headers, "retry-after", 0) do
      {_, value} -> value
      nil -> nil
    end
  end

  # ── nothing archived ────────────────────────────────────────────────────
  config = Drill.edge(roles: [:edge, :dispatch], queue: share, sources: sources)
  dead = kill_three.(config)
  {:ok, %{evicted: evicted}} = DlqReaper.reap(config.instance)

  {noisy, noisy_body, noisy_headers} = Drill.post(config, "noisy", "dead", ~s({"n":4}))
  {quiet, _body, _headers} = Drill.post(config, "quiet", "demo", ~s({"n":5}))
  node_full = Drill.metric(config, "ankusa_dlq_full")
  tenants_full = Drill.metric(config, "ankusa_dlq_tenants_full")

  config = Drill.restart(config)
  {:ok, _} = DlqReaper.reap(config.instance)
  {after_restart, _body, _headers} = Drill.post(config, "noisy", "dead", ~s({"n":6}))
  Drill.stop(config)

  # ── archived ────────────────────────────────────────────────────────────
  archived =
    Drill.edge(
      roles: [:edge, :dispatch, :storage],
      storage: %{roll_ms: 0},
      queue: share,
      sources: sources
    )

  archived_dead = kill_three.(archived)

  pending =
    Enum.reduce_while(1..50, nil, fn _, _ ->
      {:ok, _segments} = Compactor.tick(archived.instance)

      case Drill.metric(archived, "ankusa_queue_archive_pending") do
        0 -> {:halt, 0}
        left -> {:cont, left}
      end
    end)

  {:ok, _} = DlqReaper.reap(archived.instance)

  archived_evicted =
    Drill.metric(archived, "ankusa_dlq_evicted_total", reason: "max_rows_per_tenant")

  {listed, dlq, _headers} = Drill.admin(archived, :get, "/v1/dlq?tenant=noisy")
  archived_left = is_map(dlq) && dlq["total"]
  {archived_next, _body, _headers} = Drill.post(archived, "noisy", "dead", ~s({"n":7}))
  Drill.stop(archived)

  error = is_map(noisy_body) && noisy_body["error"]

  checks = [
    {dead == 3, "noisy's three hooks left #{dead} dead rows, not 3"},
    {evicted == 0, "a pass with nothing archived evicted #{evicted} rows"},
    {noisy == 503 and error == "dlq_tenant_full",
     "noisy's next hook answered #{noisy} #{inspect(noisy_body)}, not 503 dlq_tenant_full"},
    {retry_after.(noisy_headers) == "60",
     "the refusal's Retry-After is #{inspect(retry_after.(noisy_headers))}, not 60"},
    {quiet == 201, "quiet's hook answered #{quiet} while noisy was refused"},
    {node_full == 0, "ankusa_dlq_full is #{inspect(node_full)}: the node is not full"},
    {tenants_full == 1, "ankusa_dlq_tenants_full is #{inspect(tenants_full)}, not 1"},
    {after_restart == 503, "after a restart and one pass noisy's hook answered #{after_restart}"},
    {archived_dead == 3, "the archiving node holds #{archived_dead} dead rows, not 3"},
    {pending == 0, "the compactor left #{inspect(pending)} hooks unarchived"},
    {archived_evicted == 1,
     "ankusa_dlq_evicted_total{reason=max_rows_per_tenant} is #{inspect(archived_evicted)}, not 1"},
    {listed == 200 and archived_left == 2,
     "GET /v1/dlq?tenant=noisy answered #{listed} #{inspect(dlq)}, not a total of 2"},
    {archived_next == 201, "on the archiving node noisy's next hook answered #{archived_next}"}
  ]

  case Enum.find(checks, fn {ok?, _why} -> not ok? end) do
    nil ->
      {:ok,
       dead: dead,
       evicted: evicted,
       noisy: noisy,
       error: error,
       retry_after: retry_after.(noisy_headers),
       quiet: quiet,
       node_full: node_full,
       tenants_full: tenants_full,
       after_restart: after_restart,
       archived_evicted: archived_evicted,
       archived_left: archived_left,
       archived_next: archived_next}

    {false, why} ->
      {:error, why}
  end
end
