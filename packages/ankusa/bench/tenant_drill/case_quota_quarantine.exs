# HLD-6: past the quota, a limit says `reject` or `quarantine` (ADR 0007 §1,
# §4, §5), through the real routers. A tenant on `quota: {period: day, hooks:
# 3, on_exceed: quarantine}` with `hold: {max_hooks: 2}` sends six hooks: the
# first three are 201 and delivered, the next two are 202
# `{"status":"quarantined","reason":"quota_exceeded"}` and held in its share
# of the pen's policy class, and the sixth, with the share full, is
# `429 quota_exceeded`. `GET /v1/quarantine?class=policy` lists the two, a
# release (`POST /v1/replays {"kind":"quarantine","class":"policy",…}`)
# delivers them, and `/metrics` counts two `quarantined` and one `hold_full`.
# A tenant on the default `reject` beside it still gets 429s and holds
# nothing, and a node with `wal: :none` (no queue writer to release through)
# does not boot with such a limit, naming it.

alias Bench.TenantDrill, as: Drill
alias Ankusa.Edge.Hold

fn ->
  quarantine = %{period: :day, hooks: 3, on_exceed: :quarantine}
  acme_limit = %{rate: 1000, burst: 1000, quota: quarantine, hold: %{max_hooks: 2}}

  config =
    Drill.edge(
      rate_limits: %{
        default: %{rate: 1000, burst: 1000, quota: %{period: :day, hooks: 3}},
        tenants: %{"acme" => acme_limit}
      }
    )

  inst = config.instance

  await = fn await, fun, deadline ->
    case fun.() do
      {:ok, value} ->
        {:ok, value}

      :retry ->
        if System.monotonic_time(:millisecond) > deadline,
          do: :timeout,
          else: Process.sleep(20) && await.(await, fun, deadline)
    end
  end

  acme_deliveries = fn -> config |> Drill.delivered() |> Enum.count(&(elem(&1, 0) == "acme")) end

  # ── six hooks past a quota of three, two of them held ─────────────────────

  answers = for _ <- 1..6, do: Drill.post(config, "acme")
  statuses = Enum.map(answers, &elem(&1, 0))
  held_bodies = answers |> Enum.drop(3) |> Enum.take(2) |> Enum.map(&elem(&1, 1))
  {_status, refused_body, _headers} = List.last(answers)

  stored = Drill.stored(config, "acme")
  held = Hold.held(inst, "acme").hooks
  delivered_before = acme_deliveries.()

  {list_status, %{"entries" => listed}, _} =
    Drill.admin(config, :get, "/v1/quarantine?class=policy")

  quarantined =
    Drill.metric(config, "ankusa_quota_exceeded_total", tenant_id: "acme", action: "quarantined")

  hold_full =
    Drill.metric(config, "ankusa_quota_exceeded_total", tenant_id: "acme", action: "hold_full")

  # ── a tenant on `reject` beside it ────────────────────────────────────────

  globex = for _ <- 1..4, do: Drill.post(config, "globex") |> elem(0)
  globex_held = Hold.held(inst, "globex").hooks

  # ── the release ───────────────────────────────────────────────────────────

  {create_status, %{"id" => job_id}, _} =
    Drill.admin(config, :post, "/v1/replays", %{
      "kind" => "quarantine",
      "class" => "policy",
      "tenant" => "acme"
    })

  job =
    await.(
      await,
      fn ->
        case Drill.admin(config, :get, "/v1/replays/#{job_id}") do
          {200, %{"state" => "done"} = job, _} -> {:ok, job}
          _ -> :retry
        end
      end,
      System.monotonic_time(:millisecond) + 30_000
    )

  delivered = acme_deliveries.()
  held_after = Hold.held(inst, "acme").hooks
  Drill.stop(config)

  # ── `wal: :none` cannot release, so it cannot hold ────────────────────────

  dir = Path.join(System.tmp_dir!(), "ankusa_drill_walnone_#{System.unique_integer([:positive])}")
  File.mkdir_p!(dir)

  none =
    Ankusa.Config.new(
      instance: :"drill_walnone_#{System.unique_integer([:positive])}",
      data_dir: dir,
      port: 0,
      roles: [:edge],
      wal: :none,
      route_resolver: {Ankusa.RouteResolver.TenantPath, []},
      rate_limits: %{default: %{rate: 1000, burst: 1000}, tenants: %{"acme" => acme_limit}},
      source_store:
        {Ankusa.SourceStore.Static,
         sources: %{
           "demo" => [
             verifier: {Ankusa.Verifier.None, []},
             trust_url_tenant: true,
             sinks: [{Bench.TenantDrill.Sink, []}]
           ]
         }}
    )

  # The instance's `init/1` raises before it starts anything: start it from a
  # process that traps the exit, so the case only reads the answer.
  parent = self()

  spawn(fn ->
    Process.flag(:trap_exit, true)
    send(parent, {:wal_none, Ankusa.Instance.start_link(none)})
  end)

  boot =
    receive do
      {:wal_none, result} -> result
    after
      30_000 -> :timeout
    end

  File.rm_rf(dir)

  wal_none_message =
    "rate_limits.tenants.acme.quota.on_exceed: quarantine needs wal.type disk or dual"

  boot_refused? =
    match?({:error, {%ArgumentError{message: ^wal_none_message}, _stack}}, boot)

  checks = [
    {statuses == [201, 201, 201, 202, 202, 429],
     "six hooks of acme answered #{inspect(statuses)}"},
    {Enum.all?(held_bodies, &(&1 == %{"status" => "quarantined", "reason" => "quota_exceeded"})),
     "the 202s said #{inspect(held_bodies)}"},
    {refused_body == %{"error" => "quota_exceeded"}, "the sixth said #{inspect(refused_body)}"},
    {stored == 3, "the store holds #{stored} of acme's hooks"},
    {held == 2, "acme's share holds #{held} hooks"},
    {delivered_before == 3,
     "the sink saw #{delivered_before} of acme's hooks before the release"},
    {list_status == 200 and length(listed) == 2 and
       Enum.all?(listed, &(&1["class"] == "policy" and &1["reason"] == "quota_exceeded")),
     "GET /v1/quarantine?class=policy answered #{list_status} with #{inspect(listed)}"},
    {quarantined == 2,
     "ankusa_quota_exceeded_total{tenant_id=acme,action=quarantined} is #{inspect(quarantined)}"},
    {hold_full == 1,
     "ankusa_quota_exceeded_total{tenant_id=acme,action=hold_full} is #{inspect(hold_full)}"},
    {globex == [201, 201, 201, 429] and globex_held == 0,
     "globex (reject) answered #{inspect(globex)} and holds #{globex_held}"},
    {create_status == 202, "POST /v1/replays answered #{create_status}"},
    {match?({:ok, %{"moved" => 2}}, job), "the release ended #{inspect(job)}"},
    {delivered == 5, "the sink has #{delivered} of acme's hooks after the release"},
    {held_after == 0, "acme still holds #{held_after} hooks after the release"},
    {boot_refused?, "a wal: :none node with on_exceed: quarantine answered #{inspect(boot)}"}
  ]

  case Enum.find(checks, fn {ok?, _why} -> not ok? end) do
    nil ->
      {:ok,
       statuses: statuses,
       reason: hd(held_bodies)["reason"],
       held: held,
       stored: stored,
       listed: length(listed),
       released: elem(job, 1)["moved"],
       delivered: delivered}

    {false, why} ->
      {:error, why}
  end
end
