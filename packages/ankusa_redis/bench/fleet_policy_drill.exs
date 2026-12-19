# Overrides and suspensions shared by a fleet (FLT-5, ADR 0007 §10), against a
# real Redis.
#
#     docker compose up -d --wait          # the package's Redis, :6399
#     MIX_ENV=test mix run bench/fleet_policy_drill.exs
#     docker compose down -v
#
#     REDIS_URL        default redis://localhost:6399
#
# Boots two edge nodes in one VM with `rate_limits: {scope: fleet, overrides:
# fleet}` on one fresh namespace of `Ankusa.RateLimiter.Store.Redis`, and goes
# through the real routers:
#
#   * an override the first node held on its own, before the key was switched
#     on, is offered to the store once (`imported=1`) and is then in force on
#     both; deleted through the second node and the first restarted, it stays
#     deleted;
#   * `PUT …/rate-limit` on the first node is the second's effective limit
#     (`source: override`) within 2 s;
#   * `PUT …/suspension` on the first makes the second answer `403
#     tenant_suspended` within 2 s, and its lift through the second carries a
#     higher `revision` than the suspension did;
#   * three bulk `PUT /v1/rate-limits` of 600, 700 and 900 tenants on the first,
#     back to back, are all 2 200 on the second within 5 s;
#   * after `FLUSHDB` neither node serves fewer overrides, the store holds them
#     all again within 5 s, and a write made afterwards reaches the other node;
#   * the race of ADR 0007 §10 as amended (CAS-1, CAS-2 of
#     ANKUSA_FLEET_POLICY_CAS_PLAN.md): for 200 rounds, each on a fresh
#     tenant, `PUT …/suspension` on the second node and `PUT …/rate-limit` on
#     the first are released at the same instant, and a round counts only when
#     both were in flight before either answered. No answer is a `5xx`; a
#     suspension answered `200` is in force on both nodes (`403
#     tenant_suspended`) within 2 s and is in the store's record; a limit
#     answered `200` is the tenant's override on both and in the record; a
#     `409` is `policy_conflict` naming the tenant; the first node's audit
#     trail has one `rate_limit.put` row for each `200`; and every round is
#     looked at once more after all have settled, so a write undone late is
#     seen too. Before CAS the later write replaced the record whole, and the
#     same loop lost suspensions (`suspension_lost` above 0);
#   * a record this release cannot read whole (UNR-1 of
#     ANKUSA_FLEET_POLICY_UNREADABLE_PLAN.md, ADR 0007 §10): two tenants'
#     records written straight through `Ankusa.RateLimiter.Store.Redis`, as a
#     later release would, and read by both nodes: globex's with a top-level
#     key this release does not know (`plan`) beside a suspension it can read,
#     vandelay's with a suspension that carries a key it does not know
#     (`until`). `PUT …/rate-limit` on the first node is `409
#     policy_unreadable` naming the tenant for each, and the record read back
#     from Redis is byte-identical to the one written; both tenants' hooks are
#     `403 tenant_suspended` on both nodes; a `PUT` for a third tenant is
#     `200`; once globex's record is rewritten without `plan` and read, the
#     same `PUT` is `200` and Redis holds the limit and the suspension; the
#     erase of vandelay completes and Redis holds no key of it. Before UNR-1
#     both `PUT`s were `200` and each dropped the unknown key.
#
# `FLUSHDB` empties the whole Redis the drill runs against: point `REDIS_URL` at
# one nothing else uses. Prints the race's tally, `race fleet_policy: …`, then
# one line, `PASS fleet_policy: …` or `FAIL fleet_policy: <why>`, and exits 1 on
# a failure. The namespace is deleted afterwards.

Logger.configure(level: :error)

alias Ankusa.Edge.{PolicySync, RateLimiter}
alias Ankusa.RateLimiter.Store.Redis, as: Store

defmodule FleetPolicyDrill do
  @moduledoc false

  def config(instance, data_dir, url, ns, overrides) do
    Ankusa.Config.new(
      instance: instance,
      roles: [:edge],
      data_dir: data_dir,
      port: 0,
      route_resolver: {Ankusa.RouteResolver.TenantPath, []},
      admin: %{enabled: true, port: 0},
      fleet: %{store: {Store, url: url, namespace: ns, pool_size: 2}, timeout_ms: 200},
      rate_limits: %{
        scope: :fleet,
        overrides: overrides,
        default: %{rate: 1_000, burst: 1_000}
      },
      source_store:
        {Ankusa.SourceStore.Static,
         sources: %{
           "demo" => [
             verifier: {Ankusa.Verifier.None, []},
             trust_url_tenant: true,
             sinks: [{Ankusa.Sink.Log, []}]
           ]
         }}
    )
  end

  # The first node, on its own and with `overrides: node`, before the key is
  # switched on.
  def before_the_switch(a) do
    {:ok, pid} = Ankusa.Instance.start_link(a)
    {200, _} = admin(a, :put, "/v1/tenants/legacy/rate-limit", %{"rate" => 7, "burst" => 7})
    Supervisor.stop(pid, :normal, 60_000)
  end

  def run(sup, a, b, conn, keys) do
    await!(fn -> PolicySync.loaded?(a.instance) end, "the first node never loaded the store")
    await!(fn -> PolicySync.loaded?(b.instance) end, "the second node never loaded the store")

    # 0. The key switched on: the first node's own override is offered once.
    imported = Redix.command!(conn, ["HLEN", keys.hash])
    check!(imported == 1, "the store holds #{imported} records after the switch, want 1")

    await!(
      fn ->
        limit(b, "legacy")["source"] == "override" and limit(a, "legacy")["source"] == "override"
      end,
      "the offered override is not in force on both nodes",
      2_000
    )

    {204, _} = admin(b, :delete, "/v1/tenants/legacy/rate-limit")

    await!(
      fn -> limit(a, "legacy")["source"] == "default" end,
      "the delete did not reach A",
      2_000
    )

    :ok = Supervisor.terminate_child(sup, :a)
    {:ok, _pid} = Supervisor.restart_child(sup, :a)
    await!(fn -> PolicySync.loaded?(a.instance) end, "the restarted node never loaded the store")

    check!(
      limit(a, "legacy")["source"] == "default" and
        Redix.command!(conn, ["HEXISTS", keys.hash, "legacy"]) == 0,
      "the deleted override came back after a restart: offered twice"
    )

    # 1. An override put on A is B's effective limit.
    {200, _} = admin(a, :put, "/v1/tenants/acme/rate-limit", %{"rate" => 100, "burst" => 200})

    override_on_b =
      within?(2_000, fn ->
        match?(%{"source" => "override", "rate" => 100, "burst" => 200}, limit(b, "acme"))
      end)

    check!(override_on_b, "B's limit for acme is #{inspect(limit(b, "acme"))}")

    # 2. A suspension on A, lifted through B.
    {200, suspended} = admin(a, :put, "/v1/tenants/acme/suspension", %{"mode" => "reject"})

    await!(
      fn -> post(b, "acme") == {403, %{"error" => "tenant_suspended"}} end,
      "B answered acme's hook #{inspect(post(b, "acme"))}, want 403",
      2_000
    )

    {suspended_on_b, _body} = post(b, "acme")
    {204, _} = admin(b, :delete, "/v1/tenants/acme/suspension")

    {200, %{"entries" => [%{"revision" => lifted}]}} =
      admin(b, :get, "/v1/audit?action=tenant.resume&tenant=acme")

    check!(
      is_integer(suspended["revision"]) and lifted > suspended["revision"],
      "the suspension's revision is #{inspect(suspended["revision"])}, its lift's #{inspect(lifted)}"
    )

    await!(fn -> elem(post(a, "acme"), 0) == 201 end, "the lift made on B did not reach A", 2_000)

    # 3. Three bulk writes back to back.
    bulk =
      for {range, n} <- [{1..600, 600}, {601..1_300, 700}, {1_301..2_200, 900}] do
        tenants = Map.new(range, &{bulk_tenant(&1), %{"rate" => 50, "burst" => 50}})
        {200, %{"put" => ^n}} = admin(a, :put, "/v1/rate-limits", %{"tenants" => tenants})
      end

    check!(length(bulk) == 3, "the bulk writes did not all answer")

    await!(
      fn -> bulk_count(b) == 2_200 end,
      "B holds #{bulk_count(b)} of 2200 bulk overrides",
      5_000
    )

    # 4. The store loses its data. Its counter restarts at Redis's clock, so
    # wait until that is past every version it handed out.
    last = String.to_integer(Redix.command!(conn, ["GET", keys.counter]))
    await!(fn -> redis_ms(conn) > last + 1 end, "Redis's clock never passed the counter", 10_000)

    held = {overrides(a), overrides(b)}
    "OK" = Redix.command!(conn, ["FLUSHDB"])

    reseeded =
      within?(5_000, fn ->
        check!(
          {overrides(a), overrides(b)} == held,
          "a node served fewer overrides after FLUSHDB: #{inspect({overrides(a), overrides(b)})}, " <>
            "had #{inspect(held)}"
        )

        Redix.command!(conn, ["HLEN", keys.hash]) == elem(held, 0)
      end)

    check!(
      reseeded,
      "the store holds #{Redix.command!(conn, ["HLEN", keys.hash])} records, want #{elem(held, 0)}"
    )

    # A node that has not yet loaded the store again answers a write `503
    # store_unavailable` (§10): let both finish their reload first.
    Enum.each([a, b], &PolicySync.sync(&1.instance))
    {200, _} = admin(b, :put, "/v1/tenants/initech/rate-limit", %{"rate" => 3, "burst" => 3})

    await!(
      fn -> limit(a, "initech")["source"] == "override" end,
      "a write made on B after the store was filled again did not reach A",
      2_000
    )

    # 5. A suspension on B and a limit on A for one tenant, written at once.
    race = race(%{a: a, b: b, conn: conn, keys: keys})

    # 6. Records a later release wrote, which this one cannot read whole.
    unreadable = unreadable(%{a: a, b: b, conn: conn, keys: keys})

    "override_on_b=#{override_on_b} suspended_on_b=#{suspended_on_b} revisions=rising " <>
      "bulk=#{bulk_count(b)} imported=#{imported} flushed=reseeded " <> race <> " " <> unreadable
  end

  # globex's record has a top-level key this release does not know, vandelay's
  # suspension one; both are written straight to Redis and read by both nodes.
  # A limit written on A for either must leave the record as it was: before
  # UNR-1 the write put A's copy back and dropped the key.
  defp unreadable(%{a: a, b: b, conn: conn, keys: keys}) do
    since = redis_ms(conn)
    suspension = %{"mode" => "reject", "reason" => "billing", "since" => since}
    globex = %{"limit" => %{"rate" => 50, "burst" => 50}, "suspension" => suspension}
    vandelay_suspension = Map.put(suspension, "until", since + 86_400_000)

    written = %{
      "globex" => JSON.encode!(Map.put(globex, "plan", "gold")),
      "vandelay" => JSON.encode!(%{"limit" => nil, "suspension" => vandelay_suspension})
    }

    {:ok, [globex_version, last]} =
      Store.policy_put_many(
        b.instance,
        [{"globex", written["globex"], 0}, {"vandelay", written["vandelay"], 0}],
        5_000
      )

    read_by_both!(a, b, last)

    tried =
      Map.new(written, fn {tenant, json} ->
        answer =
          admin(a, :put, "/v1/tenants/#{tenant}/rate-limit", %{"rate" => 100, "burst" => 100})

        {tenant,
         %{
           answer: answer,
           written: json,
           record: Redix.command!(conn, ["HGET", keys.hash, tenant])
         }}
      end)

    check!(
      Enum.all?(tried, fn {tenant, t} -> refused?(t.answer, tenant) and t.record == t.written end),
      "a limit written on A dropped what A could not read: " <>
        Enum.map_join(tried, "; ", fn {tenant, t} ->
          "#{tenant} PUT=#{elem(t.answer, 0)} #{inspect(elem(t.answer, 1))} " <>
            "unknown_key_kept=#{unknown_key?(tenant, t.record)} record=#{inspect(t.record)} " <>
            "written=#{inspect(t.written)}"
        end)
    )

    refused = {403, %{"error" => "tenant_suspended"}}

    hooks =
      for config <- [a, b],
          tenant <- ["globex", "vandelay"],
          do: {config.instance, tenant, post(config, tenant)}

    check!(
      Enum.all?(hooks, &(elem(&1, 2) == refused)),
      "the suspended tenants' hooks were answered #{inspect(hooks)}"
    )

    {other, _} = admin(a, :put, "/v1/tenants/hooli/rate-limit", %{"rate" => 7, "burst" => 7})

    check!(
      other == 200,
      "a PUT for hooli, a third tenant, answered #{other} while globex's was refused"
    )

    # globex rewritten without the key A does not know.
    {:ok, [rewritten]} =
      Store.policy_put_many(b.instance, [{"globex", JSON.encode!(globex), globex_version}], 5_000)

    read_by_both!(a, b, rewritten)

    {cleared, _} =
      admin(a, :put, "/v1/tenants/globex/rate-limit", %{"rate" => 100, "burst" => 100})

    record = Redix.command!(conn, ["HGET", keys.hash, "globex"])

    check!(
      cleared == 200 and
        match?(
          {:ok,
           %{
             "limit" => %{"rate" => 100, "burst" => 100},
             "suspension" => %{"mode" => "reject", "reason" => "billing"}
           } = whole}
          when not is_map_key(whole, "plan"),
          JSON.decode(record)
        ),
      "after globex's record was rewritten readable, its PUT answered #{cleared}; Redis holds #{inspect(record)}"
    )

    # The erase of a tenant A cannot read.
    {erase, _} = admin(a, :delete, "/v1/tenants/vandelay?confirm=vandelay")
    check!(erase == 202, "the erase of vandelay answered #{erase}")

    await!(
      fn ->
        match?({200, %{"state" => "erased"}}, admin(a, :get, "/v1/tenants/vandelay/erase"))
      end,
      "the erase of vandelay did not complete: #{inspect(admin(a, :get, "/v1/tenants/vandelay/erase"))}",
      30_000
    )

    left = %{
      keys: Redix.command!(conn, ["KEYS", "#{keys.ns}:*vandelay*"]),
      record: Redix.command!(conn, ["HGET", keys.hash, "vandelay"]),
      version: Redix.command!(conn, ["ZSCORE", keys.log, "vandelay"])
    }

    erase_ok = left == %{keys: [], record: nil, version: nil}
    check!(erase_ok, "after vandelay's erase Redis still holds #{inspect(left)}")

    %{"globex" => globex_tried, "vandelay" => vandelay_tried} = tried

    "unreadable=#{elem(globex_tried.answer, 0)} " <>
      "record_intact=#{globex_tried.record == globex_tried.written} " <>
      "suspension_key=#{elem(vandelay_tried.answer, 0)} " <>
      "suspension_key_kept=#{unknown_key?("vandelay", vandelay_tried.record)} " <>
      "cleared=#{cleared} erase_ok=#{erase_ok}"
  end

  # Both nodes have run a poll that read the store up to `version`.
  defp read_by_both!(a, b, version) do
    for config <- [a, b] do
      PolicySync.sync(config.instance)

      await!(
        fn -> match?({:ok, read} when read >= version, PolicySync.version(config.instance)) end,
        "#{config.instance} never read the store up to version #{version}",
        2_000
      )
    end
  end

  # `409 policy_unreadable` naming the tenant, with the message a control plane
  # acts on.
  defp refused?(
         {409, %{"error" => "policy_unreadable", "tenants" => [tenant], "message" => message}},
         tenant
       ),
       do: String.contains?(message, "send the write to a node that can")

  defp refused?(_answer, _tenant), do: false

  defp unknown_key?(tenant, record) do
    case {tenant, record && JSON.decode(record)} do
      {"globex", {:ok, %{"plan" => "gold"}}} -> true
      {"vandelay", {:ok, %{"suspension" => %{"until" => until}}}} -> is_integer(until)
      _other -> false
    end
  end

  # Rounds whose two writes were both in flight before either answered; an
  # attempt that missed (one write answered before the other was sent) is not
  # a round, and the race gives up after @race_attempts attempts.
  @race_rounds 200
  @race_attempts 400

  # Each round is a fresh tenant: `PUT …/suspension` on B and `PUT
  # …/rate-limit` on A, released at the same instant. Every answer is checked
  # against what both nodes and the store hold within 2 s of it, again once
  # every round has settled (a rollback that comes late), and against A's
  # audit trail.
  defp race(ctx) do
    rounds =
      ctx
      |> race_loop(0, 0, [])
      |> Enum.map(fn round ->
        settled = Task.await(round.settle, :infinity)
        late = observe(ctx, round)

        {seen, faults} =
          case faults(round, settled) do
            [] -> {late, faults(round, late)}
            faults -> {settled, Enum.uniq(faults ++ faults(round, late))}
          end

        %{round | settle: nil, seen: seen, faults: faults}
      end)

    rows = limit_rows(ctx.a)

    rounds =
      Enum.map(rounds, fn round ->
        want = if elem(round.limit, 0) == 200, do: 1, else: 0
        got = Map.get(rows, round.tenant, 0)
        faults = if got == want, do: round.faults, else: round.faults ++ [:audit_rows]
        %{round | faults: faults, rows: got}
      end)

    answers = Enum.flat_map(rounds, &[&1.suspension, &1.limit])
    count = fn rounds, fault -> Enum.count(rounds, &(fault in &1.faults)) end
    answered = fn key, status -> Enum.count(rounds, &(elem(Map.fetch!(&1, key), 0) == status)) end
    server_errors = Enum.count(answers, &(elem(&1, 0) >= 500))
    lost = count.(rounds, :suspension_lost)

    IO.puts(
      "race fleet_policy: rounds=#{length(rounds)} attempts=#{hd(rounds).attempts} " <>
        "suspension_200=#{answered.(:suspension, 200)} suspension_409=#{answered.(:suspension, 409)} " <>
        "limit_200=#{answered.(:limit, 200)} limit_409=#{answered.(:limit, 409)} " <>
        "suspension_lost=#{lost} limit_lost=#{count.(rounds, :limit_lost)} " <>
        "server_errors=#{server_errors}"
    )

    case Enum.find(rounds, &(&1.faults != [])) do
      nil ->
        "race_rounds=#{length(rounds)} suspension_lost=#{lost} server_errors=#{server_errors}"

      first ->
        throw(
          {:fail,
           "race: suspension_lost=#{lost} of #{answered.(:suspension, 200)} " <>
             "limit_lost=#{count.(rounds, :limit_lost)} of #{answered.(:limit, 200)} " <>
             "server_errors=#{server_errors} bad_409=#{count.(rounds, :bad_409)} " <>
             "unexpected=#{count.(rounds, :unexpected)} audit_rows=#{count.(rounds, :audit_rows)}; " <>
             "first: #{first.tenant} #{inspect(first.faults)} suspension=#{inspect(first.suspension)} " <>
             "limit=#{inspect(first.limit)} rows=#{first.rows} seen=#{inspect(first.seen)}"}
        )
    end
  end

  defp race_loop(_ctx, attempt, @race_rounds, rounds) do
    rounds |> Enum.reverse() |> Enum.map(&%{&1 | attempts: attempt})
  end

  defp race_loop(_ctx, @race_attempts, count, _rounds) do
    throw(
      {:fail,
       "only #{count} of #{@race_attempts} race attempts had both writes in flight at once"}
    )
  end

  defp race_loop(ctx, attempt, count, rounds) do
    n = attempt + 1
    round = race_once(ctx, n)

    if round.in_flight do
      settle = Task.async(fn -> settle(ctx, round) end)
      race_loop(ctx, n, count + 1, [%{round | settle: settle} | rounds])
    else
      race_loop(ctx, n, count, rounds)
    end
  end

  # Both writes wait on `:go`, sent to one and then the other (which first
  # alternates), so neither node's write has a head start of a request.
  defp race_once(%{a: a, b: b}, n) do
    tenant = "race-" <> String.pad_leading("#{n}", 4, "0")
    rate = 1_000 + n

    writes = [
      suspension: fn ->
        admin(b, :put, "/v1/tenants/#{tenant}/suspension", %{"mode" => "reject"})
      end,
      limit: fn ->
        admin(a, :put, "/v1/tenants/#{tenant}/rate-limit", %{"rate" => rate, "burst" => rate})
      end
    ]

    tasks =
      for {name, write} <- writes do
        {name,
         Task.async(fn ->
           receive do: (:go -> :ok)
           sent = System.monotonic_time(:microsecond)
           answer = answer(write)
           {sent, answer, System.monotonic_time(:microsecond)}
         end)}
      end

    order = if rem(n, 2) == 0, do: tasks, else: Enum.reverse(tasks)
    Enum.each(order, fn {_name, task} -> send(task.pid, :go) end)

    [suspension: {s_sent, suspension, s_done}, limit: {l_sent, limit, l_done}] =
      for {name, task} <- tasks, do: {name, Task.await(task, 30_000)}

    %{
      tenant: tenant,
      rate: rate,
      suspension: suspension,
      limit: limit,
      in_flight: max(s_sent, l_sent) < min(s_done, l_done),
      answered_ms: div(max(s_done, l_done), 1_000),
      attempts: nil,
      settle: nil,
      seen: nil,
      faults: [],
      rows: nil
    }
  end

  # A write that raised is a server error, not a crash of the drill.
  defp answer(write) do
    write.()
  rescue
    error -> {500, %{"raised" => Exception.message(error)}}
  end

  # What both nodes and the store hold for the round's tenant, until it has no
  # fault or 2 s after the later answer.
  defp settle(ctx, round) do
    seen = observe(ctx, round)

    cond do
      faults(round, seen) == [] ->
        seen

      System.monotonic_time(:millisecond) > round.answered_ms + 2_000 ->
        seen

      true ->
        Process.sleep(50)
        settle(ctx, round)
    end
  end

  defp observe(%{a: a, b: b, conn: conn, keys: keys}, round) do
    record =
      case Redix.command!(conn, ["HGET", keys.hash, round.tenant]) do
        nil -> nil
        json -> JSON.decode!(json)
      end

    seen = %{record: record, limit_a: limit(a, round.tenant), limit_b: limit(b, round.tenant)}

    if elem(round.suspension, 0) == 200,
      do: Map.merge(seen, %{hook_a: post(a, round.tenant), hook_b: post(b, round.tenant)}),
      else: seen
  end

  defp faults(round, seen) do
    rate = round.rate
    refused = {403, %{"error" => "tenant_suspended"}}

    suspension_lost =
      elem(round.suspension, 0) == 200 and
        not (match?(%{"suspension" => %{"mode" => "reject"}}, seen.record) and
               seen.hook_a == refused and seen.hook_b == refused)

    limit_lost =
      elem(round.limit, 0) == 200 and
        not (match?(%{"limit" => %{"rate" => ^rate}}, seen.record) and
               match?(%{"source" => "override", "rate" => ^rate}, seen.limit_a) and
               match?(%{"source" => "override", "rate" => ^rate}, seen.limit_b))

    answers = [round.suspension, round.limit]

    for {fault, true} <- [
          suspension_lost: suspension_lost,
          limit_lost: limit_lost,
          bad_409: Enum.any?(answers, &bad_conflict?(&1, round.tenant)),
          unexpected: Enum.any?(answers, &(elem(&1, 0) not in [200, 409] and elem(&1, 0) < 500)),
          server_error: Enum.any?(answers, &(elem(&1, 0) >= 500))
        ],
        do: fault
  end

  defp bad_conflict?({409, body}, tenant) do
    not match?(%{"error" => "policy_conflict", "tenants" => [^tenant], "message" => _}, body)
  end

  defp bad_conflict?(_answer, _tenant), do: false

  # A's `rate_limit.put` rows, counted by tenant.
  defp limit_rows(config, cursor \\ nil, acc \\ %{}) do
    query = "action=rate_limit.put&limit=1000" <> if(cursor, do: "&cursor=#{cursor}", else: "")

    {200, %{"entries" => entries, "next_cursor" => next}} =
      admin(config, :get, "/v1/audit?" <> query)

    acc = Enum.reduce(entries, acc, &Map.update(&2, &1["tenant"], 1, fn n -> n + 1 end))
    if next, do: limit_rows(config, next, acc), else: acc
  end

  defp bulk_tenant(n), do: "bulk-#{String.pad_leading("#{n}", 4, "0")}"

  defp limit(config, tenant) do
    {200, body} = admin(config, :get, "/v1/tenants/#{tenant}/rate-limit")
    body
  end

  defp overrides(config) do
    config.instance
    |> RateLimiter.page(nil, 10_000)
    |> Map.fetch!(:tenants)
    |> Enum.count(&match?({_, _, :override}, &1))
  end

  defp bulk_count(config) do
    config.instance
    |> RateLimiter.page(nil, 10_000)
    |> Map.fetch!(:tenants)
    |> Enum.count(&match?({"bulk-" <> _, _, :override}, &1))
  end

  defp redis_ms(conn) do
    [seconds, micros] = Redix.command!(conn, ["TIME"])
    String.to_integer(seconds) * 1_000 + div(String.to_integer(micros), 1_000)
  end

  defp post(config, tenant) do
    conn =
      :post
      |> Plug.Test.conn("/webhooks/#{tenant}/demo", "{}")
      |> Plug.Conn.put_req_header("content-type", "application/json")
      |> Ankusa.Edge.Router.call(Ankusa.Edge.Router.init(instance: config.instance))

    {conn.status, JSON.decode!(conn.resp_body)}
  end

  defp admin(config, method, path, body \\ nil) do
    conn =
      method
      |> Plug.Test.conn(path, if(body, do: JSON.encode!(body), else: ""))
      |> Plug.Conn.put_req_header("content-type", "application/json")
      |> Ankusa.Admin.Router.call(Ankusa.Admin.Router.init(instance: config.instance))

    {conn.status, if(conn.resp_body == "", do: nil, else: JSON.decode!(conn.resp_body))}
  end

  defp within?(ms, fun) do
    deadline = System.monotonic_time(:millisecond) + ms

    Stream.repeatedly(fn ->
      ok? = fun.()
      unless ok?, do: Process.sleep(50)
      ok?
    end)
    |> Enum.find(fn ok? -> ok? or System.monotonic_time(:millisecond) > deadline end)
    |> Kernel.==(true)
  end

  defp await!(fun, why, ms \\ 15_000) do
    unless within?(ms, fun), do: throw({:fail, why})
    :ok
  end

  defp check!(true, _why), do: :ok
  defp check!(_false, why), do: throw({:fail, why})
end

url = System.get_env("REDIS_URL", "redis://localhost:6399")
ns = "ankusa:fleet:drill:#{System.unique_integer([:positive])}"
prefix = "#{ns}:{policy}"
keys = %{ns: ns, hash: "#{prefix}:h", counter: "#{prefix}:v", log: "#{prefix}:log"}

base =
  Path.join(System.tmp_dir!(), "ankusa_fleet_policy_drill_#{System.unique_integer([:positive])}")

{:ok, conn} = Redix.start_link(url)

outcome =
  try do
    dir_a = Path.join(base, "a")
    dir_b = Path.join(base, "b")

    FleetPolicyDrill.before_the_switch(
      FleetPolicyDrill.config(:fleet_policy_drill_a, dir_a, url, ns, :node)
    )

    a = FleetPolicyDrill.config(:fleet_policy_drill_a, dir_a, url, ns, :fleet)
    b = FleetPolicyDrill.config(:fleet_policy_drill_b, dir_b, url, ns, :fleet)

    {:ok, sup} =
      Supervisor.start_link(
        [
          Supervisor.child_spec({Ankusa.Instance, a}, id: :a),
          Supervisor.child_spec({Ankusa.Instance, b}, id: :b)
        ],
        strategy: :one_for_one
      )

    try do
      {:ok, FleetPolicyDrill.run(sup, a, b, conn, keys)}
    after
      Supervisor.stop(sup)
    end
  catch
    {:fail, why} -> {:error, why}
    kind, reason -> {:error, Exception.format(kind, reason, __STACKTRACE__)}
  end

{:ok, leftover} = Redix.command(conn, ["KEYS", ns <> ":*"])
if leftover != [], do: Redix.command!(conn, ["DEL" | leftover])
Redix.stop(conn)
File.rm_rf(base)

case outcome do
  {:ok, facts} ->
    IO.puts("PASS fleet_policy: " <> facts)

  {:error, why} ->
    IO.puts("FAIL fleet_policy: " <> why)
    System.halt(1)
end
