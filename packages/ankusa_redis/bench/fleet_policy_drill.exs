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
#     all again within 5 s, and a write made afterwards reaches the other node.
#
# `FLUSHDB` empties the whole Redis the drill runs against: point `REDIS_URL` at
# one nothing else uses. Prints one line, `PASS fleet_policy: …` or
# `FAIL fleet_policy: <why>`, and exits 1 on a failure. The namespace is deleted
# afterwards.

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
      fn -> limit(b, "legacy")["source"] == "override" and limit(a, "legacy")["source"] == "override" end,
      "the offered override is not in force on both nodes",
      2_000
    )

    {204, _} = admin(b, :delete, "/v1/tenants/legacy/rate-limit")
    await!(fn -> limit(a, "legacy")["source"] == "default" end, "the delete did not reach A", 2_000)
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
    await!(fn -> bulk_count(b) == 2_200 end, "B holds #{bulk_count(b)} of 2200 bulk overrides", 5_000)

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

    {200, _} = admin(b, :put, "/v1/tenants/initech/rate-limit", %{"rate" => 3, "burst" => 3})

    await!(
      fn -> limit(a, "initech")["source"] == "override" end,
      "a write made on B after the store was filled again did not reach A",
      2_000
    )

    "override_on_b=#{override_on_b} suspended_on_b=#{suspended_on_b} revisions=rising " <>
      "bulk=#{bulk_count(b)} imported=#{imported} flushed=reseeded"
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
keys = %{hash: "#{prefix}:h", counter: "#{prefix}:v"}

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
