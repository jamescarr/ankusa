# A tenant's quota counted once for a fleet (FLT-2, ADR 0007 §10), against a
# real Redis.
#
#     docker compose up -d --wait          # the package's Redis, :6399
#     MIX_ENV=test mix run bench/fleet_quota_drill.exs
#     docker compose down -v
#
#     REDIS_URL        default redis://localhost:6399
#
# Boots two edge nodes in one VM with `rate_limits.scope: fleet` on one fresh
# namespace, each reaching Redis through a TCP relay the drill owns, each with a
# lifecycle sink that records every event it is handed. Everything goes
# through the real routers: eight hooks of `quota: {period: day, hooks: 5}`
# sent alternately to the two nodes are five `201` and three `429
# quota_exceeded`; the three refusals are one `io.ankusa.tenant.quota_exceeded`
# for the fleet; the second node's usage read says `used: 5` and `scope:
# fleet`; a hook costs one Redis command with a quota and without one; a
# refusal's lease that its node never confirms is announced by the next
# refusal after it runs out; a reset through the second node lets the next hook
# in on the first, and the next count's refusal is announced again with a later
# `data.counted_since`; with the relay killed each node answers from its own
# count, `ankusa_fleet_fallback_total{kind="quota"}` grows and the usage read
# says `"degraded": true`. Prints one line, `PASS fleet_quota: …` or
# `FAIL fleet_quota: <why>`, and exits 1 on a failure. The namespace is deleted
# afterwards.

Logger.configure(level: :error)

alias Ankusa.Edge.Quota
alias Ankusa.RateLimiter.Store.Redis, as: Store

defmodule FleetQuotaDrill.Sink do
  @moduledoc false
  # Records each lifecycle event it is handed, decoded, with the node that
  # announced it.
  @behaviour Ankusa.Sink

  @impl true
  def deliver(env, ctx, _opts) do
    key = {:event, System.unique_integer([:monotonic]), ctx.instance}
    :ets.insert(FleetQuotaDrill, {key, JSON.decode!(env.body)})
    :ok
  end
end

defmodule FleetQuotaDrill.Relay do
  @moduledoc false
  # A TCP relay in front of Redis. Killing it closes its listener and every
  # connection through it (the pipes are linked to it): the nodes behind it
  # lose Redis, as they would on a network partition.

  def start(host, port) do
    parent = self()

    pid =
      spawn(fn ->
        {:ok, listen} =
          :gen_tcp.listen(0, [:binary, active: false, reuseaddr: true, ip: {127, 0, 0, 1}])

        {:ok, bound} = :inet.port(listen)
        send(parent, {:relay, self(), bound})
        loop(listen, String.to_charlist(host), port)
      end)

    receive do
      {:relay, ^pid, bound} -> {pid, bound}
    after
      2_000 -> throw({:fail, "the relay did not start"})
    end
  end

  defp loop(listen, host, port) do
    {:ok, client} = :gen_tcp.accept(listen)
    {:ok, upstream} = :gen_tcp.connect(host, port, [:binary, active: false])
    spawn_link(fn -> pipe(client, upstream) end)
    spawn_link(fn -> pipe(upstream, client) end)
    loop(listen, host, port)
  end

  defp pipe(from, to) do
    with {:ok, data} <- :gen_tcp.recv(from, 0),
         :ok <- :gen_tcp.send(to, data) do
      pipe(from, to)
    else
      _closed ->
        :gen_tcp.close(from)
        :gen_tcp.close(to)
    end
  end
end

defmodule FleetQuotaDrill do
  @moduledoc false

  @quota %{period: :day, hooks: 5}
  @budget 1_000

  def config(instance, data_dir, relay_port, ns) do
    Ankusa.Config.new(
      instance: instance,
      roles: [:edge],
      data_dir: data_dir,
      port: 0,
      route_resolver: {Ankusa.RouteResolver.TenantPath, []},
      admin: %{enabled: true, port: 0},
      fleet: %{
        store: {Store, url: "redis://127.0.0.1:#{relay_port}", namespace: ns, pool_size: 2},
        timeout_ms: 200
      },
      rate_limits: %{
        scope: :fleet,
        default: %{rate: 1_000, burst: 1_000, quota: @quota},
        tenants: %{"plain-co" => %{rate: 1_000, burst: 1_000}}
      },
      lifecycle: %{sinks: [{FleetQuotaDrill.Sink, []}]},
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

  def run(a, b, relay, conn) do
    wait_ready(a)
    wait_ready(b)

    # 1. One quota for two nodes: eight hooks, alternately.
    answers = for n <- 1..8, do: post(if(rem(n, 2) == 1, do: a, else: b), "acme")
    statuses = Enum.map(answers, &elem(&1, 0))

    check!(
      statuses == [201, 201, 201, 201, 201, 429, 429, 429],
      "eight hooks alternately on two nodes answered #{inspect(statuses)}"
    )

    check!(
      Enum.all?(Enum.drop(answers, 5), &(elem(&1, 1) == %{"error" => "quota_exceeded"})),
      "the refusals said #{inspect(Enum.map(Enum.drop(answers, 5), &elem(&1, 1)))}"
    )

    admitted = Enum.count(statuses, &(&1 == 201))
    refused = Enum.count(statuses, &(&1 == 429))

    # 2. One announcement for the fleet, whichever node took the lease.
    await!(fn -> length(events("quota_exceeded", "acme")) == 1 end, "no quota_exceeded event")
    Process.sleep(500)
    [first] = exceeded = events("quota_exceeded", "acme")
    warnings = events("quota_warning", "acme")

    check!(
      length(exceeded) == 1 and length(warnings) == 1,
      "#{length(exceeded)} quota_exceeded and #{length(warnings)} quota_warning events, want 1 each"
    )

    check!(
      first["data"]["hooks"] == %{"limit" => 5, "used" => 5},
      "the event's count is #{inspect(first["data"]["hooks"])}, want the fleet's 5 of 5"
    )

    # 3. The usage read on the second node is the fleet's count.
    {200, usage} = admin(b, :get, "/v1/tenants/acme/usage")
    quota = usage["quota"]
    usage_on_b = quota["hooks"]["used"]

    check!(
      quota["scope"] == "fleet" and usage_on_b == 5 and not Map.has_key?(quota, "degraded"),
      "the second node's usage read is #{inspect(quota)}"
    )

    # 4. One round trip per hook, with a quota and without one: one `EVALSHA`,
    # and no command the hit script does not run itself (`commandstats` counts
    # those too).
    with_quota = commands(conn, fn -> post(a, "count-co") end)
    without = commands(conn, fn -> post(a, "plain-co") end)

    check!(
      round_trips(with_quota) == 1 and round_trips(without) == 1,
      "a hook cost #{inspect(with_quota)} with a quota and #{inspect(without)} without"
    )

    # 5. A lease its node never confirms runs out, and the next refusal on any
    # node announces the crossing.
    for _ <- 1..5, do: {201, _} = post(a, "lease-co")
    lease = %{Quota.fleet_charge("lease-co", @quota, 2) | lease_ms: 200}
    taken = Store.hit(a.instance, [], lease, nil, @budget)
    check!(taken == {:quota_exceeded, true}, "the unconfirmed refusal was #{inspect(taken)}")
    {429, _} = post(b, "lease-co")
    Process.sleep(300)

    check!(
      events("quota_exceeded", "lease-co") == [],
      "a refusal made while the lease was held announced the crossing"
    )

    {429, _} = post(a, "lease-co")

    await!(
      fn -> events("quota_exceeded", "lease-co") != [] end,
      "the expired lease was not retaken"
    )

    Process.sleep(500)
    retaken = length(events("quota_exceeded", "lease-co"))
    check!(retaken == 1, "#{retaken} announcements after the lease ran out, want 1")

    # 6. A reset through the second node lets the first admit again, and the
    # next count's refusal is a new announcement.
    {reset, body} = admin(b, :post, "/v1/tenants/acme/quota/reset")

    check!(
      reset == 200 and body["previous"]["hooks"] == 5,
      "the reset answered #{reset} #{inspect(body)}"
    )

    Process.sleep(2)
    {after_reset, _} = post(a, "acme")
    check!(after_reset == 201, "the hook after the reset, on the other node, was #{after_reset}")
    again = for n <- 1..5, do: elem(post(if(rem(n, 2) == 1, do: b, else: a), "acme"), 0)
    check!(again == [201, 201, 201, 201, 429], "the next count answered #{inspect(again)}")

    await!(
      fn -> length(events("quota_exceeded", "acme")) == 2 end,
      "the refusal after the reset was not announced"
    )

    Process.sleep(500)
    exceeded_after_reset = length(events("quota_exceeded", "acme")) - 1
    [_first, second] = events("quota_exceeded", "acme")

    check!(
      exceeded_after_reset == 1 and since(second) > since(first),
      "after the reset #{exceeded_after_reset} new event(s), counted since " <>
        "#{second["data"]["counted_since"]} against #{first["data"]["counted_since"]}"
    )

    # 7. Redis gone: each node answers from its own count.
    Process.exit(relay, :kill)
    down_a = for _ <- 1..6, do: elem(post(a, "down-co"), 0)
    {down_b, _} = post(b, "down-co")

    check!(
      down_a == [201, 201, 201, 201, 201, 429] and down_b == 201,
      "with Redis gone the nodes answered #{inspect(down_a)} and #{down_b}"
    )

    fallbacks = fallbacks(a)
    check!(fallbacks >= 6, "ankusa_fleet_fallback_total{kind=\"quota\"} is #{fallbacks}")
    {200, usage} = admin(a, :get, "/v1/tenants/down-co/usage")
    quota = usage["quota"]

    check!(
      quota["degraded"] == true and quota["scope"] == "node" and quota["hooks"]["used"] == 5,
      "the usage read with Redis gone is #{inspect(quota)}"
    )

    "nodes=2 admitted=#{admitted} refused=#{refused} exceeded_events=#{length(exceeded)} " <>
      "usage_on_b=#{usage_on_b} reset=#{reset} exceeded_after_reset=#{exceeded_after_reset} " <>
      "counted_since=renewed redis_down=fallback"
  end

  defp post(config, tenant) do
    conn =
      :post
      |> Plug.Test.conn("/webhooks/#{tenant}/demo", "{}")
      |> Plug.Conn.put_req_header("content-type", "application/json")
      |> Ankusa.Edge.Router.call(Ankusa.Edge.Router.init(instance: config.instance))

    {conn.status, JSON.decode!(conn.resp_body)}
  end

  defp admin(config, method, path) do
    conn =
      method
      |> Plug.Test.conn(path, "")
      |> Plug.Conn.put_req_header("content-type", "application/json")
      |> Ankusa.Admin.Router.call(Ankusa.Admin.Router.init(instance: config.instance))

    {conn.status, JSON.decode!(conn.resp_body)}
  end

  defp events(type, tenant) do
    FleetQuotaDrill
    |> :ets.match({{:event, :_, :_}, :"$1"})
    |> Enum.map(fn [event] -> event end)
    |> Enum.filter(&(&1["type"] == "io.ankusa.tenant." <> type and &1["subject"] == tenant))
  end

  defp since(event) do
    {:ok, at, _offset} = DateTime.from_iso8601(event["data"]["counted_since"])
    DateTime.to_unix(at, :millisecond)
  end

  @script_commands ~w(get set time hmget hget hset hsetnx hincrby pexpire pttl)

  # `EVALSHA` and `EVAL` calls, or `:more` when anything else was sent.
  defp round_trips(commands) do
    if Enum.all?(Map.keys(commands), &(&1 in ["evalsha", "eval" | @script_commands])),
      do: Map.get(commands, "evalsha", 0) + Map.get(commands, "eval", 0),
      else: :more
  end

  # The Redis commands `fun` cost, by name. `INFO` itself is left out, and so is
  # `PING`: the compose file's healthcheck sends one every 2 s, and
  # `commandstats` counts every client's.
  defp commands(conn, fun) do
    before = command_calls(conn)
    fun.()
    later = command_calls(conn)

    for {name, n} <- later,
        delta = n - Map.get(before, name, 0),
        delta > 0,
        into: %{},
        do: {name, delta}
  end

  defp command_calls(conn) do
    stats = Redix.command!(conn, ["INFO", "commandstats"])

    for [_, name, n] <- Regex.scan(~r/^cmdstat_([a-z|]+):calls=(\d+)/m, stats),
        name not in ["info", "ping"],
        into: %{},
        do: {name, String.to_integer(n)}
  end

  defp fallbacks(config) do
    config.instance
    |> Ankusa.Metrics.scrape()
    |> String.split("\n", trim: true)
    |> Enum.filter(
      &(String.starts_with?(&1, "ankusa_fleet_fallback_total{") and &1 =~ ~s(kind="quota"))
    )
    |> Enum.map(fn line -> line |> String.split(" ") |> List.last() |> String.to_integer() end)
    |> Enum.sum()
  end

  defp await!(fun, why, deadline \\ nil) do
    deadline = deadline || System.monotonic_time(:millisecond) + 5_000

    cond do
      fun.() -> :ok
      System.monotonic_time(:millisecond) > deadline -> throw({:fail, why})
      true -> Process.sleep(20) && await!(fun, why, deadline)
    end
  end

  defp wait_ready(config) do
    await!(
      fn -> match?({:ok, _}, Store.quota_usage(config.instance, "probe", "manual", @budget)) end,
      "the store of #{config.instance} never answered"
    )
  end

  defp check!(true, _why), do: :ok
  defp check!(_false, why), do: throw({:fail, why})
end

url = System.get_env("REDIS_URL", "redis://localhost:6399")
%URI{host: host, port: port} = URI.parse(url)
ns = "ankusa:fleet:drill:#{System.unique_integer([:positive])}"

base =
  Path.join(System.tmp_dir!(), "ankusa_fleet_quota_drill_#{System.unique_integer([:positive])}")

:ets.new(FleetQuotaDrill, [:named_table, :public, :ordered_set])

{:ok, conn} = Redix.start_link(url)

outcome =
  try do
    {relay, relay_port} = FleetQuotaDrill.Relay.start(host, port)
    a = FleetQuotaDrill.config(:fleet_quota_drill_a, Path.join(base, "a"), relay_port, ns)
    b = FleetQuotaDrill.config(:fleet_quota_drill_b, Path.join(base, "b"), relay_port, ns)

    {:ok, sup} =
      Supervisor.start_link(
        [
          Supervisor.child_spec({Ankusa.Instance, a}, id: :a),
          Supervisor.child_spec({Ankusa.Instance, b}, id: :b)
        ],
        strategy: :one_for_one
      )

    try do
      {:ok, FleetQuotaDrill.run(a, b, relay, conn)}
    after
      Supervisor.stop(sup)
      Process.exit(relay, :kill)
    end
  catch
    {:fail, why} -> {:error, why}
    kind, reason -> {:error, Exception.format(kind, reason, __STACKTRACE__)}
  end

{:ok, keys} = Redix.command(conn, ["KEYS", ns <> ":*"])
if keys != [], do: Redix.command!(conn, ["DEL" | keys])
Redix.stop(conn)
File.rm_rf(base)

case outcome do
  {:ok, facts} ->
    IO.puts("PASS fleet_quota: " <> facts)

  {:error, why} ->
    IO.puts("FAIL fleet_quota: " <> why)
    System.halt(1)
end
