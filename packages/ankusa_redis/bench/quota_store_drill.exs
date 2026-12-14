# The fleet store counting a period quota (FLT-1, ADR 0007 §10), against a real
# Redis.
#
#     docker compose up -d --wait          # the package's Redis, :6399
#     MIX_ENV=test mix run bench/quota_store_drill.exs
#     docker compose down -v
#
#     REDIS_URL        default redis://localhost:6399
#
# Boots one edge node whose fleet store is `Ankusa.RateLimiter.Store.Redis` on a
# fresh namespace and calls the store module directly (core's side, through the
# routers, is `fleet_quota_drill.exs`): admissions and refusals, the refusal's
# and the warning's lease,
# `quota_announced`, usage, refunds, a reset and its `counted_since`, hits that
# must spend nothing, the keys' TTLs, and that a hit without a quota is still
# one `EVALSHA`. Prints one line, `PASS quota_store: …` or
# `FAIL quota_store: <why>`, and exits 1 on a failure. The namespace is deleted
# afterwards.

Logger.configure(level: :warning)

alias Ankusa.RateLimiter.Store.Redis, as: Store

defmodule QuotaStoreDrill do
  @moduledoc false

  @budget 1_000

  def run(instance, conn, ns) do
    wait_ready(instance, 100)

    # 1. Five hits against `hooks: 3`.
    q = quota(tenant: "acme", hooks: 3)
    results = for _ <- 1..5, do: hit(instance, q)
    admitted = Enum.count(results, &admitted?/1)

    check!(
      admitted == 3 and Enum.all?(Enum.take(results, 3), &admitted?/1),
      "five hits: #{inspect(results)}"
    )

    check!(
      Enum.drop(results, 3) == [{:quota_exceeded, true}, {:quota_exceeded, false}],
      "the refusals took the lease #{inspect(Enum.drop(results, 3))}, want first true then false"
    )

    %{counted_since: since} = usage(instance, q)
    check!(is_integer(since), "counted_since after the first hits is #{inspect(since)}")

    # 2. A 200 ms lease: retaken 300 ms later, never once announced.
    lq = quota(tenant: "lease-co", hooks: 1, lease_ms: 200)
    check!(admitted?(hit(instance, lq)), "the lease tenant's first hit was not admitted")

    check!(
      hit(instance, lq) == {:quota_exceeded, true},
      "the first refusal did not take the lease"
    )

    Process.sleep(300)
    retaken = hit(instance, lq)

    check!(
      retaken == {:quota_exceeded, true},
      "a refusal after the lease ran out was #{inspect(retaken)}"
    )

    check!(
      Store.quota_announced(instance, "lease-co", "manual", :exceeded, @budget) == :ok,
      "quota_announced failed"
    )

    Process.sleep(300)
    after_announced = for _ <- 1..3, do: hit(instance, lq)

    check!(
      Enum.all?(after_announced, &(&1 == {:quota_exceeded, false})),
      "refusals after quota_announced: #{inspect(after_announced)}"
    )

    # 3. Usage, a refund, and a floor at zero.
    usage = usage(instance, q).hooks
    check!(usage == 3, "usage is #{usage}, want 3")
    check!(Store.quota_refund(instance, q, @budget) == :ok, "quota_refund failed")
    refunded = usage(instance, q).hooks
    check!(refunded == 2, "after a refund usage is #{refunded}, want 2")

    fq = quota(tenant: "floor-co")
    check!(admitted?(hit(instance, fq)), "the floor tenant's hit was not admitted")
    for _ <- 1..3, do: Store.quota_refund(instance, fq, @budget)
    floor = usage(instance, fq)

    check!(
      floor.hooks == 0 and floor.bytes == 0,
      "three refunds of one hit left #{inspect(floor)}"
    )

    # 4. counted_since: kept by the hits, the refund and the refusals; renewed by
    # a reset.
    kept = usage(instance, q).counted_since
    check!(kept == since, "counted_since moved from #{since} to #{inspect(kept)} without a reset")
    Process.sleep(2)
    check!(Store.quota_reset(instance, "acme", "manual", @budget) == :ok, "quota_reset failed")
    after_reset = hit(instance, q)
    check!(admitted?(after_reset), "the hit after the reset was #{inspect(after_reset)}")
    renewed = usage(instance, q)

    check!(
      renewed.hooks == 1 and is_integer(renewed.counted_since) and renewed.counted_since > since,
      "after the reset usage is #{inspect(renewed)}, want 1 hook counted since after #{since}"
    )

    # 5. A duplicate, a claim in flight and an empty bucket spend nothing.
    dq = quota(tenant: "dup-co", hooks: 10)
    first = hit(instance, dq, [], claim(instance, "evt-1", "hook-1"))
    pending = hit(instance, dq, [], claim(instance, "evt-1", "hook-2"))

    :ok =
      Store.settle(instance, [{:promote, claim(instance, "evt-1", "hook-1"), "hook-1"}], @budget)

    duplicate = hit(instance, dq, [], claim(instance, "evt-1", "hook-3"))
    bucket = [{:hooks, "dup-co", 1_000_000_000, 1_000_000_000}]
    spent = hit(instance, dq, bucket)
    denied = hit(instance, dq, bucket)
    dup_usage = usage(instance, dq).hooks

    check!(
      first == :ok and match?({:pending, _}, pending) and duplicate == {:duplicate, "hook-1"} and
        spent == :ok and match?({:rate_limited, _}, denied) and dup_usage == 2,
      "claim and bucket hits: #{inspect([first, pending, duplicate, spent, denied])}, usage #{dup_usage}, want 2"
    )

    # 6. The warning, at `hooks: 4` and `warn_percent: 50`.
    wq = quota(tenant: "warn-co", hooks: 4, warn_percent: 50)
    warned = Enum.count(for(_ <- 1..4, do: hit(instance, wq)), &(&1 == {:ok, :warning}))
    check!(warned == 1, "#{warned} hits answered {:ok, :warning}, want 1")

    # 7. TTLs.
    day_key = "#{ns}:qt:{day-co}:d#{div(System.os_time(:millisecond), 86_400_000)}"

    dayq =
      quota(tenant: "day-co", window: List.last(String.split(day_key, ":")), ttl_ms: 172_800_000)

    check!(admitted?(hit(instance, dayq)), "the day tenant's hit was not admitted")
    day_ttl = Redix.command!(conn, ["PTTL", day_key])
    check!(day_ttl > 0 and day_ttl <= 172_800_000, "the day key's TTL is #{day_ttl} ms")
    manual_ttl = Redix.command!(conn, ["PTTL", "#{ns}:qt:{acme}:manual"])
    check!(manual_ttl == -1, "the manual key's TTL is #{manual_ttl}, want none (-1)")

    # 8. No quota: one EVALSHA, no count.
    keys_before = Redix.command!(conn, ["KEYS", ns <> ":qt:*"])
    before = script_calls(conn)
    plain = Store.hit(instance, [{:hooks, "plain-co", 1_000, 1_000_000}], nil, nil, @budget)
    calls = script_calls(conn)
    keys_after = Redix.command!(conn, ["KEYS", ns <> ":qt:*"])
    check!(plain == :ok, "a hit with no quota answered #{inspect(plain)}")

    check!(
      calls.evalsha - before.evalsha == 1 and calls.eval == before.eval,
      "a hit with no quota cost #{calls.evalsha - before.evalsha} EVALSHA and #{calls.eval - before.eval} EVAL"
    )

    check!(
      Enum.sort(keys_after) == Enum.sort(keys_before),
      "a hit with no quota wrote a quota key"
    )

    "admitted=#{admitted} refused=first,again lease=retaken,confirmed usage=#{usage} " <>
      "refunded=#{refunded} reset=admitted counted_since=kept,renewed duplicate=unspent " <>
      "warned=#{warned} ttl=day:set,manual:none"
  end

  defp quota(overrides) do
    Map.merge(
      %{
        tenant: "acme",
        window: "manual",
        hooks: 3,
        bytes: nil,
        size: 2,
        ttl_ms: nil,
        warn_percent: 99,
        lease_ms: 30_000
      },
      Map.new(overrides)
    )
  end

  defp claim(_instance, key, hook_id) do
    %{
      tenant: "dup-co",
      source_id: "demo",
      key: key,
      hook_id: hook_id,
      node: node(),
      ttl_ms: 60_000,
      pending_ttl_ms: 30_000
    }
  end

  defp hit(instance, quota, charges \\ [], claim \\ nil),
    do: Store.hit(instance, charges, quota, claim, @budget)

  defp usage(instance, quota) do
    case Store.quota_usage(instance, quota.tenant, quota.window, @budget) do
      {:ok, usage} -> usage
      {:error, reason} -> throw({:fail, "quota_usage failed: #{inspect(reason)}"})
    end
  end

  defp admitted?(result), do: result in [:ok, {:ok, :warning}]

  defp script_calls(conn) do
    stats = Redix.command!(conn, ["INFO", "commandstats"])
    %{evalsha: calls(stats, "evalsha"), eval: calls(stats, "eval")}
  end

  defp calls(stats, command) do
    case Regex.run(~r/^cmdstat_#{command}:calls=(\d+)/m, stats) do
      [_, n] -> String.to_integer(n)
      nil -> 0
    end
  end

  defp wait_ready(_instance, 0), do: throw({:fail, "the store never answered quota_usage"})

  defp wait_ready(instance, attempts) do
    case Store.quota_usage(instance, "probe", "manual", @budget) do
      {:ok, _} ->
        :ok

      {:error, _} ->
        Process.sleep(50)
        wait_ready(instance, attempts - 1)
    end
  end

  defp check!(true, _why), do: :ok
  defp check!(_false, why), do: throw({:fail, why})
end

url = System.get_env("REDIS_URL", "redis://localhost:6399")
ns = "ankusa:fleet:drill:#{System.unique_integer([:positive])}"

data_dir =
  Path.join(System.tmp_dir!(), "ankusa_quota_store_drill_#{System.unique_integer([:positive])}")

config =
  Ankusa.Config.new(
    instance: :quota_store_drill,
    roles: [:edge],
    data_dir: data_dir,
    port: 0,
    fleet: %{store: {Store, url: url, namespace: ns, pool_size: 2}, timeout_ms: 50},
    rate_limits: %{scope: :fleet, default: %{rate: 1_000, burst: 1_000}},
    dedupe: %{scope: :fleet},
    source_store:
      {Ankusa.SourceStore.Static,
       sources: %{
         "demo" => [verifier: {Ankusa.Verifier.None, []}, sinks: [{Ankusa.Sink.Log, []}]]
       }}
  )

{:ok, conn} = Redix.start_link(url)
{:ok, sup} = Supervisor.start_link([{Ankusa.Instance, config}], strategy: :one_for_one)

outcome =
  try do
    {:ok, QuotaStoreDrill.run(config.instance, conn, ns)}
  catch
    {:fail, why} -> {:error, why}
    kind, reason -> {:error, Exception.format(kind, reason, __STACKTRACE__)}
  end

Supervisor.stop(sup)
{:ok, keys} = Redix.command(conn, ["KEYS", ns <> ":*"])
if keys != [], do: Redix.command!(conn, ["DEL" | keys])
Redix.stop(conn)
File.rm_rf(data_dir)

case outcome do
  {:ok, facts} ->
    IO.puts("PASS quota_store: " <> facts)

  {:error, why} ->
    IO.puts("FAIL quota_store: " <> why)
    System.halt(1)
end
