# The pen's policy class under a tenant's flood (HLD-2, ADR 0007 §5, ground
# rule 4's check):
#
#     MIX_ENV=test mix run bench/hold_isolation_bench.exs
#
# One edge node with the default `quarantine` config (per-source bucket 100 /
# 20 per s; per-tenant write bucket 100 / 20 per s; 500 of the pen's 1 000
# waiting writes for holds), and `SOURCES` sources whose signature check always
# fails and whose policy is `:quarantine`. Three phases, each paced open-loop
# (calls start on a 10 ms clock, whatever the node answers, so latency is not
# hidden by a closed loop slowing itself down):
#
#   1. `LIGHT` forged hooks/s over the sources through `Ingest.ingest/2` for
#      `SECONDS`: their p99 is the baseline;
#   2. the same, while one tenant calls `Hold.put/4` `RATE` times a second with
#      a share of 10 000 000 hooks and as many bytes (so only its write bucket
#      bounds it): 99:1;
#   3. the forged hooks go on for 2 s while 20 tenants make 100 `Hold.put/4`
#      calls each at one instant: 2 000 writes for 1 000 waiting slots, of
#      which holds may take 500.
#
# Prints one JSON line and a table, then `PASS`; exits 1 unless
#
#   * every forged hook of the three phases was quarantined (none `:overload`,
#     none `:quarantine_full`),
#   * the forged hooks' p99 in phase 2 is within 2x of phase 1's (or under
#     25 ms: at that scale a scheduler hiccup is the whole difference),
#   * the flooding tenant got between `hold_burst` and `hold_burst + hold_rate
#     x (elapsed seconds + 1)` holds, and `{:rate_limited, _}` for every other
#     call,
#   * every refused call of phase 3 said `{:error, :overload}`, and
#   * after the run the class holds exactly the hooks answered `:ok`, nothing
#     is left waiting, and the share table agrees with a fold of the holds.
#
# Env knobs: SOURCES (10), LIGHT (100; a multiple of 100), SECONDS (10), RATE
# (10000; a multiple of 100), BODY_BYTES (256).

Logger.configure(level: :warning)

defmodule Bench.HoldIsolation do
  @tick_ms 10

  def env_int(name, default), do: String.to_integer(System.get_env(name, "#{default}"))

  @doc """
  Starts `rate` calls of `fun.(n)` a second for `seconds`, on a 10 ms clock, in
  a process of its own. Returns a task whose result is the elapsed ms and the
  `{latency_us, result}` of every call, once all have answered.
  """
  def paced(rate, seconds, fun) do
    Task.async(fn ->
      per_tick = div(rate, div(1000, @tick_ms))
      ticks = seconds * div(1000, @tick_ms)
      table = :ets.new(:latencies, [:duplicate_bag, :public, write_concurrency: true])
      t0 = System.monotonic_time(:millisecond)

      for tick <- 0..(ticks - 1), i <- 1..per_tick do
        if i == 1 do
          wait = t0 + tick * @tick_ms - System.monotonic_time(:millisecond)
          if wait > 0, do: Process.sleep(wait)
        end

        n = tick * per_tick + i

        spawn(fn ->
          started = System.monotonic_time(:microsecond)
          result = fun.(n)
          :ets.insert(table, {System.monotonic_time(:microsecond) - started, result})
        end)
      end

      await(table, ticks * per_tick, System.monotonic_time(:second) + 120)
      results = :ets.tab2list(table)
      :ets.delete(table)
      {System.monotonic_time(:millisecond) - t0, results}
    end)
  end

  defp await(table, expected, deadline) do
    cond do
      :ets.info(table, :size) >= expected -> :ok
      System.monotonic_time(:second) > deadline -> raise "calls never answered"
      true -> Process.sleep(20) && await(table, expected, deadline)
    end
  end

  def percentile_ms([], _p), do: 0.0

  def percentile_ms(latencies_us, p) do
    sorted = latencies_us |> Enum.sort() |> List.to_tuple()
    idx = max(0, min(tuple_size(sorted) - 1, ceil(p * tuple_size(sorted)) - 1))
    Float.round(elem(sorted, idx) / 1000, 3)
  end

  def quarantined?({_latency, {:quarantined, _reason}}), do: true
  def quarantined?(_other), do: false

  def envelope(tenant, body) do
    %Ankusa.Envelope{
      id: Ankusa.UUIDv7.generate(),
      source_id: "held",
      tenant_id: tenant,
      received_at: System.system_time(:millisecond),
      method: "POST",
      path: "/webhooks/#{tenant}/held",
      headers: [],
      body: body,
      size: byte_size(body)
    }
  end
end

alias Bench.HoldIsolation, as: B
alias Ankusa.Edge.{Hold, Quarantine}

sources = B.env_int("SOURCES", 10)
light = B.env_int("LIGHT", 100)
seconds = B.env_int("SECONDS", 10)
rate = B.env_int("RATE", 10_000)
body_bytes = B.env_int("BODY_BYTES", 256)

secret = "whsec_" <> Base.encode64("supersecret-key")

quarantining =
  Map.new(1..sources, fn i ->
    {"q-#{i}",
     [
       verifier: {Ankusa.Verifier.Hmac, scheme: :standard_webhooks, secret: secret},
       on_verify_failure: :quarantine,
       sinks: [{Ankusa.Sink.Log, []}]
     ]}
  end)

dir =
  Path.join(
    System.tmp_dir!(),
    "ankusa_hbench_#{System.system_time(:microsecond)}_#{System.unique_integer([:positive])}_" <>
      Base.encode16(:crypto.strong_rand_bytes(4), case: :lower)
  )

File.mkdir_p!(dir)
System.at_exit(fn _ -> File.rm_rf(dir) end)

config =
  Ankusa.Config.new(
    instance: :hbench,
    data_dir: dir,
    port: 0,
    roles: [:edge],
    source_store: {Ankusa.SourceStore.Static, sources: quarantining}
  )

{:ok, instance_sup} = Ankusa.Instance.start_link(config)

%{hold_rate: hold_rate, hold_burst: hold_burst} = config.quarantine
pad = String.duplicate("x", body_bytes)
body = ~s({"pad":"#{pad}"})
flood_share = %{max_hooks: 10_000_000, max_bytes: 10_000_000}
burst_share = %{max_hooks: 10_000, max_bytes: 67_108_864}

forged = fn n ->
  source = "q-#{rem(n, sources) + 1}"

  Ankusa.Edge.Ingest.ingest(:hbench, %{
    source_id: source,
    method: "POST",
    path: "/webhooks/#{source}",
    headers: [{"webhook-signature", "v1,nope"}],
    body: ~s({"n":#{n},"pad":"#{pad}"})
  })
end

flood = fn _n -> Hold.put(:hbench, B.envelope("flood", body), :quota_exceeded, flood_share) end

# Warm the code paths and the store before anything is measured: a few forged
# hooks per source, and the hold path on a tenant nobody else uses (its holds
# are counted below like every other).
for n <- 1..(sources * 5), do: forged.(n)

warm_holds =
  for _ <- 1..10, do: Hold.put(:hbench, B.envelope("warm", body), :suspended, burst_share)

# ── phase 1: the forged hooks alone ─────────────────────────────────────────

{_ms, solo} = B.paced(light, seconds, forged) |> Task.await(180_000)
solo_p99 = solo |> Enum.map(&elem(&1, 0)) |> B.percentile_ms(0.99)

# ── phase 2: one tenant floods the policy class, 99:1 ───────────────────────

light_task = B.paced(light, seconds, forged)
flood_task = B.paced(rate, seconds, flood)
{flood_ms, flooded} = Task.await(flood_task, 180_000)
{_ms, beside} = Task.await(light_task, 180_000)

beside_p99 = beside |> Enum.map(&elem(&1, 0)) |> B.percentile_ms(0.99)
flood_ok = Enum.count(flooded, &match?({_, :ok}, &1))
flood_limited = Enum.count(flooded, &match?({_, {:rate_limited, _}}, &1))
flood_other = length(flooded) - flood_ok - flood_limited
flood_p99 = flooded |> Enum.map(&elem(&1, 0)) |> B.percentile_ms(0.99)
flood_max_ok = hold_burst + hold_rate * (flood_ms / 1000 + 1)

# ── phase 3: 2 000 holds at one instant, beside the forged hooks ────────────

burst_light = B.paced(light, 2, forged)
Process.sleep(500)

burst_callers =
  for t <- 1..20, _ <- 1..100 do
    Task.async(fn ->
      receive do
        :go -> Hold.put(:hbench, B.envelope("t-#{t}", body), :quota_exceeded, burst_share)
      end
    end)
  end

Enum.each(burst_callers, &send(&1.pid, :go))
burst_answers = Task.await_many(burst_callers, 60_000)
{_ms, burst_beside} = Task.await(burst_light, 180_000)

burst_ok = Enum.count(burst_answers, &(&1 == :ok))
burst_overload = Enum.count(burst_answers, &(&1 == {:error, :overload}))
burst_other = length(burst_answers) - burst_ok - burst_overload

# ── what the pen holds ──────────────────────────────────────────────────────

forged_all = solo ++ beside ++ burst_beside
forged_refused = Enum.reject(forged_all, &B.quarantined?/1)

{:ok, held} = Quarantine.held(:hbench)
hold_pending = :ets.lookup_element(:ankusa_quarantine_counters_hbench, :hold_pending, 2)
warm_ok = Enum.count(warm_holds, &(&1 == :ok))
answered_ok = warm_ok + flood_ok + burst_ok

%{lo: lo, hi: hi} = Ankusa.Store.Keys.family(:holds)

{:ok, folded} =
  Ankusa.Store.fold(:hbench, :holds, {lo, hi}, %{}, fn key, value, acc ->
    {tenant, _at, _id} = Ankusa.Store.Keys.decode_hold_summary(key)
    size = :erlang.binary_to_term(value).size
    {:cont, Map.update(acc, tenant, {1, size}, fn {h, b} -> {h + 1, b + size} end)}
  end)

shares =
  :hbench
  |> Quarantine.shares_table()
  |> :ets.tab2list()
  |> Map.new(fn {tenant, hooks, bytes, _full} -> {tenant, {hooks, bytes}} end)

report = %{
  forged: length(forged_all),
  forged_refused: length(forged_refused),
  light_solo_p99_ms: solo_p99,
  light_flood_p99_ms: beside_p99,
  flood_calls: length(flooded),
  flood_ok: flood_ok,
  flood_rate_limited: flood_limited,
  flood_other: flood_other,
  flood_ok_max: Float.round(flood_max_ok * 1.0, 1),
  flood_elapsed_ms: flood_ms,
  flood_p99_ms: flood_p99,
  burst_calls: length(burst_answers),
  burst_ok: burst_ok,
  burst_overload: burst_overload,
  burst_other: burst_other,
  held_hooks: held.held_hooks,
  answered_ok: answered_ok,
  pending: held.pending,
  hold_pending: hold_pending,
  shares_match_fold: shares == folded
}

IO.puts(Jason.encode!(report))

IO.puts("""

hold isolation bench (#{light}/s forged over #{sources} sources; #{rate}/s holds for one tenant; #{seconds} s)
-----------------------------------------------------------------------------
forged quarantined     #{report.forged - report.forged_refused} of #{report.forged} (#{report.forged_refused} refused)
forged p99 ms solo     #{report.light_solo_p99_ms}
forged p99 ms flood    #{report.light_flood_p99_ms}
flood calls            #{report.flood_calls} in #{report.flood_elapsed_ms} ms (p99 #{report.flood_p99_ms} ms)
flood held / limited   #{report.flood_ok} / #{report.flood_rate_limited} (other #{report.flood_other}; held between #{hold_burst} and #{report.flood_ok_max})
burst held / overload  #{report.burst_ok} / #{report.burst_overload} of #{report.burst_calls} (other #{report.burst_other})
class holds            #{report.held_hooks} (answered ok #{report.answered_ok})
waiting writes         #{report.pending} (holds #{report.hold_pending})
shares match a fold    #{report.shares_match_fold}
""")

failures =
  Enum.reject(
    [
      {forged_refused == [],
       "#{length(forged_refused)} forged hook(s) were not quarantined: " <>
         inspect(forged_refused |> Enum.map(&elem(&1, 1)) |> Enum.uniq() |> Enum.take(5))},
      {beside_p99 <= max(2 * solo_p99, 25.0),
       "forged p99 #{beside_p99} ms beside the flood is over 2x its solo #{solo_p99} ms"},
      {flood_ok >= hold_burst and flood_ok <= flood_max_ok,
       "the flooding tenant held #{flood_ok}, wanted #{hold_burst}..#{report.flood_ok_max}"},
      {flood_other == 0,
       "#{flood_other} flood call(s) were neither held nor rate limited: " <>
         inspect(
           flooded
           |> Enum.map(&elem(&1, 1))
           |> Enum.reject(&(&1 == :ok or match?({:rate_limited, _}, &1)))
           |> Enum.uniq()
         )},
      {burst_other == 0,
       "#{burst_other} burst call(s) were refused other than overload: " <>
         inspect(burst_answers |> Enum.reject(&(&1 in [:ok, {:error, :overload}])) |> Enum.uniq())},
      {held.held_hooks == answered_ok,
       "the class counts #{held.held_hooks} holds, #{answered_ok} were answered ok"},
      {held.pending == 0 and hold_pending == 0,
       "#{held.pending} write(s) (#{hold_pending} hold(s)) still waiting after the run"},
      {shares == folded, "the share table does not match a fold of the holds"}
    ],
    &elem(&1, 0)
  )

Supervisor.stop(instance_sup)

if failures == [] do
  IO.puts("PASS")
else
  for {_, message} <- failures, do: IO.write(:stderr, "hold_isolation_bench: #{message}\n")
  IO.puts("FAIL")
  System.halt(1)
end
