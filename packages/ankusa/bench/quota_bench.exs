# The quota counter's cost on the request path, and its process's, at size
# (QUO-5, ADR 0007 §3):
#
#     MIX_ENV=test mix run bench/quota_bench.exs
#
# One edge node. `Ankusa.Edge.Quota` is called directly: what is measured is
# the counter, not the router in front of it. Four checks:
#
#   a. `charge/4` p99 under 20 µs with 1 000 tenants counted, and again with
#      100 000: each tenant charged once first, then 100 000 timed charges over
#      them in random order, the lowest p99 of three rounds (noise only adds
#      time). A charge is one `:ets.update_counter/4` and one insert, so its
#      cost must not grow with the number of tenants (ground rule 10).
#   b. 64 processes making 10 000 charges each against one tenant with
#      `hooks: 100_000` admit exactly 100 000, and `usage/3` says 100 000:
#      concurrent charges never pass the quota.
#   c. a checkpoint of 10 000 dirty rows (`flush/1`, one synced store batch)
#      takes under 100 ms, the best of three rounds. Each round starts right
#      after the process's own one-second checkpoint has run (a marker
#      tenant's stored row changes), so the 10 000 rows are all still dirty
#      when the flush is called; after it, every row in the store holds the
#      count `usage/3` reports.
#   d. `states/1`, what the gauges read, p99 under 100 µs with 100 000 rows.
#
# Prints a table, then `PASS` as its last line; exits 1 otherwise, with the
# reasons on stderr.

Logger.configure(level: :warning)

defmodule Bench.Quota do
  alias Ankusa.Edge.Quota
  alias Ankusa.Store.Keys

  @month %{period: :month, hooks: 1_000_000_000_000}

  def month, do: @month

  def tenant(i), do: "t#{i}"

  @doc "Charges tenants `from..to` once each."
  def seed(instance, from, to) do
    for i <- from..to, do: {:ok, _} = Quota.charge(instance, tenant(i), @month, 1)
    :ok
  end

  @doc "`count` charges over tenants `1..n` in random order: each one's time in µs."
  def timed_charges(instance, n, count) do
    for _ <- 1..count do
      name = tenant(:rand.uniform(n))
      started = :erlang.monotonic_time(:nanosecond)
      {:ok, _} = Quota.charge(instance, name, @month, 1)
      (:erlang.monotonic_time(:nanosecond) - started) / 1000
    end
  end

  def percentile([], _p), do: 0.0

  def percentile(samples, p) do
    sorted = samples |> Enum.sort() |> List.to_tuple()
    idx = max(0, min(tuple_size(sorted) - 1, ceil(p * tuple_size(sorted)) - 1))
    Float.round(elem(sorted, idx) * 1.0, 2)
  end

  @doc "The lowest p99 of `rounds` rounds of `count` timed charges over tenants `1..n`."
  def charge_p99(instance, n, count, rounds) do
    1..rounds
    |> Enum.map(fn _ -> instance |> timed_charges(n, count) |> percentile(0.99) end)
    |> Enum.min()
  end

  @doc "The hooks `tenant`'s stored row holds, or `nil`."
  def stored_hooks(instance, tenant) do
    case Ankusa.Store.get(instance, :default, Keys.quota_usage(tenant)) do
      {:ok, value} ->
        {:ok, {_window, hooks, _bytes, _warned, _refused, _since}} = Quota.decode_row(value)
        hooks

      :not_found ->
        nil
    end
  end

  @doc """
  Returns once the process's periodic checkpoint has just run: `marker` is
  charged, and its stored row is polled until it holds the new count.
  """
  def after_tick(instance, marker) do
    {:ok, _} = Quota.charge(instance, marker, @month, 1)
    want = Quota.usage(instance, marker, @month).hooks
    deadline = System.monotonic_time(:millisecond) + 3_000
    await_row(instance, marker, want, deadline)
  end

  defp await_row(instance, marker, want, deadline) do
    cond do
      stored_hooks(instance, marker) == want -> :ok
      System.monotonic_time(:millisecond) > deadline -> raise "no periodic checkpoint in 3 s"
      true -> Process.sleep(1) && await_row(instance, marker, want, deadline)
    end
  end

  @doc """
  One checkpoint round: charge tenants `1..rows` once each, flush, and return
  the flush's time in ms and whether every stored row equals the count.
  """
  def checkpoint_round(instance, rows) do
    :ok = after_tick(instance, "marker")
    :ok = seed(instance, 1, rows)
    started = System.monotonic_time(:microsecond)
    :ok = Quota.flush(instance)
    ms = (System.monotonic_time(:microsecond) - started) / 1000

    names = Enum.map(1..rows, &tenant/1)

    {:ok, values} =
      Ankusa.Store.multi_get(instance, :default, Enum.map(names, &Keys.quota_usage/1))

    exact =
      Enum.zip(names, values)
      |> Enum.all?(fn
        {name, {:ok, value}} ->
          {:ok, {_w, hooks, _b, _wd, _rf, _s}} = Quota.decode_row(value)
          hooks == Quota.usage(instance, name, @month).hooks

        {_name, :not_found} ->
          false
      end)

    {Float.round(ms, 2), exact}
  end

  def states_p99(instance, calls) do
    samples =
      for _ <- 1..calls do
        started = :erlang.monotonic_time(:nanosecond)
        _ = Quota.states(instance)
        (:erlang.monotonic_time(:nanosecond) - started) / 1000
      end

    percentile(samples, 0.99)
  end
end

alias Ankusa.Edge.Quota
alias Bench.Quota, as: B

charge_budget_us = 20.0
checkpoint_budget_ms = 100.0
states_budget_us = 100.0

small = 1_000
large = 100_000
timed = 100_000
checkpoint_rows = 10_000

dir =
  Path.join(
    System.tmp_dir!(),
    "ankusa_quotabench_#{System.unique_integer([:positive])}_" <>
      Base.encode16(:crypto.strong_rand_bytes(4), case: :lower)
  )

File.mkdir_p!(dir)
System.at_exit(fn _ -> File.rm_rf(dir) end)

config =
  Ankusa.Config.new(
    instance: :quotabench,
    data_dir: dir,
    port: 0,
    roles: [:edge],
    source_store: {Ankusa.SourceStore.Static, sources: %{}}
  )

{:ok, instance_sup} = Ankusa.Instance.start_link(config)
inst = config.instance

# ── a: a charge's cost at 10^3 and 10^5 tenants ─────────────────────────────

:ok = B.seed(inst, 1, small)
:ok = Quota.flush(inst)
p99_small = B.charge_p99(inst, small, timed, 3)

:ok = B.seed(inst, small + 1, large)
:ok = Quota.flush(inst)
p99_large = B.charge_p99(inst, large, timed, 3)

# ── b: concurrent charges against one quota ─────────────────────────────────

hot = %{period: :manual, hooks: 100_000}

admitted =
  1..64
  |> Task.async_stream(
    fn _ ->
      Enum.count(1..10_000, fn _ -> match?({:ok, _}, Quota.charge(inst, "hot", hot, 1)) end)
    end,
    max_concurrency: 64,
    timeout: :infinity
  )
  |> Enum.reduce(0, fn {:ok, n}, acc -> acc + n end)

hot_usage = Quota.usage(inst, "hot", hot).hooks

# ── c: a checkpoint of 10 000 dirty rows ────────────────────────────────────

checkpoints = for _ <- 1..3, do: B.checkpoint_round(inst, checkpoint_rows)
checkpoint_ms = checkpoints |> Enum.map(&elem(&1, 0)) |> Enum.min()
checkpoints_exact = Enum.all?(checkpoints, &elem(&1, 1))

# ── d: the gauges' read at 10^5 rows ────────────────────────────────────────

%{rows: rows} = Quota.states(inst)
states_p99 = B.states_p99(inst, 1_000)

Supervisor.stop(instance_sup)

IO.puts("""

quota bench
-----------------------------------------------------------
charge p99 µs        #{p99_small} at #{small} tenants, #{p99_large} at #{large} (budget #{charge_budget_us})
concurrent charges   #{admitted} of 640000 admitted against hooks: 100000, usage #{hot_usage}
checkpoint ms        #{Enum.map_join(checkpoints, ", ", &elem(&1, 0))} for #{checkpoint_rows} dirty rows (best #{checkpoint_ms}, budget #{checkpoint_budget_ms}), rows exact: #{checkpoints_exact}
states/1 p99 µs      #{states_p99} at #{rows} rows (budget #{states_budget_us})
""")

failures =
  Enum.reject(
    [
      {p99_small < charge_budget_us,
       "charge p99 #{p99_small} µs at #{small} tenants is not under #{charge_budget_us} µs"},
      {p99_large < charge_budget_us,
       "charge p99 #{p99_large} µs at #{large} tenants is not under #{charge_budget_us} µs"},
      {admitted == 100_000 and hot_usage == 100_000,
       "64 x 10000 concurrent charges against hooks: 100000 admitted #{admitted}, usage #{hot_usage}"},
      {checkpoint_ms < checkpoint_budget_ms,
       "a checkpoint of #{checkpoint_rows} rows took #{checkpoint_ms} ms, not under #{checkpoint_budget_ms}"},
      {checkpoints_exact, "a flushed row does not hold the count usage/3 reports"},
      {rows >= large, "states/1 counted #{rows} rows, wanted at least #{large}"},
      {states_p99 < states_budget_us,
       "states/1 p99 #{states_p99} µs at #{rows} rows is not under #{states_budget_us} µs"}
    ],
    &elem(&1, 0)
  )

if failures == [] do
  IO.puts("PASS")
else
  for {_, message} <- failures, do: IO.write(:stderr, "quota_bench: #{message}\n")
  System.halt(1)
end
