# The quarantine pen's gauge and its purge at size (PEN-1):
#
#     MIX_ENV=test mix run bench/quarantine_purge_bench.exs
#
# One edge node whose pen holds `ENTRIES` (default 50 000) entries of source
# `bulk` and 10 of source `small`, received in that order. Four checks:
#
#   a. `Quarantine.held/1`, the gauge's read, answers from counters: 100 calls,
#      p99 under 1 ms, and its entries and bytes are what a fold of the pen
#      counts.
#   b. a purge that matches nothing scans the whole pen in a loop, from one
#      process, while another makes 500 `put/3` at 100 a second (open loop, on
#      a 10 ms clock): every put answers `:ok` and their p99 is under 50 ms.
#      The purge scans in its own process, so the pen's writes never queue
#      behind it.
#   c. `purge(%{source_id: "small"}, 1000)` deletes the 10 (with `more: false`:
#      its scan reached the end), and `held/1` then reports `ENTRIES` entries
#      and exactly the bytes the remaining summaries sum to.
#   d. after a restart of the instance on the same data dir, `held/1` reports
#      the same entries and bytes.
#
# Prints a table, then `PASS` as its last line; exits 1 otherwise, with the
# reasons on stderr.
#
# Env knobs: ENTRIES (50000; at most 99000, so that a purge of the whole pen
# stays inside its 100 000-key budget), BODY_BYTES (256).

Logger.configure(level: :warning)

defmodule Bench.QuarantinePurge do
  @tick_ms 10

  alias Ankusa.Edge.Quarantine

  def env_int(name, default), do: String.to_integer(System.get_env(name, "#{default}"))

  def envelope(source_id, received_at, body) do
    %Ankusa.Envelope{
      id: Ankusa.UUIDv7.generate(),
      source_id: source_id,
      tenant_id: "default",
      received_at: received_at,
      method: "POST",
      path: "/webhooks/#{source_id}",
      headers: [],
      body: body,
      size: byte_size(body)
    }
  end

  @doc "Puts `count` entries of `source_id`, received from `first_at` on, 256 at a time."
  def fill(instance, source_id, first_at, count, body) do
    0..(count - 1)
    |> Task.async_stream(
      fn i ->
        Quarantine.put(instance, envelope(source_id, first_at + i, body), :bad_signature)
      end,
      max_concurrency: 256,
      ordered: false,
      timeout: 60_000
    )
    |> Enum.count(&match?({:ok, :ok}, &1))
  end

  @doc "The pen's summaries as a fold counts them: `{entries, bytes}`, and the fold's time."
  def fold(instance) do
    %{lo: lo, hi: hi} = Ankusa.Store.Keys.family(:quarantine)
    started = System.monotonic_time(:microsecond)

    {:ok, totals} =
      Ankusa.Store.fold(instance, :quarantine, {lo, hi}, {0, 0}, fn _key, value, {n, bytes} ->
        {:cont, {n + 1, bytes + :erlang.binary_to_term(value).size}}
      end)

    {totals, System.monotonic_time(:microsecond) - started}
  end

  @doc """
  Starts `count` calls of `fun.(n)` at `rate` a second, on a 10 ms clock, in a
  process of its own. Returns a task whose result is every call's
  `{latency_us, result}`, once all have answered.
  """
  def paced(rate, count, fun) do
    Task.async(fn ->
      per_tick = max(div(rate, div(1000, @tick_ms)), 1)
      ticks = div(count, per_tick)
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
      results
    end)
  end

  defp await(table, expected, deadline) do
    cond do
      :ets.info(table, :size) >= expected -> :ok
      System.monotonic_time(:second) > deadline -> raise "calls never answered"
      true -> Process.sleep(20) && await(table, expected, deadline)
    end
  end

  @doc "Purges `%{source_id: \"nope\"}` until `stop?.()` and at least `min_ms`: every pass's result and time."
  def purge_loop(instance, min_ms, stop?) do
    Task.async(fn ->
      purge_loop(instance, System.monotonic_time(:millisecond) + min_ms, stop?, [])
    end)
  end

  defp purge_loop(instance, until_ms, stop?, passes) do
    if passes != [] and stop?.() and System.monotonic_time(:millisecond) >= until_ms do
      Enum.reverse(passes)
    else
      started = System.monotonic_time(:microsecond)
      result = Quarantine.purge(instance, %{source_id: "nope"}, 1000)
      pass = {System.monotonic_time(:microsecond) - started, result}
      purge_loop(instance, until_ms, stop?, [pass | passes])
    end
  end

  def percentile_ms([], _p), do: 0.0

  def percentile_ms(latencies_us, p) do
    sorted = latencies_us |> Enum.sort() |> List.to_tuple()
    idx = max(0, min(tuple_size(sorted) - 1, ceil(p * tuple_size(sorted)) - 1))
    Float.round(elem(sorted, idx) / 1000, 3)
  end
end

alias Ankusa.Edge.Quarantine
alias Bench.QuarantinePurge, as: B

entries = B.env_int("ENTRIES", 50_000)
body_bytes = B.env_int("BODY_BYTES", 256)

if entries < 1 or entries > 99_000 do
  IO.write(:stderr, "quarantine_purge_bench: ENTRIES must be from 1 to 99000, got #{entries}\n")
  System.halt(1)
end

dir =
  Path.join(
    System.tmp_dir!(),
    "ankusa_qpbench_#{System.system_time(:microsecond)}_#{System.unique_integer([:positive])}_" <>
      Base.encode16(:crypto.strong_rand_bytes(4), case: :lower)
  )

File.mkdir_p!(dir)
System.at_exit(fn _ -> File.rm_rf(dir) end)

# Buckets wide enough that no put is ever rate limited: what is measured is the
# pen's write, not its admission.
config =
  Ankusa.Config.new(
    instance: :qpbench,
    data_dir: dir,
    port: 0,
    roles: [:edge],
    source_store: {Ankusa.SourceStore.Static, sources: %{}},
    quarantine: %{burst: 1_000_000, rate: 1_000_000}
  )

{:ok, instance_sup} = Ankusa.Instance.start_link(config)

body = String.duplicate("x", body_bytes)
# A day ago, a millisecond apart: oldest first, `bulk` and then `small`, and
# every live put of (b) after both.
base = System.system_time(:millisecond) - 86_400_000

bulk_ok = B.fill(:qpbench, "bulk", base, entries, body)
small_ok = B.fill(:qpbench, "small", base + entries, 10, body)

# ── a: the gauge's read ─────────────────────────────────────────────────────

held_calls =
  for _ <- 1..100 do
    started = System.monotonic_time(:microsecond)
    result = Quarantine.held(:qpbench)
    {System.monotonic_time(:microsecond) - started, result}
  end

held_p99 = held_calls |> Enum.map(&elem(&1, 0)) |> B.percentile_ms(0.99)
{:ok, held_a} = held_calls |> List.last() |> elem(1)
{{fold_entries, fold_bytes}, fold_us} = B.fold(:qpbench)

# ── b: a purge that matches nothing, in a loop, while 500 puts arrive ───────

puts_done = :atomics.new(1, [])

live = fn _n ->
  Quarantine.put(
    :qpbench,
    B.envelope("live", System.system_time(:millisecond), body),
    :bad_signature
  )
end

purges = B.purge_loop(:qpbench, 3_000, fn -> :atomics.get(puts_done, 1) == 1 end)
puts = B.paced(100, 500, live) |> Task.await(180_000)
:atomics.put(puts_done, 1, 1)
passes = Task.await(purges, 180_000)

puts_ok = Enum.count(puts, &match?({_, :ok}, &1))
put_p99 = puts |> Enum.map(&elem(&1, 0)) |> B.percentile_ms(0.99)
put_max = puts |> Enum.map(&elem(&1, 0)) |> B.percentile_ms(1.0)
passes_clean = Enum.count(passes, &match?({_, {:ok, %{deleted: 0, bytes: 0, more: false}}}, &1))
pass_p50 = passes |> Enum.map(&elem(&1, 0)) |> B.percentile_ms(0.5)
live_purged = Quarantine.purge(:qpbench, %{source_id: "live"}, 1000)

# ── c: a selective purge, and the counts after it ───────────────────────────

small_purged = Quarantine.purge(:qpbench, %{source_id: "small"}, 1000)
{:ok, held_c} = Quarantine.held(:qpbench)
{{left_entries, left_bytes}, _us} = B.fold(:qpbench)

# ── d: a restart ────────────────────────────────────────────────────────────

Supervisor.stop(instance_sup)
{:ok, instance_sup} = Ankusa.Instance.start_link(config)
{:ok, held_d} = Quarantine.held(:qpbench)
Supervisor.stop(instance_sup)

IO.puts("""

quarantine purge bench (#{entries} + 10 entries, #{body_bytes} B bodies)
-----------------------------------------------------------
filled               #{bulk_ok} bulk + #{small_ok} small
held/1 p99 ms        #{held_p99} (a fold of the pen: #{Float.round(fold_us / 1000, 1)} ms)
held/1 entries       #{held_a.entries} (fold #{fold_entries})
held/1 bytes         #{held_a.bytes} (fold #{fold_bytes})
purge passes         #{length(passes)} (#{passes_clean} found nothing), p50 #{pass_p50} ms
puts during purges   #{puts_ok} of #{length(puts)} ok, p99 #{put_p99} ms, max #{put_max} ms
live purged          #{inspect(live_purged)}
small purged         #{inspect(small_purged)}
after purge          #{held_c.entries} entries, #{held_c.bytes} bytes, #{held_c.pending} pending (fold #{left_entries}, #{left_bytes})
after restart        #{held_d.entries} entries, #{held_d.bytes} bytes
""")

failures =
  Enum.reject(
    [
      {bulk_ok == entries and small_ok == 10,
       "only #{bulk_ok} bulk and #{small_ok} small puts of #{entries} and 10 were :ok"},
      {held_p99 < 1.0, "held/1 p99 #{held_p99} ms is not under 1 ms"},
      {held_a.entries == fold_entries and held_a.entries == entries + 10,
       "held/1 says #{held_a.entries} entries, a fold counts #{fold_entries}, #{entries + 10} were put"},
      {held_a.bytes == fold_bytes,
       "held/1 says #{held_a.bytes} bytes, a fold sums #{fold_bytes}"},
      {passes != [] and passes_clean == length(passes),
       "#{length(passes) - passes_clean} of #{length(passes)} purge passes did not find nothing to the end"},
      {puts_ok == 500 and length(puts) == 500,
       "#{puts_ok} of #{length(puts)} puts during the purges answered :ok, wanted 500"},
      {put_p99 < 50.0, "put p99 #{put_p99} ms during the purges is not under 50 ms"},
      {match?({:ok, %{deleted: 500, more: false}}, live_purged),
       "purging the 500 live puts answered #{inspect(live_purged)}"},
      {match?({:ok, %{deleted: 10, more: false}}, small_purged),
       "purge(%{source_id: \"small\"}, 1000) answered #{inspect(small_purged)}, wanted deleted: 10"},
      {held_c.entries == entries and left_entries == entries,
       "after the purge held/1 says #{held_c.entries} entries, a fold #{left_entries}, wanted #{entries}"},
      {held_c.bytes == left_bytes,
       "after the purge held/1 says #{held_c.bytes} bytes, the summaries sum to #{left_bytes}"},
      {held_c.pending == 0, "#{held_c.pending} write(s) still pending"},
      {held_d.entries == held_c.entries and held_d.bytes == held_c.bytes,
       "after a restart held/1 says #{held_d.entries} entries and #{held_d.bytes} bytes, " <>
         "before it #{held_c.entries} and #{held_c.bytes}"}
    ],
    &elem(&1, 0)
  )

if failures == [] do
  IO.puts("PASS")
else
  for {_, message} <- failures, do: IO.write(:stderr, "quarantine_purge_bench: #{message}\n")
  System.halt(1)
end
