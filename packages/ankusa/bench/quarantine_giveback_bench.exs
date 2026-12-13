# The pen settles its own counts on every delete (PEN-2, ADR 0008 §1):
#
#     MIX_ENV=test mix run bench/quarantine_giveback_bench.exs
#
# One edge node whose pen holds 2 000 entries of source `bulk` (tenant
# `default`) and then 100 of source `acme-erase` (tenant `acme`), received in
# that order. Four checks, each comparing `Quarantine.held/1`'s `bytes` and
# `entries` with a fold of the pen's summaries:
#
#   a. the pen is suspended, a process asks it to delete the 100 oldest `bulk`
#      entries (`Quarantine.delete/5`) and is killed while its request waits;
#      the pen resumes and commits the delete. Nobody is left to give the bytes
#      back but the pen, and the counts equal the fold, with 1 900 `bulk` left.
#   b. `purge(%{source_id: "bulk"}, 500)` deletes 500; the counts equal the fold.
#   c. an erase's pen stage (`Tenant.Erase.run(:quarantine, job)`) for `acme`
#      removes its 100; the counts equal the fold.
#   d. after a restart of the instance on the same data dir, `held/1` reports
#      the same entries and bytes, with nothing pending.
#
# Prints a table, then `PASS` as its last line; exits 1 otherwise, with the
# reasons on stderr.
#
# Env knobs: BODY_BYTES (256).

Logger.configure(level: :warning)

defmodule Bench.QuarantineGiveback do
  alias Ankusa.Edge.Quarantine

  def env_int(name, default), do: String.to_integer(System.get_env(name, "#{default}"))

  def envelope(source_id, tenant_id, received_at, body) do
    %Ankusa.Envelope{
      id: Ankusa.UUIDv7.generate(),
      source_id: source_id,
      tenant_id: tenant_id,
      received_at: received_at,
      method: "POST",
      path: "/webhooks/#{source_id}",
      headers: [],
      body: body,
      size: byte_size(body)
    }
  end

  @doc "Puts `count` entries of `source_id`, received from `first_at` on, 256 at a time."
  def fill(instance, source_id, tenant_id, first_at, count, body) do
    0..(count - 1)
    |> Task.async_stream(
      fn i ->
        Quarantine.put(
          instance,
          envelope(source_id, tenant_id, first_at + i, body),
          :bad_signature
        )
      end,
      max_concurrency: 256,
      ordered: false,
      timeout: 60_000
    )
    |> Enum.count(&match?({:ok, :ok}, &1))
  end

  @doc """
  The pen as a fold of its summaries sees it: `entries`, `bytes`, the entries
  per source, and the `{summary_key, size}` of every entry, oldest first.
  """
  def fold(instance) do
    %{lo: lo, hi: hi} = Ankusa.Store.Keys.family(:quarantine)

    {:ok, {entries, bytes, by_source, hits}} =
      Ankusa.Store.fold(instance, :quarantine, {lo, hi}, {0, 0, %{}, []}, fn key,
                                                                             value,
                                                                             {n, b, by, hits} ->
        summary = :erlang.binary_to_term(value)

        {:cont,
         {n + 1, b + summary.size, Map.update(by, summary.source_id, 1, &(&1 + 1)),
          [{key, summary.size} | hits]}}
      end)

    %{entries: entries, bytes: bytes, by_source: by_source, hits: Enum.reverse(hits)}
  end

  @doc "Whether `held/1` agrees with `fold`, and a line saying how."
  def agrees?(held, fold), do: held.entries == fold.entries and held.bytes == fold.bytes

  def line(held, fold),
    do:
      "held #{held.entries} entries / #{held.bytes} B, fold #{fold.entries} / #{fold.bytes} B, " <>
        "by source #{inspect(fold.by_source)}"

  def await(fun, deadline_ms) do
    cond do
      fun.() -> :ok
      System.monotonic_time(:millisecond) > deadline_ms -> :timeout
      true -> Process.sleep(5) && await(fun, deadline_ms)
    end
  end
end

alias Ankusa.Audit.Context
alias Ankusa.Edge.Quarantine
alias Bench.QuarantineGiveback, as: B

body = String.duplicate("x", B.env_int("BODY_BYTES", 256))

dir =
  Path.join(
    System.tmp_dir!(),
    "ankusa_qgbench_#{System.system_time(:microsecond)}_#{System.unique_integer([:positive])}_" <>
      Base.encode16(:crypto.strong_rand_bytes(4), case: :lower)
  )

File.mkdir_p!(dir)
System.at_exit(fn _ -> File.rm_rf(dir) end)

# Buckets wide enough that no put is ever rate limited.
config =
  Ankusa.Config.new(
    instance: :qgbench,
    data_dir: dir,
    port: 0,
    roles: [:edge],
    source_store: {Ankusa.SourceStore.Static, sources: %{}},
    quarantine: %{burst: 1_000_000, rate: 1_000_000}
  )

{:ok, instance_sup} = Ankusa.Instance.start_link(config)

# A day ago, a millisecond apart: `bulk` oldest, then `acme-erase`.
base = System.system_time(:millisecond) - 86_400_000
bulk_ok = B.fill(:qgbench, "bulk", "default", base, 2_000, body)
acme_ok = B.fill(:qgbench, "acme-erase", "acme", base + 2_000, 100, body)

# ── a: the caller of a delete dies while the pen holds its request ──────────

oldest = :qgbench |> B.fold() |> Map.fetch!(:hits) |> Enum.take(100)
pen = Ankusa.whereis(:qgbench, :quarantine)
:ok = :sys.suspend(pen)

caller =
  spawn(fn ->
    Quarantine.delete(
      :qgbench,
      :verification,
      oldest,
      %{action: "quarantine.purge", resource: "quarantine", detail: %{}},
      Context.system()
    )
  end)

queued =
  B.await(
    fn -> match?({:message_queue_len, n} when n >= 1, Process.info(pen, :message_queue_len)) end,
    System.monotonic_time(:millisecond) + 5_000
  )

Process.exit(caller, :kill)
:ok = :sys.resume(pen)
# Every message before this one, the dead caller's delete included, is handled.
_ = :sys.get_state(pen)
caller_alive = Process.alive?(caller)
{:ok, held_a} = Quarantine.held(:qgbench)
fold_a = B.fold(:qgbench)

# ── b: a purge ──────────────────────────────────────────────────────────────

purged = Quarantine.purge(:qgbench, %{source_id: "bulk"}, 500)
{:ok, held_b} = Quarantine.held(:qgbench)
fold_b = B.fold(:qgbench)

# ── c: an erase's pen stage ─────────────────────────────────────────────────

erased =
  Ankusa.Tenant.Erase.run(:quarantine, %{
    instance: :qgbench,
    tenant: "acme",
    context: Context.system(),
    counts: %{}
  })

{:ok, held_c} = Quarantine.held(:qgbench)
fold_c = B.fold(:qgbench)

# ── d: a restart ────────────────────────────────────────────────────────────

Supervisor.stop(instance_sup)
{:ok, instance_sup} = Ankusa.Instance.start_link(config)
{:ok, held_d} = Quarantine.held(:qgbench)
Supervisor.stop(instance_sup)

IO.puts("""

quarantine give-back bench (2000 bulk + 100 acme entries, #{byte_size(body)} B bodies)
-----------------------------------------------------------
filled               #{bulk_ok} bulk + #{acme_ok} acme-erase
a. killed caller     queued=#{queued}, caller alive=#{caller_alive}; #{B.line(held_a, fold_a)}
b. purge             #{inspect(purged)}; #{B.line(held_b, fold_b)}
c. erase             #{inspect(erased)}; #{B.line(held_c, fold_c)}
d. after restart     #{held_d.entries} entries / #{held_d.bytes} B, #{held_d.pending} pending
""")

failures =
  Enum.reject(
    [
      {bulk_ok == 2_000 and acme_ok == 100,
       "only #{bulk_ok} bulk and #{acme_ok} acme-erase puts of 2000 and 100 were :ok"},
      {queued == :ok, "the delete's request never reached the suspended pen"},
      {not caller_alive, "the caller of the delete was not killed"},
      {B.agrees?(held_a, fold_a),
       "a: after the killed caller's delete, #{B.line(held_a, fold_a)}"},
      {fold_a.by_source == %{"bulk" => 1_900, "acme-erase" => 100},
       "a: the pen holds #{inspect(fold_a.by_source)}, wanted 1900 bulk and 100 acme-erase"},
      {match?({:ok, %{deleted: 500}}, purged),
       "b: purge(%{source_id: \"bulk\"}, 500) answered #{inspect(purged)}, wanted deleted: 500"},
      {B.agrees?(held_b, fold_b), "b: after the purge, #{B.line(held_b, fold_b)}"},
      {fold_b.by_source == %{"bulk" => 1_400, "acme-erase" => 100},
       "b: the pen holds #{inspect(fold_b.by_source)}, wanted 1400 bulk and 100 acme-erase"},
      {match?({:ok, %{quarantine: 100}}, erased),
       "c: the erase's pen stage answered #{inspect(erased)}, wanted quarantine: 100"},
      {B.agrees?(held_c, fold_c), "c: after the erase, #{B.line(held_c, fold_c)}"},
      {fold_c.by_source == %{"bulk" => 1_400},
       "c: the pen holds #{inspect(fold_c.by_source)}, wanted 1400 bulk only"},
      {held_d.entries == held_c.entries and held_d.bytes == held_c.bytes and held_d.pending == 0,
       "d: after a restart held/1 says #{held_d.entries} entries, #{held_d.bytes} bytes and " <>
         "#{held_d.pending} pending; before it #{held_c.entries} and #{held_c.bytes}"}
    ],
    &elem(&1, 0)
  )

if failures == [] do
  IO.puts("PASS")
else
  for {_, message} <- failures, do: IO.write(:stderr, "quarantine_giveback_bench: #{message}\n")
  System.halt(1)
end
