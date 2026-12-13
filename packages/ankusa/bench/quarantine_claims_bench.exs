# A release claims what it will move, so a purge cannot take a hook a release
# is delivering (PEN-3, ADR 0008 §2–§4):
#
#     MIX_ENV=test mix run bench/quarantine_claims_bench.exs
#
# One node with the edge and dispatch roles, its sources in the writable source
# store (HMAC sources that quarantine what fails, and one with no verifier), and
# a sink that records every delivery. It first times the two barriers the pen
# could use on the queue writer (`:sys.get_state/2` and `:sys.statistics/3`,
# 200 calls each; the pen uses the second, which copies nothing). Then:
#
#   a. 10 of 30 entries claimed: `purge(%{}, 1000)` deletes the other 20; the
#      claimant deletes the 10 itself and settles them; the counts equal a fold
#      of the pen and no claim is left.
#   b. 10 of 20 claimed: `delete/5` over all 20 deletes only the other 10, and
#      after `unclaim/2` the same call deletes the 10; and a claim over 10
#      entries a purge already deleted wins all 10, whose reads are `:not_found`.
#   c. 2 000 hooks quarantined by a wrong secret, the secret fixed, then a
#      `kind: :quarantine` job (500 a second) releases them while another
#      process loops `purge(%{}, 50)` and a third makes 300 `put/3` at 100 a
#      second: every put is `:ok` with p99 under 50 ms; once the job is done and
#      the pen drained, no hook reached the sink twice, and the hooks delivered
#      plus everything the purges deleted is exactly what went in (so none was
#      both delivered and purged, and none was neither); both sides got some;
#      the pen holds 0 bytes, 0 entries, 0 claims.
#   d. a process claims 10, their keys are deleted with `Store.write/3`, the
#      process is killed: within 2 s the counts equal a fold and no claim is
#      left; the same with the 10 keys left in place: still held, counts
#      unchanged, no claim left.
#   e. a process claims 10 and stays alive for 3 s while another loops
#      `purge(%{}, 1000)`: every sample of the claims is 10, and none of the 10
#      is deleted (no timer expires a live claim).
#   f. a release of an `erasef` hook, stopped in its commit by a suspended
#      writer, then the tenant's erase: nothing of `erasef` reaches the sink,
#      the pen holds none of it, the counts equal a fold; and an erase's pen
#      stage deletes another tenant's claimed entries and their claims, after
#      which the claimant's `settle/3` gives nothing back.
#   g. the writer stalled for 6.5 s (inside a system callback: a suspended
#      writer still answers system requests, so suspending it could not make
#      the barrier wait) and a claimant killed: the claims stay while the
#      barrier times out and the pen retries, at least one failure is logged,
#      and afterwards no claim is left and the counts equal a fold; the same
#      with the writer's name unregistered (`noproc`: no claim left within
#      2 s) and with the store unreadable for 300 ms (claims kept, a failure
#      logged, none left once it is back); then 100 hooks through
#      `Edge.Ingest` are all committed: no barrier left the writer stuck.
#   h. a release job of 600 hooks: the Replayer suspended between two steps,
#      the pen killed and restarted, the Replayer resumed and then killed once
#      the job has moved more: when the job is done no claim is left, the
#      counts equal a fold, and every hook is at the sink exactly once or still
#      in the pen.
#
# Prints a table, then `PASS` as its last line; exits 1 otherwise, with the
# reasons on stderr.
#
# Env knobs: BODY_BYTES (256).

Logger.configure(level: :warning)

defmodule Bench.QuarantineClaims do
  @tick_ms 10
  @delivered :qcbench_delivered

  alias Ankusa.Edge.Quarantine

  defmodule Sink do
    @moduledoc false
    # Records `{hook_id, tenant_id}` for every delivery, duplicates included.
    @behaviour Ankusa.Sink

    @impl true
    def deliver(env, _ctx, _opts) do
      :ets.insert(:qcbench_delivered, {env.id, env.tenant_id})
      :ok
    end
  end

  defmodule LogCounter do
    @moduledoc false
    # A `:logger` handler that counts the pen's reconcile failures.
    def log(%{msg: msg}, %{config: %{counter: counter}}) do
      text =
        case msg do
          {:string, chardata} -> IO.chardata_to_string(chardata)
          {:report, report} -> inspect(report)
          {format, args} -> format |> :io_lib.format(args) |> IO.chardata_to_string()
        end

      if String.contains?(text, "quarantine claim reconcile failed"),
        do: :counters.add(counter, 1, 1)

      :ok
    rescue
      _ -> :ok
    end
  end

  def env_int(name, default), do: String.to_integer(System.get_env(name, "#{default}"))

  def start_tables do
    :ets.new(@delivered, [:duplicate_bag, :public, :named_table, write_concurrency: true])
    counter = :counters.new(1, [])

    :ok =
      :logger.add_handler(:qcbench_counter, LogCounter, %{
        config: %{counter: counter},
        level: :all
      })

    counter
  end

  @doc "Silences the console while the bench breaks things on purpose."
  def quiet(fun) do
    :logger.update_handler_config(:default, :level, :none)

    try do
      fun.()
    after
      :logger.update_handler_config(:default, :level, :all)
    end
  end

  def decoder(_source_id, %{"verify" => "none"}),
    do: [verifier: {Ankusa.Verifier.None, []}, sinks: [{Sink, []}]]

  def decoder(_source_id, spec) do
    [
      verifier: {Ankusa.Verifier.Hmac, scheme: :standard_webhooks, secret: spec["secret"]},
      on_verify_failure: :quarantine,
      sinks: [{Sink, []}]
    ]
  end

  def secret, do: "whsec_" <> Base.encode64(:crypto.strong_rand_bytes(24))

  @doc "Standard Webhooks headers for `body`, signed with `secret` at `ts` (seconds)."
  def signed(id, body, secret, ts) do
    key = secret |> String.replace_prefix("whsec_", "") |> Base.decode64!()
    sig = Base.encode64(:crypto.mac(:hmac, :sha256, key, "#{id}.#{ts}.#{body}"))

    [
      {"webhook-id", id},
      {"webhook-timestamp", to_string(ts)},
      {"webhook-signature", "v1,#{sig}"}
    ]
  end

  def envelope(source_id, tenant_id, received_at, body, headers \\ []) do
    %Ankusa.Envelope{
      id: Ankusa.UUIDv7.generate(),
      source_id: source_id,
      tenant_id: tenant_id,
      received_at: received_at,
      method: "POST",
      path: "/webhooks/#{source_id}",
      headers: headers,
      body: body,
      size: byte_size(body)
    }
  end

  @doc "Puts `count` entries of `source_id`, received a millisecond apart from `first_at`."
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
      max_concurrency: 64,
      ordered: false,
      timeout: 60_000
    )
    |> Enum.count(&match?({:ok, :ok}, &1))
  end

  @doc "Puts `count` entries of `source_id` signed with its current `secret`."
  def fill_signed(instance, source_id, tenant_id, secret, count, body) do
    base = System.system_time(:millisecond) - 1_000

    1..count
    |> Task.async_stream(
      fn i ->
        received_at = base + i
        headers = signed("msg-#{source_id}-#{i}", body, secret, div(received_at, 1000))
        env = envelope(source_id, tenant_id, received_at, body, headers)
        {Quarantine.put(instance, env, :no_match), env.id}
      end,
      max_concurrency: 64,
      ordered: false,
      timeout: 60_000
    )
    |> Enum.flat_map(fn
      {:ok, {:ok, id}} -> [id]
      _ -> []
    end)
  end

  @doc "Every entry of the pen, oldest first: `{summary_key, summary}`."
  def entries(instance) do
    %{lo: lo, hi: hi} = Ankusa.Store.Keys.family(:quarantine)

    {:ok, entries} =
      Ankusa.Store.fold(instance, :quarantine, {lo, hi}, [], fn key, value, acc ->
        {:cont, [{key, :erlang.binary_to_term(value)} | acc]}
      end)

    Enum.reverse(entries)
  end

  @doc "The `{summary_key, size}` of every entry of `source_id`, oldest first."
  def hits(instance, source_id) do
    for {key, %{source_id: ^source_id, size: size}} <- entries(instance), do: {key, size}
  end

  def keys(hits), do: Enum.map(hits, &elem(&1, 0))

  def ids(instance, tenant_id) do
    for {_key, %{tenant_id: ^tenant_id, id: id}} <- entries(instance), into: MapSet.new(), do: id
  end

  def held(instance) do
    {:ok, held} = Quarantine.held(instance)
    held
  end

  @doc "Whether the pen's counts equal a fold of its summaries, and a line saying how."
  def agrees(instance) do
    held = held(instance)
    all = entries(instance)
    bytes = Enum.reduce(all, 0, fn {_key, summary}, sum -> sum + summary.size end)

    {held.entries == length(all) and held.bytes == bytes,
     "held #{held.entries} entries / #{held.bytes} B, fold #{length(all)} / #{bytes} B, " <>
       "#{held.claims} claims"}
  end

  def claims(instance), do: held(instance).claims

  @doc "`{id => deliveries}` of the sink."
  def delivered do
    @delivered
    |> :ets.tab2list()
    |> Enum.frequencies_by(&elem(&1, 0))
  end

  def delivered_ids(tenant_id) do
    for {id, ^tenant_id} <- :ets.tab2list(@delivered), into: MapSet.new(), do: id
  end

  def duplicates, do: delivered() |> Enum.count(fn {_id, n} -> n > 1 end)

  @doc "A process that claims `hits` and stays alive until killed: `{pid, won}`."
  def claimant(instance, hits) do
    parent = self()

    pid =
      spawn(fn ->
        send(parent, {:claimed, self(), Quarantine.claim(instance, :verification, hits)})
        Process.sleep(:infinity)
      end)

    receive do
      {:claimed, ^pid, {:ok, won}} -> {pid, won}
      {:claimed, ^pid, other} -> raise "claim answered #{inspect(other)}"
    after
      5_000 -> raise "the claimant never claimed"
    end
  end

  def await(fun, timeout_ms) do
    deadline = System.monotonic_time(:millisecond) + timeout_ms
    do_await(fun, deadline)
  end

  defp do_await(fun, deadline) do
    cond do
      fun.() -> :ok
      System.monotonic_time(:millisecond) > deadline -> :timeout
      true -> Process.sleep(20) && do_await(fun, deadline)
    end
  end

  @doc "`fun.()` every 100 ms for `ms`: the samples."
  def sample(fun, ms) do
    deadline = System.monotonic_time(:millisecond) + ms
    do_sample(fun, deadline, [])
  end

  defp do_sample(fun, deadline, acc) do
    if System.monotonic_time(:millisecond) >= deadline do
      Enum.reverse(acc)
    else
      value = fun.()
      Process.sleep(100)
      do_sample(fun, deadline, [value | acc])
    end
  end

  def job(instance, id) do
    {:ok, job} = Ankusa.Replay.get(instance, id)
    job
  end

  @doc "Purges everything until a pass deletes nothing: the entries deleted."
  def drain(instance, deleted \\ 0) do
    case Quarantine.purge(instance, %{}, 10_000) do
      {:ok, %{deleted: 0, more: false}} -> deleted
      {:ok, %{deleted: n}} -> drain(instance, deleted + n)
    end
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

      :ok = await(fn -> :ets.info(table, :size) >= ticks * per_tick end, 120_000)
      results = :ets.tab2list(table)
      :ets.delete(table)
      results
    end)
  end

  def percentile_ms([], _p), do: 0.0

  def percentile_ms(latencies_us, p) do
    sorted = latencies_us |> Enum.sort() |> List.to_tuple()
    idx = max(0, min(tuple_size(sorted) - 1, ceil(p * tuple_size(sorted)) - 1))
    Float.round(elem(sorted, idx) / 1000, 3)
  end

  def percentile_us(latencies_us, p) do
    sorted = latencies_us |> Enum.sort() |> List.to_tuple()
    elem(sorted, max(0, min(tuple_size(sorted) - 1, ceil(p * tuple_size(sorted)) - 1)))
  end

  @doc "The distinct samples, as numbers (a list of small integers is not text)."
  def distinct(samples), do: samples |> Enum.uniq() |> inspect(charlists: :as_lists)

  def time_us(fun) do
    started = System.monotonic_time(:microsecond)
    fun.()
    System.monotonic_time(:microsecond) - started
  end
end

alias Ankusa.Audit.Context
alias Ankusa.Edge.Quarantine
alias Ankusa.{Replay, SourceStore, Store}
alias Bench.QuarantineClaims, as: B

body = String.duplicate("x", B.env_int("BODY_BYTES", 256))
failures_logged = B.start_tables()
inst = :qcbench

dir =
  Path.join(
    System.tmp_dir!(),
    "ankusa_qcbench_#{System.system_time(:microsecond)}_#{System.unique_integer([:positive])}_" <>
      Base.encode16(:crypto.strong_rand_bytes(4), case: :lower)
  )

File.mkdir_p!(dir)
System.at_exit(fn _ -> File.rm_rf(dir) end)

# Buckets wide enough that no put is ever rate limited.
config =
  Ankusa.Config.new(
    instance: inst,
    data_dir: dir,
    port: 0,
    roles: [:edge, :dispatch],
    source_store: {Ankusa.SourceStore.Persistent, decoder: &B.decoder/2},
    quarantine: %{burst: 1_000_000, rate: 1_000_000}
  )

{:ok, instance_sup} = Ankusa.Instance.start_link(config)
day_ago = System.system_time(:millisecond) - 86_400_000
writer = Ankusa.whereis(inst, :queue_writer)

# ── the barrier ─────────────────────────────────────────────────────────────

get_state_us = for _ <- 1..200, do: B.time_us(fn -> :sys.get_state(writer, 5_000) end)

statistics_us =
  for _ <- 1..200, do: B.time_us(fn -> {:ok, _} = :sys.statistics(writer, :get, 5_000) end)

# ── a: a purge skips claimed entries ────────────────────────────────────────

filled_a = B.fill(inst, "a", "default", day_ago, 30, body)
hits_a = B.hits(inst, "a")
claimed_a = Enum.take(hits_a, 10)
{:ok, won_a} = Quarantine.claim(inst, :verification, claimed_a)
purged_a = Quarantine.purge(inst, %{}, 1000)
left_a = B.hits(inst, "a")
:ok = Store.write(inst, Enum.flat_map(B.keys(claimed_a), &Quarantine.delete_ops/1), sync: true)
:ok = Quarantine.settle(inst, :verification, B.keys(claimed_a))
{agree_a, line_a} = B.agrees(inst)
held_a = B.held(inst)

# ── b: a delete skips claimed entries; a claim finds only present ones ──────

B.fill(inst, "b", "default", day_ago + 100, 20, body)
hits_b = B.hits(inst, "b")
{claimed_b, others_b} = Enum.split(hits_b, 10)
{:ok, won_b} = Quarantine.claim(inst, :verification, claimed_b)
deleted_b1 = Quarantine.delete(inst, :verification, hits_b, nil, Context.system())
:ok = Quarantine.unclaim(inst, B.keys(claimed_b))
deleted_b2 = Quarantine.delete(inst, :verification, hits_b, nil, Context.system())

B.fill(inst, "b2", "default", day_ago + 200, 10, body)
hits_b2 = B.hits(inst, "b2")
purged_b2 = Quarantine.purge(inst, %{source_id: "b2"}, 1000)
{:ok, won_b2} = Quarantine.claim(inst, :verification, hits_b2)
reads_b2 = Enum.map(B.keys(hits_b2), &Quarantine.envelope(inst, {&1, %{}}))
:ok = Quarantine.unclaim(inst, B.keys(hits_b2))
{agree_b, line_b} = B.agrees(inst)
held_b = B.held(inst)

# ── c: a release of 2 000 racing a looping purge, beside live writes ────────

empty_before_c = B.entries(inst) == []
{old_c, new_c} = {B.secret(), B.secret()}
{:ok, _} = SourceStore.put(inst, "acme", "c", %{"secret" => old_c}, :create)

quarantined_c =
  1..2_000
  |> Task.async_stream(
    fn i ->
      ts = System.system_time(:second)
      payload = ~s({"n":#{i}})

      Ankusa.Edge.Ingest.ingest(inst, %{
        source_id: "acme.c",
        method: "POST",
        path: "/webhooks/acme.c",
        headers: B.signed("msg-c-#{i}", payload, new_c, ts),
        body: payload
      })
    end,
    max_concurrency: 64,
    timeout: 60_000
  )
  |> Enum.count(&match?({:ok, {:quarantined, _}}, &1))

ids_c = B.ids(inst, "acme")
{:ok, _} = SourceStore.put(inst, "acme", "c", %{"secret" => new_c}, :update)

{:ok, :created, job_c} = Replay.start(inst, kind: :quarantine, source_id: "acme.c", rate: 500)
stop_c = :atomics.new(1, [])

purger_c =
  Task.async(fn ->
    Stream.repeatedly(fn ->
      {:ok, %{deleted: n}} = Quarantine.purge(inst, %{}, 50)
      Process.sleep(100)
      n
    end)
    |> Enum.reduce_while(0, fn n, sum ->
      if :atomics.get(stop_c, 1) == 1, do: {:halt, sum + n}, else: {:cont, sum + n}
    end)
  end)

puts_c =
  B.paced(100, 300, fn _n ->
    Quarantine.put(
      inst,
      B.envelope("live", "default", System.system_time(:millisecond), body),
      :bad_signature
    )
  end)
  |> Task.await(180_000)

done_c = B.await(fn -> B.job(inst, job_c.id).state == :done end, 120_000)
:atomics.put(stop_c, 1, 1)
purged_loop_c = Task.await(purger_c, 60_000)
purged_drain_c = B.drain(inst)
job_c = B.job(inst, job_c.id)

delivered_settled_c =
  B.await(fn -> MapSet.size(B.delivered_ids("acme")) >= job_c.moved end, 30_000)

Process.sleep(300)
delivered_c = B.delivered_ids("acme")
puts_ok_c = Enum.count(puts_c, &match?({_, :ok}, &1))
put_p99_c = puts_c |> Enum.map(&elem(&1, 0)) |> B.percentile_ms(0.99)
duplicates_c = B.duplicates()
held_c = B.held(inst)

# ── d: a claimant that dies is reconciled ───────────────────────────────────

B.fill(inst, "d", "default", day_ago + 300, 20, body)
{gone_d, kept_d} = inst |> B.hits("d") |> Enum.split(10)
{pid_d1, won_d1} = B.claimant(inst, gone_d)
:ok = Store.write(inst, Enum.flat_map(B.keys(gone_d), &Quarantine.delete_ops/1), sync: true)
Process.exit(pid_d1, :kill)

reconciled_d1 =
  B.await(fn -> B.claims(inst) == 0 and elem(B.agrees(inst), 0) end, 2_000)

held_before_d2 = B.held(inst)
{pid_d2, won_d2} = B.claimant(inst, kept_d)
Process.exit(pid_d2, :kill)
reconciled_d2 = B.await(fn -> B.claims(inst) == 0 end, 2_000)
held_after_d2 = B.held(inst)
still_d = B.hits(inst, "d")
{agree_d, line_d} = B.agrees(inst)
B.drain(inst)

# ── e: a live claim outlasts purges ─────────────────────────────────────────

B.fill(inst, "e", "default", day_ago + 400, 20, body)
claimed_e = inst |> B.hits("e") |> Enum.take(10)
{pid_e, won_e} = B.claimant(inst, claimed_e)
stop_e = :atomics.new(1, [])

purger_e =
  Task.async(fn ->
    Stream.repeatedly(fn -> Quarantine.purge(inst, %{source_id: "e"}, 1000) end)
    |> Enum.find(fn _ -> :atomics.get(stop_e, 1) == 1 end)
  end)

samples_e = B.sample(fn -> B.claims(inst) end, 3_000)
:atomics.put(stop_e, 1, 1)
Task.await(purger_e, 30_000)
left_e = B.hits(inst, "e")
Process.exit(pid_e, :kill)
released_e = B.await(fn -> B.claims(inst) == 0 end, 2_000)
B.drain(inst)

# ── f: an erase after a release's claim ─────────────────────────────────────

secret_f = B.secret()
{:ok, _} = SourceStore.put(inst, "erasef", "f", %{"secret" => secret_f}, :create)
[_id_f] = B.fill_signed(inst, "erasef.f", "erasef", secret_f, 1, "{}")
{:ok, :created, job_f} = Replay.start(inst, kind: :quarantine, source_id: "erasef.f")
:ok = :sys.suspend(writer)

stuck_f =
  B.await(
    fn ->
      B.claims(inst) == 1 and
        match?({:message_queue_len, n} when n >= 1, Process.info(writer, :message_queue_len))
    end,
    5_000
  )

# The erase closes the tenant, then waits for the writer to be past what it is
# committing: it is started beside the stuck release, and the writer resumed
# once the tenant is closed, so the release it then handles is refused.
erase_f = Task.async(fn -> Ankusa.Tenant.delete(inst, "erasef", confirm: "erasef") end)
closed_f = B.await(fn -> Ankusa.Tenant.Gate.closed?(inst, "erasef") end, 5_000)
:ok = :sys.resume(writer)
{:ok, :started} = Task.await(erase_f, 30_000)

erased_f =
  B.await(
    fn -> match?({:ok, %{state: :erased}}, Ankusa.Tenant.status(inst, "erasef")) end,
    30_000
  )

job_f_done = B.await(fn -> B.job(inst, job_f.id).state == :done end, 10_000)
Process.sleep(300)
delivered_f = MapSet.size(B.delivered_ids("erasef"))
pen_f = MapSet.size(B.ids(inst, "erasef"))
claims_f = B.await(fn -> B.claims(inst) == 0 end, 2_000)
{agree_f1, line_f1} = B.agrees(inst)

B.fill(inst, "erasef2.x", "erasef2", day_ago + 500, 10, body)
hits_f2 = B.hits(inst, "erasef2.x")
{:ok, won_f2} = Quarantine.claim(inst, :verification, hits_f2)

erase_f2 =
  Ankusa.Tenant.Erase.run(:quarantine, %{
    instance: inst,
    tenant: "erasef2",
    context: Context.system(),
    counts: %{}
  })

claims_after_erase_f2 = B.claims(inst)
held_before_settle_f2 = B.held(inst)
:ok = Quarantine.settle(inst, :verification, B.keys(hits_f2))
held_after_settle_f2 = B.held(inst)
{agree_f2, line_f2} = B.agrees(inst)

# ── g: a reconcile that cannot finish is retried, and never leaves a claim ──

parent = self()
B.fill(inst, "g", "default", day_ago + 600, 10, body)
hits_g = B.hits(inst, "g")
{pid_g, won_g} = B.claimant(inst, hits_g)

:ok =
  Store.write(inst, Enum.flat_map(B.keys(Enum.take(hits_g, 5)), &Quarantine.delete_ops/1),
    sync: true
  )

failures_before_g = :counters.get(failures_logged, 1)

{samples_g, reconciled_g, failures_g} =
  B.quiet(fn ->
    spawn(fn ->
      :sys.replace_state(
        writer,
        fn state ->
          send(parent, :stalled)
          Process.sleep(6_500)
          state
        end,
        30_000
      )
    end)

    receive do
      :stalled -> :ok
    after
      5_000 -> raise "the writer never stalled"
    end

    Process.exit(pid_g, :kill)
    samples = B.sample(fn -> B.claims(inst) end, 6_200)
    reconciled = B.await(fn -> B.claims(inst) == 0 end, 10_000)
    {samples, reconciled, :counters.get(failures_logged, 1) - failures_before_g}
  end)

{agree_g, line_g} = B.agrees(inst)
B.drain(inst)

writer_name = {inst, :queue_writer}
B.fill(inst, "g2", "default", day_ago + 700, 10, body)
{pid_g2, won_g2} = B.claimant(inst, B.hits(inst, "g2"))

reconciled_g2 =
  B.quiet(fn ->
    :sys.replace_state(writer, fn state ->
      :ok = Registry.unregister(Ankusa.Registry, writer_name)
      state
    end)

    Process.exit(pid_g2, :kill)
    reconciled = B.await(fn -> B.claims(inst) == 0 end, 2_000)

    :sys.replace_state(writer, fn state ->
      {:ok, _owner} = Registry.register(Ankusa.Registry, writer_name, nil)
      state
    end)

    reconciled
  end)

still_g2 = length(B.hits(inst, "g2"))
{agree_g2, line_g2} = B.agrees(inst)
B.drain(inst)

store_table = :"ankusa_store_#{inst}"
store_owner = :ets.info(store_table, :owner)
B.fill(inst, "g3", "default", day_ago + 800, 10, body)
hits_g3 = B.hits(inst, "g3")
{pid_g3, won_g3} = B.claimant(inst, hits_g3)

:ok =
  Store.write(inst, Enum.flat_map(B.keys(Enum.take(hits_g3, 5)), &Quarantine.delete_ops/1),
    sync: true
  )

failures_before_g3 = :counters.get(failures_logged, 1)

{claims_unreadable_g3, reconciled_g3, failures_g3} =
  B.quiet(fn ->
    :sys.replace_state(store_owner, fn state ->
      [row] = :ets.take(store_table, :handles)
      send(parent, {:handles, row})
      state
    end)

    row =
      receive do
        {:handles, row} -> row
      end

    Process.exit(pid_g3, :kill)
    Process.sleep(300)
    claims_mid = B.claims(inst)

    :sys.replace_state(store_owner, fn state ->
      true = :ets.insert(store_table, row)
      state
    end)

    reconciled = B.await(fn -> B.claims(inst) == 0 end, 5_000)
    {claims_mid, reconciled, :counters.get(failures_logged, 1) - failures_before_g3}
  end)

{agree_g3, line_g3} = B.agrees(inst)
B.drain(inst)

{:ok, _} = SourceStore.put(inst, "open", "none", %{"verify" => "none"}, :create)

acked_g =
  Enum.count(1..100, fn i ->
    match?(
      {:ok, _},
      Ankusa.Edge.Ingest.ingest(inst, %{
        source_id: "open.none",
        method: "POST",
        path: "/webhooks/open.none",
        headers: [],
        body: ~s({"n":#{i}})
      })
    )
  end)

# ── h: the pen restarted mid-release, then the Replayer killed ──────────────

secret_h = B.secret()
{:ok, _} = SourceStore.put(inst, "hh", "src", %{"secret" => secret_h}, :create)
ids_h = inst |> B.fill_signed("hh.src", "hh", secret_h, 600, "{}") |> MapSet.new()
{:ok, :created, job_h} = Replay.start(inst, kind: :quarantine, source_id: "hh.src", rate: 500)
moving_h = B.await(fn -> B.job(inst, job_h.id).moved > 0 end, 10_000)
replayer = Ankusa.whereis(inst, :replayer)
:ok = :sys.suspend(replayer)
pen = Ankusa.whereis(inst, :quarantine)

{pen_restarted_h, replayer_restarted_h, done_h} =
  B.quiet(fn ->
    Process.exit(pen, :kill)

    pen_restarted =
      B.await(
        fn ->
          Ankusa.whereis(inst, :quarantine) not in [nil, pen] and
            match?({:ok, _}, Quarantine.held(inst))
        end,
        10_000
      )

    :ok = :sys.resume(replayer)
    moved_before = B.job(inst, job_h.id).moved
    B.await(fn -> B.job(inst, job_h.id).moved > moved_before end, 10_000)
    Process.exit(replayer, :kill)

    replayer_restarted =
      B.await(fn -> Ankusa.whereis(inst, :replayer) not in [nil, replayer] end, 10_000)

    done = B.await(fn -> B.job(inst, job_h.id).state == :done end, 60_000)
    {pen_restarted, replayer_restarted, done}
  end)

claims_h = B.await(fn -> B.claims(inst) == 0 end, 10_000)

settled_h =
  B.await(
    fn ->
      MapSet.size(B.delivered_ids("hh")) + MapSet.size(B.ids(inst, "hh")) >= MapSet.size(ids_h)
    end,
    30_000
  )

Process.sleep(300)
delivered_h = B.delivered_ids("hh")
pen_h = B.ids(inst, "hh")
job_h = B.job(inst, job_h.id)
{agree_h, line_h} = B.agrees(inst)
duplicates_final = B.duplicates()

Supervisor.stop(instance_sup)

IO.puts("""

quarantine claims bench (#{byte_size(body)} B bodies)
-----------------------------------------------------------
barrier µs p50/p99   :sys.get_state #{B.percentile_us(get_state_us, 0.5)}/#{B.percentile_us(get_state_us, 0.99)}, :sys.statistics #{B.percentile_us(statistics_us, 0.5)}/#{B.percentile_us(statistics_us, 0.99)} (the pen uses :sys.statistics)
a. purge vs claim    #{length(won_a)} claimed of #{filled_a}; #{inspect(purged_a)}; #{length(left_a)} left; #{line_a}
b. delete vs claim   #{length(won_b)} claimed; deleted #{length(elem(deleted_b1, 1))} then #{length(elem(deleted_b2, 1))}; gone then claimed #{length(won_b2)}, reads #{inspect(Enum.uniq(reads_b2))}; #{line_b}
c. release vs purge  #{quarantined_c} quarantined; job #{job_c.state}, moved #{job_c.moved}, skipped #{job_c.skipped}; delivered #{MapSet.size(delivered_c)}; purged #{purged_loop_c} + #{purged_drain_c} drained; puts #{puts_ok_c}/#{length(puts_c)} ok, p99 #{put_p99_c} ms; #{held_c.entries} entries, #{held_c.bytes} B, #{held_c.claims} claims
d. dead claimant     reconciled #{reconciled_d1} (deleted) and #{reconciled_d2} (held, #{length(still_d)} still there); #{line_d}
e. live claim        claims sampled #{B.distinct(samples_e)} over 3 s; #{length(left_e)} left
f. erase             release stuck #{stuck_f}, gate closed #{closed_f}, erased #{erased_f}, job done #{job_f_done}; delivered #{delivered_f}, in pen #{pen_f}; #{line_f1}
                     claimed #{length(won_f2)}, #{inspect(erase_f2)}, claims after #{claims_after_erase_f2}; #{line_f2}
g. writer stalled    claims sampled #{B.distinct(samples_g)}, #{failures_g} failure(s) logged, reconciled #{reconciled_g}; #{line_g}
   writer gone       reconciled #{reconciled_g2}, #{still_g2} still held; #{line_g2}
   store unreadable  claims #{claims_unreadable_g3} while it was, #{failures_g3} failure(s) logged, reconciled #{reconciled_g3}; #{line_g3}
   acks after        #{acked_g} of 100
h. pen restart       pen back #{pen_restarted_h}, replayer back #{replayer_restarted_h}, job #{done_h} (moved #{job_h.moved}, skipped #{job_h.skipped}); delivered #{MapSet.size(delivered_h)}, in pen #{MapSet.size(pen_h)} of #{MapSet.size(ids_h)}; #{line_h}
duplicate deliveries #{duplicates_final}
""")

failures =
  Enum.reject(
    [
      {filled_a == 30 and length(won_a) == 10,
       "a: #{filled_a} filled and #{length(won_a)} claimed, wanted 30 and 10"},
      {match?({:ok, %{deleted: 20}}, purged_a),
       "a: the purge answered #{inspect(purged_a)}, wanted deleted: 20"},
      {left_a == claimed_a, "a: the purge left #{length(left_a)} entries, not the 10 claimed"},
      {agree_a and held_a.claims == 0, "a: after the settle #{line_a}"},
      {length(won_b) == 10 and elem(deleted_b1, 1) == others_b,
       "b: the delete beside 10 claims answered #{inspect(deleted_b1)}"},
      {elem(deleted_b2, 1) == claimed_b,
       "b: after unclaim the delete answered #{inspect(deleted_b2)}"},
      {match?({:ok, %{deleted: 10}}, purged_b2) and length(won_b2) == 10 and
         Enum.all?(reads_b2, &(&1 == :not_found)),
       "b: a claim over 10 purged entries won #{length(won_b2)}, reads #{inspect(Enum.uniq(reads_b2))}"},
      {agree_b and held_b.claims == 0, "b: #{line_b}"},
      {empty_before_c and quarantined_c == 2_000 and MapSet.size(ids_c) == 2_000,
       "c: #{quarantined_c} of 2000 hooks quarantined (#{MapSet.size(ids_c)} held)"},
      {done_c == :ok and delivered_settled_c == :ok,
       "c: the job is #{job_c.state}, or its hooks never all arrived"},
      {duplicates_c == 0, "c: #{duplicates_c} hook(s) reached the sink more than once"},
      {MapSet.subset?(delivered_c, ids_c) and MapSet.size(delivered_c) == job_c.moved,
       "c: delivered #{MapSet.size(delivered_c)}, the job moved #{job_c.moved}"},
      {MapSet.size(delivered_c) + purged_loop_c + purged_drain_c == 2_000 + puts_ok_c,
       "c: delivered #{MapSet.size(delivered_c)} + purged #{purged_loop_c + purged_drain_c} " <>
         "is not the 2000 hooks plus #{puts_ok_c} live puts: a hook was both, or neither"},
      {job_c.moved >= 1 and MapSet.size(delivered_c) < 2_000,
       "c: the race had one winner only (moved #{job_c.moved})"},
      {puts_ok_c == 300 and length(puts_c) == 300,
       "c: #{puts_ok_c} of #{length(puts_c)} puts were :ok"},
      {put_p99_c < 50.0, "c: put p99 #{put_p99_c} ms beside the release is not under 50 ms"},
      {held_c.entries == 0 and held_c.bytes == 0 and held_c.claims == 0,
       "c: after the drain the pen holds #{inspect(held_c)}"},
      {length(won_d1) == 10 and reconciled_d1 == :ok,
       "d: a dead claimant's deleted keys were not settled: #{line_d}"},
      {length(won_d2) == 10 and reconciled_d2 == :ok and still_d == kept_d and
         held_after_d2.entries == held_before_d2.entries and
         held_after_d2.bytes == held_before_d2.bytes,
       "d: a dead claimant's held keys: #{length(still_d)} still held, " <>
         "#{inspect(held_before_d2)} before, #{inspect(held_after_d2)} after"},
      {agree_d, "d: #{line_d}"},
      {length(won_e) == 10 and samples_e != [] and Enum.all?(samples_e, &(&1 == 10)),
       "e: the live claim was sampled at #{B.distinct(samples_e)}"},
      {left_e == claimed_e and released_e == :ok,
       "e: #{length(left_e)} left after the purges, not the 10 claimed"},
      {stuck_f == :ok and closed_f == :ok and erased_f == :ok and job_f_done == :ok,
       "f: stuck #{stuck_f}, closed #{closed_f}, erased #{erased_f}, job #{job_f_done}"},
      {delivered_f == 0 and pen_f == 0 and claims_f == :ok and agree_f1,
       "f: #{delivered_f} delivered, #{pen_f} in the pen; #{line_f1}"},
      {length(won_f2) == 10 and match?({:ok, %{quarantine: 10}}, erase_f2) and
         claims_after_erase_f2 == 0,
       "f: an erase of claimed entries answered #{inspect(erase_f2)}, #{claims_after_erase_f2} claims left"},
      {held_after_settle_f2 == held_before_settle_f2 and agree_f2,
       "f: the claimant's settle after the erase moved the counts: #{line_f2}"},
      {length(won_g) == 10 and samples_g != [] and Enum.all?(samples_g, &(&1 == 10)),
       "g: while the writer stalled the claims were #{B.distinct(samples_g)}"},
      {failures_g >= 1, "g: no reconcile failure was logged while the writer stalled"},
      {reconciled_g == :ok and agree_g, "g: after the stall #{line_g}"},
      {length(won_g2) == 10 and reconciled_g2 == :ok and still_g2 == 10 and agree_g2,
       "g: with no writer: reconciled #{reconciled_g2}, #{still_g2} held; #{line_g2}"},
      {length(won_g3) == 10 and claims_unreadable_g3 == 10 and failures_g3 >= 1 and
         reconciled_g3 == :ok and agree_g3,
       "g: with the store unreadable: #{claims_unreadable_g3} claims, #{failures_g3} failures, " <>
         "reconciled #{reconciled_g3}; #{line_g3}"},
      {acked_g == 100, "g: #{acked_g} of 100 hooks were committed after the faults"},
      {MapSet.size(ids_h) == 600 and moving_h == :ok and pen_restarted_h == :ok and
         replayer_restarted_h == :ok and done_h == :ok,
       "h: #{MapSet.size(ids_h)} held, moving #{moving_h}, pen #{pen_restarted_h}, " <>
         "replayer #{replayer_restarted_h}, done #{done_h}"},
      {claims_h == :ok and agree_h, "h: #{line_h}"},
      {settled_h == :ok and MapSet.disjoint?(delivered_h, pen_h) and
         MapSet.equal?(MapSet.union(delivered_h, pen_h), ids_h),
       "h: delivered #{MapSet.size(delivered_h)} and #{MapSet.size(pen_h)} in the pen " <>
         "are not the 600 held, each once"},
      {duplicates_final == 0, "#{duplicates_final} hook(s) reached the sink more than once"}
    ],
    &elem(&1, 0)
  )

if failures == [] do
  IO.puts("PASS")
else
  for {_, message} <- failures, do: IO.write(:stderr, "quarantine_claims_bench: #{message}\n")
  System.halt(1)
end
