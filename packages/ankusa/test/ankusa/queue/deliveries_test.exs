defmodule Ankusa.Queue.DeliveriesTest.OverflowSink do
  @moduledoc false
  # The DLQ's overflow sink in these tests: sends `{:overflow, seq, dead_letter}`
  # to `opts[:pid]` and answers what `opts[:answer]` says for the hook (a
  # function of the envelope, or of the envelope and the ctx).
  @behaviour Ankusa.Sink

  @impl true
  def deliver(env, ctx, opts) do
    send(Keyword.fetch!(opts, :pid), {:overflow, env.seq, ctx.dead_letter})

    case Keyword.fetch!(opts, :answer) do
      answer when is_function(answer, 2) -> answer.(env, ctx)
      answer -> answer.(env)
    end
  end
end

defmodule Ankusa.Queue.DeliveriesTest do
  @moduledoc """
  The tenant key layout (ADR 0001): tenant ordinals, the per-tenant counters
  and the active-tenant markers every transition has to keep exact.

  The two property tests drive random sequences of every transition builder
  against a live store and check the invariants after each sequence: the
  counters equal a fold of the index families, and no due row is without its
  marker.
  """

  use ExUnit.Case, async: false
  use ExUnitProperties

  import Ankusa.TestHelpers

  alias Ankusa.{Envelope, Queue}
  alias Ankusa.Queue.{Archive, Deliveries, Tenants}
  alias Ankusa.Queue.Deliveries.Counters
  alias Ankusa.Sink.Log
  alias Ankusa.Store
  alias Ankusa.Store.Keys

  @moduletag capture_log: true

  @sinks [{Log, []}, {Log, []}]
  @unresolved 0xFFFF

  defp start_instance(overrides \\ []) do
    config =
      test_config(
        Keyword.merge(
          [
            roles: [:edge, :storage],
            storage: %{interval_ms: 0},
            source_store:
              {Ankusa.SourceStore.Static,
               sources: %{"load" => [verifier: {Ankusa.Verifier.None, []}, sinks: @sinks]}}
          ],
          overrides
        )
      )

    start_supervised!({Ankusa.Instance, config})
    config.instance
  end

  defp envelope(tenant) do
    %Envelope{
      id: Ankusa.UUIDv7.generate(),
      source_id: "load",
      tenant_id: tenant,
      received_at: System.system_time(:millisecond),
      method: "POST",
      path: "/webhooks/load",
      headers: [],
      body: ~s({"n":1}),
      size: 7
    }
  end

  defp enqueue(inst, tenant, n \\ 1) do
    entries = for _ <- 1..n, do: %{envelope: envelope(tenant), sinks: @sinks}
    {:ok, results} = Queue.enqueue(inst, entries)
    results
  end

  # ── reading the index ────────────────────────────────────────────────────

  defp fold(inst, family, fun) do
    %{lo: lo, hi: hi} = Keys.family(family)

    {:ok, rows} =
      Store.fold(inst, family, {lo, hi}, [], fn k, v, acc -> {:cont, [fun.(k, v) | acc]} end)

    Enum.reverse(rows)
  end

  defp due_rows(inst) do
    fold(inst, :due, fn key, <<size::32, kind::8>> ->
      {ord, at, seq, sink} = Keys.decode_due(key)
      %{key: key, ord: ord, at: at, seq: seq, sink: sink, size: size, kind: kind}
    end)
  end

  defp inflight_rows(inst) do
    fold(inst, :inflight, fn key, <<size::32>> ->
      {ord, seq, sink} = Keys.decode_inflight(key)
      %{ord: ord, seq: seq, sink: sink, size: size}
    end)
  end

  defp dead_hits(inst) do
    {:ok, hits, _last, _done, _scanned} =
      Deliveries.dead_page(inst, {<<?x>>, <<?y>>}, %{}, 1_000, 10_000)

    hits
  end

  defp assert_counters_equal_fold(inst) do
    assert stored_counters(inst) == folded_counters(inst)
  end

  defp assert_no_due_row_without_marker(inst) do
    for %{ord: ord, at: at} <- due_rows(inst) do
      assert {:ok, _} = Store.get(inst, :index, Keys.active(div(at, 1000), ord)),
             "due row of tenant #{ord} at #{at} has no marker"
    end
  end

  # ── transitions ──────────────────────────────────────────────────────────

  defp pick([], _i), do: nil
  defp pick(list, i), do: Enum.at(list, rem(i, length(list)))

  # Like the Pipeline's write: a lane head's release is a placeholder until here.
  defp write!(inst, ops) do
    {:ok, ops} = Deliveries.Lanes.expand(inst, ops, System.system_time(:millisecond))
    :ok = Store.write(inst, Deliveries.coalesce(ops), sync: true)
  end

  defp row!(inst, seq, sink) do
    {:ok, row} = Deliveries.row(inst, seq, sink)
    row
  end

  defp apply_op(inst, {:ingest, t}), do: enqueue(inst, "t#{t}", 2)

  # A row imported from a 0.3 data dir: the sink was never recorded.
  defp apply_op(inst, {:legacy, t}) do
    ord = tenant_ord!(inst, "t#{t}")
    seq = 10_000_000 + System.unique_integer([:positive])
    env = envelope("t#{t}")
    bin = Envelope.to_binary(env)

    row =
      Deliveries.encode_row(%{
        module: nil,
        state: :pending,
        attempts: 0,
        at: 0,
        error: nil,
        size: byte_size(bin),
        source_id: "load"
      })

    write!(inst, [
      {:put, :hooks, Keys.hook(seq), bin}
      | Deliveries.new_ops(
          ord,
          System.system_time(:millisecond),
          seq,
          @unresolved,
          byte_size(bin),
          row
        )
    ])
  end

  defp apply_op(inst, {:claim, i}) do
    if due = pick(due_rows(inst), i), do: :ok = Deliveries.claim(inst, [due])
  end

  defp apply_op(inst, {:retry, i}) do
    if f = pick(inflight_rows(inst), i) do
      row = row!(inst, f.seq, f.sink)
      at = System.system_time(:millisecond) + if(rem(i, 2) == 0, do: -100, else: 3_600_000)
      write!(inst, Deliveries.retry_ops(f.ord, f.seq, f.sink, %{row | attempts: 1}, at, "x"))
    end
  end

  defp apply_op(inst, {:deliver, i}) do
    if f = pick(inflight_rows(inst), i),
      do: write!(inst, Deliveries.delivered_ops(f.ord, f.seq, f.sink, f.size))
  end

  defp apply_op(inst, {:dead, i}) do
    if f = pick(inflight_rows(inst), i) do
      row = row!(inst, f.seq, f.sink)
      now = System.system_time(:millisecond)
      write!(inst, Deliveries.dead_ops(:inflight, f.ord, f.seq, f.sink, row, now, "x", nil))
    end
  end

  defp apply_op(inst, {:dead_due, i}) do
    if d = pick(due_rows(inst), i) do
      row = row!(inst, d.seq, d.sink)
      now = System.system_time(:millisecond)

      write!(
        inst,
        Deliveries.dead_ops({:due, d.key, d.kind}, d.ord, d.seq, d.sink, row, now, "x", nil)
      )
    end
  end

  defp apply_op(inst, {:orphan, i}) do
    if f = pick(inflight_rows(inst), i),
      do: write!(inst, Deliveries.orphan_ops(:inflight, f.ord, f.seq, f.sink, f.size))
  end

  defp apply_op(inst, {:expand, i}) do
    case pick(Enum.filter(inflight_rows(inst), &(&1.sink == @unresolved)), i) do
      nil ->
        :ok

      f ->
        now = System.system_time(:millisecond)

        write!(
          inst,
          Deliveries.expand_ops(
            f.ord,
            f.seq,
            @unresolved,
            f.size,
            "load",
            @sinks,
            MapSet.new(),
            now
          )
        )
    end
  end

  defp apply_op(inst, {:revive, i}) do
    if hit = pick(dead_hits(inst), i) do
      {:ok, ops, _revived} =
        Deliveries.revive_ops(inst, [hit], System.system_time(:millisecond), "replay")

      write!(inst, ops)
    end
  end

  defp apply_op(inst, :recover),
    do: {:ok, _} = Deliveries.recover_inflight(inst, System.system_time(:millisecond))

  defp apply_op(inst, {:purge_pending, t}),
    do: {:ok, _} = Queue.purge_tenant(inst, "t#{t}", [:pending])

  defp apply_op(inst, {:purge_dead, t}), do: {:ok, _} = Queue.purge_tenant(inst, "t#{t}", [:dead])

  defp apply_op(inst, :archive_settle) do
    case Archive.pending(inst, 0, 1_099_511_627_776) do
      {:ok, [{seq, _size} | _], _more} -> :ok = Archive.archived(inst, nil, [seq])
      _ -> :ok
    end
  end

  defp apply_op(inst, :archive_drop) do
    case Archive.pending(inst, 0, 1_099_511_627_776) do
      {:ok, [{seq, _size} | _], _more} -> :ok = Archive.archived(inst, nil, [], [seq])
      _ -> :ok
    end
  end

  # What the Pipeline does after a visit, as of a time long after every row.
  defp apply_op(inst, :sweep) do
    now = System.system_time(:millisecond) + 5_000_000
    {:ok, tenants} = Deliveries.active_tenants(inst, now, 4_096)

    for {ord, buckets} <- tenants,
        do: {:ok, _drained?} = Deliveries.sweep_markers(inst, ord, buckets, now)
  end

  defp ops_gen do
    index = integer(0..99)
    tenant = integer(0..2)

    list_of(
      one_of([
        tuple({constant(:ingest), tenant}),
        tuple({constant(:legacy), tenant}),
        tuple({constant(:claim), index}),
        tuple({constant(:retry), index}),
        tuple({constant(:deliver), index}),
        tuple({constant(:dead), index}),
        tuple({constant(:dead_due), index}),
        tuple({constant(:orphan), index}),
        tuple({constant(:expand), index}),
        tuple({constant(:revive), index}),
        tuple({constant(:purge_pending), tenant}),
        tuple({constant(:purge_dead), tenant}),
        constant(:recover),
        constant(:archive_settle),
        constant(:archive_drop),
        constant(:sweep)
      ]),
      max_length: 30
    )
  end

  # ── the properties ───────────────────────────────────────────────────────

  describe "counters" do
    test "counters equal a fold after any sequence of transitions" do
      inst = start_instance()

      check all(ops <- ops_gen(), max_runs: 40) do
        Enum.each(ops, &apply_op(inst, &1))
        assert_counters_equal_fold(inst)
      end
    end

    test "concurrent writers do not lose counts" do
      inst = start_instance()
      ord = tenant_ord!(inst, "busy")

      bytes_per_row = byte_size(Envelope.to_binary(%{envelope("busy") | seq: nil}))

      direct =
        for _ <- 1..4 do
          Task.async(fn ->
            for _ <- 1..200 do
              :ok = Store.write(inst, Counters.ops([{ord, :pending, 1}, {ord, :bytes, 5}]))
            end
          end)
        end

      ingest = for _ <- 1..4, do: Task.async(fn -> enqueue(inst, "busy", 25) end)
      Task.await_many(direct ++ ingest, 30_000)

      # 800 direct merges of one row and 5 bytes, and 4 x 25 hooks of two sinks.
      assert {:ok, %{pending: 1_000, bytes: bytes}} = Queue.pending_for_tenant(inst, "busy")
      assert bytes == 5 * 800 + 200 * bytes_per_row

      assert {:ok, %{pending: 1_000}} = Counters.read(inst, 0)
    end

    test "pending_for_tenant, dead_for_tenant and purge_tenant touch one tenant" do
      inst = start_instance(roles: [:edge])
      enqueue(inst, "acme", 3)
      enqueue(inst, "globex", 2)

      # Two of acme's rows die; the other four are pending.
      for _ <- 1..2 do
        [row | _] = due_rows(inst) |> Enum.filter(&(&1.ord == tenant_ord!(inst, "acme")))
        :ok = Deliveries.claim(inst, [row])
        [f] = Enum.filter(inflight_rows(inst), &(&1.seq == row.seq and &1.sink == row.sink))
        r = row!(inst, f.seq, f.sink)

        write!(
          inst,
          Deliveries.dead_ops(
            :inflight,
            f.ord,
            f.seq,
            f.sink,
            r,
            System.system_time(:millisecond),
            "x",
            nil
          )
        )
      end

      assert {:ok, %{pending: 4, scheduled: 0, inflight: 0, bytes: acme_bytes}} =
               Queue.pending_for_tenant(inst, "acme")

      assert acme_bytes > 0
      assert {:ok, %{dead: 2}} = Queue.dead_for_tenant(inst, "acme")
      assert {:ok, %{pending: 4}} = Queue.pending_for_tenant(inst, "globex")
      assert {:ok, %{dead: 0}} = Queue.dead_for_tenant(inst, "globex")

      assert {:ok, %{pending: 0, scheduled: 0, inflight: 0, bytes: 0}} =
               Queue.pending_for_tenant(inst, "nobody")

      assert {:ok, %{pending: 4, dead: 2}} = Queue.purge_tenant(inst, "acme", [:pending, :dead])

      assert {:ok, %{pending: 0, dead: 0}} = Queue.purge_tenant(inst, "acme", [:pending, :dead])
      assert {:ok, %{pending: 0, inflight: 0, bytes: 0}} = Queue.pending_for_tenant(inst, "acme")
      assert {:ok, %{dead: 0}} = Queue.dead_for_tenant(inst, "acme")

      # globex is untouched, and so is the node total: globex's rows only.
      assert {:ok, %{pending: 4}} = Queue.pending_for_tenant(inst, "globex")
      assert Enum.all?(due_rows(inst), &(&1.ord == tenant_ord!(inst, "globex")))
      assert {:ok, %{total: 0}} = Queue.dead(inst, limit: 10)
      assert_counters_equal_fold(inst)

      # Every hook nobody owes is reclaimed: only globex's remain.
      assert length(stored_ids(inst)) == 2
    end
  end

  describe "tenant ordinals" do
    test "tenant ordinal is assigned once and never reused" do
      config =
        test_config(roles: [:edge], source_store: {Ankusa.SourceStore.Static, sources: %{}})

      put_config(config)
      inst = config.instance
      start_supervised!({Ankusa.Instance, config})

      enqueue_tenants = fn tenants ->
        {:ok, results} =
          Queue.enqueue(inst, for(t <- tenants, do: %{envelope: envelope(t), sinks: @sinks}))

        results
      end

      enqueue_tenants.(["a", "b", "a", "c"])
      assert {:ok, 1} = Tenants.ord(inst, "a")
      assert {:ok, 2} = Tenants.ord(inst, "b")
      assert {:ok, 3} = Tenants.ord(inst, "c")
      assert :not_found = Tenants.ord(inst, "d")
      assert {:ok, "b"} = Tenants.name(inst, 2)
      assert {:ok, 3} = Tenants.count(inst)

      # A hook with no tenant is the `default` tenant, one ordinal like any other.
      enqueue_tenants.([nil, "default"])
      assert {:ok, 4} = Tenants.ord(inst, "default")
      assert {:ok, 4} = Tenants.count(inst)

      # Every row of a tenant goes; its ordinal does not come back.
      assert {:ok, _} = Queue.purge_tenant(inst, "b", [:pending, :dead])

      stop_supervised!({Ankusa.Instance, inst})
      start_supervised!({Ankusa.Instance, config})

      enqueue_tenants.(["d", "b"])
      assert {:ok, 5} = Tenants.ord(inst, "d")
      assert {:ok, 2} = Tenants.ord(inst, "b")
      assert {:ok, 1} = Tenants.ord(inst, "a")
    end

    test "tenants.max refuses a new tenant with tenant_limit" do
      inst = start_instance(tenants: %{max: 2})

      assert [{:committed, _}, {:committed, _}] =
               Queue.enqueue(
                 inst,
                 for(t <- ["a", "b"], do: %{envelope: envelope(t), sinks: @sinks})
               )
               |> elem(1)

      before = stored_ids(inst)

      # One batch: the known tenant commits, the new one is refused in its place.
      entries = for t <- ["c", "a"], do: %{envelope: envelope(t), sinks: @sinks}
      assert {:ok, [{:error, :tenant_limit}, {:committed, _}]} = Queue.enqueue(inst, entries)
      assert :not_found = Tenants.ord(inst, "c")
      assert length(stored_ids(inst)) == length(before) + 1

      # Through the edge: the refusal is a value the router turns into a 503.
      req = request("load", "x") |> Map.put(:tenant_id, "c")
      assert {:error, :tenant_limit} = Ankusa.Edge.Ingest.ingest(inst, req)
      assert_counters_equal_fold(inst)
    end

    test "an existing tenant is never refused at the cap" do
      inst = start_instance(tenants: %{max: 1})

      assert {:ok, [{:committed, _}]} =
               Queue.enqueue(inst, [%{envelope: envelope("only"), sinks: @sinks}])

      for _ <- 1..3 do
        assert {:ok, [{:committed, _}]} =
                 Queue.enqueue(inst, [%{envelope: envelope("only"), sinks: @sinks}])
      end

      assert {:ok, [{:error, :tenant_limit}]} =
               Queue.enqueue(inst, [%{envelope: envelope("another"), sinks: @sinks}])

      # A call with the caller's own ops (a quarantine release) is refused whole.
      assert {:error, :tenant_limit} =
               Queue.release(inst, [%{envelope: envelope("another"), sinks: @sinks}], [
                 {:put, :default, "m:probe", "x"}
               ])

      assert :not_found = Store.get(inst, :default, "m:probe")
    end
  end

  describe "the active-tenant markers" do
    test "no due row without a marker" do
      inst = start_instance()

      check all(ops <- ops_gen(), max_runs: 40) do
        Enum.each(ops, &apply_op(inst, &1))
        assert_no_due_row_without_marker(inst)
      end
    end

    test "active_tenants returns only tenants with due rows" do
      inst = start_instance()
      now = System.system_time(:millisecond)

      enqueue(inst, "due")
      enqueue(inst, "later")
      enqueue(inst, "claimed")

      due = tenant_ord!(inst, "due")
      later = tenant_ord!(inst, "later")
      claimed = tenant_ord!(inst, "claimed")

      # `later`'s rows are retries an hour out, `claimed`'s are all claimed.
      for row <- Enum.filter(due_rows(inst), &(&1.ord in [later, claimed])) do
        :ok = Deliveries.claim(inst, [row])

        if row.ord == later do
          r = row!(inst, row.seq, row.sink)
          write!(inst, Deliveries.retry_ops(row.ord, row.seq, row.sink, r, now + 3_600_000, "x"))
        end
      end

      # A claimed row leaves its marker until a visit removes it: sweep as the
      # Pipeline does after one.
      tick = now + 5_000

      for ord <- [later, claimed] do
        {:ok, active} = Deliveries.active_tenants(inst, tick, 100)
        {^ord, buckets} = List.keyfind(active, ord, 0)
        assert {:ok, _drained?} = Deliveries.sweep_markers(inst, ord, buckets, tick)
      end

      assert {:ok, [{^due, [_ | _]}]} = Deliveries.active_tenants(inst, tick, 100)

      # The earliest due time is the live tenant's, not the retry's.
      assert {:ok, at} = Deliveries.next_due_at(inst)
      assert at <= now + 1_000

      # Past the retry's time the second tenant is active too; the claimed one never.
      assert {:ok, active} = Deliveries.active_tenants(inst, now + 3_700_000, 100)
      assert active |> Enum.map(&elem(&1, 0)) |> Enum.sort() == Enum.sort([due, later])
    end

    test "cleanup does not lose a marker to a concurrent enqueue" do
      inst = start_instance()
      ord = tenant_ord!(inst, "acme")
      now = System.system_time(:millisecond)

      # 100 ms into its second, so the commit's `old + 5` cannot cross into the
      # next one: `due_ops/6` writes the marker under `div(at, 1000)`, and a
      # marker landing in a second the sweep never judged is a different
      # bucket, not a lost marker.
      old = div(now - 10_000, 1000) * 1000 + 100

      # A tenant whose only marker is from an earlier second and has no row.
      write!(inst, [{:put, :index, Keys.active(div(old, 1000), ord), <<>>}])
      seq = 99

      commit = fn ->
        write!(inst, Deliveries.due_ops(ord, old + 5, seq, 0, 10, 0))
      end

      # The writer's batch lands between the cleanup's read and its delete, and
      # between its delete and its verify: either way the marker is there at the end.
      for step <- [:after_read, :after_delete] do
        write!(inst, [{:delete, :index, Keys.due(ord, old + 5, seq, 0)}])
        write!(inst, [{:put, :index, Keys.active(div(old, 1000), ord), <<>>}])

        assert {:ok, _} =
                 Deliveries.sweep_markers(inst, ord, [div(old, 1000)], now, [{step, commit}])

        assert {:ok, _} = Store.get(inst, :index, Keys.active(div(old, 1000), ord)),
               "marker lost to a commit #{step}"

        assert [%{seq: ^seq}] = due_rows(inst)
      end

      # And with nothing slipping in, a stale marker is removed.
      write!(inst, [{:delete, :index, Keys.due(ord, old + 5, seq, 0)}])
      write!(inst, [{:put, :index, Keys.active(div(old, 1000), ord), <<>>}])
      assert {:ok, true} = Deliveries.sweep_markers(inst, ord, [div(old, 1000)], now)
      assert :not_found = Store.get(inst, :index, Keys.active(div(old, 1000), ord))
    end
  end

  # ── DUR-2.b: retention ───────────────────────────────────────────────────

  # Dead-letter every due row at `at` (its time of death), with its hook, as the
  # dispatch pipeline does.
  defp kill_all(inst, at \\ System.system_time(:millisecond)),
    do: kill_rows(inst, due_rows(inst), at)

  # The due rows of one tenant (`nil` is `"default"`).
  defp due_of(inst, tenant) do
    {:ok, ord} = Tenants.ord(inst, Tenants.normalize(tenant))
    Enum.filter(due_rows(inst), &(&1.ord == ord))
  end

  defp kill_rows(inst, rows, at) do
    for {d, i} <- Enum.with_index(rows) do
      {:ok, bin} = Store.get(inst, :hooks, Keys.hook(d.seq))
      {:ok, env} = Envelope.from_binary(bin)
      row = row!(inst, d.seq, d.sink)

      write!(
        inst,
        Deliveries.dead_ops({:due, d.key, d.kind}, d.ord, d.seq, d.sink, row, at + i, "x", env)
      )
    end
  end

  defp listen(event) do
    handler = {:b35, event, make_ref()}
    pid = self()

    :telemetry.attach(
      handler,
      event,
      fn _event, measurements, meta, _ -> send(pid, {event, measurements, meta}) end,
      nil
    )

    on_exit(fn -> :telemetry.detach(handler) end)
  end

  @day_ms 86_400_000

  describe "dlq reaper" do
    alias Ankusa.Queue.DlqReaper
    alias Ankusa.Storage.Compactor

    test "dlq reaper: a DLQ over max_rows shrinks by archived rows only, with a counter, an audit row and an event" do
      # No tenant is over its share: the node's ceiling is what evicts.
      inst = start_instance(queue: %{dlq: %{max_rows: 4, max_rows_per_tenant: 4}})
      enqueue(inst, "acme", 2)
      enqueue(inst, "globex", 1)
      kill_all(inst)
      assert {:ok, %{dead: 6, dead_bytes: bytes}} = Counters.read(inst, 0)
      assert bytes > 0

      # The compactor archives the hooks: they are now recoverable from a segment.
      assert {:ok, 1} = Compactor.tick(inst)
      listen([:ankusa, :dlq, :evicted])
      start_supervised!({DlqReaper, instance: inst})

      assert {:ok, %{evicted: 2, full: false, tenants_full: 0}} = DlqReaper.reap(inst)
      assert {:ok, %{dead: 4}} = Counters.read(inst, 0)
      assert_counters_equal_fold(inst)
      refute DlqReaper.full?(inst)

      # The oldest rows are acme's.
      assert_receive {[:ankusa, :dlq, :evicted], %{count: 2},
                      %{reason: "max_rows", tenant_id: "acme", ids: ids, seqs: seqs}}

      assert length(ids) == 2 and length(seqs) == 2

      # An evicted hook is archived and findable, whether or not it was reclaimed.
      for id <- Enum.uniq(ids),
          do: assert({:ok, %Envelope{id: ^id}} = Ankusa.Storage.fetch(inst, id))

      # One batched audit row, not one per hook.
      assert {:ok, %{entries: [row]}} = Ankusa.Audit.list(inst, action: "dlq.evict")
      assert row.actor == "system"
      assert %{"count" => 2, "reason" => "max_rows", "seqs" => [_, _]} = row.detail
    end

    test "dlq reaper: rows past retention_days go, newer ones stay, and the byte counter follows" do
      inst = start_instance(queue: %{dlq: %{retention_days: 1}})
      enqueue(inst, "acme", 2)
      kill_all(inst, System.system_time(:millisecond) - 3 * @day_ms)
      enqueue(inst, "acme", 1)
      kill_all(inst)
      assert {:ok, 1} = Compactor.tick(inst)
      start_supervised!({DlqReaper, instance: inst})

      assert {:ok, %{evicted: 4, full: false}} = DlqReaper.reap(inst)
      assert {:ok, %{dead: 2, dead_bytes: kept}} = Counters.read(inst, 0)
      assert kept > 0
      assert_counters_equal_fold(inst)

      assert {:ok, %{entries: [%{detail: %{"reason" => "retention"}}]}} =
               Ankusa.Audit.list(inst, action: "dlq.evict")
    end

    test "dlq reaper never evicts an unarchived hook" do
      # No :storage role: nothing is ever archived, so nothing is recoverable.
      inst =
        start_instance(
          roles: [:edge],
          queue: %{dlq: %{max_rows: 2, max_rows_per_tenant: 2, retention_days: 1}}
        )

      enqueue(inst, "acme", 3)
      kill_all(inst, System.system_time(:millisecond) - 3 * @day_ms)
      hooks = stored_ids(inst)
      start_supervised!({DlqReaper, instance: inst})
      refute DlqReaper.full?(inst)

      # Over the ceiling and past retention, yet nothing goes: the pressure shows.
      assert {:ok, %{evicted: 0, full: true}} = DlqReaper.reap(inst)
      assert DlqReaper.full?(inst)
      assert {:ok, %{dead: 6}} = Counters.read(inst, 0)
      assert stored_ids(inst) == hooks
      assert_counters_equal_fold(inst)

      # ...and the edge refuses new hooks with a Retry-After instead.
      conn = route_through_edge(%{instance: inst}, request("load", ~s({"n":1})))
      assert conn.status == 503
      assert Plug.Conn.get_resp_header(conn, "retry-after") == ["60"]
      assert JSON.decode!(conn.resp_body) == %{"error" => "dlq_full"}

      # An operator's purge is bound by the same rule.
      assert {:ok, %{deleted: 0, unarchived: 6}} = DlqReaper.evict(inst, %{}, 100)
      assert {:ok, %{dead: 6}} = Counters.read(inst, 0)
    end

    test "dlq reaper: a purge deletes archived rows of the filter's tenant and source only" do
      inst = start_instance()
      enqueue(inst, "acme", 2)
      enqueue(inst, "globex", 1)
      kill_all(inst)
      assert {:ok, 1} = Compactor.tick(inst)
      start_supervised!({DlqReaper, instance: inst})

      filter = %{tenants: ["acme"], source_id: "load"}

      assert {:ok, %{deleted: 4, unarchived: 0, bytes: bytes}} =
               DlqReaper.evict(inst, filter, 100, audit: %Ankusa.Audit.Context{actor: "ops"})

      assert bytes > 0
      assert {:ok, %{dead: 0}} = Queue.dead_for_tenant(inst, "acme")
      assert {:ok, %{dead: 2}} = Queue.dead_for_tenant(inst, "globex")
      assert_counters_equal_fold(inst)

      assert {:ok, %{entries: [%{actor: "ops", tenant: "acme"}]}} =
               Ankusa.Audit.list(inst, action: "dlq.purge")
    end

    # ── a tenant's share (ADR 0009 §1) ──────────────────────────────────────

    defp dead_seqs(inst, tenant) do
      {:ok, ord} = Tenants.ord(inst, tenant)
      {:ok, candidates, _last, true} = Deliveries.dead_candidates_of(inst, ord, 10_000)
      Enum.map(candidates, fn {_key, seq, _sink, _ord, _source, _id} -> seq end)
    end

    defp dead_of(inst, tenant) do
      {:ok, %{dead: dead}} = Queue.dead_for_tenant(inst, tenant)
      dead
    end

    # The compactor ticked until every hook is archived.
    defp archive_all(inst, ticks \\ 20) do
      assert {:ok, _segments} = Compactor.tick(inst)
      {:ok, %{archive_pending: pending}} = Counters.read(inst, 0)

      cond do
        pending <= 0 -> :ok
        ticks > 1 -> archive_all(inst, ticks - 1)
        true -> flunk("#{pending} hooks are still unarchived")
      end
    end

    test "dlq reaper: a tenant over its share loses its own oldest archived rows and no other tenant's" do
      inst = start_instance(queue: %{dlq: %{max_rows_per_tenant: 3}})
      enqueue(inst, "acme", 3)
      enqueue(inst, "globex", 1)
      kill_all(inst)
      archive_all(inst)
      oldest = inst |> dead_seqs("acme") |> Enum.take(3)
      listen([:ankusa, :dlq, :evicted])
      start_supervised!({DlqReaper, instance: inst})

      assert {:ok, %{evicted: 3, full: false, tenants_full: 0}} = DlqReaper.reap(inst)
      assert dead_of(inst, "acme") == 3
      assert dead_of(inst, "globex") == 2
      refute DlqReaper.full?(inst, "acme")
      assert_counters_equal_fold(inst)

      assert_receive {[:ankusa, :dlq, :evicted], %{count: 3},
                      %{reason: "max_rows_per_tenant", tenant_id: "acme", seqs: seqs}}

      assert Enum.sort(seqs) == Enum.sort(oldest)
      refute_received {[:ankusa, :dlq, :evicted], _, %{tenant_id: "globex"}}

      assert {:ok, %{entries: [%{tenant: "acme", detail: %{"reason" => "max_rows_per_tenant"}}]}} =
               Ankusa.Audit.list(inst, action: "dlq.evict")
    end

    test "dlq reaper: a tenant over its byte share loses just enough of its oldest rows" do
      inst = start_instance()
      enqueue(inst, "acme", 3)
      enqueue(inst, "globex", 1)
      kill_all(inst)
      archive_all(inst)
      {:ok, ord} = Tenants.ord(inst, "acme")
      {:ok, %{dead: 6, dead_bytes: bytes}} = Counters.read(inst, ord)

      # A share one byte under what acme holds: one row has to go.
      config = Ankusa.config(inst)
      put_config(put_in(config.queue.dlq.max_bytes_per_tenant, bytes - 1))
      listen([:ankusa, :dlq, :evicted])
      start_supervised!({DlqReaper, instance: inst})

      assert {:ok, %{evicted: 1, tenants_full: 0}} = DlqReaper.reap(inst)

      assert_receive {[:ankusa, :dlq, :evicted], %{count: 1},
                      %{reason: "max_bytes_per_tenant", tenant_id: "acme"}}

      assert dead_of(inst, "acme") == 5
      assert dead_of(inst, "globex") == 2
      refute DlqReaper.full?(inst, "acme")
      assert_counters_equal_fold(inst)
    end

    test "dlq reaper: a tenant past the ordinals one pass reads is found by a later one, and the cursor wraps" do
      inst = start_instance(roles: [:edge], queue: %{dlq: %{max_rows_per_tenant: 2}})
      enqueue(inst, "t1", 1)
      enqueue(inst, "t2", 1)
      enqueue(inst, "t3", 2)
      kill_all(inst)
      start_supervised!({DlqReaper, instance: inst})

      {:ok, t1} = Tenants.ord(inst, "t1")
      {:ok, t3} = Tenants.ord(inst, "t3")
      assert {:ok, [^t1, _t2], false} = Deliveries.dead_ords(inst, 0, 2)
      assert {:ok, [^t3], true} = Deliveries.dead_ords(inst, t3 - 1, 2)

      # The first pass reads t1 and t2, neither over its share.
      assert {:ok, %{evicted: 0, tenants_full: 0}} = DlqReaper.reap(inst, tenants: 2)
      refute DlqReaper.full?(inst, "t3")

      # The second reads on from the cursor and finds t3, nothing archived.
      assert {:ok, %{evicted: 0, tenants_full: 1}} = DlqReaper.reap(inst, tenants: 2)
      assert DlqReaper.full?(inst, "t3")

      # The cursor wrapped: the third reads t1 and t2 again and keeps t3, which
      # it found full before.
      assert {:ok, %{tenants_full: 1}} = DlqReaper.reap(inst, tenants: 2)
      assert DlqReaper.full?(inst, "t3")
      assert DlqReaper.tenants_full(inst) == 1
    end

    test "dlq reaper: the set of full tenants has a cap, and a tenant that does not fit is admitted" do
      inst = start_instance(roles: [:edge], queue: %{dlq: %{max_rows_per_tenant: 2}})
      enqueue(inst, "acme", 2)
      enqueue(inst, "globex", 2)
      kill_all(inst)
      start_supervised!({DlqReaper, instance: inst})

      assert {:ok, %{evicted: 0, tenants_full: 1}} = DlqReaper.reap(inst, max_full: 1)
      assert DlqReaper.full?(inst, "acme")
      refute DlqReaper.full?(inst, "globex")
      assert DlqReaper.tenants_full(inst) == 1
    end

    test "dlq reaper: a restart rebuilds the set, and a tenant brought under leaves it" do
      inst = start_instance(queue: %{dlq: %{max_rows_per_tenant: 2}})
      enqueue(inst, "acme", 2)
      kill_all(inst)
      start_supervised!({DlqReaper, instance: inst})

      # Not archived yet: nothing may go, so acme is full.
      assert {:ok, %{evicted: 0, tenants_full: 1}} = DlqReaper.reap(inst)
      assert DlqReaper.full?(inst, "acme")

      # The set lives with the reaper: gone with it, rebuilt by its first pass.
      stop_supervised!({DlqReaper, inst})
      refute DlqReaper.full?(inst, "acme")
      assert DlqReaper.tenants_full(inst) == 0
      start_supervised!({DlqReaper, instance: inst})
      refute DlqReaper.full?(inst, "acme")
      assert {:ok, %{tenants_full: 1}} = DlqReaper.reap(inst)
      assert DlqReaper.full?(inst, "acme")

      # Once archived, its oldest rows go and it leaves the set.
      archive_all(inst)
      assert {:ok, %{evicted: 2, tenants_full: 0}} = DlqReaper.reap(inst)
      refute DlqReaper.full?(inst, "acme")
      assert dead_of(inst, "acme") == 2
      assert_counters_equal_fold(inst)
    end

    test "dlq reaper: tenants take turns, so one a row over is under after a pass however far over another is" do
      inst = start_instance(queue: %{dlq: %{max_rows_per_tenant: 2}})
      # 1 002 rows: 1 000 over the share.
      enqueue(inst, "big", 501)
      # 3 of 4 rows dead: 1 over.
      enqueue(inst, "small", 2)
      kill_rows(inst, inst |> due_of("big"), System.system_time(:millisecond))
      kill_rows(inst, inst |> due_of("small") |> Enum.take(3), System.system_time(:millisecond))
      archive_all(inst)
      start_supervised!({DlqReaper, instance: inst})

      # Three chunks of two for the shares: big 2, small 1, big 2.
      assert {:ok, %{evicted: 5, more: true, tenants_full: 1}} =
               DlqReaper.reap(inst, chunk: 2, max_chunks: 4)

      refute DlqReaper.full?(inst, "small")
      assert DlqReaper.full?(inst, "big")
      assert dead_of(inst, "small") == 2
      assert dead_of(inst, "big") == 998
      assert_counters_equal_fold(inst)
    end

    test "dlq reaper: an aged unarchived backlog larger than the budget does not hide a tenant over its share" do
      inst =
        start_instance(
          roles: [:edge],
          queue: %{dlq: %{retention_days: 1, max_rows_per_tenant: 12}}
        )

      # 12 rows past retention that may not go: more than the 4 chunks of 2.
      enqueue(inst, "aged", 6)
      kill_rows(inst, due_of(inst, "aged"), System.system_time(:millisecond) - 3 * @day_ms)
      # The tenant default, 14 rows: over its share of 12.
      enqueue(inst, nil, 7)
      kill_rows(inst, due_of(inst, nil), System.system_time(:millisecond))
      start_supervised!({DlqReaper, instance: inst})

      assert {:ok, %{evicted: 0, full: false, tenants_full: 1} = result} =
               DlqReaper.reap(inst, chunk: 2, max_chunks: 4)

      # The pass spent its budget on rows that may not go: the next waits 10 s.
      assert DlqReaper.next_delay({:ok, result}) == 10_000
      assert DlqReaper.full?(inst, nil)
      refute DlqReaper.full?(inst, "aged")

      conn = route_through_edge(%{instance: inst}, request("load", ~s({"n":1})))
      assert conn.status == 503
      assert Plug.Conn.get_resp_header(conn, "retry-after") == ["60"]
      assert JSON.decode!(conn.resp_body) == %{"error" => "dlq_tenant_full"}
    end

    test "dlq reaper: retention keeps its quarter of the budget while a tenant stays over its share" do
      inst = start_instance(queue: %{dlq: %{retention_days: 1, max_rows_per_tenant: 2}})
      enqueue(inst, "old", 1)
      kill_rows(inst, due_of(inst, "old"), System.system_time(:millisecond) - 3 * @day_ms)
      enqueue(inst, "big", 10)
      kill_rows(inst, due_of(inst, "big"), System.system_time(:millisecond))
      archive_all(inst)
      listen([:ankusa, :dlq, :evicted])
      start_supervised!({DlqReaper, instance: inst})

      # Three chunks of two for big's share, the last one for retention.
      assert {:ok, %{evicted: 8, more: true, tenants_full: 1}} =
               DlqReaper.reap(inst, chunk: 2, max_chunks: 4)

      assert dead_of(inst, "big") == 14
      assert dead_of(inst, "old") == 0
      assert DlqReaper.full?(inst, "big")

      assert_receive {[:ankusa, :dlq, :evicted], %{count: 2},
                      %{reason: "retention", tenant_id: "old"}}

      assert_counters_equal_fold(inst)
    end

    test "dlq reaper: the next pass is soon only after one that evicted and ran out of budget" do
      assert DlqReaper.next_delay({:ok, %{more: true, evicted: 1}}) == 100
      assert DlqReaper.next_delay({:ok, %{more: true, evicted: 0}}) == 10_000
      assert DlqReaper.next_delay({:ok, %{more: false, evicted: 5}}) == 10_000
      assert DlqReaper.next_delay({:error, :store_unavailable}) == 10_000
    end

    # ── the overflow sink (ADR 0009 §3) ─────────────────────────────────────

    # `n` hooks of `tenant` with one sink each, dead at `at` (the oldest first);
    # their seqs, oldest first.
    defp kill_one_sink(inst, tenant, n, at \\ System.system_time(:millisecond)) do
      entries = for _ <- 1..n, do: %{envelope: envelope(tenant), sinks: [{Log, []}]}
      {:ok, _results} = Queue.enqueue(inst, entries)
      kill_rows(inst, due_of(inst, tenant), at)
      dead_seqs(inst, tenant)
    end

    # The overflow sink: records every attempt in the test process and answers
    # what `answer` says for the hook.
    defp overflow(answer \\ fn _env -> :ok end, extra \\ []),
      do: {Ankusa.Queue.DeliveriesTest.OverflowSink, [pid: self(), answer: answer] ++ extra}

    defp offered_seqs do
      receive do
        {:overflow, seq, _dead_letter} -> [seq | offered_seqs()]
      after
        0 -> []
      end
    end

    defp overflow_node(dlq, overrides \\ []),
      do: start_instance([queue: %{dlq: dlq}] ++ overrides)

    test "dlq reaper: an archived row is published too, and the audit row counts it" do
      inst = overflow_node(%{max_rows_per_tenant: 1, overflow_sink: overflow()})
      [first, second, _third] = kill_one_sink(inst, "acme", 3)
      archive_all(inst)
      start_supervised!({DlqReaper, instance: inst})

      assert {:ok, %{evicted: 2, published: 2, stalled: false}} = DlqReaper.reap(inst)
      assert Enum.sort(offered_seqs()) == Enum.sort([first, second])
      assert dead_of(inst, "acme") == 1

      assert {:ok, %{entries: [%{detail: %{"published" => 2, "count" => 2}}]}} =
               Ankusa.Audit.list(inst, action: "dlq.evict")
    end

    test "dlq reaper: on a node that archives nothing, the rows the sink confirmed leave with their hooks" do
      inst =
        overflow_node(%{max_rows_per_tenant: 1, overflow_sink: overflow()}, roles: [:edge])

      at = System.system_time(:millisecond)
      [first, second, third] = kill_one_sink(inst, "acme", 3, at)
      {:ok, %{attempts: attempts}} = Deliveries.row(inst, first, 0)
      listen([:ankusa, :dlq, :overflow])
      start_supervised!({DlqReaper, instance: inst})

      assert {:ok, %{evicted: 2, published: 2, tenants_full: 0}} = DlqReaper.reap(inst)

      assert_received {:overflow, ^first,
                       %{sink: 0, reason: "x", error_class: nil, attempts: ^attempts} = dead}

      assert dead.dead_lettered_at == at
      assert_received {:overflow, ^second, _}
      refute_received {:overflow, ^third, _}

      assert_received {[:ankusa, :dlq, :overflow], %{count: 2},
                       %{tenant_id: "acme", result: "published"}}

      assert dead_of(inst, "acme") == 1
      assert [third] == dead_seqs(inst, "acme")
      assert length(stored_ids(inst)) == 1
      assert_counters_equal_fold(inst)
    end

    test "dlq reaper: a row a replay revived while its dead letter was published stays" do
      parent = self()

      # The sink confirms every row, and revives the oldest before it answers.
      answer = fn env, ctx ->
        if env.seq == :persistent_term.get({parent, :revive}) do
          [hit] = Enum.filter(dead_hits(ctx.instance), &(elem(&1, 1) == env.seq))
          {:ok, ops, 1} = Deliveries.revive_ops(ctx.instance, [hit], 0, "r1")
          write!(ctx.instance, ops)
        end

        :ok
      end

      inst =
        overflow_node(%{max_rows_per_tenant: 1, overflow_sink: overflow(answer)}, roles: [:edge])

      [first, second, _third] = kill_one_sink(inst, "acme", 3)
      :persistent_term.put({parent, :revive}, first)
      on_exit(fn -> :persistent_term.erase({parent, :revive}) end)
      start_supervised!({DlqReaper, instance: inst})

      assert {:ok, %{evicted: 1, published: 2}} = DlqReaper.reap(inst)
      refute first in dead_seqs(inst, "acme")
      refute second in dead_seqs(inst, "acme")
      assert {:ok, %{state: :pending, replay: "r1"}} = Deliveries.row(inst, first, 0)
      assert dead_of(inst, "acme") == 1
      assert_counters_equal_fold(inst)

      assert {:ok, %{entries: [%{detail: %{"published" => 1, "count" => 1}}]}} =
               Ankusa.Audit.list(inst, action: "dlq.evict")
    end

    test "dlq reaper: an attempt past dispatch.attempt_timeout_ms is a failure" do
      slow = fn _env ->
        Process.sleep(2_000)
        :ok
      end

      inst =
        overflow_node(%{max_rows_per_tenant: 1, overflow_sink: overflow(slow)},
          roles: [:edge],
          dispatch: %{attempt_timeout_ms: 50}
        )

      kill_one_sink(inst, "acme", 2)
      listen([:ankusa, :dlq, :overflow])
      start_supervised!({DlqReaper, instance: inst})

      assert {:ok, %{evicted: 0, published: 0, stalled: true}} = DlqReaper.reap(inst)
      assert_received {[:ankusa, :dlq, :overflow], %{count: 1}, %{result: "failed"}}
      assert dead_of(inst, "acme") == 2
    end

    test "dlq reaper: a round with a confirm goes on; one with none and a failure that may pass ends the pass's publishing" do
      parent = self()
      answers = fn env -> :persistent_term.get({parent, :answers}) |> Map.get(env.seq, :ok) end
      on_exit(fn -> :persistent_term.erase({parent, :answers}) end)

      inst =
        overflow_node(%{max_rows_per_tenant: 1, overflow_sink: overflow(answers)},
          roles: [:edge]
        )

      # Eleven rows, ten over the share: the first round of eight has one
      # permanent failure and seven confirms, so the second round runs, and the
      # chunk takes the eleventh in place of the refused row.
      [head | _] = kill_one_sink(inst, "acme", 11)
      :persistent_term.put({parent, :answers}, %{head => {:error, {:permanent, :too_large}}})
      start_supervised!({DlqReaper, instance: inst})

      assert {:ok, %{published: 10, evicted: 10, stalled: false}} = DlqReaper.reap(inst)
      offered = offered_seqs()
      assert length(offered) == 11 and length(Enum.uniq(offered)) == 11
      assert dead_seqs(inst, "acme") == [head]

      # Eleven more for globex, whose first eight fail transiently, throttled and
      # permanently: one round, no confirm, and the rows behind it are not offered.
      seqs = kill_one_sink(inst, "globex", 11)

      classes = [
        {:error, :down},
        {:error, {:retry_after, 1_000, :busy}},
        {:error, {:permanent, :gone}}
      ]

      failing =
        seqs
        |> Enum.take(8)
        |> Enum.with_index()
        |> Map.new(fn {seq, i} -> {seq, Enum.at(classes, rem(i, 3))} end)

      :persistent_term.put({parent, :answers}, failing)

      assert {:ok, %{published: 0, stalled: true} = result} = DlqReaper.reap(inst)
      assert DlqReaper.next_delay({:ok, result}) == 10_000
      offered = offered_seqs()
      assert Enum.sort(offered) == Enum.sort(Enum.take(seqs, 8))
    end

    test "dlq reaper: a sink that refuses every row for good is offered each once, the archived rows still go, and the pass does not stall" do
      listen([:ankusa, :dlq, :overflow])

      inst =
        overflow_node(%{
          max_rows_per_tenant: 1,
          overflow_sink: overflow(fn _env -> {:error, {:permanent, :unauthorized}} end)
        })

      kill_one_sink(inst, "acme", 21)
      archive_all(inst)
      start_supervised!({DlqReaper, instance: inst})

      assert {:ok, %{evicted: 20, published: 0, stalled: false} = result} = DlqReaper.reap(inst)
      assert length(offered_seqs()) == 20
      assert DlqReaper.next_delay({:ok, result}) == 10_000
      assert_received {[:ankusa, :dlq, :overflow], %{count: 8}, %{result: "failed"}}
      # The refused rows were evicted (archived): nothing is left to remember.
      assert DlqReaper.overflow_refused(inst) == 0
    end

    test "dlq reaper: a pass whose overflow sink confirms nothing logs one warning with its module and the first reason, and a pass with a confirm logs none" do
      parent = self()

      answers = fn env ->
        :persistent_term.get({parent, :answers}) |> Map.get(env.seq, {:error, :down})
      end

      on_exit(fn -> :persistent_term.erase({parent, :answers}) end)

      inst =
        overflow_node(
          %{max_rows_per_tenant: 1, overflow_sink: overflow(answers, secret: "s3cret-opt")},
          roles: [:edge]
        )

      [head | rest] = kill_one_sink(inst, "acme", 12)
      long = {:error, {:status, 503, "x" <> String.duplicate("é", 2_000)}}
      :persistent_term.put({parent, :answers}, %{head => long})
      start_supervised!({DlqReaper, instance: inst})

      log =
        ExUnit.CaptureLog.capture_log([level: :warning], fn ->
          assert {:ok, %{published: 0, stalled: true}} = DlqReaper.reap(inst)
        end)

      assert [line] = log |> String.split("\n") |> Enum.filter(&(&1 =~ "dlq overflow sink"))
      assert line =~ "Ankusa.Queue.DeliveriesTest.OverflowSink"
      assert line =~ "attempts failed: 8"
      assert line =~ ~s({:status, 503, "xé)
      assert String.valid?(line)
      # Cut to 1 024 bytes on a character boundary: a two-byte `é` straddles it.
      assert [_, reason] = Regex.run(~r/first reason: (.*)$/, line)
      assert byte_size(reason) == 1_023
      refute log =~ "s3cret-opt"

      # The head still fails, every other row is confirmed: the first round has
      # seven confirms, so the pass goes on and walks past the head to the last
      # row, and nothing stalls.
      :persistent_term.put(
        {parent, :answers},
        rest |> Map.new(&{&1, :ok}) |> Map.put(head, {:error, :down})
      )

      log =
        ExUnit.CaptureLog.capture_log([level: :warning], fn ->
          assert {:ok, %{published: 11, stalled: false}} = DlqReaper.reap(inst)
        end)

      refute log =~ "dlq overflow sink"
    end

    test "dlq reaper: rows the sink refuses for good are walked past, and none is offered twice" do
      parent = self()
      on_exit(fn -> :persistent_term.erase({parent, :refused}) end)

      answer = fn env ->
        if env.seq in :persistent_term.get({parent, :refused}),
          do: {:error, {:permanent, {:status, 413}}},
          else: :ok
      end

      inst =
        overflow_node(%{retention_days: 1, overflow_sink: overflow(answer)}, roles: [:edge])

      seqs = kill_one_sink(inst, "acme", 14, System.system_time(:millisecond) - 3 * @day_ms)
      refused = Enum.take(seqs, 9)
      :persistent_term.put({parent, :refused}, refused)
      start_supervised!({DlqReaper, instance: inst})

      # One pass: the first round of eight is refused, the second refuses the
      # ninth and takes the five behind it.
      assert {:ok, %{evicted: 5, published: 5, stalled: false}} = DlqReaper.reap(inst)
      offered = offered_seqs()
      assert Enum.sort(offered) == Enum.sort(seqs)
      assert DlqReaper.overflow_refused(inst) == 9
      assert dead_seqs(inst, "acme") == refused

      # The next offers none of them again.
      assert {:ok, %{evicted: 0, published: 0, stalled: false}} = DlqReaper.reap(inst)
      assert offered_seqs() == []
    end

    test "dlq reaper: a refusal that does not fit the table is offered again next pass" do
      inst =
        overflow_node(
          %{
            max_rows_per_tenant: 1,
            overflow_sink: overflow(fn _env -> {:error, {:permanent, :gone}} end)
          },
          roles: [:edge]
        )

      [one, two, three, four] = kill_one_sink(inst, "acme", 4)
      start_supervised!({DlqReaper, instance: inst})

      # Three over the share, all refused; the table takes two of them.
      assert {:ok, %{evicted: 0, stalled: true}} = DlqReaper.reap(inst, max_refused: 2)
      assert Enum.sort(offered_seqs()) == [one, two, three]
      assert DlqReaper.overflow_refused(inst) == 2

      # The third, not remembered, stalled the pass. The next offers it again,
      # with the row behind it; both are remembered, so that pass does not stall.
      assert {:ok, %{evicted: 0, stalled: false}} = DlqReaper.reap(inst)
      assert Enum.sort(offered_seqs()) == [three, four]
      assert DlqReaper.overflow_refused(inst) == 4
    end

    test "dlq reaper: an operator's purge publishes nothing" do
      inst = overflow_node(%{overflow_sink: overflow()})
      kill_one_sink(inst, "acme", 3)
      archive_all(inst)
      start_supervised!({DlqReaper, instance: inst})

      assert {:ok, %{deleted: 3}} = DlqReaper.evict(inst, %{}, 100)
      assert offered_seqs() == []

      assert {:ok, %{entries: [%{detail: detail}]}} =
               Ankusa.Audit.list(inst, action: "dlq.purge")

      refute Map.has_key?(detail, "published")
    end

    test "dlq reaper: a crash report shows the overflow sink's module, never its options" do
      inst = overflow_node(%{overflow_sink: overflow(fn _env -> :ok end, secret: "s3cret")})
      pid = start_supervised!({DlqReaper, instance: inst})

      {:status, _pid, _module, [_pdict, _sysstate, _parent, _dbg, misc]} = :sys.get_status(pid)
      [state] = for {:data, data} <- misc, {~c"State", state} <- data, do: state

      assert state.sink == Ankusa.Queue.DeliveriesTest.OverflowSink
      refute inspect(misc, limit: :infinity) =~ "s3cret"
    end

    test "dlq reaper: an aged backlog larger than the budget is published after a tenant's excess" do
      inst =
        overflow_node(%{retention_days: 1, max_rows_per_tenant: 2, overflow_sink: overflow()},
          roles: [:edge]
        )

      aged =
        for t <- 1..6,
            do: kill_one_sink(inst, "aged#{t}", 2, System.system_time(:millisecond) - 3 * @day_ms)

      noisy = kill_one_sink(inst, "noisy", 5)
      start_supervised!({DlqReaper, instance: inst})

      assert {:ok, %{evicted: 7, published: 7, tenants_full: 0}} =
               DlqReaper.reap(inst, chunk: 2, max_chunks: 4)

      # Within a round the attempts run at once: noisy's three rounds come first.
      offered = offered_seqs()
      assert Enum.sort(Enum.take(offered, 3)) == Enum.sort(Enum.take(noisy, 3))
      assert offered |> Enum.drop(3) |> Enum.all?(&(&1 in List.flatten(aged)))
      assert length(offered) == 7
      refute DlqReaper.full?(inst, "noisy")
    end

    test "dlq reaper: a pass with no publishing time publishes nothing, still evicts the archived rows and says more" do
      inst = overflow_node(%{max_rows_per_tenant: 1, overflow_sink: overflow()})
      kill_one_sink(inst, "acme", 3)
      archive_all(inst)
      kill_one_sink(inst, "acme", 2)
      start_supervised!({DlqReaper, instance: inst})

      assert {:ok, %{evicted: 3, published: 0, more: true}} = DlqReaper.reap(inst, publish_ms: 0)
      assert offered_seqs() == []
      assert dead_of(inst, "acme") == 2
    end

    test "dlq reaper: a tenant whose oldest chunk the sink refuses for good is walked past, and leaves the full set" do
      parent = self()
      on_exit(fn -> :persistent_term.erase({parent, :refused}) end)

      answer = fn env ->
        if MapSet.member?(:persistent_term.get({parent, :refused}), env.seq),
          do: {:error, {:permanent, {:status, 413}}},
          else: :ok
      end

      # No :storage role: a row goes only once the sink confirmed it. 700 rows
      # against a share of 650, the 600 oldest refused for good.
      inst =
        overflow_node(%{max_rows_per_tenant: 650, overflow_sink: overflow(answer)},
          roles: [:edge]
        )

      seqs = kill_one_sink(inst, "acme", 700)
      {refused, accepted} = Enum.split(seqs, 600)
      :persistent_term.put({parent, :refused}, MapSet.new(refused))

      # The tenant's range reads in pages from a start-after key.
      {:ok, ord} = Tenants.ord(inst, "acme")
      assert {:ok, page, last, false} = Deliveries.dead_candidates_of(inst, ord, 500)
      assert {:ok, tail, tail_last, true} = Deliveries.dead_candidates_of(inst, ord, 500, last)
      assert is_binary(tail_last) and tail_last > last
      assert Enum.map(page ++ tail, &elem(&1, 1)) == seqs

      start_supervised!({DlqReaper, instance: inst})

      # A pass of one chunk: the 500 oldest are offered and refused, nothing goes.
      assert {:ok, %{evicted: 0, published: 0, tenants_full: 1, stalled: false}} =
               DlqReaper.reap(inst, max_chunks: 1)

      assert DlqReaper.full?(inst, "acme")
      assert DlqReaper.overflow_refused(inst) == 500
      assert Enum.sort(offered_seqs()) == Enum.sort(Enum.take(refused, 500))

      # The next walks past them: 100 more are refused, the 50 behind them go.
      assert {:ok, %{evicted: 50, published: 50, tenants_full: 0, stalled: false}} =
               DlqReaper.reap(inst)

      refute DlqReaper.full?(inst, "acme")
      assert dead_of(inst, "acme") == 650
      assert DlqReaper.overflow_refused(inst) == 600

      assert Enum.sort(offered_seqs()) ==
               Enum.sort(Enum.drop(refused, 500) ++ Enum.take(accepted, 50))

      assert dead_seqs(inst, "acme") == refused ++ Enum.drop(accepted, 50)
      assert_counters_equal_fold(inst)
    end

    test "dlq reaper: a round refused for good on every row goes on; a transient or throttled failure ends the pass's publishing" do
      parent = self()
      answers = fn env -> :persistent_term.get({parent, :answers}) |> Map.get(env.seq, :ok) end
      on_exit(fn -> :persistent_term.erase({parent, :answers}) end)

      inst =
        overflow_node(%{max_rows_per_tenant: 1, overflow_sink: overflow(answers)},
          roles: [:edge]
        )

      # Twelve rows, eleven over the share, the first round of eight all refused
      # for good: the pass goes on and the four behind them go.
      acme = kill_one_sink(inst, "acme", 12)
      refused = Map.new(Enum.take(acme, 8), &{&1, {:error, {:permanent, :too_large}}})
      :persistent_term.put({parent, :answers}, refused)
      start_supervised!({DlqReaper, instance: inst})

      assert {:ok, %{published: 4, evicted: 4, stalled: false} = result} = DlqReaper.reap(inst)
      assert DlqReaper.next_delay({:ok, result}) == 10_000
      offered = offered_seqs()
      assert Enum.sort(offered) == Enum.sort(acme)
      assert DlqReaper.overflow_refused(inst) == 8
      assert dead_seqs(inst, "acme") == Enum.take(acme, 8)

      # Nine for globex: seven of its first eight refused for good and one down.
      # The round confirmed nothing and the sink may be down: publishing ends.
      globex = kill_one_sink(inst, "globex", 9)
      [down | _] = Enum.drop(globex, 3)

      failing =
        globex
        |> Enum.take(8)
        |> Map.new(&{&1, {:error, {:permanent, :too_large}}})
        |> Map.put(down, {:error, :down})

      :persistent_term.put({parent, :answers}, Map.merge(refused, failing))

      assert {:ok, %{published: 0, evicted: 0, stalled: true} = result} = DlqReaper.reap(inst)
      assert DlqReaper.next_delay({:ok, result}) == 10_000
      assert Enum.sort(offered_seqs()) == Enum.sort(Enum.take(globex, 8))

      # The row that was down is throttled now and the ninth is refused for good:
      # only those two are offered, and the pass stalls again.
      throttled =
        failing
        |> Map.put(down, {:error, {:retry_after, 1_000, :busy}})
        |> Map.put(List.last(globex), {:error, {:permanent, :too_large}})

      :persistent_term.put({parent, :answers}, Map.merge(refused, throttled))

      assert {:ok, %{published: 0, evicted: 0, stalled: true}} = DlqReaper.reap(inst)
      assert Enum.sort(offered_seqs()) == Enum.sort([down, List.last(globex)])
    end

    test "dlq reaper: on a node that archives nothing, rows refused for good at the head do not hold the node full" do
      answer = fn env ->
        if env.tenant_id == "acme", do: {:error, {:permanent, :too_large}}, else: :ok
      end

      # 24 rows against a node ceiling of 20, no tenant over its share; acme's
      # 16 are the oldest and the sink refuses every one of them.
      inst =
        overflow_node(
          %{max_rows: 20, max_rows_per_tenant: 20, overflow_sink: overflow(answer)},
          roles: [:edge]
        )

      now = System.system_time(:millisecond)
      acme = kill_one_sink(inst, "acme", 16, now - 1_000)
      globex = kill_one_sink(inst, "globex", 8, now)
      start_supervised!({DlqReaper, instance: inst})

      assert {:ok, %{evicted: 4, published: 4, full: false, stalled: false}} =
               DlqReaper.reap(inst)

      refute DlqReaper.full?(inst)
      assert dead_seqs(inst, "acme") == acme
      assert dead_seqs(inst, "globex") == Enum.drop(globex, 4)
      assert DlqReaper.overflow_refused(inst) == 16
      assert_counters_equal_fold(inst)
    end
  end

  describe "quarantine retention" do
    alias Ankusa.Edge.Quarantine

    defp hold(inst, age_ms) do
      env = %{envelope("acme") | received_at: System.system_time(:millisecond) - age_ms}
      assert :ok = Quarantine.put(inst, env, :bad_signature)
      env
    end

    test "quarantine retention: entries past retention_days are deleted, with an audit row" do
      inst = start_instance(quarantine: %{retention_days: 1})
      old = hold(inst, 3 * @day_ms)
      older = hold(inst, 5 * @day_ms)
      fresh = hold(inst, 1_000)
      assert {:ok, %{bytes: before_bytes}} = Quarantine.held(inst)
      listen([:ankusa, :quarantine, :pruned])

      assert {:ok, %{deleted: 2, bytes: freed, more: false}} = Quarantine.prune(inst)
      assert freed > 0
      assert_receive {[:ankusa, :quarantine, :pruned], %{count: 2}, _}

      assert {:ok, entries} = Quarantine.recent(inst, 10)
      assert Enum.map(entries, & &1.id) == [fresh.id]
      refute Enum.any?(entries, &(&1.id in [old.id, older.id]))
      assert {:ok, %{bytes: after_bytes, entries: 1}} = Quarantine.held(inst)
      assert after_bytes == before_bytes - freed

      assert {:ok, %{entries: [%{detail: %{"deleted" => 2}}]}} =
               Ankusa.Audit.list(inst, action: "quarantine.retention")
    end

    test "quarantine retention: an entry a live replay job can still reach stays until it ends" do
      inst = start_instance(roles: [:edge, :dispatch], quarantine: %{retention_days: 1})
      for age <- [3, 4, 5], do: hold(inst, age * @day_ms)

      # A slow job over the whole pen: it releases one entry a second.
      assert {:ok, :created, job} =
               Ankusa.Replay.start(inst, %{kind: :quarantine, rate: 1})

      assert {:ok, %{deleted: 0}} = Quarantine.prune(inst)

      assert {:ok, _} = Ankusa.Replay.update(inst, job.id, %{state: :cancelled})
      assert {:ok, %{deleted: deleted}} = Quarantine.prune(inst)
      assert deleted >= 1
    end
  end

  describe "catalogue retention" do
    alias Ankusa.Storage.Compactor

    # A hook whose id says it was received `age_ms` ago, with no sinks (so it is
    # archived and then reclaimed) or with the two test sinks (so it stays owed).
    defp old_hook(inst, age_ms, sinks) do
      id = Ankusa.UUIDv7.generate(System.system_time(:millisecond) - age_ms)
      env = %{envelope("acme") | id: id}
      {:ok, [{:committed, _}]} = Queue.enqueue(inst, [%{envelope: env, sinks: sinks}])
      id
    end

    test "catalogue retention: a segment's row goes once its newest hook is past retention, and fetch stops finding it" do
      inst = start_instance(storage: %{catalogue_retention_days: 1})
      old = old_hook(inst, 3 * @day_ms, [])
      assert {:ok, 1} = Compactor.tick(inst)
      fresh = old_hook(inst, 1_000, [])
      assert {:ok, 1} = Compactor.tick(inst)
      assert {:ok, %Envelope{}} = Ankusa.Storage.fetch(inst, old)
      listen([:ankusa, :archive, :pruned])

      assert {:ok, %{segments: 1, legacy: 0, objects: 0}} = Compactor.prune_catalogue(inst)
      assert_receive {[:ankusa, :archive, :pruned], %{segments: 1}, _}
      assert Ankusa.Storage.fetch(inst, old) == :error
      assert {:ok, %Envelope{}} = Ankusa.Storage.fetch(inst, fresh)
    end

    test "catalogue retention: archive.retention_days also deletes the segment objects" do
      inst =
        start_instance(storage: %{catalogue_retention_days: 30}, archive: %{retention_days: 1})

      old_hook(inst, 3 * @day_ms, [])
      assert {:ok, 1} = Compactor.tick(inst)
      # the segment, its index and the node-day's manifest
      assert {:ok, [_, _, _] = keys} = Ankusa.BlobStore.list(inst, :segments, "archive/v1/")

      assert {:ok, %{segments: 1, objects: 2}} = Compactor.prune_catalogue(inst)
      # the manifest goes with the last segment it summarises
      assert {:ok, []} = Ankusa.BlobStore.list(inst, :segments, "archive/v1/")
      assert length(keys) == 3
    end

    test "catalogue retention: a segment holding a hook that is still owed, or one a live archive replay reads, stays" do
      inst = start_instance(storage: %{catalogue_retention_days: 1})
      owed = old_hook(inst, 3 * @day_ms, @sinks)
      assert {:ok, 1} = Compactor.tick(inst)
      assert {:ok, %{segments: 0}} = Compactor.prune_catalogue(inst)
      assert {:ok, %Envelope{}} = Ankusa.Storage.fetch(inst, owed)

      # Nobody owes it any more: the row is free to go.
      assert {:ok, _} = Queue.purge_tenant(inst, "acme", [:pending])
      assert {:ok, %{segments: 1}} = Compactor.prune_catalogue(inst)
      assert Ankusa.Storage.fetch(inst, owed) == :error
    end

    test "catalogue retention: a live archive replay job keeps the segments it can still read" do
      inst =
        start_instance(
          roles: [:edge, :dispatch, :storage],
          storage: %{catalogue_retention_days: 1}
        )

      for _ <- 1..3, do: old_hook(inst, 3 * @day_ms, [])
      assert {:ok, 1} = Compactor.tick(inst)
      now = System.system_time(:millisecond)

      assert {:ok, :created, job} =
               Ankusa.Replay.start(inst, %{
                 kind: :archive,
                 from: now - 4 * @day_ms,
                 to: now - 2 * @day_ms,
                 rate: 1
               })

      assert {:ok, %{segments: 0}} = Compactor.prune_catalogue(inst)
      assert {:ok, _} = Ankusa.Replay.update(inst, job.id, %{state: :cancelled})
      assert {:ok, %{segments: 1}} = Compactor.prune_catalogue(inst)
    end

    test "catalogue retention: a 0.3 import's location rows go with their hook's age" do
      inst = start_instance(storage: %{catalogue_retention_days: 1})
      old = Ankusa.UUIDv7.generate(System.system_time(:millisecond) - 3 * @day_ms)
      fresh = Ankusa.UUIDv7.generate()
      location = :erlang.term_to_binary({"seg/x", 0, 10, 1})

      :ok =
        Store.write(
          inst,
          [
            {:put, :archive, Keys.legacy_location(old), location},
            {:put, :archive, Keys.legacy_location(fresh), location}
          ],
          sync: true
        )

      assert {:ok, %{legacy: 1}} = Compactor.prune_catalogue(inst)
      assert Archive.legacy_location(inst, old) == :error
      assert {:ok, _} = Archive.legacy_location(inst, fresh)
    end
  end

  # DUR-2.c: the sink-down drill. A sink that never answers for `days` days, with
  # `hooks` hooks a day: every hook is dead-lettered on its day, archived, and
  # carries a claim pack that dates from that day and is leased to it. The
  # retention machinery then runs as it does on its ticks: the compactor, the DLQ
  # reaper, the catalogue prune and the claim sweeper, each in its own process (the
  # Writer is none of them). What the node still holds must be the retention
  # window's worth, whatever the length of the outage.
  #
  # The rate is scaled down: `DRILL_HOOKS` (default 20) hooks a day for
  # `DRILL_DAYS` (default 6) days, with a two-day DLQ and claim retention.
  describe "dlq reaper: the sink-down drill" do
    alias Ankusa.ClaimCheck
    alias Ankusa.ClaimCheck.{Ref, Sweeper}
    alias Ankusa.Queue.DlqReaper
    alias Ankusa.Storage.Compactor

    defp drill_env(name, default), do: String.to_integer(System.get_env(name, default))

    defp sink_down(days, hooks) do
      inst =
        start_instance(
          queue: %{dlq: %{retention_days: 2}},
          storage: %{interval_ms: 0, catalogue_retention_days: 2},
          archive: %{retention_days: 2},
          claim_check: %{retention_days: 2, redeem_grace_ms: 500}
        )

      start_supervised!({DlqReaper, instance: inst}, id: {:reaper, inst})
      now = System.system_time(:millisecond)

      for age <- (days - 1)..0//-1 do
        at = now - age * @day_ms

        entries =
          for _ <- 1..hooks do
            env = %{envelope("acme") | id: Ankusa.UUIDv7.generate(at), received_at: at}
            %{envelope: env, sinks: @sinks}
          end

        {:ok, committed} = Queue.enqueue(inst, entries)
        {:ok, ord} = Ankusa.Queue.Tenants.ord(inst, "acme")

        lease_ops =
          for {:committed, env} <- committed, reduce: [] do
            ops ->
              pack_id = Ref.pack_id(at, :crypto.strong_rand_bytes(8))
              item = %{id: env.id, body: String.duplicate("x", 200)}
              {:ok, claims} = ClaimCheck.check_in(inst, "acme", [item], pack_id: pack_id)
              Deliveries.claim_ops(env.seq, ord, claims[env.id]) ++ ops
          end

        write!(inst, lease_ops)
        kill_all(inst, at)
        {:ok, _segments} = Compactor.tick(inst)
      end

      inst
    end

    defp reap_all(inst) do
      assert {:ok, %{more: more}} = DlqReaper.reap(inst)
      if more, do: reap_all(inst)
    end

    defp sweep_all(inst, opts) do
      report = Sweeper.report(inst, opts)

      if report.leases_pruned + report.packs > 0 or report.backlog > 0 or
           report.partitions_left > 0 or report.tenants_left > 0,
         do: sweep_all(inst, opts),
         else: report
    end

    defp footprint(inst) do
      root = Ankusa.Config.path(Ankusa.config(inst), "segments")
      files = root |> Path.join("**/*") |> Path.wildcard() |> Enum.filter(&File.regular?/1)
      {packs, segments} = Enum.split_with(files, &String.contains?(&1, "/claims/"))
      size = fn paths -> paths |> Enum.map(&File.stat!(&1).size) |> Enum.sum() end
      {:ok, hooks} = Queue.hooks(inst, 0, 1_000_000)
      {:ok, counters} = Counters.read(inst, 0)

      %{
        hooks: length(hooks),
        dead: counters.dead,
        leases: counters.claim_leases,
        packs: length(packs),
        pack_bytes: size.(packs),
        segments: length(segments),
        segment_bytes: size.(segments)
      }
    end

    # The retention tick, in the order the processes run: the reaper evicts the
    # dead rows whose hooks are archived, the catalogue prune drops the segments
    # nobody needs, the sweeper clears the leases whose grace is over and the
    # packs they no longer hold.
    defp retention_tick(inst) do
      reap_all(inst)
      assert {:ok, _pruned} = Compactor.prune_catalogue(inst)
      sweep_all(inst, now: System.system_time(:millisecond) + 1_000)
    end

    @tag timeout: 600_000
    test "dlq reaper: a sink down for longer than retention keeps the node's footprint flat" do
      hooks = drill_env("DRILL_HOOKS", "20")
      days = max(drill_env("DRILL_DAYS", "6"), 4)

      # The outage is as long as the retention window plus one day...
      short = sink_down(3, hooks)
      retention_tick(short)
      window = footprint(short)

      # ...or much longer: the same node holds the same things afterwards.
      long = sink_down(days, hooks)
      assert footprint(long).dead == 2 * hooks * days

      # Before the reaper runs, every dead hook's pack is leased: the ones whose day
      # is past the date cutoff survive the sweeper.
      kept = Sweeper.report(long, now: System.system_time(:millisecond) + 1_000)
      assert kept.packs == 0
      assert kept.kept >= hooks * (days - 3)

      retention_tick(long)
      counted = [:hooks, :dead, :leases, :packs, :segments]
      grown = footprint(long)
      assert Map.take(grown, counted) == Map.take(window, counted)
      assert_counters_equal_fold(long)
      assert_counters_equal_fold(short)
      assert grown.pack_bytes <= window.pack_bytes * 1.1
      assert grown.segment_bytes <= window.segment_bytes * 1.1

      # Two days of rows are left: ages 0 and 1, two sinks each; their packs and
      # leases, and the day-2 packs, whose directory is not past the cutoff yet.
      assert window.hooks == 2 * hooks
      assert window.dead == 4 * hooks
      assert window.leases == 2 * hooks
      assert window.packs == 3 * hooks
    end

    test "the sweeps run in processes of their own, never in the writer" do
      inst = start_instance(claim_check: %{retention_days: 2})
      start_supervised!({DlqReaper, instance: inst})

      writer = Ankusa.whereis(inst, :queue_writer)
      sweeper = Ankusa.whereis(inst, :claim_check_sweeper)
      reaper = Ankusa.whereis(inst, :dlq_reaper)
      assert is_pid(writer) and is_pid(sweeper) and is_pid(reaper)
      assert length(Enum.uniq([writer, sweeper, reaper])) == 3

      # The Writer applies a chunk of expired dedupe keys the DedupeSweeper found; it
      # holds no claim, DLQ or file retention code.
      source = File.read!(Path.expand("../../../lib/ankusa/queue/writer.ex", __DIR__))
      refute source =~ ~r/ClaimCheck|DlqReaper|File\.rm/
    end
  end

  describe "ordering lanes (ADR 0004)" do
    alias Ankusa.Queue.Deliveries.Lanes

    defp lane_entry(tenant, key) do
      lane = Ankusa.Ordering.lane_id(0, "load", key)
      %{envelope: envelope(tenant), sinks: [{Log, []}], lanes: [{lane, key}]}
    end

    defp lane_enqueue(inst, tenant, key, n) do
      {:ok, results} = Queue.enqueue(inst, for(_ <- 1..n, do: lane_entry(tenant, key)))
      for {:committed, env} <- results, do: env
    end

    defp lane_of(key), do: Ankusa.Ordering.lane_id(0, "load", key)

    defp members(inst),
      do: fold(inst, :lane_members, fn key, _v -> Keys.decode_lane_member(key) end)

    defp heads(inst),
      do: fold(inst, :lane_heads, fn key, v -> {Keys.decode_lane_head(key), v} end)

    defp markers(inst),
      do: fold(inst, :lane_markers, fn key, _v -> Keys.decode_lane_marker(key) end)

    # What the Pipeline does for one visit of a tenant.
    defp sweep!(inst, tenant) do
      ord = tenant_ord!(inst, tenant)
      {:ok, ops, _more} = Lanes.sweep(inst, ord, System.system_time(:millisecond) + 1, 100)
      write!(inst, ops)
    end

    test "ingest writes members and a marker, never a due row" do
      inst = start_instance(roles: [:edge])
      [first, second] = lane_enqueue(inst, "acme", "k1", 2)
      ord = tenant_ord!(inst, "acme")
      lane = lane_of("k1")

      assert due_rows(inst) == []
      assert [{^ord, ^lane, seq1, 0}, {^ord, ^lane, seq2, 0}] = members(inst)
      assert seq1 == first.seq and seq2 == second.seq and seq1 < seq2
      assert markers(inst) == [{ord, lane}]
      assert heads(inst) == []

      assert {:ok, %{pending: 2, scheduled: 0}} = Queue.pending_for_tenant(inst, "acme")
      assert {:ok, %{lane_members: 2, lanes: 0, lanes_blocked: 0}} = Counters.read(inst, ord)
      assert {:ok, %{lane_members: 2}} = Counters.read(inst, 0)
      assert_counters_equal_fold(inst)

      # The tenant is visited: a due-row marker exists for it.
      assert {:ok, [{^ord, _buckets}]} =
               Deliveries.active_tenants(inst, System.system_time(:millisecond) + 5_000, 100)
    end

    test "promotion makes the lowest member the head: ?H, a kind 2 due row, the marker gone" do
      inst = start_instance(roles: [:edge])
      [first, second] = lane_enqueue(inst, "acme", "k1", 2)
      ord = tenant_ord!(inst, "acme")
      lane = lane_of("k1")

      sweep!(inst, "acme")

      first_seq = first.seq
      assert [%{seq: ^first_seq, sink: 0, kind: 2, ord: ^ord}] = due_rows(inst)
      assert [{{^ord, ^lane}, <<^first_seq::64, 0::16>>}] = heads(inst)
      assert [{^ord, ^lane, seq, 0}] = members(inst)
      assert seq == second.seq
      assert markers(inst) == []

      assert {:ok, %{pending: 2, lanes: 1, lanes_blocked: 0, lane_members: 1}} =
               Counters.read(inst, ord)

      assert_counters_equal_fold(inst)
      assert_no_due_row_without_marker(inst)

      # A second sweep of a busy lane promotes nothing.
      sweep!(inst, "acme")
      assert [%{seq: ^first_seq}] = due_rows(inst)
    end

    test "kind 2 and 3 claim and retry move pending, scheduled, inflight and lanes_blocked" do
      inst = start_instance(roles: [:edge])
      lane_enqueue(inst, "acme", "k1", 2)
      ord = tenant_ord!(inst, "acme")
      sweep!(inst, "acme")

      [head] = due_rows(inst)
      assert head.kind == 2
      :ok = Deliveries.claim(inst, [head])

      assert {:ok, %{pending: 1, scheduled: 0, inflight: 1, lanes: 1, lanes_blocked: 0}} =
               Counters.read(inst, ord)

      assert_counters_equal_fold(inst)

      # A retry keeps the head: kind 3 due row, `lanes_blocked`, `?H` untouched.
      row = row!(inst, head.seq, head.sink)
      at = System.system_time(:millisecond) + 3_600_000
      write!(inst, Deliveries.retry_ops(ord, head.seq, head.sink, %{row | attempts: 1}, at, "x"))

      assert [%{kind: 3, seq: seq}] = due_rows(inst)
      assert seq == head.seq
      assert [{{^ord, _lane}, <<^seq::64, 0::16>>}] = heads(inst)

      assert {:ok, %{pending: 1, scheduled: 1, inflight: 0, lanes: 1, lanes_blocked: 1}} =
               Counters.read(inst, ord)

      assert_counters_equal_fold(inst)

      # Claimed again: the head is no longer waiting.
      [retry] = due_rows(inst)
      :ok = Deliveries.claim(inst, [retry])

      assert {:ok, %{scheduled: 0, inflight: 1, lanes: 1, lanes_blocked: 0}} =
               Counters.read(inst, ord)

      assert_counters_equal_fold(inst)
    end

    test "a delivered head releases its lane: the next member is promoted in the same batch" do
      inst = start_instance(roles: [:edge])
      [_first, second] = lane_enqueue(inst, "acme", "k1", 2)
      ord = tenant_ord!(inst, "acme")
      sweep!(inst, "acme")
      [head] = due_rows(inst)
      :ok = Deliveries.claim(inst, [head])

      row = row!(inst, head.seq, head.sink)
      ops = Deliveries.delivered_ops(ord, head.seq, head.sink, head.size, row)
      assert Enum.any?(ops, &Lanes.placeholder?/1)
      assert {:ok, expanded} = Lanes.expand(inst, ops, System.system_time(:millisecond))
      refute Enum.any?(expanded, &Lanes.placeholder?/1)
      write!(inst, expanded)

      second_seq = second.seq
      assert [%{seq: ^second_seq, kind: 2}] = due_rows(inst)
      assert members(inst) == []
      assert [{{^ord, _lane}, <<^second_seq::64, 0::16>>}] = heads(inst)

      # The lane stays busy: `lanes` did not move.
      assert {:ok, %{lanes: 1, lane_members: 0}} = Counters.read(inst, ord)
      assert_counters_equal_fold(inst)
    end

    test "the last hook of a lane releases it: ?H goes and lanes returns to 0" do
      inst = start_instance(roles: [:edge])
      lane_enqueue(inst, "acme", "k1", 1)
      ord = tenant_ord!(inst, "acme")
      sweep!(inst, "acme")
      [head] = due_rows(inst)
      :ok = Deliveries.claim(inst, [head])

      row = row!(inst, head.seq, head.sink)
      write!(inst, Deliveries.delivered_ops(ord, head.seq, head.sink, head.size, row))

      assert heads(inst) == []
      assert {:ok, counters} = Counters.read(inst, ord)
      assert %{lanes: 0, lanes_blocked: 0, lane_members: 0} = counters
      assert_counters_equal_fold(inst)
    end

    test "purge_tenant removes every lane family and counter" do
      inst = start_instance(roles: [:edge])
      lane_enqueue(inst, "acme", "k1", 3)
      lane_enqueue(inst, "acme", "k2", 2)
      lane_enqueue(inst, "globex", "k1", 2)
      acme = tenant_ord!(inst, "acme")
      globex = tenant_ord!(inst, "globex")

      sweep!(inst, "acme")
      sweep!(inst, "globex")
      # One head claimed, one still due (kind 2), members behind both.
      [claimed | _] = Enum.filter(due_rows(inst), &(&1.ord == acme))
      :ok = Deliveries.claim(inst, [claimed])
      assert_counters_equal_fold(inst)

      assert {:ok, %{pending: removed}} =
               Queue.purge_tenant(inst, "acme", [:pending, :inflight, :dead])

      # Three due/claimed... every pending row of acme: 2 heads' due rows (one was
      # claimed), 3 members; plus the claimed head under `inflight`.
      assert removed == 4

      for {ord, _lane, _seq, _sink} <- members(inst), do: assert(ord == globex)
      for {{ord, _lane}, _value} <- heads(inst), do: assert(ord == globex)
      for {ord, _lane} <- markers(inst), do: assert(ord == globex)

      assert {:ok, counters} = Counters.read(inst, acme)
      assert %{lanes: 0, lanes_blocked: 0, lane_members: 0, pending: 0, inflight: 0} = counters

      assert {:ok, %{lanes: 1, lane_members: 1}} = Counters.read(inst, globex)
      assert_counters_equal_fold(inst)
    end

    test "purging only :pending keeps the ?H of a claimed head" do
      inst = start_instance(roles: [:edge])
      lane_enqueue(inst, "acme", "k1", 3)
      ord = tenant_ord!(inst, "acme")
      sweep!(inst, "acme")
      [head] = due_rows(inst)
      :ok = Deliveries.claim(inst, [head])

      assert {:ok, _} = Queue.purge_tenant(inst, "acme", [:pending])

      assert members(inst) == []
      assert [{{^ord, _lane}, _value}] = heads(inst)
      assert [%{seq: seq}] = inflight_rows(inst)
      assert seq == head.seq
      assert_counters_equal_fold(inst)
    end
  end

  describe "the layout" do
    test "only Deliveries builds a ?D, ?F, ?X, ?A, ?O, ?H or ?P key" do
      lib = Path.expand("../../../lib", __DIR__)

      allowed = [
        Path.join(lib, "ankusa/queue/deliveries.ex"),
        Path.join(lib, "ankusa/queue/deliveries/lanes.ex"),
        Path.join(lib, "ankusa/store/keys.ex")
      ]

      constructor =
        ~r/Keys\.(due|inflight|dead_by_tenant|active|lane_member|lane_head|lane_marker)\(|<<\?[DFXAOHP]\b/

      offenders =
        for file <- Path.wildcard(Path.join(lib, "**/*.ex")),
            file not in allowed,
            line <- File.read!(file) |> String.split("\n"),
            not String.starts_with?(String.trim(line), "#"),
            Regex.match?(constructor, line),
            do: "#{Path.relative_to(file, lib)}: #{String.trim(line)}"

      assert offenders == []
    end
  end
end
