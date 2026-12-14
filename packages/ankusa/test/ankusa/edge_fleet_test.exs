defmodule Ankusa.Edge.FleetTest do
  @moduledoc """
  Fleet-scoped admission (`Ankusa.Edge.Fleet`) against a stub fleet store: real
  edge instances, real POSTs through the router, and the store a test can slow,
  kill and inspect. The Redis implementation of the same behaviours is proven in
  `ankusa_redis`; this file owns what the core promises regardless of the store —
  one call per hook, the dedupe claim being two-phase, a failing or slow store
  never refusing a hook, and the breaker.
  """

  use ExUnit.Case, async: false

  import Ankusa.TestHelpers

  alias Ankusa.Edge.{Fleet, Quota, Router}

  defmodule StubStore do
    @moduledoc false
    # State lives in a public ETS table the test owns (`table:` in the store's
    # options), so two instances in one VM share one "fleet". `:mode` is `:ok`,
    # `:down` (every call errors at once) or `{:slow, ms}` (a call sleeps its whole
    # budget, then errors, as a Redis that answers late does). A quota count is
    # the row `{{:quota, tenant, window}, hooks, bytes, counted_since, warned,
    # exceeded}`: a threshold is `nil`, `:lease` (a node took it) or `:announced`.
    # Leases never run out here; `ankusa_redis` proves that half. A
    # `:fail_usage` row makes `quota_usage` alone fail.

    @behaviour Ankusa.RateLimiter.Store
    @behaviour Ankusa.Dedupe.Store

    def child_spec(opts),
      do: %{id: __MODULE__, start: {__MODULE__, :start_link, [opts]}}

    @impl Ankusa.RateLimiter.Store
    def start_link(_opts), do: :ignore

    defp table(instance) do
      {_mod, opts} = Ankusa.config(instance).fleet.store
      Keyword.fetch!(opts, :table)
    end

    @impl Ankusa.RateLimiter.Store
    def hit(instance, charges, quota, claim, timeout_ms) do
      t = table(instance)
      :ets.update_counter(t, :hits, 1, {:hits, 0})
      :ets.insert(t, {:last_charges, charges})
      :ets.insert(t, {:last_quota, quota})

      case :ets.lookup(t, :mode) do
        [{:mode, :down}] ->
          {:error, :econnrefused}

        [{:mode, {:slow, ms}}] ->
          Process.sleep(min(ms, timeout_ms))
          {:error, :timeout}

        _ ->
          with :ok <- quota_check(t, quota),
               :ok <- claim(t, claim) do
            count(t, quota)
          end
      end
    end

    defp quota_key(%{tenant: tenant, window: window}), do: {:quota, tenant, window}

    defp quota_row(t, key) do
      case :ets.lookup(t, key) do
        [row] -> row
        [] -> {key, 0, 0, nil, nil, nil}
      end
    end

    defp quota_check(_t, nil), do: :ok

    defp quota_check(t, quota) do
      key = quota_key(quota)
      {^key, hooks, bytes, since, warned, exceeded} = quota_row(t, key)

      if over?(quota.hooks, hooks + 1) or over?(quota.bytes, bytes + quota.size) do
        if exceeded == nil do
          :ets.insert(t, {key, hooks, bytes, since, warned, :lease})
          {:quota_exceeded, true}
        else
          {:quota_exceeded, false}
        end
      else
        :ok
      end
    end

    defp over?(nil, _used), do: false
    defp over?(cap, used), do: used > cap

    defp count(_t, nil), do: :ok

    defp count(t, quota) do
      key = quota_key(quota)
      {^key, hooks, bytes, since, warned, exceeded} = quota_row(t, key)
      hooks = hooks + 1
      bytes = bytes + quota.size
      since = since || System.system_time(:millisecond)

      warn? =
        warned == nil and
          Enum.any?([{quota.hooks, hooks}, {quota.bytes, bytes}], fn
            {nil, _used} -> false
            {cap, used} -> used * 100 >= cap * quota.warn_percent
          end)

      :ets.insert(t, {key, hooks, bytes, since, if(warn?, do: :lease, else: warned), exceeded})
      if warn?, do: {:ok, :warning}, else: :ok
    end

    defp down?(t), do: :ets.lookup(t, :mode) == [{:mode, :down}]

    defp claim(_t, nil), do: :ok

    defp claim(t, claim) do
      key = {claim.tenant, claim.source_id, claim.key}

      if :ets.insert_new(t, {key, {:pending, claim.node, claim.hook_id}}) do
        :ok
      else
        case :ets.lookup(t, key) do
          [{_key, {:committed, id}}] -> {:duplicate, id}
          _pending -> {:pending, 1_000}
        end
      end
    end

    @impl Ankusa.RateLimiter.Store
    def reset(_instance, _tenant, _timeout_ms), do: :ok

    @impl Ankusa.RateLimiter.Store
    def quota_refund(instance, quota, _timeout_ms) do
      t = table(instance)
      key = quota_key(quota)
      :ets.update_counter(t, :refunds, 1, {:refunds, 0})

      cond do
        down?(t) ->
          {:error, :econnrefused}

        :ets.member(t, key) ->
          {^key, hooks, bytes, since, warned, exceeded} = quota_row(t, key)
          row = {key, max(hooks - 1, 0), max(bytes - quota.size, 0), since, warned, exceeded}
          :ets.insert(t, row)
          :ok

        true ->
          :ok
      end
    end

    @impl Ankusa.RateLimiter.Store
    def quota_usage(instance, tenant, window, _timeout_ms) do
      t = table(instance)

      if down?(t) or :ets.member(t, :fail_usage) do
        {:error, :econnrefused}
      else
        key = {:quota, tenant, window}
        {^key, hooks, bytes, since, _warned, _exceeded} = quota_row(t, key)
        {:ok, %{hooks: hooks, bytes: bytes, counted_since: since}}
      end
    end

    @impl Ankusa.RateLimiter.Store
    def quota_reset(instance, tenant, window, _timeout_ms) do
      t = table(instance)

      if down?(t) do
        {:error, :econnrefused}
      else
        :ets.delete(t, {:quota, tenant, window})
        :ok
      end
    end

    @impl Ankusa.RateLimiter.Store
    def quota_announced(instance, tenant, window, threshold, _timeout_ms) do
      t = table(instance)
      key = {:quota, tenant, window}
      :ets.update_counter(t, {:announced, threshold}, 1, {{:announced, threshold}, 0})

      case :ets.lookup(t, key) do
        [{^key, hooks, bytes, since, _warned, exceeded}] when threshold == :warning ->
          :ets.insert(t, {key, hooks, bytes, since, :announced, exceeded})

        [{^key, hooks, bytes, since, warned, _exceeded}] ->
          :ets.insert(t, {key, hooks, bytes, since, warned, :announced})

        [] ->
          :ok
      end

      :ok
    end

    @impl Ankusa.Dedupe.Store
    def settle(instance, ops, _timeout_ms) do
      t = table(instance)

      if :ets.member(t, :hold_settle) do
        {:error, :held}
      else
        Enum.each(ops, &apply_op(t, &1))
        :ok
      end
    end

    defp apply_op(t, {:promote, claim, hook_id}) do
      key = {claim.tenant, claim.source_id, claim.key}
      own = {:pending, claim.node, claim.hook_id}

      case :ets.lookup(t, key) do
        [] -> :ets.insert(t, {key, {:committed, hook_id}})
        [{_key, ^own}] -> :ets.insert(t, {key, {:committed, hook_id}})
        _other -> :ok
      end
    end

    defp apply_op(t, {:release, claim}) do
      key = {claim.tenant, claim.source_id, claim.key}
      :ets.match_delete(t, {key, {:pending, claim.node, claim.hook_id}})
    end
  end

  defmodule FailingSink do
    @moduledoc false
    @behaviour Ankusa.Sink

    @impl true
    def deliver(_env, _ctx, _opts), do: {:error, :nope}
  end

  defp new_table do
    table = :"fleet_stub_#{System.unique_integer([:positive])}"
    :ets.new(table, [:named_table, :public, :set])
    table
  end

  defp hits(table) do
    case :ets.lookup(table, :hits) do
      [{:hits, n}] -> n
      [] -> 0
    end
  end

  defp start_edge(table, overrides \\ [], sinks \\ [{Ankusa.Sink.Log, []}]) do
    config =
      test_config(
        [
          roles: [:edge],
          fleet: %{store: {StubStore, table: table}, timeout_ms: 20},
          dedupe: %{scope: :fleet},
          source_store:
            {Ankusa.SourceStore.Static,
             sources: %{
               "demo" => [
                 verifier: {Ankusa.Verifier.None, []},
                 sinks: sinks,
                 dedupe: %{header: "x-event-id"}
               ]
             }}
        ] ++ overrides
      )

    start_supervised!({Ankusa.Instance, config}, id: config.instance)
    config
  end

  defp post(config, event_id \\ nil) do
    headers = if event_id, do: [{"x-event-id", event_id}], else: []

    conn =
      Enum.reduce(headers, Plug.Test.conn(:post, "/webhooks/demo", "{}"), fn {k, v}, c ->
        Plug.Conn.put_req_header(c, k, v)
      end)

    Router.call(conn, Router.init(instance: config.instance))
  end

  @day_quota %{period: :day, hooks: 3}
  @fleet_quota %{scope: :fleet, default: %{rate: 1_000, burst: 1_000, quota: @day_quota}}

  # The stub's count of today's window for `tenant`, or `nil`.
  defp quota_row(table, tenant \\ "default") do
    [day | _] = Quota.fleet_windows()

    case :ets.lookup(table, {:quota, tenant, day}) do
      [row] -> row
      [] -> nil
    end
  end

  defp counter(table, key) do
    case :ets.lookup(table, key) do
      [{^key, n}] -> n
      [] -> 0
    end
  end

  # The `Quota` process has handled every crossing cast to it so far.
  defp crossings_handled(config), do: :sys.get_state(Ankusa.whereis(config.instance, :quota))

  defp audit_rows(inst, action) do
    {:ok, entries} = Ankusa.Audit.page(inst, 0, 10_000)
    for {_seq, {:ok, row}} <- entries, row.action == action, do: row
  end

  # The claim outcomes are settled by a process every few milliseconds.
  defp settled(table, key, expected) do
    deadline = System.monotonic_time(:millisecond) + 2_000

    Stream.repeatedly(fn ->
      Process.sleep(10)
      :ets.lookup(table, key)
    end)
    |> Enum.find(fn rows ->
      rows == expected or System.monotonic_time(:millisecond) > deadline
    end)
  end

  describe "fleet dedupe" do
    test "one store call carries the quota and the claim, and the claim is promoted after the commit" do
      table = new_table()

      config =
        start_edge(table, rate_limits: %{scope: :fleet, default: %{rate: 1000, burst: 1000}})

      conn = post(config, "evt-1")
      assert conn.status == 201
      %{"id" => id} = JSON.decode!(conn.resp_body)

      assert hits(table) == 1
      assert [{:hooks, "default", _inc, _cap}] = :ets.lookup_element(table, :last_charges, 2)

      key = {"default", "demo", "evt-1"}
      assert [{^key, {:committed, ^id}}] = settled(table, key, [{key, {:committed, id}}])
      assert stored_ids(config.instance) == [id]
    end

    test "a key another node committed is a duplicate carrying that node's hook id, and stores nothing" do
      table = new_table()
      config = start_edge(table)
      :ets.insert(table, {{"default", "demo", "evt-2"}, {:committed, "hook-on-node-b"}})

      conn = post(config, "evt-2")

      assert conn.status == 201

      assert %{"id" => "hook-on-node-b", "duplicate" => true} = JSON.decode!(conn.resp_body)
      assert stored_ids(config.instance) == []
    end

    test "quota: a duplicate, or a key in flight on another node, is given its charge back" do
      table = new_table()

      config =
        start_edge(table,
          rate_limits: %{
            default: %{rate: 1_000, burst: 1_000, quota: %{period: :day, hooks: 5}}
          }
        )

      quota = %{period: :day}
      :ets.insert(table, {{"default", "demo", "evt-q1"}, {:committed, "hook-on-node-b"}})
      :ets.insert(table, {{"default", "demo", "evt-q2"}, {:pending, :other@node, "hook-x"}})

      assert post(config, "evt-q1").status == 201
      assert post(config, "evt-q2").status == 409
      assert Ankusa.Edge.Quota.usage(config.instance, "default", quota).hooks == 0

      assert post(config, "evt-q3").status == 201
      assert Ankusa.Edge.Quota.usage(config.instance, "default", quota).hooks == 1
    end

    test "a key another node has claimed but not committed is a 409 with Retry-After, never a duplicate 2xx" do
      table = new_table()
      config = start_edge(table)
      :ets.insert(table, {{"default", "demo", "evt-3"}, {:pending, :other@node, "hook-x"}})

      conn = post(config, "evt-3")

      assert conn.status == 409
      assert JSON.decode!(conn.resp_body) == %{"error" => "dedupe_pending"}
      assert Plug.Conn.get_resp_header(conn, "retry-after") == ["1"]
      assert stored_ids(config.instance) == []
    end

    test "a commit that fails after the claim releases it, so the retry on another node stores the hook" do
      table = new_table()

      # Node A acks only after its sink confirms (`wal: :none`) and its sink
      # refuses: the claim was taken, nothing was stored.
      a = start_edge(table, [wal: :none], [{FailingSink, []}])
      b = start_edge(table)

      assert post(a, "evt-4").status == 503

      assert [] = settled(table, {"default", "demo", "evt-4"}, [])
      conn = post(b, "evt-4")

      assert conn.status == 201
      refute Map.has_key?(JSON.decode!(conn.resp_body), "duplicate")
      assert length(stored_ids(b.instance)) == 1
    end

    test "a release that never arrives leaves the key pending: the retry is a 409, then stores once it expires" do
      table = new_table()
      :ets.insert(table, {:hold_settle, true})

      a = start_edge(table, [wal: :none], [{FailingSink, []}])
      b = start_edge(table)

      assert post(a, "evt-5").status == 503
      Process.sleep(100)

      # The claim is still there (node A's release was dropped) ...
      assert post(b, "evt-5").status == 409
      assert stored_ids(b.instance) == []

      # ... until its TTL runs out, which the stub models by deleting it.
      :ets.delete(table, {"default", "demo", "evt-5"})
      assert post(b, "evt-5").status == 201
      assert length(stored_ids(b.instance)) == 1
    end

    test "a hook without a dedupe key makes no claim" do
      table = new_table()
      config = start_edge(table)

      assert post(config).status == 201
      assert hits(table) == 0
    end
  end

  describe "fleet quota" do
    test "a tenant that has no limit costs no store call" do
      table = new_table()
      config = start_edge(table, rate_limits: %{scope: :fleet}, dedupe: %{scope: :node})

      assert post(config).status == 201
      assert hits(table) == 0
    end

    test "the charges are the limit in GCRA microseconds, bytes included" do
      table = new_table()

      config =
        start_edge(table,
          dedupe: %{scope: :node},
          rate_limits: %{
            scope: :fleet,
            default: %{rate: 10, burst: 20, bytes_per_second: 1_000, burst_bytes: 2_000}
          }
        )

      assert post(config).status == 201

      assert [{:hooks, "default", 100_000, 2_000_000}, {:bytes, "default", 2_000, 2_000_000}] =
               :ets.lookup_element(table, :last_charges, 2)

      assert :ets.lookup_element(table, :last_quota, 2) == nil
    end

    test "the quota rides in the hook's one store call, and the store's count answers" do
      table = new_table()
      config = start_edge(table, dedupe: %{scope: :node}, rate_limits: @fleet_quota)

      statuses = for _ <- 1..4, do: post(config)
      assert Enum.map(statuses, & &1.status) == [201, 201, 201, 429]
      refused = List.last(statuses)
      assert JSON.decode!(refused.resp_body) == %{"error" => "quota_exceeded"}
      assert [retry_after] = Plug.Conn.get_resp_header(refused, "retry-after")
      assert String.to_integer(retry_after) in 1..87_299

      # One call per hook, and the quota's charge is in it.
      assert hits(table) == 4
      [day | _] = Quota.fleet_windows()

      assert %{
               tenant: "default",
               window: ^day,
               hooks: 3,
               bytes: nil,
               size: 2,
               ttl_ms: 172_800_000,
               warn_percent: 80,
               lease_ms: 30_000
             } = :ets.lookup_element(table, :last_quota, 2)

      assert {_key, 3, 6, since, _warned, _exceeded} = quota_row(table)
      assert length(stored_ids(config.instance)) == 3

      # The store's count, not the node's: the node counted nothing.
      assert %{scope: :fleet, degraded: false, hooks: 3, bytes: 6, counted_since: ^since} =
               Quota.usage(config.instance, "default", @day_quota)

      assert Quota.states(config.instance).rows == 0
    end

    test "two nodes on one store count one quota" do
      table = new_table()
      a = start_edge(table, dedupe: %{scope: :node}, rate_limits: @fleet_quota)
      b = start_edge(table, dedupe: %{scope: :node}, rate_limits: @fleet_quota)

      statuses = for n <- 1..5, do: post(if(rem(n, 2) == 1, do: a, else: b)).status
      assert statuses == [201, 201, 201, 429, 429]
      assert %{scope: :fleet, hooks: 3} = Quota.usage(b.instance, "default", @day_quota)
    end

    test "each crossing is announced by the node that took its lease, once, and confirmed" do
      table = new_table()
      config = start_edge(table, dedupe: %{scope: :node}, rate_limits: @fleet_quota)

      for _ <- 1..5, do: post(config)
      crossings_handled(config)

      # Lifecycle events off: nothing to write, the store is told at once. The
      # second refusal did not take the lease, so it announced nothing.
      assert counter(table, {:announced, :warning}) == 1
      assert counter(table, {:announced, :exceeded}) == 1
      assert {_key, 3, 6, _since, :announced, :announced} = quota_row(table)
      assert audit_rows(config.instance, "tenant.quota_exceeded") == []
    end

    test "with lifecycle events on, the announcement is an audit row of the store's count" do
      table = new_table()

      config =
        start_edge(table,
          dedupe: %{scope: :node},
          rate_limits: @fleet_quota,
          lifecycle: %{sinks: [{Ankusa.Sink.Log, []}]}
        )

      for _ <- 1..5, do: post(config)
      crossings_handled(config)

      assert {_key, 3, 6, since, :announced, :announced} = quota_row(table)
      assert [warning] = audit_rows(config.instance, "tenant.quota_warning")
      assert [exceeded] = audit_rows(config.instance, "tenant.quota_exceeded")
      assert exceeded.tenant == "default"

      iso_since = since |> DateTime.from_unix!(:millisecond) |> DateTime.to_iso8601()

      for row <- [warning, exceeded] do
        assert {:ok, %{"hooks" => %{"limit" => 3, "used" => 3}, "counted_since" => ^iso_since}} =
                 Ankusa.Audit.entity(config.instance, row.seq)
      end
    end

    test "an announcement whose count cannot be read writes nothing and confirms nothing" do
      table = new_table()
      :ets.insert(table, {:fail_usage, true})

      config =
        start_edge(table,
          dedupe: %{scope: :node},
          rate_limits: @fleet_quota,
          lifecycle: %{sinks: [{Ankusa.Sink.Log, []}]}
        )

      assert [201, 201, 201, 429] == for(_ <- 1..4, do: post(config).status)
      crossings_handled(config)

      # The leases stay taken, for the next charge past each to retake once
      # they run out.
      assert {_key, 3, 6, _since, :lease, :lease} = quota_row(table)
      assert counter(table, {:announced, :exceeded}) == 0
      assert audit_rows(config.instance, "tenant.quota_exceeded") == []
      assert audit_rows(config.instance, "tenant.quota_warning") == []
    end

    test "a hook whose commit fails after the store admitted it is refunded" do
      table = new_table()

      config =
        start_edge(
          table,
          [wal: :none, dedupe: %{scope: :node}, rate_limits: @fleet_quota],
          [{FailingSink, []}]
        )

      assert post(config).status == 503
      assert counter(table, :refunds) == 1
      assert {_key, 0, 0, _since, nil, nil} = quota_row(table)
    end

    test "a reset clears the store's count with one audit row; a count of nothing writes none" do
      table = new_table()
      config = start_edge(table, dedupe: %{scope: :node}, rate_limits: @fleet_quota)
      inst = config.instance

      assert {:ok, %{hooks: 0, bytes: 0}} = Quota.reset(inst, "default", @day_quota)
      assert audit_rows(inst, "quota.reset") == []

      assert [201, 201, 201, 429] == for(_ <- 1..4, do: post(config).status)
      assert {:ok, %{hooks: 3, bytes: 6}} = Quota.reset(inst, "default", @day_quota)
      assert quota_row(table) == nil

      assert [%{detail: %{"scope" => "fleet", "hooks" => 3, "period" => "day"}, result: "ok"}] =
               audit_rows(inst, "quota.reset")

      assert post(config).status == 201

      :ets.insert(table, {:mode, :down})
      assert {:error, :store_unavailable} = Quota.reset(inst, "default", @day_quota)
    end

    test "a store that cannot answer leaves the node's own count, marked degraded" do
      table = new_table()
      :ets.insert(table, {:mode, :down})

      config =
        start_edge(table,
          dedupe: %{scope: :node},
          admin: %{enabled: true, port: 0},
          rate_limits: %{
            scope: :fleet,
            default: %{rate: 1_000, burst: 1_000, quota: %{period: :day, hooks: 2}}
          }
        )

      :telemetry.attach(
        "fleet-quota-down-#{config.instance}",
        [:ankusa, :fleet, :fallback],
        fn _event, _measurements, meta, pid -> send(pid, {:fallback, meta.kind}) end,
        self()
      )

      on_exit(fn -> :telemetry.detach("fleet-quota-down-#{config.instance}") end)

      assert [201, 201, 429] == for(_ <- 1..3, do: post(config).status)
      assert_received {:fallback, :rate_limit}
      assert_received {:fallback, :quota}

      assert %{scope: :node, degraded: true, hooks: 2} =
               Quota.usage(config.instance, "default", %{period: :day})

      conn =
        Ankusa.Admin.Router.call(
          Plug.Test.conn(:get, "/v1/tenants/default/usage"),
          Ankusa.Admin.Router.init(instance: config.instance)
        )

      assert %{"quota" => %{"scope" => "node", "degraded" => true, "hooks" => %{"used" => 2}}} =
               JSON.decode!(conn.resp_body)

      # Back up: the store's count again, and no `degraded`.
      :ets.insert(table, {:mode, :ok})

      conn =
        Ankusa.Admin.Router.call(
          Plug.Test.conn(:get, "/v1/tenants/default/usage"),
          Ankusa.Admin.Router.init(instance: config.instance)
        )

      assert %{"quota" => %{"scope" => "fleet", "hooks" => %{"used" => 0}} = quota} =
               JSON.decode!(conn.resp_body)

      refute Map.has_key?(quota, "degraded")
    end
  end

  describe "a store that cannot answer" do
    test "never refuses a hook: the node's own limiter and dedupe answer, and the gauge says so" do
      table = new_table()
      :ets.insert(table, {:mode, :down})

      config =
        start_edge(table,
          rate_limits: %{scope: :fleet, default: %{rate: 0.001, burst: 2}}
        )

      :telemetry.attach_many(
        "fleet-down-#{config.instance}",
        [[:ankusa, :fleet, :degraded], [:ankusa, :fleet, :fallback]],
        fn event, measurements, meta, pid -> send(pid, {event, measurements, meta}) end,
        self()
      )

      on_exit(fn -> :telemetry.detach("fleet-down-#{config.instance}") end)

      # Node scope: the third hook is over the node's own 2-hook burst (a 429,
      # the limit working), and none of them is a 5xx.
      assert [201, 201, 429] == for(n <- 1..3, do: post(config, "evt-down-#{n}").status)

      assert length(stored_ids(config.instance)) == 2
      assert_receive {[:ankusa, :fleet, :fallback], _, %{kind: :rate_limit, reason: :error}}

      send(Ankusa.whereis(config.instance, :fleet), :tick)

      assert_receive {[:ankusa, :fleet, :degraded], %{degraded: 1}, %{kind: :rate_limit}}
      assert_receive {[:ankusa, :fleet, :degraded], %{degraded: 1}, %{kind: :dedupe}}
    end

    test "the node's own dedupe index still collapses a retry while the store is down" do
      table = new_table()
      :ets.insert(table, {:mode, :down})
      config = start_edge(table)

      assert post(config, "evt-local").status == 201
      assert %{"duplicate" => true} = JSON.decode!(post(config, "evt-local").resp_body)
      assert length(stored_ids(config.instance)) == 1
    end

    test "a store 500 ms slow holds each hook for the budget, not 500 ms, and the breaker opens" do
      table = new_table()
      :ets.insert(table, {:mode, {:slow, 500}})

      config =
        start_edge(table,
          dedupe: %{scope: :node},
          rate_limits: %{scope: :fleet, default: %{rate: 1_000, burst: 1_000}},
          fleet: %{
            store: {StubStore, table: table},
            timeout_ms: 20,
            breaker_min_calls: 5,
            breaker_window_ms: 10_000,
            breaker_open_ms: 400
          }
        )

      :telemetry.attach(
        "fleet-breaker-#{config.instance}",
        [:ankusa, :fleet, :breaker],
        fn _event, _measurements, meta, pid -> send(pid, {:breaker, meta.state}) end,
        self()
      )

      on_exit(fn -> :telemetry.detach("fleet-breaker-#{config.instance}") end)

      timings =
        for _ <- 1..40 do
          {us, conn} = :timer.tc(fn -> post(config) end)
          assert conn.status == 201
          div(us, 1000)
        end

      # Five calls spent the 20 ms budget, which tripped the breaker; the other
      # thirty-five never left the node.
      assert hits(table) == 5
      assert Fleet.state(config.instance) == :open
      assert_received {:breaker, :open}
      assert Enum.max(timings) < 200
      p99 = timings |> Enum.sort() |> Enum.at(floor(length(timings) * 0.99))
      assert p99 < 200

      # Half-open: after `breaker_open_ms` one probe goes through; the store has
      # recovered, so the breaker closes and the calls resume.
      Process.sleep(450)
      :ets.insert(table, {:mode, :ok})

      assert post(config).status == 201
      assert_receive {:breaker, :closed}
      assert Fleet.state(config.instance) == :closed
      assert hits(table) == 6

      assert post(config).status == 201
      assert hits(table) == 7
    end

    test "a probe that fails keeps the breaker open" do
      table = new_table()
      :ets.insert(table, {:mode, :down})

      config =
        start_edge(table,
          dedupe: %{scope: :node},
          rate_limits: %{scope: :fleet, default: %{rate: 1_000, burst: 1_000}},
          fleet: %{
            store: {StubStore, table: table},
            timeout_ms: 20,
            breaker_min_calls: 3,
            breaker_open_ms: 100
          }
        )

      for _ <- 1..3, do: assert(post(config).status == 201)
      assert Fleet.state(config.instance) == :open
      assert hits(table) == 3

      Process.sleep(150)
      assert post(config).status == 201
      assert hits(table) == 4
      assert Fleet.state(config.instance) == :open

      # Right after a failed probe the breaker is shut again for the full period.
      assert post(config).status == 201
      assert hits(table) == 4
    end
  end

  test "with both scopes at :node there is no fleet process and no store call" do
    config =
      test_config(
        roles: [:edge],
        source_store:
          {Ankusa.SourceStore.Static,
           sources: %{"demo" => [verifier: {Ankusa.Verifier.None, []}]}}
      )

    start_supervised!({Ankusa.Instance, config})

    assert Ankusa.whereis(config.instance, :fleet) == nil
    assert post(config).status == 201
  end
end
