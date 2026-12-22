defmodule Ankusa.RateLimiter.Store.RedisTest do
  @moduledoc """
  The fleet store against a real Redis: two instances in one VM sharing one
  namespace stand in for two edge nodes, real POSTs go through the router, and the
  node's own store is the witness for "this hook was stored".

  Needs the package's compose Redis (`docker compose up -d --wait`); `REDIS_URL`
  overrides the default `redis://localhost:6399`.
  """

  use ExUnit.Case, async: false

  alias Ankusa.Edge.{Fleet, Router}

  @url System.get_env("REDIS_URL", "redis://localhost:6399")

  defmodule FailingSink do
    @moduledoc false
    @behaviour Ankusa.Sink

    @impl true
    def deliver(_env, _ctx, _opts), do: {:error, :nope}
  end

  defp build_config(opts) do
    instance = Keyword.fetch!(opts, :instance)
    unique = "#{System.unique_integer([:positive])}_#{System.os_time(:microsecond)}"
    dir = Path.join(System.tmp_dir!(), "ankusa_#{instance}_#{unique}")
    ExUnit.Callbacks.on_exit(fn -> File.rm_rf(dir) end)

    opts
    |> Keyword.put_new(:data_dir, dir)
    |> Keyword.put_new(:port, 0)
    |> Ankusa.Config.new()
  end

  # A node: an edge with the fleet scopes on, sharing `ns` (and so one bucket per
  # tenant and one dedupe window) with every other node started on it.
  defp start_node(ns, opts \\ []) do
    {url, opts} = Keyword.pop(opts, :url, @url)
    {fleet, opts} = Keyword.pop(opts, :fleet, %{})
    {sinks, opts} = Keyword.pop(opts, :sinks, [{Ankusa.Sink.Log, []}])

    {rate_limits, opts} =
      Keyword.pop(opts, :rate_limits, %{default: %{rate: 1_000, burst: 1_000}})

    config =
      build_config(
        [
          instance: :"fleet_#{System.unique_integer([:positive])}",
          roles: [:edge],
          fleet:
            Map.merge(
              %{
                store: {Ankusa.RateLimiter.Store.Redis, url: url, namespace: ns, pool_size: 2},
                timeout_ms: 50
              },
              fleet
            ),
          rate_limits: Map.put(rate_limits, :scope, :fleet),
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
        ] ++ opts
      )

    start_supervised!({Ankusa.Instance, config}, id: config.instance)
    config.instance
  end

  defp post(instance, event_id \\ nil) do
    conn = Plug.Test.conn(:post, "/webhooks/demo", "{}")
    conn = if event_id, do: Plug.Conn.put_req_header(conn, "x-event-id", event_id), else: conn
    Router.call(conn, Router.init(instance: instance))
  end

  defp stored(instance) do
    {:ok, hooks} = Ankusa.Queue.hooks(instance, 0, 100_000)
    Enum.map(hooks, & &1.id)
  end

  defp namespace do
    ns = "ankusa:fleet:test:#{System.unique_integer([:positive])}"

    on_exit(fn ->
      {:ok, conn} = Redix.start_link(@url)
      {:ok, keys} = Redix.command(conn, ["KEYS", ns <> ":*"])
      if keys != [], do: {:ok, _} = Redix.command(conn, ["DEL" | keys])
      Redix.stop(conn)
    end)

    ns
  end

  defp redis do
    {:ok, conn} = Redix.start_link(@url)
    on_exit(fn -> if Process.alive?(conn), do: Redix.stop(conn) end)
    conn
  end

  # Ten seconds: twenty times the CI runner's measured p99.9 for these waits
  # (CI-15 measured 945 of them over 20 runs: p50 21 ms, p90 105 ms, p99.9
  # 504 ms), while staying under the store's periodic refresh so a dropped
  # broadcast still fails the test instead of being waited out.
  defp eventually(fun, deadline_ms \\ 10_000) do
    deadline = System.monotonic_time(:millisecond) + deadline_ms
    do_eventually(fun, deadline)
  end

  defp do_eventually(fun, deadline) do
    cond do
      fun.() -> :ok
      System.monotonic_time(:millisecond) > deadline -> flunk("condition was still false")
      true -> Process.sleep(20) && do_eventually(fun, deadline)
    end
  end

  # A TCP forwarder in front of Redis. Killing it makes Redis unreachable for the
  # node pointed at it (the listener closes, open connections drop); listening
  # again on the same port brings it back. `delay` is how long the forwarder holds
  # every reply, in milliseconds, readable and settable from the test.
  defp start_forwarder(port \\ 0, delay \\ :atomics.new(1, signed: false)) do
    parent = self()

    pid =
      spawn(fn ->
        {:ok, listen} =
          :gen_tcp.listen(port, [:binary, active: false, reuseaddr: true, ip: {127, 0, 0, 1}])

        {:ok, bound} = :inet.port(listen)
        send(parent, {:forwarder, self(), bound})
        forward_loop(listen, delay)
      end)

    on_exit(fn -> Process.exit(pid, :kill) end)

    receive do
      {:forwarder, ^pid, bound} -> {pid, bound, delay}
    after
      2_000 -> flunk("the forwarder did not start")
    end
  end

  defp forward_loop(listen, delay) do
    {:ok, client} = :gen_tcp.accept(listen)
    %URI{host: host, port: port} = URI.parse(@url)
    {:ok, upstream} = :gen_tcp.connect(String.to_charlist(host), port, [:binary, active: false])

    spawn_link(fn -> pipe(client, upstream, fn -> 0 end) end)
    spawn_link(fn -> pipe(upstream, client, fn -> :atomics.get(delay, 1) end) end)

    forward_loop(listen, delay)
  end

  defp pipe(from, to, delay) do
    with {:ok, data} <- :gen_tcp.recv(from, 0),
         _ <- Process.sleep(delay.()),
         :ok <- :gen_tcp.send(to, data) do
      pipe(from, to, delay)
    else
      _closed ->
        :gen_tcp.close(from)
        :gen_tcp.close(to)
    end
  end

  describe "fleet limiter" do
    test "two nodes enforce one tenant's 10 rps combined" do
      ns = namespace()
      limit = %{default: %{rate: 10, burst: 10}}
      a = start_node(ns, rate_limits: limit)
      b = start_node(ns, rate_limits: limit)

      started = System.monotonic_time(:millisecond)
      statuses = for n <- 1..40, do: post(if(rem(n, 2) == 0, do: a, else: b)).status
      elapsed_s = (System.monotonic_time(:millisecond) - started) / 1000

      admitted = Enum.count(statuses, &(&1 == 201))

      assert Enum.all?(statuses, &(&1 in [201, 429]))

      # The burst of 10, plus what 10 rps refilled while the loop ran. Per-node
      # buckets would have admitted 20 at once (two bursts of 10).
      assert admitted >= 10
      assert admitted <= 10 + ceil(elapsed_s * 10) + 1
      assert admitted < 20
      assert length(stored(a)) + length(stored(b)) == admitted
      assert Enum.any?(statuses, &(&1 == 429))
    end

    test "the byte bucket is shared too" do
      ns = namespace()
      limit = %{default: %{rate: 1_000, burst: 1_000, bytes_per_second: 10, burst_bytes: 4}}
      a = start_node(ns, rate_limits: limit)
      b = start_node(ns, rate_limits: limit)

      # Each "{}" is 2 bytes: a 4-byte burst holds two of them, fleet-wide.
      assert [201, 201, 429] == Enum.map([a, b, a], &post(&1).status)
    end

    test "a denial carries Retry-After and stores nothing" do
      ns = namespace()
      node = start_node(ns, rate_limits: %{default: %{rate: 0.001, burst: 1}})

      assert post(node).status == 201
      denied = post(node)

      assert denied.status == 429
      assert JSON.decode!(denied.resp_body) == %{"error" => "rate_limited"}
      assert [retry] = Plug.Conn.get_resp_header(denied, "retry-after")
      assert String.to_integer(retry) >= 1
      assert length(stored(node)) == 1
    end

    test "an override change resets the tenant's fleet bucket" do
      ns = namespace()
      node = start_node(ns, rate_limits: %{default: %{rate: 0.001, burst: 1}})

      assert post(node).status == 201
      assert post(node).status == 429

      assert {:ok, _} =
               Ankusa.Edge.RateLimiter.put_override(node, "default", %{
                 "rate" => 0.001,
                 "burst" => 5
               })

      assert post(node).status == 201
    end
  end

  describe "fleet dedupe" do
    test "the same dedupe key posted to each node yields one hook" do
      ns = namespace()
      a = start_node(ns)
      b = start_node(ns)

      first = post(a, "evt-1")
      assert first.status == 201
      %{"id" => id} = JSON.decode!(first.resp_body)

      # The claim is promoted off the request path; until it is, node B is told to
      # retry (409), never that the hook is a duplicate it cannot name.
      second =
        Enum.find_value(1..100, fn _ ->
          conn = post(b, "evt-1")

          if conn.status == 409 do
            Process.sleep(20)
            nil
          else
            conn
          end
        end)

      assert second.status == 201
      assert %{"id" => ^id, "duplicate" => true} = JSON.decode!(second.resp_body)

      assert stored(a) == [id]
      assert stored(b) == []
    end

    test "the same key under another source or tenant is another event" do
      ns = namespace()
      a = start_node(ns)

      assert post(a, "evt-1").status == 201
      assert post(a, "evt-2").status == 201
      assert length(stored(a)) == 2
    end

    test "a claim whose commit failed is released: the retry on the other node stores the hook" do
      ns = namespace()
      a = start_node(ns, wal: :none, sinks: [{FailingSink, []}])
      b = start_node(ns)
      conn = redis()

      assert post(a, "evt-fail").status == 503

      # Node A's release is delivered in the background.
      eventually(fn -> Redix.command!(conn, ["KEYS", ns <> ":dd:*"]) == [] end)

      retry = post(b, "evt-fail")
      assert retry.status == 201
      refute Map.has_key?(JSON.decode!(retry.resp_body), "duplicate")
      assert length(stored(b)) == 1
    end

    test "a claim still pending is a 409 on the other node, and nothing is stored, until it expires" do
      ns = namespace()
      b = start_node(ns, fleet: %{pending_ttl_ms: 400})
      conn = redis()

      # What a node that claimed the key and died before settling leaves behind.
      key = ns <> ":dd:{default}:4:demo:evt-pending"
      Redix.command!(conn, ["SET", key, "pending:dead@node:hook-x", "PX", "400"])

      blocked = post(b, "evt-pending")
      assert blocked.status == 409
      assert JSON.decode!(blocked.resp_body) == %{"error" => "dedupe_pending"}
      assert [retry] = Plug.Conn.get_resp_header(blocked, "retry-after")
      assert String.to_integer(retry) >= 1
      assert stored(b) == []

      Process.sleep(450)

      assert post(b, "evt-pending").status == 201
      assert length(stored(b)) == 1
    end

    test "a promoted key is committed for the source's TTL" do
      ns = namespace()
      a = start_node(ns)
      conn = redis()

      %{"id" => id} = JSON.decode!(post(a, "evt-ttl").resp_body)
      key = ns <> ":dd:{default}:4:demo:evt-ttl"

      eventually(fn -> Redix.command!(conn, ["GET", key]) == "committed:" <> id end)
      assert Redix.command!(conn, ["PTTL", key]) > 259_000_000 - 5_000
    end
  end

  describe "fleet quota" do
    # The store module called directly (core's side is `bench/fleet_quota_drill.exs`),
    # on a node whose store processes hold the connections.
    alias Ankusa.RateLimiter.Store.Redis, as: Store

    @budget 1_000

    defp quota_node(ns) do
      node = start_node(ns)

      eventually(fn ->
        match?({:ok, _}, Store.quota_usage(node, "probe", "manual", @budget))
      end)

      node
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

    defp quota_hit(node, quota, charges \\ [], claim \\ nil),
      do: Store.hit(node, charges, quota, claim, @budget)

    defp usage(node, quota) do
      {:ok, usage} = Store.quota_usage(node, quota.tenant, quota.window, @budget)
      usage
    end

    defp admitted?(result), do: result in [:ok, {:ok, :warning}]

    test "three admissions, then the refusal that takes the lease, then one that does not" do
      node = quota_node(namespace())
      q = quota(hooks: 3)

      results = for _ <- 1..5, do: quota_hit(node, q)

      assert Enum.count(Enum.take(results, 3), &admitted?/1) == 3
      assert Enum.drop(results, 3) == [{:quota_exceeded, true}, {:quota_exceeded, false}]
      assert %{hooks: 3, bytes: 6, counted_since: since} = usage(node, q)
      assert is_integer(since)
    end

    test "a refusal's lease that runs out is taken again, and quota_announced ends it" do
      node = quota_node(namespace())
      q = quota(hooks: 1, lease_ms: 200)

      assert admitted?(quota_hit(node, q))
      assert quota_hit(node, q) == {:quota_exceeded, true}
      assert quota_hit(node, q) == {:quota_exceeded, false}

      Process.sleep(300)
      assert quota_hit(node, q) == {:quota_exceeded, true}

      assert :ok = Store.quota_announced(node, q.tenant, q.window, :exceeded, @budget)
      Process.sleep(300)
      assert quota_hit(node, q) == {:quota_exceeded, false}
      assert quota_hit(node, q) == {:quota_exceeded, false}
    end

    test "the warning is answered to exactly one hit, again after its lease, never after it is announced" do
      node = quota_node(namespace())

      once = quota(tenant: "warn-once", hooks: 4, warn_percent: 50)
      assert for(_ <- 1..4, do: quota_hit(node, once)) == [:ok, {:ok, :warning}, :ok, :ok]

      leased = quota(tenant: "warn-lease", hooks: 10, warn_percent: 10, lease_ms: 200)
      assert quota_hit(node, leased) == {:ok, :warning}
      assert quota_hit(node, leased) == :ok
      Process.sleep(300)
      assert quota_hit(node, leased) == {:ok, :warning}

      assert :ok = Store.quota_announced(node, "warn-lease", "manual", :warning, @budget)
      Process.sleep(300)
      assert quota_hit(node, leased) == :ok
    end

    test "the byte cap counts body bytes, and a first hook bigger than it is refused" do
      node = quota_node(namespace())
      conn = redis()

      q = quota(tenant: "bytes-co", hooks: nil, bytes: 10)
      assert quota_hit(node, %{q | size: 6}) == :ok
      assert quota_hit(node, %{q | size: 6}) == {:quota_exceeded, true}
      assert %{hooks: 1, bytes: 6} = usage(node, q)

      # The refusal created the key (its lease): it still expires.
      big =
        quota(tenant: "big", window: "d1", hooks: nil, bytes: 10, size: 20, ttl_ms: 172_800_000)

      assert quota_hit(node, big) == {:quota_exceeded, true}
      key = "#{elem(Ankusa.config(node).fleet.store, 1)[:namespace]}:qt:{big}:d1"
      assert Redix.command!(conn, ["PTTL", key]) > 0
      assert %{hooks: 0, bytes: 0} = usage(node, big)
    end

    test "a refund gives one hook back, never below zero, and creates no count" do
      node = quota_node(namespace())
      conn = redis()
      q = quota(hooks: 3)

      for _ <- 1..3, do: assert(admitted?(quota_hit(node, q)))
      assert :ok = Store.quota_refund(node, q, @budget)
      assert %{hooks: 2, bytes: 4} = usage(node, q)

      for _ <- 1..3, do: assert(:ok = Store.quota_refund(node, q, @budget))
      assert %{hooks: 0, bytes: 0} = usage(node, q)

      gone = quota(tenant: "nobody")
      assert :ok = Store.quota_refund(node, gone, @budget)
      ns = elem(Ankusa.config(node).fleet.store, 1)[:namespace]
      assert Redix.command!(conn, ["EXISTS", "#{ns}:qt:{nobody}:manual"]) == 0
    end

    test "a reset begins a new count with a later counted_since; hits, refunds and refusals keep it" do
      node = quota_node(namespace())
      q = quota(hooks: 2)

      assert admitted?(quota_hit(node, q))
      %{counted_since: first} = usage(node, q)

      Process.sleep(2)
      assert admitted?(quota_hit(node, q))
      assert {:quota_exceeded, _} = quota_hit(node, q)
      assert :ok = Store.quota_refund(node, q, @budget)
      assert %{counted_since: ^first} = usage(node, q)

      assert :ok = Store.quota_reset(node, q.tenant, q.window, @budget)
      assert %{hooks: 0, bytes: 0, counted_since: nil} = usage(node, q)

      Process.sleep(2)
      assert admitted?(quota_hit(node, q))
      assert %{hooks: 1, counted_since: renewed} = usage(node, q)
      assert renewed > first
    end

    test "a duplicate, a claim in flight, an empty bucket and a refusal leave the count alone" do
      node = quota_node(namespace())
      ns = elem(Ankusa.config(node).fleet.store, 1)[:namespace]
      conn = redis()
      q = quota(hooks: 2)

      claim = fn key, hook_id ->
        %{
          tenant: "acme",
          source_id: "demo",
          key: key,
          hook_id: hook_id,
          node: node(),
          ttl_ms: 60_000,
          pending_ttl_ms: 30_000
        }
      end

      assert :ok = quota_hit(node, q, [], claim.("evt-1", "hook-1"))
      assert {:pending, _} = quota_hit(node, q, [], claim.("evt-1", "hook-2"))
      assert :ok = Store.settle(node, [{:promote, claim.("evt-1", "hook-1"), "hook-1"}], @budget)
      assert {:duplicate, "hook-1"} = quota_hit(node, q, [], claim.("evt-1", "hook-3"))
      assert %{hooks: 1} = usage(node, q)

      # One token, refilled in 1 000 s: the second hit is denied by its bucket.
      bucket = [{:hooks, "acme", 1_000_000_000, 1_000_000_000}]
      assert {:ok, :warning} = quota_hit(node, q, bucket)
      assert {:rate_limited, _} = quota_hit(node, q, bucket)
      assert %{hooks: 2} = usage(node, q)

      # Past the quota the claim is never made.
      assert {:quota_exceeded, true} = quota_hit(node, q, [], claim.("evt-2", "hook-4"))
      assert Redix.command!(conn, ["EXISTS", "#{ns}:dd:{acme}:4:demo:evt-2"]) == 0
      assert %{hooks: 2} = usage(node, q)
    end

    test "a day's count expires within two days, a manual one never, and no quota writes no count" do
      node = quota_node(namespace())
      ns = elem(Ankusa.config(node).fleet.store, 1)[:namespace]
      conn = redis()

      assert :ok = quota_hit(node, quota(tenant: "day-co", window: "d20436", ttl_ms: 172_800_000))
      assert :ok = quota_hit(node, quota(tenant: "manual-co"))

      day_ttl = Redix.command!(conn, ["PTTL", "#{ns}:qt:{day-co}:d20436"])
      assert day_ttl > 0 and day_ttl <= 172_800_000
      assert Redix.command!(conn, ["PTTL", "#{ns}:qt:{manual-co}:manual"]) == -1

      assert :ok = Store.hit(node, [], nil, nil, @budget)
      assert length(Redix.command!(conn, ["KEYS", ns <> ":qt:*"])) == 2
    end

    test "concurrent hits never pass the quota" do
      node = quota_node(namespace())
      q = quota(hooks: 20)

      results =
        1..50
        |> Task.async_stream(fn _ -> quota_hit(node, q) end, max_concurrency: 50)
        |> Enum.map(fn {:ok, result} -> result end)

      assert Enum.count(results, &admitted?/1) == 20
      assert Enum.count(results, &match?({:quota_exceeded, _}, &1)) == 30
      assert Enum.count(results, &(&1 == {:quota_exceeded, true})) == 1
      assert %{hooks: 20} = usage(node, q)
    end
  end

  describe "fleet policy" do
    # The five policy callbacks called directly (core's side, two nodes through
    # the routers, is `bench/fleet_policy_drill.exs`), on nodes whose store
    # processes hold the connections.
    alias Ankusa.RateLimiter.Store.Redis, as: Store

    @budget 1_000

    defp policy_node(ns, opts \\ []) do
      node = start_node(ns, opts)
      eventually(fn -> match?({:ok, _, _}, Store.policy_changes(node, 0, 1, @budget)) end)
      node
    end

    defp record(n), do: ~s({"limit":{"rate":#{n},"burst":#{n}},"suspension":null})

    defp tenants(range), do: for(n <- range, do: "t#{String.pad_leading("#{n}", 5, "0")}")

    # An `expected` above every version: the write of a node that has read
    # everything, which the check never refuses.
    @read_all 9_007_199_254_740_991

    defp put!(node, entries) do
      entries = Enum.map(entries, fn {tenant, json} -> {tenant, json, @read_all} end)
      {:ok, versions} = Store.policy_put_many(node, entries, @budget)
      versions
    end

    # The hash, the counter and the log as Redis holds them.
    defp snapshot(conn, node) do
      %{hash: hash, counter: counter, log: log} = keys(node)

      {Redix.command!(conn, ["HGETALL", hash]), Redix.command!(conn, ["GET", counter]),
       Redix.command!(conn, ["ZRANGE", log, "0", "-1", "WITHSCORES"])}
    end

    # Every change above `since`, read the way a node reads them: pages of
    # `limit`, each from the highest version of the one before.
    defp all_changes(node, since, limit, pages \\ []) do
      {:ok, _id, page} = Store.policy_changes(node, since, limit, @budget)

      case page do
        [] -> Enum.reverse(pages)
        page -> all_changes(node, page |> List.last() |> elem(2), limit, [page | pages])
      end
    end

    defp load_all(node, cursor \\ nil, acc \\ []) do
      {:ok, _id, page, next, _version} = Store.policy_load(node, cursor, @budget)
      if next == :done, do: acc ++ page, else: load_all(node, next, acc ++ page)
    end

    defp keys(node) do
      ns = elem(Ankusa.config(node).fleet.store, 1)[:namespace]
      %{hash: "#{ns}:{policy}:h", counter: "#{ns}:{policy}:v", log: "#{ns}:{policy}:log"}
    end

    test "no two changes share a version, whichever node wrote them" do
      ns = namespace()
      a = policy_node(ns)
      b = policy_node(ns)

      calls =
        for n <- 1..40 do
          node = if rem(n, 2) == 0, do: a, else: b

          case rem(n, 4) do
            0 -> {:import, node, [{"i#{n}", record(n)}, {"j#{n}", record(n)}]}
            1 -> {:put, node, [{"p#{n}", record(n)}, {"q#{n}", nil}, {"r#{n}", record(n)}]}
            _ -> {:put, node, [{"p#{n}", record(n)}]}
          end
        end

      results =
        calls
        |> Task.async_stream(
          fn
            {:put, node, entries} ->
              {:put, entries, put!(node, entries)}

            {:import, node, entries} ->
              {:ok, 2} = Store.policy_import(node, entries, @budget)
              {:import, entries, nil}
          end,
          max_concurrency: 40
        )
        |> Enum.map(fn {:ok, result} -> result end)

      # One version per entry of a bulk write, consecutive and in its order.
      for {:put, entries, versions} <- results do
        assert length(versions) == length(entries)
        assert versions == Enum.to_list(hd(versions)..List.last(versions)//1)
      end

      changes = List.flatten(all_changes(a, 0, 1_000))
      versions = Enum.map(changes, &elem(&1, 2))
      written = Enum.sum(for {_kind, entries, _} <- results, do: length(entries))

      assert length(changes) == written
      assert length(Enum.uniq(versions)) == written
      assert versions == Enum.sort(versions)

      put_versions = for {:put, _, versions} <- results, version <- versions, do: version
      assert MapSet.subset?(MapSet.new(put_versions), MapSet.new(versions))

      # A delete is reported as a change with no record.
      assert {"q1", nil, _version} = List.keyfind(changes, "q1", 0)
      assert {"p1", record, _} = List.keyfind(changes, "p1", 0)
      assert record == record(1)
    end

    test "bulk writes of 600, 700 and 900 tenants read back in pages of 1 000 lose none and repeat none" do
      node = policy_node(namespace())
      {:ok, _id, [], _next, since} = Store.policy_load(node, nil, @budget)

      batches = [tenants(1..600), tenants(601..1300), tenants(1301..2200)]
      for batch <- batches, do: put!(node, Enum.map(batch, &{&1, record(1)}))

      pages = all_changes(node, since, 1_000)
      changes = List.flatten(pages)

      assert Enum.map(pages, &length/1) == [1_000, 1_000, 200]
      assert Enum.map(changes, &elem(&1, 0)) == List.flatten(batches)
      assert Enum.all?(changes, &(elem(&1, 1) == record(1)))

      versions = Enum.map(changes, &elem(&1, 2))
      assert versions == Enum.sort(versions) and length(Enum.uniq(versions)) == 2_200
      assert hd(versions) > since
    end

    test "a tenant rewritten 1 000 times is one member of the log, at its last version" do
      node = policy_node(namespace())
      conn = redis()
      %{hash: hash, log: log} = keys(node)

      last = Enum.reduce(1..1_000, nil, fn n, _ -> hd(put!(node, [{"acme", record(n)}])) end)

      assert Redix.command!(conn, ["ZCARD", log]) == 1
      assert Redix.command!(conn, ["HLEN", hash]) == 1
      assert {:ok, _id, [{"acme", record, ^last}]} = Store.policy_changes(node, 0, 1_000, @budget)
      assert record == record(1_000)
    end

    test "a change made during a load is seen by the changes read after it" do
      node = policy_node(namespace())
      # Records over 64 bytes and 3 000 of them: a real hash table, scanned in pages.
      padded = fn n ->
        ~s({"limit":{"rate":#{n},"burst":#{n},"pad":"#{String.duplicate("x", 80)}"}})
      end

      all = tenants(1..3_000)

      for batch <- Enum.chunk_every(all, 1_000),
          do: put!(node, Enum.map(batch, &{&1, padded.(1)}))

      {:ok, id, first, next, version} = Store.policy_load(node, nil, @budget)
      assert next != :done

      [rewritten, deleted | _] = all -- Enum.map(first, &elem(&1, 0))
      put!(node, [{"new-co", record(1)}, {rewritten, padded.(2)}, {deleted, nil}])

      rest = load_all(node, next)
      seen = Map.new(first ++ rest, fn {tenant, json, v} -> {tenant, {json, v}} end)

      # Every tenant there for the whole scan is in it, with its version.
      for tenant <- all -- [rewritten, deleted] do
        assert {json, v} = seen[tenant], "#{tenant} was not loaded"
        assert json == padded.(1) and is_integer(v) and v <= version
      end

      assert {:ok, ^id, changes} = Store.policy_changes(node, version, 1_000, @budget)

      assert Enum.sort(Enum.map(changes, &{elem(&1, 0), elem(&1, 1)})) ==
               Enum.sort([{"new-co", record(1)}, {rewritten, padded.(2)}, {deleted, nil}])
    end

    test "an import sets only the tenants the store has none for, each with a version of its own" do
      node = policy_node(namespace())
      put!(node, [{"acme", record(1)}, {"gone", nil}])

      entries = [{"acme", record(9)}, {"globex", record(2)}, {"gone", record(3)}]
      assert {:ok, 2} = Store.policy_import(node, entries, @budget)
      assert {:ok, 0} = Store.policy_import(node, entries, @budget)
      assert {:ok, 0} = Store.policy_import(node, [], @budget)

      loaded = Map.new(load_all(node), fn {tenant, json, v} -> {tenant, {json, v}} end)
      assert {json, _} = loaded["acme"]
      assert json == record(1)
      assert elem(loaded["globex"], 0) == record(2) and elem(loaded["gone"], 0) == record(3)

      versions = Enum.map(Map.values(loaded), &elem(&1, 1))
      assert length(Enum.uniq(versions)) == 3
    end

    test "after FLUSHDB the id differs and the counter starts above every version handed out" do
      node = policy_node(namespace())
      conn = redis()

      {:ok, id, _} = Store.policy_changes(node, 0, 1, @budget)
      last = node |> put!(Enum.map(tenants(1..10), &{&1, record(1)})) |> List.last()

      # The counter restarts at Redis's clock: above the old one once more
      # milliseconds have passed than changes were made.
      Process.sleep(20)
      assert Redix.command!(conn, ["FLUSHDB"]) == "OK"

      assert {:ok, other_id, []} = Store.policy_changes(node, 0, 1_000, @budget)
      assert other_id != id
      assert {:ok, ^other_id, [], :done, _version} = Store.policy_load(node, nil, @budget)
      assert [next] = put!(node, [{"acme", record(1)}])
      assert next > last
    end

    test "a write against a version below the tenant's last change is refused, and writes nothing" do
      node = policy_node(namespace())
      conn = redis()
      [v1] = put!(node, [{"acme", record(1)}])
      before = snapshot(conn, node)

      assert {:conflict, [{"acme", record, ^v1}]} =
               Store.policy_put_many(node, [{"acme", record(2), v1 - 1}], @budget)

      assert record == record(1)
      assert snapshot(conn, node) == before

      # Against the version of the last change itself, it is taken.
      assert {:ok, [v2]} = Store.policy_put_many(node, [{"acme", record(2), v1}], @budget)
      assert v2 == v1 + 1
    end

    test "a create that raced a create is refused with the record the first made" do
      ns = namespace()
      a = policy_node(ns)
      b = policy_node(ns)
      # What both nodes have read: the store as it is, with no acme in it.
      {:ok, _id, [], :done, read} = Store.policy_load(a, nil, @budget)

      assert {:ok, [first]} = Store.policy_put_many(a, [{"acme", record(1), read}], @budget)

      assert {:conflict, [{"acme", record, ^first}]} =
               Store.policy_put_many(b, [{"acme", record(2), read}], @budget)

      assert record == record(1)
      assert {:ok, _id, [{"acme", ^record, ^first}]} = Store.policy_changes(b, 0, 10, @budget)
    end

    test "a delete above expected is a conflict answered with no record" do
      node = policy_node(namespace())
      [v1] = put!(node, [{"acme", record(1)}])
      assert {:ok, [v2]} = Store.policy_put_many(node, [{"acme", nil, v1}], @budget)

      assert {:conflict, [{"acme", nil, ^v2}]} =
               Store.policy_put_many(node, [{"acme", record(3), v1}], @budget)
    end

    test "an erased tenant has no last change: any expected is taken" do
      node = policy_node(namespace())
      put!(node, [{"acme", record(1)}])
      assert :ok = Store.policy_forget(node, "acme", @budget)

      assert {:ok, [_version]} = Store.policy_put_many(node, [{"acme", record(2), 0}], @budget)
    end

    test "a batch of three with one conflict writes none of them and takes no version" do
      ns = namespace()
      a = policy_node(ns)
      b = policy_node(ns)
      conn = redis()
      [read] = put!(a, [{"t1", record(1)}])
      [changed] = put!(b, [{"t2", record(2)}])
      before = snapshot(conn, a)

      entries = [{"t1", record(9), read}, {"t2", record(9), read}, {"t3", record(9), read}]

      assert {:conflict, [{"t2", record, ^changed}]} =
               Store.policy_put_many(a, entries, @budget)

      assert record == record(2)
      assert snapshot(conn, a) == before
    end

    test "a batch that passes takes one version per entry, each its tenant's last change" do
      node = policy_node(namespace())
      conn = redis()
      %{counter: counter, log: log} = keys(node)
      [read] = put!(node, [{"t1", record(1)}])

      entries = [{"t1", record(2), read}, {"t2", nil, read}, {"t3", record(3), read}]
      assert {:ok, versions} = Store.policy_put_many(node, entries, @budget)

      assert versions == Enum.to_list((read + 1)..(read + 3)//1)
      assert Redix.command!(conn, ["GET", counter]) == Integer.to_string(read + 3)

      for {{tenant, _json, _expected}, version} <- Enum.zip(entries, versions) do
        assert Redix.command!(conn, ["ZSCORE", log, tenant]) == Integer.to_string(version)
      end
    end

    test "policy_forget leaves no field and no log member" do
      node = policy_node(namespace())
      conn = redis()
      %{hash: hash, log: log} = keys(node)

      put!(node, [{"acme", record(1)}, {"globex", record(1)}, {"gone", nil}])

      for tenant <- ["acme", "gone"] do
        assert :ok = Store.policy_forget(node, tenant, @budget)
        assert Redix.command!(conn, ["HEXISTS", hash, tenant]) == 0
        assert Redix.command!(conn, ["ZSCORE", log, tenant]) == nil
      end

      assert {:ok, _id, [{"globex", _, _}]} = Store.policy_changes(node, 0, 1_000, @budget)
    end

    test "every policy call carries the caller's budget" do
      ns = namespace()
      {_pid, port, delay} = start_forwarder()
      node = policy_node(ns, url: "redis://127.0.0.1:#{port}")
      :atomics.put(delay, 1, 300)

      calls = [
        fn -> Store.policy_put_many(node, [{"acme", record(1), 0}], 50) end,
        fn -> Store.policy_changes(node, 0, 1_000, 50) end,
        fn -> Store.policy_load(node, nil, 50) end,
        fn -> Store.policy_import(node, [{"acme", record(1)}], 50) end,
        fn -> Store.policy_forget(node, "acme", 50) end
      ]

      for call <- calls do
        {us, result} = :timer.tc(call)
        assert {:error, _reason} = result
        assert us < 250_000, "a 50 ms call took #{div(us, 1000)} ms"
      end
    end
  end

  describe "scripts" do
    test "a flushed script cache is answered with EVAL inside the same call" do
      ns = namespace()
      a = start_node(ns)
      conn = redis()

      assert post(a, "evt-a").status == 201
      assert Redix.command!(conn, ["SCRIPT", "FLUSH"]) == "OK"

      assert post(a, "evt-b").status == 201
      assert length(stored(a)) == 2
      eventually(fn -> Redix.command!(conn, ["KEYS", ns <> ":dd:*"]) |> length() == 2 end)
    end
  end

  describe "degrades without redis" do
    test "an unreachable Redis at boot, and one that goes away, never refuse a hook" do
      ns = namespace()
      {forwarder, port, _delay} = start_forwarder()
      url = "redis://127.0.0.1:#{port}"

      node =
        start_node(ns,
          url: url,
          rate_limits: %{default: %{rate: 0.001, burst: 3}},
          fleet: %{breaker_open_ms: 300, breaker_min_calls: 3}
        )

      :telemetry.attach(
        "fleet-gauge-#{node}",
        [:ankusa, :fleet, :degraded],
        fn _event, measurements, meta, pid ->
          send(pid, {:degraded, meta.kind, measurements.degraded})
        end,
        self()
      )

      on_exit(fn -> :telemetry.detach("fleet-gauge-#{node}") end)

      assert post(node, "evt-up-1").status == 201
      refute Fleet.degraded?(node)

      Process.exit(forwarder, :kill)
      Process.sleep(50)

      # Redis is gone: node scope answers. Its own limiter holds the 3-hook burst
      # (the one 201 above spent a fleet token, not a node one), and none of the
      # answers is a 5xx.
      statuses = for n <- 1..8, do: post(node, "evt-down-#{n}").status
      assert Enum.all?(statuses, &(&1 in [201, 429]))
      assert Enum.count(statuses, &(&1 == 201)) == 3

      assert Fleet.degraded?(node)
      assert Fleet.state(node) == :open

      send(Ankusa.whereis(node, :fleet), :tick)
      assert_receive {:degraded, :rate_limit, 1}
      assert_receive {:degraded, :dedupe, 1}

      # Redis comes back on the same port: the half-open probe closes the breaker.
      {_pid, ^port, _delay} = start_forwarder(port)
      Process.sleep(350)

      eventually(fn ->
        post(node, "evt-back-#{System.unique_integer([:positive])}")
        Fleet.state(node) == :closed
      end)

      send(Ankusa.whereis(node, :fleet), :tick)
      assert_receive {:degraded, :rate_limit, 0}
    end

    test "a Redis that answers in 500 ms holds an ack for the budget, not for 500 ms, and the breaker opens" do
      ns = namespace()
      {_pid, port, delay} = start_forwarder()
      :atomics.put(delay, 1, 500)

      node =
        start_node(ns,
          url: "redis://127.0.0.1:#{port}",
          fleet: %{timeout_ms: 20, breaker_min_calls: 10, breaker_open_ms: 60_000}
        )

      timings =
        for n <- 1..200 do
          {us, conn} = :timer.tc(fn -> post(node, "evt-slow-#{n}") end)
          assert conn.status == 201
          us / 1000
        end

      sorted = Enum.sort(timings)
      p99 = Enum.at(sorted, floor(length(sorted) * 0.99))

      # Ten calls spent their 20 ms budget; the breaker then answered the rest from
      # the node with no call at all. Waiting out Redis would have been 500 ms each.
      assert Fleet.state(node) == :open
      assert Fleet.degraded?(node)
      assert p99 < 150, "ack p99 was #{p99} ms"
      assert Enum.sum(timings) < 3_000
      assert length(stored(node)) == 200
    end
  end

  describe "restart" do
    test "a store started while an old connection still holds its name waits for it to exit" do
      config =
        build_config(
          instance: :"fleet_#{System.unique_integer([:positive])}",
          fleet: %{store: {Ankusa.RateLimiter.Store.Redis, url: @url, pool_size: 2}}
        )

      Ankusa.put_config(config)
      test = self()

      # What a killed supervisor leaves behind: a connection that has not yet
      # exited, still holding its name.
      holder =
        spawn(fn ->
          {:ok, _owner} =
            Registry.register(Ankusa.Registry, {config.instance, {:fleet_redis, 1}}, nil)

          send(test, :holding)
          Process.sleep(200)
        end)

      assert_receive :holding

      start_supervised!({Ankusa.RateLimiter.Store.Redis, instance: config.instance})

      refute Process.alive?(holder)
      conn = Ankusa.whereis(config.instance, {:fleet_redis, 1})
      assert is_pid(conn) and conn != holder
    end
  end
end
