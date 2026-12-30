defmodule AnkusaConsole.FleetTest do
  # The fleet answers as the plan's Contracts say: what every later test and
  # drill case is built on.
  use AnkusaConsole.FleetCase, async: false

  require Record

  alias Gnat.Jetstream.API.Stream

  Record.defrecordp(
    :kafka_message,
    Record.extract(:kafka_message, from_lib: "kafka_protocol/include/kpro_public.hrl")
  )

  @kafka [{~c"127.0.0.1", 19_192}]
  @seeded "SEEDED tenants=4 routes_a=4 routes_b=3 sources_a=2 sources_b=1 " <>
            "dead_letters=3 held=2 suspended=1"

  describe "the nodes" do
    test "both run every role and are ready" do
      for node <- [:a, :b] do
        assert admin(node, :service, :get, "/health").body["roles"] == [
                 "dispatch",
                 "edge",
                 "storage"
               ]

        assert %{status: 200, body: %{"status" => "ready"} = ready} =
                 admin(node, nil, :get, "/ready")

        assert ready
               |> Map.drop(["status", "instance"])
               |> Map.values()
               |> Enum.all?(&(&1 == "ok"))
      end
    end

    test "route by tenant in the path, keep limits and sources per node and routes in memory" do
      for node <- [:a, :b] do
        config = admin(node, :service, :get, "/v1/config").body

        assert config["route_resolver"]["module"] == "Ankusa.RouteResolver.TenantPath"
        assert config["routes"]["enabled"] == true
        assert config["routes"]["store"]["module"] == "Ankusa.Routes.Store.ETS"
        assert config["source_store"]["module"] == "Ankusa.SourceStore.Persistent"
        assert config["rate_limits"]["overrides"] == "node"
        assert config["rate_limits"]["scope"] == "node"
      end

      sinks = fn node ->
        admin(node, :service, :get, "/v1/config").body["lifecycle"]["sinks"]
        |> Enum.map(
          &{&1["module"], &1["opts"]["subject"] || &1["opts"]["topic"] || &1["opts"]["channel"]}
        )
      end

      assert sinks.(:a) == [
               {"Ankusa.Sink.NATS", "console.lifecycle"},
               {"Ankusa.Sink.Kafka", "console.lifecycle"}
             ]

      assert sinks.(:b) == [{"Ankusa.Sink.Redis", "console.lifecycle"}]
    end

    test "the seed routes: four on node a, three on node b" do
      ids = fn node ->
        routes(node, :service, :get, "/admin/routes").body["routes"] |> Enum.map(& &1["id"])
      end

      assert ids.(:a) == ["acme-billing", "dead", "drift-demo", "orders"]
      assert ids.(:b) == ["acme-billing", "dead", "orders"]
      assert routes(:b, :service, :get, "/admin/routes/drift-demo").status == 404

      assert %{"enabled" => false, "tenant_id" => "acme", "source_id" => "acme.billing"} =
               routes(:a, :service, :get, "/admin/routes/acme-billing").body
    end

    test "a hook is admitted only through an enabled route" do
      tenant = fresh("hook")

      for node <- [:a, :b] do
        assert post_hook(node, tenant, "orders", %{n: 1}).status == 201
        assert post_hook(node, tenant, "plain", %{n: 1}).status == 404
      end
    end
  end

  describe "the tokens" do
    test "no token is unauthenticated, on both listeners" do
      assert %{status: 401, body: %{"error" => "unauthenticated"}} =
               admin(:a, nil, :get, "/v1/config")

      assert routes(:a, nil, :get, "/admin/routes").status == 401
    end

    test "the service token and bob read everything and write nothing" do
      tenant = fresh("ro")

      for token <- [:service, :bob], node <- [:a, :b] do
        assert admin(node, token, :get, "/v1/config").status == 200
        assert admin(node, token, :get, "/v1/audit", params: [limit: 1]).status == 200
        assert admin(node, token, :get, "/v1/dlq").status == 200
        assert routes(node, token, :get, "/admin/routes").status == 200

        assert %{status: 403, body: %{"scope" => "rate_limits:write"}} =
                 admin(node, token, :put, "/v1/tenants/#{tenant}/rate-limit",
                   json: %{rate: 1, burst: 1}
                 )
      end
    end

    test "alice writes" do
      tenant = fresh("rw")

      for node <- [:a, :b] do
        assert %{status: 200, body: %{"source" => "override"}} =
                 admin(node, :alice, :put, "/v1/tenants/#{tenant}/rate-limit",
                   json: %{rate: 5, burst: 10}
                 )

        assert admin(node, :alice, :delete, "/v1/tenants/#{tenant}/rate-limit").status == 204
      end
    end

    test "the acme token reads acme's limit and no other tenant's" do
      assert admin(:a, :acme_only, :get, "/v1/tenants/acme/rate-limit").status == 200

      assert %{status: 403, body: %{"scope" => "tenant:globex"}} =
               admin(:a, :acme_only, :get, "/v1/tenants/globex/rate-limit")

      assert %{status: 403, body: %{"scope" => "routes:read"}} =
               routes(:a, :acme_only, :get, "/admin/routes")
    end
  end

  describe "lifecycle events" do
    test "node a's reach the NATS subject, which a file-backed stream stores" do
      {:ok, conn} = Gnat.start_link(%{host: ~c"127.0.0.1", port: 4233})
      on_exit(fn -> if Process.alive?(conn), do: Gnat.stop(conn) end)

      assert {:ok, %{config: %{subjects: ["console.lifecycle"], storage: :file}}} =
               Stream.info(conn, "CONSOLE_LIFECYCLE")

      {:ok, _sid} = Gnat.sub(conn, self(), "console.lifecycle")
      suspend_until_seen(:a, &nats_message?/1)
    end

    test "node a's reach the Kafka topic" do
      {:ok, _} = Application.ensure_all_started(:brod)
      {:ok, from} = :brod.resolve_offset(@kafka, "console.lifecycle", 0)

      suspend_until_seen(:a, fn tenant ->
        {:ok, {_high_watermark, messages}} =
          :brod.fetch(@kafka, "console.lifecycle", 0, from)

        Enum.any?(messages, &(kafka_message(&1, :value) =~ tenant))
      end)
    end

    test "node b's reach the Redis channel" do
      {:ok, pubsub} = Redix.PubSub.start_link(host: "127.0.0.1", port: 6409)
      {:ok, ref} = Redix.PubSub.subscribe(pubsub, "console.lifecycle", self())
      assert_receive {:redix_pubsub, ^pubsub, ^ref, :subscribed, _}, 5_000

      suspend_until_seen(:b, &redis_message?(pubsub, ref, &1))
    end
  end

  describe "the seed" do
    test "reads back from both nodes as written, and may run again" do
      seed = Path.expand("../../dev/seed.exs", __DIR__)
      output = ExUnit.CaptureIO.capture_io(fn -> Code.eval_file(seed) end)

      assert output |> String.split("\n", trim: true) |> List.last() == @seeded
    end
  end

  describe "the helpers" do
    test "a stub node answers as its function says, in each shape" do
      %{url: url} =
        stub_node(fn conn ->
          case conn.request_path do
            "/json" -> {409, %{error: "policy_conflict", body: conn.assigns.body}}
            "/text" -> {503, [{"retry-after", "2"}], "busy"}
            "/conn" -> Plug.Conn.put_status(conn, 204)
            "/set" -> Plug.Conn.resp(conn, 201, "set")
            "/sent" -> Plug.Conn.send_resp(conn, 202, "sent")
          end
        end)

      json = Req.post!(url <> "/json", body: "hello", retry: false)
      assert json.status == 409
      assert json.body == %{"error" => "policy_conflict", "body" => "hello"}

      text = Req.get!(url <> "/text", retry: false)
      assert {text.status, text.body} == {503, "busy"}
      assert Req.Response.get_header(text, "retry-after") == ["2"]

      assert Req.get!(url <> "/conn", retry: false).status == 204
      set = Req.get!(url <> "/set", retry: false)
      assert {set.status, set.body} == {201, "set"}
      assert Req.get!(url <> "/sent", retry: false).body == "sent"
    end

    test "a silent stub node accepts and never answers" do
      %{url: url} = stub_node(:silent)

      assert {:error, %Req.TransportError{reason: :timeout}} =
               Req.get(url, retry: false, receive_timeout: 300)
    end

    test "a stub node stops with the process that started it" do
      for kind <- [fn _conn -> {200, "ok"} end, :silent] do
        %{port: port} = Task.await(Task.async(fn -> stub_node(kind) end))

        eventually(fn ->
          case :gen_tcp.connect(~c"127.0.0.1", port, [], 200) do
            {:ok, socket} -> :gen_tcp.close(socket) && false
            {:error, :econnrefused} -> true
            # A listener being closed may reset a connection it had queued.
            {:error, :econnreset} -> false
          end
        end)
      end
    end

    test "fresh ids are valid tenants and route ids, and differ" do
      a = fresh("t")
      assert a =~ ~r/\At-[0-9a-f]{12}\z/
      assert a != fresh("t")
    end

    test "eventually returns the first truthy value, or fails after its timeout" do
      counter = :counters.new(1, [])

      assert eventually(fn ->
               :counters.add(counter, 1, 1)
               :counters.get(counter, 1) >= 3 && :done
             end) == :done

      assert_raise ExUnit.AssertionError, ~r/within 100 ms/, fn ->
        eventually(fn -> false end, 100)
      end
    end

    test "token/1 takes a name, a token or none" do
      assert token(:alice) == "alice-operator-token"
      assert token("raw") == "raw"
      assert token(nil) == nil
      assert node_url(:b, :routes) == "http://127.0.0.1:4113"
    end
  end

  # The drill's rule: a node may drop a lifecycle delivery while its client
  # (re)connects, so the change is repeated on a fresh tenant once a second
  # until one event arrives, for 30 s at most. Each tenant is resumed after.
  defp suspend_until_seen(node, seen?) do
    deadline = System.monotonic_time(:millisecond) + 30_000
    suspend_until_seen(node, seen?, deadline)
  end

  defp suspend_until_seen(node, seen?, deadline) do
    tenant = fresh("lc")
    path = "/v1/tenants/#{tenant}/suspension"
    assert admin(node, :alice, :put, path, json: %{mode: "reject"}).status == 200
    found = wait_for(fn -> seen?.(tenant) end, System.monotonic_time(:millisecond) + 1_000)
    assert admin(node, :alice, :delete, path).status == 204

    cond do
      found ->
        tenant

      System.monotonic_time(:millisecond) > deadline ->
        flunk("no lifecycle event from #{node} in 30 s")

      true ->
        suspend_until_seen(node, seen?, deadline)
    end
  end

  defp wait_for(fun, deadline) do
    cond do
      fun.() ->
        true

      System.monotonic_time(:millisecond) > deadline ->
        false

      true ->
        Process.sleep(50)
        wait_for(fun, deadline)
    end
  end

  defp nats_message?(tenant) do
    receive do
      {:msg, %{body: body}} -> String.contains?(body, tenant) or nats_message?(tenant)
    after
      0 -> false
    end
  end

  defp redis_message?(pubsub, ref, tenant) do
    receive do
      {:redix_pubsub, ^pubsub, ^ref, :message, %{payload: payload}} ->
        String.contains?(payload, tenant) or redis_message?(pubsub, ref, tenant)
    after
      0 -> false
    end
  end
end
