defmodule AnkusaConsole.ApiTest do
  # One request and its answer, every kind of it, from stub nodes: nothing here
  # needs the fleet or changes the application's environment.
  use AnkusaConsole.FleetCase, async: true

  import ExUnit.CaptureLog

  alias AnkusaConsole.{Api, Config, Credential}
  alias AnkusaConsole.Api.Error

  @token "op-secret-token"

  # How long a test waits for something it is told of: a safety net, never
  # what is measured.
  @safety_ms 30_000

  defp node_ref(%{port: port}, extra \\ %{}),
    do: Map.merge(%{label: "stub", scheme: "http", host: "127.0.0.1", port: port}, extra)

  defp cred, do: Credential.operator(@token)

  defp answering(status, body, headers \\ []),
    do: stub_node(fn _conn -> {status, headers, body} end) |> node_ref()

  defp get(node, opts \\ []), do: Api.request(node, :admin, cred(), :get, "/v1/thing", opts)

  defp closed_port do
    {:ok, socket} = :gen_tcp.listen(0, ip: {127, 0, 0, 1})
    {:ok, port} = :inet.port(socket)
    :gen_tcp.close(socket)
    port
  end

  describe "what is sent" do
    setup do
      parent = self()

      stub =
        stub_node(fn conn ->
          send(
            parent,
            {:seen, conn.method, conn.request_path, conn.query_string, Map.new(conn.req_headers),
             conn.assigns.body}
          )

          {200, %{ok: true}}
        end)

      %{node: node_ref(stub)}
    end

    test "the token, the request id, the JSON body, and only the query values that are set",
         %{node: node} do
      assert {:ok, %{status: 200, body: %{"ok" => true}}} =
               Api.request(node, :admin, cred(), :put, "/v1/x",
                 query: [tenant: "acme", cursor: nil, since: "", limit: 5],
                 json: %{rate: 1},
                 request_id: "console.abc"
               )

      assert_received {:seen, "PUT", "/v1/x", "tenant=acme&limit=5", headers, ~s({"rate":1})}
      assert headers["authorization"] == "Bearer " <> @token
      assert headers["x-request-id"] == "console.abc"
      assert headers["content-type"] == "application/json"
    end

    test "no authorization without a token, no request id unless given", %{node: node} do
      assert {:ok, _} = Api.request(node, :admin, Credential.service(nil), :get, "/health")
      assert_received {:seen, "GET", "/health", "", headers, ""}
      refute Map.has_key?(headers, "authorization")
      refute Map.has_key?(headers, "x-request-id")
    end

    test ":routes goes to the routes port; a node without one is not asked", %{node: node} do
      assert {:ok, _} =
               Api.request(
                 %{node | port: closed_port()} |> Map.put(:routes_port, node.port),
                 :routes,
                 cred(),
                 :get,
                 "/admin/routes"
               )

      assert_received {:seen, "GET", "/admin/routes", _, _, _}

      assert {:error, %Error{kind: :unreachable, reason: :no_routes_port} = error} =
               Api.request(node, :routes, cred(), :get, "/admin/routes")

      assert Error.not_sent?(error)
      refute_received {:seen, _, _, _, _, _}
    end
  end

  describe "a success" do
    test "a JSON object is decoded, a 204 is nil, raw: true keeps the text" do
      assert {:ok, %{status: 201, body: %{"a" => 1}}} = get(answering(201, %{a: 1}))
      assert {:ok, %{status: 204, body: nil}} = get(answering(204, nil))

      assert {:ok, %{status: 200, body: "ankusa_up 1\n"}} =
               get(answering(200, "ankusa_up 1\n"), raw: true)
    end

    test "a body that is not a JSON object is unexpected" do
      assert {:error, %Error{kind: :unexpected, status: 200, body: "not json"}} =
               get(answering(200, "not json"))

      assert {:error, %Error{kind: :unexpected, body: [1, 2]}} = get(answering(200, [1, 2]))
    end
  end

  describe "an error answer" do
    test "each status is its kind, with what the body says" do
      assert {:error, %Error{kind: :unauthorized, status: 401, node_id: "stub"}} =
               get(answering(401, %{error: "unauthenticated"}))

      assert {:error, %Error{kind: :forbidden, scope: "tenant:globex"}} =
               get(answering(403, %{error: "forbidden", scope: "tenant:globex"}))

      assert {:error, %Error{kind: :not_found, code: "rate_limit_not_found"}} =
               get(answering(404, %{error: "rate_limit_not_found"}))

      assert {:error,
              %Error{
                kind: :conflict,
                code: "source_has_deliveries",
                pending: 2,
                inflight: 1
              }} = get(answering(409, %{error: "source_has_deliveries", pending: 2, inflight: 1}))

      assert {:error, %Error{kind: :conflict, role: "dispatch"}} =
               get(answering(409, %{error: "role_not_enabled", role: "dispatch"}))

      assert {:error, %Error{kind: :conflict, tenants: ["acme"]}} =
               get(answering(409, %{error: "policy_conflict", tenants: ["acme"]}))

      assert {:error, %Error{kind: :conflict, conflicting_id: "orders"}} =
               get(answering(409, %{error: "duplicate_route", conflicting_id: "orders"}))

      assert {:error, %Error{kind: :conflict, max_routes: 1000}} =
               get(answering(409, %{error: "too_many_routes", max_routes: 1000}))

      assert {:error, %Error{kind: :invalid, code: "invalid_route", field: "path", message: "m"}} =
               get(answering(400, %{error: "invalid_route", field: "path", message: "m"}))

      assert {:error, %Error{kind: :invalid, code: "retry_exceeds_claim_expiry"}} =
               get(answering(422, %{error: "retry_exceeds_claim_expiry", message: "m"}))

      assert {:error, %Error{kind: :unavailable, code: "audit_backlog", retry_after_s: 60}} =
               get(answering(503, %{error: "audit_backlog"}, [{"retry-after", "60"}]))

      assert {:error, %Error{kind: :unavailable, code: nil, status: 500}} =
               get(answering(500, "boom"))

      assert {:error, %Error{kind: :unexpected, status: 418}} = get(answering(418, %{}))
    end

    test "a redirect is not followed: one request, unexpected" do
      parent = self()

      stub =
        stub_node(fn conn ->
          send(parent, {:hit, conn.request_path})
          {302, [{"location", "/elsewhere"}], nil}
        end)

      assert {:error, %Error{kind: :unexpected, status: 302}} = get(node_ref(stub))
      assert_received {:hit, "/v1/thing"}
      refute_received {:hit, "/elsewhere"}
    end
  end

  describe "no answer" do
    test "a closed port is unreachable and provably not sent" do
      node = node_ref(%{port: closed_port()})

      assert {:error, %Error{kind: :unreachable, reason: :econnrefused} = error} = get(node)
      assert Error.not_sent?(error)
      assert Error.message(error) == "stub did not answer."
    end

    test "a node that never answers is unreachable by the deadline, and may have the request" do
      node = :silent |> stub_node() |> node_ref()
      started = System.monotonic_time(:millisecond)

      assert {:error, %Error{kind: :unreachable} = error} = get(node, timeout_ms: 200)
      assert System.monotonic_time(:millisecond) - started < 1_500
      refute Error.not_sent?(error)
    end

    test "no connection free within 2 s is unreachable and provably not sent" do
      # A node's pool holds 50 connections: hold all of them on a node that
      # never answers, and the next request waits for one past the 2 s limit.
      node = :silent |> stub_node(notify: self()) |> node_ref()
      port = node.port

      # The holders wait longer than the test may run: none of them gives its
      # connection back before it is stopped, at the end.
      holders =
        for _ <- 1..50, do: Task.async(fn -> get(node, timeout_ms: 120_000) end)

      # A connection is checked out of the pool before it is made, so once the
      # stub has accepted 50, every one of the pool's is held. This waits on
      # the stub's own count, however long a loaded runner takes to open them.
      assert_receive {:stub_accepted, ^port, 50, _peer}, @safety_ms

      assert {:error, %Error{kind: :unreachable, reason: :pool_timeout} = error} =
               get(node, timeout_ms: 4_000)

      assert Error.not_sent?(error)

      # And nothing reached the stub: it accepts in the order connections are
      # made, so a connection of the refused request would have made this
      # one the 52nd.
      {:ok, sentinel} = :gen_tcp.connect({127, 0, 0, 1}, port, [:binary, active: false])
      {:ok, {_address, sentinel_port}} = :inet.sockname(sentinel)
      assert_receive {:stub_accepted, ^port, count, {_peer, ^sentinel_port}}, @safety_ms
      assert count == 51

      :gen_tcp.close(sentinel)
      Enum.each(holders, &Task.shutdown(&1, :brutal_kill))
    end

    test "an https node goes through the TLS pool" do
      stub = stub_node(fn _conn -> {200, %{}} end)

      # The plain stub logs the TLS handshake it cannot read.
      capture_log(fn ->
        assert {:error, %Error{kind: :unreachable}} = get(node_ref(stub, %{scheme: "https"}))
      end)
    end

    test "inspect/1 of the error does not show the token" do
      assert {:error, error} = get(node_ref(%{port: closed_port()}))
      refute inspect(error) =~ @token
    end
  end

  describe "pools/1" do
    test "a 2 s connect timeout on both; the CA bundle on the TLS pool only" do
      config = %{Config.get() | cacertfile: "/etc/ssl/ca.pem"}

      assert [{Finch, plain}, {Finch, tls}] = Api.pools(config)
      assert plain[:name] == AnkusaConsole.Finch
      assert tls[:name] == AnkusaConsole.Finch.TLS

      transport = &get_in(&1, [:pools, :default, :conn_opts, :transport_opts])
      assert transport.(plain) == [timeout: 2_000]
      assert transport.(tls) == [timeout: 2_000, cacertfile: "/etc/ssl/ca.pem"]

      assert [{Finch, _}, {Finch, tls}] = Api.pools(%{config | cacertfile: nil})
      assert transport.(tls) == [timeout: 2_000]
    end
  end
end
