defmodule AnkusaConsole.AuthTest do
  # Sign-in shares the application's five verification slots.
  use AnkusaConsole.FleetCase, async: false

  alias AnkusaConsole.{Auth, Credential}

  @scopes %{
    "/v1/audit" => "audit:read",
    "/v1/wal" => "metrics:read",
    "/v1/config" => "config:read",
    "/v1/replays" => "replays:read"
  }

  defp stub(id, fun) do
    %{host: host, port: port} = stub_node(fun)
    %{id: id, label: id, scheme: "http", host: host, port: port}
  end

  # A stub node that counts its requests by path.
  defp counted(id, fun) do
    {:ok, hits} = Agent.start_link(fn -> [] end)

    node =
      stub(id, fn conn ->
        Agent.update(hits, &[conn.request_path | &1])
        fun.(conn)
      end)

    {node, fn -> hits |> Agent.get(& &1) |> Enum.reverse() end}
  end

  defp operator_lacking(scope) do
    stub("lacks", fn conn ->
      if @scopes[conn.request_path] == scope,
        do: {403, %{error: "forbidden", scope: scope}},
        else: {200, %{}}
    end)
  end

  defp closed_port_node do
    {:ok, socket} = :gen_tcp.listen(0, ip: {127, 0, 0, 1})
    {:ok, port} = :inet.port(socket)
    :gen_tcp.close(socket)
    %{id: "closed", label: "closed", scheme: "http", host: "127.0.0.1", port: port}
  end

  describe "against the fleet" do
    test "an operator token and a read-only one sign in" do
      assert {:ok, %Credential{kind: :operator, token: "alice-operator-token"}} =
               Auth.verify(token(:alice))

      assert {:ok, %Credential{kind: :operator}} = Auth.verify(token(:bob))
    end

    test "a token limited to one tenant is refused, naming tenant:*" do
      assert {:error, :tenant_limited} = Auth.verify(token(:acme_only))
      assert Auth.message(:tenant_limited) =~ "tenant:*"
    end

    test "a token the fleet does not know is refused" do
      assert {:error, :invalid_token} = Auth.verify("not-a-token")
    end
  end

  describe "what the pollers show from their cache" do
    test "a token a node refuses one of the four is refused, naming the scope" do
      for scope <- Map.values(@scopes) do
        assert {:error, {:missing_scope, ^scope}} =
                 Auth.verify("t", nodes: [operator_lacking(scope)])

        assert Auth.message({:missing_scope, scope}) == "This token lacks #{scope}."
      end
    end

    test "a node without the role or the queue passes" do
      node =
        stub("roles", fn
          %{request_path: "/v1/rate-limits"} -> {409, %{error: "role_not_enabled", role: "edge"}}
          %{request_path: "/v1/replays"} -> {409, %{error: "role_not_enabled", role: "dispatch"}}
          %{request_path: "/v1/wal"} -> {409, %{error: "wal_disabled"}}
          _conn -> {200, %{}}
        end)

      assert {:ok, %Credential{kind: :operator}} = Auth.verify("t", nodes: [node])
    end
  end

  describe "the four sign-in routes" do
    test "a refused scope moves on to the next route" do
      {node, hits} =
        counted("next", fn
          %{request_path: "/v1/rate-limits"} ->
            {403, %{error: "forbidden", scope: "rate_limits:read"}}

          _conn ->
            {200, %{}}
        end)

      assert {:ok, _credential} = Auth.verify("t", nodes: [node])
      assert ["/v1/rate-limits", "/v1/dlq" | _scope_checks] = hits.()
    end

    test "four refused scopes are no read scope" do
      {node, hits} =
        counted("none", fn conn ->
          {403, %{error: "forbidden", scope: String.trim_leading(conn.request_path, "/v1/")}}
        end)

      assert {:error, :no_read_scope} = Auth.verify("t", nodes: [node])
      assert hits.() == ["/v1/rate-limits", "/v1/dlq", "/v1/replays", "/v1/quarantine"]
      assert Auth.message(:no_read_scope) =~ "rate_limits:read"
    end

    test "the probe is a tenant nobody has, and the first route asks for one row" do
      test = self()

      node =
        stub("probe", fn conn ->
          send(test, {:query, conn.request_path, conn.query_params})
          {401, %{error: "unauthenticated"}}
        end)

      assert {:error, :invalid_token} = Auth.verify("t", nodes: [node])

      assert_received {:query, "/v1/rate-limits",
                       %{"tenant" => "console-probe-" <> hex, "limit" => "1"}}

      assert hex =~ ~r/\A[0-9a-f]{16}\z/
    end
  end

  describe "the nodes asked" do
    test "at most three, one after another while none answers" do
      nodes = for n <- 1..5, do: counted("busy#{n}", fn _conn -> {503, %{}} end)

      assert {:error, :fleet_unreachable} = Auth.verify("t", nodes: Enum.map(nodes, &elem(&1, 0)))

      assert Enum.map(nodes, fn {_node, hits} -> length(hits.()) end) == [1, 1, 1, 0, 0]
      assert Auth.message(:fleet_unreachable) =~ "No node"
    end

    test "a node that never answers is passed over within the budget" do
      silent = stub_node(:silent)
      silent = %{id: "silent", scheme: "http", host: silent.host, port: silent.port}
      good = stub("good", fn _conn -> {200, %{}} end)

      {micros, result} = :timer.tc(fn -> Auth.verify("t", nodes: [silent, good]) end)

      assert {:ok, _credential} = result
      assert micros < 4_000_000
    end

    test "a closed port is no answer" do
      assert {:error, :fleet_unreachable} = Auth.verify("t", nodes: [closed_port_node()])
    end

    test "a token that is not one header value is refused without a request" do
      {node, hits} = counted("never", fn _conn -> {200, %{}} end)

      for bad <- ["", "two words", "line\nbreak", String.duplicate("a", 4097), nil] do
        assert {:error, :invalid_token} = Auth.verify(bad, nodes: [node])
      end

      assert hits.() == []
    end
  end

  test "a sixth verification while five run is throttled" do
    slow =
      stub("slow", fn _conn ->
        Process.sleep(500)
        {200, %{}}
      end)

    running = for _ <- 1..5, do: Task.async(fn -> Auth.verify("t", nodes: [slow]) end)
    Process.sleep(200)

    assert {:error, :throttled} = Auth.verify("t", nodes: [slow])
    assert Enum.all?(Task.await_many(running, 15_000), &match?({:ok, _}, &1))
    assert {:ok, _credential} = Auth.verify("t", nodes: [stub("fast", fn _ -> {200, %{}} end)])
  end
end
