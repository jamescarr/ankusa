defmodule AnkusaConsole.Api.RoutesTest do
  # Every operation of the route-management API against the real fleet. Each
  # test makes up its own route ids and tenant, and deletes what it made; the IP
  # rules are written back exactly as they were read.
  use AnkusaConsole.FleetCase, async: false

  alias AnkusaConsole.Api.{Error, Routes}
  alias AnkusaConsole.{Config, Credential}

  @client_ip "203.0.113.7"

  defp node!(label), do: Enum.find(Config.get().nodes, &(&1.label == label))

  defp cred(:service), do: Credential.service(token(:service))
  defp cred(name), do: Credential.operator(token(name))

  # A route id of the test's own, deleted from both nodes when the test ends,
  # whatever happened to its assertions.
  defp route_id(prefix) do
    id = fresh(prefix)

    on_exit(fn ->
      for node <- [:a, :b], do: routes(node, :alice, :delete, "/admin/routes/#{id}")
    end)

    id
  end

  defp all_ids(node, cred, cursor \\ nil, acc \\ []) do
    {:ok, %{status: 200, body: %{"routes" => routes, "next_cursor" => next}}} =
      Routes.list_routes(node, cred, limit: 200, cursor: cursor)

    acc = acc ++ Enum.map(routes, & &1["id"])
    if next, do: all_ids(node, cred, next, acc), else: acc
  end

  setup do
    %{a: node!("a"), b: node!("b"), alice: cred(:alice), tenant: fresh("api")}
  end

  test "health, and a route's life, on both nodes", %{alice: alice, tenant: tenant} = ctx do
    for node <- [ctx.a, ctx.b] do
      id = route_id("api-route")
      path = "/webhooks/#{tenant}/#{id}"
      request = %{method: "POST", path: path, ip: @client_ip}

      assert {:ok, %{status: 200, body: %{"status" => "ok", "routes" => count}}} =
               Routes.get_routes_health(node, cred(:service))

      assert is_integer(count)

      assert {:ok, %{status: 200, body: %{"id" => ^id, "tenant_id" => ^tenant} = created}} =
               Routes.replace_route(node, alice, id, %{tenant_id: tenant, path: path})

      assert created["enabled"] == true
      assert {:ok, %{status: 200, body: ^created}} = Routes.get_route(node, alice, id)

      assert {:ok, %{body: %{"decision" => "allow", "reason" => "matched", "route_id" => ^id}}} =
               Routes.test_route(node, alice, request)

      assert {:ok, %{status: 200, body: %{"enabled" => false}}} =
               Routes.update_route(node, alice, id, %{enabled: false})

      assert {:ok, %{body: %{"decision" => "deny", "reason" => "no_route"}}} =
               Routes.test_route(node, alice, request)

      assert id in all_ids(node, alice)

      assert {:ok, %{status: 200, body: %{"routes" => [%{"id" => ^id}], "next_cursor" => nil}}} =
               Routes.list_tenant_routes(node, alice, tenant)

      assert {:ok, %{status: 204, body: nil}} = Routes.delete_route(node, alice, id)

      assert {:error, %Error{kind: :not_found, code: "not_found"}} =
               Routes.get_route(node, alice, id)

      assert {:error, %Error{kind: :not_found, code: "not_found"}} =
               Routes.delete_route(node, alice, id)
    end
  end

  @tag :global
  test "the IP rules read, and written back as they were", %{alice: alice} = ctx do
    for node <- [ctx.a, ctx.b] do
      assert {:ok, %{status: 200, body: %{"default" => _, "rules" => rules} = found}} =
               Routes.get_ip_rules(node, alice)

      assert is_list(rules)
      assert {:ok, %{status: 200, body: ^found}} = Routes.put_ip_rules(node, alice, found)

      assert {:error, %Error{kind: :invalid, code: "invalid_ip_rules", field: "rules"}} =
               Routes.put_ip_rules(node, alice, %{default: "allow"})

      assert {:ok, %{body: ^found}} = Routes.get_ip_rules(node, alice)
    end
  end

  test "a node's refusals keep its words", %{a: a, alice: alice, tenant: tenant} do
    first = route_id("api-first")
    second = route_id("api-second")
    path = "/webhooks/#{tenant}/#{first}"

    assert {:error, %Error{kind: :invalid, code: "invalid_route", field: "path", message: m}} =
             Routes.replace_route(a, alice, first, %{tenant_id: tenant, path: "no-slash"})

    assert is_binary(m)

    assert {:ok, %{status: 200}} =
             Routes.replace_route(a, alice, first, %{tenant_id: tenant, path: path})

    assert {:error, %Error{kind: :conflict, code: "duplicate_route", conflicting_id: ^first}} =
             Routes.replace_route(a, alice, second, %{tenant_id: tenant, path: path})

    assert {:error, %Error{kind: :invalid, code: "invalid_query", field: "limit"}} =
             Routes.list_routes(a, alice, limit: "x")

    assert {:error, %Error{kind: :forbidden, scope: "routes:write"}} =
             Routes.replace_route(a, cred(:bob), second, %{tenant_id: tenant, path: path})

    assert {:error, %Error{kind: :unauthorized}} =
             Routes.get_ip_rules(a, Credential.operator("not-a-token"))
  end

  test "a bad route id or tenant is refused without a request", %{alice: alice} do
    parent = self()

    stub =
      stub_node(fn _conn ->
        send(parent, :asked)
        {200, %{}}
      end)

    node = %{label: "stub", scheme: "http", host: "127.0.0.1", port: 1, routes_port: stub.port}

    for id <- ["Bad_ID", "", "-a", "a-", String.duplicate("a", 65), nil] do
      for result <- [
            Routes.get_route(node, alice, id),
            Routes.replace_route(node, alice, id, %{}),
            Routes.update_route(node, alice, id, %{}),
            Routes.delete_route(node, alice, id)
          ] do
        assert {:error, %Error{kind: :invalid, code: "invalid_route", field: "id", status: nil}} =
                 result
      end
    end

    assert {:error, %Error{kind: :invalid, code: "invalid_tenant", status: nil}} =
             Routes.list_tenant_routes(node, alice, "no/such")

    refute_received :asked

    assert {:ok, %{status: 200}} = Routes.get_route(node, alice, String.duplicate("a", 64))
    assert_received :asked
  end

  test "operations/0 names every operation function, and only those" do
    names = for {name, _method, _path} <- Routes.operations(), do: name
    assert length(names) == 10

    exported =
      for {name, _arity} <- Routes.__info__(:functions), name != :operations, uniq: true, do: name

    assert Enum.sort(names) == Enum.sort(exported)
  end
end
