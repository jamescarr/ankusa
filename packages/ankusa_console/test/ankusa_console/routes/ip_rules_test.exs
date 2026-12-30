defmodule AnkusaConsole.Routes.IpRulesTest do
  # The fleet's global IP rules and the dry run: the forms checked before
  # anything is sent; the reads, writes and dry runs over stub nodes passed as
  # `:targets` (lists that differ, a node that fails, a body the route does not
  # give), and against the test fleet, whose rules are put back.
  use AnkusaConsole.FleetCase, async: false

  alias AnkusaConsole.Api.Error
  alias AnkusaConsole.{Credential, Fleet}
  alias AnkusaConsole.Fleet.Node
  alias AnkusaConsole.Fleet.Targets.Group
  alias AnkusaConsole.Routes.IpRules

  @cred Credential.operator("stub-token")

  @rules %{
    "default" => "allow",
    "rules" => [
      %{"action" => "deny", "cidr" => "203.0.113.0/28"},
      %{"action" => "allow", "cidr" => "203.0.113.0/24"}
    ]
  }

  defp node(id, port),
    do: %Node{id: id, label: id, scheme: "http", host: "127.0.0.1", port: port, routes_port: port}

  # A stub node that records every request (method, path and body) and
  # answers as `answer` says.
  defp recorded(id, answer) do
    {:ok, log} = Agent.start_link(fn -> [] end)

    %{port: port} =
      stub_node(fn conn ->
        request_id = conn |> Plug.Conn.get_req_header("x-request-id") |> List.first()
        Agent.update(log, &[{conn.method, conn.request_path, conn.assigns.body, request_id} | &1])
        answer.(conn)
      end)

    {node(id, port), fn -> log |> Agent.get(& &1) |> Enum.reverse() end}
  end

  defp rules_node(id, rules), do: recorded(id, fn _conn -> {200, rules} end)

  describe "validate/1" do
    test "the form's rules in position order, trimmed, as a node takes them" do
      params = %{
        "default" => "deny",
        "rules" => %{
          "1" => %{"action" => "allow", "cidr" => " 2001:db8::/32 "},
          "0" => %{"action" => "deny", "cidr" => "10.1.2.3"},
          "10" => %{"action" => "allow", "cidr" => "0.0.0.0/0"}
        }
      }

      assert IpRules.validate(params) ==
               {:ok,
                %{
                  "default" => "deny",
                  "rules" => [
                    %{"action" => "deny", "cidr" => "10.1.2.3"},
                    %{"action" => "allow", "cidr" => "2001:db8::/32"},
                    %{"action" => "allow", "cidr" => "0.0.0.0/0"}
                  ]
                }}

      assert IpRules.validate(%{"default" => "allow"}) ==
               {:ok, %{"default" => "allow", "rules" => []}}
    end

    test "each refusal is named by its field and position" do
      params = %{
        "default" => "maybe",
        "rules" => [
          %{"action" => "deny", "cidr" => ""},
          %{"action" => "block", "cidr" => "10.0.0.0/33"},
          %{"action" => "allow", "cidr" => "2001:db8::/129"},
          %{"action" => "allow", "cidr" => "not-a-cidr"},
          %{"action" => "allow", "cidr" => "10.0.0.0/8"}
        ]
      }

      assert {:error, errors} = IpRules.validate(params)

      assert errors == %{
               "default" => "Choose allow or deny.",
               "rules.0.cidr" => "Required: an IPv4 or IPv6 network, like 203.0.113.0/24.",
               "rules.1.action" => "Choose allow or deny.",
               "rules.1.cidr" =>
                 "Not an IPv4 or IPv6 network, like 203.0.113.0/24 or 2001:db8::/32.",
               "rules.2.cidr" =>
                 "Not an IPv4 or IPv6 network, like 203.0.113.0/24 or 2001:db8::/32.",
               "rules.3.cidr" =>
                 "Not an IPv4 or IPv6 network, like 203.0.113.0/24 or 2001:db8::/32."
             }
    end
  end

  describe "validate_request/1" do
    test "a method upcased, a path and an address, trimmed" do
      assert IpRules.validate_request(%{
               "method" => " post ",
               "path" => " /webhooks/acme/orders",
               "ip" => "::1"
             }) ==
               {:ok, %{"method" => "POST", "path" => "/webhooks/acme/orders", "ip" => "::1"}}
    end

    test "what is missing or malformed, by field" do
      assert IpRules.validate_request(%{
               "method" => "",
               "path" => "webhooks",
               "ip" => "1.2.3.400"
             }) ==
               {:error,
                %{
                  "method" => "Required.",
                  "path" => "A request path starts with /.",
                  "ip" => "Must be an IPv4 or IPv6 address."
                }}

      assert {:error, %{"method" => "An HTTP method is capital letters only."}} =
               IpRules.validate_request(%{"method" => "GE T", "path" => "/", "ip" => "10.0.0.1"})
    end
  end

  describe "read/2 over stub nodes" do
    test "the same list on two nodes is in sync, compared without what is not a rule" do
      {a, _} = rules_node("a", @rules)
      {b, _} = rules_node("b", Map.put(@rules, "extra", true))

      reading =
        IpRules.read(@cred, targets: [%Group{nodes: [a]}, %Group{nodes: [b]}], statuses: %{})

      assert reading.rules == @rules
      assert reading.convergence.status == :in_sync
      assert reading.asked == ["a", "b"]
      assert reading.failed == []
    end

    test "two lists are drifted, each with its nodes; a group of two is read once" do
      {a, log_a} = rules_node("a", @rules)
      {b, log_b} = rules_node("b", @rules)
      {c, log_c} = rules_node("c", %{"default" => "deny", "rules" => []})

      reading =
        IpRules.read(@cred,
          targets: [%Group{nodes: [a, b]}, %Group{nodes: [c]}],
          statuses: %{}
        )

      assert reading.convergence.status == :drifted

      assert Enum.map(reading.convergence.values, & &1.nodes) == [["a", "b"], ["c"]]
      assert [%{group: ["a", "b"], through: "a"}, %{group: ["c"], through: "c"}] = reading.nodes
      assert length(log_a.()) == 1
      assert log_b.() == []
      assert [{"GET", "/admin/ip-rules", _, _}] = log_c.()
    end

    test "a node that fails or answers what the route does not give is unknown and named" do
      {a, _} = rules_node("a", @rules)
      {b, _} = recorded("b", fn _conn -> {503, %{"error" => "store_unavailable"}} end)
      {c, _} = rules_node("c", %{"default" => "allow"})

      reading =
        IpRules.read(@cred,
          targets: Enum.map([a, b, c], &%Group{nodes: [&1]}),
          statuses: %{}
        )

      assert reading.rules == @rules
      assert reading.convergence.status == :unknown

      assert [{"b", %Error{kind: :unavailable}}, {"c", %Error{kind: :unexpected}}] =
               reading.failed
    end
  end

  describe "put/3 over stub nodes" do
    test "the list once per group, under one request id; a refusal keeps the node's words" do
      {a, log_a} = rules_node("a", @rules)
      {b, log_b} = rules_node("b", @rules)

      {c, _} =
        recorded("c", fn _conn ->
          {400, %{"error" => "invalid_ip_rules", "field" => "rules", "message" => "rule 0: no"}}
        end)

      result =
        IpRules.put(@cred, @rules,
          targets: [%Group{nodes: [a, b]}, %Group{nodes: [c]}],
          statuses: %{}
        )

      assert result.status == :partial
      assert [{"PUT", "/admin/ip-rules", body, request_id}] = log_a.()
      assert JSON.decode!(body) == @rules
      assert request_id == result.request_id
      assert log_b.() == []

      assert [%{result: :applied, group: ["a", "b"]}, %{result: :failed, error: error}] =
               result.outcomes

      assert %Error{code: "invalid_ip_rules", message: "rule 0: no"} = error
    end
  end

  describe "dry_run/3 over stub nodes" do
    test "one row per node, the nodes of a shared group each asked; rows that differ are drifted" do
      allow = %{
        "decision" => "allow",
        "reason" => "matched",
        "route_id" => "orders",
        "ip_rule" => nil
      }

      {a, log_a} = recorded("a", fn _conn -> {200, allow} end)
      {b, log_b} = recorded("b", fn _conn -> {200, allow} end)

      {c, _} =
        recorded("c", fn _conn ->
          {200,
           %{"decision" => "deny", "reason" => "no_route", "route_id" => nil, "ip_rule" => nil}}
        end)

      request = %{"method" => "POST", "path" => "/webhooks/acme/orders", "ip" => "203.0.113.7"}

      run =
        IpRules.dry_run(@cred, request,
          targets: [%Group{nodes: [a, b]}, %Group{nodes: [c]}],
          statuses: %{}
        )

      assert Enum.map(run.rows, & &1.node_id) == ["a", "b", "c"]
      assert run.convergence.status == :drifted
      assert [{"POST", "/admin/routes/test", body, _}] = log_a.()
      assert JSON.decode!(body) == request
      assert length(log_b.()) == 1
    end

    test "a node that fails is a row of its own, and the rest still answer" do
      {a, _} =
        recorded("a", fn _conn ->
          {200,
           %{"decision" => "allow", "reason" => "matched", "route_id" => "r", "ip_rule" => nil}}
        end)

      {b, _} = recorded("b", fn _conn -> {200, %{"unexpected" => true}} end)

      run =
        IpRules.dry_run(@cred, %{"method" => "GET", "path" => "/", "ip" => "::1"},
          targets: [%Group{nodes: [a]}, %Group{nodes: [b]}],
          statuses: %{"b" => :healthy}
        )

      assert [%{node_id: "a", answer: {:ok, %{"reason" => "matched"}}}, %{node_id: "b"}] =
               run.rows

      assert [{"b", %Error{kind: :unexpected}}] = run.failed
      assert run.convergence.status == :unknown
    end
  end

  describe "against the fleet" do
    setup do
      eventually(
        fn ->
          Fleet.statuses() == %{"a" => :healthy, "b" => :healthy} and
            Enum.all?(Fleet.snapshots(), &match?(%{facts: %{}}, &1))
        end,
        30_000
      )

      originals =
        for node <- [:a, :b], do: {node, routes(node, :alice, :get, "/admin/ip-rules").body}

      on_exit(fn ->
        for {node, body} <- originals,
            do: routes(node, :alice, :put, "/admin/ip-rules", json: body)
      end)

      %{alice: Credential.operator(token(:alice))}
    end

    @tag :global
    test "a deny rule written to both nodes denies an address inside it and admits one outside",
         %{alice: alice} do
      assert %{status: :applied, outcomes: [_, _]} = IpRules.put(alice, @rules)

      assert %{convergence: %{status: :in_sync}, rules: @rules} = IpRules.read(alice)

      hook = fn ip ->
        IpRules.dry_run(alice, %{
          "method" => "POST",
          "path" => "/webhooks/#{fresh("ipr")}/orders",
          "ip" => ip
        })
      end

      denied = hook.("203.0.113.7")

      assert [
               %{node_id: "a", answer: {:ok, %{"reason" => "ip_denied", "ip_rule" => rule}}},
               %{node_id: "b", answer: {:ok, %{"reason" => "ip_denied", "ip_rule" => rule}}}
             ] = denied.rows

      assert rule == %{"action" => "deny", "cidr" => "203.0.113.0/28", "scope" => "global"}

      assert Enum.map(hook.("198.51.100.7").rows, fn %{answer: {:ok, a}} -> a["route_id"] end) ==
               ["orders", "orders"]

      bob = Credential.operator(token(:bob))
      assert %{status: :failed, outcomes: outcomes} = IpRules.put(bob, @rules)

      assert Enum.all?(
               outcomes,
               &match?(%{error: %Error{kind: :forbidden, scope: "routes:write"}}, &1)
             )
    end
  end
end
