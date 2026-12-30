defmodule AnkusaConsole.Routes.ChangesTest do
  # A route's writes: the editor's form checked before anything is sent, the
  # requests and the sentences against stub nodes passed as `:targets`, and
  # the writes against the test fleet under ids of their own, deleted again.
  use AnkusaConsole.FleetCase, async: false

  alias AnkusaConsole.Api.Error
  alias AnkusaConsole.{Credential, Fleet, Routes}
  alias AnkusaConsole.Fleet.{Facts, Node}
  alias AnkusaConsole.Fleet.Targets.Group
  alias AnkusaConsole.Routes.Changes

  @stub Credential.operator("stub-token")

  defp form(fields), do: Map.merge(Changes.params(nil), fields)

  defp errors(fields) do
    {:error, errors} = fields |> form() |> Changes.validate()
    errors
  end

  # A stub node that records every request (method, path, body, request id)
  # and answers as `answer` says.
  defp recorded(id, answer) do
    {:ok, log} = Agent.start_link(fn -> [] end)

    %{port: port} =
      stub_node(fn conn ->
        request_id = conn |> Plug.Conn.get_req_header("x-request-id") |> List.first()
        body = if conn.assigns.body in ["", nil], do: nil, else: JSON.decode!(conn.assigns.body)
        Agent.update(log, &[{conn.method, conn.request_path, body, request_id} | &1])
        answer.(conn)
      end)

    node = %Node{
      id: id,
      label: id,
      scheme: "http",
      host: "127.0.0.1",
      port: port,
      routes_port: port
    }

    {node, fn -> log |> Agent.get(& &1) |> Enum.reverse() end}
  end

  defp groups(nodes), do: Enum.map(nodes, &%Group{nodes: [&1]})
  defp opts(nodes), do: [targets: groups(nodes), statuses: %{}]

  defp route(id, fields \\ %{}) do
    Map.merge(
      %{
        "id" => id,
        "tenant_id" => "default",
        "source_id" => nil,
        "path" => "/webhooks/#{id}",
        "methods" => ["POST"],
        "enabled" => true,
        "ip_rules" => [],
        "metadata" => %{},
        "revision" => 1,
        "inserted_at" => "2026-12-30T10:00:00Z",
        "updated_at" => "2026-12-30T10:00:00Z"
      },
      fields
    )
  end

  describe "new_id/0" do
    test "is r and 12 lowercase base-32 characters, an id a node accepts" do
      for _ <- 1..50 do
        id = Changes.new_id()
        assert id =~ ~r/\Ar[a-z2-7]{12}\z/
        assert Routes.route_id(id) == {:ok, id}
      end
    end
  end

  describe "params/2 and validate/1" do
    test "a route's form gives its definition back, with its id" do
      route =
        route("stripe", %{
          "tenant_id" => "acme",
          "source_id" => "acme.billing",
          "methods" => ["POST", "PUT"],
          "enabled" => false,
          "ip_rules" => [%{"action" => "allow", "cidr" => "203.0.113.0/24"}],
          "metadata" => %{"owner" => "payments"}
        })

      assert Changes.validate(Changes.params(route)) ==
               {:ok, Map.put(Routes.definition(route), "id", "stripe")}
    end

    test "a new route's form takes the prefill; an empty form with a path has the defaults" do
      prefill = %{"tenant" => "acme", "source_id" => "plain", "path" => "/webhooks/acme/plain"}
      assert %{"tenant_id" => "acme", "source_id" => "plain"} = Changes.params(nil, prefill)

      assert Changes.validate(form(%{"path" => "/hooks/x"})) ==
               {:ok,
                %{
                  "tenant_id" => "default",
                  "source_id" => nil,
                  "path" => "/hooks/x",
                  "methods" => ["POST"],
                  "enabled" => true,
                  "ip_rules" => [],
                  "metadata" => %{}
                }}
    end

    test "methods are split on commas or spaces, upcased and kept once" do
      assert {:ok, %{"methods" => ["POST", "PUT"]}} =
               Changes.validate(form(%{"path" => "/x", "methods" => "post, put  POST"}))
    end

    test "each rule says what is wrong at its field" do
      assert errors(%{}) == %{"path" => "Required."}
      assert errors(%{"path" => "hooks"}) == %{"path" => "Must start with \"/\"."}
      assert errors(%{"path" => "/a?b"}) == %{"path" => "Must not contain \"?\" or \"#\"."}
      assert errors(%{"path" => "/a b"}) == %{"path" => "Must not contain whitespace."}

      assert %{"id" => "A route id is a lowercase slug" <> _} =
               errors(%{"path" => "/x", "id" => "Stripe"})

      assert errors(%{"path" => "/x", "tenant_id" => "a b"}) == %{
               "tenant_id" => "Must be 1 to 64 letters, digits, hyphens or underscores."
             }

      assert errors(%{"path" => "/x", "source_id" => "a/b"}) == %{
               "source_id" => "At most 256 characters, without whitespace or \"/\"."
             }

      assert errors(%{"path" => "/x", "methods" => "POST, P0ST"}) == %{
               "methods" => "Methods are letters only, separated by commas: POST, PUT."
             }

      assert errors(%{"path" => "/x", "metadata" => "[1]"}) == %{
               "metadata" => "Must be a JSON object, such as {\"owner\": \"payments\"}."
             }

      assert errors(%{"path" => "/x", "ip_rules" => [%{"action" => "allow", "cidr" => " "}]}) ==
               %{"ip_rules.0" => "Give a network such as 203.0.113.0/24, or remove this rule."}
    end

    test "the browser's IP rules by index are kept in index order" do
      rules = %{
        "10" => %{"action" => "deny", "cidr" => "10.0.0.0/8"},
        "2" => %{"action" => "allow", "cidr" => " 203.0.113.0/24 "}
      }

      assert {:ok, %{"ip_rules" => [%{"cidr" => "203.0.113.0/24"}, %{"cidr" => "10.0.0.0/8"}]}} =
               Changes.validate(form(%{"path" => "/x", "ip_rules" => rules}))
    end
  end

  describe "writes, against stub nodes" do
    test "put sends the definition with PUT to each group, under one request id" do
      {a, log_a} =
        recorded("a", fn conn ->
          {200,
           route("r1", %{"path" => conn.assigns.body |> JSON.decode!() |> Map.fetch!("path")})}
        end)

      {b, log_b} = recorded("b", fn _conn -> {200, route("r1")} end)
      definition = %{"path" => "/webhooks/r1", "methods" => ["POST"]}

      result = Changes.put(@stub, "r1", definition, opts([a, b]))

      assert result.status == :applied
      assert [{"PUT", "/admin/routes/r1", ^definition, id_a}] = log_a.()
      assert [{"PUT", "/admin/routes/r1", ^definition, ^id_a}] = log_b.()
      assert id_a == result.request_id
    end

    test "set_enabled sends only enabled with PATCH" do
      {a, log} = recorded("a", fn _conn -> {200, route("r1", %{"enabled" => false})} end)
      assert Changes.set_enabled(@stub, "r1", false, opts([a])).status == :applied
      assert [{"PATCH", "/admin/routes/r1", %{"enabled" => false}, _}] = log.()
    end

    test "a refusal carries the sentence a page shows" do
      duplicate = fn other ->
        {a, _} =
          recorded("a", fn _conn ->
            {409, Map.merge(%{"error" => "duplicate_route"}, other)}
          end)

        [outcome] = Changes.put(@stub, "r2", %{"path" => "/x"}, opts([a])).outcomes
        outcome.error
      end

      assert %Error{conflicting_id: "r1"} = error = duplicate.(%{"conflicting_id" => "r1"})

      assert Error.message(error) ==
               "The enabled route r1 already captures this path and one of these methods."

      assert Error.message(duplicate.(%{})) ==
               "Another tenant's enabled route already captures this path and one of these methods."

      {full, _} =
        recorded("a", fn _ -> {409, %{"error" => "too_many_routes", "max_routes" => 3}} end)

      [outcome] = Changes.put(@stub, "r2", %{"path" => "/x"}, opts([full])).outcomes
      assert Error.message(outcome.error) == "a holds its maximum of 3 routes. Delete one first."

      {invalid, _} =
        recorded("a", fn _ ->
          {400,
           %{"error" => "invalid_route", "field" => "path", "message" => "invalid segment \"..\""}}
        end)

      [outcome] = Changes.put(@stub, "r2", %{"path" => "/x"}, opts([invalid])).outcomes
      assert %Error{field: "path", body: %{"message" => "invalid segment \"..\""}} = outcome.error
      assert Error.message(outcome.error) == "path: invalid segment \"..\""

      {gone, _} = recorded("a", fn _ -> {404, %{"error" => "not_found"}} end)
      [outcome] = Changes.set_enabled(@stub, "r2", true, opts([gone])).outcomes
      assert outcome.result == :failed
      assert Error.message(outcome.error) == "a has no route r2."
    end

    test "a delete of a route a node lacks changes nothing there" do
      {a, log} = recorded("a", fn _ -> {404, %{"error" => "not_found"}} end)
      result = Changes.delete(@stub, "r3", opts([a]))
      assert [%{result: :unchanged}] = result.outcomes
      assert [{"DELETE", "/admin/routes/r3", nil, _}] = log.()
    end

    test "apply_from puts the source node's definition on the other groups only" do
      held = route("r4", %{"methods" => ["PUT"], "revision" => 3})
      {a, log_a} = recorded("a", fn _ -> {200, held} end)
      {b, log_b} = recorded("b", fn _ -> {200, held} end)

      assert {:ok, result} = Changes.apply_from(@stub, "r4", "a", opts([a, b]))
      assert [%{node_id: "b", result: :applied}] = result.outcomes
      assert [{"GET", "/admin/routes/r4", nil, _}] = log_a.()
      definition = Routes.definition(held)
      assert [{"PUT", "/admin/routes/r4", ^definition, _}] = log_b.()
    end

    test "apply_from from a node that lacks the route, or is no target, writes nothing" do
      {a, _} = recorded("a", fn _ -> {404, %{"error" => "not_found"}} end)
      {b, log_b} = recorded("b", fn _ -> {200, route("r5")} end)

      assert {:error, %Error{kind: :not_found} = error} =
               Changes.apply_from(@stub, "r5", "a", opts([a, b]))

      assert Error.message(error) == "a has no route r5."

      assert {:error, %Error{message: "c does not manage routes in this fleet."}} =
               Changes.apply_from(@stub, "r5", "c", opts([a, b]))

      assert log_b.() == []
    end
  end

  describe "writes, against the fleet" do
    setup do
      eventually(
        fn ->
          Fleet.statuses() == %{"a" => :healthy, "b" => :healthy} and
            Enum.all?(~w(a b), &match?(%{facts: %Facts{}}, Fleet.snapshot(&1)))
        end,
        30_000
      )

      id = fresh("rw")

      on_exit(fn ->
        for node <- [:a, :b], do: routes(node, :alice, :delete, "/admin/routes/#{id}")
      end)

      %{id: id, alice: Credential.operator(token(:alice))}
    end

    test "a route is put, disabled and deleted on both nodes", %{id: id, alice: alice} do
      {:ok, definition} = Changes.validate(form(%{"path" => "/webhooks/#{id}/plain"}))

      assert Changes.put(alice, id, definition).status == :applied
      on = fn node -> routes(node, :alice, :get, "/admin/routes/#{id}") end

      assert Enum.map([:a, :b], &on.(&1).body["path"]) == [
               "/webhooks/#{id}/plain",
               "/webhooks/#{id}/plain"
             ]

      assert Changes.set_enabled(alice, id, false).status == :applied
      assert Enum.map([:a, :b], &on.(&1).body["enabled"]) == [false, false]

      assert Changes.delete(alice, id).status == :applied
      assert Enum.map([:a, :b], &on.(&1).status) == [404, 404]
      assert Enum.map(Changes.delete(alice, id).outcomes, & &1.result) == [:unchanged, :unchanged]
    end

    test "a token without routes:write writes nothing", %{id: id} do
      bob = Credential.operator(token(:bob))
      result = Changes.put(bob, id, %{"path" => "/webhooks/#{id}"})

      assert result.status == :failed

      assert Enum.all?(
               result.outcomes,
               &(Error.message(&1.error) == "This token lacks routes:write.")
             )

      assert routes(:a, :alice, :get, "/admin/routes/#{id}").status == 404
    end
  end
end
