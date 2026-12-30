defmodule AnkusaConsole.Sources.ChangesTest do
  # A source's writes: the editor's spec read and checked before anything is
  # sent, the requests and the sentences against stub nodes passed as
  # `:targets`, and the writes against the test fleet for tenants of their
  # own, deleted again.
  use AnkusaConsole.FleetCase, async: false

  alias AnkusaConsole.Api.Error
  alias AnkusaConsole.{Credential, Fleet}
  alias AnkusaConsole.Fleet.{Facts, Node}
  alias AnkusaConsole.Fleet.Targets.Group
  alias AnkusaConsole.Sources.Changes

  @stub Credential.operator("stub-token")

  @plain %{"verify" => %{"type" => "none"}, "sinks" => [%{"type" => "log"}]}

  # A stub node that records every request (method, path, query, body,
  # request id) and answers as `answer` says.
  defp recorded(id, answer) do
    {:ok, log} = Agent.start_link(fn -> [] end)

    %{port: port} =
      stub_node(fn conn ->
        request_id = conn |> Plug.Conn.get_req_header("x-request-id") |> List.first()
        body = if conn.assigns.body in ["", nil], do: nil, else: JSON.decode!(conn.assigns.body)

        Agent.update(
          log,
          &[{conn.method, conn.request_path, conn.query_string, body, request_id} | &1]
        )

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

  defp opts(nodes), do: [targets: Enum.map(nodes, &%Group{nodes: [&1]}), statuses: %{}]

  defp entry(name, spec) do
    Map.merge(spec, %{
      "tenant" => "t1",
      "name" => name,
      "source_id" => "t1.#{name}",
      "ingest_path" => "/webhooks/t1.#{name}",
      "revision" => 2
    })
  end

  describe "the spec an editor shows" do
    test "an entry without its identity and its null keys" do
      held = Map.merge(@plain, %{"on_verify_failure" => nil, "trust_url_tenant" => false})

      assert Changes.spec(entry("s1", held)) ==
               Map.put(@plain, "trust_url_tenant", false)
    end

    test "encoded with sorted keys, and parsed back" do
      spec = %{"sinks" => [%{"type" => "log", "a" => [1, true, nil]}], "verify" => %{}}
      text = Changes.encode(spec)

      assert text ==
               """
               {
                 "sinks": [
                   {
                     "a": [
                       1,
                       true,
                       null
                     ],
                     "type": "log"
                   }
                 ],
                 "verify": {}
               }\
               """

      assert Changes.parse(text) == {:ok, spec}
    end

    test "a text that is not a spec says why, and where" do
      assert Changes.parse("  ") == {:error, "Give the spec as a JSON object."}
      assert Changes.parse("[1]") == {:error, "The spec must be a JSON object."}

      assert Changes.parse(~s|{"a": |) ==
               {:error, "Not JSON yet: it ends before the value is complete."}

      assert Changes.parse(~s|{\n  "a": 1,\n  "b": x\n}|) ==
               {:error, "Not JSON: unexpected character at line 3, column 8."}

      big = ~s|{"a": "#{String.duplicate("x", 65_536)}"}|

      assert Changes.parse(big) ==
               {:error, "The spec is larger than 64 KiB, the most a node takes."}
    end

    test "a new source's name" do
      assert Changes.name(" billing ") == {:ok, "billing"}
      assert Changes.name("") == {:error, "Required."}

      assert Changes.name("no spaces") ==
               {:error, "Must be 1 to 64 letters, digits, hyphens or underscores."}
    end

    test "the values a node hid, by path, in the editor's key order" do
      spec = %{
        "verify" => %{"type" => "hmac", "secret" => "[REDACTED]"},
        "sinks" => [
          %{"type" => "log"},
          %{
            "type" => "http",
            "url" => "https://u:[REDACTED]@example.com/hook?k=[REDACTED]",
            "headers" => %{"authorization" => "[REDACTED]", "x-name" => "[REDACTED]"}
          }
        ]
      }

      assert Changes.redacted_paths(spec) == [
               "sinks.1.headers.authorization",
               "sinks.1.headers.x-name",
               "sinks.1.url",
               "verify.secret"
             ]

      assert Changes.redacted_paths(@plain) == []
    end

    test "a spec without the verifier's secret keeps the node's, and shows it hidden" do
      held = %{"verify" => %{"type" => "hmac", "secret" => "[REDACTED]"}}
      kept = %{"verify" => %{"type" => "hmac"}}

      assert Changes.keeps_secret?(kept, held)
      refute Changes.keeps_secret?(%{"verify" => %{"type" => "hmac", "secret" => "s"}}, held)
      refute Changes.keeps_secret?(%{"verify" => %{"type" => "jwt"}}, held)
      refute Changes.keeps_secret?(kept, nil)
      refute Changes.keeps_secret?(kept, %{"verify" => %{"type" => "hmac"}})

      assert Changes.preview(kept, held) == held
      assert Changes.preview(@plain, held) == @plain
    end
  end

  describe "writes, against stub nodes" do
    test "a create is one POST per node, the name in the body, under one request id" do
      {a, log_a} = recorded("a", fn _ -> {201, entry("s1", @plain)} end)
      {b, log_b} = recorded("b", fn _ -> {201, entry("s1", @plain)} end)

      assert {:ok, result} =
               Changes.create(@stub, "t1", "s1", Map.put(@plain, "name", "x"), opts([a, b]))

      assert result.status == :applied
      body = Map.put(@plain, "name", "s1")
      assert [{"POST", "/v1/tenants/t1/sources", "", ^body, id_a}] = log_a.()
      assert [{"POST", "/v1/tenants/t1/sources", "", ^body, id_b}] = log_b.()
      assert id_a == result.request_id and id_b == result.request_id
    end

    test "a save creates the source on a node that lacks it" do
      {a, log_a} = recorded("a", fn _ -> {200, entry("s2", @plain)} end)

      {b, log_b} =
        recorded("b", fn
          %{method: "PUT"} -> {404, %{"error" => "source_not_found"}}
          _post -> {201, entry("s2", @plain)}
        end)

      assert {:ok, result} = Changes.save(@stub, "t1", "s2", @plain, opts([a, b]))
      assert Enum.map(result.outcomes, & &1.result) == [:applied, :applied]
      assert [{"PUT", "/v1/tenants/t1/sources/s2", "", @plain, _}] = log_a.()
      body = Map.put(@plain, "name", "s2")

      assert [
               {"PUT", "/v1/tenants/t1/sources/s2", "", @plain, id},
               {"POST", "/v1/tenants/t1/sources", "", ^body, id}
             ] = log_b.()
    end

    test "a spec with a hidden value, a bad name or a bad tenant sends nothing" do
      {a, log} = recorded("a", fn _ -> {200, %{}} end)
      redacted = put_in(@plain, ["sinks", Access.at(0), "url"], "https://[REDACTED]@x/")

      assert {:error, %Error{kind: :invalid, code: "redacted_spec"} = error} =
               Changes.save(@stub, "t1", "s3", redacted, opts([a]))

      assert Error.message(error) ==
               "Replace each [REDACTED] with the real value before saving: sinks.0.url."

      assert {:error, %Error{code: "invalid_source"}} =
               Changes.create(@stub, "t1", "a b", @plain, opts([a]))

      assert {:error, %Error{code: "invalid_tenant"}} =
               Changes.create(@stub, "t 1", "s3", @plain, opts([a]))

      assert {:error, %Error{code: "invalid_source"}} =
               Changes.create(@stub, "t1", "s3", ["not", "a", "map"], opts([a]))

      assert log.() == []
    end

    test "a refusal carries the sentence a page shows; a node's own message stays" do
      {exists, _} = recorded("a", fn _ -> {409, %{"error" => "source_exists"}} end)
      {:ok, result} = Changes.create(@stub, "t1", "s4", @plain, opts([exists]))
      [outcome] = result.outcomes
      assert outcome.result == :failed

      assert Error.message(outcome.error) ==
               "A source named s4 already exists on a. Open it to edit."

      {invalid, _} =
        recorded("a", fn _ ->
          {400, %{"error" => "invalid_source", "message" => "sources.x.sinks: must not be empty"}}
        end)

      {:ok, result} = Changes.create(@stub, "t1", "s4", @plain, opts([invalid]))
      [outcome] = result.outcomes
      assert Error.message(outcome.error) == "sources.x.sinks: must not be empty"

      {busy, _} =
        recorded("a", fn _ ->
          {409, %{"error" => "source_has_deliveries", "pending" => 2, "inflight" => 1}}
        end)

      [outcome] = Changes.delete(@stub, "t1", "s4", opts([busy])).outcomes
      assert %Error{pending: 2, inflight: 1} = outcome.error

      assert Error.message(outcome.error) ==
               "a still holds deliveries of this source: 2 pending, 1 in flight. " <>
                 "Dead-letter them to delete it now, or wait until they are delivered."
    end

    test "a delete dead-letters only when asked; a missing source is no change" do
      {a, log} =
        recorded("a", fn
          %{query_string: ""} -> {404, %{"error" => "source_not_found"}}
          _dead_letter -> {204, nil}
        end)

      assert [%{result: :unchanged}] = Changes.delete(@stub, "t1", "s5", opts([a])).outcomes

      assert [%{result: :applied}] =
               Changes.delete(@stub, "t1", "s5", [deliveries: :dead_letter] ++ opts([a])).outcomes

      assert [
               {"DELETE", "/v1/tenants/t1/sources/s5", "", nil, _},
               {"DELETE", "/v1/tenants/t1/sources/s5", "deliveries=dead_letter", nil, _}
             ] = log.()
    end

    test "a node that cannot dead-letter fails the delete it was asked to dead-letter" do
      {edge, _} =
        recorded("e", fn _ -> {409, %{"error" => "role_not_enabled", "role" => "dispatch"}} end)

      [outcome] =
        Changes.delete(@stub, "t1", "s6", [deliveries: :dead_letter] ++ opts([edge])).outcomes

      assert outcome.result == :failed
      assert outcome.error.code == "dead_letter_unavailable"

      assert Error.message(outcome.error) ==
               "e does not run the dispatch role and cannot dead-letter this source's " <>
                 "deliveries. Delete it there once its queue holds none."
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

      tenant = fresh("swt")

      on_exit(fn ->
        for node <- [:a, :b], name <- ~w(one aonly bad) do
          admin(node, :alice, :delete, "/v1/tenants/#{tenant}/sources/#{name}",
            params: [deliveries: "dead_letter"]
          )
        end
      end)

      %{tenant: tenant, alice: Credential.operator(token(:alice))}
    end

    defp held_on(tenant, name),
      do: Enum.map([:a, :b], &admin(&1, :alice, :get, "/v1/tenants/#{tenant}/sources/#{name}"))

    test "a source is created, saved and deleted on both nodes", %{tenant: t, alice: alice} do
      assert {:ok, %{status: :applied}} = Changes.create(alice, t, "one", @plain)
      assert Enum.map(held_on(t, "one"), & &1.status) == [200, 200]

      spec = Map.put(@plain, "on_verify_failure", "quarantine")
      assert {:ok, %{status: :applied}} = Changes.save(alice, t, "one", spec)

      assert Enum.map(held_on(t, "one"), & &1.body["on_verify_failure"]) == [
               "quarantine",
               "quarantine"
             ]

      assert Changes.delete(alice, t, "one").status == :applied
      assert Enum.map(held_on(t, "one"), & &1.status) == [404, 404]

      assert Enum.map(Changes.delete(alice, t, "one").outcomes, & &1.result) == [
               :unchanged,
               :unchanged
             ]
    end

    test "a save puts a source node a alone had on node b", %{tenant: t, alice: alice} do
      assert admin(:a, :alice, :post, "/v1/tenants/#{t}/sources",
               json: Map.put(@plain, "name", "aonly")
             ).status == 201

      assert {:ok, %{status: :applied}} = Changes.save(alice, t, "aonly", @plain)
      assert Enum.map(held_on(t, "aonly"), & &1.status) == [200, 200]
    end

    test "a spec the nodes refuse comes back in their words", %{tenant: t, alice: alice} do
      {:ok, result} = Changes.create(alice, t, "bad", Map.put(@plain, "sinks", []))
      assert result.status == :failed

      for %{error: error} <- result.outcomes do
        assert error.code == "invalid_source"
        assert Error.message(error) == error.body["message"]
        assert Error.message(error) =~ "sinks"
      end
    end
  end
end
