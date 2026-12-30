defmodule AnkusaConsole.SourcesTest do
  # A tenant's sources, read from stub nodes passed as `:targets`: the lists
  # and answers (a source one node lacks, a list cut into pages, a node that
  # fails) are the test's to choose, and every request is recorded.
  use AnkusaConsole.FleetCase, async: false

  alias AnkusaConsole.Api.Error
  alias AnkusaConsole.Credential
  alias AnkusaConsole.Fleet.{Facts, Node}
  alias AnkusaConsole.Fleet.Targets.Group
  alias AnkusaConsole.Sources

  @cred Credential.operator("stub-token")

  defp node(id, port),
    do: %Node{id: id, label: id, scheme: "http", host: "127.0.0.1", port: port, routes_port: port}

  # A stub node that records every request path and answers as `answer` says.
  defp recorded(id, answer) do
    {:ok, log} = Agent.start_link(fn -> [] end)

    %{port: port} =
      stub_node(fn conn ->
        Agent.update(log, &[conn.request_path | &1])
        answer.(conn)
      end)

    {node(id, port), fn -> log |> Agent.get(& &1) |> Enum.reverse() end}
  end

  defp source(tenant, name, fields \\ []) do
    Map.merge(
      %{
        "tenant" => tenant,
        "name" => name,
        "source_id" => "#{tenant}.#{name}",
        "ingest_path" => "/webhooks/#{tenant}.#{name}",
        "verify" => %{"type" => "hmac", "secret" => "[REDACTED]"},
        "on_verify_failure" => "reject",
        "trust_url_tenant" => false,
        "sinks" => [%{"module" => "Ankusa.Sink.Log", "opts" => %{}}],
        "revision" => 1
      },
      Map.new(fields, fn {k, v} -> {to_string(k), v} end)
    )
  end

  # A node serving a tenant's list and its sources from `sources`.
  defp sources_node(id, sources) do
    recorded(id, fn %{request_path: path} ->
      case String.split(path, "/", trim: true) do
        ["v1", "tenants", tenant, "sources"] ->
          {200,
           %{"tenant" => tenant, "entries" => Enum.filter(sources, &(&1["tenant"] == tenant))}}

        ["v1", "tenants", tenant, "sources", name] ->
          case Enum.find(sources, &(&1["tenant"] == tenant and &1["name"] == name)) do
            nil -> {404, %{"error" => "source_not_found"}}
            source -> {200, source}
          end
      end
    end)
  end

  defp failing_node(id),
    do: recorded(id, fn _conn -> {503, %{"error" => "store_unavailable"}} end)

  defp groups(nodes), do: Enum.map(nodes, &%Group{nodes: [&1]})

  defp list!(nodes, opts \\ []) do
    {:ok, page} = Sources.list(@cred, "acme", [targets: groups(nodes), statuses: %{}] ++ opts)
    page
  end

  defp entry(page, name), do: Enum.find(page.entries, &(&1.name == name))

  describe "list/3" do
    test "a source alike on both nodes is in sync, whatever their revisions" do
      {a, log} = sources_node("a", [source("acme", "billing")])
      {b, _} = sources_node("b", [source("acme", "billing", revision: 7)])

      page = list!([a, b])

      assert page.tenant == "acme"
      assert page.asked == ["a", "b"]
      assert page.next_cursor == nil

      assert %{source: %{"source_id" => "acme.billing"}, convergence: %{status: :in_sync}} =
               entry(page, "billing")

      assert log.() == ["/v1/tenants/acme/sources"]
    end

    test "a source one node lacks is drifted, and that node answered none" do
      {a, _} = sources_node("a", [source("acme", "audit"), source("acme", "billing")])
      {b, _} = sources_node("b", [source("acme", "billing")])

      page = list!([a, b])

      assert Enum.map(page.entries, & &1.name) == ["audit", "billing"]

      assert %{source: %{"name" => "audit"}, convergence: %{status: :drifted, values: values}} =
               entry(page, "audit")

      assert [%{value: %{"name" => "audit"}, nodes: ["a"]}, %{value: nil, nodes: ["b"]}] = values
    end

    test "a source the nodes hold otherwise is drifted and keeps an entry to show" do
      {a, _} = sources_node("a", [source("acme", "billing", on_verify_failure: "reject")])
      {b, _} = sources_node("b", [source("acme", "billing", on_verify_failure: "quarantine")])

      assert %{source: %{"name" => "billing"}, convergence: %{status: :drifted}} =
               entry(list!([a, b]), "billing")
    end

    test "one group of two nodes is read through its first node and is shared" do
      {a, log_a} = sources_node("a", [source("acme", "billing")])
      {b, log_b} = sources_node("b", [source("acme", "billing")])

      {:ok, page} = Sources.list(@cred, "acme", targets: [%Group{nodes: [a, b]}], statuses: %{})

      assert entry(page, "billing").convergence.status == :shared
      assert page.asked == ["a"]
      assert length(log_a.()) == 1
      assert log_b.() == []
    end

    test "a node that does not answer is named, and the sources the others hold are unknown" do
      {a, _} = sources_node("a", [source("acme", "billing")])
      {b, _} = failing_node("b")

      page = list!([a, b])

      assert [{"b", %Error{kind: :unavailable}}] = page.failed
      assert %{convergence: %{status: :unknown, unanswered: ["b"]}} = entry(page, "billing")
    end

    test "a long list is paged in the console, 200 names at a time" do
      many = for i <- 1..201, do: source("acme", "s#{String.pad_leading("#{i}", 3, "0")}")
      {a, _} = sources_node("a", Enum.shuffle(many))

      page = list!([a])
      assert length(page.entries) == 200
      assert page.next_cursor == "s200"
      assert List.last(page.entries).name == "s200"

      next = list!([a], cursor: page.next_cursor)
      assert Enum.map(next.entries, & &1.name) == ["s201"]
      assert next.next_cursor == nil
    end

    test "a tenant or a cursor a node would refuse is refused without a request" do
      {a, log} = sources_node("a", [])
      opts = [targets: groups([a]), statuses: %{}]

      assert {:error, %Error{kind: :invalid, code: "invalid_tenant", status: nil}} =
               Sources.list(@cred, "not a tenant", opts)

      assert {:error, %Error{kind: :invalid, code: "invalid_filter"}} =
               Sources.list(@cred, "acme", [cursor: "no/such"] ++ opts)

      assert log.() == []
    end

    test "a fleet whose sources all come from config files is read-only" do
      assert Sources.list(@cred, "acme", targets: {:error, :read_only}, statuses: %{}) ==
               {:error, :read_only}

      assert Sources.get(@cred, "acme", "billing", targets: {:error, :read_only}, statuses: %{}) ==
               {:error, :read_only}
    end

    test "a success that is not a list is an unexpected answer of that node" do
      {a, _} = recorded("a", fn _conn -> {200, %{"what" => "else"}} end)

      assert [{"a", %Error{kind: :unexpected, node_id: "a"}}] = list!([a]).failed
    end
  end

  describe "get/4" do
    test "a source one node lacks names that node, and keeps each node's revision" do
      {a, _} = sources_node("a", [source("acme", "audit", revision: 3)])
      {b, _} = sources_node("b", [])

      assert {:ok, detail} =
               Sources.get(@cred, "acme", "audit", targets: groups([a, b]), statuses: %{})

      assert detail.convergence.status == :drifted
      assert detail.lacking == ["b"]
      assert detail.source["revision"] == 3

      assert [
               %{group: ["a"], through: "a", answer: {:ok, %{"revision" => 3}}},
               %{group: ["b"], through: "b", answer: :missing}
             ] = detail.nodes
    end

    test "a source alike everywhere is in sync" do
      {a, _} = sources_node("a", [source("acme", "billing", revision: 1)])
      {b, _} = sources_node("b", [source("acme", "billing", revision: 2)])

      assert {:ok, %{convergence: %{status: :in_sync}, lacking: [], failed: []}} =
               Sources.get(@cred, "acme", "billing", targets: groups([a, b]), statuses: %{})
    end

    test "a source no node has is not found; a fleet that did not answer is its error" do
      {a, _} = sources_node("a", [])
      {b, _} = sources_node("b", [])
      {c, _} = failing_node("c")

      assert {:error, %Error{kind: :not_found, code: "source_not_found"}} =
               Sources.get(@cred, "acme", "nope", targets: groups([a, b]), statuses: %{})

      assert {:error, %Error{kind: :unavailable, node_id: "c"}} =
               Sources.get(@cred, "acme", "nope", targets: groups([c]), statuses: %{})

      {d, _} = sources_node("d", [source("acme", "billing")])

      assert {:ok, %{convergence: %{status: :unknown}, failed: [{"c", %Error{}}]}} =
               Sources.get(@cred, "acme", "billing", targets: groups([c, d]), statuses: %{})
    end

    test "a tenant or a name a node would refuse is refused without a request" do
      {a, log} = sources_node("a", [])
      opts = [targets: groups([a]), statuses: %{}]

      assert {:error, %Error{kind: :invalid, code: "invalid_tenant"}} =
               Sources.get(@cred, "a b", "billing", opts)

      assert {:error, %Error{kind: :invalid, code: "invalid_source", status: nil}} =
               Sources.get(@cred, "acme", "a.b", opts)

      assert log.() == []
    end
  end

  describe "from_config/1" do
    test "each id with the nodes that define it, in id order; a node without facts is left out" do
      facts = %{
        "b" => %Facts{config_sources: ["orders", "plain"], config_source_count: 2},
        "a" => %Facts{config_sources: ["dead", "orders"], config_source_count: 2},
        "c" => nil
      }

      assert Sources.from_config(facts) == %{
               sources: [
                 %{id: "dead", nodes: ["a"]},
                 %{id: "orders", nodes: ["a", "b"]},
                 %{id: "plain", nodes: ["b"]}
               ],
               total: 3,
               cut: []
             }
    end

    test "at most 200 ids, and the nodes whose config defines more than their facts keep" do
      ids = for i <- 1..200, do: "s#{String.pad_leading("#{i}", 3, "0")}"

      facts = [
        {"a", %Facts{config_sources: ids, config_source_count: 250}},
        {"b", %Facts{config_sources: ["zz"], config_source_count: 1}}
      ]

      config = Sources.from_config(facts)
      assert length(config.sources) == 200
      assert config.total == 201
      assert config.cut == [{"a", 250}]
      refute Enum.any?(config.sources, &(&1.id == "zz"))
    end
  end

  describe "ingest_path/3" do
    test "as the fleet routes: by path, by tenant and path, or not known" do
      path = %Facts{routing: :path, prefix: "webhooks"}
      tenant_path = %Facts{routing: :tenant_path, prefix: "webhooks"}

      assert Sources.ingest_path(path, "acme", "acme.billing") == "/webhooks/acme.billing"

      assert Sources.ingest_path(tenant_path, "acme", "acme.billing") ==
               "/webhooks/acme/acme.billing"

      assert Sources.ingest_path(tenant_path, "default", "orders") == "/webhooks/{tenant}/orders"
      assert Sources.ingest_path(%{tenant_path | prefix: ""}, "t", "t.s") == "/t/t.s"
      assert Sources.ingest_path(%{path | prefix: "in/hooks"}, "t", "t.s") == "/in/hooks/t.s"
      assert Sources.ingest_path(%Facts{routing: :custom}, "acme", "acme.billing") == nil
      assert Sources.ingest_path(nil, "acme", "acme.billing") == nil
    end

    test "ingest_paths/3: one path per way the edge nodes route, with its nodes" do
      edge = %Facts{roles: ["edge"], routing: :tenant_path, prefix: "webhooks"}

      facts = %{
        "a" => edge,
        "b" => edge,
        "c" => %{edge | routing: :path},
        "d" => %{edge | roles: ["dispatch"]},
        "e" => nil
      }

      assert Sources.ingest_paths(facts, "acme", "acme.billing") == [
               %{path: "/webhooks/acme/acme.billing", nodes: ["a", "b"]},
               %{path: "/webhooks/acme.billing", nodes: ["c"]}
             ]
    end
  end

  test "storage/1 and routes_on/1 read the nodes' facts" do
    store = {"Ankusa.SourceStore.Redis", "redis://r:6379", "ns"}

    facts = %{
      "b" => %Facts{roles: ["edge"], sources: :node, routes: :memory},
      "a" => %Facts{roles: ["dispatch", "edge"], sources: :node, routes: :off},
      "c" => %Facts{roles: ["edge"], sources: {:shared, store}, routes: :memory},
      "d" => %Facts{roles: ["dispatch"], sources: :static, routes: :memory},
      "e" => nil
    }

    assert Sources.storage(facts) == %{static: ["d"], node: ["a", "b"], shared: ["c"]}
    assert Sources.routes_on(facts) == ["b", "c"]
  end

  test "definition/1 drops the revision; shown/1 the node's ingest path too" do
    entry = source("acme", "billing")

    refute Map.has_key?(Sources.definition(entry), "revision")
    assert Map.has_key?(Sources.definition(entry), "ingest_path")
    assert Sources.definition(nil) == nil

    shown = Sources.shown(entry)
    refute Map.has_key?(shown, "revision")
    refute Map.has_key?(shown, "ingest_path")
    assert shown["verify"] == %{"type" => "hmac", "secret" => "[REDACTED]"}
  end
end
