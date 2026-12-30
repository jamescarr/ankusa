# FLT-5: who a write goes to, reading every node at once, and whether they
# agree. On the running console, limits, quota resets, routes, sources and
# replays each resolve to two groups of one node, from the nodes' own facts.
# Facts derived from copies of a real config body show that two nodes on one
# fleet store are one group, two on different hosts under one namespace are
# two, a fleet whose sources are all in config files has none to write to,
# and a node with no facts is a group of its own. Both nodes are read at once;
# a stub node marked unreachable is not asked and answers in under a second.
# Convergence over made-up answers, and merged pages walked over two nodes'
# key sets of unequal size. Nothing of the fleet is changed.

Code.require_file("../../test/support/config_fixture.ex", __DIR__)

fn ->
  alias AnkusaConsole.Api.{Admin, Error}
  alias AnkusaConsole.{ConfigFixture, Credential, Fleet}
  alias AnkusaConsole.Fleet.{Convergence, Facts, Node, Targets}

  # Groups as the PASS line writes them: nodes joined with +, groups with |.
  shape = fn
    {:ok, groups} -> Enum.map_join(groups, "|", &Enum.join(Targets.node_ids(&1), "+"))
    {:error, reason} -> reason
  end

  Drill.eventually(
    fn -> Enum.all?(~w(a b), &match?(%{facts: %Facts{}}, Fleet.snapshot(&1))) end,
    10_000
  )

  live =
    for resource <- ~w(limits quota routes sources replays)a,
        do: {resource, shape.(Fleet.targets(resource))}

  # Facts of copies of node a's config body, on made-up nodes.
  node = fn id -> %Node{id: id, label: id, scheme: "http", host: "127.0.0.1", port: 4102} end
  facts = fn body -> Facts.derive(ConfigFixture.health(), body) end
  body = ConfigFixture.body()
  fleet = facts.(ConfigFixture.fleet_overrides(body))
  static = facts.(put_in(body, ["source_store", "module"], "Ankusa.SourceStore.Static"))

  same_store = shape.(Targets.groups(:limits, [{node.("a"), fleet}, {node.("b"), fleet}]))

  other_host =
    shape.(
      Targets.groups(:limits, [
        {node.("a"), fleet},
        {node.("b"), facts.(ConfigFixture.other_host(body))}
      ])
    )

  static_sources = shape.(Targets.groups(:sources, [{node.("a"), static}, {node.("b"), static}]))

  no_facts =
    case Targets.groups(:replays, [{node.("a"), facts.(body)}, {node.("b"), nil}]) do
      {:ok, [%{nodes: [%{id: "a"}]}, %{nodes: [%{id: "b"}], unknown: :not_reached}]} ->
        "own_group"

      other ->
        inspect(other)
    end

  # Both nodes at once.
  service = Credential.service(Drill.token(:service))

  read_each =
    [Fleet.node("a"), Fleet.node("b")]
    |> Fleet.read_each(&Admin.get_health(&1, service))
    |> Enum.map(fn {_id, {result, _answer}} -> result end)

  # A node the liveness probe calls unreachable is not asked.
  parent = self()

  %{port: port} =
    Drill.stub_node(fn _conn ->
      send(parent, :asked)
      {200, %{"status" => "ok"}}
    end)

  stub = %{node.("stub") | port: port}
  started = System.monotonic_time(:millisecond)

  not_asked =
    Fleet.read_each([stub], &Admin.get_health(&1, service), statuses: %{"stub" => :unreachable})

  elapsed = System.monotonic_time(:millisecond) - started

  stub_asked? =
    receive do
      :asked -> true
    after
      200 -> false
    end

  unreachable_not_asked =
    match?([{"stub", {:error, %Error{kind: :unreachable}}}], not_asked) and elapsed < 1_000 and
      not stub_asked?

  # Whether the nodes agree.
  limit = %{"rate" => 50, "burst" => 100}
  status = fn answers -> Convergence.compare(answers).status end
  same = status.([{"a", {:ok, limit}}, {"b", {:ok, limit}}])
  differ = Convergence.compare([{"a", {:ok, limit}}, {"b", {:ok, %{limit | "rate" => 500}}}])
  one_missing = status.([{"a", {:ok, limit}}, {"b", {:error, Error.unreachable("b", :timeout)}}])

  one_group =
    status.([{%Targets.Group{nodes: [node.("a"), node.("b")]}, {:ok, limit}}])

  # Merged pages walked over two nodes' unequal key sets, 100 a page each.
  keys = for i <- 1..1_000, do: "t" <> String.pad_leading("#{i}", 4, "0")
  a_keys = Enum.filter(keys, &(rem(:erlang.phash2(&1), 3) != 0))
  b_keys = Enum.filter(keys, &(rem(:erlang.phash2(&1), 5) != 0))

  page = fn node_keys, cursor ->
    {page, rest} = node_keys |> Enum.filter(&(is_nil(cursor) or &1 > cursor)) |> Enum.split(100)
    {:ok, %{entries: page, next_cursor: if(rest != [], do: List.last(page))}}
  end

  walk = fn walk, cursor, acc ->
    merged = Fleet.merge_pages([{"a", page.(a_keys, cursor)}, {"b", page.(b_keys, cursor)}], & &1)
    acc = [merged | acc]
    if merged.next_cursor, do: walk.(walk, merged.next_cursor, acc), else: Enum.reverse(acc)
  end

  pages = walk.(walk, nil, [])
  walked = Enum.flat_map(pages, fn merged -> Enum.map(merged.entries, & &1.key) end)

  # Two full pages of disjoint keys: the merged page is cut at 200.
  wide =
    Fleet.merge_pages(
      [
        {"a", {:ok, %{entries: Enum.map(1..150, &"a#{&1 + 100}"), next_cursor: nil}}},
        {"b", {:ok, %{entries: Enum.map(1..150, &"b#{&1 + 100}"), next_cursor: nil}}}
      ],
      & &1
    )

  merged_max = Enum.max(Enum.map([wide | pages], &length(&1.entries)))

  differ_named = Enum.map(differ.values, & &1.nodes) == [["a"], ["b"]]

  checks = [
    {Enum.all?(live, fn {_resource, groups} -> groups == "a|b" end),
     "live targets: #{inspect(live)}"},
    {read_each == [:ok, :ok], "read_each answered #{inspect(read_each)}"},
    {unreachable_not_asked, "an unreachable node: #{inspect(not_asked)} in #{elapsed} ms"},
    {differ_named, "drifted values name #{inspect(differ.values)}"},
    {walked == Enum.sort(Enum.uniq(a_keys ++ b_keys)), "the walk skipped or repeated a key"},
    {merged_max <= 200, "a merged page held #{merged_max} keys"}
  ]

  case Enum.find(checks, fn {ok?, _why} -> not ok? end) do
    nil ->
      {:ok,
       live ++
         [
           same_store: same_store,
           other_host: other_host,
           static_sources: static_sources,
           no_facts: no_facts,
           read_each: read_each,
           unreachable_not_asked: unreachable_not_asked,
           same: same,
           differ: differ.status,
           one_missing: one_missing,
           one_group: one_group,
           merged_no_gap: walked == Enum.sort(Enum.uniq(a_keys ++ b_keys)),
           merged_max: merged_max
         ]}

    {false, why} ->
      {:error, why}
  end
end
