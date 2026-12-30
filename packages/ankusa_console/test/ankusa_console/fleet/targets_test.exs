defmodule AnkusaConsole.Fleet.TargetsTest do
  # Who a write goes to, from facts derived from real `/v1/config` bodies
  # (node a's, and the edited copies of `ConfigFixture`).
  use ExUnit.Case, async: true

  alias AnkusaConsole.Api.Error
  alias AnkusaConsole.ConfigFixture
  alias AnkusaConsole.Fleet.{Facts, Node, Snapshot, Targets}
  alias AnkusaConsole.Fleet.Targets.Group

  defp fleet_node(id), do: %Node{id: id, label: id, scheme: "http", host: "127.0.0.1", port: 4102}

  defp facts(body \\ ConfigFixture.body(), health \\ ConfigFixture.health()),
    do: Facts.derive(health, body)

  defp roles(roles), do: Map.put(ConfigFixture.health(), "roles", roles)

  # The groups as lists of node ids.
  defp ids(resource, nodes) do
    case Targets.groups(resource, nodes) do
      {:ok, groups} -> Enum.map(groups, &Targets.node_ids/1)
      {:error, reason} -> reason
    end
  end

  test "the test fleet: per-node limits, routes in memory, per-node sources" do
    fleet = [{fleet_node("b"), facts()}, {fleet_node("a"), facts()}]

    for resource <- Targets.resources() do
      assert ids(resource, fleet) == [["a"], ["b"]], "#{resource}"
    end
  end

  test "two nodes on one fleet store are one group for limits and suspensions, and quota stays per node" do
    fleet = ConfigFixture.fleet_overrides(ConfigFixture.body())
    nodes = [{fleet_node("a"), facts(fleet)}, {fleet_node("b"), facts(fleet)}]

    assert {:ok,
            [
              %Group{
                store: {"Ankusa.RateLimiter.Store.Redis", "redis://redis-1:6379", "console:fleet"}
              } = group
            ]} =
             Targets.groups(:limits, nodes)

    assert Targets.node_ids(group) == ["a", "b"]
    assert ids(:suspension, nodes) == [["a", "b"]]
    assert ids(:quota, nodes) == [["a"], ["b"]]
    assert ids(:quarantine, nodes) == [["a"], ["b"]]
  end

  test "the same namespace on another Redis host is not the same store" do
    nodes = [
      {fleet_node("a"), facts(ConfigFixture.fleet_overrides(ConfigFixture.body()))},
      {fleet_node("b"), facts(ConfigFixture.other_host(ConfigFixture.body()))},
      {fleet_node("c"), facts(ConfigFixture.fleet_overrides(ConfigFixture.body()))}
    ]

    assert ids(:limits, nodes) == [["a", "c"], ["b"]]
  end

  test "routes and sources in one Redis are shared, each through its own store" do
    shared = ConfigFixture.redis_stores(ConfigFixture.body())

    nodes = [
      {fleet_node("a"), facts(shared)},
      {fleet_node("b"), facts(shared)},
      {fleet_node("c"), facts()}
    ]

    assert ids(:routes, nodes) == [["a", "b"], ["c"]]
    assert ids(:sources, nodes) == [["a", "b"], ["c"]]
    assert ids(:limits, nodes) == [["a"], ["b"], ["c"]]
  end

  test "sources kept in the config file are no target, and a fleet of only those is read-only" do
    static = put_in(ConfigFixture.body(), ["source_store", "module"], "Ankusa.SourceStore.Static")

    assert Targets.groups(:sources, [
             {fleet_node("a"), facts(static)},
             {fleet_node("b"), facts(static)}
           ]) ==
             {:error, :read_only}

    assert ids(:sources, [{fleet_node("a"), facts(static)}, {fleet_node("b"), facts()}]) == [
             ["b"]
           ]

    assert ids(:sources, []) == []
  end

  test "roles, route management and the queue decide which nodes are targets" do
    nodes = [
      {fleet_node("edge"), facts(ConfigFixture.body(), roles(["edge"]))},
      {fleet_node("dispatch"), facts(ConfigFixture.body(), roles(["dispatch", "storage"]))},
      {fleet_node("no-wal"),
       facts(Map.put(ConfigFixture.body(), "wal", "none"), roles(["dispatch", "edge"]))},
      {fleet_node("routes-off"),
       facts(put_in(ConfigFixture.body(), ["routes", "enabled"], false), roles(["edge"]))}
    ]

    assert ids(:limits, nodes) == [["edge"], ["no-wal"], ["routes-off"]]
    assert ids(:routes, nodes) == [["edge"], ["no-wal"]]
    assert ids(:replays, nodes) == [["dispatch"], ["no-wal"]]
    assert ids(:release, nodes) == []
    assert ids(:sources, nodes) == [["dispatch"], ["edge"], ["no-wal"], ["routes-off"]]
  end

  test "a node whose facts are not known is a group of its own for every resource, saying why" do
    static = put_in(ConfigFixture.body(), ["source_store", "module"], "Ankusa.SourceStore.Static")

    nodes = [
      {fleet_node("a"), facts(static, roles(["storage"]))},
      {fleet_node("b"), nil},
      {fleet_node("c"), {:unknown, {:forbidden, "config:read"}}}
    ]

    for resource <- Targets.resources() do
      assert {:ok,
              [
                %Group{nodes: [%Node{id: "b"}], unknown: :not_reached},
                %Group{nodes: [%Node{id: "c"}], unknown: {:forbidden, "config:read"}}
              ]} = Targets.groups(resource, nodes)
    end
  end

  test "known/1 reads a snapshot's facts, or why there are none" do
    snapshot = Snapshot.new("a", 0)

    assert %Facts{} = Targets.known(%{snapshot | facts: facts()})
    assert Targets.known(nil) == {:unknown, :not_reached}
    assert Targets.known(snapshot) == {:unknown, :not_reached}

    forbidden = %Error{kind: :forbidden, status: 403, scope: "config:read"}

    assert Targets.known(%{snapshot | last_error: forbidden}) ==
             {:unknown, {:forbidden, "config:read"}}

    assert Targets.known(%{snapshot | last_error: %{forbidden | scope: nil}}) ==
             {:unknown, {:forbidden, "config:read"}}

    unreachable = Error.unreachable("a", :econnrefused)
    assert Targets.known(%{snapshot | last_error: unreachable}) == {:unknown, :not_reached}
  end
end
