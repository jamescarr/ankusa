# FLT-3: what a node is. The running console's snapshots of both nodes carry
# their facts and queue within 6 s of boot: roles and version, per-node limits
# and sources, routes in each node's memory, tenant paths under `webhooks`, the
# config-file sources, where each publishes lifecycle events. A Discovery and a
# Poller of the case's own, for node a given without a routes port, learn the
# port from the node's config. Stub nodes serving copies of a real config body
# show that two nodes on one fleet store share it and two on different hosts
# under one namespace do not. No snapshot holds the config body. Nothing of
# the fleet is changed.

Code.require_file("../../test/support/config_fixture.ex", __DIR__)

fn ->
  alias AnkusaConsole.{ConfigFixture, Credential, Fleet}
  alias AnkusaConsole.Fleet.{Discovery, Facts, Poller, Snapshot}
  alias AnkusaConsole.Fleet.Probe.Config, as: ConfigProbe

  ready? = fn id -> match?(%Snapshot{facts: %Facts{}, wal: %{}}, Fleet.snapshot(id)) end
  Drill.eventually(fn -> ready?.("a") and ready?.("b") end, 6_000)
  a = Fleet.snapshot("a")
  b = Fleet.snapshot("b")
  types = fn snapshot -> Enum.map(snapshot.facts.lifecycle_sinks, & &1.type) end

  # A node given without a routes port takes the one its config says.
  key = System.unique_integer([:positive])
  table = Discovery.create_table(:"drill_facts_nodes_#{key}")
  tables = Snapshot.create_tables(:"drill_facts_snap_#{key}", :"drill_facts_status_#{key}")
  entry = %{label: "cfg", scheme: "http", host: "127.0.0.1", port: 4102, routes_port: nil}

  {:ok, discovery} =
    Discovery.start_link(
      name: nil,
      entries: [entry],
      resolver: fn _host -> {:ok, [{127, 0, 0, 1}]} end,
      table: table,
      topic: "drill-facts-#{key}"
    )

  {:ok, poller} =
    Poller.start_link(
      node: Discovery.node("cfg", table),
      name: nil,
      tables: tables,
      topic: "drill-facts-#{key}",
      changed_topic: nil,
      discovery: discovery
    )

  try do
    routes_port_from_config =
      Drill.eventually(fn -> Discovery.node("cfg", table).routes_port end, 6_000)

    # Two stub nodes on one fleet store, and one on another host.
    service = Credential.service(Drill.token(:service))

    overrides = fn body ->
      %{port: port} =
        Drill.stub_node(fn
          %{request_path: "/health"} -> {200, ConfigFixture.health()}
          %{request_path: "/v1/config"} -> {200, body}
        end)

      node = %{id: "stub-#{port}", scheme: "http", host: "127.0.0.1", port: port}
      {:ok, %{facts: facts}, nil} = ConfigProbe.run(node, service, nil)
      facts.overrides
    end

    fleet = ConfigFixture.fleet_overrides(ConfigFixture.body())
    one = overrides.(fleet)
    same = overrides.(fleet)
    other = overrides.(ConfigFixture.other_host(ConfigFixture.body()))
    shared? = fn x, y -> match?({:fleet, _}, x) and x == y end

    # A snapshot has no field for the config body; what came of it, the facts,
    # is small and every binary in it owns its bytes, so no part of the body
    # stays referenced.
    binaries = fn binaries, term ->
      case term do
        b when is_binary(b) ->
          [b]

        %_{} = s ->
          binaries.(binaries, Map.from_struct(s))

        %{} = m ->
          Enum.flat_map(m, fn {k, v} -> binaries.(binaries, k) ++ binaries.(binaries, v) end)

        l when is_list(l) ->
          Enum.flat_map(l, &binaries.(binaries, &1))

        t when is_tuple(t) ->
          binaries.(binaries, Tuple.to_list(t))

        _ ->
          []
      end
    end

    body_kept? =
      Enum.any?([a, b], fn snapshot ->
        :erlang.external_size(snapshot.facts) >= 8_192 or
          Enum.any?(
            binaries.(binaries, snapshot.facts),
            &(:binary.referenced_byte_size(&1) > byte_size(&1))
          )
      end)

    same_on_b = [:routes, :sources, :overrides, :quota_scope, :routing, :prefix, :roles]

    checks = [
      {a.facts.roles == ["dispatch", "edge", "storage"],
       "a's roles are #{inspect(a.facts.roles)}"},
      {is_binary(a.facts.version) and a.facts.version != "",
       "a's version is #{inspect(a.facts.version)}"},
      {Enum.all?(same_on_b, &(Map.get(a.facts, &1) == Map.get(b.facts, &1))),
       "a and b differ: #{inspect(Map.take(a.facts, same_on_b))} #{inspect(Map.take(b.facts, same_on_b))}"},
      {a.facts.routes_port == 4003,
       "a's config says routes port #{inspect(a.facts.routes_port)}"},
      {is_integer(a.wal.next_seq), "a's queue is #{inspect(a.wal)}"},
      {Fleet.node("a").routes_port == 4103,
       "the console reaches a's routes on #{inspect(Fleet.node("a").routes_port)}"}
    ]

    case Enum.find(checks, fn {ok?, _why} -> not ok? end) do
      nil ->
        {:ok,
         roles_a: a.facts.roles,
         version: if(is_binary(a.facts.version), do: "present", else: "missing"),
         routes: a.facts.routes,
         sources: a.facts.sources,
         overrides: a.facts.overrides,
         quota_scope: a.facts.quota_scope,
         routing: a.facts.routing,
         prefix: a.facts.prefix,
         config_sources_a: a.facts.config_sources,
         routes_port_a: Fleet.node("a").routes_port,
         routes_port_from_config: routes_port_from_config,
         lifecycle_a: types.(a),
         lifecycle_b: types.(b),
         wal_next_seq: if(is_integer(a.wal.next_seq), do: "present", else: "missing"),
         same_store_shared: shared?.(one, same),
         other_host_shared: shared?.(one, other),
         config_body_kept: body_kept?}

      {false, why} ->
        {:error, why}
    end
  after
    for pid <- [poller, discovery], Process.alive?(pid), do: GenServer.stop(pid)
  end
end
