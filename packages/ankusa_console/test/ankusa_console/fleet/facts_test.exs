defmodule AnkusaConsole.Fleet.FactsTest do
  # Facts from a real `/v1/config` body (node a's) and edited copies of it.
  use ExUnit.Case, async: true

  alias AnkusaConsole.ConfigFixture
  alias AnkusaConsole.Fleet.Facts

  defp facts(body \\ ConfigFixture.body()), do: Facts.derive(ConfigFixture.health(), body)

  test "node a: per-node limits and sources, routes in memory, tenant paths" do
    assert %Facts{
             instance: "default",
             version: "0.8.0",
             roles: ["dispatch", "edge", "storage"],
             wal: :disk,
             routes: :memory,
             sources: :node,
             overrides: :node,
             quota_scope: :node,
             lifecycle_sinks: [
               %{type: :nats, address: "console.lifecycle"},
               %{type: :kafka, address: "console.lifecycle"}
             ],
             metrics_detail: :tenant,
             routes_port: 4003,
             routing: :tenant_path,
             prefix: "webhooks",
             config_sources: ["dead", "orders", "plain"],
             config_source_count: 3
           } = facts()
  end

  test "routes and sources in Redis are shared, each through its own store" do
    facts = facts(ConfigFixture.redis_stores(ConfigFixture.body()))

    assert facts.routes ==
             {:shared, {"Ankusa.Routes.Store.Redis", "redis://redis-1:6379", "console:routes"}}

    assert facts.sources ==
             {:shared, {"Ankusa.SourceStore.Redis", "redis://redis-1:6379", "console:sources"}}

    assert facts.config_sources == ["dead", "orders", "plain"]
    assert facts.overrides == :node
  end

  test "overrides in a fleet store: one store is shared, another host is not" do
    one = facts(ConfigFixture.fleet_overrides(ConfigFixture.body()))
    same = facts(ConfigFixture.fleet_overrides(ConfigFixture.body()))
    other = facts(ConfigFixture.other_host(ConfigFixture.body()))

    assert one.overrides ==
             {:fleet, {"Ankusa.RateLimiter.Store.Redis", "redis://redis-1:6379", "console:fleet"}}

    assert one.quota_scope == :node
    assert one.overrides == same.overrides
    assert {:fleet, {_module, "redis://redis-2:6379", "console:fleet"}} = other.overrides
    refute one.overrides == other.overrides
  end

  test "a fleet quota scope takes the fleet store; a fleet scope with no store is per node" do
    body = ConfigFixture.fleet_overrides(ConfigFixture.body())
    assert {:fleet, _store} = facts(put_in(body, ["rate_limits", "scope"], "fleet")).quota_scope

    no_store = put_in(body, ["fleet", "store"], nil)
    assert %Facts{overrides: :node, quota_scope: :node} = facts(no_store)
  end

  test "a store without a namespace takes the node's default, which names its instance" do
    body =
      ConfigFixture.body()
      |> ConfigFixture.redis_stores()
      |> update_in(["routes", "store", "opts"], &Map.delete(&1, "namespace"))

    assert {:shared, {_module, _url, "ankusa:routes:default"}} = facts(body).routes

    other = put_in(body, ["instance"], "edge-2")
    assert {:shared, {_module, _url, "ankusa:routes:edge-2"}} = facts(other).routes
    refute facts(body).routes == facts(other).routes
  end

  test "routes disabled are off, a static source store is static" do
    body =
      ConfigFixture.body()
      |> put_in(["routes", "enabled"], false)
      |> put_in(["source_store", "module"], "Ankusa.SourceStore.Static")

    assert %Facts{routes: :off, sources: :static} = facts(body)
  end

  test "path routing with its prefix, and a resolver of the operator's own" do
    path =
      put_in(ConfigFixture.body(), ["route_resolver"], %{
        "module" => "Ankusa.RouteResolver.Path",
        "opts" => %{"prefix" => ["hooks", "v1"]}
      })

    assert %Facts{routing: :path, prefix: "hooks/v1"} = facts(path)

    root = put_in(path, ["route_resolver", "opts", "prefix"], [])
    assert %Facts{routing: :path, prefix: ""} = facts(root)

    custom = put_in(ConfigFixture.body(), ["route_resolver", "module"], "MyApp.Resolver")
    assert %Facts{routing: :custom, prefix: nil} = facts(custom)
  end

  test "lifecycle sinks of every kind, at most 16" do
    sinks = [
      %{"module" => "Ankusa.Sink.Redis", "opts" => %{"channel" => "events"}},
      %{"module" => "Ankusa.Sink.SQS", "opts" => %{}},
      "not a sink"
    ]

    body = put_in(ConfigFixture.body(), ["lifecycle", "sinks"], sinks)

    assert facts(body).lifecycle_sinks == [
             %{type: :redis, address: "events"},
             %{type: :other, address: "Ankusa.Sink.SQS"}
           ]

    many = List.duplicate(hd(sinks), 20)
    assert length(facts(put_in(body, ["lifecycle", "sinks"], many)).lifecycle_sinks) == 16
  end

  test "at most 200 config-file sources are kept, and their count" do
    sources = Map.new(1..250, &{"s#{String.pad_leading("#{&1}", 3, "0")}", %{}})
    body = put_in(ConfigFixture.body(), ["source_store", "opts", "sources"], sources)

    facts = facts(body)
    assert length(facts.config_sources) == 200
    assert hd(facts.config_sources) == "s001"
    assert facts.config_source_count == 250
  end

  test "bodies of another shape give the defaults" do
    assert Facts.derive(%{}, %{}) == %Facts{}
    assert Facts.derive(nil, []) == %Facts{}

    odd = %{
      "wal" => 3,
      "routes" => "on",
      "route_resolver" => %{"module" => "Ankusa.RouteResolver.Path", "opts" => %{"prefix" => [1]}},
      "metrics" => %{"detail" => "everything"},
      "lifecycle" => %{"sinks" => %{}}
    }

    assert %Facts{
             wal: :unknown,
             routes: :off,
             routing: :path,
             prefix: "webhooks",
             metrics_detail: :unknown,
             lifecycle_sinks: []
           } = Facts.derive(%{"roles" => "edge", "version" => 1}, odd)

    assert %Facts{routes_port: nil} =
             facts(put_in(ConfigFixture.body(), ["routes", "admin", "port"], 70_000))
  end

  test "every binary kept owns its bytes: nothing references the body" do
    body = File.read!(Path.expand("../../support/fixtures/config.json", __DIR__))

    facts =
      Facts.derive(JSON.decode!(~s({"version":"0.8.0","roles":["edge"]})), JSON.decode!(body))

    binaries = binaries(facts)
    assert binaries != []
    assert Enum.all?(binaries, &(:binary.referenced_byte_size(&1) == byte_size(&1)))
  end

  defp binaries(binary) when is_binary(binary), do: [binary]
  defp binaries(%_{} = struct), do: struct |> Map.from_struct() |> binaries()
  defp binaries(%{} = map), do: Enum.flat_map(map, fn {_k, v} -> binaries(v) end)
  defp binaries(list) when is_list(list), do: Enum.flat_map(list, &binaries/1)
  defp binaries(tuple) when is_tuple(tuple), do: tuple |> Tuple.to_list() |> binaries()
  defp binaries(_other), do: []
end
