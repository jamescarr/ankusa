defmodule AnkusaConsole.Fleet.Probe.ConfigTest do
  # The config probe against node a of the test fleet, and against stub nodes
  # serving the fixture's copies and the answers a healthy fleet does not give.
  use AnkusaConsole.FleetCase, async: true

  alias AnkusaConsole.Api.Error
  alias AnkusaConsole.{ConfigFixture, Credential}
  alias AnkusaConsole.Fleet.Facts
  alias AnkusaConsole.Fleet.Probe.Config, as: ConfigProbe

  defp service, do: Credential.service(token(:service))

  defp stub(fun) do
    %{port: port} = stub_node(fun)
    %{id: "stub", scheme: "http", host: "127.0.0.1", port: port}
  end

  # /health answers; /v1/config answers as given.
  defp config_stub(status, body) do
    stub(fn
      %{request_path: "/health"} -> {200, ConfigFixture.health()}
      %{request_path: "/v1/config"} -> {status, body}
    end)
  end

  test "node a: its facts, from its own answers" do
    a = Enum.find(AnkusaConsole.Config.get().nodes, &(&1.label == "a"))

    assert {:ok, %{facts: %Facts{} = facts} = fields, nil} =
             ConfigProbe.run(a, service(), ConfigProbe.init(a))

    assert Map.keys(fields) == [:facts]
    assert facts.roles == ["dispatch", "edge", "storage"]
    assert is_binary(facts.version)
    assert facts.routes == :memory
    assert facts.sources == :node
    assert facts.overrides == :node
    assert facts.routing == :tenant_path
    assert facts.config_sources == ["dead", "orders", "plain"]
    assert facts.routes_port == 4003
    assert [%{type: :nats}, %{type: :kafka}] = facts.lifecycle_sinks
  end

  test "a fixture copy served by a stub is read as its stores say" do
    node = config_stub(200, ConfigFixture.redis_stores(ConfigFixture.body()))

    assert {:ok, %{facts: %Facts{routes: {:shared, _}, sources: {:shared, _}}}, nil} =
             ConfigProbe.run(node, service(), nil)
  end

  test "a 403 on the config forgets the facts; another failure keeps them" do
    node = config_stub(403, %{error: "forbidden", scope: "config:read"})

    assert {:ok, %{facts: nil, last_error: %Error{kind: :forbidden, scope: "config:read"}}, nil} =
             ConfigProbe.run(node, service(), nil)

    node = config_stub(500, %{error: "boom"})
    assert {:ok, fields, nil} = ConfigProbe.run(node, service(), nil)
    assert %{last_error: %Error{status: 500}} = fields
    refute Map.has_key?(fields, :facts)
  end

  test "a 401 is unauthorized; no answer is unanswered" do
    node = stub(fn _conn -> {401, %{error: "unauthenticated"}} end)
    assert {:unauthorized, %{}, nil} = ConfigProbe.run(node, service(), nil)

    node = config_stub(401, %{error: "unauthenticated"})
    assert {:unauthorized, %{}, nil} = ConfigProbe.run(node, service(), nil)

    assert {:unanswered, %Error{kind: :unreachable}, nil} =
             ConfigProbe.run(stub(:silent), service(), nil)
  end

  test "every 60 s, its deadline covering both requests" do
    assert ConfigProbe.interval_ms(nil) == 60_000
    assert ConfigProbe.timeout_ms(nil) == 7_000
  end
end
