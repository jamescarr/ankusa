defmodule AnkusaConsole.Fleet.Probe.LivenessTest do
  # The liveness probe against node a of the test fleet, and against stub
  # nodes for what a healthy fleet does not answer.
  use AnkusaConsole.FleetCase, async: true

  alias AnkusaConsole.Api.Error
  alias AnkusaConsole.{Config, Credential}
  alias AnkusaConsole.Fleet.Probe.Liveness

  defp service, do: Credential.service(token(:service))

  defp stub(fun) do
    %{port: port} = stub_node(fun)
    %{id: "stub", scheme: "http", host: "127.0.0.1", port: port}
  end

  # /health answers; /ready answers as given.
  defp ready_stub(status, body) do
    stub(fn
      %{request_path: "/health"} -> {200, %{status: "ok", instance: "default", roles: ["edge"]}}
      %{request_path: "/ready"} -> {status, body}
    end)
  end

  test "node a: its roles, version and instance, and every check ok" do
    a = Enum.find(Config.get().nodes, &(&1.label == "a"))

    assert {:ok, fields, nil} = Liveness.run(a, service(), Liveness.init(a))
    assert fields.health.roles == ["dispatch", "edge", "storage"]
    assert is_binary(fields.health.version) and is_binary(fields.health.instance)
    assert fields.ready.status == :ready
    assert fields.ready.checks != %{}
    assert Enum.all?(fields.ready.checks, fn {_check, state} -> state == "ok" end)
    assert is_integer(fields.checked_at_ms)
    refute Map.has_key?(fields, :last_error)
  end

  test "a 503 readiness report is read, with its checks and reasons" do
    node =
      ready_stub(503, %{
        status: "unavailable",
        instance: "default",
        store: "failing",
        disk: "ok",
        reasons: %{store: "no_space"}
      })

    assert {:ok, %{ready: ready}, nil} = Liveness.run(node, service(), nil)

    assert ready == %{
             status: :unavailable,
             checks: %{"store" => "failing", "disk" => "ok"},
             reasons: %{"store" => "no_space"}
           }
  end

  test "draining is draining; an unknown status is unavailable" do
    node = ready_stub(503, %{status: "draining", drain: "draining"})
    assert {:ok, %{ready: %{status: :draining}}, nil} = Liveness.run(node, service(), nil)

    node = ready_stub(200, %{status: "who-knows"})
    assert {:ok, %{ready: %{status: :unavailable}}, nil} = Liveness.run(node, service(), nil)
  end

  test "what a node lists is bounded and never made an atom" do
    checks = Map.new(1..20, &{"check#{&1}", "ok"})
    node = ready_stub(200, Map.merge(checks, %{status: "ready", reasons: "not a map"}))

    assert {:ok, %{ready: ready}, nil} = Liveness.run(node, service(), nil)
    assert map_size(ready.checks) == 16
    assert ready.reasons == %{}
  end

  test "a /ready that fails leaves the node answered, not ready, with the error" do
    node = ready_stub(500, %{error: "boom"})

    assert {:ok, %{ready: nil, last_error: %Error{status: 500}, health: health}, nil} =
             Liveness.run(node, service(), nil)

    assert health.roles == ["edge"]
  end

  test "a 401 on /health or on /ready is unauthorized" do
    node = stub(fn _conn -> {401, %{error: "unauthenticated"}} end)
    assert {:unauthorized, %{}, nil} = Liveness.run(node, service(), nil)

    node = ready_stub(401, %{error: "unauthenticated"})
    assert {:unauthorized, %{health: _}, nil} = Liveness.run(node, service(), nil)
  end

  test "a node that never answers, or a closed port, is unanswered within 3 s" do
    node = stub(:silent)
    started = System.monotonic_time(:millisecond)
    assert {:unanswered, %Error{kind: :unreachable}, nil} = Liveness.run(node, service(), nil)
    assert System.monotonic_time(:millisecond) - started < 3_000

    {:ok, socket} = :gen_tcp.listen(0, ip: {127, 0, 0, 1})
    {:ok, port} = :inet.port(socket)
    :gen_tcp.close(socket)
    closed = %{id: "closed", scheme: "http", host: "127.0.0.1", port: port}

    assert {:unanswered, %Error{kind: :unreachable} = error, nil} =
             Liveness.run(closed, service(), nil)

    assert Error.not_sent?(error)
  end

  test "a run's deadline covers its two requests" do
    assert Liveness.timeout_ms(nil) == 4_000
    assert Liveness.interval_ms(nil) == 5_000
  end
end
