defmodule AnkusaConsole.Fleet.Probe.QueueTest do
  # The queue probe against node a of the test fleet, and against stub nodes
  # for a node without a queue and the answers a healthy fleet does not give.
  use AnkusaConsole.FleetCase, async: true

  alias AnkusaConsole.Api.Error
  alias AnkusaConsole.Credential
  alias AnkusaConsole.Fleet.Probe.Queue

  defp service, do: Credential.service(token(:service))

  defp stub(status, body) do
    %{port: port} = stub_node(fn %{request_path: "/v1/wal"} -> {status, body} end)
    %{id: "stub", scheme: "http", host: "127.0.0.1", port: port}
  end

  test "node a: its queue numbers" do
    a = Enum.find(AnkusaConsole.Config.get().nodes, &(&1.label == "a"))

    assert {:ok, %{wal: wal} = fields, nil} = Queue.run(a, service(), Queue.init(a))
    assert Map.keys(fields) == [:wal]
    assert Enum.all?(Map.values(wal), &(is_integer(&1) and &1 >= 0))
    assert Enum.sort(Map.keys(wal)) == [:deliveries, :disk_bytes, :hooks, :next_seq]
  end

  test "a node without a queue is disabled; an unreachable store is all nil" do
    assert {:ok, %{wal: :disabled}, nil} =
             Queue.run(stub(409, %{error: "wal_disabled"}), service(), nil)

    assert {:ok, %{wal: wal}, nil} =
             Queue.run(stub(200, %{instance: "default", wal: %{}}), service(), nil)

    assert wal == %{next_seq: nil, hooks: nil, deliveries: nil, disk_bytes: nil}

    body = %{instance: "default", wal: %{next_seq: -1, hooks: "many", deliveries: 2}}
    assert {:ok, %{wal: wal}, nil} = Queue.run(stub(200, body), service(), nil)
    assert wal == %{next_seq: nil, hooks: nil, deliveries: 2, disk_bytes: nil}
  end

  test "a 403 forgets the queue; another failure keeps it; 401 and no answer" do
    node = stub(403, %{error: "forbidden", scope: "metrics:read"})

    assert {:ok, %{wal: nil, last_error: %Error{kind: :forbidden}}, nil} =
             Queue.run(node, service(), nil)

    assert {:ok, fields, nil} = Queue.run(stub(500, %{error: "boom"}), service(), nil)
    assert %{last_error: %Error{status: 500}} = fields
    refute Map.has_key?(fields, :wal)

    assert {:unauthorized, %{}, nil} =
             Queue.run(stub(401, %{error: "unauthenticated"}), service(), nil)

    %{port: port} = stub_node(:silent)
    silent = %{id: "silent", scheme: "http", host: "127.0.0.1", port: port}
    assert {:unanswered, %Error{kind: :unreachable}, nil} = Queue.run(silent, service(), nil)
  end

  test "every 5 s, within 5 s" do
    assert Queue.interval_ms(nil) == 5_000
    assert Queue.timeout_ms(nil) == 5_000
  end
end
