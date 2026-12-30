defmodule AnkusaConsole.Fleet.Probe.ReplaysTest do
  # The replays probe against stub nodes whose job lists each test scripts,
  # and against node a of the test fleet. Each test writes to its own jobs
  # table, snapshot table and "changed" topic, never the running console's.
  use AnkusaConsole.FleetCase, async: true

  alias AnkusaConsole.Api.Error
  alias AnkusaConsole.{Changed, Credential}
  alias AnkusaConsole.Fleet.{Facts, Snapshot}
  alias AnkusaConsole.Fleet.Probe.Replays

  setup do
    key = System.unique_integer([:positive])
    table = Replays.create_table(:"replays_jobs_#{key}")
    {snapshots, _statuses} = Snapshot.create_tables(:"replays_snaps_#{key}", :"replays_st_#{key}")
    topic = "changed-#{key}"
    :ok = Changed.subscribe(topic)

    state =
      Replays.init(nil,
        table: table,
        snapshots: snapshots,
        changed: [table: Changed.create_table(:"replays_changed_#{key}"), topic: topic]
      )

    %{state: state, table: table, snapshots: snapshots}
  end

  defp service, do: Credential.service(token(:service))

  defp uuid(n), do: "0190c7a2-0000-7000-8000-" <> String.pad_leading(to_string(n), 12, "0")

  defp job(n, fields \\ []) do
    Map.merge(
      %{
        "id" => uuid(n),
        "kind" => "dlq",
        "state" => "done",
        "filter" => %{"tenants" => ["acme"]},
        "rate" => 1000,
        "max_lag_ms" => 2000,
        "created_at" => 1_767_000_000_000 + n,
        "updated_at" => 1_767_000_000_000 + n,
        "finished_at" => nil,
        "moved" => n,
        "scanned" => n,
        "skipped" => 0,
        "delivered" => 0,
        "dead" => 0,
        "error" => nil
      },
      Map.new(fields, fn {k, v} -> {to_string(k), v} end)
    )
  end

  # A stub node whose `GET /v1/replays` answers what the agent holds, and
  # counts the requests.
  defp node_listing(answer) do
    {:ok, agent} = Agent.start_link(fn -> %{answer: answer, requests: 0} end)

    %{port: port} =
      stub_node(fn %{request_path: "/v1/replays"} ->
        Agent.get_and_update(agent, &{&1.answer, %{&1 | requests: &1.requests + 1}})
      end)

    node = %{id: "stub-#{port}", scheme: "http", host: "127.0.0.1", port: port}
    {node, agent}
  end

  defp set_answer(agent, answer), do: Agent.update(agent, &%{&1 | answer: answer})
  defp requests(agent), do: Agent.get(agent, & &1.requests)

  defp jobs_of(table, id) do
    case :ets.lookup(table, id) do
      [{^id, jobs}] -> jobs
      [] -> nil
    end
  end

  defp put_roles(snapshots, id, roles) do
    health = %{"instance" => id, "version" => "0.8.0", "roles" => roles}
    snapshot = %{Snapshot.new(id, 0) | facts: Facts.derive(health, %{})}
    :ets.insert(snapshots, {id, snapshot})
  end

  test "keeps a node's jobs, newest first, and announces each one that changed",
       %{state: state, table: table} do
    {node, agent} = node_listing({200, %{replays: [job(1), job(2, state: "running")]}})

    assert {:ok, %{}, %{live: true} = state} = Replays.run(node, service(), state)
    assert Enum.map(jobs_of(table, node.id), & &1.id) == [uuid(2), uuid(1)]
    assert_receive {:changed, :replay, :all}

    # The same list again: nothing written, nothing said.
    assert {:ok, %{}, ^state} = Replays.run(node, service(), state)
    refute_receive {:changed, :replay, _}, 50

    set_answer(agent, {200, %{replays: [job(1), job(2, state: "done", moved: 9)]}})
    assert {:ok, %{}, %{live: false} = state} = Replays.run(node, service(), state)
    assert_receive {:changed, :replay, id}
    assert id == uuid(2)
    refute_receive {:changed, :replay, _}, 50

    set_answer(agent, {200, %{replays: [job(2, state: "done", moved: 9)]}})
    assert {:ok, %{}, _state} = Replays.run(node, service(), state)
    assert_receive {:changed, :replay, gone}
    assert gone == uuid(1)
    assert requests(agent) == 4
  end

  test "more than 20 jobs changed at once is one :all", %{state: state} do
    # A first read with no job says nothing.
    {node, agent} = node_listing({200, %{replays: []}})
    {:ok, _fields, state} = Replays.run(node, service(), state)
    refute_receive {:changed, :replay, _}, 50

    set_answer(agent, {200, %{replays: Enum.map(1..30, &job/1)}})
    {:ok, _fields, _state} = Replays.run(node, service(), state)
    assert_receive {:changed, :replay, :all}
    refute_receive {:changed, :replay, _}, 50
  end

  test "120 jobs a node at most: every live one, then the newest finished",
       %{state: state, table: table} do
    finished = Enum.map(1..125, &job/1)
    live = [job(0, state: "paused"), job(-1, state: "running", id: uuid(999))]
    {node, _agent} = node_listing({200, %{replays: finished ++ live}})

    {:ok, _fields, %{live: true}} = Replays.run(node, service(), state)
    jobs = jobs_of(table, node.id)

    assert length(jobs) == Replays.max_jobs()
    assert Enum.count(jobs, &(&1.state in ["running", "paused"])) == 2
    refute Enum.any?(jobs, &(&1.id in [uuid(1), uuid(2), uuid(3), uuid(4), uuid(5)]))
    assert jobs == Enum.sort_by(jobs, &{&1.created_at, &1.id}, :desc)
  end

  test "a job is held to its shape: bounded, and an entry without an id dropped" do
    entry =
      job(1,
        filter: %{
          "tenants" => Enum.map(1..30, &"t#{&1}"),
          "source_id" => String.duplicate("s", 400),
          "sink" => 2,
          "body" => "never kept",
          "sinks" => [0, "x", 1]
        },
        error: String.duplicate("e", 900),
        moved: -3,
        rate: "fast"
      )

    assert [kept] = Replays.job(entry)
    assert kept.tenant_count == 30
    assert length(kept.filter["tenants"]) == 20
    assert String.length(kept.filter["source_id"]) == 256
    assert kept.filter["sink"] == 2
    assert kept.filter["sinks"] == [0, 1]
    refute Map.has_key?(kept.filter, "body")
    assert String.length(kept.error) == 500
    assert kept.moved == 0
    assert kept.rate == nil

    assert Replays.job(job(1, id: "not-a-uuid")) == []
    assert Replays.job(Map.delete(job(1), "kind")) == []
    assert Replays.job("nope") == []
  end

  test "a node without the dispatch role is not asked", %{state: state} = ctx do
    {node, agent} = node_listing({200, %{replays: [job(1)]}})
    put_roles(ctx.snapshots, node.id, ["edge"])

    assert {:ok, %{}, %{live: false}} = Replays.run(node, service(), state)
    assert requests(agent) == 0
    assert jobs_of(ctx.table, node.id) == []

    put_roles(ctx.snapshots, node.id, ["dispatch", "edge"])
    assert {:ok, %{}, _state} = Replays.run(node, service(), state)
    assert requests(agent) == 1
  end

  test "role_not_enabled and 403 empty the row; another failure keeps it",
       %{state: state, table: table} do
    {node, agent} = node_listing({200, %{replays: [job(1)]}})
    {:ok, _fields, state} = Replays.run(node, service(), state)

    set_answer(agent, {500, %{error: "boom"}})
    assert {:ok, %{last_error: %Error{status: 500}}, _state} = Replays.run(node, service(), state)
    assert [%{id: _}] = jobs_of(table, node.id)

    set_answer(agent, {200, %{nope: true}})

    assert {:ok, %{last_error: %Error{kind: :unexpected}}, _state} =
             Replays.run(node, service(), state)

    assert [%{id: _}] = jobs_of(table, node.id)

    set_answer(agent, {403, %{error: "forbidden", scope: "replays:read"}})

    assert {:ok, %{last_error: %Error{kind: :forbidden, scope: "replays:read"}}, _state} =
             Replays.run(node, service(), state)

    assert jobs_of(table, node.id) == []

    set_answer(agent, {409, %{error: "role_not_enabled", role: "dispatch"}})
    assert {:ok, %{}, %{live: false}} = Replays.run(node, service(), state)

    set_answer(agent, {401, %{error: "unauthenticated"}})
    assert {:unauthorized, %{}, _state} = Replays.run(node, service(), state)

    %{port: port} = stub_node(:silent)
    silent = %{id: "silent", scheme: "http", host: "127.0.0.1", port: port}

    assert {:unanswered, %Error{kind: :unreachable}, _state} =
             Replays.run(silent, service(), state)
  end

  test "every 5 s while a job is live, else every 30 s, within 5 s", %{state: state} do
    assert Replays.interval_ms(state) == 30_000
    assert Replays.interval_ms(%{state | live: true}) == 5_000
    assert Replays.timeout_ms(state) == 5_000
  end

  test "node a: its jobs", %{state: state, table: table} do
    a = Enum.find(AnkusaConsole.Config.get().nodes, &(&1.label == "a"))

    assert {:ok, fields, _state} = Replays.run(a, service(), state)
    refute Map.has_key?(fields, :last_error)
    assert is_list(jobs_of(table, "a"))
  end
end
