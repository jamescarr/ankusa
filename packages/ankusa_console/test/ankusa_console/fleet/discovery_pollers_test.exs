defmodule AnkusaConsole.Fleet.DiscoveryPollersTest do
  # Discovery starting and stopping a poller per node, with made-up lookups,
  # its own registry, supervisor, tables and topic, and a probe that answers
  # at once.
  use ExUnit.Case, async: true

  alias AnkusaConsole.Credential
  alias AnkusaConsole.Fleet.{Discovery, Snapshot}

  defmodule Answers do
    @moduledoc false
    @behaviour AnkusaConsole.Fleet.Probe

    @impl true
    def init(_node), do: nil
    @impl true
    def interval_ms(_state), do: 60_000
    @impl true
    def timeout_ms(_state), do: 1_000

    @impl true
    def run(_node, _credential, state) do
      {:ok,
       %{
         health: %{instance: "default", version: "1", roles: ["edge"]},
         ready: %{status: :ready, checks: %{}, reasons: %{}},
         checked_at_ms: System.system_time(:millisecond)
       }, state}
    end
  end

  setup do
    key = System.unique_integer([:positive])
    topic = "discovery-pollers-#{key}"
    :ok = Phoenix.PubSub.subscribe(AnkusaConsole.PubSub, topic)

    owner =
      start_supervised!(
        {Agent,
         fn ->
           {Discovery.create_table(:"dp_nodes_#{key}"),
            Snapshot.create_tables(:"dp_snap_#{key}", :"dp_status_#{key}")}
         end},
        id: :tables
      )

    {nodes_table, tables} = Agent.get(owner, & &1)
    registry = :"dp_registry_#{key}"
    start_supervised!({Registry, keys: :unique, name: registry})
    supervisor = start_supervised!(DynamicSupervisor, id: :pollers)
    tasks = start_supervised!(Task.Supervisor, id: :tasks)
    {:ok, answers} = Agent.start_link(fn -> %{} end)

    pollers = [
      registry: registry,
      supervisor: supervisor,
      tables: tables,
      topic: "discovery-pollers-nodes-#{key}",
      task_supervisor: tasks,
      probes: [liveness: Answers],
      credential: Credential.service(nil)
    ]

    start = fn ->
      start_supervised!(
        {Discovery,
         name: nil,
         entries: [%{label: "svc", scheme: "http", host: "svc", port: 4002, routes_port: nil}],
         resolver: fn host -> Agent.get(answers, &Map.get(&1, host, {:error, :nxdomain})) end,
         interval_ms: 30,
         table: nodes_table,
         topic: topic,
         pollers: pollers},
        id: :discovery
      )
    end

    answer = fn value -> Agent.update(answers, &Map.put(&1, "svc", value)) end

    %{
      start: start,
      answer: answer,
      registry: registry,
      supervisor: supervisor,
      snapshots: elem(tables, 0)
    }
  end

  defp poller(registry, id) do
    case Registry.lookup(registry, id) do
      [{pid, _}] -> if Process.alive?(pid), do: pid
      [] -> nil
    end
  end

  defp eventually(fun, timeout_ms \\ 2_000) do
    deadline = System.monotonic_time(:millisecond) + timeout_ms

    Stream.repeatedly(fn ->
      Process.sleep(10)
      fun.()
    end)
    |> Enum.find(&(&1 || System.monotonic_time(:millisecond) > deadline)) ||
      flunk("the condition did not hold in time")
  end

  test "a poller per node; a node that leaves has its poller and snapshot gone first", ctx do
    ctx.answer.({:ok, [{10, 0, 0, 1}, {10, 0, 0, 2}]})
    ctx.start.()
    assert_receive {:fleet, :nodes}

    one = poller(ctx.registry, "svc@10.0.0.1")
    two = poller(ctx.registry, "svc@10.0.0.2")
    assert is_pid(one) and is_pid(two)

    eventually(fn ->
      match?(%Snapshot{status: :healthy}, Snapshot.get("svc@10.0.0.2", ctx.snapshots))
    end)

    ctx.answer.({:ok, [{10, 0, 0, 1}]})
    assert_receive {:fleet, :nodes}, 1_000

    refute Process.alive?(two)
    assert Snapshot.get("svc@10.0.0.2", ctx.snapshots) == nil
    assert poller(ctx.registry, "svc@10.0.0.1") == one
  end

  test "a poller killed outright is restarted, from its snapshot", ctx do
    ctx.answer.({:ok, [{10, 0, 0, 1}]})
    ctx.start.()
    pid = poller(ctx.registry, "svc")
    eventually(fn -> match?(%Snapshot{status: :healthy}, Snapshot.get("svc", ctx.snapshots)) end)

    Process.exit(pid, :kill)
    restarted = eventually(fn -> (new = poller(ctx.registry, "svc")) && new != pid && new end)
    assert is_pid(restarted)
    assert %Snapshot{status: :healthy} = Snapshot.get("svc", ctx.snapshots)
  end

  test "a poller that was stopped is started again by the next lookup", ctx do
    ctx.answer.({:ok, [{10, 0, 0, 1}]})
    ctx.start.()
    pid = poller(ctx.registry, "svc")

    :ok = DynamicSupervisor.terminate_child(ctx.supervisor, pid)
    restarted = eventually(fn -> (new = poller(ctx.registry, "svc")) && new != pid && new end)
    assert is_pid(restarted)
  end
end
