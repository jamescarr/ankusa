defmodule AnkusaConsole.Fleet.PollerTest do
  # A poller over scripted probes: each test has its own tables, topic, task
  # supervisor and node, and short timings.
  use ExUnit.Case, async: true

  import ExUnit.CaptureLog

  alias AnkusaConsole.Api.Error
  alias AnkusaConsole.Credential
  alias AnkusaConsole.Fleet.{Facts, Poller, Snapshot}

  defmodule Script do
    @moduledoc false
    # Each run of a probe takes the next answer from that probe's script (or
    # its default), tells the test it ran, and acts it out.

    alias AnkusaConsole.Api.Error

    def init(name, node), do: {name, node.script}
    def interval_ms({name, script}), do: Agent.get(script, & &1[name].interval)
    def timeout_ms({name, script}), do: Agent.get(script, & &1[name].timeout)

    def run({name, script} = state, node) do
      {answer, test} =
        Agent.get_and_update(script, fn all ->
          case all[name].queue do
            [next | rest] -> {{next, all.test}, put_in(all, [name, :queue], rest)}
            [] -> {{all[name].default, all.test}, all}
          end
        end)

      send(test, {:ran, node.id, name, self()})
      act(answer, state)
    end

    def healthy_fields(version \\ "1") do
      %{
        health: %{instance: "default", version: version, roles: ["edge"]},
        ready: %{status: :ready, checks: %{"store" => "ok"}, reasons: %{}},
        checked_at_ms: System.system_time(:millisecond)
      }
    end

    defp act({:sleep, ms, answer}, state) do
      Process.sleep(ms)
      act(answer, state)
    end

    defp act(:raise, _state), do: raise("the secret-token was in here")
    defp act({:ok, fields}, state), do: {:ok, fields, state}
    defp act(:healthy, state), do: {:ok, healthy_fields(), state}
    defp act(:unauthorized, state), do: {:unauthorized, %{}, state}

    defp act(:unanswered, state),
      do: {:unanswered, Error.unreachable("scripted", :econnrefused), state}
  end

  defmodule Live do
    @moduledoc false
    @behaviour AnkusaConsole.Fleet.Probe
    alias AnkusaConsole.Fleet.PollerTest.Script

    @impl true
    def init(node), do: Script.init(:liveness, node)
    @impl true
    def interval_ms(state), do: Script.interval_ms(state)
    @impl true
    def timeout_ms(state), do: Script.timeout_ms(state)
    @impl true
    def run(node, _credential, state), do: Script.run(state, node)
  end

  defmodule Second do
    @moduledoc false
    @behaviour AnkusaConsole.Fleet.Probe
    alias AnkusaConsole.Fleet.PollerTest.Script

    @impl true
    def init(node), do: Script.init(:second, node)
    @impl true
    def interval_ms(state), do: Script.interval_ms(state)
    @impl true
    def timeout_ms(state), do: Script.timeout_ms(state)
    @impl true
    def run(node, _credential, state), do: Script.run(state, node)
  end

  defmodule Slowing do
    @moduledoc false
    # A probe whose state carries its interval: 10 s until its first run, which
    # shortens it to 50 ms.
    @behaviour AnkusaConsole.Fleet.Probe

    @impl true
    def init(_node), do: 10_000
    @impl true
    def interval_ms(ms), do: ms
    @impl true
    def timeout_ms(_ms), do: 1_000
    @impl true
    def run(node, _credential, _ms) do
      send(node.test, {:ran, node.id, :second, self()})
      {:ok, %{}, 50}
    end
  end

  setup do
    key = System.unique_integer([:positive])

    # The tables belong to a process that outlives every poller of the test.
    owner =
      start_supervised!(
        {Agent, fn -> Snapshot.create_tables(:"poller_snap_#{key}", :"poller_status_#{key}") end},
        id: :tables
      )

    topic = "poller-test-#{key}"
    :ok = Phoenix.PubSub.subscribe(AnkusaConsole.PubSub, topic)
    tasks = start_supervised!(Task.Supervisor, id: :tasks)
    %{tables: Agent.get(owner, & &1), topic: topic, tasks: tasks, id: "node-#{key}"}
  end

  @probe_defaults %{queue: [], default: :healthy, interval: 10_000, timeout: 1_000}

  defp script(liveness, second) do
    test = self()

    spec = %{
      test: test,
      liveness: Map.merge(@probe_defaults, liveness),
      second: Map.merge(@probe_defaults, second || %{})
    }

    start_supervised!({Agent, fn -> spec end}, id: make_ref())
  end

  defp poller_opts(ctx, liveness, second, opts) do
    script = script(liveness, second)
    probes = if second, do: [liveness: Live, second: Second], else: [liveness: Live]
    node = %{id: ctx.id, scheme: "http", host: "127.0.0.1", port: 1, script: script}

    opts =
      Keyword.merge(
        [
          node: node,
          name: nil,
          credential: Credential.service(nil),
          probes: probes,
          tables: ctx.tables,
          topic: ctx.topic,
          task_supervisor: ctx.tasks,
          changed_topic: nil,
          discovery: nil,
          gap_ms: 100,
          window_ms: 200,
          retry_ms: 300
        ],
        opts
      )

    {opts, script}
  end

  # The poller and its script.
  defp start_poller(ctx, liveness, second \\ nil, opts \\ []) do
    {opts, script} = poller_opts(ctx, liveness, second, opts)
    {start_supervised!({Poller, opts}, id: :poller), script}
  end

  defp set_default(script, name, answer),
    do: Agent.update(script, &put_in(&1, [name, :default], answer))

  defp snapshot(ctx), do: Snapshot.get(ctx.id, elem(ctx.tables, 0))

  defp eventually(fun, timeout_ms \\ 3_000) do
    deadline = System.monotonic_time(:millisecond) + timeout_ms
    wait(fun, deadline)
  end

  defp wait(fun, deadline) do
    cond do
      fun.() ->
        :ok

      System.monotonic_time(:millisecond) > deadline ->
        flunk("the condition did not hold in time")

      true ->
        Process.sleep(10)
        wait(fun, deadline)
    end
  end

  defp status(ctx), do: snapshot(ctx).status

  test "a node is connecting until its first answer, which is written and announced once",
       ctx do
    %{id: id} = ctx
    start_poller(ctx, %{queue: [{:sleep, 200, :healthy}]})

    assert %Snapshot{status: :connecting, health: nil} = snapshot(ctx)
    assert Snapshot.statuses(elem(ctx.tables, 1)) == %{id => :connecting}

    assert_receive {:fleet, :node, ^id}, 1_000

    assert %Snapshot{status: :healthy, health: %{roles: ["edge"]}, last_error: nil} =
             snapshot(ctx)

    assert Snapshot.statuses(elem(ctx.tables, 1)) == %{id => :healthy}
    refute_receive {:fleet, :node, ^id}, 400
  end

  test "a run that changes only the age of the answer is written and not announced", ctx do
    %{id: id} = ctx
    {pid, _} = start_poller(ctx, %{})
    assert_receive {:ran, ^id, :liveness, _}, 1_000
    assert_receive {:fleet, :node, ^id}, 1_000
    before = snapshot(ctx).checked_at_ms

    Process.sleep(150)
    Poller.poke(pid, :liveness)
    assert_receive {:ran, ^id, :liveness, _}, 1_000
    eventually(fn -> snapshot(ctx).checked_at_ms > before end)
    refute_receive {:fleet, :node, ^id}, 400
  end

  test "two changes in one window are announced once, at its end", ctx do
    %{id: id} = ctx

    queue = [:healthy, {:ok, Script.healthy_fields("2")}, {:ok, Script.healthy_fields("3")}]
    {pid, _} = start_poller(ctx, %{queue: queue}, nil, gap_ms: 50, window_ms: 1_000)
    assert_receive {:ran, ^id, :liveness, _}, 1_000
    assert_receive {:fleet, :node, ^id}, 1_000

    for _ <- 1..2 do
      Poller.poke(pid, :liveness)
      assert_receive {:ran, ^id, :liveness, _}, 1_000
    end

    eventually(fn -> snapshot(ctx).health.version == "3" end)
    refute_receive {:fleet, :node, ^id}, 500
    assert_receive {:fleet, :node, ^id}, 1_000
    refute_receive {:fleet, :node, ^id}, 300
  end

  test "a status change is announced at once, or at the end of a window already used",
       ctx do
    %{id: id} = ctx
    degraded = put_in(Script.healthy_fields(), [:ready, :checks, "archive"], "failing")

    {pid, _} =
      start_poller(ctx, %{queue: [:healthy, {:ok, degraded}]}, nil, gap_ms: 50, window_ms: 1_000)

    assert_receive {:fleet, :node, ^id}, 1_000
    Poller.poke(pid, :liveness)
    eventually(fn -> status(ctx) == :degraded end)

    refute_receive {:fleet, :node, ^id}, 600
    assert_receive {:fleet, :node, ^id}, 1_000
  end

  test "ten pokes in the second after a run cause one run", ctx do
    %{id: id} = ctx
    {pid, _} = start_poller(ctx, %{}, nil, gap_ms: 300)
    assert_receive {:ran, ^id, :liveness, _}, 1_000

    for _ <- 1..10, do: Poller.poke(pid, :liveness)

    assert_receive {:ran, ^id, :liveness, _}, 1_000
    refute_receive {:ran, ^id, :liveness, _}, 600
  end

  test "pokes during a run cause exactly one more after it", ctx do
    %{id: id} = ctx
    {pid, _} = start_poller(ctx, %{queue: [{:sleep, 300, :healthy}]}, nil, gap_ms: 50)
    assert_receive {:ran, ^id, :liveness, _}, 1_000

    for _ <- 1..3, do: Poller.poke(pid, :liveness)

    assert_receive {:ran, ^id, :liveness, _}, 1_000
    refute_receive {:ran, ^id, :liveness, _}, 400
  end

  test "a poke for a probe the poller does not have, or a node with none, does nothing", ctx do
    %{id: id} = ctx
    {pid, _} = start_poller(ctx, %{})
    assert_receive {:ran, ^id, :liveness, _}, 1_000
    Process.sleep(150)

    assert Poller.poke(pid, :audit) == :ok
    assert Poller.poke("no-such-node", :liveness) == :ok
    refute_receive {:ran, _, _, _}, 300
    assert Process.alive?(pid)
  end

  test "a node_config change for this node, or for all, runs the config probe at once", ctx do
    %{id: id} = ctx
    changed = "poller-changed-#{id}"

    {pid, _} =
      start_poller(ctx, %{}, %{},
        probes: [liveness: Live, config: Second],
        changed_topic: changed,
        gap_ms: 50
      )

    assert_receive {:ran, ^id, :second, _}, 1_000
    Process.sleep(100)

    for message <- [
          {:changed, :node_config, "another-node"},
          {:changed, :tenant, id},
          {:changed, :node_config, id},
          {:changed, :node_config, :all}
        ] do
      Phoenix.PubSub.broadcast(AnkusaConsole.PubSub, changed, message)
      Process.sleep(100)
    end

    assert_receive {:ran, ^id, :second, _}, 1_000
    assert_receive {:ran, ^id, :second, _}, 1_000
    refute_receive {:ran, ^id, :second, _}, 300
    assert Process.alive?(pid)
  end

  test "a routes port in the facts goes to discovery", ctx do
    %{id: id} = ctx
    fields = Map.put(Script.healthy_fields(), :facts, %Facts{routes_port: 4003})
    start_poller(ctx, %{queue: [{:ok, fields}]}, nil, discovery: self())

    assert_receive {:"$gen_cast", {:routes_port, ^id, 4003}}, 1_000
    assert snapshot(ctx).facts.routes_port == 4003
  end

  test "a run that changes its probe's interval moves the next run to it", ctx do
    %{id: id} = ctx
    {opts, _script} = poller_opts(ctx, %{}, nil, probes: [liveness: Live, second: Slowing])
    node = Map.put(opts[:node], :test, self())
    start_supervised!({Poller, Keyword.put(opts, :node, node)}, id: :poller)

    assert_receive {:ran, ^id, :second, _}, 1_000
    assert_receive {:ran, ^id, :second, _}, 1_000
  end

  test "a run never overlaps the next, however short the interval", ctx do
    %{id: id} = ctx
    start_poller(ctx, %{queue: [{:sleep, 400, :healthy}], interval: 50}, nil, gap_ms: 50)

    assert_receive {:ran, ^id, :liveness, _}, 1_000
    started = System.monotonic_time(:millisecond)
    assert_receive {:ran, ^id, :liveness, _}, 2_000
    assert System.monotonic_time(:millisecond) - started >= 440
  end

  test "a run past its deadline is shut down and counted unanswered", ctx do
    %{id: id} = ctx
    second = %{queue: [{:sleep, 5_000, :healthy}], timeout: 100}
    start_poller(ctx, %{}, second)

    assert_receive {:ran, ^id, :second, task}, 1_000
    eventually(fn -> match?(%Error{reason: :probe_timeout}, snapshot(ctx).last_error) end)
    refute Process.alive?(task)
    assert status(ctx) == :healthy
  end

  test "another probe's miss asks the liveness probe, and is dropped when it misses too", ctx do
    %{id: id} = ctx
    liveness = %{queue: [:healthy], default: :unanswered, interval: 10_000}
    start_poller(ctx, liveness, %{queue: [:unanswered], interval: 10_000}, gap_ms: 50)

    assert_receive {:fleet, :node, ^id}, 1_000
    assert_receive {:ran, ^id, :second, _}, 1_000

    # The first run, then the one the miss asked for.
    assert_receive {:ran, ^id, :liveness, _}, 1_000
    assert_receive {:ran, ^id, :liveness, _}, 1_000
    Process.sleep(100)

    assert %Snapshot{status: :healthy, last_error: nil} = snapshot(ctx)
    refute_receive {:fleet, :node, ^id}, 300
  end

  test "a probe that raises leaves the poller running and logs no more than its name", ctx do
    log =
      capture_log(fn ->
        {pid, _} = start_poller(ctx, %{}, %{queue: [:raise]})
        eventually(fn -> match?(%Error{reason: :probe_crashed}, snapshot(ctx).last_error) end)
        assert Process.alive?(pid)
      end)

    [line] = log |> String.split("\n") |> Enum.filter(&(&1 =~ "probe second of"))
    assert line =~ "crashed: RuntimeError"
    refute line =~ "secret-token"
  end

  test "three misses in a row make it unreachable, once; the other probes wait; an answer brings it back",
       ctx do
    %{id: id} = ctx
    liveness = %{queue: [:healthy], default: :unanswered, interval: 150}
    {pid, script} = start_poller(ctx, liveness, %{}, gap_ms: 20)

    assert_receive {:fleet, :node, ^id}, 1_000
    assert_receive {:ran, ^id, :second, _}, 1_000

    # The answer, then misses one and two, which change nothing.
    for _ <- 1..3, do: assert_receive({:ran, ^id, :liveness, _}, 1_000)
    assert status(ctx) == :healthy

    assert_receive {:fleet, :node, ^id}, 1_000

    assert %Snapshot{status: :unreachable, last_error: %Error{reason: :econnrefused}} =
             snapshot(ctx)

    refute_receive {:fleet, :node, ^id}, 500

    Poller.poke(pid, :second)
    refute_receive {:ran, ^id, :second, _}, 300

    set_default(script, :liveness, :healthy)
    assert_receive {:ran, ^id, :second, _}, 1_000
    assert_receive {:fleet, :node, ^id}, 1_000
    assert %Snapshot{status: :healthy, last_error: nil} = snapshot(ctx)
  end

  test "a 401 is unauthorized: the other probes wait for the slow retry, which clears it",
       ctx do
    %{id: id} = ctx
    {pid, _} = start_poller(ctx, %{}, %{queue: [:unauthorized]}, retry_ms: 700)

    eventually(fn -> status(ctx) == :unauthorized end)
    assert %Error{kind: :unauthorized, status: 401} = snapshot(ctx).last_error
    assert_receive {:ran, ^id, :second, _}, 1_000

    Poller.poke(pid, :second)
    refute_receive {:ran, ^id, :second, _}, 400
    assert_receive {:ran, ^id, :second, _}, 1_000
    eventually(fn -> status(ctx) == :healthy end)
    assert snapshot(ctx).last_error == nil
  end

  test "a poller that restarts starts from the snapshot in the table", ctx do
    %{id: id} = ctx
    start_poller(ctx, %{})
    assert_receive {:fleet, :node, ^id}, 1_000
    stop_supervised!(:poller)

    {opts, _script} = poller_opts(ctx, %{queue: [{:sleep, 300, :healthy}]}, nil, [])
    start_supervised!({Poller, opts}, id: :again)
    assert status(ctx) == :healthy
  end

  test "start/2 under a supervisor is idempotent; poke/3 by id; stop/2 removes the rows",
       ctx do
    %{id: id} = ctx
    registry = :"pollers_#{id}"
    start_supervised!({Registry, keys: :unique, name: registry})
    supervisor = start_supervised!(DynamicSupervisor, id: :pollers)
    {opts, _script} = poller_opts(ctx, %{}, nil, registry: registry)
    opts = Keyword.delete(opts, :name)
    {node, opts} = Keyword.pop(opts, :node)
    opts = [supervisor: supervisor] ++ opts

    assert {:ok, pid} = Poller.start(node, opts)
    assert {:ok, ^pid} = Poller.start(node, opts)
    assert_receive {:ran, ^id, :liveness, _}, 1_000
    Process.sleep(150)

    Poller.poke(id, :liveness, registry: registry)
    assert_receive {:ran, ^id, :liveness, _}, 1_000

    assert Poller.stop(id, opts) == :ok
    refute Process.alive?(pid)
    assert snapshot(ctx) == nil
    assert Snapshot.statuses(elem(ctx.tables, 1)) == %{}
  end
end
