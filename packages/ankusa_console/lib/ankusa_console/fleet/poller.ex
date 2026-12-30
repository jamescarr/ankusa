defmodule AnkusaConsole.Fleet.Poller do
  @moduledoc """
  One process per node that keeps its snapshot (`AnkusaConsole.Fleet.Snapshot`)
  current, by running the node's probes (`AnkusaConsole.Fleet.Probe`) with the
  service credential.

  `AnkusaConsole.Fleet.Discovery` starts one under
  `AnkusaConsole.Fleet.PollerSupervisor` for every node and stops it when the
  node leaves, which also deletes the node's rows.

  ## Runs

  Each probe runs on its own interval with ±10 % jitter, as a task under
  `AnkusaConsole.TaskSupervisor`: at most one run of a probe at a time, and a
  run shut down 1 s past its probe's `timeout_ms/1` counts as unanswered, as
  does a run that crashed. A probe starts no sooner than 1 s after its previous
  run ended; a tick or a poke (`poke/3`, `AnkusaConsole.Fleet.poke/2`) that
  comes during a run or that second causes exactly one run after it. A poke for
  a probe this poller does not have is ignored. A run that changes its probe's
  interval (the metrics probe slows down after a slow scrape) moves that
  probe's next run to the new interval.

  A `{:changed, :node_config, id}` on `"changed"` for this node (or `:all`)
  is a poke of the config probe: the node's config may have changed, so its
  facts are read again at once.

  The liveness probe always runs. While the node is unreachable (three
  liveness probes in a row unanswered) the other probes run nothing; while a
  probe is answered `401` they run only every 30 s and pokes for them are
  ignored. When the node comes back, or the `401` clears, they run at once.

  The liveness probe alone says whether the node is there. Another probe's
  run that goes unanswered asks for a liveness run and waits for it: when one
  that started after the miss answers, the miss is that probe's error; when
  the liveness probe misses too, it is dropped. So a node that goes away is
  announced once, as unreachable, and not first as a failing probe.

  ## What it writes and says

  Every result that changes the snapshot is written to the two tables. A
  change other than `checked_at_ms` alone is announced as
  `{:fleet, :node, node_id}` on `"fleet"`, at most once a second: a status
  change at once when nothing was sent in the last second, anything else at
  the end of the second.

  When the config probe reads the port the node's route-management listener
  binds (`facts.routes_port`), the poller hands it to
  `AnkusaConsole.Fleet.Discovery.learn_routes_port/3`, which keeps it for a
  node whose entry gave no routes port.

  A poller that restarts starts from the snapshot in the table.
  """

  use GenServer

  require Logger

  alias AnkusaConsole.{Api, Changed, Config, Credential}
  alias AnkusaConsole.Api.Error
  alias AnkusaConsole.Fleet.{Discovery, Facts, Probe, Snapshot}

  # The probes every poller runs, in order (the snapshot's `last_error` is the
  # first one's). Each later bullet appends its own.
  @probes [
    liveness: AnkusaConsole.Fleet.Probe.Liveness,
    config: AnkusaConsole.Fleet.Probe.Config,
    queue: AnkusaConsole.Fleet.Probe.Queue,
    metrics: AnkusaConsole.Fleet.Probe.Metrics,
    audit: AnkusaConsole.Fleet.Probe.Audit,
    replays: AnkusaConsole.Fleet.Probe.Replays
  ]

  @registry AnkusaConsole.Fleet.Pollers
  @supervisor AnkusaConsole.Fleet.PollerSupervisor
  @task_supervisor AnkusaConsole.TaskSupervisor
  @topic "fleet"
  @changed_topic "changed"

  @gap_ms 1_000
  @window_ms 1_000
  @retry_ms 30_000
  @overdue_grace_ms 1_000
  @max_misses 3

  @doc "The probes every poller runs, as `name: module`, in order."
  @spec probes() :: keyword(module())
  def probes, do: @probes

  @doc """
  Start the poller of `node` under the pollers' supervisor; `{:ok, pid}` also
  when it runs already. `opts` are `start_link/1`'s, and `:supervisor`.
  """
  @spec start(Api.node_ref(), keyword()) :: {:ok, pid()} | {:error, term()}
  def start(node, opts \\ []) do
    {supervisor, opts} = Keyword.pop(opts, :supervisor, @supervisor)

    case DynamicSupervisor.start_child(supervisor, {__MODULE__, [node: node] ++ opts}) do
      {:ok, pid} ->
        {:ok, pid}

      {:error, {:already_started, pid}} ->
        {:ok, pid}

      {:error, reason} = error ->
        Logger.warning("the poller of #{Api.node_id(node)} did not start: #{inspect(reason)}")
        error
    end
  end

  @doc """
  Stop the poller of a node and delete its snapshot and its replay jobs.
  Options: `:registry`, `:supervisor`, `:tables`, `:replays` (the jobs' table).
  """
  @spec stop(String.t(), keyword()) :: :ok
  def stop(node_id, opts \\ []) do
    supervisor = Keyword.get(opts, :supervisor, @supervisor)

    for {pid, _value} <- Registry.lookup(Keyword.get(opts, :registry, @registry), node_id),
        do: DynamicSupervisor.terminate_child(supervisor, pid)

    Snapshot.delete(node_id, Keyword.get(opts, :tables, Snapshot.tables()))
    Probe.Replays.delete(node_id, Keyword.get(opts, :replays, Probe.Replays.table()))
    :ok
  end

  @doc """
  Ask a poller, by pid or by node id, to run one probe now. An id with no
  poller, or a probe it does not have, is ignored. Option: `:registry`.
  """
  @spec poke(pid() | String.t(), atom(), keyword()) :: :ok
  def poke(poller, probe, opts \\ [])
  def poke(pid, probe, _opts) when is_pid(pid), do: GenServer.cast(pid, {:poke, probe})

  def poke(node_id, probe, opts) when is_binary(node_id) do
    case Registry.lookup(Keyword.get(opts, :registry, @registry), node_id) do
      [{pid, _value}] -> poke(pid, probe)
      [] -> :ok
    end
  end

  @doc """
  Start a poller. Options: `:node` (required); `:credential` (the service
  credential); `:probes` (`probes/0`); `:tables`
  (`AnkusaConsole.Fleet.Snapshot.tables/0`); `:topic` (`#{inspect(@topic)}`);
  `:changed_topic`, where it hears `{:changed, :node_config, _}`
  (`#{inspect(@changed_topic)}`; `nil` for none); `:discovery`, the process
  told a routes port the node's config gives (`AnkusaConsole.Fleet.Discovery`;
  `nil` for none); `:registry` (`#{inspect(@registry)}`); `:name` (the node's
  id in the registry; `nil` for none); `:task_supervisor`
  (`#{inspect(@task_supervisor)}`); and `:gap_ms` (#{@gap_ms}), `:window_ms`
  (#{@window_ms}), `:retry_ms` (#{@retry_ms}).
  """
  @spec start_link(keyword()) :: GenServer.on_start()
  def start_link(opts) do
    node = Keyword.fetch!(opts, :node)
    registry = Keyword.get(opts, :registry, @registry)
    name = Keyword.get(opts, :name, {:via, Registry, {registry, Api.node_id(node)}})
    GenServer.start_link(__MODULE__, opts, if(name, do: [name: name], else: []))
  end

  @impl true
  def init(opts) do
    node = Keyword.fetch!(opts, :node)
    id = Api.node_id(node)
    tables = Keyword.get(opts, :tables, Snapshot.tables())
    probes = Keyword.get(opts, :probes, @probes)

    snapshot =
      Snapshot.get(id, elem(tables, 0)) || Snapshot.new(id, System.system_time(:millisecond))

    Snapshot.put(snapshot, tables)

    case Keyword.get(opts, :changed_topic, @changed_topic) do
      nil -> :ok
      topic -> :ok = Changed.subscribe(topic)
    end

    state = %{
      node: node,
      id: id,
      credential: Keyword.get_lazy(opts, :credential, &service_credential/0),
      tables: tables,
      topic: Keyword.get(opts, :topic, @topic),
      discovery: Keyword.get(opts, :discovery, Discovery),
      task_supervisor: Keyword.get(opts, :task_supervisor, @task_supervisor),
      gap_ms: Keyword.get(opts, :gap_ms, @gap_ms),
      window_ms: Keyword.get(opts, :window_ms, @window_ms),
      retry_ms: Keyword.get(opts, :retry_ms, @retry_ms),
      order: Keyword.keys(probes),
      probes: Map.new(probes, fn {name, module} -> {name, new_probe(module, node)} end),
      misses: if(snapshot.status == :unreachable, do: @max_misses, else: 0),
      refused: MapSet.new(),
      snapshot: snapshot,
      sent_at: nil,
      flush: nil
    }

    {:ok, state, {:continue, :start}}
  end

  defp service_credential, do: Credential.service(Config.get().service_token)

  defp new_probe(module, node) do
    %{
      module: module,
      state: module.init(node),
      task: nil,
      pending: false,
      ended_at: nil,
      tick: nil,
      gap: nil,
      started_at: nil,
      error: nil,
      held: nil
    }
  end

  @impl true
  def handle_continue(:start, state),
    do: {:noreply, Enum.reduce(state.order, state, &arm_tick(&2, &1, 0))}

  @impl true
  def handle_cast({:poke, name}, state) do
    if pokeable?(state, name),
      do: {:noreply, request_run(state, name)},
      else: {:noreply, state}
  end

  @impl true
  def handle_info({:timeout, ref, {:tick, name}}, state) do
    case state.probes do
      %{^name => %{tick: ^ref}} ->
        state = arm_tick(state, name, next_delay(state, name))

        if runnable?(state, name),
          do: {:noreply, request_run(state, name)},
          else: {:noreply, state}

      _stale ->
        {:noreply, state}
    end
  end

  def handle_info({:timeout, ref, {:gap, name}}, state) do
    case state.probes do
      %{^name => %{gap: ^ref} = probe} ->
        state = put_probe(state, name, %{probe | gap: nil})

        if probe.pending and probe.task == nil and runnable?(state, name),
          do: {:noreply, start_run(state, name)},
          else: {:noreply, put_probe(state, name, %{probe | gap: nil, pending: false})}

      _stale ->
        {:noreply, state}
    end
  end

  def handle_info({:timeout, ref, {:overdue, name}}, state) do
    case state.probes do
      %{^name => %{task: {task_ref, pid, ^ref}} = probe} ->
        Process.exit(pid, :kill)
        Process.demonitor(task_ref, [:flush])
        error = Error.unreachable(state.id, :probe_timeout)
        {:noreply, finish(state, name, {:unanswered, error, probe.state})}

      _stale ->
        {:noreply, state}
    end
  end

  def handle_info({:timeout, ref, :flush}, %{flush: ref} = state),
    do: {:noreply, send_now(%{state | flush: nil})}

  def handle_info({:changed, :node_config, key}, state) when key == :all or key == state.id,
    do: handle_cast({:poke, :config}, state)

  def handle_info({ref, result}, state) when is_reference(ref) do
    case find_task(state, ref) do
      {name, %{task: {_ref, _pid, overdue}}} ->
        Process.demonitor(ref, [:flush])
        :erlang.cancel_timer(overdue)
        {:noreply, finish(state, name, result)}

      nil ->
        {:noreply, state}
    end
  end

  def handle_info({:DOWN, ref, :process, _pid, reason}, state) do
    case find_task(state, ref) do
      {name, %{task: {_ref, _pid, overdue}} = probe} ->
        :erlang.cancel_timer(overdue)

        # The exception's name only: its message or an exit's term may carry
        # what the request carried.
        Logger.warning("probe #{name} of #{state.id} crashed: #{crash(reason)}")

        error = Error.unreachable(state.id, :probe_crashed)
        {:noreply, finish(state, name, {:unanswered, error, probe.state})}

      nil ->
        {:noreply, state}
    end
  end

  def handle_info(_other, state), do: {:noreply, state}

  defp crash({%{__exception__: true} = exception, _stacktrace}),
    do: inspect(exception.__struct__)

  defp crash(_reason), do: "exit"

  defp find_task(state, ref) do
    Enum.find_value(state.probes, fn
      {name, %{task: {^ref, _pid, _overdue}} = probe} -> {name, probe}
      _other -> nil
    end)
  end

  # ── runs ───────────────────────────────────────────────────────────────────

  defp paused?(state), do: MapSet.size(state.refused) > 0
  defp down?(state), do: state.misses >= @max_misses

  defp runnable?(_state, :liveness), do: true
  defp runnable?(state, _name), do: not down?(state)

  defp pokeable?(state, name) do
    Map.has_key?(state.probes, name) and
      (name == :liveness or not (paused?(state) or down?(state)))
  end

  defp next_delay(state, name) do
    if name != :liveness and paused?(state) do
      state.retry_ms
    else
      %{module: module, state: probe_state} = state.probes[name]
      jitter(module.interval_ms(probe_state))
    end
  end

  defp jitter(ms), do: max(1, round(ms * (0.9 + :rand.uniform() * 0.2)))

  defp request_run(state, name) do
    probe = state.probes[name]
    now = now_ms()
    since_end = if probe.ended_at, do: now - probe.ended_at, else: state.gap_ms

    cond do
      probe.task != nil ->
        put_probe(state, name, %{probe | pending: true})

      since_end < state.gap_ms ->
        gap = probe.gap || start_timer(state.gap_ms - since_end, {:gap, name})
        put_probe(state, name, %{probe | pending: true, gap: gap})

      true ->
        start_run(state, name)
    end
  end

  defp start_run(state, name) do
    probe = state.probes[name]
    args = [probe.module, state.node, state.credential, probe.state]
    task = Task.Supervisor.async_nolink(state.task_supervisor, Probe, :run, args)
    deadline = probe.module.timeout_ms(probe.state) + @overdue_grace_ms
    overdue = start_timer(deadline, {:overdue, name})
    task = {task.ref, task.pid, overdue}
    put_probe(state, name, %{probe | task: task, pending: false, started_at: now_ms()})
  end

  defp finish(state, name, result) do
    {outcome, fields, error, probe_state} = outcome(state, result)
    before = {paused?(state), down?(state)}
    old = state.probes[name]
    probe = %{old | task: nil, state: probe_state, ended_at: now_ms()}
    state = state |> put_probe(name, probe) |> count(name, outcome)

    state =
      cond do
        # The liveness probe's first two misses in a row change nothing, and
        # whatever another probe's miss was holding back is dropped.
        name == :liveness and outcome == :unanswered and not down?(state) ->
          drop_held(state)

        # Another probe's miss waits for the liveness probe to say whether the
        # node is still there; while it is down, it changes nothing.
        name != :liveness and outcome == :unanswered ->
          if down?(state),
            do: state,
            else:
              state
              |> put_probe(name, %{probe | held: {error, now_ms()}})
              |> request_run(:liveness)

        true ->
          state
          |> put_probe(name, %{probe | error: error, held: nil})
          |> settle_held(name, outcome)
          |> update_snapshot(fields)
      end

    # Once the snapshot that holds it is written.
    learn_routes_port(state, fields)
    state |> rearm(name, before) |> reschedule(name, old) |> after_run(name)
  end

  # A tick is armed before its run starts, with the interval of then: a run
  # that changed the interval moves the next tick to the new one.
  defp reschedule(state, name, old) do
    %{module: module, state: probe_state} = state.probes[name]

    if module.interval_ms(probe_state) == module.interval_ms(old.state),
      do: state,
      else: arm_tick(state, name, next_delay(state, name))
  end

  # After a liveness run: an answer from a run that started after another
  # probe's miss makes that miss its error (the node answers, so the request
  # failed on its own); a miss newer than the run waits for the next one.
  # Anything but an answer drops them all.
  defp settle_held(state, :liveness, :ok) do
    started = state.probes.liveness.started_at

    probes =
      Map.new(state.probes, fn
        {name, %{held: {error, at}} = probe} when at <= started ->
          {name, %{probe | error: error, held: nil}}

        other ->
          other
      end)

    %{state | probes: probes}
  end

  defp settle_held(state, :liveness, _outcome), do: drop_held(state)
  defp settle_held(state, _name, _outcome), do: state

  defp drop_held(state),
    do: %{state | probes: Map.new(state.probes, fn {name, p} -> {name, %{p | held: nil}} end)}

  # The port the node's route-management listener binds, for a node whose
  # entry did not give the one the console reaches.
  defp learn_routes_port(%{discovery: nil}, _fields), do: :ok

  defp learn_routes_port(state, %{facts: %Facts{routes_port: port}}) when is_integer(port),
    do: Discovery.learn_routes_port(state.discovery, state.id, port)

  defp learn_routes_port(_state, _fields), do: :ok

  defp outcome(_state, {:ok, fields, probe_state}),
    do: {:ok, Map.delete(fields, :last_error), Map.get(fields, :last_error), probe_state}

  defp outcome(state, {:unauthorized, fields, probe_state}) do
    error = %Error{kind: :unauthorized, node_id: state.id, status: 401}
    {:unauthorized, Map.delete(fields, :last_error), error, probe_state}
  end

  defp outcome(_state, {:unanswered, error, probe_state}),
    do: {:unanswered, %{}, error, probe_state}

  defp count(state, name, outcome) do
    refused =
      case outcome do
        :ok -> MapSet.delete(state.refused, name)
        :unauthorized -> MapSet.put(state.refused, name)
        :unanswered -> state.refused
      end

    misses =
      cond do
        name != :liveness -> state.misses
        outcome == :unanswered -> min(state.misses + 1, @max_misses)
        true -> 0
      end

    %{state | refused: refused, misses: misses}
  end

  # A 401 sends the other probes to the slow retry; the node coming back, or
  # the 401 clearing, runs them at once, and the probe whose answer cleared it
  # goes back to its own interval.
  defp rearm(state, name, {was_paused, was_down}) do
    others = Enum.reject(state.order, &(&1 == :liveness))

    cond do
      paused?(state) and not was_paused ->
        Enum.reduce(others, state, &arm_tick(&2, &1, state.retry_ms))

      (was_paused or was_down) and not paused?(state) and not down?(state) ->
        state = Enum.reduce(others -- [name], state, &arm_tick(&2, &1, 0))
        if name in others, do: arm_tick(state, name, next_delay(state, name)), else: state

      true ->
        state
    end
  end

  defp after_run(state, name) do
    case state.probes[name] do
      %{pending: true, gap: nil} = probe ->
        put_probe(state, name, %{probe | gap: start_timer(state.gap_ms, {:gap, name})})

      _probe ->
        state
    end
  end

  defp arm_tick(state, name, delay) do
    probe = state.probes[name]
    if probe.tick, do: :erlang.cancel_timer(probe.tick)
    put_probe(state, name, %{probe | tick: start_timer(delay, {:tick, name})})
  end

  defp put_probe(state, name, probe), do: %{state | probes: Map.put(state.probes, name, probe)}

  defp start_timer(delay, message), do: :erlang.start_timer(delay, self(), message)

  defp now_ms, do: System.monotonic_time(:millisecond)

  # ── the snapshot ───────────────────────────────────────────────────────────

  defp update_snapshot(state, fields) do
    old = state.snapshot
    merged = %{Snapshot.merge(old, fields) | last_error: first_error(state)}
    status = Snapshot.status(merged, state.misses, paused?(state))

    new =
      if status == old.status,
        do: merged,
        else: %{merged | status: status, since_ms: System.system_time(:millisecond)}

    publish(%{state | snapshot: new}, old, new)
  end

  defp first_error(state), do: Enum.find_value(state.order, &state.probes[&1].error)

  defp publish(state, old, new) do
    if new != old, do: Snapshot.put(new, state.tables)

    cond do
      not Snapshot.significant?(old, new) ->
        state

      new.status != old.status and window_open?(state) ->
        state |> cancel_flush() |> send_now()

      state.flush != nil ->
        state

      new.status != old.status ->
        delay = state.window_ms - (now_ms() - state.sent_at)
        %{state | flush: start_timer(delay, :flush)}

      true ->
        %{state | flush: start_timer(state.window_ms, :flush)}
    end
  end

  defp window_open?(%{sent_at: nil}), do: true
  defp window_open?(state), do: now_ms() - state.sent_at >= state.window_ms

  defp cancel_flush(%{flush: nil} = state), do: state

  defp cancel_flush(state) do
    :erlang.cancel_timer(state.flush)
    %{state | flush: nil}
  end

  defp send_now(state) do
    Phoenix.PubSub.broadcast(AnkusaConsole.PubSub, state.topic, {:fleet, :node, state.id})
    %{state | sent_at: now_ms()}
  end
end
