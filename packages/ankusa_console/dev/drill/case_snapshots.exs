# FLT-2: a poller per node. The running console knows both nodes' status;
# killing node b's container makes it unreachable within 20 s, announced once
# on "fleet", and starting it makes it healthy again. Pollers of the case's own
# (their own tables and topic, never registered) follow stub nodes for what the
# fleet cannot show on demand: a node that never answers, one whose store is
# full, one that refuses the token. Ten pokes in a second cause one run and an
# answer that only ages announces nothing; ten `Changed.broadcast/2` of one key
# deliver one message. Node b is started again whatever happens.

fn ->
  alias AnkusaConsole.{Changed, Fleet}
  alias AnkusaConsole.Fleet.{Poller, Snapshot}

  key = System.unique_integer([:positive])
  tables = Snapshot.create_tables(:"drill_snapshots_#{key}", :"drill_statuses_#{key}")
  topic = "drill-snapshots-#{key}"
  :ok = Phoenix.PubSub.subscribe(AnkusaConsole.PubSub, topic)

  healthy = fn
    %{request_path: "/health"} -> {200, %{status: "ok", instance: "stub", roles: ["edge"]}}
    %{request_path: "/ready"} -> {200, %{status: "ready", instance: "stub", store: "ok"}}
  end

  # A poller of the case's own for a stub node, and what it says of it. It runs
  # the liveness probe alone: the stubs answer `/health` and `/ready` only, and
  # the case counts the `/health` requests that probe makes.
  follow = fn name, stub ->
    %{port: port} = Drill.stub_node(stub)
    node = %{id: "#{name}-#{key}", label: name, scheme: "http", host: "127.0.0.1", port: port}

    {:ok, pid} =
      Poller.start_link(
        node: node,
        name: nil,
        tables: tables,
        topic: topic,
        probes: [liveness: AnkusaConsole.Fleet.Probe.Liveness],
        changed_topic: nil,
        discovery: nil
      )

    {node.id, pid}
  end

  status_of = fn id -> Snapshot.get(id, elem(tables, 0)).status end

  # How many of `message` are in the mailbox; it takes them out.
  count = fn message ->
    drain = fn drain, n ->
      receive do
        ^message -> drain.(drain, n + 1)
      after
        0 -> n
      end
    end

    drain.(drain, 0)
  end

  wait_status = fn read, wanted, timeout_ms ->
    Drill.eventually(fn -> read.() == wanted end, timeout_ms)
    wanted
  end

  {:ok, hits} = Agent.start_link(fn -> 0 end)

  counted = fn conn ->
    if conn.request_path == "/health", do: Agent.update(hits, &(&1 + 1))
    healthy.(conn)
  end

  {silent, silent_pid} = follow.("silent", :silent)

  {not_ready, not_ready_pid} =
    follow.("full", fn
      %{request_path: "/health"} = conn ->
        healthy.(conn)

      %{request_path: "/ready"} ->
        {503,
         %{
           status: "unavailable",
           instance: "stub",
           store: "failing",
           reasons: %{store: "no_space"}
         }}
    end)

  {refused, refused_pid} = follow.("refused", fn _conn -> {401, %{error: "unauthenticated"}} end)

  b_status = fn -> Fleet.statuses()["b"] end

  try do
    # The running console.
    wait_status.(fn -> Fleet.statuses() end, %{"a" => :healthy, "b" => :healthy}, 6_000)
    statuses = Fleet.statuses()

    # Node b killed: unreachable within 20 s, announced once.
    :ok = Fleet.subscribe()
    Drill.compose(["kill", "ankusa-b"])

    # What b answered just before it stopped (its metrics change on every
    # scrape) is announced within the 1 s window; b cannot be unreachable
    # before three liveness misses at least 1 s apart, so dropping those
    # leaves the stop's own announcement to count.
    Process.sleep(1_200)
    count.({:fleet, :node, "b"})

    stopped_b = wait_status.(b_status, :unreachable, 20_000)
    Process.sleep(1_500)
    broadcasts_on_stop = count.({:fleet, :node, "b"})

    Drill.compose(["up", "-d", "--wait", "ankusa-b"])
    restarted_b = wait_status.(b_status, :healthy, 30_000)

    # The stubs, followed meanwhile.
    silent_node = wait_status.(fn -> status_of.(silent) end, :unreachable, 20_000)
    wait_status.(fn -> status_of.(not_ready) end, :not_ready, 6_000)
    not_ready_reason = Snapshot.get(not_ready, elem(tables, 0)).ready.reasons["store"]
    unauthorized = wait_status.(fn -> status_of.(refused) end, :unauthorized, 6_000)

    # Ten pokes in the second after a run: one run, and an answer that only
    # ages the snapshot announces nothing.
    {counted_id, counted_pid} = follow.("counted", counted)

    receive do
      {:fleet, :node, ^counted_id} -> :ok
    after
      6_000 -> raise "the counted stub was never announced"
    end

    first_check = Snapshot.get(counted_id, elem(tables, 0)).checked_at_ms
    for _ <- 1..10, do: Poller.poke(counted_pid, :liveness)
    Drill.eventually(fn -> Agent.get(hits, & &1) >= 2 end, 3_000)
    Process.sleep(1_500)
    pokes_runs = Agent.get(hits, & &1) - 1
    aged? = Snapshot.get(counted_id, elem(tables, 0)).checked_at_ms > first_check
    age_only_broadcasts = count.({:fleet, :node, counted_id})
    GenServer.stop(counted_pid)

    # Ten broadcasts of one key in a window.
    :ok = Changed.subscribe()
    changed_key = Drill.fresh("snap")
    for _ <- 1..10, do: Changed.broadcast(:tenant, changed_key)
    Process.sleep(600)
    changed_delivered = count.({:changed, :tenant, changed_key})

    checks = [
      {map_size(statuses) == 2, "the console has the statuses #{inspect(statuses)}"},
      {broadcasts_on_stop == 1, "stopping b was announced #{broadcasts_on_stop} times"},
      {not_ready_reason == "no_space", "the full stub's reason is #{inspect(not_ready_reason)}"},
      {pokes_runs == 1, "ten pokes caused #{pokes_runs} runs"},
      {aged?, "the poked run did not refresh checked_at_ms"},
      {age_only_broadcasts == 0,
       "an answer that only aged was announced #{age_only_broadcasts} times"},
      {changed_delivered == 1, "ten broadcasts of one key delivered #{changed_delivered}"}
    ]

    case Enum.find(checks, fn {ok?, _why} -> not ok? end) do
      nil ->
        {:ok,
         a: statuses["a"],
         b: statuses["b"],
         statuses: map_size(statuses),
         stopped_b: stopped_b,
         broadcasts_on_stop: broadcasts_on_stop,
         restarted_b: restarted_b,
         silent_node: silent_node,
         not_ready_reason: not_ready_reason,
         unauthorized_fixture: unauthorized,
         pokes_10_runs: pokes_runs,
         changed_10_delivered: changed_delivered,
         age_only_broadcasts: age_only_broadcasts}

      {false, why} ->
        {:error, why}
    end
  after
    for pid <- [silent_pid, not_ready_pid, refused_pid],
        Process.alive?(pid),
        do: GenServer.stop(pid)

    # Idempotent: node b is running when the case returns, however it ended.
    Drill.compose(["up", "-d", "--wait", "ankusa-b"])
  end
end
