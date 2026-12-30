# EVT-3: lifecycle events from Kafka. The running console's `kafka` source
# (config/dev.exs: the fleet's Redpanda, topic `console.lifecycle`) is
# connected; a tenant suspended on node a reaches it within 5 s, and the event
# is the topic's newest record. A second source started beside it, on a
# client of its own, takes nothing of what the topic already held and the
# next event as the first one does. Twenty events in a row all arrive (a
# subscriber that never acknowledged would stop after ten). A console booted
# with a topic that does not exist says it is disconnected, answers `/health`,
# and the topic is still not there. With the `redpanda` container stopped the
# source says it is disconnected, and a second console booted meanwhile
# reports the same and answers `/health`. Within 10 s of the broker's return
# the source is connected again and, by the drill's rule (a fresh tenant once
# a second until an event arrives, 30 s at most), the next event arrives.
#
# The case reads the sources' own counters and last event, never the ring:
# with several sources configured another one's copy may claim the id first.
# It starts the broker again and resumes every tenant it suspended.

fn ->
  alias Ankusa.SDK.{LifecycleEvent, Message}
  alias AnkusaConsole.{Changed, Events}
  alias AnkusaConsole.Dev.Brokers

  package = Path.expand("../..", __DIR__)
  kafka = [{~c"127.0.0.1", 19_192}]
  %{topic: topic} = Brokers.names()

  source_in = fn tables -> Enum.find(Events.sources(tables), &(&1.source == :kafka)) end
  source = fn -> source_in.(Events.tables()) end
  status = fn -> source.() && source.().status end
  received_in = fn tables -> (source_in.(tables) && source_in.(tables).counters.received) || 0 end
  received = fn -> received_in.(Events.tables()) end
  last_id = fn -> source.() && source.().last_event_id end

  # `Drill.eventually/2`, as a boolean.
  within = fn fun, ms ->
    try do
      Drill.eventually(fun, ms) && true
    rescue
      _timeout -> false
    end
  end

  suspended = :ets.new(:drill_kafka_suspended, [:public, :set])

  suspend = fn ->
    tenant = Drill.fresh("kafka")
    :ets.insert(suspended, {tenant})

    %{status: 200} =
      Drill.admin(:a, :alice, :put, "/v1/tenants/#{tenant}/suspension",
        json: %{mode: "reject", reason: "drill"}
      )

    tenant
  end

  topics = fn ->
    {:ok, %{topics: topics}} = :brod.get_metadata(kafka, :all)
    Enum.map(topics, & &1.name)
  end

  # The topic's newest record (its one partition), as the event it carries.
  # A record is `{:kafka_message, offset, key, value, ts_type, ts, headers}`.
  newest = fn ->
    with {:ok, next} when next > 0 <- :brod.resolve_offset(kafka, topic, 0),
         {:ok, {_high, [_ | _] = records}} <- :brod.fetch(kafka, topic, 0, next - 1),
         {:ok, %Message{body: body}} when is_binary(body) <-
           Message.decode(records |> List.last() |> elem(3)),
         {:ok, event} <- LifecycleEvent.decode(body) do
      %{id: event.id, type: event.type, subject: event.subject}
    else
      _other -> nil
    end
  end

  # A second source in this process: its own tables, intake and client.
  second_source = fn ->
    key = System.unique_integer([:positive])

    tables =
      Events.create_tables(%{
        ring: :"drill_kafka_ring_#{key}",
        ids: :"drill_kafka_ids_#{key}",
        order: :"drill_kafka_order_#{key}",
        stats: :"drill_kafka_stats_#{key}"
      })

    intake =
      Events.intake(
        tables: tables,
        topic: "drill-kafka-events-#{key}",
        changed: [
          table: Changed.create_table(:"drill_kafka_changed_#{key}"),
          topic: "drill-kafka"
        ],
        instances: fn -> [] end,
        poke: fn _ids -> :ok end
      )

    config =
      AnkusaConsole.Config.get().kafka
      |> Map.merge(%{client: :ankusa_console_events_drill, intake: intake})

    {:ok, pid} =
      AnkusaConsole.Events.Source.start_link(
        module: AnkusaConsole.Events.Kafka,
        source: :kafka,
        config: fn -> config end,
        intake: intake
      )

    {pid, tables}
  end

  # A console booted in another VM: its kafka source's first disconnected
  # status, and what its `/health` answers. `DRILL_KAFKA_TOPIC` replaces the
  # topic it reads.
  boot_script = """
  env = Application.fetch_env!(:ankusa_console, :env)

  env =
    case System.get_env("DRILL_KAFKA_TOPIC") do
      nil -> env
      topic -> Map.put(env, "ANKUSA_CONSOLE_KAFKA_TOPIC", topic)
    end

  Application.put_env(:ankusa_console, :env, env)
  {:ok, _} = Application.ensure_all_started(:ankusa_console)
  deadline = System.monotonic_time(:millisecond) + 15_000

  wait = fn wait ->
    case Enum.find(AnkusaConsole.Events.sources(), &(&1.source == :kafka)) do
      %{status: {:disconnected, reason}} ->
        "disconnected reason=" <> inspect(reason)

      other ->
        if System.monotonic_time(:millisecond) > deadline do
          "timeout:" <> inspect(other && other.status)
        else
          Process.sleep(50)
          wait.(wait)
        end
    end
  end

  status = wait.(wait)
  endpoint = AnkusaConsoleWeb.Endpoint
  conn = endpoint.call(Plug.Test.conn(:get, "/health"), endpoint.init([]))
  IO.puts("BOOT status=\#{status} health=\#{conn.status}")
  """

  boot = fn env ->
    {output, _exit} =
      System.cmd("mix", ["run", "--no-compile", "--no-start", "-e", boot_script],
        cd: package,
        env: env,
        stderr_to_stdout: true
      )

    case Regex.run(~r/BOOT status=(\S+) reason=(.+) health=(\d+)/, output) do
      [_, status, reason, health] -> {status, reason, health}
      nil -> throw({:fail, "the second console printed #{String.slice(output, -400, 400)}"})
    end
  end

  try do
    Brokers.ensure!()

    unless within.(fn -> status.() == :connected end, 15_000),
      do: throw({:fail, "the kafka source is #{inspect(status.())}, not connected"})

    # ── an event, from now ────────────────────────────────────────────────────
    before = received.()
    started = System.monotonic_time(:millisecond)
    tenant = suspend.()
    within_5s = within.(fn -> received.() > before end, 5_000)
    took = System.monotonic_time(:millisecond) - started
    Process.sleep(500)
    received_delta = received.() - before

    first =
      Drill.eventually(
        fn ->
          case newest.() do
            %{id: id, subject: ^tenant} = event -> id == last_id.() && event
            _other -> nil
          end
        end,
        5_000
      )

    # ── a second subscriber, at the same time ─────────────────────────────────
    {second, second_tables} = second_source.()

    {earlier_records, second_subscriber} =
      try do
        unless within.(fn -> source_in.(second_tables).status == :connected end, 15_000),
          do: throw({:fail, "the second source is #{inspect(source_in.(second_tables))}"})

        # The topic holds every event so far; none of them reaches it.
        Process.sleep(1_000)
        earlier_records = received_in.(second_tables)

        count = received.()
        suspend.()

        both? =
          within.(
            fn -> received.() > count and received_in.(second_tables) > earlier_records end,
            5_000
          )

        {earlier_records, both?}
      after
        GenServer.stop(second)
      end

    # ── twenty in a row ──────────────────────────────────────────────────────
    count = received.()
    for _n <- 1..20, do: suspend.()
    within.(fn -> received.() >= count + 20 end, 15_000)
    Process.sleep(500)
    twenty_received = received.() - count

    # ── a topic that is not there ────────────────────────────────────────────
    missing = "console.lifecycle.missing-" <> Drill.fresh("drill")

    missing_topic =
      case boot.([{"DRILL_KAFKA_TOPIC", missing}]) do
        {"disconnected", ":unknown_topic", "200"} ->
          if missing in topics.(),
            do: throw({:fail, "the console created the topic #{missing}"}),
            else: "disconnected"

        other ->
          inspect(other)
      end

    # ── the broker goes ──────────────────────────────────────────────────────
    {broker_down_boot, after_restart, second_event} =
      try do
        Drill.compose(["stop", "redpanda"])

        unless within.(fn -> match?({:disconnected, _}, status.()) end, 10_000),
          do: throw({:fail, "with redpanda stopped the source is #{inspect(status.())}"})

        broker_down_boot =
          case boot.([]) do
            {"disconnected", _reason, "200"} -> "disconnected"
            other -> inspect(other)
          end

        Drill.compose(["up", "-d", "--wait", "redpanda"])
        back = System.monotonic_time(:millisecond)
        Brokers.ensure!()

        after_restart =
          if within.(fn -> status.() == :connected end, 10_000) and
               System.monotonic_time(:millisecond) - back <= 10_000,
             do: :connected,
             else: inspect(status.())

        # The node's own client may still be reconnecting: a fresh tenant
        # once a second until an event arrives.
        deadline = System.monotonic_time(:millisecond) + 30_000

        second_event =
          Stream.repeatedly(fn ->
            count = received.()
            suspend.()
            within.(fn -> received.() > count end, 1_000)
          end)
          |> Enum.reduce_while(false, fn arrived?, _acc ->
            cond do
              arrived? -> {:halt, true}
              System.monotonic_time(:millisecond) > deadline -> {:halt, false}
              true -> {:cont, false}
            end
          end)

        {broker_down_boot, after_restart, second_event}
      after
        Drill.compose(["up", "-d", "--wait", "redpanda"])
        Brokers.ensure!()
      end

    {:ok,
     status: :connected,
     received_delta: received_delta,
     type: first.type,
     within_5s: within_5s and took <= 5_000,
     second_subscriber: second_subscriber,
     earlier_records: earlier_records,
     broker_down_boot: broker_down_boot,
     missing_topic: missing_topic,
     after_restart: after_restart,
     second_event: second_event,
     twenty_received: twenty_received}
  catch
    {:fail, why} -> {:error, why}
  after
    for {tenant} <- :ets.tab2list(suspended),
        do: Drill.admin(:a, :alice, :delete, "/v1/tenants/#{tenant}/suspension")
  end
end
