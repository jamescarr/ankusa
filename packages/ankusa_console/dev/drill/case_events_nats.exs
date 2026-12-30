# EVT-2: lifecycle events from NATS. The running console's `nats` source
# (config/dev.exs: the fleet's NATS, subject `console.lifecycle`) is
# connected; a tenant suspended on node a reaches it within 5 s, and the event
# is the one the stream stored. With the `nats` container stopped the source
# says it is disconnected, and a second console booted meanwhile reports the
# same and answers `/health`. After the broker is back the source is connected
# again and, by the drill's rule (a fresh tenant once a second until an event
# arrives, 30 s at most), the next event arrives and is the stream's newest.
# The server's own count of what the console's connections published
# (`/connz`, `in_msgs`) is the replies it sent: none.
#
# The case reads the source's own counters and last event, never the ring:
# with several sources configured another one's copy may claim the id first.
# It starts the broker again and resumes every tenant it suspended.

fn ->
  alias Ankusa.SDK.{LifecycleEvent, Message}
  alias AnkusaConsole.Dev.Brokers
  alias AnkusaConsole.Events

  package = Path.expand("../..", __DIR__)
  %{stream: stream, subject: subject} = Brokers.names()

  source = fn -> Enum.find(Events.sources(), &(&1.source == :nats)) end
  status = fn -> source.() && source.().status end
  received = fn -> (source.() && source.().counters.received) || 0 end
  last_id = fn -> source.() && source.().last_event_id end

  # `Drill.eventually/2`, as a boolean.
  within = fn fun, ms ->
    try do
      Drill.eventually(fun, ms) && true
    rescue
      _timeout -> false
    end
  end

  suspended = :ets.new(:drill_nats_suspended, [:public, :set])

  suspend = fn ->
    tenant = Drill.fresh("nats")
    :ets.insert(suspended, {tenant})

    %{status: 200} =
      Drill.admin(:a, :alice, :put, "/v1/tenants/#{tenant}/suspension",
        json: %{mode: "reject", reason: "drill"}
      )

    tenant
  end

  # The newest message the stream stored on the subject, as the event it
  # carries. A connection of its own, never held across the broker's stop.
  stored = fn ->
    {:ok, conn} = Gnat.start_link(%{host: "127.0.0.1", port: 4233})

    try do
      with {:ok, %{data: data}} <-
             Gnat.Jetstream.API.Stream.get_message(conn, stream, %{last_by_subj: subject}),
           {:ok, %Message{body: body}} when is_binary(body) <- Message.decode(data),
           {:ok, event} <- LifecycleEvent.decode(body) do
        %{id: event.id, type: event.type, subject: event.subject}
      else
        _other -> nil
      end
    after
      Gnat.stop(conn)
    end
  end

  # The server's view of the console's connections (`ankusa-console`).
  connz = fn ->
    output =
      Drill.compose([
        "exec",
        "-T",
        "nats",
        "wget",
        "-q",
        "-O",
        "-",
        "http://127.0.0.1:8222/connz?subs=1"
      ])

    [_before, json] = String.split(output, "{", parts: 2)

    ("{" <> json)
    |> JSON.decode!()
    |> Map.get("connections", [])
    |> Enum.filter(&(&1["name"] == "ankusa-console"))
  end

  published = fn connections -> connections |> Enum.map(&(&1["in_msgs"] || 0)) |> Enum.sum() end

  # A console booted while the broker is down: its source's status, and what
  # its `/health` answers.
  boot_script = """
  deadline = System.monotonic_time(:millisecond) + 15_000

  wait = fn wait ->
    case Enum.find(AnkusaConsole.Events.sources(), &(&1.source == :nats)) do
      %{status: {:disconnected, _reason}} ->
        "disconnected"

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

  try do
    Brokers.ensure!()

    unless within.(fn -> status.() == :connected end, 15_000),
      do: throw({:fail, "the nats source is #{inspect(status.())}, not connected"})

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
          case stored.() do
            %{id: id, subject: ^tenant} = event -> id == last_id.() && event
            _other -> nil
          end
        end,
        5_000
      )

    connections = connz.()

    subscribed? =
      Enum.any?(connections, fn c ->
        (c["out_msgs"] || 0) >= 1 and subject in (c["subscriptions_list"] || [])
      end)

    unless subscribed?,
      do: throw({:fail, "no ankusa-console connection took a message on #{subject}"})

    replies_before = published.(connections)

    # ── the broker goes ──────────────────────────────────────────────────────
    {broker_down_boot, after_restart, second_event, stream_has_second, replies_after} =
      try do
        Drill.compose(["stop", "nats"])

        unless within.(fn -> match?({:disconnected, _}, status.()) end, 10_000),
          do: throw({:fail, "with nats stopped the source is #{inspect(status.())}"})

        {output, _exit} =
          System.cmd("mix", ["run", "--no-compile", "-e", boot_script],
            cd: package,
            stderr_to_stdout: true
          )

        broker_down_boot =
          case Regex.run(~r/BOOT status=(\S+) health=(\d+)/, output) do
            [_, status, "200"] -> status
            [_, status, health] -> "#{status}, health #{health}"
            nil -> throw({:fail, "the second console printed #{String.slice(output, -400, 400)}"})
          end

        Drill.compose(["up", "-d", "--wait", "nats"])
        Brokers.ensure!()

        after_restart =
          if within.(fn -> status.() == :connected end, 30_000),
            do: :connected,
            else: inspect(status.())

        # The node's own client may still be reconnecting: a fresh tenant
        # once a second until an event arrives.
        deadline = System.monotonic_time(:millisecond) + 30_000

        second =
          Stream.repeatedly(fn ->
            count = received.()
            tenant = suspend.()
            {tenant, within.(fn -> received.() > count end, 1_000)}
          end)
          |> Enum.reduce_while([], fn {tenant, arrived?}, tenants ->
            cond do
              arrived? -> {:halt, {:ok, [tenant | tenants]}}
              System.monotonic_time(:millisecond) > deadline -> {:halt, {:none, tenants}}
              true -> {:cont, [tenant | tenants]}
            end
          end)

        {second_event, phase_tenants} =
          case second do
            {:ok, tenants} -> {true, tenants}
            {:none, tenants} -> {false, tenants}
          end

        stream_has_second =
          within.(
            fn ->
              case stored.() do
                %{id: id, type: "io.ankusa.tenant.suspended", subject: suspended_tenant} ->
                  id == last_id.() and suspended_tenant in phase_tenants

                _other ->
                  false
              end
            end,
            5_000
          )

        {broker_down_boot, after_restart, second_event, stream_has_second, published.(connz.())}
      after
        Drill.compose(["up", "-d", "--wait", "nats"])
        Brokers.ensure!()
      end

    {:ok,
     status: :connected,
     received_delta: received_delta,
     type: first.type,
     within_5s: within_5s and took <= 5_000,
     broker_down_boot: broker_down_boot,
     after_restart: after_restart,
     second_event: second_event,
     stream_has_second: stream_has_second,
     replies_sent: replies_before + replies_after}
  catch
    {:fail, why} -> {:error, why}
  after
    for {tenant} <- :ets.tab2list(suspended),
        do: Drill.admin(:a, :alice, :delete, "/v1/tenants/#{tenant}/suspension")
  end
end
