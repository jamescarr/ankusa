# EVT-4: lifecycle events from Redis pub/sub. The running console's `redis`
# source (config/dev.exs: the fleet's Redis, channel `console.lifecycle`) is
# connected; a tenant suspended on node b reaches it within 5 s, and the event
# is the one a subscriber of the case's own heard on the channel. With the
# `redis` container stopped the source says it is disconnected, and a second
# console booted meanwhile reports the same and answers `/health`. After the
# broker is back the source is connected again and, by the drill's rule (a
# fresh tenant once a second until an event arrives, 30 s at most), the next
# event arrives.
#
# The case reads the source's own counters and last event, never the ring:
# with several sources configured another one's copy may claim an id first.
# It starts the broker again, waits for node b to be ready, and resumes every
# tenant it suspended.

fn ->
  alias Ankusa.SDK.{LifecycleEvent, Message}
  alias AnkusaConsole.Events

  package = Path.expand("../..", __DIR__)
  url = "redis://127.0.0.1:6409"
  channel = "console.lifecycle"

  source = fn -> Enum.find(Events.sources(), &(&1.source == :redis)) end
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

  suspended = :ets.new(:drill_redis_suspended, [:public, :set])
  witnesses = :ets.new(:drill_redis_witnesses, [:public, :set])

  suspend = fn ->
    tenant = Drill.fresh("redis")
    :ets.insert(suspended, {tenant})

    %{status: 200} =
      Drill.admin(:b, :alice, :put, "/v1/tenants/#{tenant}/suspension",
        json: %{mode: "reject", reason: "drill"}
      )

    tenant
  end

  # A subscriber of the case's own on the channel: what node b published, as
  # anyone listening heard it.
  witness = fn ->
    {:ok, pubsub} = Redix.PubSub.start_link(url)
    :ets.insert(witnesses, {pubsub})
    {:ok, ref} = Redix.PubSub.subscribe(pubsub, channel, self())

    receive do
      {:redix_pubsub, ^pubsub, ^ref, :subscribed, _properties} -> {pubsub, ref}
    after
      5_000 -> throw({:fail, "the case's own subscriber was not subscribed within 5 s"})
    end
  end

  # The event the witness heard for `tenant`, within `ms`.
  heard = fn {pubsub, ref}, tenant, ms ->
    deadline = System.monotonic_time(:millisecond) + ms

    next = fn next ->
      wait = max(deadline - System.monotonic_time(:millisecond), 0)

      receive do
        {:redix_pubsub, ^pubsub, ^ref, :message, %{payload: payload}} ->
          with {:ok, %Message{body: body}} when is_binary(body) <- Message.decode(payload),
               {:ok, %LifecycleEvent{subject: ^tenant} = event} <- LifecycleEvent.decode(body) do
            %{id: event.id, type: event.type, subject: event.subject}
          else
            _other -> next.(next)
          end
      after
        wait -> nil
      end
    end

    next.(next)
  end

  # A console booted while the broker is down: its source's status, and what
  # its `/health` answers.
  boot_script = """
  deadline = System.monotonic_time(:millisecond) + 15_000

  wait = fn wait ->
    case Enum.find(AnkusaConsole.Events.sources(), &(&1.source == :redis)) do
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

  stop_witnesses = fn ->
    for {pubsub} <- :ets.tab2list(witnesses), Process.alive?(pubsub) do
      Redix.PubSub.stop(pubsub)
    end

    :ets.delete_all_objects(witnesses)
  end

  ready_b? = fn ->
    try do
      Drill.admin(:b, :service, :get, "/ready").status == 200
    rescue
      _unreachable -> false
    end
  end

  try do
    unless within.(fn -> status.() == :connected end, 15_000),
      do: throw({:fail, "the redis source is #{inspect(status.())}, not connected"})

    # ── an event, from now ────────────────────────────────────────────────────
    listener = witness.()
    before = received.()
    started = System.monotonic_time(:millisecond)
    tenant = suspend.()
    within_5s = within.(fn -> received.() > before end, 5_000)
    took = System.monotonic_time(:millisecond) - started
    Process.sleep(500)
    received_delta = received.() - before

    first =
      heard.(listener, tenant, 5_000) ||
        throw({:fail, "the case's own subscriber heard no event for #{tenant}"})

    unless within.(fn -> last_id.() == first.id end, 5_000),
      do: throw({:fail, "the source's last event is #{inspect(last_id.())}, not #{first.id}"})

    stop_witnesses.()

    # ── the broker goes ──────────────────────────────────────────────────────
    {broker_down_boot, after_restart, second_event} =
      try do
        Drill.compose(["stop", "redis"])

        unless within.(fn -> match?({:disconnected, _}, status.()) end, 10_000),
          do: throw({:fail, "with redis stopped the source is #{inspect(status.())}"})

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

        Drill.compose(["up", "-d", "--wait", "redis"])

        after_restart =
          if within.(fn -> status.() == :connected end, 30_000),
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
        Drill.compose(["up", "-d", "--wait", "redis"])
      end

    {:ok,
     status: :connected,
     received_delta: received_delta,
     type: first.type,
     within_5s: within_5s and took <= 5_000,
     broker_down_boot: broker_down_boot,
     after_restart: after_restart,
     second_event: second_event}
  catch
    {:fail, why} -> {:error, why}
  after
    stop_witnesses.()
    within.(ready_b?, 30_000)

    for {tenant} <- :ets.tab2list(suspended),
        do: Drill.admin(:b, :alice, :delete, "/v1/tenants/#{tenant}/suspension")
  end
end
