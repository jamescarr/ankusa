defmodule AnkusaConsole.Events.SourceTest do
  use ExUnit.Case, async: true

  # Every disconnect logs a warning.
  @moduletag :capture_log

  alias AnkusaConsole.{Changed, Events, UUID}
  alias AnkusaConsole.Events.Source

  # A broker's module as the test says: `config.connect` decides how a connect
  # goes; the link names the test process, a client it may have started, and
  # a secret no report may show.
  defmodule Fake do
    use AnkusaConsole.Events.Source, source: :fake

    @impl true
    def connect(config) do
      send(config.test, :connect_called)
      config.connect.(config)
    end

    @impl true
    def handle_info({:deliver, payload}, link), do: {:payload, payload, link}
    def handle_info({:say, status}, link), do: {:status, status, link}
    def handle_info({:reconnect, reason}, link), do: {:reconnect, reason, link}
    def handle_info(:boom, _link), do: raise("boom")

    def handle_info(:block, link) do
      send(link.test, :blocked)

      receive do
        :unblock -> {:ignore, link}
      end
    end

    def handle_info(_message, link), do: {:ignore, link}

    @impl true
    def disconnect(link) do
      send(link.test, :disconnect_called)
      if is_pid(link[:client]), do: Process.exit(link.client, :kill)
    end
  end

  setup do
    key = System.unique_integer([:positive])

    tables =
      Events.create_tables(%{
        ring: :"source_ring_#{key}",
        ids: :"source_ids_#{key}",
        order: :"source_order_#{key}",
        stats: :"source_stats_#{key}"
      })

    intake =
      Events.intake(
        tables: tables,
        topic: "source-events-#{key}",
        changed: [table: Changed.create_table(:"source_changed_#{key}")],
        instances: fn -> [] end,
        poke: fn _ids -> :ok end
      )

    %{tables: tables, intake: intake}
  end

  defp start(intake, connect, opts \\ []) do
    config = %{test: self(), secret: "s3cret-password", connect: connect}
    opts = Keyword.merge([intake: intake, retry_ms: 20], opts)
    spec = Source.child_spec(Fake, :fake, config, opts)
    {spec, start_supervised!(spec)}
  end

  defp connected(config), do: {:ok, %{test: config.test, secret: config.secret}, :connected}

  defp status(tables) do
    case Enum.find(Events.sources(tables), &(&1.source == :fake)) do
      nil -> nil
      source -> source.status
    end
  end

  defp eventually(fun, deadline \\ nil) do
    deadline = deadline || System.monotonic_time(:millisecond) + 2_000

    cond do
      fun.() ->
        :ok

      System.monotonic_time(:millisecond) > deadline ->
        flunk("the condition never held")

      true ->
        Process.sleep(10)
        eventually(fun, deadline)
    end
  end

  defp lifecycle_payload(subject) do
    event =
      JSON.encode!(%{
        "specversion" => "1.0",
        "id" => UUID.v7(),
        "source" => "urn:ankusa:instance:x",
        "type" => "io.ankusa.drill.unknown",
        "subject" => subject,
        "time" => DateTime.to_iso8601(DateTime.utc_now())
      })

    JSON.encode!(%{
      "v" => 1,
      "id" => UUID.v7(),
      "source_id" => "ankusa:lifecycle",
      "received_at" => 0,
      "size" => byte_size(event),
      "body_base64" => Base.encode64(event)
    })
  end

  test "reports connecting, connects after init, and hands payloads to the intake",
       %{tables: tables, intake: intake} do
    test = self()

    connect = fn config ->
      send(test, {:status_at_connect, status(tables)})
      connected(config)
    end

    {_spec, pid} = start(intake, connect)
    assert_receive {:status_at_connect, :connecting}
    eventually(fn -> status(tables) == :connected end)

    send(pid, {:deliver, lifecycle_payload("s")})
    send(pid, {:deliver, "a hook"})

    eventually(fn ->
      match?([%{source: :fake, event: %{subject: "s"}}], Events.recent(10, tables: tables))
    end)

    eventually(fn ->
      match?([%{counters: %{received: 2, accepted: 1, ignored: 1}}], Events.sources(tables))
    end)
  end

  test "a connect that fails, raises or exits is reported and tried again",
       %{tables: tables, intake: intake} do
    {:ok, attempts} = Agent.start_link(fn -> 0 end)
    test = self()

    connect = fn config ->
      case Agent.get_and_update(attempts, &{&1, &1 + 1}) do
        0 ->
          {:error, :econnrefused}

        1 ->
          send(test, {:status, status(tables)})
          raise "refused for #{config.secret}"

        2 ->
          exit(:nope)

        _ ->
          connected(config)
      end
    end

    {_spec, pid} = start(intake, connect)

    for _ <- 1..4, do: assert_receive(:connect_called)
    assert_received {:status, {:disconnected, :econnrefused}}
    eventually(fn -> status(tables) == :connected end)
    assert Process.alive?(pid)
    refute inspect(Events.sources(tables)) =~ "s3cret"
  end

  test "a linked client that exits disconnects, and the source connects again",
       %{tables: tables, intake: intake} do
    test = self()

    connect = fn config ->
      # Its exit reason holds a secret, as a crashed client's arguments may.
      client = spawn_link(fn -> receive(do: (:die -> exit({:gone, config.secret}))) end)
      send(test, {:client, client})
      {:ok, %{test: config.test, client: client}}
    end

    {_spec, pid} = start(intake, connect, retry_ms: 200)
    assert_receive {:client, client}
    assert status(tables) == :connecting
    send(pid, {:say, :connected})
    eventually(fn -> status(tables) == :connected end)

    send(client, :die)
    assert_receive :disconnect_called
    eventually(fn -> status(tables) == {:disconnected, {:exit, {:gone, :unreadable}}} end)
    assert_receive {:client, second}, 1_000
    assert second != client
    assert Process.alive?(pid)
  end

  test "a reconnect and a callback that raises go down and come back",
       %{tables: tables, intake: intake} do
    {_spec, pid} = start(intake, &connected/1)
    assert_receive :connect_called

    send(pid, {:reconnect, :partitions_changed})
    assert_receive :disconnect_called
    assert_receive :connect_called

    send(pid, :boom)
    assert_receive :disconnect_called
    assert_receive :connect_called
    eventually(fn -> status(tables) == :connected end)
    assert Process.alive?(pid)
  end

  test "past the mailbox limit it drops what waits, still answers, and subscribes again",
       %{tables: tables, intake: intake} do
    {_spec, pid} = start(intake, &connected/1, max_mailbox: 5, retry_ms: 300)
    assert_receive :connect_called

    send(pid, :block)
    assert_receive :blocked
    for n <- 1..20, do: send(pid, {:deliver, "hook #{n}"})
    state = Task.async(fn -> :sys.get_state(pid) end)
    eventually(fn -> Process.info(pid, :message_queue_len) == {:message_queue_len, 21} end)
    send(pid, :unblock)

    assert %{link: nil} = Task.await(state)
    assert_receive :disconnect_called
    assert status(tables) == {:disconnected, :overloaded}
    assert_receive :connect_called, 1_000
    eventually(fn -> status(tables) == :connected end)

    # Every waiting delivery was dropped, none ingested.
    assert [%{counters: %{received: 0}}] = Events.sources(tables)
  end

  test "neither the child spec nor the process's status shows the config",
       %{tables: tables, intake: intake} do
    {spec, pid} = start(intake, &connected/1)
    eventually(fn -> status(tables) == :connected end)

    refute inspect(spec) =~ "s3cret"
    refute inspect(:sys.get_status(pid)) =~ "s3cret"
    assert spec.id == :fake
    assert Fake.child_spec(%{}).id == :fake
  end
end
