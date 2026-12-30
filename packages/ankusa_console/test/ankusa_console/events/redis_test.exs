defmodule AnkusaConsole.Events.RedisTest do
  use ExUnit.Case, async: true

  # Redix and the source log every refused connection.
  @moduletag :capture_log

  alias AnkusaConsole.{Changed, Events, UUID}
  alias AnkusaConsole.Events.{Redis, Source}

  # A Redis server as far as the test needs one: it tells the test every line
  # a client sent, and writes or closes when the test says. It answers nothing
  # by itself.
  defmodule FakeServer do
    def listen(port \\ 0) do
      {:ok, socket} =
        :gen_tcp.listen(port, [
          :binary,
          packet: :line,
          active: false,
          reuseaddr: true,
          ip: {127, 0, 0, 1}
        ])

      {:ok, port} = :inet.port(socket)
      test = self()
      spawn_link(fn -> accept(socket, test) end)
      %{socket: socket, port: port}
    end

    defp accept(listen, test) do
      case :gen_tcp.accept(listen) do
        {:ok, conn} ->
          pid = spawn(fn -> receive(do: (:go -> serve(conn, test))) end)
          :ok = :gen_tcp.controlling_process(conn, pid)
          send(pid, :go)
          send(test, {:fake_conn, pid})
          accept(listen, test)

        {:error, _reason} ->
          :ok
      end
    end

    defp serve(conn, test) do
      :ok = :inet.setopts(conn, active: true)
      loop(conn, test)
    end

    defp loop(conn, test) do
      receive do
        {:tcp, ^conn, line} ->
          send(test, {:line, self(), String.trim_trailing(line)})
          loop(conn, test)

        {:tcp_closed, ^conn} ->
          send(test, {:fake_closed, self()})

        {:send, data} ->
          :gen_tcp.send(conn, data)
          loop(conn, test)

        :close ->
          :gen_tcp.close(conn)
      end
    end
  end

  setup do
    key = System.unique_integer([:positive])

    tables =
      Events.create_tables(%{
        ring: :"redis_ring_#{key}",
        ids: :"redis_ids_#{key}",
        order: :"redis_order_#{key}",
        stats: :"redis_stats_#{key}"
      })

    intake =
      Events.intake(
        tables: tables,
        topic: "redis-events-#{key}",
        changed: [table: Changed.create_table(:"redis_changed_#{key}")],
        instances: fn -> [] end,
        poke: fn _ids -> :ok end
      )

    %{tables: tables, intake: intake, key: key}
  end

  defp config(url, channel, extra \\ %{}), do: Map.merge(%{url: url, channel: channel}, extra)

  defp local(port), do: "redis://127.0.0.1:#{port}"

  defp spec(intake, config),
    do: Source.child_spec(Redis, :redis, config, intake: intake, retry_ms: 50)

  defp start(intake, config), do: start_supervised!(spec(intake, config))

  defp source(tables), do: Enum.find(Events.sources(tables), &(&1.source == :redis))

  defp status(tables), do: tables |> source() |> then(&(&1 && &1.status))
  defp counter(tables, name), do: tables |> source() |> then(&(&1 && &1.counters[name]))

  defp eventually(fun, timeout_ms \\ 5_000) do
    deadline = System.monotonic_time(:millisecond) + timeout_ms
    poll(fun, deadline)
  end

  defp poll(fun, deadline) do
    cond do
      fun.() ->
        :ok

      System.monotonic_time(:millisecond) > deadline ->
        flunk("the condition did not hold in time")

      true ->
        Process.sleep(20)
        poll(fun, deadline)
    end
  end

  # The next command a connection sent, as RESP's lines, in order.
  defp assert_command(conn, words) do
    expected = ["*#{length(words)}" | Enum.flat_map(words, &["$#{byte_size(&1)}", &1])]

    sent =
      for _line <- expected do
        receive do
          {:line, ^conn, line} -> line
        after
          3_000 -> flunk("#{inspect(conn)} sent no #{Enum.join(words, " ")}")
        end
      end

    assert sent == expected
  end

  defp bulk(value), do: "$#{byte_size(value)}\r\n#{value}\r\n"
  defp subscribed(channel), do: "*3\r\n" <> bulk("subscribe") <> bulk(channel) <> ":1\r\n"

  defp message(channel, payload),
    do: "*3\r\n" <> bulk("message") <> bulk(channel) <> bulk(payload)

  defp pong, do: "*2\r\n" <> bulk("pong") <> bulk("")

  test "subscribes, ingests a payload, reports a closed connection, and Redix subscribes again by itself",
       %{tables: tables, intake: intake} do
    server = FakeServer.listen()
    channel = "console.lifecycle"
    pid = start(intake, config(local(server.port), channel))

    assert_receive {:fake_conn, first}, 2_000
    assert_command(first, ["SUBSCRIBE", channel])
    send(first, {:send, subscribed(channel)})
    eventually(fn -> status(tables) == :connected end)

    send(first, {:send, message(channel, "hello")})
    eventually(fn -> counter(tables, :received) == 1 end)

    send(first, :close)
    eventually(fn -> status(tables) == {:disconnected, :tcp_closed} end)
    assert Process.alive?(pid)

    # Redix's own reconnection, on the same connection process.
    assert_receive {:fake_conn, second}, 5_000
    assert_command(second, ["SUBSCRIBE", channel])
    send(second, {:send, subscribed(channel)})
    eventually(fn -> status(tables) == :connected end)

    send(second, {:send, message(channel, "world")})
    eventually(fn -> counter(tables, :received) == 2 end)

    stop_supervised!(:redis)
    assert_receive {:fake_closed, ^second}, 2_000
    refute_received {:fake_conn, _third}
  end

  test "a server that is not there is reported, and is subscribed to once it is",
       %{tables: tables, intake: intake} do
    {:ok, socket} = :gen_tcp.listen(0, ip: {127, 0, 0, 1}, reuseaddr: true)
    {:ok, port} = :inet.port(socket)
    :gen_tcp.close(socket)

    channel = "console.lifecycle"
    pid = start(intake, config(local(port), channel))

    eventually(fn -> status(tables) == {:disconnected, :not_connected} end, 3_000)
    assert Process.alive?(pid)

    FakeServer.listen(port)
    assert_receive {:fake_conn, conn}, 10_000
    assert_command(conn, ["SUBSCRIBE", channel])
    send(conn, {:send, subscribed(channel)})
    eventually(fn -> status(tables) == :connected end)
  end

  test "an answered PING keeps the connection; one left unanswered replaces it",
       %{tables: tables, intake: intake} do
    server = FakeServer.listen()
    channel = "console.lifecycle"
    start(intake, config(local(server.port), channel, %{ping_ms: 50}))

    assert_receive {:fake_conn, first}, 2_000
    assert_command(first, ["SUBSCRIBE", channel])
    send(first, {:send, subscribed(channel)})
    eventually(fn -> status(tables) == :connected end)

    assert_command(first, ["PING"])
    send(first, {:send, pong()})
    assert_command(first, ["PING"])

    eventually(fn -> status(tables) == {:disconnected, :no_pong} end, 5_000)
    assert_receive {:fake_closed, ^first}, 2_000

    assert_receive {:fake_conn, second}, 2_000
    assert_command(second, ["SUBSCRIBE", channel])
  end

  test "the URL's password and database reach the server, and no state or spec holds the password",
       %{tables: tables, intake: intake} do
    server = FakeServer.listen()
    channel = "console.lifecycle"
    spec = spec(intake, config("redis://:pass-w0rd@127.0.0.1:#{server.port}/2", channel))
    pid = start_supervised!(spec)

    assert_receive {:fake_conn, conn}, 2_000
    assert_command(conn, ["AUTH", "pass-w0rd"])
    send(conn, {:send, "+OK\r\n"})
    assert_command(conn, ["SELECT", "2"])
    send(conn, {:send, "+OK\r\n"})
    assert_command(conn, ["SUBSCRIBE", channel])
    send(conn, {:send, subscribed(channel)})
    eventually(fn -> status(tables) == :connected end)

    %{link: %{pubsub: pubsub}} = :sys.get_state(pid)

    for term <- [spec, :sys.get_state(pid), :sys.get_status(pid), :sys.get_state(pubsub)] do
      refute inspect(term, limit: :infinity, printable_limit: :infinity) =~ "pass-w0rd"
    end
  end

  test "a server that refuses the password is reported, and the source keeps running",
       %{tables: tables, intake: intake} do
    server = FakeServer.listen()
    pid = start(intake, config("redis://:wrong@127.0.0.1:#{server.port}", "console.lifecycle"))

    assert_receive {:fake_conn, conn}, 2_000
    assert_command(conn, ["AUTH", "wrong"])
    send(conn, {:send, "-WRONGPASS invalid username-password pair\r\n"})

    eventually(fn -> status(tables) == {:disconnected, :refused_by_server} end)
    assert Process.alive?(pid)
  end

  describe "options/1" do
    test "the URL's host, port, database and TLS, with the console's timeouts" do
      assert {:ok, options} = Redis.options("rediss://redis.example.com:6380/3")
      assert options[:host] == "redis.example.com"
      assert options[:port] == 6380
      assert options[:database] == 3
      assert options[:ssl] == true
      assert options[:sync_connect] == false
      assert options[:timeout] == 2_000
      assert options[:backoff_max] == 5_000
      refute Keyword.has_key?(options, :password)
    end

    test "the password is behind a function, kept out of inspect" do
      assert {:ok, options} = Redis.options("redis://console:pass-w0rd@h:6379")
      assert options[:username] == "console"
      assert {Redis, :password, [fun]} = options[:password]
      assert Redis.password(fun) == "pass-w0rd"
      refute inspect(options) =~ "pass-w0rd"
    end

    test "a URL Redix cannot read" do
      assert Redis.options("redis://h/not-a-db") == {:error, :invalid_url}
    end
  end

  test "a lifecycle event published to the real server is accepted; after the source stops nobody hears",
       %{tables: tables, intake: intake, key: key} do
    channel = "console.test.#{key}"
    start(intake, config("redis://127.0.0.1:6409", channel))
    eventually(fn -> status(tables) == :connected end)

    {:ok, redis} = Redix.start_link("redis://127.0.0.1:6409")
    on_exit(fn -> if Process.alive?(redis), do: Redix.stop(redis) end)

    event = %{
      "specversion" => "1.0",
      "id" => UUID.v7(),
      "source" => "urn:ankusa:instance:default",
      "type" => "io.ankusa.tenant.suspended",
      "subject" => "acme",
      "time" => DateTime.to_iso8601(DateTime.utc_now()),
      "data" => %{},
      "actor" => "alice",
      "instance" => "default",
      "sequence" => "1"
    }

    body = JSON.encode!(event)

    payload =
      JSON.encode!(%{
        "v" => 1,
        "id" => event["id"],
        "source_id" => "ankusa:lifecycle",
        "tenant_id" => "acme",
        "received_at" => System.system_time(:millisecond),
        "content_type" => "application/cloudevents+json",
        "size" => byte_size(body),
        "sha256" => Base.encode16(:crypto.hash(:sha256, body), case: :lower),
        "body_base64" => Base.encode64(body)
      })

    assert Redix.command(redis, ["PUBLISH", channel, payload]) == {:ok, 1}
    eventually(fn -> counter(tables, :accepted) == 1 end)

    assert [%{source: :redis, event: %{type: "io.ankusa.tenant.suspended"}}] =
             Events.recent(10, tables: tables)

    # The server counts the subscriber until it has read the socket's close.
    stop_supervised!(:redis)
    eventually(fn -> Redix.command(redis, ["PUBLISH", channel, payload]) == {:ok, 0} end, 2_000)
  end
end
