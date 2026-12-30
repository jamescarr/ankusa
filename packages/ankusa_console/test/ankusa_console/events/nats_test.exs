defmodule AnkusaConsole.Events.NATSTest do
  use ExUnit.Case, async: true

  # gnat logs every refused connection.
  @moduletag :capture_log

  alias AnkusaConsole.{Changed, Events, UUID}
  alias AnkusaConsole.Events.{NATS, Source}

  # A NATS server as far as a subscriber needs one: it greets each connection
  # with INFO, answers PING, tells the test every other line the client sent,
  # and writes or closes when the test says.
  defmodule FakeServer do
    @info ~s(INFO {"server_id":"fake","version":"2.10.0","max_payload":1048576,"headers":true}\r\n)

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
      :ok = :gen_tcp.send(conn, @info)
      :ok = :inet.setopts(conn, active: true)
      loop(conn, test)
    end

    defp loop(conn, test) do
      receive do
        {:tcp, ^conn, "PING\r\n"} ->
          :gen_tcp.send(conn, "PONG\r\n")
          loop(conn, test)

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
        ring: :"nats_ring_#{key}",
        ids: :"nats_ids_#{key}",
        order: :"nats_order_#{key}",
        stats: :"nats_stats_#{key}"
      })

    intake =
      Events.intake(
        tables: tables,
        topic: "nats-events-#{key}",
        changed: [table: Changed.create_table(:"nats_changed_#{key}")],
        instances: fn -> [] end,
        poke: fn _ids -> :ok end
      )

    %{tables: tables, intake: intake, key: key}
  end

  defp config(port, subject, key) do
    %{
      servers: [%{host: "127.0.0.1", port: port}],
      subject: subject,
      username: nil,
      password: nil,
      token: nil,
      tls: false,
      connection: :"nats_test_conn_#{key}"
    }
  end

  defp start(intake, config) do
    start_supervised!(Source.child_spec(NATS, :nats, config, intake: intake, retry_ms: 50))
  end

  defp source(tables), do: Enum.find(Events.sources(tables), &(&1.source == :nats))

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

  test "subscribes, ingests a body, reports a closed connection, subscribes again once, and publishes nothing",
       %{tables: tables, intake: intake, key: key} do
    server = FakeServer.listen()
    subject = "console.lifecycle"
    pid = start(intake, config(server.port, subject, key))

    assert_receive {:fake_conn, first}, 2_000
    assert_receive {:line, ^first, "CONNECT " <> _settings}, 2_000
    assert_receive {:line, ^first, "SUB " <> sub}, 2_000
    assert [^subject, sid] = String.split(sub)
    eventually(fn -> status(tables) == :connected end)

    send(first, {:send, "MSG #{subject} #{sid} some.reply 5\r\nhello\r\n"})
    eventually(fn -> counter(tables, :received) == 1 end)

    :gen_tcp.close(server.socket)
    send(first, :close)
    eventually(fn -> status(tables) == {:disconnected, :connection_closed} end)
    assert Process.alive?(pid)

    # The connection supervisor tries again every 2 s.
    FakeServer.listen(server.port)
    assert_receive {:fake_conn, second}, 5_000
    assert_receive {:line, ^second, "SUB " <> sub}, 2_000
    assert [^subject, sid] = String.split(sub)
    eventually(fn -> status(tables) == :connected end)

    send(second, {:send, "MSG #{subject} #{sid} some.reply 5\r\nworld\r\n"})
    eventually(fn -> counter(tables, :received) == 2 end)

    # Past a subscribe timer, then the source stops and its connection closes.
    Process.sleep(1_200)
    stop_supervised!(:nats)
    assert_receive {:fake_closed, ^second}, 2_000

    refute_received {:line, _conn, "SUB " <> _}
    refute_received {:line, _conn, "PUB " <> _}
    refute_received {:line, _conn, "HPUB " <> _}
  end

  test "a server that is not there is reported, and the source keeps running",
       %{tables: tables, intake: intake, key: key} do
    {:ok, socket} = :gen_tcp.listen(0, ip: {127, 0, 0, 1})
    {:ok, port} = :inet.port(socket)
    :gen_tcp.close(socket)

    pid = start(intake, config(port, "console.lifecycle", key))

    eventually(fn -> status(tables) == {:disconnected, :not_connected} end, 3_000)
    assert Process.alive?(pid)
  end

  test "a lifecycle event published to the real server is accepted, and its reply subject gets nothing",
       %{tables: tables, intake: intake, key: key} do
    subject = "console.test.#{key}"
    reply = "console.test.reply.#{key}"
    config = config(4233, subject, key)
    start(intake, config)
    eventually(fn -> status(tables) == :connected end)

    {:ok, gnat} = Gnat.start_link(%{host: "127.0.0.1", port: 4233})
    on_exit(fn -> if Process.alive?(gnat), do: Gnat.stop(gnat) end)
    {:ok, _sid} = Gnat.sub(gnat, self(), reply)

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

    # Published again until the source's subscription has reached the server:
    # the repeats are the same event, counted as duplicates.
    eventually(fn ->
      :ok = Gnat.pub(gnat, subject, payload, reply_to: reply)
      Process.sleep(100)
      counter(tables, :accepted) == 1
    end)

    assert [%{source: :nats, event: %{type: "io.ankusa.tenant.suspended"}}] =
             Events.recent(10, tables: tables)

    refute_receive {:msg, %{topic: ^reply}}, 300

    stop_supervised!(:nats)
    eventually(fn -> Process.whereis(config.connection) == nil end)
  end

  describe "settings/1" do
    test "one map per server, with no inbox and the console's name" do
      config = %{
        servers: [%{host: "n1", port: 4222}, %{host: "n2", port: 4223}],
        subject: "s",
        username: nil,
        password: nil,
        token: nil,
        tls: false
      }

      assert [
               %{host: "n1", port: 4222, inbox: false, name: "ankusa-console"} = one,
               %{host: "n2", port: 4223}
             ] = NATS.settings(config)

      refute Map.has_key?(one, :tls)
      refute Map.has_key?(one, :password)
    end

    test "secrets are functions, kept out of inspect" do
      config = %{
        servers: [%{host: "n1", port: 4222}],
        subject: "s",
        username: "console",
        password: "pass-w0rd",
        token: "t0ken-value",
        tls: false
      }

      [settings] = NATS.settings(config)
      assert settings.username == "console"
      assert settings.password.() == "pass-w0rd"
      assert settings.token.() == "t0ken-value"
      refute inspect(settings) =~ "pass-w0rd"
      refute inspect(settings) =~ "t0ken-value"
    end

    test "TLS verifies the server by the configured host, a name or an address" do
      base = %{subject: "s", username: nil, password: nil, token: nil, tls: true}

      [named] = NATS.settings(Map.put(base, :servers, [%{host: "nats.example.com", port: 4222}]))
      assert named.tls
      assert named.ssl_opts[:verify] == :verify_peer
      assert named.ssl_opts[:server_name_indication] == ~c"nats.example.com"

      [address] = NATS.settings(Map.put(base, :servers, [%{host: "10.0.0.1", port: 4222}]))
      assert address.ssl_opts[:verify] == :verify_peer
      assert address.ssl_opts[:server_name_indication] == ~c"10.0.0.1"
    end
  end
end
