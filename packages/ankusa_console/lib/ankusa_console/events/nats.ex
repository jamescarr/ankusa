defmodule AnkusaConsole.Events.NATS do
  @moduledoc """
  Lifecycle events from NATS: a plain subscription on
  `ANKUSA_CONSOLE_NATS_SUBJECT`, the subject the fleet's `lifecycle.sinks`
  entry of type `nats` publishes to.

  The subscription takes every message published on the subject from the
  moment it is made: every console gets every message, and nothing is
  replayed. The console makes no stream, no durable consumer and no queue
  group of its own; the JetStream stream that stores the subject is the
  operator's, and the node needs it whether or not a console listens. The
  console's NATS user needs permission to subscribe to the subject and
  nothing else.

  A node publishes each event as a JetStream request: the message's reply
  subject is the node's inbox for the stream's acknowledgement. The console
  reads a message's `body` only and never publishes, to that subject or any
  other. While it is subscribed, a subject no stream covers no longer fails
  fast on the node as `no_stream`: the node's publish waits for an
  acknowledgement that does not come, until the sink's `timeout_ms`.

  ## Process model

  `c:AnkusaConsole.Events.Source.connect/1` starts a
  `Gnat.ConnectionSupervisor`, linked to the source's process, which makes the
  connection (one of the configured servers at random per attempt) and makes
  it again 2 s after it closes or fails. The handshake runs in that
  supervisor, never in the source. The source looks the connection up and
  subscribes, itself as the subscriber, then monitors the connection; when the
  connection goes it reports `{:disconnected, :connection_closed}` and
  subscribes again on the next connection. A connection not there after two
  looks, about a second apart, is `{:disconnected, :not_connected}`.

  Passwords and tokens reach gnat as functions, so neither its processes'
  state nor their reports hold them.
  """

  use AnkusaConsole.Events.Source, source: :nats

  @connection __MODULE__.Connection
  @client_name "ankusa-console"
  @backoff_ms 2_000
  @connect_timeout_ms 2_000
  @first_try_ms 100
  @retry_ms 1_000
  @stop_ms 1_000

  @impl AnkusaConsole.Events.Source
  def connect(config) do
    name = Map.get(config, :connection, @connection)

    settings = %{
      name: name,
      backoff_period: @backoff_ms,
      connection_settings: settings(config)
    }

    case Gnat.ConnectionSupervisor.start_link(settings) do
      {:ok, supervisor} ->
        link = %{
          supervisor: supervisor,
          name: name,
          subject: config.subject,
          conn: nil,
          monitor: nil,
          misses: 0,
          timer: nil
        }

        {:ok, schedule(link, @first_try_ms)}

      {:error, reason} ->
        {:error, reason}
    end
  end

  @impl AnkusaConsole.Events.Source
  def handle_info({__MODULE__, :subscribe, ref}, %{timer: ref, conn: nil} = link),
    do: subscribe(%{link | timer: nil})

  def handle_info({:DOWN, monitor, :process, _pid, _reason}, %{monitor: monitor} = link)
      when is_reference(monitor) do
    link = schedule(%{link | conn: nil, monitor: nil, misses: 2}, @first_try_ms)
    {:status, {:disconnected, :connection_closed}, link}
  end

  def handle_info({:msg, %{body: body}}, link),
    do: {:payload, IO.iodata_to_binary(body), link}

  def handle_info(_message, link), do: {:ignore, link}

  @impl AnkusaConsole.Events.Source
  def disconnect(link) do
    if is_reference(link.monitor), do: Process.demonitor(link.monitor, [:flush])
    stop(link.supervisor)
  end

  @doc false
  # The connection settings gnat is given, one map per server.
  @spec settings(map()) :: [map()]
  def settings(config) do
    for %{host: host, port: port} <- config.servers do
      %{
        host: host,
        port: port,
        name: @client_name,
        inbox: false,
        connection_timeout: @connect_timeout_ms
      }
      |> put(:username, config[:username])
      |> put(:password, secret(config[:password]))
      |> put(:token, secret(config[:token]))
      |> tls(config[:tls], host)
    end
  end

  # ── subscribing ────────────────────────────────────────────────────────────

  defp subscribe(link) do
    case Process.whereis(link.name) do
      nil -> miss(link)
      pid -> subscribe(link, pid)
    end
  end

  defp subscribe(link, pid) do
    case Gnat.sub(pid, self(), link.subject) do
      {:ok, _sid} ->
        monitor = Process.monitor(pid)
        {:status, :connected, %{link | conn: pid, monitor: monitor, misses: 0}}

      _other ->
        miss(link)
    end
  rescue
    ArgumentError -> {:reconnect, :invalid_subject, link}
  catch
    # The connection went, or did not answer: a subscription it may still
    # have made goes with it, and the supervisor makes another.
    :exit, _reason ->
      Process.exit(pid, :kill)
      miss(link)
  end

  # The second look in a row that finds no connection says so, once.
  defp miss(%{misses: 1} = link),
    do: {:status, {:disconnected, :not_connected}, schedule(%{link | misses: 2}, @retry_ms)}

  defp miss(link),
    do: {:ignore, schedule(%{link | misses: min(link.misses + 1, 2)}, @retry_ms)}

  defp schedule(link, ms) do
    ref = make_ref()
    Process.send_after(self(), {__MODULE__, :subscribe, ref}, ms)
    %{link | timer: ref}
  end

  # The supervisor is linked to this process, its parent: it stops on the
  # parent's `:shutdown`, and the connection, linked to it, closes with it.
  defp stop(supervisor) do
    monitor = Process.monitor(supervisor)
    Process.exit(supervisor, :shutdown)

    receive do
      {:DOWN, ^monitor, :process, _pid, _reason} -> :ok
    after
      @stop_ms ->
        Process.exit(supervisor, :kill)

        receive do
          {:DOWN, ^monitor, :process, _pid, _reason} -> :ok
        end
    end

    Process.unlink(supervisor)

    receive do
      {:EXIT, ^supervisor, _reason} -> :ok
    after
      0 -> :ok
    end
  end

  # ── settings ───────────────────────────────────────────────────────────────

  defp put(settings, _key, nil), do: settings
  defp put(settings, key, value), do: Map.put(settings, key, value)

  defp secret(nil), do: nil
  defp secret(value) when is_binary(value), do: fn -> value end

  # gnat upgrades a socket that is already connected, so ssl knows the server
  # only by `server_name_indication`: without it the certificate's name would
  # not be checked. A name is checked against the certificate's names, an
  # address against its addresses.
  defp tls(settings, true, host) do
    ssl_opts = [
      verify: :verify_peer,
      cacerts: :public_key.cacerts_get(),
      server_name_indication: to_charlist(host),
      customize_hostname_check: [
        match_fun: :public_key.pkix_verify_hostname_match_fun(:https)
      ]
    ]

    Map.merge(settings, %{tls: true, ssl_opts: ssl_opts})
  end

  defp tls(settings, _tls, _host), do: settings
end
