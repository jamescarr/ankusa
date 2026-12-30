defmodule AnkusaConsole.Events.Redis do
  @moduledoc """
  Lifecycle events from Redis pub/sub: a subscription to
  `ANKUSA_CONSOLE_REDIS_CHANNEL`, the channel the fleet's `lifecycle.sinks`
  entry of type `redis` publishes to.

  Redis keeps nothing on a channel: the subscription takes every message
  published from the moment it is made, and a message published while the
  console is not subscribed is gone for it (the audit trail still brings the
  change, two seconds later). Every console gets every message. The console's
  Redis user needs permission to subscribe to the channel and nothing else.

  A node's Redis sink counts the subscribers each publish reached and retries
  a publish that reached none (`no_subscribers`), holding that node's
  lifecycle events behind it. While the console is subscribed it is such a
  subscriber; it must not be the only thing a fleet relies on to hear them.

  ## Process model

  `c:AnkusaConsole.Events.Source.connect/1` starts a `Redix.PubSub`
  connection linked to the source's process (`sync_connect: false`, 2 s to
  connect) and subscribes the source to the channel. Redix makes the
  connection, and makes it again after it closes (backoff from 500 ms to 5 s),
  subscribing again by itself each time. The source reports `:connected` when
  Redix confirms the subscription and `{:disconnected, reason}` when Redix
  says the connection went (`:tcp_closed`, `:econnrefused`, …). A first
  connection that has not confirmed within a second is
  `{:disconnected, :not_connected}`, since Redix says nothing about attempts
  that fail before one succeeded.

  A subscriber only reads, so a connection whose peer went without closing it
  would never be noticed: every 15 s the source sends `PING` on it, and a
  `PING` not answered within 2 s is `{:disconnected, :no_pong}`; the source
  then stops the connection and starts another 5 s later. A server that
  refuses the credentials or the database stops the connection:
  `{:disconnected, :refused_by_server}` when it happens on the first attempt,
  and the source tries again 5 s later.

  The URL's password reaches Redix as `{module, function, [closure]}`, so
  neither the child spec, the source's state nor the connection's holds it.
  A `rediss://` URL connects over TLS and verifies the server with Redix's
  defaults (`verify: :verify_peer` and the system's CA certificates).
  """

  use AnkusaConsole.Events.Source, source: :redis

  @connect_timeout_ms 2_000
  @backoff_initial_ms 500
  @backoff_max_ms 5_000
  @confirm_ms 1_000
  @ping_ms 15_000
  @pong_timeout_ms 2_000
  @stop_ms 1_000

  @impl AnkusaConsole.Events.Source
  def connect(config) do
    with {:ok, options} <- options(config.url),
         {:ok, pubsub} <- start(options) do
      subscribe(pubsub, config)
    end
  end

  @impl AnkusaConsole.Events.Source
  def handle_info(
        {:redix_pubsub, pubsub, ref, kind, properties},
        %{pubsub: pubsub, ref: ref} = link
      ),
      do: pubsub_message(kind, properties, link)

  def handle_info({__MODULE__, :unconfirmed, timer}, %{timer: timer} = link),
    do: {:status, {:disconnected, :not_connected}, %{link | timer: nil}}

  def handle_info({__MODULE__, :ping, timer}, %{timer: timer} = link), do: ping(link)

  def handle_info(_message, link), do: {:ignore, link}

  @impl AnkusaConsole.Events.Source
  def disconnect(link), do: stop(link.pubsub)

  @doc false
  # Redix's start options for a URL: the password behind an MFA, and the
  # console's timeouts.
  @spec options(String.t()) :: {:ok, keyword()} | {:error, :invalid_url}
  def options(url) do
    options = Redix.URI.to_start_options(url)

    options =
      case Keyword.fetch(options, :password) do
        {:ok, password} ->
          Keyword.put(options, :password, {__MODULE__, :password, [fn -> password end]})

        :error ->
          options
      end

    {:ok,
     options ++
       [
         sync_connect: false,
         timeout: @connect_timeout_ms,
         backoff_initial: @backoff_initial_ms,
         backoff_max: @backoff_max_ms
       ]}
  rescue
    ArgumentError -> {:error, :invalid_url}
  end

  @doc false
  # The MFA Redix calls for the password when it connects.
  @spec password((-> String.t())) :: String.t()
  def password(fun) when is_function(fun, 0), do: fun.()

  # ── connecting ─────────────────────────────────────────────────────────────

  defp start(options) do
    case Redix.PubSub.start_link(options) do
      {:ok, pubsub} -> {:ok, pubsub}
      _other -> {:error, :client_not_started}
    end
  end

  # Redix makes its first connection before it answers the call, so a server
  # that refuses the credentials stops the connection inside it.
  defp subscribe(pubsub, config) do
    {:ok, ref} = Redix.PubSub.subscribe(pubsub, config.channel, self())

    link = %{
      pubsub: pubsub,
      ref: ref,
      ping_ms: Map.get(config, :ping_ms, @ping_ms),
      timer: nil
    }

    {:ok, schedule(link, :unconfirmed, @confirm_ms)}
  catch
    :exit, reason ->
      stop(pubsub)
      if refused?(reason), do: {:error, :refused_by_server}, else: {:error, :not_subscribed}
  end

  defp refused?({%Redix.Error{}, _call}), do: true
  defp refused?(_reason), do: false

  # ── what Redix says ────────────────────────────────────────────────────────

  defp pubsub_message(:message, %{payload: payload}, link), do: {:payload, payload, link}

  defp pubsub_message(:subscribed, _properties, link),
    do: {:status, :connected, schedule(link, :ping, link.ping_ms)}

  defp pubsub_message(:disconnected, %{error: error}, link),
    do: {:status, {:disconnected, reason(error)}, %{link | timer: nil}}

  defp pubsub_message(_kind, _properties, link), do: {:ignore, link}

  defp reason(%Redix.ConnectionError{reason: reason}) when is_atom(reason), do: reason
  defp reason(_error), do: :connection_lost

  # A closed connection is Redix's to report (`:disconnected`), and a
  # connection process that exited the source's to see (its exit).
  defp ping(link) do
    case Redix.PubSub.ping(link.pubsub, @pong_timeout_ms) do
      :ok -> {:ignore, schedule(link, :ping, link.ping_ms)}
      {:error, %Redix.ConnectionError{reason: :closed}} -> {:ignore, %{link | timer: nil}}
      _no_pong -> {:reconnect, :no_pong, link}
    end
  catch
    :exit, _reason -> {:ignore, %{link | timer: nil}}
  end

  defp schedule(link, kind, ms) do
    timer = make_ref()
    Process.send_after(self(), {__MODULE__, kind, timer}, ms)
    %{link | timer: timer}
  end

  # ── stopping ───────────────────────────────────────────────────────────────

  # The connection is linked to this process, its parent: a `:shutdown` from
  # it stops the connection, and its socket closes with it.
  defp stop(pubsub) do
    monitor = Process.monitor(pubsub)
    Process.exit(pubsub, :shutdown)

    receive do
      {:DOWN, ^monitor, :process, _pid, _reason} -> :ok
    after
      @stop_ms ->
        Process.exit(pubsub, :kill)

        receive do
          {:DOWN, ^monitor, :process, _pid, _reason} -> :ok
        end
    end

    Process.unlink(pubsub)

    receive do
      {:EXIT, ^pubsub, _reason} -> :ok
    after
      0 -> :ok
    end
  end
end
