defmodule AnkusaConsole.Events.Kafka do
  @moduledoc """
  Lifecycle events from Kafka: every partition of `ANKUSA_CONSOLE_KAFKA_TOPIC`,
  the topic the fleet's `lifecycle.sinks` entry of type `kafka` produces to.

  The source reads every record produced from the moment it subscribes
  (`begin_offset: :latest`), on every partition, and never an earlier one.
  It joins no consumer group and commits no offset: every console gets every
  record, and a console that restarts starts from now again. A partition whose
  offset falls out of range starts again from its newest record. The console's
  Kafka user needs permission to describe and read the topic, and nothing
  else.

  ## Process model

  `c:AnkusaConsole.Events.Source.connect/1` first reads the cluster's topic
  list from one of the brokers, on a connection of its own (2 s to connect,
  5 s for the answer). It reads the whole list, never the one topic by name:
  a metadata request that names a topic creates it on a broker that
  auto-creates topics. A topic that is not there is
  `{:disconnected, :unknown_topic}`; no broker answering is
  `{:disconnected, :no_broker}`.

  Then it starts a brod client registered as `:ankusa_console_kafka`, with
  topic auto-creation off, and a `:brod_topic_subscriber` on that client
  (`AnkusaConsole.Events.Kafka.Subscriber`), both linked to the source's
  process. The subscriber calls `AnkusaConsole.Events.ingest/3` with each
  record's value and acknowledges it at once: brod's partition consumers fetch
  ahead at most ten unacknowledged records, so the intake's pace is the
  fetch's, and nothing waits in the source's mailbox.

  The source looks at the subscriber's partition consumers (100 ms after
  connecting, then every 5 s): when each has its connection it reports
  `:connected`; two looks in a row that find one without, half a second apart,
  report `{:disconnected, :not_subscribed}`, and the consumers keep trying to
  connect by themselves. A client that exits (it does when no broker answers
  its metadata request) disconnects the source, which connects again 5 s
  later.

  Every 60 s it reads the topic's partition count again the same way; when it
  changed, it starts the client and the subscriber again, so a partition added
  to the topic is read from then on (a client keeps the count it first read).
  Every partition starts again from its newest record, so the events of the
  moment the restart takes are left to the audit trail. A read that fails
  changes nothing: the looks at the consumers say whether the brokers are
  there.

  A SASL password reaches brod as a function (`:brod_utils.init_sasl_opt/1`),
  so neither the client's state nor its reports hold it.
  """

  use AnkusaConsole.Events.Source, source: :kafka

  alias AnkusaConsole.Events

  # Not `:ankusa_console_events`: brod names an ETS table after its client,
  # and that name is the event ring's (`AnkusaConsole.Events.tables/0`).
  @client :ankusa_console_kafka
  @connect_timeout_ms 2_000
  @request_timeout_ms 5_000
  @first_look_ms 100
  @look_ms 5_000
  @retry_look_ms 500
  @health_timeout_ms 1_000
  @recount_ms 60_000
  @stop_ms 1_000

  @consumer_config [begin_offset: :latest, offset_reset_policy: :reset_to_latest]

  @impl AnkusaConsole.Events.Source
  def connect(config) do
    link = %{
      endpoints: endpoints(config.brokers),
      topic: config.topic,
      connection: connection(config),
      client: Map.get(config, :client, @client),
      intake: Map.get_lazy(config, :intake, &Events.intake/0),
      recount_ms: Map.get(config, :recount_ms, @recount_ms),
      partitions: nil,
      client_pid: nil,
      subscriber: nil,
      connected: false,
      misses: 0,
      look: nil,
      recount: nil
    }

    with {:ok, count} <- partitions(link),
         {:ok, link} <- start(%{link | partitions: count}) do
      {:ok, link |> look(@first_look_ms) |> schedule_recount()}
    end
  end

  @impl AnkusaConsole.Events.Source
  def handle_info({__MODULE__, :look, ref}, %{look: ref} = link) do
    case :brod_topic_subscriber.health_check(link.subscriber, @health_timeout_ms) do
      [] -> subscribed(link)
      _errors -> missed(link)
    end
  end

  def handle_info({__MODULE__, :recount, ref}, %{recount: ref} = link) do
    case partitions(link) do
      {:ok, count} when count == link.partitions ->
        {:ignore, schedule_recount(link)}

      {:ok, count} ->
        stop_both(link)

        case start(%{link | partitions: count, client_pid: nil, subscriber: nil}) do
          {:ok, link} -> {:ignore, link |> look(@first_look_ms) |> schedule_recount()}
          {:error, reason} -> {:reconnect, reason, %{link | client_pid: nil, subscriber: nil}}
        end

      {:error, _reason} ->
        {:ignore, schedule_recount(link)}
    end
  end

  def handle_info(_message, link), do: {:ignore, link}

  @impl AnkusaConsole.Events.Source
  def disconnect(link), do: stop_both(link)

  @doc false
  # brod's connection options: TLS that verifies the brokers, and SASL with
  # the password behind a function.
  @spec connection(map()) :: keyword()
  def connection(config) do
    tls(config[:tls]) ++ sasl(config[:sasl])
  end

  # ── connecting ─────────────────────────────────────────────────────────────

  # The topic's partition count, from the whole topic list on a connection of
  # its own (never linked to this process).
  defp partitions(link) do
    options =
      link.connection ++
        [connect_timeout: @connect_timeout_ms, request_timeout: @request_timeout_ms]

    case :brod.get_metadata(link.endpoints, :all, options) do
      {:ok, %{topics: topics}} -> count(topics, link.topic)
      {:error, _reason} -> {:error, :metadata_unreadable}
    end
  catch
    :throw, {:failed_to_connect, _reasons} -> {:error, :no_broker}
    :throw, _other -> {:error, :metadata_unreadable}
    :exit, _reason -> {:error, :no_broker}
  end

  defp count(topics, topic) do
    case Enum.find(topics, &(&1.name == topic)) do
      %{partitions: [_ | _] = partitions} -> {:ok, length(partitions)}
      %{} -> {:error, :no_partitions}
      nil -> {:error, :unknown_topic}
    end
  end

  # `link.connection` already holds the SASL password behind a function.
  defp start(link) do
    config =
      [allow_topic_auto_creation: false, connect_timeout: @connect_timeout_ms] ++
        link.connection

    case :brod_client.start_link(link.endpoints, link.client, config) do
      {:ok, client} -> start_subscriber(%{link | client_pid: client})
      {:error, _reason} -> {:error, :client_not_started}
    end
  end

  defp start_subscriber(link) do
    subscription = %{
      client: link.client,
      topic: link.topic,
      cb_module: __MODULE__.Subscriber,
      init_data: link.intake,
      message_type: :message,
      partitions: :all,
      consumer_config: @consumer_config
    }

    case :brod_topic_subscriber.start_link(subscription) do
      {:ok, subscriber} ->
        {:ok, %{link | subscriber: subscriber}}

      {:error, _reason} ->
        stop_both(link)
        {:error, :subscriber_not_started}
    end
  end

  # ── looking at the subscription ────────────────────────────────────────────

  defp subscribed(%{connected: true} = link),
    do: {:ignore, look(%{link | misses: 0}, @look_ms)}

  defp subscribed(link),
    do: {:status, :connected, look(%{link | connected: true, misses: 0}, @look_ms)}

  # The second miss in a row says so, once.
  defp missed(%{misses: 1} = link) do
    link = look(%{link | connected: false, misses: 2}, @retry_look_ms)
    {:status, {:disconnected, :not_subscribed}, link}
  end

  defp missed(link),
    do: {:ignore, look(%{link | misses: min(link.misses + 1, 2)}, @retry_look_ms)}

  defp look(link, ms) do
    ref = make_ref()
    Process.send_after(self(), {__MODULE__, :look, ref}, ms)
    %{link | look: ref}
  end

  defp schedule_recount(link) do
    ref = make_ref()
    Process.send_after(self(), {__MODULE__, :recount, ref}, link.recount_ms)
    %{link | recount: ref}
  end

  # ── stopping ───────────────────────────────────────────────────────────────

  # The subscriber first: it monitors the client and stops when the client
  # goes.
  defp stop_both(link) do
    stop(link.subscriber)
    stop(link.client_pid)
  end

  # Both are linked to this process, their parent: a `:shutdown` from it stops
  # them, and the client's partition consumers and connections with it.
  defp stop(nil), do: :ok

  defp stop(pid) do
    monitor = Process.monitor(pid)
    Process.exit(pid, :shutdown)

    receive do
      {:DOWN, ^monitor, :process, _pid, _reason} -> :ok
    after
      @stop_ms ->
        Process.exit(pid, :kill)

        receive do
          {:DOWN, ^monitor, :process, _pid, _reason} -> :ok
        end
    end

    Process.unlink(pid)

    receive do
      {:EXIT, ^pid, _reason} -> :ok
    after
      0 -> :ok
    end
  end

  # ── settings ───────────────────────────────────────────────────────────────

  defp endpoints(brokers), do: for({host, port} <- brokers, do: {to_charlist(host), port})

  # kafka_protocol's `ssl: true` does not verify the broker. Each broker is
  # checked by the name or address it is reached at: kafka_protocol sets
  # `server_name_indication` to that host on every connection.
  defp tls(true) do
    [
      ssl: [
        verify: :verify_peer,
        cacerts: :public_key.cacerts_get(),
        customize_hostname_check: [
          match_fun: :public_key.pkix_verify_hostname_match_fun(:https)
        ]
      ]
    ]
  end

  defp tls(_tls), do: []

  defp sasl({mechanism, username, password}),
    do: :brod_utils.init_sasl_opt(sasl: {mechanism, username, password})

  defp sasl(_sasl), do: []

  defmodule Subscriber do
    @moduledoc false
    # The callbacks of the source's `:brod_topic_subscriber`, run in the
    # subscriber's process: each record's value goes to the intake and is
    # acknowledged, so the partition consumer fetches the next.

    @behaviour :brod_topic_subscriber

    require Record

    Record.defrecordp(
      :kafka_message,
      Record.extract(:kafka_message, from_lib: "kafka_protocol/include/kpro_public.hrl")
    )

    @impl :brod_topic_subscriber
    def init(_topic, intake), do: {:ok, [], intake}

    @impl :brod_topic_subscriber
    def handle_message(_partition, message, intake) do
      case kafka_message(message, :value) do
        value when is_binary(value) -> AnkusaConsole.Events.ingest(:kafka, value, intake)
        _none -> :ok
      end

      {:ok, :ack, intake}
    end
  end
end
