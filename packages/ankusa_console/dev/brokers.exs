defmodule AnkusaConsole.Dev.Brokers do
  @moduledoc """
  What the test fleet's lifecycle sinks need and the nodes never create: the
  NATS JetStream stream that stores node a's subject, and the Kafka topic node
  a produces to. Node b's Redis channel needs nothing.

  `ensure!/0` creates each one when it is absent and leaves it alone when it is
  there, so the suite, the seed and the drill may all call it. Until it has run,
  node a's lifecycle publishes fail and, under the fleet's `dispatch.retry`,
  their events are dropped after two attempts: nothing changes a node before
  calling it.

      Code.require_file("dev/brokers.exs")
      AnkusaConsole.Dev.Brokers.ensure!()
  """

  alias Gnat.Jetstream.API.Stream

  @nats %{host: ~c"127.0.0.1", port: 4233}
  @kafka [{~c"127.0.0.1", 19_192}]

  @stream "CONSOLE_LIFECYCLE"
  @subject "console.lifecycle"
  @topic "console.lifecycle"
  @one_hour_ns 3_600 * 1_000_000_000

  @doc "The JetStream stream, the subject it covers and the Kafka topic."
  def names, do: %{stream: @stream, subject: @subject, topic: @topic}

  @doc "Create the stream and the topic when absent. Raises with the broker's answer."
  def ensure! do
    {:ok, _} = Application.ensure_all_started(:gnat)
    {:ok, _} = Application.ensure_all_started(:brod)
    ensure_stream!()
    ensure_topic!()
    :ok
  end

  defp ensure_stream! do
    {:ok, conn} = Gnat.start_link(@nats)

    try do
      case Stream.info(conn, @stream) do
        {:ok, _info} ->
          :ok

        {:error, %{"code" => 404}} ->
          stream = %Stream{
            name: @stream,
            subjects: [@subject],
            storage: :file,
            max_age: @one_hour_ns
          }

          case Stream.create(conn, stream) do
            {:ok, _info} -> :ok
            other -> raise "NATS: creating the stream #{@stream} answered #{inspect(other)}"
          end

        other ->
          raise "NATS: reading the stream #{@stream} answered #{inspect(other)}"
      end
    after
      Gnat.stop(conn)
    end
  end

  # The whole topic list, never metadata for the one topic: a broker that
  # auto-creates topics would create it on that request, with its defaults.
  # A create that fails because another caller just made it is fine.
  defp ensure_topic! do
    topic = %{
      name: @topic,
      num_partitions: 1,
      replication_factor: 1,
      assignments: [],
      configs: []
    }

    unless topic_exists?() do
      case :brod.create_topics(@kafka, [topic], %{timeout: 10_000}) do
        :ok ->
          :ok

        other ->
          topic_exists?() ||
            raise "Kafka: creating the topic #{@topic} answered #{inspect(other)}"
      end
    end

    :ok
  end

  defp topic_exists? do
    case :brod.get_metadata(@kafka, :all) do
      {:ok, %{topics: topics}} -> Enum.any?(topics, &(&1.name == @topic))
      other -> raise "Kafka: listing the topics answered #{inspect(other)}"
    end
  end
end
