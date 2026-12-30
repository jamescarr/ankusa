defmodule AnkusaConsole.Events.KafkaTest do
  # Against the test fleet's Redpanda (docker-compose.yml), each test on a
  # topic of its own that it creates and deletes.
  use ExUnit.Case, async: true

  # brod logs every refused connection and every stopped consumer.
  @moduletag :capture_log

  alias AnkusaConsole.{Changed, Events, UUID}
  alias AnkusaConsole.Events.{Kafka, Source}

  @kafka [{~c"127.0.0.1", 19_192}]

  setup do
    key = System.unique_integer([:positive])
    {tables, intake} = intake("kafka_#{key}")
    %{tables: tables, intake: intake, key: key}
  end

  defp intake(name) do
    tables =
      Events.create_tables(%{
        ring: :"#{name}_ring",
        ids: :"#{name}_ids",
        order: :"#{name}_order",
        stats: :"#{name}_stats"
      })

    intake =
      Events.intake(
        tables: tables,
        topic: "#{name}-events",
        changed: [table: Changed.create_table(:"#{name}_changed")],
        instances: fn -> [] end,
        poke: fn _ids -> :ok end
      )

    {tables, intake}
  end

  defp topic!(key, partitions \\ 1) do
    topic = "console.test.#{key}"

    config = %{
      name: topic,
      num_partitions: partitions,
      replication_factor: 1,
      assignments: [],
      configs: []
    }

    :ok = :brod.create_topics(@kafka, [config], %{timeout: 10_000})
    on_exit(fn -> :brod.delete_topics(@kafka, [topic], 10_000) end)
    topic
  end

  defp topics do
    {:ok, %{topics: topics}} = :brod.get_metadata(@kafka, :all)
    Enum.map(topics, & &1.name)
  end

  # A producer of the test's own.
  defp producer!(key) do
    client = :"kafka_test_producer_#{key}"

    :ok =
      :brod.start_client(@kafka, client,
        auto_start_producers: true,
        allow_topic_auto_creation: false
      )

    on_exit(fn -> :brod.stop_client(client) end)
    client
  end

  defp produce(client, topic, value, partition \\ 0),
    do: :ok = :brod.produce_sync(client, topic, partition, "", value)

  defp config(topic, key, intake, extra \\ %{}) do
    Map.merge(
      %{
        brokers: [{"127.0.0.1", 19_192}],
        topic: topic,
        tls: false,
        sasl: nil,
        client: :"kafka_test_client_#{key}",
        intake: intake
      },
      extra
    )
  end

  defp start(intake, config, id \\ :kafka) do
    spec = Source.child_spec(Kafka, :kafka, config, intake: intake, retry_ms: 50)
    start_supervised!(Supervisor.child_spec(spec, id: id))
  end

  defp source(tables), do: Enum.find(Events.sources(tables), &(&1.source == :kafka))
  defp status(tables), do: tables |> source() |> then(&(&1 && &1.status))
  defp counter(tables, name), do: tables |> source() |> then(&((&1 && &1.counters[name]) || 0))

  defp eventually(fun, timeout_ms \\ 10_000) do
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

  defp lifecycle do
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
  end

  test "takes the records produced after it subscribed, never an earlier one, and keeps acknowledging",
       %{tables: tables, intake: intake, key: key} do
    topic = topic!(key)
    producer = producer!(key)
    produce(producer, topic, "before the source")

    start(intake, config(topic, key, intake))
    eventually(fn -> status(tables) == :connected end)
    Process.sleep(500)
    assert counter(tables, :received) == 0

    produce(producer, topic, lifecycle())
    eventually(fn -> counter(tables, :accepted) == 1 end)

    assert [%{source: :kafka, event: %{type: "io.ankusa.tenant.suspended"}}] =
             Events.recent(10, tables: tables)

    # Past the consumer's ten unacknowledged records.
    for n <- 1..20, do: produce(producer, topic, "record #{n}")
    eventually(fn -> counter(tables, :received) == 21 end)
  end

  test "two sources on one topic each get every record", %{
    tables: tables,
    intake: intake,
    key: key
  } do
    topic = topic!(key)
    producer = producer!(key)
    {other_tables, other_intake} = intake("kafka_#{key}_other")

    start(intake, config(topic, key, intake))

    start(
      other_intake,
      config(topic, "#{key}_other", other_intake),
      :other
    )

    eventually(fn -> status(tables) == :connected and status(other_tables) == :connected end)

    produce(producer, topic, "for both")

    eventually(fn ->
      counter(tables, :received) == 1 and counter(other_tables, :received) == 1
    end)
  end

  test "a topic that is not there is reported and not created", %{
    tables: tables,
    intake: intake,
    key: key
  } do
    topic = "console.test.missing.#{key}"
    pid = start(intake, config(topic, key, intake))

    eventually(fn -> status(tables) == {:disconnected, :unknown_topic} end)
    Process.sleep(200)
    assert Process.alive?(pid)
    refute topic in topics()
  end

  test "a broker that is not there is reported, and the source keeps running", %{
    tables: tables,
    intake: intake,
    key: key
  } do
    {:ok, socket} = :gen_tcp.listen(0, ip: {127, 0, 0, 1})
    {:ok, port} = :inet.port(socket)
    :gen_tcp.close(socket)

    pid = start(intake, config("t", key, intake, %{brokers: [{"127.0.0.1", port}]}))

    eventually(fn -> status(tables) == {:disconnected, :no_broker} end, 5_000)
    assert Process.alive?(pid)
  end

  test "a partition added to the topic is read once the count is read again", %{
    tables: tables,
    intake: intake,
    key: key
  } do
    topic = topic!(key)

    start(intake, config(topic, key, intake, %{recount_ms: 200}))
    eventually(fn -> status(tables) == :connected end)

    :ok =
      :brod.create_partitions(
        @kafka,
        [%{topic: topic, new_partitions: %{count: 2, assignment: :undefined}}],
        %{timeout: 10_000}
      )

    # A client keeps the partition count it first read: a new producer each
    # time, until the record reaches the source.
    eventually(
      fn ->
        client = :"kafka_test_partition_#{System.unique_integer([:positive])}"
        :ok = :brod.start_client(@kafka, client, auto_start_producers: true)

        try do
          _ = :brod.produce_sync(client, topic, 1, "", "partition one")
        after
          :brod.stop_client(client)
        end

        Process.sleep(200)
        counter(tables, :received) > 0
      end,
      20_000
    )
  end

  # The client's default name, beside the application's own event tables:
  # brod names an ETS table after its client.
  test "the default client connects, and stopping the source stops it", %{
    tables: tables,
    intake: intake,
    key: key
  } do
    topic = topic!(key)
    start(intake, Map.delete(config(topic, key, intake), :client))
    eventually(fn -> status(tables) == :connected end)
    assert is_pid(Process.whereis(:ankusa_console_kafka))

    stop_supervised!(:kafka)
    assert Process.whereis(:ankusa_console_kafka) == nil
  end

  describe "connection/1" do
    test "plain is nothing" do
      assert Kafka.connection(%{tls: false, sasl: nil}) == []
    end

    test "TLS verifies the brokers" do
      assert [ssl: ssl] = Kafka.connection(%{tls: true, sasl: nil})
      assert ssl[:verify] == :verify_peer
      assert ssl[:customize_hostname_check][:match_fun]
    end

    test "the SASL password is a function, kept out of inspect" do
      assert [sasl: {:scram_sha_512, "console", password}] =
               Kafka.connection(%{tls: false, sasl: {:scram_sha_512, "console", "kafka-pw"}})

      assert password.() == "kafka-pw"

      refute inspect(Kafka.connection(%{tls: true, sasl: {:plain, "u", "kafka-pw"}})) =~
               "kafka-pw"
    end
  end
end
