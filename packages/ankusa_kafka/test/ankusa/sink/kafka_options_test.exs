defmodule Ankusa.Sink.KafkaOptionsTest do
  @moduledoc """
  What `Ankusa.Sink.Kafka` tells core about its options, without a broker: which
  keys take a `{{ var }}` template, and that an option's old name is refused.
  """

  use ExUnit.Case, async: true

  alias Ankusa.Sink.Kafka
  alias Ankusa.Sink.Template

  test "an option under the name it had before the shared vocabulary is refused" do
    for old <- [:produce_timeout_ms, :max_record_bytes, :ssl] do
      assert_raise ArgumentError, ~r/Ankusa\.Sink\.Kafka: #{old} was renamed/, fn ->
        Kafka.validate_opts!([{old, true}])
      end
    end

    assert :ok = Kafka.validate_opts!(timeout_ms: 1, max_message_bytes: 1, tls: true)
  end

  test "tls is handed to brod as ssl, with sasl" do
    assert Kafka.brod_connection_opts(tls: true, sasl: {:plain, "u", "p"}, topic: "t") ==
             [ssl: true, sasl: {:plain, "u", "p"}]
  end

  test "its address key is compiled as a template, a connection option is refused one" do
    assert [{Kafka, opts}] =
             Template.normalize_sinks!("s", [
               {Kafka, [brokers: ["k:9092"], topic: "x.{{ tenant }}"]}
             ])

    assert {:template, _parts} = opts[:topic]

    assert_raise ArgumentError, ~r/templates are not supported on brokers/, fn ->
      Template.normalize_sinks!("s", [{Kafka, [brokers: ["{{ tenant }}:9092"], topic: "t"]}])
    end
  end
end
