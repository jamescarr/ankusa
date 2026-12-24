defmodule Ankusa.Sink.KafkaOptionsTest do
  @moduledoc """
  What `Ankusa.Sink.Kafka` tells core about its options, without a broker: which
  keys take a `{{ var }}` template.
  """

  use ExUnit.Case, async: true

  alias Ankusa.Sink.Kafka
  alias Ankusa.Sink.Template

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
