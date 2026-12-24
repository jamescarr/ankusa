defmodule Ankusa.Sink.RabbitMQOptionsTest do
  @moduledoc """
  What `Ankusa.Sink.RabbitMQ` tells core about its options, without a broker: which
  keys take a `{{ var }}` template.
  """

  use ExUnit.Case, async: true

  alias Ankusa.Sink.RabbitMQ
  alias Ankusa.Sink.Template

  test "its address key is compiled as a template, a connection option is refused one" do
    assert [{RabbitMQ, opts}] =
             Template.normalize_sinks!("s", [
               {RabbitMQ, [exchange: "x", routing_key: "x.{{ tenant }}"]}
             ])

    assert {:template, _parts} = opts[:routing_key]

    assert_raise ArgumentError, ~r/templates are not supported on exchange/, fn ->
      Template.normalize_sinks!("s", [{RabbitMQ, [exchange: "{{ tenant }}"]}])
    end
  end
end
