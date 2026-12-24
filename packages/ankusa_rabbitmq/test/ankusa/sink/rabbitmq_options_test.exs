defmodule Ankusa.Sink.RabbitMQOptionsTest do
  @moduledoc """
  What `Ankusa.Sink.RabbitMQ` tells core about its options, without a broker: which
  keys take a `{{ var }}` template, and that an option's old name is refused.
  """

  use ExUnit.Case, async: true

  alias Ankusa.Sink.RabbitMQ
  alias Ankusa.Sink.Template

  test "an option under the name it had before the shared vocabulary is refused" do
    assert_raise ArgumentError, ~r/Ankusa\.Sink\.RabbitMQ: confirm_timeout_ms was renamed/, fn ->
      RabbitMQ.validate_opts!(confirm_timeout_ms: 1)
    end

    assert :ok = RabbitMQ.validate_opts!(timeout_ms: 1)
  end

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
