defmodule Ankusa.Sink.NATSOptionsTest do
  @moduledoc """
  What `Ankusa.Sink.NATS` tells core about its options, without a broker: which
  keys take a `{{ var }}` template.
  """

  use ExUnit.Case, async: true

  alias Ankusa.Sink.NATS
  alias Ankusa.Sink.Template

  test "its address key is compiled as a template, a connection option is refused one" do
    assert [{NATS, opts}] =
             Template.normalize_sinks!("s", [
               {NATS, [servers: ["n:4222"], subject: "x.{{ tenant }}"]}
             ])

    assert {:template, _parts} = opts[:subject]

    assert_raise ArgumentError, ~r/templates are not supported on servers/, fn ->
      Template.normalize_sinks!("s", [{NATS, [servers: ["{{ tenant }}:4222"], subject: "s"]}])
    end
  end
end
