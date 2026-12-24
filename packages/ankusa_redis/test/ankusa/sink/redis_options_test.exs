defmodule Ankusa.Sink.RedisOptionsTest do
  @moduledoc """
  What `Ankusa.Sink.Redis` tells core about its options, without a broker: which
  keys take a `{{ var }}` template.
  """

  use ExUnit.Case, async: true

  alias Ankusa.Sink.Redis
  alias Ankusa.Sink.Template

  test "its address key is compiled as a template, a connection option is refused one" do
    assert [{Redis, opts}] =
             Template.normalize_sinks!("s", [
               {Redis, [url: "redis://r", channel: "x.{{ tenant }}"]}
             ])

    assert {:template, _parts} = opts[:channel]

    assert_raise ArgumentError, ~r/templates are not supported on url/, fn ->
      Template.normalize_sinks!("s", [{Redis, [url: "redis://{{ tenant }}", channel: "c"]}])
    end
  end
end
