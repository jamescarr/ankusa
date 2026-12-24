defmodule Ankusa.Sink.RedisOptionsTest do
  @moduledoc """
  What `Ankusa.Sink.Redis` tells core about its options, without a broker: which
  keys take a `{{ var }}` template, and that an option's old name is refused.
  """

  use ExUnit.Case, async: true

  alias Ankusa.Sink.Redis
  alias Ankusa.Sink.Template

  test "an option under the name it had before the shared vocabulary is refused" do
    assert_raise ArgumentError, ~r/Ankusa\.Sink\.Redis: publish_timeout_ms was renamed/, fn ->
      Redis.validate_opts!(publish_timeout_ms: 1)
    end

    assert :ok = Redis.validate_opts!(timeout_ms: 1)
  end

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
