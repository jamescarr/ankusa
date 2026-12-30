defmodule AnkusaConsole.RequestIdTest do
  use ExUnit.Case, async: true

  alias AnkusaConsole.RequestId

  test "a request id is console. and 24 lowercase hex characters, new each time" do
    id = RequestId.generate()
    assert id =~ ~r/\Aconsole\.[0-9a-f]{24}\z/
    refute id == RequestId.generate()
  end
end
