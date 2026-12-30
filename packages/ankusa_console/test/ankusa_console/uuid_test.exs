defmodule AnkusaConsole.UUIDTest do
  use ExUnit.Case, async: true

  alias AnkusaConsole.UUID

  test "v7/0 is a valid lowercase UUIDv7 carrying the time it was made" do
    before = System.system_time(:millisecond)
    id = UUID.v7()

    assert UUID.valid?(id)
    assert <<_::binary-14, "7", _::binary-4, variant, _::binary>> = id
    assert variant in ~c"89ab"

    {:ok, <<ms::48, _::binary>>} = id |> String.replace("-", "") |> Base.decode16(case: :lower)
    assert ms >= before and ms <= System.system_time(:millisecond)
    refute id == UUID.v7()
  end

  test "valid?/1 refuses what a node refuses as a job id" do
    refute UUID.valid?("0190C1E2-3F4A-7B5C-8D6E-7F8091A2B3C4")
    refute UUID.valid?("0190c1e2-3f4a-7b5c-8d6e")
    refute UUID.valid?("0190c1e23f4a7b5c8d6e7f8091a2b3c4")
    refute UUID.valid?(nil)
    assert UUID.valid?("0190c1e2-3f4a-7b5c-8d6e-7f8091a2b3c4")
  end
end
