defmodule Ankusa.Gateway.UUIDv7 do
  @moduledoc """
  UUIDv7 generation (RFC 9562 §5.7): 48-bit Unix millisecond timestamp followed
  by 74 random bits.

  Ordering is at **millisecond granularity only**. Two ids generated inside the
  same millisecond are random relative to each other, and a backwards clock step
  (NTP correcting) can yield an id that sorts before an earlier one. That is
  sufficient for what ids are used for here — a lexicographically time-sortable
  key, an audit record's name and a unique index key — and records are ordered
  by a store's own `seq`, never by id.

  If intra-millisecond ordering is ever genuinely needed (an audit listing
  sorted by id, say), the fix is RFC 9562's counter layout: a 12-bit counter in
  `rand_a` that borrows from the next millisecond on rollover. That needs
  shared mutable state (`:atomics`) plus a clock-regression guard, which is a
  deliberate design change rather than a tweak.
  """

  @doc "Generate a UUIDv7 as a lowercase, hyphenated string."
  @spec generate() :: String.t()
  def generate, do: generate(System.system_time(:millisecond))

  @doc "Generate a UUIDv7 for a specific Unix millisecond timestamp."
  @spec generate(integer()) :: String.t()
  def generate(ms) when is_integer(ms) do
    <<rand_a::12, rand_b::62, _::6>> = :crypto.strong_rand_bytes(10)

    <<ms::48, 7::4, rand_a::12, 2::2, rand_b::62>>
    |> encode()
  end

  defp encode(<<a::32, b::16, c::16, d::16, e::48>>) do
    [
      Base.encode16(<<a::32>>, case: :lower),
      Base.encode16(<<b::16>>, case: :lower),
      Base.encode16(<<c::16>>, case: :lower),
      Base.encode16(<<d::16>>, case: :lower),
      Base.encode16(<<e::48>>, case: :lower)
    ]
    |> Enum.join("-")
  end
end
