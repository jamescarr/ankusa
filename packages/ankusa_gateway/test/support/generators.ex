defmodule Ankusa.Gateway.Test.Generators do
  @moduledoc """
  StreamData generators for the property tests in
  `test/ankusa/gateway/property/`: claim-check refs and packs, and the raw
  bytes and terms the parsers are fed.

  Every generator mixes well-formed values with hostile ones (raw bytes that
  are not UTF-8, off-by-one boundaries, one bit flipped in a valid value), so
  a property finds the input a parser mishandles rather than only the ones its
  author thought of.
  """

  use ExUnitProperties

  alias Ankusa.Gateway.ClaimCheck.Ref

  # The largest timestamp `Ankusa.Gateway.ULID` decodes (9999-12-31T23:59:59.999Z).
  @max_ms 253_402_300_799_999

  # ── bytes ────────────────────────────────────────────────────────────────

  @doc "Arbitrary bytes, mostly short, sometimes a few KiB."
  def bytes(max \\ 2048) do
    frequency([
      {6, binary(max_length: 32)},
      {3, binary(max_length: 256)},
      {1, binary(max_length: max)}
    ])
  end

  @doc "A short ASCII token, visible characters only."
  def token(max \\ 24), do: string([?!..?z], min_length: 1, max_length: max)

  @doc """
  An arbitrary term of modest size. `StreamData.term/0` grows floats and
  nested containers without bound, which is too slow for thousands of runs.
  """
  def simple_term do
    leaf =
      one_of([
        integer(),
        boolean(),
        constant(nil),
        atom(:alphanumeric),
        binary(max_length: 24)
      ])

    one_of([
      leaf,
      list_of(leaf, max_length: 4),
      tuple({leaf, leaf}),
      map_of(one_of([atom(:alphanumeric), binary(max_length: 8)]), leaf, max_length: 3)
    ])
  end

  @doc """
  `bytes` with one mutation: truncated, one bit flipped, a run of bytes
  inserted, a run zeroed, or a random tail appended.
  """
  def mutated(bytes_gen) do
    bind(bytes_gen, fn bytes ->
      bind(tuple({integer(0..7), integer(0..4095), binary(max_length: 16)}), fn {bit, at, extra} ->
        size = byte_size(bytes)
        pos = if size == 0, do: 0, else: rem(at, size)

        member_of([
          binary_part(bytes, 0, pos),
          flip(bytes, pos, bit),
          binary_part(bytes, 0, pos) <> extra <> binary_part(bytes, pos, size - pos),
          zero(bytes, pos, byte_size(extra) + 1),
          bytes <> extra
        ])
      end)
    end)
  end

  defp flip(<<>>, _pos, _bit), do: <<>>

  defp flip(bytes, pos, bit) do
    <<head::binary-size(^pos), byte, tail::binary>> = bytes
    <<head::binary, Bitwise.bxor(byte, Bitwise.bsl(1, bit)), tail::binary>>
  end

  defp zero(bytes, pos, count) do
    count = min(count, byte_size(bytes) - pos)
    <<head::binary-size(^pos), _::binary-size(^count), tail::binary>> = bytes
    <<head::binary, 0::size(count * 8), tail::binary>>
  end

  # ── claim-check refs and packs ───────────────────────────────────────────

  @doc "A valid tenant name: `[A-Za-z0-9_-]{1,64}`."
  def tenant_id do
    string([?a..?z, ?A..?Z, ?0..?9, ?_, ?-], min_length: 1, max_length: 64)
  end

  @doc "A pack id: 48-bit time (clamped to what `DateTime` holds), 64 random bits, 16 zero bits."
  def pack_id do
    gen all ms <- one_of([integer(0..@max_ms), member_of([0, 1, @max_ms])]),
            entropy <- binary(length: 8) do
      Ref.pack_id(ms, entropy)
    end
  end

  @doc "A position in a pack, with both ends of the 16-bit range over-represented."
  def pack_index do
    frequency([{4, integer(0..0xFFFF)}, {1, member_of([0, 1, 0xFFFE, 0xFFFF])}])
  end

  @doc "A claim id: a pack id with a position."
  def claim_id do
    gen all pack <- pack_id(), index <- pack_index() do
      Ref.claim_id(pack, index)
    end
  end

  @doc "A valid `%Ankusa.Gateway.ClaimCheck.Ref{}`."
  def ref do
    gen all tenant <- tenant_id(), claim <- claim_id() do
      %Ref{tenant_id: tenant, claim_id: claim}
    end
  end

  @doc "A claim body of 0 bytes to 1 MiB: mostly short, sometimes tens of KiB, rarely large."
  def claim_body do
    frequency([
      {10, binary(max_length: 64)},
      {3, binary(max_length: 1024)},
      {2, repeated(65_536)},
      {1, repeated(1_048_576)}
    ])
  end

  # StreamData builds a binary byte by byte, which is too slow by the KiB: a
  # random 16-byte seed repeated to a random length tests byte-exact placement
  # as well as random bytes do.
  defp repeated(max) do
    map({integer(0..max), binary(length: 16)}, fn {size, seed} ->
      binary_part(:binary.copy(seed, div(size, 16) + 1), 0, size)
    end)
  end

  @doc """
  `claims` for `Ankusa.Gateway.ClaimCheck.Pack.build/1`: one pack id, claim ids
  at positions `0..n-1`, bodies within a ~2 MiB budget, and the digest of each
  body.
  """
  def pack_claims do
    gen all pack <- pack_id(),
            count <- frequency([{8, integer(1..8)}, {3, integer(9..64)}, {1, integer(65..600)}]),
            bodies <- list_of(claim_body(), length: count),
            ids <- list_of(uuid(), length: count),
            types <- list_of(one_of([constant(nil), token()]), length: count),
            times <-
              list_of(one_of([constant(nil), integer(0..4_102_444_800_000)]), length: count) do
      bodies = budget(bodies, 2_097_152)

      [bodies, ids, types, times]
      |> Enum.zip()
      |> Enum.with_index()
      |> Enum.map(fn {{body, id, type, at}, index} ->
        %{
          claim_id: Ref.claim_id(pack, index),
          id: id,
          body: body,
          sha256: Base.encode16(:crypto.hash(:sha256, body), case: :lower),
          content_type: type,
          received_at: at
        }
      end)
    end
  end

  # Past the budget a body shrinks to empty: the count stays, the total does not.
  defp budget(bodies, limit) do
    {kept, _} =
      Enum.map_reduce(bodies, 0, fn body, used ->
        if used + byte_size(body) <= limit, do: {body, used + byte_size(body)}, else: {<<>>, used}
      end)

    kept
  end

  @doc "A UUID-shaped string."
  def uuid do
    gen all raw <- binary(length: 16) do
      <<a::binary-4, b::binary-2, c::binary-2, d::binary-2, e::binary-6>> = raw

      [a, b, c, d, e]
      |> Enum.map_join("-", &Base.encode16(&1, case: :lower))
    end
  end
end
