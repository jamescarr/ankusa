defmodule AnkusaConsole.UUID do
  @moduledoc """
  Replay job ids. One job started on several nodes carries one `job_id`, a
  lowercase UUID the console chooses, so every node runs the same job and a
  repeated start is the same job again. `v7/0` makes one that sorts by the
  time it was made; `valid?/1` is the rule a node holds a job id to.
  """

  @uuid ~r/\A[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}\z/

  @doc "A new UUIDv7, lowercase and hyphenated."
  @spec v7() :: String.t()
  def v7 do
    ms = System.system_time(:millisecond)
    <<rand_a::12, rand_b::62, _::6>> = :crypto.strong_rand_bytes(10)

    <<a::binary-8, b::binary-4, c::binary-4, d::binary-4, e::binary-12>> =
      Base.encode16(<<ms::48, 7::4, rand_a::12, 2::2, rand_b::62>>, case: :lower)

    Enum.join([a, b, c, d, e], "-")
  end

  @doc "Whether `value` is a lowercase, hyphenated UUID, as a node accepts a job id."
  @spec valid?(term()) :: boolean()
  def valid?(value) when is_binary(value), do: Regex.match?(@uuid, value)
  def valid?(_value), do: false
end
