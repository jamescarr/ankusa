defmodule AnkusaConsole.RequestId do
  @moduledoc """
  The `x-request-id` one write sends to every node it reaches, so their audit
  rows can be told apart from any other and joined into one change:
  `"console."` and 24 lowercase hex characters. A node keeps an id of at most
  128 characters of `[A-Za-z0-9._:-]` as it is, and this is one.
  """

  @doc "A new request id."
  @spec generate() :: String.t()
  def generate, do: "console." <> Base.encode16(:crypto.strong_rand_bytes(12), case: :lower)
end
