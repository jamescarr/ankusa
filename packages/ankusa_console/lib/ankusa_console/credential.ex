defmodule AnkusaConsole.Credential do
  @moduledoc """
  The bearer token a request to a node is sent under.

  `:service` is the read-only token the pollers share
  (`ANKUSA_CONSOLE_SERVICE_TOKEN`, possibly none); `:operator` is the token
  an operator signed in with. Every request made for an operator goes under
  its own token, so the nodes enforce its scopes and their audit trails name
  it.

  `fingerprint` is the first 8 hex characters of the token's SHA-256, the
  prefix of the `admin.auth.tokens[].sha256` a node's config holds for it, or
  `"none"` without a token. It is what a page shows of a token. The token
  itself is never in `inspect/1`.
  """

  @derive {Inspect, only: [:kind, :fingerprint]}
  @enforce_keys [:kind, :fingerprint]
  defstruct [:kind, :token, :fingerprint]

  @type kind :: :service | :operator
  @type t :: %__MODULE__{kind: kind(), token: String.t() | nil, fingerprint: String.t()}

  @doc "The pollers' credential: the service token, or none."
  @spec service(String.t() | nil) :: t()
  def service(token) when is_binary(token) or is_nil(token), do: new(:service, token)

  @doc "An operator's credential."
  @spec operator(String.t()) :: t()
  def operator(token) when is_binary(token), do: new(:operator, token)

  @doc "The first 8 hex characters of the token's SHA-256, or `\"none\"`."
  @spec fingerprint(String.t() | nil) :: String.t()
  def fingerprint(nil), do: "none"

  def fingerprint(token) when is_binary(token) do
    :sha256 |> :crypto.hash(token) |> binary_part(0, 4) |> Base.encode16(case: :lower)
  end

  defp new(kind, token),
    do: %__MODULE__{kind: kind, token: token, fingerprint: fingerprint(token)}
end
