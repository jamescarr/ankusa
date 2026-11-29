defmodule Ankusa.Gateway.Authn.Token do
  @moduledoc """
  Static bearer tokens (`type: :token`), for workers, CI and scripts:

      %{type: :token, tokens: [
        %{id: "worker", sha256: "<hex of sha256(token)>", scopes: ["claims:read", "tenant:*"],
          groups: ["workers"], claims: %{"team" => "billing"}}
      ]}

  The configuration holds each token's SHA-256, never the token (see `hash/1`,
  which is also how the image's config loader hashes a plaintext one). `scopes`
  are the operation and `tenant:` scopes of `Ankusa.Gateway.Principal` (unknown
  ones are refused at boot; empty is allowed), `groups` and `claims` are carried
  onto the principal for authorizers that read them.

  A bearer token no entry matches is `:skip`, not a refusal: another
  authenticator of the chain (a `jwt` one) may own it. `ids` are unique within
  the authenticator.
  """

  @behaviour Ankusa.Gateway.Authenticator

  alias Ankusa.Gateway.Authn
  alias Ankusa.Gateway.Options
  alias Ankusa.Gateway.Principal

  @keys [:tokens]
  @token_keys [:id, :sha256, :scopes, :groups, :claims]

  @impl true
  def init!(config, key) do
    Options.unknown_keys!(config, @keys, key)

    tokens =
      case Map.get(config, :tokens) do
        [_ | _] = tokens ->
          tokens
          |> Enum.with_index()
          |> Enum.map(fn {t, i} -> token!(t, "#{key}.tokens[#{i}]") end)

        other ->
          raise ArgumentError, "#{key}.tokens must be a non-empty list, got #{inspect(other)}"
      end

    ids = Enum.map(tokens, & &1.id)

    case ids -- Enum.uniq(ids) do
      [] -> :ok
      [dup | _] -> raise ArgumentError, "#{key}.tokens: duplicate id #{dup}"
    end

    %{tokens: tokens}
  end

  defp token!(entry, key) do
    given = Options.map!(entry, key)
    Options.unknown_keys!(given, @token_keys, key)
    id = Map.get(given, :id)

    unless is_binary(id) and byte_size(id) in 1..128 and String.printable?(id) do
      raise ArgumentError, "#{key}.id must be a non-empty printable string, got #{inspect(id)}"
    end

    sha256 = Map.get(given, :sha256)

    unless is_binary(sha256) and Regex.match?(~r/\A[0-9a-fA-F]{64}\z/, sha256) do
      raise ArgumentError,
            "#{key}.sha256 must be the 64-character hex SHA-256 of the token " <>
              "(`printf %s \"$TOKEN\" | shasum -a 256`)"
    end

    claims = Map.get(given, :claims, %{})

    unless is_map(claims) and Enum.all?(Map.keys(claims), &is_binary/1) do
      raise ArgumentError, "#{key}.claims must be a map with string keys, got #{inspect(claims)}"
    end

    %{
      id: id,
      sha256: String.downcase(sha256),
      scopes: Options.scopes!(Map.get(given, :scopes, []), "#{key}.scopes"),
      groups: Options.string_list!(Map.get(given, :groups, []), "#{key}.groups"),
      claims: claims
    }
  end

  @impl true
  def credential(conn, _ctx) do
    case Authn.bearer(conn) do
      {:ok, token} -> {:ok, token}
      :error -> :none
    end
  end

  @impl true
  def authenticate(conn, %{config: %{tokens: tokens}}) do
    with {:ok, token} <- Authn.bearer(conn),
         %{id: id, scopes: scopes} <- match(tokens, hash(token)) do
      entry = Enum.find(tokens, &(&1.id == id))
      {:ok, %{Principal.new(id, scopes) | groups: entry.groups, claims: entry.claims}, nil}
    else
      _ -> :skip
    end
  end

  @doc "The lowercase hex SHA-256 of `token`: what `sha256:` in the configuration holds."
  @spec hash(binary()) :: String.t()
  def hash(token), do: :crypto.hash(:sha256, token) |> Base.encode16(case: :lower)

  # Every entry is compared, whether or not an earlier one matched.
  defp match(tokens, hash) do
    Enum.reduce(tokens, nil, fn entry, found ->
      if Plug.Crypto.secure_compare(hash, entry.sha256) and found == nil, do: entry, else: found
    end)
  end
end
