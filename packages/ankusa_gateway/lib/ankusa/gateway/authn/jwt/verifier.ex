defmodule Ankusa.Gateway.Authn.JWT.Verifier do
  @moduledoc """
  JWT verification for the gateway's `jwt` authenticator: a token is accepted
  when all of these hold:

    * it is a JWS signed with an asymmetric algorithm (`RS*`, `PS*`, `ES*`,
      `EdDSA`) by a key of the configured set. `none` and the `HS*` family are
      never accepted, so a token cannot be forged by presenting a public key
      as an HMAC secret;
    * `iss` equals the block's `issuer` and `aud` is, or contains, its
      `audience` (or one of its entries, when that is a list);
    * `exp` is present and not past, and `nbf`, when present, is not ahead,
      each with `leeway_s` seconds of clock-skew leeway;
    * `sub` names the caller (it becomes the principal's id).

  The principal's scopes come from the `scope_claim` claim (a space-delimited
  string as in RFC 9068, or a list), and its tenants from `tenants_claim` (a
  list of tenant ids, or `["*"]`) together with any `tenant:<id>` scopes. Scopes
  this system does not define (`openid`, `email`) are ignored.

  The same module validates one `jwt` block (`jwt_block!/2`) and parses a
  configured key (`public_key!/2`), so the authenticator and its keys server
  take their rules from one place.
  """

  alias Ankusa.Gateway.Authn.JWT.Keys
  alias Ankusa.Gateway.Principal

  @algorithms ~w(RS256 RS384 RS512 PS256 PS384 PS512 ES256 ES384 ES512 EdDSA)

  @doc """
  The claims of `token` when it passes every rule above: a signature by one of
  the keys `server` holds for `realm` (`Ankusa.Gateway.Authn.JWT.Keys`), and the
  issuer, audience, expiry, not-before and subject checks against `jwt`.
  `:error` otherwise. A `kid` the server has no key for asks it for a refresh
  (rate limited) and refuses this token.
  """
  @spec verify(binary(), map(), atom(), term(), atom()) :: {:ok, map()} | :error
  def verify(token, jwt, instance, realm, server) do
    with {:ok, kid} <- key_id(token),
         {:ok, claims} <-
           verify_signature(
             token,
             Keys.candidates(instance, realm, kid, server),
             instance,
             realm,
             kid,
             server
           ),
         :ok <- check_claims(claims, jwt, System.os_time(:second)) do
      {:ok, claims}
    else
      _ -> :error
    end
  end

  @doc """
  The principal of verified `claims`: `sub` as its id, scopes from
  `scope_claim`, tenants from `tenants_claim` and the `tenant:` scopes.
  `claims` and `groups` stay at their defaults.
  """
  @spec principal(map(), map()) :: {:ok, Principal.t()}
  def principal(claims, jwt) do
    scopes = words(claims[jwt.scope_claim])
    tenants = words(claims[jwt.tenants_claim])
    {:ok, Principal.new(claims["sub"], scopes, tenants)}
  end

  @doc """
  Validate one `jwt` block: its keys, the https JWKS URL, the static keys, the
  ranges and claim names, then what verifying needs (an issuer, an audience,
  and a JWKS URL or keys). Messages name `key`; returns the block with its
  defaults.
  """
  @spec jwt_block!(term(), String.t()) :: map()
  def jwt_block!(jwt, key) do
    jwt = jwt!(jwt, key)

    if is_nil(jwt.issuer), do: raise(ArgumentError, "#{key}.issuer must be set")
    if jwt.audience in [nil, []], do: raise(ArgumentError, "#{key}.audience must be set")

    if is_nil(jwt.jwks_url) and jwt.keys == [] do
      raise ArgumentError, "#{key} needs jwks_url or keys"
    end

    jwt
  end

  @doc false
  # Parse one configured key (a JWK map or a PEM string) into a `JOSE.JWK`,
  # raising for anything that is not an asymmetric public key.
  @spec public_key!(term(), String.t()) :: JOSE.JWK.t()
  def public_key!(key, name) do
    jwk =
      try do
        case key do
          map when is_map(map) -> map |> stringify() |> JOSE.JWK.from_map()
          pem when is_binary(pem) -> JOSE.JWK.from_pem(pem)
        end
      rescue
        _ -> :error
      catch
        _, _ -> :error
      end

    with %JOSE.JWK{} = jwk <- jwk,
         {_, %{"kty" => kty} = fields} when kty in ["RSA", "EC", "OKP"] <- JOSE.JWK.to_map(jwk),
         false <- Map.has_key?(fields, "d") do
      jwk
    else
      _ ->
        raise ArgumentError,
              "#{name} must be a public RSA, EC or OKP key as a JWK or PEM (private and shared keys are refused)"
    end
  end

  # The token's own `kid`, or `nil`. A token whose header is not a JSON object
  # is not a JWS at all.
  defp key_id(token) do
    case JOSE.JWS.peek_protected(token) |> JSON.decode() do
      {:ok, %{"kid" => kid}} when is_binary(kid) -> {:ok, kid}
      {:ok, %{} = header} when not is_map_key(header, "kid") -> {:ok, nil}
      _ -> :error
    end
  rescue
    _ -> :error
  catch
    _, _ -> :error
  end

  defp verify_signature(_token, [], instance, realm, kid, server) do
    # A kid we have no key for may be a rotation: ask for a refresh (rate
    # limited by the cache) and refuse this request.
    if kid, do: Keys.refresh(instance, realm, server)
    :error
  end

  defp verify_signature(token, keys, _instance, _realm, _kid, _server) do
    Enum.find_value(keys, :error, fn jwk ->
      case JOSE.JWT.verify_strict(jwk, @algorithms, token) do
        {true, %JOSE.JWT{fields: claims}, _jws} -> {:ok, claims}
        _ -> nil
      end
    end)
  rescue
    _ -> :error
  catch
    _, _ -> :error
  end

  defp check_claims(claims, jwt, now) do
    leeway = jwt.leeway_s

    with true <- claims["iss"] == jwt.issuer,
         true <- audience?(claims["aud"], jwt.audience),
         true <- is_number(claims["exp"]) and now - leeway < claims["exp"],
         true <- not_before?(claims["nbf"], now, leeway),
         true <- is_binary(claims["sub"]) and claims["sub"] != "" do
      :ok
    else
      _ -> :error
    end
  end

  defp not_before?(nil, _now, _leeway), do: true
  defp not_before?(nbf, now, leeway) when is_number(nbf), do: nbf - leeway <= now
  defp not_before?(_other, _now, _leeway), do: false

  defp audience?(aud, wanted) do
    presented = aud |> List.wrap() |> Enum.filter(&is_binary/1)
    Enum.any?(List.wrap(wanted), &(&1 in presented))
  end

  # A claim holding a list of strings, or a space-delimited string of them.
  defp words(value) when is_binary(value), do: String.split(value, " ", trim: true)
  defp words(value) when is_list(value), do: Enum.filter(value, &is_binary/1)
  defp words(_other), do: []

  # -- the block's own rules -------------------------------------------------

  @defaults %{
    issuer: nil,
    audience: nil,
    jwks_url: nil,
    keys: [],
    refresh_ms: 300_000,
    min_refresh_ms: 10_000,
    leeway_s: 30,
    scope_claim: "scope",
    tenants_claim: "ankusa_tenants"
  }

  defp jwt!(jwt, key) do
    given = map!(jwt, key)
    unknown_keys!(given, @defaults, key)
    jwt = Map.merge(@defaults, given)

    jwt
    |> optional_string!(:issuer, key)
    |> audience!(key)
    |> jwks_url!(key)
    |> static_keys!(key)
    |> int_in!(:refresh_ms, 1_000..86_400_000, key)
    |> int_in!(:min_refresh_ms, 0..86_400_000, key)
    |> int_in!(:leeway_s, 0..3_600, key)
    |> claim_name!(:scope_claim, key)
    |> claim_name!(:tenants_claim, key)
  end

  defp optional_string!(jwt, field, key) do
    case Map.fetch!(jwt, field) do
      nil ->
        jwt

      value when is_binary(value) and value != "" ->
        jwt

      other ->
        raise ArgumentError, "#{key}.#{field} must be a non-empty string, got #{inspect(other)}"
    end
  end

  defp audience!(jwt, key) do
    case jwt.audience do
      nil ->
        jwt

      aud when is_binary(aud) and aud != "" ->
        jwt

      [_ | _] = auds ->
        if Enum.all?(auds, &(is_binary(&1) and &1 != "")),
          do: jwt,
          else: raise(ArgumentError, "#{key}.audience must be a string or a list of strings")

      other ->
        raise ArgumentError,
              "#{key}.audience must be a string or a list of strings, got #{inspect(other)}"
    end
  end

  # The JWKS is fetched over TLS: a plain-HTTP URL would let anyone on the path
  # mint tokens, so http is accepted for loopback hosts only (a sidecar, a test).
  defp jwks_url!(jwt, key) do
    case jwt.jwks_url do
      nil ->
        jwt

      url when is_binary(url) ->
        case URI.parse(url) do
          %URI{scheme: "https", host: host} when is_binary(host) and host != "" ->
            jwt

          %URI{scheme: "http", host: host} when is_binary(host) ->
            if loopback_host?(host),
              do: jwt,
              else: raise(ArgumentError, "#{key}.jwks_url must be https:// (got #{inspect(url)})")

          _ ->
            raise ArgumentError, "#{key}.jwks_url must be an https:// URL, got #{inspect(url)}"
        end

      other ->
        raise ArgumentError, "#{key}.jwks_url must be a URL string, got #{inspect(other)}"
    end
  end

  defp loopback_host?("localhost"), do: true

  defp loopback_host?(host) do
    case :inet.parse_strict_address(String.to_charlist(host)) do
      {:ok, ip} -> loopback?(ip)
      {:error, _} -> false
    end
  end

  defp loopback?({127, _, _, _}), do: true
  defp loopback?({0, 0, 0, 0, 0, 0, 0, 1}), do: true
  defp loopback?({0, 0, 0, 0, 0, 0xFFFF, high, _low}), do: Bitwise.bsr(high, 8) == 127
  defp loopback?(_ip), do: false

  defp static_keys!(jwt, key) do
    case jwt.keys do
      keys when is_list(keys) ->
        keys
        |> Enum.with_index()
        |> Enum.each(fn {k, i} -> public_key!(k, "#{key}.keys[#{i}]") end)

        jwt

      other ->
        raise ArgumentError,
              "#{key}.keys must be a list of JWKs or PEM public keys, got #{inspect(other)}"
    end
  end

  defp stringify(map), do: Map.new(map, fn {k, v} -> {to_string(k), v} end)

  defp int_in!(jwt, field, range, key) do
    value = Map.fetch!(jwt, field)

    if is_integer(value) and value in range,
      do: jwt,
      else:
        raise(
          ArgumentError,
          "#{key}.#{field} must be an integer from #{range.first} to #{range.last}, got #{inspect(value)}"
        )
  end

  defp claim_name!(jwt, field, key) do
    case Map.fetch!(jwt, field) do
      name when is_binary(name) and name != "" -> jwt
      other -> raise ArgumentError, "#{key}.#{field} must be a claim name, got #{inspect(other)}"
    end
  end

  # helpers ------------------------------------------------------------------

  defp map!(value, _key) when is_map(value), do: Map.new(value)

  defp map!(value, key) when is_list(value) do
    if Keyword.keyword?(value),
      do: Map.new(value),
      else: raise(ArgumentError, "#{key} must be a map or keyword list")
  end

  defp map!(other, key),
    do: raise(ArgumentError, "#{key} must be a map or keyword list, got #{inspect(other)}")

  defp unknown_keys!(given, known, key) do
    for k <- Map.keys(given), not Map.has_key?(known, k) do
      raise ArgumentError, "unknown Ankusa.Gateway.Config key: #{key}.#{k}"
    end
  end
end
