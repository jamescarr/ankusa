defmodule Ankusa.Gateway.Authn.MTLS do
  @moduledoc """
  Client certificates (`type: :mtls`): the identity is the certificate the
  listener's `gateway.tls: %{verify: :verify_peer}` handshake accepted. What it
  may do is configured per identity:

      %{type: :mtls, subject_map: %{
        "uri:spiffe://prod/ns/billing/sa/worker" => ["claims:read", "tenant:billing"],
        "cn:reports-exporter" => %{scopes: ["claims:read", "tenant:*"], groups: ["reports"]}
      }}

  A certificate offers identities in the order of `identities/1` (subject
  alternative names, then the common name); the first one in the map is the
  principal. A request with no peer certificate, or one none of whose
  identities is mapped, is `:skip`, so a bearer authenticator later in the
  chain can still identify it.

  Needs `gateway.tls` with `verify: :verify_peer` and a `cacertfile`; at most
  one per chain.
  """

  @behaviour Ankusa.Gateway.Authenticator

  alias Ankusa.Gateway.Options
  alias Ankusa.Gateway.Principal

  @oid_cn {2, 5, 4, 3}
  @oid_san {2, 5, 29, 17}

  @impl true
  def init!(config, key) do
    Options.unknown_keys!(config, [:subject_map], key)

    subject_map =
      case Map.get(config, :subject_map) do
        map when is_map(map) and map_size(map) > 0 ->
          Map.new(map, fn {identity, entry} -> subject!(identity, entry, key) end)

        other ->
          raise ArgumentError,
                "#{key}.subject_map must be a non-empty map of identity => scopes, got #{inspect(other)}"
      end

    %{subject_map: subject_map}
  end

  defp subject!(identity, entry, key) do
    identity = to_string(identity)
    entry_key = "#{key}.subject_map[#{identity}]"

    if identity == "" do
      raise ArgumentError, "#{key}.subject_map has an empty identity"
    end

    message =
      "#{entry_key} must be a list of scopes or a map with scopes and groups"

    case entry do
      scopes when is_list(scopes) ->
        {identity, %{scopes: scopes!(scopes, entry_key, message), groups: []}}

      %{} = map ->
        unless Enum.all?(Map.keys(map), &(&1 in [:scopes, :groups])) do
          raise ArgumentError, message
        end

        {identity,
         %{
           scopes: scopes!(Map.get(map, :scopes, []), entry_key, message),
           groups: groups!(Map.get(map, :groups, []), message)
         }}

      _other ->
        raise ArgumentError, message
    end
  end

  defp scopes!(scopes, key, message) do
    if is_list(scopes) and Enum.all?(scopes, &is_binary/1),
      do: Options.scopes!(scopes, "#{key}.scopes"),
      else: raise(ArgumentError, message)
  end

  defp groups!(groups, message) do
    if is_list(groups) and Enum.all?(groups, &is_binary/1),
      do: groups,
      else: raise(ArgumentError, message)
  end

  @impl true
  def credential(conn, _ctx) do
    case Plug.Conn.get_peer_data(conn) do
      %{ssl_cert: der} when is_binary(der) -> {:ok, der}
      _ -> :none
    end
  end

  @impl true
  def authenticate(conn, %{config: %{subject_map: subject_map}} = ctx) do
    with {:ok, der} <- credential(conn, ctx),
         {identity, %{scopes: scopes, groups: groups}} <- first_mapped(der, subject_map) do
      {:ok, %{Principal.new(identity, scopes) | groups: groups}, nil}
    else
      _ -> :skip
    end
  end

  defp first_mapped(der, subject_map) do
    Enum.find_value(identities(der), fn identity ->
      case subject_map do
        %{^identity => entry} -> {identity, entry}
        _ -> nil
      end
    end)
  end

  @doc """
  The identities a DER certificate offers, in lookup order: subject alternative
  names, then the common name. `[]` for a certificate that cannot be parsed.
  """
  @spec identities(binary()) :: [String.t()]
  def identities(der) do
    {:OTPCertificate,
     {:OTPTBSCertificate, _v, _serial, _tbs_sig, _issuer, _validity, subject, _spki, _iuid, _suid,
      extensions}, _alg, _cert_sig} =
      :public_key.pkix_decode_cert(der, :otp)

    sans(extensions) ++ common_names(subject)
  rescue
    _ -> []
  catch
    _, _ -> []
  end

  defp sans(:asn1_NOVALUE), do: []

  defp sans(extensions) do
    for {:Extension, @oid_san, _critical, names} <- extensions,
        name <- names,
        identity = san(name),
        do: identity
  end

  defp san({:dNSName, name}), do: "dns:" <> to_string(name)
  defp san({:rfc822Name, name}), do: "email:" <> to_string(name)
  defp san({:uniformResourceIdentifier, uri}), do: "uri:" <> to_string(uri)

  defp san({:iPAddress, bytes}) when byte_size(bytes) in [4, 16] do
    "ip:" <> (bytes |> ip_tuple() |> :inet.ntoa() |> to_string())
  end

  defp san(_other), do: nil

  defp ip_tuple(<<a, b, c, d>>), do: {a, b, c, d}

  defp ip_tuple(<<a::16, b::16, c::16, d::16, e::16, f::16, g::16, h::16>>),
    do: {a, b, c, d, e, f, g, h}

  defp common_names({:rdnSequence, rdns}) do
    for rdn <- rdns,
        {:AttributeTypeAndValue, @oid_cn, value} <- rdn,
        name = directory_string(value),
        do: "cn:" <> name
  end

  defp directory_string({tag, value}) when tag in [:utf8String, :printableString, :teletexString],
    do: to_string(value)

  defp directory_string(value) when is_binary(value), do: value
  defp directory_string(value) when is_list(value), do: to_string(value)
  defp directory_string(_other), do: nil
end
