defmodule Ankusa.Gateway.AuthTest do
  @moduledoc """
  The credential primitives the gateway's authentication chain is built from:
  bearer extraction, static-token hashing, client-certificate identities, JWT
  verification and the named realms of a keys server.
  """

  use ExUnit.Case, async: false

  import Ankusa.TestHelpers

  alias Ankusa.Gateway.Authn
  alias Ankusa.Gateway.Authn.JWT.Keys
  alias Ankusa.Gateway.Authn.JWT.Verifier
  alias Ankusa.Gateway.Authn.{MTLS, Token}
  alias Ankusa.Gateway.Principal

  @issuer "https://idp.test/"
  @audience "ankusa-gateway"
  @key "gateway.auth.authenticators[0]"
  @tls_dir Path.expand("../../../../ankusa/test/fixtures/tls", __DIR__)

  defp bearer(token), do: [{"authorization", "Bearer " <> token}]

  defp conn(headers \\ []) do
    Enum.reduce(headers, Plug.Test.conn(:get, "/v1/claims/acme/x"), fn {k, v}, c ->
      Plug.Conn.put_req_header(c, k, v)
    end)
  end

  defp jwt_block!(extra) do
    Verifier.jwt_block!(
      Map.merge(%{issuer: @issuer, audience: @audience, leeway_s: 0}, extra),
      @key
    )
  end

  defp keypair(kid \\ "k1") do
    jwk = JOSE.JWK.generate_key({:ec, "P-256"})
    {_, public} = jwk |> JOSE.JWK.to_public() |> JOSE.JWK.to_map()
    {jwk, Map.put(public, "kid", kid)}
  end

  defp claims(overrides \\ %{}) do
    now = System.os_time(:second)

    Map.merge(
      %{
        "iss" => @issuer,
        "aud" => @audience,
        "sub" => "alice@example.com",
        "exp" => now + 300,
        "iat" => now,
        "scope" => "openid claims:read tenant:acme",
        "ankusa_tenants" => ["globex"]
      },
      overrides
    )
  end

  defp sign(jwk, claims, header \\ %{}) do
    header = Map.merge(%{"alg" => "ES256", "kid" => "k1"}, header)
    {_, compact} = jwk |> JOSE.JWT.sign(header, claims) |> JOSE.JWS.compact()
    compact
  end

  # ── the Authorization header ───────────────────────────────────────────────

  describe "bearer/1" do
    test "accepts Bearer in any case and nothing else" do
      assert {:ok, "abc"} = Authn.bearer(conn(bearer("abc")))
      assert {:ok, "abc"} = Authn.bearer(conn([{"authorization", "bearer abc"}]))
      assert :error = Authn.bearer(conn())
      assert :error = Authn.bearer(conn([{"authorization", "Basic abc"}]))
      assert :error = Authn.bearer(conn([{"authorization", "Bearer "}]))
      assert :error = Authn.bearer(conn([{"authorization", "Bearer a b"}]))

      assert :error =
               Authn.bearer(conn([{"authorization", "Bearer " <> String.duplicate("a", 9_000)}]))
    end

    test "two Authorization headers are refused" do
      conn =
        conn()
        |> Map.update!(
          :req_headers,
          &(&1 ++ [{"authorization", "Bearer a"}, {"authorization", "Bearer b"}])
        )

      assert :error = Authn.bearer(conn)
    end
  end

  # ── static tokens ──────────────────────────────────────────────────────────

  test "the hash is the lowercase hex sha256 of the token" do
    assert Token.hash("abc") ==
             "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
  end

  # ── client certificates ────────────────────────────────────────────────────

  describe "MTLS.identities/1" do
    defp mtls_pem_der(name) do
      [{:Certificate, der, _}] =
        @tls_dir |> Path.join(name) |> File.read!() |> :public_key.pem_decode()

      der
    end

    test "lists the common name of a certificate" do
      assert MTLS.identities(mtls_pem_der("client.pem")) == ["cn:ankusa-test-client"]
      assert MTLS.identities(mtls_pem_der("server.pem")) |> Enum.member?("cn:localhost")
      assert MTLS.identities("garbage") == []
    end

    test "the subject alternative names come before the common name" do
      %{client_config: client} =
        :public_key.pkix_test_data(%{
          server_chain: %{root: [], peer: []},
          client_chain: %{
            root: [],
            peer: [
              extensions: [
                {:Extension, {2, 5, 29, 17}, false,
                 [
                   {:dNSName, ~c"ops.example.com"},
                   {:rfc822Name, ~c"ops@example.com"},
                   {:uniformResourceIdentifier, ~c"spiffe://prod/ops"},
                   {:iPAddress, <<10, 0, 0, 7>>}
                 ]}
              ]
            ]
          }
        })

      der = Keyword.fetch!(client, :cert)

      assert [
               "dns:ops.example.com",
               "email:ops@example.com",
               "uri:spiffe://prod/ops",
               "ip:10.0.0.7" | _common_names
             ] = MTLS.identities(der)
    end
  end

  # ── JWT verification ───────────────────────────────────────────────────────

  describe "verify/5" do
    defp verify_server(inst, server, realm_jwt) do
      start_supervised!({Keys, instance: inst, server: server, realms: %{admin: realm_jwt}})
      server
    end

    test "returns the claims of a valid token and :error for a bad one" do
      {jwk, public} = keypair()
      {other, _other_public} = keypair()
      inst = unique_instance()
      jwt = jwt_block!(%{keys: [public]})
      server = verify_server(inst, :gateway_keys_test, jwt)

      good = claims()
      assert {:ok, ^good} = Verifier.verify(sign(jwk, good), jwt, inst, :admin, server)

      for token <- [
            sign(other, claims()),
            sign(jwk, claims(%{"iss" => "https://other.test/"})),
            sign(jwk, claims(%{"exp" => System.os_time(:second) - 10}))
          ] do
        assert :error = Verifier.verify(token, jwt, inst, :admin, server)
      end
    end

    test "principal/2 reads scopes, tenants and the subject from the claims" do
      jwt = jwt_block!(%{keys: [keypair() |> elem(1)]})

      assert {:ok,
              %Principal{
                id: "alice@example.com",
                scopes: ["claims:read"],
                tenants: ["acme", "globex"]
              }} =
               Verifier.principal(claims(), jwt)
    end

    test "a keys server serves its own named realms" do
      {jwk, public} = keypair()
      inst = unique_instance()
      jwt = jwt_block!(%{keys: [public]})
      server = verify_server(inst, :gateway_keys_test, jwt)

      assert [%JOSE.JWK{}] = Keys.candidates(inst, :admin, "k1", server)
      assert Keys.candidates(inst, :other, "k1", server) == []
      assert Keys.candidates(inst, :admin, "k1") == []

      token = sign(jwk, claims())

      assert {:ok, %{"sub" => "alice@example.com"}} =
               Verifier.verify(token, jwt, inst, :admin, server)

      assert :error = Verifier.verify(token, jwt, inst, :admin, :no_such_server)
    end

    test "an explicit realm's bad static key is named by its label" do
      inst = unique_instance()
      realm = %{keys: ["not a key"], label: "gateway.auth.authenticators[3]"}

      Process.flag(:trap_exit, true)

      assert {:error, {%ArgumentError{message: message}, _}} =
               Keys.start_link(instance: inst, server: :bad_keys, realms: %{x: realm})

      assert message =~ "gateway.auth.authenticators[3].keys[0]"
    end

    test "a private or shared key in the configuration is refused" do
      {jwk, _public} = keypair()
      {_, private} = JOSE.JWK.to_map(jwk)
      {_, oct} = "secret" |> JOSE.JWK.from_oct() |> JOSE.JWK.to_map()

      for key <- [private, oct, "not a key"] do
        assert_raise ArgumentError, ~r/must be a public RSA, EC or OKP key/, fn ->
          Verifier.public_key!(key, "gateway.auth.authenticators[0].keys[0]")
        end
      end
    end
  end

  # ── the block's own rules ──────────────────────────────────────────────────

  describe "jwt_block!/2" do
    test "fills the defaults and keeps the configured ones" do
      {_jwk, public} = keypair()
      jwt = jwt_block!(%{keys: [public]})

      assert jwt.issuer == @issuer
      assert jwt.audience == @audience
      assert jwt.refresh_ms == 300_000
      assert jwt.min_refresh_ms == 10_000
      assert jwt.leeway_s == 0
      assert jwt.scope_claim == "scope"
      assert jwt.tenants_claim == "ankusa_tenants"
      assert [%{"kty" => "EC"}] = jwt.keys
    end

    test "refuses an unknown key by its dotted name" do
      assert_raise ArgumentError,
                   ~r/unknown Ankusa.Gateway.Config key: gateway\.auth\.authenticators\[0\]\.bogus/,
                   fn -> jwt_block!(%{bogus: 1}) end
    end

    test "needs an issuer, an audience, and a jwks_url or keys" do
      assert_raise ArgumentError, ~r/issuer must be set/, fn ->
        Verifier.jwt_block!(%{audience: @audience}, @key)
      end

      assert_raise ArgumentError, ~r/audience must be set/, fn ->
        Verifier.jwt_block!(%{issuer: @issuer}, @key)
      end

      assert_raise ArgumentError, ~r/needs jwks_url or keys/, fn ->
        Verifier.jwt_block!(%{issuer: @issuer, audience: @audience}, @key)
      end
    end

    test "a plain-HTTP JWKS URL is accepted for a loopback host only" do
      assert jwt_block!(%{jwks_url: "http://127.0.0.1:8080/jwks"}).jwks_url ==
               "http://127.0.0.1:8080/jwks"

      assert jwt_block!(%{jwks_url: "https://idp.test/jwks"}).jwks_url ==
               "https://idp.test/jwks"

      assert_raise ArgumentError, ~r/must be https/, fn ->
        jwt_block!(%{jwks_url: "http://idp.test/jwks"})
      end
    end
  end
end
