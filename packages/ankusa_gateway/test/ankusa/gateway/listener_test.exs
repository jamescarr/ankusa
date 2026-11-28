defmodule Ankusa.Gateway.ListenerTest do
  @moduledoc """
  `Ankusa.Gateway.Listener`: the Bandit options a listener's limits become, the
  TLS block it normalizes, and the address it binds.
  """

  use ExUnit.Case, async: true

  alias Ankusa.Gateway.Listener

  @tls_dir Path.expand("../../../../ankusa/test/fixtures/tls", __DIR__)

  # The listener defaults the gateway's config gives every listener.
  @listener %{
    max_connections: 20_000,
    num_acceptors: nil,
    read_timeout_ms: 10_000,
    body_read_timeout_ms: 15_000,
    request_deadline_ms: 30_000,
    max_requests_per_connection: 1_000,
    max_header_count: 64,
    max_header_length: 16_384,
    http2: false,
    drain_delay_ms: 5_000
  }

  defp listener(overrides), do: Map.merge(@listener, Map.new(overrides))

  defp tls(overrides) do
    Keyword.merge(
      [
        certfile: Path.join(@tls_dir, "server.pem"),
        keyfile: Path.join(@tls_dir, "server-key.pem")
      ],
      overrides
    )
  end

  describe "bandit_options/3" do
    test "applies the listener limits over Bandit's defaults, plain HTTP without a TLS block" do
      opts = Listener.bandit_options(listener(max_connections: 1_000, num_acceptors: 8), nil)

      assert opts[:scheme] == :http

      assert opts[:thousand_island_options] == [
               num_acceptors: 8,
               num_connections: 125,
               read_timeout: 10_000
             ]

      assert opts[:http_1_options] == [
               max_header_count: 64,
               max_header_length: 16_384,
               max_requests: 1_000
             ]

      assert opts[:http_2_options] == [enabled: false]
    end

    test "the connection cap is rounded up per acceptor, never below one" do
      assert [num_acceptors: 3, num_connections: 4, read_timeout: _] =
               Listener.bandit_options(listener(max_connections: 10, num_acceptors: 3), nil)[
                 :thousand_island_options
               ]

      assert [num_acceptors: 4, num_connections: 1, read_timeout: _] =
               Listener.bandit_options(listener(max_connections: 2, num_acceptors: 4), nil)[
                 :thousand_island_options
               ]
    end

    test "http2 is opt-in" do
      assert Listener.bandit_options(listener(http2: true), nil)[:http_2_options] ==
               [enabled: true]
    end

    test "extra Thousand Island options are appended, TLS or not" do
      plain = listener([])
      secure = Listener.normalize_tls!(tls([]), "gateway.tls")
      extra = [shutdown_timeout: 22_000]

      assert Listener.bandit_options(plain, nil, extra)[:thousand_island_options][
               :shutdown_timeout
             ] == 22_000

      assert Listener.bandit_options(plain, secure, extra)[:thousand_island_options][
               :shutdown_timeout
             ] == 22_000

      refute Keyword.has_key?(
               Listener.bandit_options(plain, nil)[:thousand_island_options],
               :shutdown_timeout
             )
    end

    test "a TLS block turns the listener into https and demands a client certificate under verify_peer" do
      ca = Path.join(@tls_dir, "ca.pem")

      block =
        Listener.normalize_tls!(tls(verify: :verify_peer, cacertfile: ca), "gateway.tls")

      opts = Listener.bandit_options(listener([]), block)

      assert opts[:scheme] == :https
      assert opts[:certfile] == Path.join(@tls_dir, "server.pem")
      assert opts[:keyfile] == Path.join(@tls_dir, "server-key.pem")

      transport = opts[:thousand_island_options][:transport_options]
      assert transport[:verify] == :verify_peer
      assert transport[:fail_if_no_peer_cert] == true
      assert transport[:cacertfile] == ca
      assert transport[:versions] == [:"tlsv1.2", :"tlsv1.3"]
      refute Keyword.has_key?(transport, :ciphers)
      assert opts[:thousand_island_options][:read_timeout] == 10_000
    end

    test "verify_none sends no client-certificate demand, and ciphers become suites" do
      block =
        Listener.normalize_tls!(
          tls(ciphers: ["ECDHE-RSA-AES256-GCM-SHA384"]),
          "gateway.tls"
        )

      transport =
        Listener.bandit_options(listener([]), block)[:thousand_island_options][
          :transport_options
        ]

      assert transport[:verify] == :verify_none
      refute Keyword.has_key?(transport, :fail_if_no_peer_cert)
      assert [%{cipher: :aes_256_gcm, key_exchange: :ecdhe_rsa}] = transport[:ciphers]
    end

    test "the acceptor default is two per scheduler" do
      assert Listener.default_acceptors() == System.schedulers_online() * 2

      assert Listener.bandit_options(listener([]), nil)[:thousand_island_options][
               :num_acceptors
             ] == Listener.default_acceptors()
    end
  end

  describe "normalize_tls!/2" do
    test "nil, and a block with every path made absolute" do
      assert Listener.normalize_tls!(nil, "gateway.tls") == nil

      normalized = Listener.normalize_tls!(tls([]), "gateway.tls")
      assert normalized.certfile == Path.expand(Path.join(@tls_dir, "server.pem"))
      assert normalized.verify == :verify_none
      assert normalized.ciphers == nil
    end

    test "an unknown key is named as a gateway config key" do
      assert_raise ArgumentError,
                   ~r/unknown Ankusa\.Gateway\.Config key: gateway\.tls\.bogus/,
                   fn -> Listener.normalize_tls!(tls(bogus: 1), "gateway.tls") end
    end

    test "a certificate and key are required, and verify_peer needs a CA" do
      assert_raise ArgumentError, ~r/gateway\.tls\.certfile is required/, fn ->
        Listener.normalize_tls!(tls(certfile: nil), "gateway.tls")
      end

      assert_raise ArgumentError, ~r/gateway\.tls\.cacertfile is required/, fn ->
        Listener.normalize_tls!(tls(verify: :verify_peer), "gateway.tls")
      end
    end

    test "anything but nil, a map or a keyword list is refused" do
      assert_raise ArgumentError, ~r/must be nil or a map or keyword list/, fn ->
        Listener.normalize_tls!("tls", "gateway.tls")
      end
    end
  end

  describe "listen_ip!/2" do
    test "parses a strict address or keeps an :inet tuple" do
      assert Listener.listen_ip!("127.0.0.1", "gateway.ip") == {127, 0, 0, 1}
      assert Listener.listen_ip!("::1", "gateway.ip") == {0, 0, 0, 0, 0, 0, 0, 1}
      assert Listener.listen_ip!({0, 0, 0, 0}, "gateway.ip") == {0, 0, 0, 0}
    end

    test "refuses anything else, naming the key" do
      for bad <- ["localhost", "10.0.0.1.5", :loopback, 42] do
        assert_raise ArgumentError, ~r/gateway\.ip must be an IP address/, fn ->
          Listener.listen_ip!(bad, "gateway.ip")
        end
      end
    end
  end
end
