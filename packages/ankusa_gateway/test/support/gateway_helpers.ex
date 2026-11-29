defmodule Ankusa.Gateway.TestHelpers do
  @moduledoc "Shared helpers for the gateway's tests."

  @doc "A unique instance atom for isolation."
  def unique_instance, do: :"t#{System.unique_integer([:positive])}"

  @doc """
  A temp data dir no other test run can have used. `System.unique_integer/1`
  restarts at 1 in every VM, so a run that was killed leaves directories behind
  that a later run would otherwise open and inherit.
  """
  def unique_data_dir(inst) do
    Path.join(
      System.tmp_dir!(),
      "ankusa_gateway_#{inst}_#{System.unique_integer([:positive])}_" <>
        "#{System.os_time(:microsecond)}"
    )
  end

  @doc """
  A validated `%Ankusa.Gateway.Config{}` (`Ankusa.Gateway.Config.new/2` of
  `opts` and `options`) that owns its claim engine: unless `opts` carries
  `:claim_check`, the engine's one store is a LocalFS rooted at
  `opts[:data_dir]` (removed from `opts`), or at a fresh temp dir removed when
  the test exits. `:instance` defaults to a unique one.
  """
  def gateway_config(opts \\ [], options \\ []) do
    opts = Keyword.put_new_lazy(opts, :instance, &unique_instance/0)
    {data_dir, opts} = Keyword.pop(opts, :data_dir)

    opts =
      if Keyword.has_key?(opts, :claim_check) do
        opts
      else
        dir = data_dir || fresh_dir(opts[:instance])
        store = {Ankusa.Gateway.BlobStore.LocalFS, root: dir}
        Keyword.put(opts, :claim_check, blob_stores: [store])
      end

    Ankusa.Gateway.Config.new(opts, options)
  end

  defp fresh_dir(instance) do
    dir = unique_data_dir(instance)
    ExUnit.Callbacks.on_exit(fn -> File.rm_rf(dir) end)
    dir
  end

  @doc "A free TCP port from a closed listener, for a test that needs one before Bandit binds."
  def free_port do
    {:ok, socket} = :gen_tcp.listen(0, [:binary, active: false])
    {:ok, port} = :inet.port(socket)
    :ok = :gen_tcp.close(socket)
    port
  end

  @doc """
  A private CA and a server certificate it signed for the DNS name `san`, as PEM
  files in a temp dir (removed on exit): `%{cert: path, key: path, ca: path}`.
  `ca` is the bundle a client verifies the server against (`cacertfile`).
  """
  def tls_fixture(san \\ "localhost") do
    %{client_config: client, server_config: server} =
      :public_key.pkix_test_data(%{
        # sha256 + P-256: what a TLS 1.3 handshake accepts (the test data's
        # default digest, sha1, gets `no_suitable_signature_algorithm`).
        server_chain: %{
          root: [digest: :sha256, key: {:namedCurve, :secp256r1}],
          peer: [
            digest: :sha256,
            key: {:namedCurve, :secp256r1},
            extensions: [
              {:Extension, {2, 5, 29, 17}, false, [{:dNSName, String.to_charlist(san)}]}
            ]
          ]
        },
        client_chain: %{root: [], peer: []}
      })

    dir = Path.join(System.tmp_dir!(), "ankusa-gateway-tls-#{System.unique_integer([:positive])}")
    File.mkdir_p!(dir)
    ExUnit.Callbacks.on_exit(fn -> File.rm_rf!(dir) end)

    {key_type, key_der} = server[:key]
    cert = Path.join(dir, "cert.pem")
    key = Path.join(dir, "key.pem")
    ca = Path.join(dir, "ca.pem")
    File.write!(cert, :public_key.pem_encode([{:Certificate, server[:cert], :not_encrypted}]))
    File.write!(key, :public_key.pem_encode([{key_type, key_der, :not_encrypted}]))

    File.write!(
      ca,
      :public_key.pem_encode(for der <- client[:cacerts], do: {:Certificate, der, :not_encrypted})
    )

    %{cert: cert, key: key, ca: ca}
  end
end
