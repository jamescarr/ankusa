Code.require_file("../brokers.exs", __DIR__)
Code.require_file("../stub_node.exs", __DIR__)

defmodule Drill do
  @moduledoc """
  What every case of the console drill (`dev/drill.exs`) shares: raw requests
  to the two nodes of the test fleet (`docker-compose.yml`), the helpers a case
  waits and makes up names with, a stub node, and `docker compose` in this
  package's directory.

  The nodes are `:a` and `:b`, the tokens `:service` (`console-svc`, every read
  scope), `:alice` (every scope), `:bob` (every read scope) and `:acme_only`
  (`rate_limits:read` and `tenant:acme`), or a binary token, or `nil` for none:
  the ports and tokens `AnkusaConsole.FleetCase` gives the suite.

  A helper a single case needs lives in that case's file, so parallel bullets
  never edit this one for their own case.
  """

  @package Path.expand("../..", __DIR__)

  @ports %{
    a: %{ingest: 4100, admin: 4102, routes: 4103},
    b: %{ingest: 4110, admin: 4112, routes: 4113}
  }

  @tokens %{
    service: "console-service-token",
    alice: "alice-operator-token",
    bob: "bob-readonly-token",
    acme_only: "acme-tenant-token"
  }

  @doc "The fleet's nodes."
  def nodes, do: [:a, :b]

  @doc "The base URL of a node's `:ingest`, `:admin` or `:routes` listener, as the host reaches it."
  def node_url(node, listener),
    do: "http://127.0.0.1:#{@ports |> Map.fetch!(node) |> Map.fetch!(listener)}"

  @doc "A token by name; a binary is itself and `nil` is no token."
  def token(nil), do: nil
  def token(token) when is_binary(token), do: token
  def token(name) when is_atom(name), do: Map.fetch!(@tokens, name)

  @doc """
  One request to a node's operator API, returning the `Req.Response`. `opts`
  go to `Req` (`:json`, `:params`, `:headers`, `:body`). No retry, no
  redirect, a 10 s deadline.
  """
  def admin(node, token, method, path, opts \\ []),
    do: request(node_url(node, :admin), token, method, path, opts)

  @doc "One request to a node's route-management API, as `admin/5`."
  def routes(node, token, method, path, opts \\ []),
    do: request(node_url(node, :routes), token, method, path, opts)

  @doc "A hook posted to a node's ingest port: `POST /webhooks/<tenant>/<source>`."
  def post_hook(node, tenant, source, body) do
    body_opt = if is_binary(body), do: [body: body], else: [json: body]
    request(node_url(node, :ingest), nil, :post, "/webhooks/#{tenant}/#{source}", body_opt)
  end

  @doc """
  `"<prefix>-"` and 12 random lowercase hex characters: a tenant, source name
  or route id no other case or run uses.
  """
  def fresh(prefix),
    do: prefix <> "-" <> Base.encode16(:crypto.strong_rand_bytes(6), case: :lower)

  @doc """
  Call `fun` every 50 ms until it returns a truthy value, and return that
  value. Raises after `timeout_ms`.
  """
  def eventually(fun, timeout_ms \\ 5_000) do
    poll(fun, System.monotonic_time(:millisecond) + timeout_ms, timeout_ms)
  end

  @doc """
  A stub node (`AnkusaConsole.Dev.StubNode.start/1`): a listener on a free
  loopback port that answers as `fun` says, or with `:silent` never answers.
  It stops with the case's process.
  """
  def stub_node(fun_or_silent), do: AnkusaConsole.Dev.StubNode.start(fun_or_silent)

  @doc """
  `docker compose <args>` in this package's directory. Returns its output;
  raises with the exit status and the output when it fails.
  """
  def compose(args) when is_list(args) do
    case System.cmd("docker", ["compose" | args], cd: @package, stderr_to_stdout: true) do
      {output, 0} ->
        output

      {output, status} ->
        raise "docker compose #{Enum.join(args, " ")} exited #{status}: #{String.trim(output)}"
    end
  end

  defp poll(fun, deadline, timeout_ms) do
    case fun.() do
      falsy when falsy in [nil, false] ->
        if System.monotonic_time(:millisecond) >= deadline,
          do: raise("the condition did not hold within #{timeout_ms} ms")

        Process.sleep(50)
        poll(fun, deadline, timeout_ms)

      value ->
        value
    end
  end

  defp request(base_url, token, method, path, opts) do
    {:ok, _} = Application.ensure_all_started(:req)

    headers =
      case token(token) do
        nil -> []
        token -> [{"authorization", "Bearer " <> token}]
      end

    [
      method: method,
      base_url: base_url,
      url: path,
      headers: headers,
      retry: false,
      redirect: false,
      receive_timeout: 10_000
    ]
    |> Keyword.merge(opts, fn
      :headers, ours, theirs -> ours ++ theirs
      _key, _ours, theirs -> theirs
    end)
    |> Req.request!()
  end
end
