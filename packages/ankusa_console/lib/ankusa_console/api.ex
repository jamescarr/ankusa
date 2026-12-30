defmodule AnkusaConsole.Api do
  @moduledoc """
  One request to one node, and the one shape of its answer.

  `request/6` sends a request to a node's operator API (`:admin`, the node's
  `port`) or its route-management API (`:routes`, its `routes_port`) under a
  credential, and returns `{:ok, %{status: 200..299, body: body}}` or
  `{:error, %AnkusaConsole.Api.Error{}}`. The body of a success is the
  decoded JSON object, `nil` for a `204`, or the binary as it came with
  `raw: true` (`/metrics`).

  Nothing is retried and no redirect is followed: one call is one request, so
  a write is never sent twice behind the caller's back, and a `3xx` is an
  error to show, not an address to go to. Deadlines: no connection free in
  the pool within 2 s, no connection made within 2 s, or no answer within
  5 s for a `GET` and 10 s otherwise (`:timeout_ms` changes the last) is
  `:unreachable`.

  ## The pools

  Requests go through two Finch pools, started by the application before
  anything that makes requests (`pools/1`): `AnkusaConsole.Finch` for `http`
  nodes and `AnkusaConsole.Finch.TLS` for `https` nodes. A Finch pool owns its
  connect options (Req refuses them beside `:finch`), so the 2 s connect
  timeout and the CA bundle of `ANKUSA_CONSOLE_CACERTFILE` are set where the
  pools start. There are two because Mint hands every transport option of a
  plain connection to `:gen_tcp.connect/4`, which refuses `cacertfile`: one
  pool carrying the CA bundle could not reach an `http` node at all.
  """

  alias AnkusaConsole.Api.Error
  alias AnkusaConsole.{Config, Credential}

  @http_pool AnkusaConsole.Finch
  @tls_pool AnkusaConsole.Finch.TLS

  @connect_timeout_ms 2_000
  @pool_timeout_ms 2_000
  @read_timeout_ms 5_000
  @write_timeout_ms 10_000

  @identity ~r/\A[A-Za-z0-9_-]{1,64}\z/

  @typedoc """
  A node as a request needs it: a `ANKUSA_CONSOLE_NODES` entry, or a fleet
  node. `id` (else `label`) names it in errors.
  """
  @type node_ref :: %{
          required(:scheme) => String.t(),
          required(:host) => String.t(),
          required(:port) => :inet.port_number(),
          optional(:routes_port) => :inet.port_number() | nil,
          optional(:id) => String.t(),
          optional(:label) => String.t(),
          optional(atom()) => term()
        }

  @type listener :: :admin | :routes
  @type method :: :get | :post | :put | :patch | :delete
  @type result :: {:ok, %{status: 200..299, body: term()}} | {:error, Error.t()}

  @doc """
  The two Finch pools requests go through, as children for the application's
  supervisor: plain and TLS, each with a #{@connect_timeout_ms} ms connect
  timeout, the TLS one with the configured CA bundle.
  """
  @spec pools(Config.t()) :: [{module(), keyword()}]
  def pools(%Config{cacertfile: cacertfile}) do
    tls_opts = if cacertfile, do: [cacertfile: cacertfile], else: []

    [
      pool(@http_pool, []),
      pool(@tls_pool, tls_opts)
    ]
  end

  defp pool(name, transport_opts) do
    transport_opts = [timeout: @connect_timeout_ms] ++ transport_opts
    {Finch, name: name, pools: %{default: [conn_opts: [transport_opts: transport_opts]]}}
  end

  @doc """
  Send one request.

  Options:

    * `:query` — a map or keyword list; a pair whose value is `nil` or `""`
      is not sent (a node refuses an empty `cursor=`);
    * `:json` — the body, encoded as JSON;
    * `:request_id` — sent as `x-request-id`;
    * `:timeout_ms` — how long to wait for the answer (5 000 for a `GET`,
      10 000 otherwise);
    * `:raw` — a success's body as the binary it is, not decoded.
  """
  @spec request(node_ref(), listener(), Credential.t(), method(), String.t(), keyword()) ::
          result()
  def request(node, listener, %Credential{} = credential, method, path, opts \\ []) do
    id = node_id(node)

    case port(node, listener) do
      nil -> {:error, Error.unreachable(id, :no_routes_port)}
      port -> send_request(node, id, port, credential, method, path, opts)
    end
  end

  @doc "The name a node goes by in errors and on pages."
  @spec node_id(node_ref()) :: String.t()
  def node_id(node) do
    Map.get(node, :id) || Map.get(node, :label) || "#{node.host}:#{node.port}"
  end

  @doc "Whether `value` is a tenant or source name a node accepts: `[A-Za-z0-9_-]{1,64}`."
  @spec identity?(term()) :: boolean()
  def identity?(value), do: is_binary(value) and Regex.match?(@identity, value)

  @doc false
  # A path template's `{name}` placeholders filled from `params`.
  @spec path(String.t(), %{String.t() => String.t()}) :: String.t()
  def path(template, params),
    do: Regex.replace(~r/\{(\w+)\}/, template, fn _whole, key -> Map.fetch!(params, key) end)

  @doc false
  # A tenant or source name refused before any request, in the node's own words.
  @spec invalid_identity(String.t(), String.t(), term()) :: Error.t()
  def invalid_identity(code, what, value),
    do: Error.invalid(code, "#{what} #{inspect(value)} must match [A-Za-z0-9_-]{1,64}")

  defp port(node, :admin), do: node.port
  defp port(node, :routes), do: Map.get(node, :routes_port)

  defp send_request(node, id, port, credential, method, path, opts) do
    timeout = Keyword.get(opts, :timeout_ms, default_timeout(method))

    url = %URI{
      scheme: node.scheme,
      host: node.host,
      port: port,
      path: path,
      query: query(Keyword.get(opts, :query))
    }

    req =
      [
        method: method,
        url: URI.to_string(url),
        headers: headers(credential, opts),
        retry: false,
        redirect: false,
        decode_body: false,
        receive_timeout: timeout,
        request_timeout: timeout,
        finch: [name: pool_for(node.scheme), pool_timeout: @pool_timeout_ms]
      ] ++ body(opts)

    req
    |> Req.request()
    |> answer(id, Keyword.get(opts, :raw, false))
  rescue
    # Finch raises when no connection of the pool was free within
    # `pool_timeout`: the request never left.
    error in RuntimeError ->
      if String.starts_with?(error.message, "Finch was unable to provide a connection"),
        do: {:error, Error.unreachable(id, :pool_timeout)},
        else: reraise(error, __STACKTRACE__)
  end

  defp default_timeout(:get), do: @read_timeout_ms
  defp default_timeout(_method), do: @write_timeout_ms

  defp pool_for("https"), do: @tls_pool
  defp pool_for(_scheme), do: @http_pool

  defp headers(%Credential{token: token}, opts) do
    auth = if token, do: [{"authorization", "Bearer " <> token}], else: []

    request_id =
      case Keyword.get(opts, :request_id) do
        nil -> []
        id -> [{"x-request-id", id}]
      end

    content_type =
      if Keyword.has_key?(opts, :json), do: [{"content-type", "application/json"}], else: []

    auth ++ request_id ++ content_type
  end

  defp body(opts) do
    case Keyword.fetch(opts, :json) do
      {:ok, json} -> [body: JSON.encode!(json)]
      :error -> []
    end
  end

  defp query(nil), do: nil

  defp query(params) do
    case Enum.reject(params, fn {_key, value} -> value in [nil, ""] end) do
      [] -> nil
      pairs -> URI.encode_query(pairs)
    end
  end

  defp answer({:ok, %Req.Response{status: 204}}, _id, _raw?), do: {:ok, %{status: 204, body: nil}}

  defp answer({:ok, %Req.Response{status: status, body: body}}, _id, true)
       when status in 200..299,
       do: {:ok, %{status: status, body: body}}

  defp answer({:ok, %Req.Response{status: status, body: body}}, id, false)
       when status in 200..299 do
    case JSON.decode(body) do
      {:ok, %{} = decoded} -> {:ok, %{status: status, body: decoded}}
      _other -> {:error, Error.unexpected(id, status, body)}
    end
  end

  defp answer({:ok, %Req.Response{status: status, headers: headers, body: body}}, id, _raw?),
    do: {:error, Error.from_response(id, status, headers, body)}

  defp answer({:error, exception}, id, _raw?),
    do: {:error, Error.unreachable(id, Map.get(exception, :reason, exception))}
end
