defmodule AnkusaConsole.FleetCase do
  @moduledoc """
  Tests against the package's test fleet (`docker-compose.yml`): two real
  Ankusa nodes, `:a` and `:b`, and the brokers their lifecycle events go to.
  `mise run check:package ankusa_console` brings it up around the suite; by
  hand, `docker compose up -d --wait` in this directory.

      use AnkusaConsole.FleetCase, async: false

  Before the first test of a module it makes sure the NATS stream and the Kafka
  topic exist (`dev/brokers.exs`), once per run. The helpers are imported:

    * `node_url/2`, the base URL of a node's `:ingest`, `:admin` or `:routes`
      listener as the host reaches it;
    * `token/1`, the four tokens: `:service` (`console-svc`, every read scope),
      `:alice` (every scope), `:bob` (every read scope), `:acme_only`
      (`rate_limits:read` and `tenant:acme`);
    * `admin/5` and `routes/5`, one raw request to a node's operator API or
      route-management API, returning the `Req.Response`;
    * `post_hook/4`, a hook posted to a node's ingest port as
      `/webhooks/<tenant>/<source>`;
    * `fresh/1`, a tenant, source name or route id no other test uses;
    * `eventually/2`, a condition polled until it holds;
    * `stub_node/2`, a node that answers as the test says
      (`AnkusaConsole.Dev.StubNode`); `stub_node(:silent, notify: self())`
      also tells the test of every connection it accepts;
    * `audit_settled/1`, a wait until the console has heard everything the
      nodes' audit trails hold, for a page test that asserts nothing more
      arrives.

  A test that changes fleet-wide state (the IP rules) is tagged `:global`,
  runs with `async: false`, and puts it back.

  The suite runs `dev/seed.exs` (`AnkusaConsole.FleetTest`), so the fleet may
  hold the seed's objects at any point of a run: the tenants `acme`, `globex`,
  `initech` and `umbrella`, `acme`'s sources, the dead letters and the held
  hooks. A test never changes or counts those; it makes its own with `fresh/1`.
  """

  use ExUnit.CaseTemplate

  # Loaded from `dev/` at run time, by `ensure_fleet!/0`.
  @compile {:no_warn_undefined, [AnkusaConsole.Dev.Brokers, AnkusaConsole.Dev.StubNode]}

  @dev Path.expand("../../dev", __DIR__)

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

  @type fleet_node :: :a | :b
  @type listener :: :ingest | :admin | :routes
  @type token :: :service | :alice | :bob | :acme_only | String.t() | nil

  using do
    quote do
      import AnkusaConsole.FleetCase
    end
  end

  setup_all do
    ensure_fleet!()
    :ok
  end

  @doc """
  Load the dev helpers and make sure the brokers have what the nodes publish
  to, once per run however many modules use this case.
  """
  @spec ensure_fleet!() :: :ok
  def ensure_fleet! do
    Code.require_file(Path.join(@dev, "brokers.exs"))
    Code.require_file(Path.join(@dev, "stub_node.exs"))

    :global.trans({__MODULE__, self()}, fn ->
      unless :persistent_term.get({__MODULE__, :brokers}, false) do
        AnkusaConsole.Dev.Brokers.ensure!()
        :persistent_term.put({__MODULE__, :brokers}, true)
      end
    end)

    :ok
  end

  @doc "The base URL of a node's listener, as the host reaches it."
  @spec node_url(fleet_node(), listener()) :: String.t()
  def node_url(node, listener),
    do: "http://127.0.0.1:#{@ports |> Map.fetch!(node) |> Map.fetch!(listener)}"

  @doc "A token by name; a binary is itself and `nil` is no token."
  @spec token(token()) :: String.t() | nil
  def token(nil), do: nil
  def token(token) when is_binary(token), do: token
  def token(name) when is_atom(name), do: Map.fetch!(@tokens, name)

  @doc """
  One request to a node's operator API. `opts` go to `Req` (`:json`,
  `:params`, `:headers`, `:body`). No retry, no redirect, a 10 s deadline.
  """
  @spec admin(fleet_node(), token(), atom(), String.t(), keyword()) :: Req.Response.t()
  def admin(node, token, method, path, opts \\ []),
    do: request(node_url(node, :admin), token, method, path, opts)

  @doc "One request to a node's route-management API, as `admin/5`."
  @spec routes(fleet_node(), token(), atom(), String.t(), keyword()) :: Req.Response.t()
  def routes(node, token, method, path, opts \\ []),
    do: request(node_url(node, :routes), token, method, path, opts)

  @doc "A hook posted to a node's ingest port: `POST /webhooks/<tenant>/<source>`."
  @spec post_hook(fleet_node(), String.t(), String.t(), map() | String.t()) :: Req.Response.t()
  def post_hook(node, tenant, source, body) do
    body_opt = if is_binary(body), do: [body: body], else: [json: body]
    request(node_url(node, :ingest), nil, :post, "/webhooks/#{tenant}/#{source}", body_opt)
  end

  @doc """
  `"<prefix>-"` and 12 random lowercase hex characters: a valid tenant, source
  name and route id that no other test or run uses.
  """
  @spec fresh(String.t()) :: String.t()
  def fresh(prefix),
    do: prefix <> "-" <> Base.encode16(:crypto.strong_rand_bytes(6), case: :lower)

  @doc """
  Call `fun` every 50 ms until it returns a truthy value, and return that
  value. Fails the test after `timeout_ms`.
  """
  @spec eventually((-> term()), pos_integer()) :: term()
  def eventually(fun, timeout_ms \\ 5_000) do
    deadline = System.monotonic_time(:millisecond) + timeout_ms
    poll(fun, deadline, timeout_ms)
  end

  @doc """
  A stub node (`AnkusaConsole.Dev.StubNode.start/2`), stopped with the test.
  Option, for `:silent`: `notify: pid`, sent
  `{:stub_accepted, port, count, peer}` for every connection it accepts.
  """
  @spec stub_node((Plug.Conn.t() -> term()) | :silent, keyword()) :: map()
  def stub_node(fun_or_silent, opts \\ []),
    do: AnkusaConsole.Dev.StubNode.start(fun_or_silent, opts)

  @doc """
  Wait until the console has heard everything the nodes' audit trails hold:
  each node's audit probe keeps the trail's newest row and no run of it is
  going, so every `"changed"`, `"activity"` and alert message for a change
  made before the call has been sent. A page test calls it before asserting
  that nothing more arrives. Fails the test after `timeout_ms`, a safety net.
  """
  @spec audit_settled(pos_integer()) :: true
  def audit_settled(timeout_ms \\ 30_000) do
    AnkusaConsole.Fleet.poke(["a", "b"], :audit)
    eventually(fn -> Enum.all?([a: "a", b: "b"], &read_to_end?/1) end, timeout_ms)
  end

  # The node is read before its poller: a probe state that already keeps that
  # row, with no run going, means the run that read it has ended, and a run
  # sends what it announces before it ends.
  defp read_to_end?({node, id}) do
    newest =
      case admin(node, :service, :get, "/v1/audit", params: [limit: 1]).body do
        %{"entries" => [%{"seq" => seq} | _rest]} -> {:seq, seq}
        %{"entries" => []} -> :empty
        _other -> :unknown
      end

    with [{poller, _value}] <- Registry.lookup(AnkusaConsole.Fleet.Pollers, id),
         %{probes: %{audit: %{task: nil, state: %{read?: true, newest: kept}}}} <-
           :sys.get_state(poller, 30_000) do
      case {newest, kept} do
        {{:seq, seq}, {seq, _at}} -> true
        {:empty, nil} -> true
        _other -> false
      end
    else
      _other -> false
    end
  end

  defp poll(fun, deadline, timeout_ms) do
    case fun.() do
      falsy when falsy in [nil, false] ->
        if System.monotonic_time(:millisecond) >= deadline do
          raise ExUnit.AssertionError,
            message: "the condition did not hold within #{timeout_ms} ms"
        end

        Process.sleep(50)
        poll(fun, deadline, timeout_ms)

      value ->
        value
    end
  end

  defp request(base_url, token, method, path, opts) do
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
