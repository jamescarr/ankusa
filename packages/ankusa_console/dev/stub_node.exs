defmodule AnkusaConsole.Dev.StubNode do
  @moduledoc """
  A node that answers as a test or a drill case says, for the facts a real
  fleet cannot produce on demand: a `409 policy_conflict`, a `503` from a proxy,
  a trail whose `seq` went down, a node that accepts a request and never answers.

      Code.require_file("dev/stub_node.exs")

      %{url: url} = AnkusaConsole.Dev.StubNode.start(fn conn ->
        {409, %{error: "policy_conflict", tenants: ["acme"]}}
      end)

      %{host: host, port: port} = AnkusaConsole.Dev.StubNode.start(:silent)

  It listens on a free loopback port and stops with the process that started
  it: the listener belongs to a guardian that monitors its caller, so a test
  that ends, or a case that raises, leaves no port open.

  With a function, every request is answered by calling it with the
  `Plug.Conn`, its query parameters fetched and its body read into
  `conn.assigns.body`. It returns one of:

    * `{status, body}` or `{status, headers, body}`: a map or a list body is
      sent as JSON (with `content-type: application/json` unless `headers`
      names one), a binary as it is, `nil` as an empty body;
    * a `Plug.Conn`, sent as it is when the function already sent it, else with
      its status (200 when unset) and its `resp_body`.

  With `:silent`, every connection is accepted and kept open, and nothing is
  ever read from it or written to it: a request to it waits until its caller's
  own deadline. Its listen queue holds a whole pool's burst of connects, so
  none of them waits for a SYN to be sent again.

  `start(:silent, notify: pid)` also sends `pid` one message per connection
  it accepts, in the order it accepts them:

      {:stub_accepted, port, count, peer}

  where `port` is the stub's port, `count` the number of connections it has
  accepted so far (1 for the first), and `peer` the `{address, port}` the
  connection comes from (`nil` when the socket cannot tell). A test waits on
  these instead of on time.
  """

  @type answer ::
          Plug.Conn.t()
          | {Plug.Conn.status(), iodata() | map() | list() | nil}
          | {Plug.Conn.status(), [{String.t(), String.t()}], iodata() | map() | list() | nil}

  @doc """
  Start a stub node. Returns its host, port and base URL. Option, for
  `:silent` only: `:notify`, a pid told of every accepted connection.
  """
  @spec start((Plug.Conn.t() -> answer()) | :silent, keyword()) :: %{
          host: String.t(),
          port: :inet.port_number(),
          url: String.t(),
          pid: pid()
        }
  def start(fun_or_silent, opts \\ [])
      when (is_function(fun_or_silent, 1) and opts == []) or fun_or_silent == :silent do
    {:ok, _} = Application.ensure_all_started(:bandit)
    caller = self()
    ref = make_ref()
    {pid, monitor} = spawn_monitor(fn -> guard(caller, ref, fun_or_silent, opts) end)

    receive do
      {^ref, port} ->
        Process.demonitor(monitor, [:flush])
        %{host: "127.0.0.1", port: port, url: "http://127.0.0.1:#{port}", pid: pid}

      {:DOWN, ^monitor, :process, ^pid, reason} ->
        raise "the stub node did not start: #{inspect(reason)}"
    after
      5_000 ->
        Process.exit(pid, :kill)
        raise "the stub node did not start within 5 s"
    end
  end

  # The guardian: owns the listener, and stops it when the caller goes.
  defp guard(caller, ref, what, opts) do
    caller_monitor = Process.monitor(caller)
    {port, stop} = listen(what, opts)
    send(caller, {ref, port})

    receive do
      {:DOWN, ^caller_monitor, :process, ^caller, _reason} -> stop.()
    end
  end

  defp listen(:silent, opts) do
    # gen_tcp's default backlog is 5. A pool that connects 50 times at once
    # overflows it: Linux drops the SYNs that do not fit and the client sends
    # them again after 1 s and 3 s, past a 2 s connect timeout, so some of the
    # 50 never connect at all.
    {:ok, socket} =
      :gen_tcp.listen(0, [
        :binary,
        ip: {127, 0, 0, 1},
        active: false,
        reuseaddr: true,
        backlog: 1024
      ])

    {:ok, port} = :inet.port(socket)
    notify = Keyword.get(opts, :notify)
    acceptor = spawn_link(fn -> accept(socket, [], port, 0, notify) end)

    stop = fn ->
      Process.unlink(acceptor)
      Process.exit(acceptor, :kill)
      :gen_tcp.close(socket)
    end

    {port, stop}
  end

  defp listen(fun, _opts) do
    {:ok, server} =
      Bandit.start_link(
        plug: {__MODULE__.Handler, fun},
        ip: {127, 0, 0, 1},
        port: 0,
        startup_log: false
      )

    {:ok, {_address, port}} = ThousandIsland.listener_info(server)
    {port, fn -> Supervisor.stop(server, :normal) end}
  end

  # Keeps every accepted socket, so none of them is closed until the guardian
  # stops this process, and tells `notify` of each one.
  defp accept(listener, kept, port, count, notify) do
    case :gen_tcp.accept(listener) do
      {:ok, socket} ->
        count = count + 1
        if is_pid(notify), do: send(notify, {:stub_accepted, port, count, peer(socket)})
        accept(listener, [socket | kept], port, count, notify)

      {:error, :closed} ->
        :ok
    end
  end

  defp peer(socket) do
    case :inet.peername(socket) do
      {:ok, peer} -> peer
      {:error, _reason} -> nil
    end
  end

  defmodule Handler do
    @moduledoc false
    @behaviour Plug

    alias Plug.Conn

    # The most of a request body a stub reads into `conn.assigns.body`.
    @max_body 8_000_000

    @impl true
    def init(fun), do: fun

    @impl true
    def call(conn, fun) do
      conn = Conn.fetch_query_params(conn)
      {conn, body} = read_body(conn, [])

      conn
      |> Conn.assign(:body, body)
      |> fun.()
      |> respond(conn)
    end

    defp read_body(conn, acc) do
      case Conn.read_body(conn, length: @max_body) do
        {:ok, chunk, conn} -> {conn, IO.iodata_to_binary(Enum.reverse([chunk | acc]))}
        {:more, chunk, conn} -> read_body(conn, [chunk | acc])
        {:error, _reason} -> {conn, IO.iodata_to_binary(Enum.reverse(acc))}
      end
    end

    defp respond(%Conn{state: :unset} = conn, _original),
      do: Conn.send_resp(conn, conn.status || 200, conn.resp_body || "")

    defp respond(%Conn{state: :set} = conn, _original), do: Conn.send_resp(conn)

    defp respond(%Conn{} = conn, _original), do: conn

    defp respond({status, body}, conn), do: respond({status, [], body}, conn)

    defp respond({status, headers, body}, conn) do
      {headers, body} = encode(headers, body)

      headers
      |> Enum.reduce(conn, fn {name, value}, conn -> Conn.put_resp_header(conn, name, value) end)
      |> Conn.send_resp(status, body)
    end

    defp encode(headers, body) when is_map(body) or is_list(body) do
      headers =
        if List.keymember?(headers, "content-type", 0),
          do: headers,
          else: [{"content-type", "application/json"} | headers]

      {headers, JSON.encode!(body)}
    end

    defp encode(headers, nil), do: {headers, ""}
    defp encode(headers, body), do: {headers, body}
  end
end
