defmodule AnkusaConsole.Fleet.Discovery do
  @moduledoc """
  The fleet's membership: the entries of `ANKUSA_CONSOLE_NODES` turned into
  nodes (`AnkusaConsole.Fleet.Node`), looked up again every 30 s.

  `expand/3` is the rule, and does nothing but call the resolver it is given:

    * an `https` entry is one node, reached by its name and never looked up:
      TLS needs the certificate's name in the URL, so a fleet behind https
      lists its nodes;
    * an `http` entry whose name resolves to several addresses is one node per
      address, `<label>@<address>`, as `docker-entrypoint replay --nodes`
      reads a name (a headless service, a round-robin DNS name). Losing an
      address loses that node; the one left keeps its id, so a name once
      several stays pinned to its addresses;
    * an `http` entry with one address is one node by its name, whose id is
      its label;
    * a lookup that fails, answers no address, or takes longer than 5 s
      changes nothing: the entry keeps the nodes it had, or, before it ever
      had any, is one node by its name.

  The list is kept by label. At most 50 nodes: past the 50th, in the order of
  `ANKUSA_CONSOLE_NODES`, a node is dropped with a logged warning, and only the
  first 50 entries are looked up, at most 50 lookups at once.

  The process writes the list to the ETS table `:ankusa_console_nodes`, which
  `AnkusaConsole.Fleet.Supervisor` owns (so a crash here loses nothing, and a
  restarted process starts from the last answer), and broadcasts
  `{:fleet, :nodes}` on `"fleet"` when the list changed. `nodes/1` and
  `node/2` read the table without calling any process.

  With `:pollers` (the application's), each lookup also makes sure every node
  has its poller (`AnkusaConsole.Fleet.Poller`): a node that left, or whose
  address changed, has its poller stopped and its snapshot deleted before
  `{:fleet, :nodes}` is sent, and a node without one gets one, so a poller
  missing for any reason is back within 30 s.

  A node whose entry gives no routes port takes the one its own config says
  its route-management listener binds (`routes.admin.port`), which its poller
  reports with `learn_routes_port/3`. It is written to the table at once and
  kept across lookups and restarts of this process, and announces nothing:
  the node's poller announces the snapshot whose facts changed. That port is
  right whenever the console is on the node's network.
  """

  use GenServer

  import Kernel, except: [node: 1]

  require Logger

  alias AnkusaConsole.Fleet.{Node, Poller}

  @table :ankusa_console_nodes
  @topic "fleet"
  @interval_ms 30_000
  @lookup_timeout_ms 5_000
  @max_nodes 50

  @typedoc "A resolver: a host name to its addresses, as `:inet.getaddrs/2` answers."
  @type resolver :: (String.t() -> {:ok, [:inet.ip_address()]} | {:error, term()})

  @doc """
  Create the node table: public, read by every process, holding the list under
  `:nodes` and each node under its id. Returns its name.
  """
  @spec create_table(atom()) :: atom()
  def create_table(name \\ @table) do
    :ets.new(name, [:named_table, :public, :set, read_concurrency: true])
    :ets.insert(name, {:nodes, []})
    name
  end

  @doc "The fleet's nodes, by label, from the table."
  @spec nodes(atom()) :: [Node.t()]
  def nodes(table \\ @table), do: :ets.lookup_element(table, :nodes, 2)

  @doc "The node with this id, or `nil`."
  @spec node(String.t(), atom()) :: Node.t() | nil
  def node(id, table \\ @table) when is_binary(id) do
    case :ets.lookup(table, id) do
      [{^id, node}] -> node
      [] -> nil
    end
  end

  @doc """
  Tell the process the port a node's route-management listener binds, as its
  config says. It applies only to a node of the fleet whose entry gives no
  routes port.
  """
  @spec learn_routes_port(GenServer.server(), String.t(), :inet.port_number()) :: :ok
  def learn_routes_port(server \\ __MODULE__, node_id, port)
      when is_binary(node_id) and is_integer(port),
      do: GenServer.cast(server, {:routes_port, node_id, port})

  @doc """
  The default resolver: a name's IPv4 addresses, or its IPv6 ones when it has
  none, so a dual-stack host is one node and not two.
  """
  @spec resolve(String.t()) :: {:ok, [:inet.ip_address()]} | {:error, term()}
  def resolve(host) do
    name = String.to_charlist(host)

    case :inet.getaddrs(name, :inet) do
      {:ok, [_ | _]} = addresses -> addresses
      _no_ipv4 -> :inet.getaddrs(name, :inet6)
    end
  end

  @doc """
  The nodes `entries` give under `resolver`, by label, and the ids dropped past
  the #{@max_nodes}th node (in the entries' order).

  Options: `:previous`, the nodes of the last expansion (`[]`), which a failed
  lookup keeps and which keep a name pinned; `:timeout_ms`, how long a lookup
  may take (#{@lookup_timeout_ms}).
  """
  @spec expand([AnkusaConsole.Config.node_entry()], resolver(), keyword()) ::
          {[Node.t()], [String.t()]}
  def expand(entries, resolver, opts \\ []) do
    previous = Enum.group_by(Keyword.get(opts, :previous, []), & &1.label)
    timeout = Keyword.get(opts, :timeout_ms, @lookup_timeout_ms)

    # Every entry is at least one node, so one past the limit is never kept.
    {looked_up, unread} = Enum.split(entries, @max_nodes)
    answers = lookup(looked_up, resolver, timeout)

    {kept, past} =
      looked_up
      |> Enum.flat_map(&nodes_of(&1, Map.get(answers, &1.host), Map.get(previous, &1.label, [])))
      |> Enum.split(@max_nodes)

    {Enum.sort_by(kept, & &1.label), Enum.map(past, & &1.id) ++ Enum.map(unread, & &1.label)}
  end

  defp lookup(entries, resolver, timeout) do
    hosts = for %{scheme: "http", host: host} <- entries, uniq: true, do: host

    hosts
    |> Task.async_stream(resolver,
      max_concurrency: @max_nodes,
      timeout: timeout,
      on_timeout: :kill_task,
      ordered: true
    )
    |> Enum.zip_with(hosts, fn
      {:ok, answer}, host -> {host, answer}
      {:exit, reason}, host -> {host, {:error, reason}}
    end)
    |> Map.new()
  end

  defp nodes_of(%{scheme: "https"} = entry, _answer, _previous), do: [Node.named(entry)]

  defp nodes_of(entry, {:ok, [_, _ | _] = addresses}, _previous) do
    addresses |> Enum.uniq() |> Enum.sort() |> Enum.map(&Node.pinned(entry, &1))
  end

  defp nodes_of(entry, {:ok, [address]}, previous) do
    if Enum.any?(previous, &Node.pinned?/1),
      do: [Node.pinned(entry, address)],
      else: [Node.named(entry)]
  end

  defp nodes_of(entry, _failed, []), do: [Node.named(entry)]
  defp nodes_of(_entry, _failed, previous), do: previous

  # The process

  @doc """
  Start it. Options: `:entries` (required), `:resolver` (`resolve/1`),
  `:interval_ms` (#{@interval_ms}), `:table` (`#{inspect(@table)}`, created
  beforehand with `create_table/1`), `:topic` (`#{inspect(@topic)}`), `:name`
  (`#{inspect(__MODULE__)}`; `nil` for none), `:pollers` (`false`, none; or
  the options `AnkusaConsole.Fleet.Poller.start/2` and `stop/2` take).

  The first lookup is made before it returns, so the table holds the fleet once
  the application has started.
  """
  @spec start_link(keyword()) :: GenServer.on_start()
  def start_link(opts) do
    {name, opts} = Keyword.pop(opts, :name, __MODULE__)
    GenServer.start_link(__MODULE__, opts, if(name, do: [name: name], else: []))
  end

  @impl true
  def init(opts) do
    table = Keyword.get(opts, :table, @table)
    entries = Keyword.fetch!(opts, :entries)
    nodes = nodes(table)

    state = %{
      entries: entries,
      resolver: Keyword.get(opts, :resolver, &resolve/1),
      interval_ms: Keyword.get(opts, :interval_ms, @interval_ms),
      table: table,
      topic: Keyword.get(opts, :topic, @topic),
      pollers: Keyword.get(opts, :pollers, false),
      nodes: nodes,
      # A restarted process keeps the ports it had learned.
      learned:
        for(
          %Node{routes_port: port} = node when port != nil <- nodes,
          learns?(entries, node),
          into: %{},
          do: {node.id, port}
        ),
      dropped: []
    }

    {:ok, refresh(state)}
  end

  @impl true
  def handle_info(:refresh, state), do: {:noreply, refresh(state)}

  @impl true
  def handle_cast({:routes_port, id, port}, state) do
    case Enum.find(state.nodes, &(&1.id == id)) do
      %Node{routes_port: current} = node when current != port ->
        if learns?(state.entries, node),
          do: {:noreply, learn(state, %{node | routes_port: port})},
          else: {:noreply, state}

      _same_or_unknown ->
        {:noreply, state}
    end
  end

  # Whether a node takes its routes port from its config: its entry gives none.
  defp learns?(entries, %Node{label: label}),
    do: match?(%{routes_port: nil}, Enum.find(entries, &(&1.label == label)))

  defp learn(state, node) do
    nodes = Enum.map(state.nodes, &if(&1.id == node.id, do: node, else: &1))
    :ets.insert(state.table, [{:nodes, nodes}, {node.id, node}])
    %{state | nodes: nodes, learned: Map.put(state.learned, node.id, node.routes_port)}
  end

  defp refresh(state) do
    Process.send_after(self(), :refresh, state.interval_ms)
    {nodes, dropped} = expand(state.entries, state.resolver, previous: state.nodes)
    nodes = Enum.map(nodes, &learned(&1, state.learned))
    learned = Map.take(state.learned, Enum.map(nodes, & &1.id))
    state = %{state | learned: learned}
    changed? = nodes != state.nodes
    if changed?, do: write(state, nodes)
    ensure_pollers(state, nodes)

    if changed?,
      do: Phoenix.PubSub.broadcast(AnkusaConsole.PubSub, state.topic, {:fleet, :nodes})

    if dropped != [] and dropped != state.dropped, do: warn_dropped(dropped)
    %{state | nodes: nodes, dropped: dropped}
  end

  defp learned(%Node{routes_port: nil, id: id} = node, learned),
    do: %{node | routes_port: Map.get(learned, id)}

  defp learned(node, _learned), do: node

  defp write(state, nodes) do
    # One insert of a list is atomic: a reader sees the old list or the new.
    :ets.insert(state.table, [{:nodes, nodes} | Enum.map(nodes, &{&1.id, &1})])
    ids = MapSet.new(nodes, & &1.id)
    for %{id: id} <- state.nodes, not MapSet.member?(ids, id), do: :ets.delete(state.table, id)
  end

  defp ensure_pollers(%{pollers: false}, _nodes), do: :ok

  defp ensure_pollers(%{pollers: opts} = state, nodes) do
    for node <- state.nodes, node not in nodes, do: Poller.stop(node.id, opts)
    for node <- nodes, do: Poller.start(node, opts)
    :ok
  end

  defp warn_dropped(dropped) do
    shown = dropped |> Enum.take(10) |> Enum.join(", ")
    more = if length(dropped) > 10, do: " and #{length(dropped) - 10} more", else: ""

    Logger.warning(
      "ANKUSA_CONSOLE_NODES gives more than #{@max_nodes} nodes; the console follows " <>
        "the first #{@max_nodes} and drops #{length(dropped)}: #{shown}#{more}"
    )
  end
end
