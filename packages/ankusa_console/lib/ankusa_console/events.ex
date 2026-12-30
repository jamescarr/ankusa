defmodule AnkusaConsole.Events do
  @moduledoc """
  The event intake: a lifecycle event a node published to NATS, Kafka or Redis
  becomes a row of the event ring, a hint on `"changed"`, an alert, and a poke
  of the publishing node's audit probe, so a page shows the change at once
  rather than at the probe's next run.

  Each configured source (`AnkusaConsole.Events.Source`) hands every payload
  its broker delivers to `ingest/3`, which runs in the source's own process:
  three sources ingest at once, and nothing here is a process. A payload, in
  this order:

    1. is counted `received` for its source;
    2. is `ignored`, without being decoded, when it does not contain the bytes
       `ankusa:lifecycle` (the channel may carry hooks too);
    3. is decoded as a sink message (`Ankusa.SDK.Message.decode/1`): an
       undecodable one is `invalid`, and one whose `source_id` is not
       `ankusa:lifecycle` is `ignored`;
    4. has its message `id` (which is the event's id) claimed with
       `:ets.insert_new/2` among the last 10 000 ids: a source that loses the
       claim counts a `duplicate` and is added to that id's sources, which the
       ring's row shows, and nothing else happens;
    5. when it carries a claim ref and no body, is `claimed` and pokes every
       node's audit probe: the console holds no gateway credential to redeem
       the body;
    6. is decoded as a CloudEvent (`Ankusa.SDK.LifecycleEvent.decode/1`; an
       undecodable one is `invalid`), and is `accepted`.

  An accepted event goes to the ring (the newest 500), then `{:event, row}` on
  `"events"`, then one `"changed"` hint (`AnkusaConsole.Changed`): a source
  event's key is `{tenant, name}` (its subject without the leading
  `"<tenant>."`), a route event's and a tenant event's its `subject`;
  `io.ankusa.instance.restored` sends every kind with `:all`; any other type
  sends none. Then an alert (`AnkusaConsole.Alerts`) for the types an operator
  must see, unless the event was re-emitted by a replay (`replayid`) or its
  `time` is more than 10 minutes old: those rows are marked `:replayed` or
  `:late` and raise none. Last, the audit probe of the nodes whose instance is
  the event's runs now (every node's, when no node's instance matches).

  The alert's key is the event's type, subject and time, which are the audit
  row's action, resource and `at`, so the audit probe and the intake never
  raise one change twice.

  ## What it keeps

  Four public ETS tables, created by `AnkusaConsole.Events.Supervisor` (so a
  source that restarts finds them), all bounded:

    * `:ankusa_console_events`, the ring: the newest 500 accepted events, each
      at most a sink's inline body (64 KiB by default);
    * `:ankusa_console_event_ids` and `:ankusa_console_event_order`: the last
      10 000 event ids with the sources each came through, and their order;
    * `:ankusa_console_event_stats`: per source its status, its counters
      (`received`, `ignored`, `duplicate`, `claimed`, `invalid`, `accepted`)
      and its last event, read by `sources/1`.
  """

  alias Ankusa.SDK.{LifecycleEvent, Message}
  alias AnkusaConsole.{Alerts, Changed, Fleet}
  alias AnkusaConsole.Fleet.Probe.Audit
  alias AnkusaConsole.Fleet.Snapshot

  @marker "ankusa:lifecycle"
  @topic "events"
  @ring_max 500
  @ids_max 10_000
  @late_ms 10 * 60 * 1_000
  @counters [:received, :ignored, :duplicate, :claimed, :invalid, :accepted]

  @default_tables %{
    ring: :ankusa_console_events,
    ids: :ankusa_console_event_ids,
    order: :ankusa_console_event_order,
    stats: :ankusa_console_event_stats
  }

  @type source :: atom()
  @type status :: :connecting | :connected | {:disconnected, term()}
  @type outcome :: :accepted | :ignored | :duplicate | :claimed | :invalid
  @type tables :: %{ring: atom(), ids: atom(), order: atom(), stats: atom()}

  @typedoc "A row of the ring."
  @type row :: %{
          seq: pos_integer(),
          source: source(),
          sources: [source()],
          tenant: String.t() | nil,
          mark: :replayed | :late | nil,
          received_at_ms: integer(),
          event: LifecycleEvent.t()
        }

  @typedoc "Where `ingest/3` and `status/3` write (`intake/1`)."
  @type intake :: %{
          tables: tables(),
          ring_max: pos_integer(),
          ids_max: pos_integer(),
          topic: String.t(),
          changed: keyword(),
          alerts: GenServer.server(),
          instances: (-> [{String.t(), String.t() | nil}]),
          poke: ([String.t()] -> term())
        }

  @doc "The tables' default names."
  @spec tables() :: tables()
  def tables, do: @default_tables

  @doc "Create the four tables. Returns their names."
  @spec create_tables(tables()) :: tables()
  def create_tables(tables \\ @default_tables) do
    :ets.new(tables.ring, [:named_table, :public, :ordered_set, read_concurrency: true])
    :ets.new(tables.ids, [:named_table, :public, :bag, write_concurrency: true])
    :ets.new(tables.order, [:named_table, :public, :set, write_concurrency: true])
    :ets.new(tables.stats, [:named_table, :public, :set, write_concurrency: true])
    tables
  end

  @doc """
  Where an ingest writes. Options: `:tables` (`tables/0`), `:ring_max`
  (#{@ring_max}), `:ids_max` (#{@ids_max}), `:topic` (`#{inspect(@topic)}`),
  `:changed` (the options of `AnkusaConsole.Changed.broadcast/3`), `:alerts`
  (the `AnkusaConsole.Alerts` server), `:instances` (a function returning
  every node as `{node_id, instance}`; the snapshots' facts) and `:poke` (a
  function given the node ids whose audit probe should run now).
  """
  @spec intake(keyword()) :: intake()
  def intake(opts \\ []) do
    %{
      tables: Keyword.get(opts, :tables, @default_tables),
      ring_max: Keyword.get(opts, :ring_max, @ring_max),
      ids_max: Keyword.get(opts, :ids_max, @ids_max),
      topic: Keyword.get(opts, :topic, @topic),
      changed: Keyword.get(opts, :changed, []),
      alerts: Keyword.get(opts, :alerts, Alerts),
      instances: Keyword.get(opts, :instances, &Snapshot.instances/0),
      poke: Keyword.get(opts, :poke, &Fleet.poke(&1, :audit))
    }
  end

  @doc "Subscribe the calling process to `#{inspect(@topic)}`."
  @spec subscribe(String.t()) :: :ok | {:error, term()}
  def subscribe(topic \\ @topic), do: Phoenix.PubSub.subscribe(AnkusaConsole.PubSub, topic)

  @doc """
  Take one payload a source's broker delivered, as the module doc says, and
  return what became of it.
  """
  @spec ingest(source(), binary(), intake()) :: outcome()
  def ingest(source, payload, intake \\ intake()) when is_atom(source) and is_binary(payload) do
    count(intake, source, :received)

    if :binary.match(payload, @marker) == :nomatch do
      count(intake, source, :ignored)
    else
      case Message.decode(payload) do
        {:ok, %Message{source_id: @marker} = message} -> claim(intake, source, message)
        {:ok, %Message{}} -> count(intake, source, :ignored)
        {:error, _error} -> count(intake, source, :invalid)
      end
    end
  end

  @doc "Record a source's status, with the time it was set."
  @spec status(source(), status(), intake()) :: :ok
  def status(source, status, intake \\ intake()) when is_atom(source) do
    :ets.insert(intake.tables.stats, {{:status, source}, status, now_ms()})
    :ok
  end

  @doc """
  Every source that reported a status or took a payload, by name: its status
  and since when, its counters, and its last event's id and arrival time.
  """
  @spec sources(tables()) :: [
          %{
            source: source(),
            status: status() | nil,
            since_ms: integer() | nil,
            counters: %{atom() => non_neg_integer()},
            last_event_id: String.t() | nil,
            last_event_ms: integer() | nil
          }
        ]
  def sources(tables \\ @default_tables) do
    zero = Map.new(@counters, &{&1, 0})

    tables.stats
    |> :ets.tab2list()
    |> Enum.reduce(%{}, fn
      {{:counter, source, name}, n}, acc ->
        update(acc, source, zero, &put_in(&1, [:counters, name], n))

      {{:status, source}, status, since}, acc ->
        update(acc, source, zero, &%{&1 | status: status, since_ms: since})

      {{:last, source}, id, at}, acc ->
        update(acc, source, zero, &%{&1 | last_event_id: id, last_event_ms: at})

      _sequence, acc ->
        acc
    end)
    |> Map.values()
    |> Enum.sort_by(& &1.source)
  end

  defp update(acc, source, zero, fun) do
    entry =
      Map.get(acc, source, %{
        source: source,
        status: nil,
        since_ms: nil,
        counters: zero,
        last_event_id: nil,
        last_event_ms: nil
      })

    Map.put(acc, source, fun.(entry))
  end

  @doc """
  The newest `limit` rows of the ring, newest first, each with every source
  its event came through. Option `:tables` (`tables/0`).
  """
  @spec recent(non_neg_integer(), keyword()) :: [row()]
  def recent(limit \\ 100, opts \\ []) when is_integer(limit) and limit >= 0 do
    tables = Keyword.get(opts, :tables, @default_tables)
    collect(tables, :ets.last(tables.ring), limit, [])
  end

  @doc """
  The ring's row `seq` with every source its event came through, or `nil`
  once the ring dropped it. Option `:tables` (`tables/0`).
  """
  @spec get(pos_integer(), keyword()) :: row() | nil
  def get(seq, opts \\ []) when is_integer(seq) do
    tables = Keyword.get(opts, :tables, @default_tables)

    case :ets.lookup(tables.ring, seq) do
      [{^seq, row}] -> with_sources(tables, row)
      [] -> nil
    end
  end

  defp collect(_tables, _key, 0, acc), do: Enum.reverse(acc)
  defp collect(_tables, :"$end_of_table", _limit, acc), do: Enum.reverse(acc)

  defp collect(tables, key, limit, acc) do
    # A row dropped between two steps is skipped.
    case :ets.lookup(tables.ring, key) do
      [{^key, row}] ->
        collect(tables, :ets.prev(tables.ring, key), limit - 1, [with_sources(tables, row) | acc])

      [] ->
        collect(tables, :ets.prev(tables.ring, key), limit, acc)
    end
  end

  defp with_sources(tables, row) do
    case :ets.lookup(tables.ids, row.event.id) do
      [] -> row
      entries -> %{row | sources: entries |> Enum.map(&elem(&1, 1)) |> Enum.uniq()}
    end
  end

  # ── the steps ──────────────────────────────────────────────────────────────

  defp claim(intake, source, %Message{id: id} = message) do
    %{ids: ids, order: order, stats: stats} = intake.tables

    if :ets.insert_new(ids, {id, source}) do
      n = :ets.update_counter(stats, :id_seq, 1, {:id_seq, 0})
      :ets.insert(order, {n, id})
      forget(intake, n - intake.ids_max)
      last(intake, source, id)
      claimed(intake, source, message)
    else
      # A bag keeps one copy of an identical object: the same source twice is
      # one source. An id evicted meanwhile is not brought back.
      if :ets.member(ids, id), do: :ets.insert(ids, {id, source})
      last(intake, source, id)
      count(intake, source, :duplicate)
    end
  end

  defp forget(_intake, n) when n < 1, do: :ok

  defp forget(intake, n) do
    case :ets.take(intake.tables.order, n) do
      [{^n, id}] -> :ets.delete(intake.tables.ids, id)
      [] -> true
    end

    :ok
  end

  defp claimed(intake, source, %Message{body: nil}) do
    every = for {id, _instance} <- intake.instances.(), do: id
    intake.poke.(every)
    count(intake, source, :claimed)
  end

  defp claimed(intake, source, %Message{body: body} = message) do
    case LifecycleEvent.decode(body) do
      {:ok, event} -> accept(intake, source, message, event)
      {:error, _error} -> count(intake, source, :invalid)
    end
  end

  defp accept(intake, source, message, event) do
    count(intake, source, :accepted)
    seq = :ets.update_counter(intake.tables.stats, :ring_seq, 1, {:ring_seq, 0})

    row = %{
      seq: seq,
      source: source,
      sources: [source],
      tenant: message.tenant_id,
      mark: mark(message, event),
      received_at_ms: now_ms(),
      event: event
    }

    :ets.insert(intake.tables.ring, {seq, row})
    :ets.delete(intake.tables.ring, seq - intake.ring_max)
    Phoenix.PubSub.broadcast(AnkusaConsole.PubSub, intake.topic, {:event, row})

    for {kind, key} <- changes(event, message.tenant_id),
        do: Changed.broadcast(kind, key, intake.changed)

    nodes = intake.instances.()
    # A node whose facts are not known yet has no instance: it publishes
    # nothing as far as the console knows.
    publishers = for {id, instance} <- nodes, instance != nil, instance == event.instance, do: id

    if row.mark == nil and event.type in Alerts.types() do
      node_id =
        case publishers do
          [one] -> one
          _none_or_several -> nil
        end

      Alerts.raise(
        %{type: event.type, subject: event.subject, time: event.time, node_id: node_id},
        intake.alerts
      )
    end

    poked = if publishers == [], do: for({id, _instance} <- nodes, do: id), else: publishers
    intake.poke.(poked)
    :accepted
  end

  defp mark(message, event) do
    cond do
      event.replayid != nil or message.replay_id != nil -> :replayed
      late?(event.time) -> :late
      true -> nil
    end
  end

  defp late?(time) do
    case DateTime.from_iso8601(time) do
      {:ok, at, _offset} -> DateTime.diff(DateTime.utc_now(), at, :millisecond) > @late_ms
      {:error, _reason} -> true
    end
  end

  @doc """
  The `{kind, key}` pairs an event sends on `"changed"`; `tenant` is its
  message's `tenant_id`.
  """
  @spec changes(LifecycleEvent.t(), String.t() | nil) :: [{atom(), term()}]
  def changes(%LifecycleEvent{type: "io.ankusa.instance.restored"}, _tenant),
    do: Enum.map(Audit.kinds(), &{&1, :all})

  def changes(%LifecycleEvent{type: "io.ankusa.source." <> _, subject: subject}, tenant),
    do: [{:source, source_key(tenant, subject)}]

  def changes(%LifecycleEvent{type: "io.ankusa.route." <> _, subject: subject}, _tenant),
    do: [{:route, subject}]

  def changes(%LifecycleEvent{type: "io.ankusa.tenant." <> _, subject: subject}, _tenant),
    do: [{:tenant, subject}]

  def changes(%LifecycleEvent{}, _tenant), do: []

  # A source's subject is `<tenant>.<name>`.
  defp source_key(tenant, subject) when is_binary(tenant) do
    case String.split_at(subject, byte_size(tenant) + 1) do
      {prefix, name} when prefix == tenant <> "." and name != "" -> {tenant, name}
      _other -> :all
    end
  end

  defp source_key(_tenant, _subject), do: :all

  defp last(intake, source, id),
    do: :ets.insert(intake.tables.stats, {{:last, source}, id, now_ms()})

  defp count(intake, source, name) do
    key = {:counter, source, name}
    :ets.update_counter(intake.tables.stats, key, 1, {key, 0})
    name
  end

  defp now_ms, do: System.system_time(:millisecond)
end
