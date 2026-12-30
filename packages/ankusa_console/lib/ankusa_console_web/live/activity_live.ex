defmodule AnkusaConsoleWeb.ActivityLive do
  @moduledoc """
  `/activity`: every change on every node, and the lifecycle events as they
  arrive.

  ## Changes

  The rows of the nodes' audit trails the console keeps
  (`AnkusaConsole.Activity`), newest first, as a stream of at most 500 rows.
  The rows one write of the console left on several nodes, which share a
  `console.` request id, are one row with a chip per node
  (`AnkusaConsole.Activity.Feed`). A row opens a panel with each node's row as
  the node wrote it.

  New rows arrive on `"activity"` at the top, unless the operator pressed
  Pause, scrolled down the list, or loaded older rows: then a button keeps a
  count of the new rows ("3 new"), and pressing it reads the kept rows again
  and goes back to the top. A tab left open for a day holds 500 rows.

  "Load older" asks each node for the rows below the lowest of its rows shown
  (`GET /v1/audit?cursor=…&limit=100`, with the filters), with the operator's
  credential, and shows them down to a cut that skips no row of any node
  (`AnkusaConsole.Activity.Feed.older/4`). Older rows are kept on the page,
  at most 1 500, until the operator goes back to the newest.

  ## Events

  The lifecycle events the console took (`AnkusaConsole.Events`), newest
  first, at most 500, each with the sources it came through, Replayed or Late.
  Above them, a line per configured source (connected or why not, events
  received, the last one's age), refreshed every 5 s, and a line per node
  saying where it publishes and whether a source here listens there
  (`AnkusaConsole.Activity.Intake`). A node that publishes to a Redis channel
  nothing here subscribes to is a warning: its later events wait behind every
  failed publish.

  Another source's copy of an event adds that source to its row: the newest
  50 events are read again 1 s after they arrive and every 5 s after that,
  for 30 s.

  The address holds the tab (`?tab=events`), the filters (`node`, `action`, a
  prefix of the action, `tenant`, `actor`), the open row (`row`) and the open
  event (`event`).
  """
  use AnkusaConsoleWeb, :live_view

  alias AnkusaConsole.{Activity, Api, Config, Events, Fleet, UUID}
  alias AnkusaConsole.Activity.{Feed, Intake, Row}
  alias AnkusaConsole.Fleet.Snapshot
  alias AnkusaConsoleWeb.Auth

  # The address's parameters, in the order the page writes them.
  @params ~w(tab node action tenant actor row event)
  @filter_params ~w(node action tenant actor)
  @filter_keys [{"node", :node}, {"action", :action}, {"tenant", :tenant}, {"actor", :actor}]

  @max_rows 500
  @max_history 1_500
  @max_fresh 50
  @fresh_ms 1_000
  @fresh_for_ms 30_000
  @sources_ms 5_000

  @route_id ~r/\A[a-z0-9](?:[a-z0-9_-]{0,62}[a-z0-9])?\z/

  @older %{
    ref: nil,
    asked: [],
    cursors: %{},
    done: [],
    failed: [],
    loading?: false,
    capped?: false,
    error: nil
  }

  # The audit actions a node writes, with their words; the filter offers them.
  @actions [
    {"rate_limit.put", "Set the rate limit"},
    {"rate_limit.delete", "Removed the rate-limit override"},
    {"rate_limit.bulk", "Set many rate limits"},
    {"quota.reset", "Reset the quota"},
    {"tenant.suspend", "Suspended the tenant"},
    {"tenant.resume", "Resumed the tenant"},
    {"tenant.quota_warning", "Neared its quota"},
    {"tenant.quota_exceeded", "Went over its quota"},
    {"tenant.hold_full", "Filled its hold share"},
    {"tenant.delete", "Erased the tenant"},
    {"route.create", "Created the route"},
    {"route.update", "Changed the route"},
    {"route.delete", "Deleted the route"},
    {"ip_rules.put", "Replaced the IP rules"},
    {"source.create", "Created the source"},
    {"source.update", "Changed the source"},
    {"source.delete", "Deleted the source"},
    {"replay.create", "Started a replay"},
    {"replay.update", "Changed a replay"},
    {"replay.cancel", "Cancelled a replay"},
    {"quarantine.purge", "Purged held hooks"},
    {"quarantine.retention", "Dropped expired held hooks"},
    {"dlq.purge", "Purged dead letters"},
    {"dlq.evict", "Evicted dead letters"},
    {"log_level.put", "Changed the log level"},
    {"config.reload", "Reloaded its config"},
    {"instance.restore", "Restored from a backup"},
    {"intake.recover.allow_gap", "Recovered its intake log past a gap"},
    {"console.gap", "Rows the console did not read"},
    {"console.trail_restarted", "Its audit trail restarted"}
  ]
  @action_words Map.new(@actions)

  @impl true
  def mount(_params, _session, socket) do
    if connected?(socket) do
      :ok = Activity.subscribe()
      :ok = Events.subscribe()
      :ok = Fleet.subscribe()
    end

    {:ok,
     socket
     |> assign(
       page_title: "Activity",
       tab: "changes",
       query: %{},
       filters: [],
       list_key: :unset,
       node_ids: node_ids(),
       paused?: false,
       scrolled?: false,
       pending: MapSet.new(),
       history: nil,
       older: @older,
       panel: nil,
       event_panel: nil,
       sources: [],
       node_lines: [],
       instances: %{},
       fresh: %{},
       fresh_timer: nil,
       sources_timer: nil
     )
     |> stream_configure(:changes, dom_id: & &1.id)
     |> stream_configure(:events, dom_id: &"evt-#{&1.seq}")
     |> stream(:changes, [])
     |> stream(:events, [])}
  end

  @impl true
  def handle_params(params, _uri, socket) do
    query =
      for key <- @params, value = params[key], value not in [nil, ""], into: %{}, do: {key, value}

    tab = if query["tab"] == "events", do: "events", else: "changes"
    filters = for {param, key} <- @filter_keys, value = query[param], do: {key, value}
    list_key = {tab, filters}

    socket = assign(socket, query: query, tab: tab, filters: filters)

    socket =
      if list_key == socket.assigns.list_key,
        do: socket,
        else: socket |> assign(:list_key, list_key) |> reload()

    {:noreply, socket |> load_panel() |> load_event_panel()}
  end

  defp node_ids, do: Enum.map(Fleet.nodes(), & &1.id)

  # ── the changes ────────────────────────────────────────────────────────────

  defp reload(%{assigns: %{tab: "changes"}} = socket) do
    groups = @max_rows |> Activity.recent(socket.assigns.filters) |> Feed.group()

    socket
    |> assign(pending: MapSet.new(), history: nil, older: @older)
    |> stream(:changes, groups, reset: true)
  end

  defp reload(%{assigns: %{tab: "events"}} = socket) do
    socket
    |> read_intake()
    |> stream(:events, Events.recent(@max_rows), reset: true)
    |> schedule_sources()
  end

  defp held?(assigns) do
    assigns.paused? or assigns.scrolled? or assigns.history != nil or
      MapSet.size(assigns.pending) > 0
  end

  # New rows while the list is held: counted by the row they would be.
  defp hold(socket, rows) do
    update(socket, :pending, fn pending ->
      Enum.reduce(rows, pending, fn row, acc ->
        if MapSet.size(acc) >= @max_rows, do: acc, else: MapSet.put(acc, Feed.key(row))
      end)
    end)
  end

  # New rows at the top, oldest first: a console write's row gathers the rows
  # every node wrote for it, so a second node's row adds its chip in place.
  defp insert(socket, rows) do
    filters = socket.assigns.filters

    rows
    |> Feed.group()
    |> Enum.reverse()
    |> Enum.reduce(socket, fn group, socket ->
      stream_insert(socket, :changes, complete(group, filters), at: 0, limit: @max_rows)
    end)
  end

  defp complete(%{key: {:request, request_id, action} = key} = group, filters) do
    rows =
      for row <- Activity.request(request_id),
          row.action == action,
          Activity.matches?(row, filters),
          do: row

    if rows == [], do: group, else: Feed.new(key, rows)
  end

  defp complete(group, _filters), do: group

  # ── the panels ─────────────────────────────────────────────────────────────

  defp load_panel(socket) do
    case socket.assigns.query["row"] do
      nil ->
        assign(socket, :panel, nil)

      ref ->
        history = socket.assigns.history

        group =
          with {:ok, key} <- Feed.parse_ref(ref),
               {:ok, row} <- find_row(key, history) do
            panel_group(row, history)
          else
            _gone -> nil
          end

        assign(socket, :panel, %{ref: ref, group: group})
    end
  end

  defp find_row(key, history) do
    case history && Enum.find(history, &(Row.key(&1) == key)) do
      %Row{} = row -> {:ok, row}
      _none -> Activity.fetch(key)
    end
  end

  defp panel_group(row, history) do
    case Feed.key(row) do
      {:request, request_id, action} = key ->
        rows =
          ((history || []) ++ Activity.request(request_id))
          |> Enum.filter(&(&1.request_id == request_id and &1.action == action))
          |> Enum.uniq_by(&Row.key/1)
          |> Enum.sort_by(&Row.key/1, :desc)

        Feed.new(key, if(rows == [], do: [row], else: rows))

      key ->
        Feed.new(key, [row])
    end
  end

  defp load_event_panel(socket) do
    case socket.assigns.query["event"] do
      nil ->
        assign(socket, :event_panel, nil)

      seq ->
        row =
          case Integer.parse(seq) do
            {seq, ""} when seq > 0 -> Events.get(seq)
            _other -> nil
          end

        assign(socket, :event_panel, %{seq: seq, row: row})
    end
  end

  # ── the events ─────────────────────────────────────────────────────────────

  defp read_intake(socket) do
    config = Config.get()
    snapshots = Fleet.snapshots()

    assign(socket,
      sources: Intake.sources(config, Events.sources()),
      node_lines: Intake.nodes(config, snapshots),
      instances: instances()
    )
  end

  # The node ids of each instance, from the snapshots' facts: an event's
  # instance names its node when exactly one node has it.
  defp instances do
    for {id, instance} <- Snapshot.instances(), instance != nil, reduce: %{} do
      acc -> Map.update(acc, instance, [id], &(&1 ++ [id]))
    end
  end

  defp schedule_sources(%{assigns: %{sources_timer: nil}} = socket) do
    if connected?(socket),
      do: assign(socket, :sources_timer, Process.send_after(self(), :sources_tick, @sources_ms)),
      else: socket
  end

  defp schedule_sources(socket), do: socket

  # The newest events, by ring seq, with the sources the page shows for each.
  defp keep_fresh(fresh, row) do
    fresh = Map.put(fresh, row.seq, {Enum.sort(row.sources), row.received_at_ms})

    if map_size(fresh) > @max_fresh,
      do: Map.delete(fresh, fresh |> Map.keys() |> Enum.min()),
      else: fresh
  end

  # Another source's copy of an event adds that source to its row, which the
  # page reads again while the event is fresh; the sources' lines with it.
  defp recheck(socket) do
    now = System.system_time(:millisecond)

    {socket, fresh} =
      socket.assigns.fresh
      |> Enum.sort()
      |> Enum.reduce({socket, %{}}, fn {seq, {shown, at}}, {socket, fresh} ->
        case now - at <= @fresh_for_ms && Events.get(seq) do
          %{sources: sources} = row ->
            sources = Enum.sort(sources)

            socket =
              if sources == shown, do: socket, else: stream_insert(socket, :events, row, at: 0)

            {socket, Map.put(fresh, seq, {sources, at})}

          _stale_or_gone ->
            {socket, fresh}
        end
      end)

    socket
    |> assign(fresh: fresh, sources: Intake.sources(Config.get(), Events.sources()))
    |> load_event_panel()
  end

  defp schedule_fresh(%{assigns: %{fresh_timer: nil}} = socket),
    do: assign(socket, :fresh_timer, Process.send_after(self(), :fresh_tick, @fresh_ms))

  defp schedule_fresh(socket), do: socket

  # ── messages ───────────────────────────────────────────────────────────────

  @impl true
  def handle_info({:activity, rows}, %{assigns: %{tab: "changes"}} = socket) do
    rows = Enum.filter(rows, &Activity.matches?(&1, socket.assigns.filters))

    cond do
      rows == [] ->
        {:noreply, socket}

      held?(socket.assigns) ->
        {:noreply, hold(socket, rows)}

      Enum.any?(rows, &(&1.action == "console.trail_restarted")) ->
        {:noreply, socket |> reload() |> load_panel()}

      true ->
        socket = insert(socket, rows)
        {:noreply, if(socket.assigns.panel, do: load_panel(socket), else: socket)}
    end
  end

  def handle_info({:event, row}, %{assigns: %{tab: "events"}} = socket) do
    {:noreply,
     socket
     |> stream_insert(:events, row, at: 0, limit: @max_rows)
     |> update(:fresh, &keep_fresh(&1, row))
     |> schedule_fresh()}
  end

  def handle_info(:fresh_tick, socket) do
    socket = assign(socket, :fresh_timer, nil)

    if socket.assigns.tab == "events",
      do: {:noreply, recheck(socket)},
      else: {:noreply, assign(socket, :fresh, %{})}
  end

  def handle_info(:sources_tick, socket) do
    socket = assign(socket, :sources_timer, nil)

    if socket.assigns.tab == "events",
      do: {:noreply, socket |> recheck() |> schedule_sources()},
      else: {:noreply, assign(socket, :fresh, %{})}
  end

  def handle_info({:fleet, :nodes}, socket) do
    socket = assign(socket, :node_ids, node_ids())
    {:noreply, if(socket.assigns.tab == "events", do: read_intake(socket), else: socket)}
  end

  def handle_info({:fleet, :node, id}, %{assigns: %{tab: "events"}} = socket) do
    case Fleet.snapshot(id) do
      nil ->
        {:noreply, read_intake(socket)}

      snapshot ->
        line = Intake.node(Config.get(), snapshot)

        lines =
          if Enum.any?(socket.assigns.node_lines, &(&1.node_id == id)),
            do: Enum.map(socket.assigns.node_lines, &if(&1.node_id == id, do: line, else: &1)),
            else: Intake.nodes(Config.get(), Fleet.snapshots())

        {:noreply, assign(socket, node_lines: lines, instances: instances())}
    end
  end

  def handle_info(_message, socket), do: {:noreply, socket}

  # ── events ─────────────────────────────────────────────────────────────────

  @impl true
  def handle_event("filter", params, socket) do
    query = socket.assigns.query

    changes =
      params
      |> Map.take(@filter_params)
      |> Map.new(fn {key, value} -> {key, value |> to_string() |> String.trim()} end)

    if normalized(Map.merge(Map.take(query, @filter_params), changes)) ==
         normalized(Map.take(query, @filter_params)) do
      {:noreply, socket}
    else
      {:noreply, push_patch(socket, to: activity_path(query, Map.put(changes, "row", nil)))}
    end
  end

  def handle_event("pause", _params, %{assigns: %{paused?: true}} = socket),
    do: {:noreply, socket |> assign(:paused?, false) |> reload() |> load_panel()}

  def handle_event("pause", _params, socket), do: {:noreply, assign(socket, :paused?, true)}

  def handle_event("show-new", _params, socket) do
    {:noreply,
     socket
     |> assign(:scrolled?, false)
     |> reload()
     |> load_panel()
     |> push_event("activity:top", %{})}
  end

  def handle_event("scrolled", %{"away" => away}, socket),
    do: {:noreply, assign(socket, :scrolled?, away == true)}

  def handle_event("older", _params, socket) do
    %{older: older, history: history, filters: filters} = socket.assigns
    base = history || Activity.recent(@max_rows, filters)
    asks = asks(socket.assigns, base)

    if older.loading? or older.capped? or asks == [] do
      {:noreply, socket}
    else
      ref = make_ref()
      operator = socket.assigns.operator
      params = Keyword.take(filters, [:tenant, :actor, :action])
      asked = for {node, _cursor} <- asks, do: node.id

      {:noreply,
       socket
       |> assign(
         history: base,
         pending: MapSet.new(),
         older: %{older | ref: ref, asked: asked, loading?: true, error: nil}
       )
       |> start_async(:older, fn -> {ref, Feed.older(operator, asks, params)} end)}
    end
  end

  # Each node not yet done, with the lowest of its rows shown or the cursor a
  # previous press left.
  defp asks(assigns, base) do
    %{older: older, filters: filters} = assigns
    shown = Feed.cursors(base)

    nodes =
      case filters[:node] do
        nil -> Fleet.nodes()
        id -> List.wrap(Fleet.node(id))
      end

    for node <- nodes,
        node.id not in older.done,
        do: {node, lowest(shown[node.id], older.cursors[node.id])}
  end

  defp lowest(nil, cursor), do: cursor
  defp lowest(cursor, nil), do: cursor
  defp lowest(a, b), do: min(a, b)

  @impl true
  def handle_async(:older, {:ok, {ref, result}}, %{assigns: %{older: %{ref: ref}}} = socket) do
    if Enum.any?(result.failed, fn {_id, error} -> error.kind == :unauthorized end) do
      {:noreply, Auth.token_refused(socket)}
    else
      %{older: older, history: history} = socket.assigns

      rows =
        (history ++ result.rows)
        |> Enum.uniq_by(&{Row.key(&1), &1.action})
        |> Enum.sort_by(&Row.key/1, :desc)

      capped? = length(rows) > @max_history
      rows = Enum.take(rows, @max_history)

      older = %{
        older
        | loading?: false,
          cursors: Map.merge(older.cursors, result.cursors),
          done: Enum.uniq(older.done ++ result.done),
          failed: result.failed,
          capped?: capped?
      }

      {:noreply,
       socket
       |> assign(history: rows, older: older)
       |> stream(:changes, Feed.group(rows), reset: true)
       |> load_panel()}
    end
  end

  def handle_async(:older, {:exit, _reason}, %{assigns: %{older: %{loading?: true}}} = socket) do
    older = %{
      socket.assigns.older
      | loading?: false,
        error: "The console could not read older rows."
    }

    {:noreply, assign(socket, :older, older)}
  end

  # A read for a list the page no longer shows.
  def handle_async(:older, _result, socket), do: {:noreply, socket}

  defp normalized(map),
    do: for({key, value} <- map, value not in [nil, ""], into: %{}, do: {key, value})

  # ── addresses ──────────────────────────────────────────────────────────────

  defp activity_path(query, changes) do
    query = Map.merge(query, changes)
    query = for key <- @params, value = query[key], value not in [nil, ""], do: {key, value}
    if query == [], do: ~p"/activity", else: ~p"/activity?#{query}"
  end

  # ── render ─────────────────────────────────────────────────────────────────

  @impl true
  def render(assigns) do
    ~H"""
    <Layouts.app flash={@flash} socket={@socket} current={:activity}>
      <:header>
        <.page_header title="Activity">
          Every change on every node, and the lifecycle events as they arrive.
          <:filters :if={@tab == "changes"}>
            <.filters query={@query} node_ids={@node_ids} />
          </:filters>
        </.page_header>
      </:header>

      <div class="space-y-5">
        <nav aria-label="Activity" class="tabs tabs-box w-fit">
          <.link
            id="activity-tab-changes"
            patch={activity_path(@query, %{"tab" => nil, "row" => nil, "event" => nil})}
            aria-current={@tab == "changes" && "page"}
            class={["tab", @tab == "changes" && "tab-active"]}
          >
            Changes
          </.link>
          <.link
            id="activity-tab-events"
            patch={activity_path(@query, %{"tab" => "events", "row" => nil, "event" => nil})}
            aria-current={@tab == "events" && "page"}
            class={["tab", @tab == "events" && "tab-active"]}
          >
            Events
          </.link>
        </nav>

        <.changes
          :if={@tab == "changes"}
          streams={@streams}
          query={@query}
          filters={@filters}
          node_ids={@node_ids}
          paused?={@paused?}
          scrolled?={@scrolled?}
          pending={MapSet.size(@pending)}
          history={@history}
          older={@older}
        />

        <div :if={@tab == "events"} class="space-y-5">
          <.intake sources={@sources} nodes={@node_lines} />
          <.events streams={@streams} query={@query} instances={@instances} />
        </div>
      </div>

      <.panel
        :if={@tab == "changes" && @panel}
        id="activity-row-panel"
        title="Change"
        close={activity_path(@query, %{"row" => nil})}
      >
        <:subtitle :if={@panel.group}>{action_words(@panel.group.lead.action)}</:subtitle>
        <.row_detail :if={@panel.group} group={@panel.group} />
        <.empty :if={!@panel.group} id="activity-row-gone" icon="hero-clock">
          This row is no longer among the rows the console keeps. Load older reads it again from its node.
        </.empty>
      </.panel>

      <.panel
        :if={@tab == "events" && @event_panel}
        id="activity-event-panel"
        title="Lifecycle event"
        close={activity_path(@query, %{"event" => nil})}
      >
        <:subtitle :if={@event_panel.row}>
          <span class="font-mono">{@event_panel.row.event.type}</span>
        </:subtitle>
        <.event_detail :if={@event_panel.row} row={@event_panel.row} instances={@instances} />
        <.empty :if={!@event_panel.row} id="activity-event-gone" icon="hero-clock">
          This event is no longer among the 500 the console keeps.
        </.empty>
      </.panel>
    </Layouts.app>
    """
  end

  attr :query, :map, required: true
  attr :node_ids, :list, required: true

  defp filters(assigns) do
    assigns =
      assign(assigns,
        actions: Enum.map(@actions, &elem(&1, 0)),
        clear:
          if(Enum.any?(@filter_params, &assigns.query[&1]),
            do:
              activity_path(
                assigns.query,
                Map.new(@filter_params ++ ["row"], &{&1, nil})
              )
          )
      )

    ~H"""
    <.filter_bar id="activity-filter" phx-change="filter" phx-submit="filter" clear={@clear}>
      <label class="flex flex-col gap-1 text-sm">
        <span class="text-base-content/70">Node</span>
        <select id="activity-node" name="node" class="select select-sm w-36">
          <option value="" selected={is_nil(@query["node"])}>All nodes</option>
          <option :for={id <- @node_ids} value={id} selected={@query["node"] == id}>{id}</option>
        </select>
      </label>
      <label class="flex flex-col gap-1 text-sm">
        <span class="text-base-content/70">Action</span>
        <input
          id="activity-action"
          type="text"
          name="action"
          list="activity-actions"
          value={@query["action"]}
          placeholder="Any action"
          autocomplete="off"
          spellcheck="false"
          phx-debounce="300"
          class="input input-sm w-48 font-mono"
        />
        <datalist id="activity-actions">
          <option :for={action <- @actions} value={action} />
        </datalist>
      </label>
      <label class="flex flex-col gap-1 text-sm">
        <span class="text-base-content/70">Tenant</span>
        <input
          id="activity-tenant"
          type="text"
          name="tenant"
          value={@query["tenant"]}
          placeholder="Any tenant"
          autocomplete="off"
          spellcheck="false"
          phx-debounce="300"
          class="input input-sm w-40 font-mono"
        />
      </label>
      <label class="flex flex-col gap-1 text-sm">
        <span class="text-base-content/70">Actor</span>
        <input
          id="activity-actor"
          type="text"
          name="actor"
          value={@query["actor"]}
          placeholder="Anyone"
          autocomplete="off"
          spellcheck="false"
          phx-debounce="300"
          class="input input-sm w-32 font-mono"
        />
      </label>
    </.filter_bar>
    """
  end

  attr :streams, :any, required: true
  attr :query, :map, required: true
  attr :filters, :list, required: true
  attr :node_ids, :list, required: true
  attr :paused?, :boolean, required: true
  attr :scrolled?, :boolean, required: true
  attr :pending, :integer, required: true
  attr :history, :any, required: true
  attr :older, :map, required: true

  defp changes(assigns) do
    targets =
      case assigns.filters[:node] do
        nil -> assigns.node_ids
        id -> [id]
      end

    assigns =
      assign(assigns,
        state: feed_state(assigns),
        all_done?: targets != [] and Enum.all?(targets, &(&1 in assigns.older.done)),
        filtered?: assigns.filters != []
      )

    ~H"""
    <section id="activity-changes" phx-hook=".Feed" aria-label="Changes" class="space-y-3">
      <div class="flex flex-wrap items-center gap-3">
        <span id="activity-state" data-state={@state} class="flex items-center gap-2 text-sm">
          <span aria-hidden="true" class={["status", state_color(@state)]} />
          <span>{state_words(@state)}</span>
        </span>
        <button
          :if={@pending > 0}
          id="activity-new"
          type="button"
          phx-click="show-new"
          class="btn btn-primary btn-sm"
        >
          <.icon name="hero-arrow-up-micro" class="size-4" />
          {if @pending >= 500, do: "500+", else: @pending} new
        </button>
        <button
          id="activity-pause"
          type="button"
          phx-click="pause"
          aria-pressed={to_string(@paused?)}
          class="btn btn-ghost btn-sm ml-auto"
        >
          <.icon
            name={if @paused?, do: "hero-play-micro", else: "hero-pause-micro"}
            class="size-4"
          />
          {if @paused?, do: "Resume", else: "Pause"}
        </button>
      </div>

      <p
        :if={@query["action"]}
        id="activity-action-note"
        class="flex items-start gap-2 text-sm text-base-content/70"
      >
        <.icon name="hero-information-circle-micro" class="mt-0.5 size-4 shrink-0 text-info" />
        <span>
          The rows kept here match actions that start with <span class="font-mono">{@query["action"]}</span>; Load older asks the nodes for that exact action.
        </span>
      </p>

      <.data_table
        id="changes"
        rows={@streams.changes}
        row_click={&JS.patch(activity_path(@query, %{"row" => Feed.ref(&1.lead)}))}
      >
        <:col :let={group} label="When">
          <.relative_time id={"#{group.id}-at"} at={group.at_ms} />
        </:col>
        <:col :let={group} label="Action">
          <span class="block">{action_words(group.lead.action)}</span>
          <span class="block font-mono text-xs text-base-content/70">{group.lead.action}</span>
        </:col>
        <:col :let={group} label="Subject"><.subject row={group.lead} /></:col>
        <:col :let={group} label="Actor">
          <span class="font-mono">{group.lead.actor || "—"}</span>
        </:col>
        <:col :let={group} label="Nodes"><.node_list rows={group.rows} /></:col>
        <:col :let={group} label="Result"><.group_result rows={group.rows} /></:col>
        <:empty>
          <.empty id="activity-none" icon="hero-clock">
            <%= if @filtered? do %>
              No change the console keeps matches these filters. Load older asks the nodes.
            <% else %>
              No change read from the fleet yet. Every change a node records in its audit trail appears here within seconds.
            <% end %>
          </.empty>
        </:empty>
      </.data_table>

      <.partial_banner
        :if={@older.failed != []}
        id="activity-older-partial"
        answered={length(@older.asked) - length(@older.failed)}
        total={length(@older.asked)}
        missing={Enum.map(@older.failed, &elem(&1, 0))}
      />
      <.error
        :if={@older.error}
        id="activity-older-error"
        title="Older rows could not be read"
        error={@older.error}
        retry="older"
      />

      <div class="flex flex-wrap items-center gap-3">
        <button
          :if={!@all_done? and !@older.capped?}
          id="activity-older"
          type="button"
          phx-click="older"
          disabled={@older.loading?}
          class="btn btn-sm"
        >
          <.icon name="hero-chevron-down-micro" class="size-4" />
          {if @older.loading?, do: "Loading older rows…", else: "Load older"}
        </button>
        <p :if={@all_done?} id="activity-older-done" class="text-sm text-base-content/70">
          No older row on any node.
        </p>
        <p :if={@older.capped?} id="activity-older-capped" class="text-sm text-base-content/70">
          This page holds at most 1,500 rows. Narrow the filters to go further back.
        </p>
        <button
          :if={@history}
          id="activity-newest"
          type="button"
          phx-click="show-new"
          class="btn btn-ghost btn-sm"
        >
          <.icon name="hero-arrow-up-micro" class="size-4" /> Back to the newest
        </button>
      </div>
    </section>
    <script :type={Phoenix.LiveView.ColocatedHook} name=".Feed">
      // The list holds still while the operator reads below its top: the page
      // is told when its scroll crosses 48 px, and is scrolled to the top when
      // it shows the new rows.
      export default {
        mounted() {
          this.scroller = this.el.closest("[data-clamp-scroll]")
          if (!this.scroller) return
          this.away = null
          this.onScroll = () => {
            const away = this.scroller.scrollTop > 48
            if (away === this.away) return
            this.away = away
            this.pushEvent("scrolled", {away})
          }
          this.scroller.addEventListener("scroll", this.onScroll, {passive: true})
          this.handleEvent("activity:top", () => this.scroller.scrollTo({top: 0}))
          this.onScroll()
        },
        destroyed() {
          if (this.scroller) this.scroller.removeEventListener("scroll", this.onScroll)
        },
      }
    </script>
    """
  end

  defp feed_state(%{paused?: true}), do: "paused"
  defp feed_state(%{history: history}) when history != nil, do: "older"
  defp feed_state(%{scrolled?: true}), do: "holding"
  defp feed_state(_assigns), do: "live"

  defp state_words("paused"), do: "Paused"
  defp state_words("older"), do: "Showing older rows; new ones wait"
  defp state_words("holding"), do: "Holding new rows while you read"
  defp state_words("live"), do: "Live"

  defp state_color("live"), do: "status-success"
  defp state_color("paused"), do: "status-warning"
  defp state_color(_state), do: "status-info"

  attr :rows, :list, required: true

  defp node_list(assigns) do
    results = assigns.rows |> Enum.map(& &1.result) |> Enum.uniq()
    assigns = assign(assigns, mixed?: length(results) > 1, rows: by_node(assigns.rows))

    ~H"""
    <ul class="flex flex-wrap gap-1.5">
      <li
        :for={row <- @rows}
        data-node={row.node_id}
        class="inline-flex items-center gap-1.5 rounded-field border border-base-300 bg-base-200 px-2 py-0.5 text-xs"
      >
        <span class="font-mono">{row.node_id}</span>
        <.result :if={@mixed?} result={row.result} />
      </li>
    </ul>
    """
  end

  attr :rows, :list, required: true

  defp group_result(assigns) do
    assigns = assign(assigns, :results, assigns.rows |> Enum.map(& &1.result) |> Enum.uniq())

    ~H"""
    <%= case @results do %>
      <% [one] -> %>
        <.result result={one} />
      <% _several -> %>
        <span class="inline-flex items-center gap-1.5 whitespace-nowrap">
          <span aria-hidden="true" class="status status-warning" /> Differs by node
        </span>
    <% end %>
    """
  end

  attr :result, :any, required: true

  defp result(assigns) do
    {word, color} = result_words(assigns.result)
    assigns = assign(assigns, word: word, color: color)

    ~H"""
    <span data-result={@result} class="inline-flex items-center gap-1.5 whitespace-nowrap">
      <span :if={@color} aria-hidden="true" class={["status", @color]} />
      <span>{@word}</span>
    </span>
    """
  end

  defp result_words("ok"), do: {"OK", "status-success"}
  defp result_words("failed"), do: {"Failed", "status-error"}
  defp result_words("interrupted"), do: {"Interrupted", "status-warning"}
  defp result_words(nil), do: {"—", nil}
  defp result_words(other), do: {other, "status-neutral"}

  defp action_words(action), do: Map.get(@action_words, action, action || "—")

  attr :row, Row, required: true

  defp subject(assigns) do
    assigns = assign(assigns, :link, row_link(assigns.row))

    ~H"""
    <%= case @link do %>
      <% {href, text} -> %>
        <.link navigate={href} class="link link-hover font-mono">{text}</.link>
      <% nil -> %>
        <span class="font-mono">{@row.resource || @row.tenant || "—"}</span>
    <% end %>
    """
  end

  # Where a row's subject is shown, and its name.
  defp row_link(%Row{action: action, tenant: tenant, resource: resource})
       when is_binary(action) do
    case action |> String.split(".", parts: 2) |> hd() do
      prefix when prefix in ["rate_limit", "quota", "tenant"] -> tenant_link(tenant || resource)
      "route" -> route_link(resource)
      "ip_rules" -> {~p"/routes?#{[tab: "ip-rules"]}", "IP rules"}
      "source" -> source_link(tenant, resource)
      "replay" -> replay_link(resource)
      _other -> tenant_link(tenant)
    end
  end

  defp row_link(%Row{tenant: tenant}), do: tenant_link(tenant)

  defp tenant_link(tenant) do
    if Api.identity?(tenant), do: {~p"/tenants/#{tenant}", tenant}
  end

  defp route_link(id) do
    if is_binary(id) and Regex.match?(@route_id, id), do: {~p"/routes?#{[route: id]}", id}
  end

  # A source's resource is `<tenant>.<name>`.
  defp source_link(tenant, resource) when is_binary(tenant) and is_binary(resource) do
    with true <- Api.identity?(tenant),
         {prefix, name} <- String.split_at(resource, byte_size(tenant) + 1),
         true <- prefix == tenant <> "." and Api.identity?(name) do
      {~p"/sources?#{[tenant: tenant, source: name]}", resource}
    else
      _other -> nil
    end
  end

  defp source_link(_tenant, _resource), do: nil

  defp replay_link(id) do
    if UUID.valid?(id), do: {~p"/replays?#{[job: id]}", id}
  end

  attr :group, :map, required: true

  defp row_detail(assigns) do
    ~H"""
    <div id="activity-row" class="space-y-5">
      <p :if={Feed.marker?(@group.lead)} id="activity-row-marker" class="text-sm">
        {marker_sentence(@group.lead)}
      </p>
      <.kv>
        <:item label="When">
          <.relative_time id="activity-row-at" at={@group.at_ms} />
          <span class="block text-sm text-base-content/70">{@group.lead.at}</span>
        </:item>
        <:item label="Action"><span class="font-mono">{@group.lead.action}</span></:item>
        <:item label="Subject"><.subject row={@group.lead} /></:item>
        <:item label="Actor"><span class="font-mono">{@group.lead.actor || "—"}</span></:item>
        <:item label="Request id">
          <span class="font-mono break-all">{@group.lead.request_id || "—"}</span>
        </:item>
        <:item label="Nodes"><.node_list rows={@group.rows} /></:item>
      </.kv>

      <.json
        :for={row <- by_node(@group.rows)}
        id={"activity-row-json-#{row.node_id}-#{row.seq}"}
        value={Row.to_json(row)}
        label={"As #{row.node_id} wrote it"}
      />
    </div>
    """
  end

  # A group's rows in node order, as the chips and the panel show them.
  defp by_node(rows), do: Enum.sort_by(rows, &{&1.node_id, &1.seq})

  defp marker_sentence(%Row{action: "console.gap", node_id: id}),
    do:
      "More rows arrived on #{id} at once than the console reads in one run: it skipped to the " <>
        "newest. The rows below this one are in #{id}'s trail; Load older reads them."

  defp marker_sentence(%Row{node_id: id}),
    do:
      "The audit trail of #{id} is not the one the console was reading (its volume was " <>
        "replaced, or it was restored from a backup): the console read it again from its newest rows."

  # ── the events tab ─────────────────────────────────────────────────────────

  @doc """
  How lifecycle events reach this console: a line per configured source and
  a line per node (`AnkusaConsole.Activity.Intake`), or how to configure a
  source when there is none.
  """
  attr :sources, :list, required: true
  attr :nodes, :list, required: true

  def intake(assigns) do
    ~H"""
    <section id="activity-intake" aria-label="Where events come from" class="space-y-3">
      <%= if @sources == [] do %>
        <div
          id="activity-no-source"
          class="space-y-2 rounded-box border border-base-300 bg-base-200 px-4 py-3 text-sm"
        >
          <p class="font-medium">This console listens to no lifecycle events.</p>
          <p class="text-base-content/70">
            Each node's changes arrive from its audit trail, every 2 s. To see them at once, set
            <code class="font-mono">ANKUSA_CONSOLE_EVENTS</code>
            to <code class="font-mono">nats</code>, <code class="font-mono">kafka</code>
            or <code class="font-mono">redis</code>
            (comma-separated), with each broker's two variables:
            <code class="font-mono">ANKUSA_CONSOLE_NATS_SERVERS</code>
            and <code class="font-mono">ANKUSA_CONSOLE_NATS_SUBJECT</code>,
            <code class="font-mono">ANKUSA_CONSOLE_KAFKA_BROKERS</code>
            and <code class="font-mono">ANKUSA_CONSOLE_KAFKA_TOPIC</code>,
            <code class="font-mono">ANKUSA_CONSOLE_REDIS_URL</code>
            and <code class="font-mono">ANKUSA_CONSOLE_REDIS_CHANNEL</code>: the subject, topic or channel the fleet's
            <code class="font-mono">lifecycle.sinks</code> publish to.
          </p>
        </div>
      <% else %>
        <ul id="activity-sources" class="divide-y divide-base-300 rounded-box border border-base-300">
          <li
            :for={source <- @sources}
            id={"activity-source-#{source.source}"}
            data-source-status={source_status_key(source.status)}
            class="flex flex-wrap items-center gap-x-4 gap-y-1 px-4 py-2 text-sm"
          >
            <span class="w-14 font-medium">{source_name(source.source)}</span>
            <span class="font-mono">{source.address}</span>
            <span class="inline-flex items-center gap-1.5">
              <span aria-hidden="true" class={["status", source_color(source.status)]} />
              <span>{source_words(source.status)}</span>
            </span>
            <span class="text-base-content/70">{events_received(source.events)}</span>
            <span :if={source.last_event_ms} class="text-base-content/70">
              last
              <.relative_time
                id={"activity-source-#{source.source}-last"}
                at={source.last_event_ms}
              />
            </span>
          </li>
        </ul>
      <% end %>

      <ul id="activity-publishers" class="space-y-2">
        <li
          :for={node <- @nodes}
          id={"activity-publisher-#{node.node_id}"}
          data-node={node.node_id}
          class="space-y-1 text-sm"
        >
          <div class="flex flex-wrap items-center gap-x-3 gap-y-1">
            <span class="font-mono font-medium">{node.node_id}</span>
            <%= cond do %>
              <% !node.known? -> %>
                <span class="text-base-content/70">
                  Its config is not known yet; its changes arrive from its audit trail every 2 s.
                </span>
              <% node.sinks == [] -> %>
                <span class="text-base-content/70">
                  Publishes no lifecycle events; its changes arrive from its audit trail every 2 s.
                </span>
              <% true -> %>
                <span class="text-base-content/70">publishes to</span>
                <span
                  :for={sink <- node.sinks}
                  data-sink={sink.type}
                  data-heard={to_string(sink.heard?)}
                  class="inline-flex items-center gap-1.5"
                >
                  <span aria-hidden="true" class={["status", sink.heard? && "status-success"]} />
                  <span>{sink_name(sink)}</span>
                  <span class="text-base-content/70">
                    {if sink.heard?, do: "heard here", else: "no source here listens"}
                  </span>
                </span>
                <span :if={node.audit_only?} class="text-base-content/70">
                  Its changes arrive from its audit trail every 2 s.
                </span>
            <% end %>
          </div>
          <p
            :if={node.warning}
            data-warning="redis"
            role="alert"
            class="flex items-start gap-2 rounded-box border border-warning/60 bg-warning/10 px-3 py-2"
          >
            <.icon name="hero-exclamation-triangle" class="mt-0.5 size-4 shrink-0 text-warning" />
            <span>
              {node.node_id} publishes to Redis and nothing here subscribes; its lifecycle events wait behind every failed publish.
              <span :if={is_number(node.warning.backlog) and node.warning.backlog > 0}>
                {UI.number(node.warning.backlog)} audit rows wait in its outbox.
              </span>
            </span>
          </p>
        </li>
      </ul>
    </section>
    """
  end

  defp source_name(:nats), do: "NATS"
  defp source_name(:kafka), do: "Kafka"
  defp source_name(:redis), do: "Redis"
  defp source_name(other), do: to_string(other)

  defp sink_name(%{type: :other, address: module}), do: "#{module}"
  defp sink_name(%{type: type, address: address}), do: "#{source_name(type)} #{address}"

  defp source_status_key({:disconnected, _reason}), do: "disconnected"
  defp source_status_key(status), do: to_string(status)

  defp source_color(:connected), do: "status-success"
  defp source_color({:disconnected, _reason}), do: "status-error"
  defp source_color(_status), do: "status-neutral"

  defp source_words(:connected), do: "Connected"
  defp source_words(:connecting), do: "Connecting"
  defp source_words({:disconnected, reason}), do: "Disconnected: " <> reason_words(reason)
  defp source_words(other), do: inspect(other)

  defp reason_words(:overloaded), do: "too many events waited; subscribing again in 5 s"
  defp reason_words(:no_broker), do: "no broker answers"
  defp reason_words(:unknown_topic), do: "the topic does not exist"
  defp reason_words(:not_subscribed), do: "not subscribed yet"
  defp reason_words(:connection_closed), do: "the connection closed"
  defp reason_words(:not_connected), do: "not connected"
  defp reason_words(:no_pong), do: "the server did not answer a ping"
  defp reason_words(:refused_by_server), do: "the server refused the connection"
  defp reason_words(reason), do: inspect(reason)

  defp events_received(1), do: "1 event received"
  defp events_received(n), do: "#{UI.number(n)} events received"

  attr :streams, :any, required: true
  attr :query, :map, required: true
  attr :instances, :map, required: true

  defp events(assigns) do
    ~H"""
    <.data_table
      id="events"
      rows={@streams.events}
      row_click={&JS.patch(activity_path(@query, %{"event" => &1.seq}))}
    >
      <:col :let={row} label="Received">
        <.relative_time id={"evt-#{row.seq}-at"} at={row.received_at_ms} />
      </:col>
      <:col :let={row} label="Type">
        <span class="font-mono">{short_type(row.event.type)}</span>
      </:col>
      <:col :let={row} label="Subject"><.event_subject row={row} /></:col>
      <:col :let={row} label="Actor"><span class="font-mono">{row.event.actor || "—"}</span></:col>
      <:col :let={row} label="Instance">
        <span class="font-mono">{publisher(row.event.instance, @instances)}</span>
      </:col>
      <:col :let={row} label="Revision" numeric>{row.event.revision || "—"}</:col>
      <:col :let={row} label="Sources">
        <span data-sources={row.sources |> Enum.map(&to_string/1) |> Enum.sort() |> Enum.join(",")}>
          {row.sources |> Enum.map(&source_name/1) |> Enum.sort() |> Enum.join(", ")}
        </span>
      </:col>
      <:col :let={row} label="Mark"><.mark mark={row.mark} /></:col>
      <:empty>
        <.empty id="events-none" icon="hero-bolt">
          No lifecycle event arrived since the console started.
        </.empty>
      </:empty>
    </.data_table>
    """
  end

  defp short_type("io.ankusa." <> type), do: type
  defp short_type(type), do: type

  defp publisher(nil, _instances), do: "—"

  defp publisher(instance, instances) do
    case Map.get(instances, instance) do
      [id] -> id
      _none_or_several -> instance
    end
  end

  attr :mark, :atom, required: true

  defp mark(assigns) do
    ~H"""
    <span :if={@mark} data-mark={@mark} class="inline-flex items-center gap-1.5 whitespace-nowrap">
      <span aria-hidden="true" class="status status-neutral" />
      {if @mark == :replayed, do: "Replayed", else: "Late"}
    </span>
    <span :if={!@mark}>—</span>
    """
  end

  attr :row, :map, required: true

  defp event_subject(assigns) do
    assigns = assign(assigns, :link, event_link(assigns.row))

    ~H"""
    <%= case @link do %>
      <% {href, text} -> %>
        <.link navigate={href} class="link link-hover font-mono">{text}</.link>
      <% nil -> %>
        <span class="font-mono">{@row.event.subject}</span>
    <% end %>
    """
  end

  defp event_link(%{event: %{type: "io.ankusa.tenant." <> _rest, subject: subject}}),
    do: tenant_link(subject)

  defp event_link(%{event: %{type: "io.ankusa.route." <> _rest, subject: subject}}),
    do: route_link(subject)

  defp event_link(%{event: %{type: "io.ankusa.source." <> _rest, subject: subject}, tenant: t}),
    do: source_link(t, subject)

  defp event_link(%{event: %{type: "io.ankusa.replay." <> _rest, subject: subject}}),
    do: replay_link(subject)

  defp event_link(_row), do: nil

  attr :row, :map, required: true
  attr :instances, :map, required: true

  defp event_detail(assigns) do
    assigns = assign(assigns, :event, assigns.row.event)

    ~H"""
    <div id="activity-event" class="space-y-5">
      <.kv>
        <:item label="Type"><span class="font-mono">{@event.type}</span></:item>
        <:item label="Subject"><.event_subject row={@row} /></:item>
        <:item label="Time"><span class="font-mono">{@event.time}</span></:item>
        <:item label="Received">
          <.relative_time id="activity-event-received" at={@row.received_at_ms} />
        </:item>
        <:item label="Actor"><span class="font-mono">{@event.actor || "—"}</span></:item>
        <:item label="Instance">
          <span class="font-mono">{publisher(@event.instance, @instances)}</span>
        </:item>
        <:item label="Sequence"><span class="font-mono">{@event.sequence || "—"}</span></:item>
        <:item label="Revision"><span class="font-mono">{@event.revision || "—"}</span></:item>
        <:item label="Came through">
          {@row.sources |> Enum.map(&source_name/1) |> Enum.sort() |> Enum.join(", ")}
        </:item>
        <:item :if={@row.mark} label="Mark"><.mark mark={@row.mark} /></:item>
      </.kv>
      <.json id="activity-event-json" value={cloud_event(@event)} label="The CloudEvent" />
    </div>
    """
  end

  defp cloud_event(event) do
    for {key, value} <- Map.from_struct(event),
        value != nil,
        into: %{},
        do: {Atom.to_string(key), value}
  end
end
