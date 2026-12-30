defmodule AnkusaConsoleWeb.OverviewLive do
  @moduledoc """
  `/`, the overview: the fleet on one screen.

    * a strip of numbers: the nodes by status, ingest and delivery per
      second, the queue, the dead letters, the held hooks, the most suspended
      tenants on one node, the open breakers (`AnkusaConsole.Overview.summary/1`);
    * a tile per node (at most 50, the fleet's limit), linking to
      `/nodes/:id`: its status, the checks that are not `ok` with their
      reasons, ingest as a sparkline with its number, pending, dead letters,
      the age of its last answer. An unreachable node keeps its last tile,
      dimmed, with the age of its last answer;
    * "How this fleet shares state": five rows (`AnkusaConsole.Overview.sharing/0`);
    * the eight newest rows of activity.

  Everything comes from ETS, so the first, unconnected render already carries
  it. Connected, the page follows `"fleet"`, `"activity"` and `"changed"`: on
  `{:fleet, :node, id}` it reads that node's snapshot alone, re-renders its
  tile and sums the strip again from the tiles it holds. Every tile and the
  sharing table are read again through `AnkusaConsoleWeb.Refresh` when a
  node's facts changed or it left, on `{:fleet, :nodes}` and on
  `{:changed, :node_config, _}`.

  For scripts that read the page (`examples/console/run.sh`): a tile carries
  `data-node-id` and `data-status`, a sharing row `data-sharing` as
  `"<resource>:<state>"` (`limits:node`, `routes:memory`, …).
  """
  use AnkusaConsoleWeb, :live_view
  use AnkusaConsoleWeb.Refresh

  alias AnkusaConsole.{Activity, Changed, Fleet, Overview}
  alias AnkusaConsoleWeb.Refresh

  @activity_rows 8
  @max_listed 8
  @tenant ~r/\A[A-Za-z0-9_-]{1,64}\z/

  # DESIGN.md's order of a node's states, after `healthy`.
  @other_statuses [:degraded, :not_ready, :draining, :unreachable, :unauthorized, :connecting]

  @impl true
  def mount(_params, _session, socket) do
    if connected?(socket) do
      :ok = Fleet.subscribe()
      :ok = Activity.subscribe()
      :ok = Changed.subscribe()
    end

    snapshots = Fleet.snapshots()

    {:ok,
     socket
     |> assign(page_title: "Overview", sharing: Overview.sharing(snapshots))
     |> assign(:activity, Activity.recent(@activity_rows))
     |> stream_configure(:tiles, dom_id: &tile_dom_id(&1.id))
     |> load_tiles(snapshots)}
  end

  # Every tile from these snapshots, in place of the ones shown.
  defp load_tiles(socket, snapshots) do
    tiles = Map.new(snapshots, &{&1.node_id, Overview.tile(&1)})

    socket
    |> assign(tiles: tiles, facts: Map.new(snapshots, &{&1.node_id, :erlang.phash2(&1.facts)}))
    |> stream(:tiles, tiles |> Map.values() |> Enum.sort_by(& &1.id), reset: true)
    |> sum()
  end

  defp sum(socket),
    do: assign(socket, :summary, Overview.summary(Map.values(socket.assigns.tiles)))

  @impl true
  def handle_info({:fleet, :node, id}, socket) do
    socket =
      case Fleet.snapshot(id) do
        nil -> drop_tile(socket, id)
        snapshot -> put_tile(socket, snapshot)
      end

    {:noreply, socket}
  end

  def handle_info({:fleet, :nodes}, socket), do: {:noreply, Refresh.dirty(socket)}

  def handle_info({:changed, :node_config, _key}, socket), do: {:noreply, Refresh.dirty(socket)}
  def handle_info({:changed, _kind, _key}, socket), do: {:noreply, socket}

  def handle_info({:activity, _rows}, socket),
    do: {:noreply, assign(socket, :activity, Activity.recent(@activity_rows))}

  defp put_tile(socket, snapshot) do
    %{tiles: tiles, facts: facts} = socket.assigns
    id = snapshot.node_id
    tile = Overview.tile(snapshot)
    hash = :erlang.phash2(snapshot.facts)

    socket =
      cond do
        Map.get(tiles, id) == tile ->
          socket

        Map.has_key?(tiles, id) ->
          socket
          |> stream_insert(:tiles, tile)
          |> assign(:tiles, Map.put(tiles, id, tile))
          |> sum()

        true ->
          at = Enum.count(tiles, fn {other, _tile} -> other < id end)

          socket
          |> stream_insert(:tiles, tile, at: at)
          |> assign(:tiles, Map.put(tiles, id, tile))
          |> sum()
      end

    if Map.get(facts, id) == hash,
      do: socket,
      else: socket |> assign(:facts, Map.put(facts, id, hash)) |> Refresh.dirty()
  end

  defp drop_tile(socket, id) do
    if Map.has_key?(socket.assigns.tiles, id) do
      socket
      |> stream_delete_by_dom_id(:tiles, tile_dom_id(id))
      |> assign(tiles: Map.delete(socket.assigns.tiles, id))
      |> assign(facts: Map.delete(socket.assigns.facts, id))
      |> sum()
      |> Refresh.dirty()
    else
      socket
    end
  end

  defp tile_dom_id(id), do: "tile-#{id}"

  # Every snapshot, and the sharing table from them: the membership or a
  # node's facts changed.
  @impl Refresh
  def read(_socket) do
    fn ->
      snapshots = Fleet.snapshots()
      {snapshots, Overview.sharing(snapshots)}
    end
  end

  @impl Refresh
  def loaded({:ok, {snapshots, sharing}}, socket),
    do: socket |> assign(:sharing, sharing) |> load_tiles(snapshots)

  # What is shown stays: it was read from the same tables a moment ago.
  def loaded({:exit, _reason}, socket), do: socket

  @impl true
  def render(assigns) do
    assigns = assign(assigns, :other_statuses, @other_statuses)

    ~H"""
    <Layouts.app flash={@flash} socket={@socket} current={:overview}>
      <:header>
        <.page_header title="Overview">
          Every node of the fleet, as its last answer shows it.
        </.page_header>
      </:header>

      <div class="space-y-8">
        <.partial_banner
          :if={@summary.unanswered != []}
          id="overview-partial"
          answered={@summary.answering}
          total={@summary.total}
          missing={@summary.unanswered}
        />

        <section aria-labelledby="fleet-strip-title">
          <h2 id="fleet-strip-title" class="sr-only">The fleet in numbers</h2>
          <div id="fleet-strip" class="grid grid-cols-2 gap-3 md:grid-cols-4 2xl:grid-cols-8">
            <.stat
              id="stat-nodes"
              label="Healthy nodes"
              value={"#{Map.get(@summary.by_status, :healthy, 0)} of #{@summary.total}"}
            >
              <span class="flex flex-wrap gap-x-3 gap-y-1">
                <span
                  :for={status <- @other_statuses}
                  :if={Map.has_key?(@summary.by_status, status)}
                  class="inline-flex items-center gap-1"
                >
                  <.status kind={:node} state={status} />
                  <span class="font-mono">{@summary.by_status[status]}</span>
                </span>
              </span>
            </.stat>
            <.stat
              id="stat-ingest"
              label="Ingested"
              value={shown(@summary.rates.ingest_committed)}
              unit="/s"
            >
              {number(@summary.rates.ingest_refused)} /s refused
            </.stat>
            <.stat
              id="stat-delivered"
              label="Delivered"
              value={shown(@summary.rates.delivered_ok)}
              unit="/s"
            >
              {number(@summary.rates.delivered_failed)} /s failed · {number(
                @summary.rates.dead_lettered
              )} /s dead-lettered
            </.stat>
            <.stat id="stat-pending" label="Pending" value={shown(@summary.queue_pending)} />
            <.stat id="stat-dlq" label="Dead letters" value={shown(@summary.dlq_rows)} />
            <.stat id="stat-held" label="Held hooks" value={shown(@summary.held_hooks)} />
            <.stat
              id="stat-suspended"
              label="Suspended tenants"
              value={shown(@summary.tenants_suspended)}
            >
              the most on one node
            </.stat>
            <.stat id="stat-breakers" label="Open breakers" value={shown(@summary.breakers_open)} />
          </div>
        </section>

        <section aria-labelledby="tiles-title" class="space-y-3">
          <h2 id="tiles-title" class="text-lg font-semibold">Nodes</h2>
          <.empty :if={@summary.total == 0} id="tiles-empty" icon="hero-server-stack">
            The fleet has no node yet. The console follows the nodes ANKUSA_CONSOLE_NODES names.
          </.empty>
          <ul
            id="tiles"
            phx-update="stream"
            class="grid grid-cols-1 gap-4 md:grid-cols-2 xl:grid-cols-3 2xl:grid-cols-4"
          >
            <.tile :for={{dom_id, tile} <- @streams.tiles} id={dom_id} tile={tile} />
          </ul>
        </section>

        <section aria-labelledby="sharing-title" class="space-y-3">
          <h2 id="sharing-title" class="text-lg font-semibold">How this fleet shares state</h2>
          <.data_table id="sharing" rows={@sharing} row_id={&"sharing-#{&1.resource}"}>
            <:col :let={row} label="What">
              <span data-sharing={"#{row.resource}:#{row.state}"} class="font-medium">
                {resource_label(row.resource)}
              </span>
            </:col>
            <:col :let={row} label="Where it lives">
              <div class="space-y-1">
                <.where row={row} />
                <p class="max-w-prose text-sm text-base-content/70">{meaning(row)}</p>
              </div>
            </:col>
            <:col :let={row} label="Nodes">
              <.sharing_nodes row={row} />
            </:col>
          </.data_table>
        </section>

        <section aria-labelledby="activity-title" class="space-y-3">
          <div class="flex items-baseline justify-between gap-4">
            <h2 id="activity-title" class="text-lg font-semibold">Latest changes</h2>
            <.link navigate={~p"/activity"} class="link link-hover text-sm">All activity</.link>
          </div>
          <.data_table id="overview-activity" rows={@activity} row_id={&activity_dom_id/1}>
            <:col :let={row} label="When">
              <.relative_time id={"#{activity_dom_id(row)}-at"} at={row.at_ms} />
            </:col>
            <:col :let={row} label="Node"><span class="font-mono">{row.node_id}</span></:col>
            <:col :let={row} label="Actor"><span class="font-mono">{row.actor || "—"}</span></:col>
            <:col :let={row} label="Action"><span class="font-mono">{row.action}</span></:col>
            <:col :let={row} label="Subject"><.subject row={row} /></:col>
            <:col :let={row} label="Result">{row.result || "—"}</:col>
            <:empty>
              <.empty icon="hero-clock">
                No change read from the fleet yet. Every change a node records in its audit trail appears here within seconds.
              </.empty>
            </:empty>
          </.data_table>
        </section>
      </div>
    </Layouts.app>

    <script :type={Phoenix.LiveView.ColocatedHook} name=".Tile">
      // DESIGN.md, "Feedback and motion": a value that changed under the
      // operator's eyes flashes once. A node's status is that value; its
      // numbers change at every scrape and do not flash.
      export default {
        mounted() {
          this.status = this.el.dataset.status
        },
        updated() {
          const status = this.el.dataset.status
          if (status === this.status) return
          this.status = status
          const mark = this.el.querySelector("[data-flash]")
          if (!mark) return
          mark.classList.remove("value-changed")
          void mark.offsetWidth
          mark.classList.add("value-changed")
        },
      }
    </script>
    """
  end

  # A number of the strip: the number, or "—" when no answering node has it.
  defp shown(nil), do: "—"
  defp shown(value), do: value

  attr :id, :string, required: true
  attr :tile, :map, required: true

  defp tile(assigns) do
    ~H"""
    <li
      id={@id}
      data-node-id={@tile.id}
      data-status={@tile.status}
      phx-hook=".Tile"
      class={[
        "rounded-box border border-base-300",
        if(@tile.stale?, do: "bg-base-200", else: "bg-base-100")
      ]}
    >
      <.link
        navigate={~p"/nodes/#{@tile.id}"}
        class="flex h-full flex-col gap-3 rounded-box p-4 transition-colors duration-150 hover:bg-base-content/5"
      >
        <div class="flex items-start justify-between gap-3">
          <div class="min-w-0">
            <p class="truncate font-mono font-semibold">{@tile.id}</p>
            <p class="truncate text-sm text-base-content/70">
              {[@tile.instance, @tile.version] |> Enum.reject(&is_nil/1) |> Enum.join(" · ")}
            </p>
            <p :if={@tile.roles != []} class="truncate text-sm text-base-content/70">
              {Enum.join(@tile.roles, ", ")}
            </p>
          </div>
          <.status
            kind={:node}
            state={@tile.status}
            data-flash
            class="shrink-0 rounded-field px-1"
          />
        </div>

        <ul :if={@tile.checks != []} class="space-y-1 text-sm">
          <li :for={check <- @tile.checks} class="flex flex-wrap items-baseline gap-x-2">
            <span class="font-mono">{check.name}</span>
            <.status kind={:check} state={check.state} />
            <span :if={check.reason} class="text-base-content/70">{check.reason}</span>
          </li>
        </ul>
        <p :if={@tile.error} class="text-sm text-base-content/70">{@tile.error}</p>

        <dl class={[
          "grid grid-cols-[max-content_minmax(0,1fr)] items-center gap-x-4 gap-y-1 text-sm",
          @tile.stale? && "text-base-content/70"
        ]}>
          <dt class="font-medium text-base-content/70">Ingest</dt>
          <dd>
            <.sparkline values={@tile.ingest_series} label="Hooks ingested per second" unit="/s" />
          </dd>
          <dt class="font-medium text-base-content/70">Pending</dt>
          <dd class="font-mono">{number(@tile.queue_pending)}</dd>
          <dt class="font-medium text-base-content/70">Dead letters</dt>
          <dd class="font-mono">{number(@tile.dlq_rows)}</dd>
        </dl>

        <p class="mt-auto text-xs text-base-content/70">
          <%= cond do %>
            <% is_nil(@tile.checked_at_ms) -> %>
              No answer yet
            <% @tile.stale? -> %>
              Last answer <.relative_time id={"#{@id}-age"} at={@tile.checked_at_ms} />
            <% true -> %>
              Updated <.relative_time id={"#{@id}-age"} at={@tile.checked_at_ms} />
          <% end %>
        </p>
      </.link>
    </li>
    """
  end

  defp resource_label(:limits), do: "Limits and suspensions"
  defp resource_label(:quota), do: "Quota counts"
  defp resource_label(:routes), do: "Routes and IP rules"
  defp resource_label(:sources), do: "Sources"
  defp resource_label(:lifecycle), do: "Lifecycle events"

  attr :row, :map, required: true

  defp where(%{row: %{state: :shared, values: [%{value: {:shared, store}}]}} = assigns) do
    assigns = assign(assigns, :store, store_text(store))

    ~H"""
    <span class="flex flex-wrap items-center gap-x-2">
      <.status kind={:convergence} state={:shared} />
      <span class="font-mono text-sm">{@store}</span>
    </span>
    """
  end

  defp where(%{row: %{state: :mixed, resource: resource}} = assigns)
       when resource != :lifecycle do
    ~H"""
    <span class="inline-flex items-center gap-1.5">
      <.icon name="hero-exclamation-triangle-micro" class="size-4 shrink-0 text-warning" />
      Differs between nodes
    </span>
    """
  end

  defp where(%{row: %{state: :unknown}} = assigns) do
    ~H"""
    <.status kind={:convergence} state={:unknown} />
    """
  end

  defp where(%{row: %{state: :same, values: [%{value: sinks}]}} = assigns) do
    assigns = assign(assigns, :sinks, sinks_text(sinks))

    ~H"""
    <span class="font-mono text-sm">{@sinks}</span>
    """
  end

  defp where(assigns) do
    ~H"""
    <span>{state_word(@row.state)}</span>
    """
  end

  defp state_word(:node), do: "One copy per node"
  defp state_word(:memory), do: "One copy per node, in memory"
  defp state_word(:static), do: "Each node's config file"
  defp state_word(:off), do: "Off"
  defp state_word(:none), do: "None"
  defp state_word(:mixed), do: "Differs between nodes"

  # What the state means for the operator, in one sentence.
  defp meaning(%{state: :unknown}), do: "No node's config has been read yet."

  defp meaning(%{resource: :lifecycle, state: :mixed}),
    do: "The nodes publish their lifecycle events to different places."

  defp meaning(%{state: :mixed}),
    do: "The nodes keep these in different places: a change reaches each as its own facts say."

  defp meaning(%{resource: :limits, state: :node}),
    do: "Each edge node keeps its own: a change is written to every node."

  defp meaning(%{resource: :limits, state: :shared}),
    do: "One store holds them for every edge node: a change is written once."

  defp meaning(%{resource: :quota, state: :node}),
    do: "Each edge node counts a tenant's quota on its own."

  defp meaning(%{resource: :quota, state: :shared}),
    do: "The edge nodes count a tenant's quota together, in one store."

  defp meaning(%{resource: :routes, state: :memory}),
    do:
      "Each edge node keeps routes in memory: a change is written to every node, and a node " <>
        "forgets the routes made through the API when it restarts, unless they are in its routes.seed."

  defp meaning(%{resource: :routes, state: :shared}),
    do: "One store holds them for every edge node: a change is written once."

  defp meaning(%{resource: :routes, state: :off}),
    do: "Route management is disabled on every edge node."

  defp meaning(%{resource: :sources, state: :node}),
    do: "Each node keeps its own API-made sources: a change is written to every node."

  defp meaning(%{resource: :sources, state: :shared}),
    do: "One store holds them for every node: a change is written once."

  defp meaning(%{resource: :sources, state: :static}),
    do: "Sources come from each node's config file; the API cannot change them."

  defp meaning(%{resource: :lifecycle, state: :same}),
    do: "Every node publishes its lifecycle events to the same places."

  defp meaning(%{resource: :lifecycle, state: :none}),
    do:
      "No node publishes lifecycle events: changes reach the console from each node's audit trail, every 2 s."

  defp meaning(%{state: :none}), do: "No edge node holds them."

  attr :row, :map, required: true

  defp sharing_nodes(assigns) do
    ~H"""
    <div class="space-y-1 text-sm">
      <%= if length(@row.values) == 1 do %>
        <p class="font-mono">{listed(hd(@row.values).nodes)}</p>
      <% else %>
        <p :for={value <- @row.values}>
          <span class="font-mono">{listed(value.nodes)}</span>: {value_word(
            @row.resource,
            value.value
          )}
        </p>
      <% end %>
      <p :if={@row.unknown != []} class="text-base-content/70">
        Not read yet: <span class="font-mono">{listed(@row.unknown)}</span>
      </p>
    </div>
    """
  end

  defp listed(ids) when length(ids) <= @max_listed, do: Enum.join(ids, ", ")

  defp listed(ids),
    do: Enum.join(Enum.take(ids, @max_listed), ", ") <> " and #{length(ids) - @max_listed} more"

  defp value_word(:lifecycle, sinks), do: sinks_text(sinks)
  defp value_word(_resource, {:shared, store}), do: "shared through #{store_text(store)}"
  defp value_word(_resource, :node), do: "one copy per node"
  defp value_word(_resource, :memory), do: "in memory"
  defp value_word(_resource, :static), do: "the config file"
  defp value_word(_resource, :off), do: "off"

  defp store_text({module, url, namespace}) do
    [module |> String.split(".") |> List.last(), url, namespace]
    |> Enum.reject(&is_nil/1)
    |> Enum.join(" · ")
  end

  defp sinks_text([]), do: "none"

  defp sinks_text(sinks) do
    Enum.map_join(sinks, ", ", fn %{type: type, address: address} ->
      [sink_name(type), address] |> Enum.reject(&is_nil/1) |> Enum.join(" ")
    end)
  end

  defp sink_name(:nats), do: "NATS"
  defp sink_name(:kafka), do: "Kafka"
  defp sink_name(:redis), do: "Redis"
  defp sink_name(:other), do: nil

  defp activity_dom_id(row), do: "activity-#{row.node_id}-#{row.seq}-#{row.at_ms}"

  attr :row, :map, required: true

  defp subject(assigns) do
    ~H"""
    <%= cond do %>
      <% is_binary(@row.tenant) and Regex.match?(tenant_pattern(), @row.tenant) -> %>
        <.link navigate={~p"/tenants/#{@row.tenant}"} class="link link-hover font-mono">
          {@row.tenant}
        </.link>
      <% is_binary(@row.resource) -> %>
        <span class="font-mono">{@row.resource}</span>
      <% true -> %>
        —
    <% end %>
    """
  end

  defp tenant_pattern, do: @tenant
end
