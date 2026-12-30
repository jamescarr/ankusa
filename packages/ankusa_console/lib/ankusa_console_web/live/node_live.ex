defmodule AnkusaConsoleWeb.NodeLive do
  @moduledoc """
  `/nodes/:id`, one node: what it is, and three tabs (`?tab=`).

    * **Checks** (the default): every check `/ready` lists, its state, and the
      reason the node gave, in the words of `Ankusa.Health`'s doc;
    * **Queue**: the `/v1/wal` numbers, the queue, dead-letter and quarantine
      gauges, the six series with their numbers, and the 20 busiest tenants;
    * **Config**: the node's `/v1/config` as the node redacts it, read with
      the operator's token when the tab opens, as a tree that folds, with a
      filter (`?q=`) over keys and values.

  The header and the first two tabs come from the node's snapshot
  (`AnkusaConsole.Fleet.snapshot/1`), so the first render already carries
  them, and follow it on `"fleet"`: a `{:fleet, :node, id}` for this node reads
  its snapshot and no other. An unreachable node keeps its last snapshot,
  dimmed, with its age. The config is read through
  `AnkusaConsoleWeb.Refresh`, again when the node's config changed
  (`{:changed, :node_config, id}`) or it answers again after a failed read.
  An id the fleet does not have is the empty state, with a link to the
  overview.
  """
  use AnkusaConsoleWeb, :live_view
  use AnkusaConsoleWeb.Refresh

  alias AnkusaConsole.Api.{Admin, Error}
  alias AnkusaConsole.{Changed, Fleet}
  alias AnkusaConsole.Fleet.Snapshot
  alias AnkusaConsoleWeb.NodeLive.ConfigTree
  alias AnkusaConsoleWeb.Refresh

  @tenant ~r/\A[A-Za-z0-9_-]{1,64}\z/

  # Ankusa.Health's doc: what each check asks, and whether it gates /ready.
  @checks %{
    "store" => {"The node's store takes a synced write.", "Yes"},
    "intake" => {"The intake log is up (wal.type: dual).", "Yes"},
    "sinks" =>
      {"Every sink took its last publish within listener.ready_sink_error_window_ms (wal.type: none).",
       "Yes"},
    "disk" => {"Free disk is above listener.ready_min_free_bytes.", "Yes"},
    "backlog" => {"The oldest due delivery is within queue.max_oldest_due_ms.", "No, a label"},
    "backup" => {"The last backup is newer than backup.max_age_ms.", "With backup.require_fresh"},
    "archive" =>
      {"The archive on the node's own disk has a retention (archive.retention_days).",
       "No, a label"},
    "drain" => {"The node is not being stopped.", "Yes"}
  }

  # Ankusa.Health's doc: why a check is not ok, one code per reason.
  @reasons %{
    "no_space" => "The disk is full.",
    "io_error" => "The disk failed a read or a write.",
    "read_only" => "The store is read-only.",
    "corruption" => "The store found corrupt data.",
    "busy" => "The store is busy.",
    "timeout" => "The store did not answer in time.",
    "not_running" => "The store is closed or reopening.",
    "other" => "The store failed for another reason.",
    "down" => "The intake log is down.",
    "recovering" => "The intake log is recovering.",
    "publish_failed" => "A sink failed its last publish.",
    "below_floor" => "Free disk is below the floor.",
    "unmeasured" => "Free disk could not be measured.",
    "over_threshold" => "The oldest due delivery is older than the threshold.",
    "unavailable" => "The age of the oldest due delivery could not be read.",
    "stale" => "The last backup is older than backup.max_age_ms.",
    "no_retention" => "archive.retention_days is not set, so the archive only grows.",
    "shutting_down" => "The node is being stopped."
  }

  @series [
    {:ingest_committed, "Ingested", "/s"},
    {:ingest_refused, "Refused", "/s"},
    {:delivered_ok, "Delivered", "/s"},
    {:delivered_failed, "Failed deliveries", "/s"},
    {:queue_pending, "Pending", nil},
    {:dlq_rows, "Dead letters", nil}
  ]

  @impl true
  def mount(_params, _session, socket) do
    if connected?(socket) do
      :ok = Fleet.subscribe()
      :ok = Changed.subscribe()
    end

    {:ok,
     assign(socket, id: nil, tab: nil, q: "", node: nil, snapshot: nil, config: nil, tree: nil)}
  end

  @impl true
  def handle_params(params, _uri, socket) do
    %{id: previous_id, tab: previous_tab} = socket.assigns
    id = params["id"]
    tab = tab(params["tab"])

    socket =
      socket
      |> assign(id: id, tab: tab, q: query(params["q"]), page_title: "Node #{id}")
      |> assign_node()

    socket =
      cond do
        tab != :config ->
          assign(socket, config: nil, tree: nil)

        socket.assigns.node && (previous_tab != :config or previous_id != id) ->
          socket |> assign(config: :loading, tree: nil) |> Refresh.now()

        true ->
          assign_tree(socket)
      end

    {:noreply, socket}
  end

  defp query(q) when is_binary(q), do: q
  defp query(_none), do: ""

  defp tab("queue"), do: :queue
  defp tab("config"), do: :config
  defp tab(_checks), do: :checks

  defp assign_node(socket) do
    id = socket.assigns.id

    case Fleet.node(id) do
      nil ->
        assign(socket, node: nil, snapshot: nil)

      node ->
        snapshot = Fleet.snapshot(id) || Snapshot.new(id, System.system_time(:millisecond))
        assign(socket, node: node, snapshot: snapshot)
    end
  end

  defp assign_tree(%{assigns: %{config: {:ok, body}, q: q}} = socket),
    do: assign(socket, :tree, ConfigTree.build(body, q))

  defp assign_tree(socket), do: assign(socket, :tree, nil)

  @impl true
  def handle_info({:fleet, :node, id}, %{assigns: %{id: id, node: node}} = socket)
      when node != nil do
    snapshot = Fleet.snapshot(id) || socket.assigns.snapshot
    socket = assign(socket, :snapshot, snapshot)

    # A read that failed because the node did not answer is tried again once
    # it answers.
    socket =
      case {socket.assigns, snapshot.status} do
        {%{tab: :config, config: {:error, %Error{kind: :unreachable}}}, status}
        when status != :unreachable ->
          Refresh.dirty(socket)

        _other ->
          socket
      end

    {:noreply, socket}
  end

  def handle_info({:fleet, :nodes}, socket) do
    had_node? = socket.assigns.node != nil
    socket = assign_node(socket)

    socket =
      if (socket.assigns.tab == :config and socket.assigns.node) && not had_node?,
        do: socket |> assign(config: :loading, tree: nil) |> Refresh.now(),
        else: socket

    {:noreply, socket}
  end

  def handle_info({:changed, :node_config, key}, %{assigns: %{tab: :config, id: id}} = socket)
      when key in [id, :all],
      do: {:noreply, Refresh.dirty(socket)}

  def handle_info(_message, socket), do: {:noreply, socket}

  @impl true
  def handle_event("filter", %{"q" => q}, socket) do
    query = if String.trim(q) == "", do: [tab: "config"], else: [tab: "config", q: q]
    {:noreply, push_patch(socket, to: ~p"/nodes/#{socket.assigns.id}?#{query}", replace: true)}
  end

  @impl Refresh
  def read(%{assigns: %{tab: :config, node: node, id: id, operator: operator}})
      when node != nil do
    fn ->
      [{_id, result}] = Fleet.read_each([node], &Admin.get_config(&1, operator))
      {id, result}
    end
  end

  def read(%{assigns: %{id: id}}), do: fn -> {id, :skip} end

  @impl Refresh
  def loaded({:ok, {id, result}}, %{assigns: %{tab: :config, id: id}} = socket) do
    case result do
      {:ok, %{body: %{} = body}} ->
        socket |> assign(:config, {:ok, body}) |> assign_tree()

      {:error, %Error{kind: :unauthorized}} ->
        AnkusaConsoleWeb.Auth.token_refused(socket)

      {:error, %Error{} = error} ->
        assign(socket, config: {:error, error}, tree: nil)

      :skip ->
        socket

      _other ->
        assign(socket, config: {:error, "The node's answer is not a config."}, tree: nil)
    end
  end

  def loaded({:exit, _reason}, %{assigns: %{tab: :config}} = socket),
    do: assign(socket, config: {:error, "The config could not be read."}, tree: nil)

  # The operator left the tab, or the page moved to another node, meanwhile.
  def loaded(_result, socket), do: socket

  @impl true
  def render(%{node: nil} = assigns) do
    ~H"""
    <Layouts.app flash={@flash} socket={@socket} current={:overview}>
      <:header>
        <.page_header title={"Node #{@id}"}>Not a node of this fleet.</.page_header>
      </:header>
      <.empty id="node-unknown" icon="hero-server">
        The fleet has no node {@id}. Its nodes come from ANKUSA_CONSOLE_NODES.
        <:action>
          <.link navigate={~p"/"} class="btn btn-sm">Open the overview</.link>
        </:action>
      </.empty>
    </Layouts.app>
    """
  end

  def render(assigns) do
    assigns =
      assign(assigns,
        stale?: assigns.snapshot.status == :unreachable,
        health: assigns.snapshot.health || %{}
      )

    ~H"""
    <Layouts.app flash={@flash} socket={@socket} current={:overview}>
      <:header>
        <.page_header title={"Node #{@id}"}>
          <:meta>
            <.status id="node-status" kind={:node} state={@snapshot.status} />
            <span class="text-base-content/70">
              <%= if @snapshot.checked_at_ms do %>
                answered <.relative_time id="node-checked" at={@snapshot.checked_at_ms} />
              <% else %>
                no answer yet
              <% end %>
            </span>
          </:meta>
          <span data-fact="address" class="font-mono">{address(@node)}</span>
          <span aria-hidden="true">·</span>
          instance <span data-fact="instance" class="font-mono">{@health[:instance] || "—"}</span>
          <span aria-hidden="true">·</span>
          version <span data-fact="version" class="font-mono">{@health[:version] || "—"}</span>
          <span aria-hidden="true">·</span>
          roles <span data-fact="roles">{roles(@health)}</span>
          <:filters>
            <div role="tablist" aria-label="Node" class="tabs tabs-border tabs-sm -mb-2">
              <.link
                :for={{tab, label} <- [checks: "Checks", queue: "Queue", config: "Config"]}
                patch={tab_path(@id, tab)}
                role="tab"
                id={"node-tab-#{tab}"}
                aria-selected={to_string(tab == @tab)}
                class={[
                  "tab",
                  if(tab == @tab, do: "tab-active font-medium", else: "text-base-content/70!")
                ]}
              >
                {label}
              </.link>
            </div>
          </:filters>
        </.page_header>
      </:header>

      <div class="space-y-4">
        <p
          :if={@stale?}
          id="node-stale"
          role="status"
          class="flex items-center gap-2 rounded-box border border-base-300 bg-base-200 px-3 py-2"
        >
          <.icon name="hero-signal-slash" class="size-5 shrink-0 text-error" />
          <span :if={@snapshot.checked_at_ms}>
            {@id} does not answer. This is what it said
            <.relative_time id="node-stale-age" at={@snapshot.checked_at_ms} />
          </span>
          <span :if={!@snapshot.checked_at_ms}>
            {@id} does not answer. It has not answered since the console started.
          </span>
        </p>

        <.error
          :if={@snapshot.last_error && !@stale?}
          id="node-last-error"
          title={"A probe of #{@id} failed"}
          error={@snapshot.last_error}
        />

        <div class={[@stale? && "opacity-60"]}>
          <.checks :if={@tab == :checks} id={@id} snapshot={@snapshot} />
          <.queue :if={@tab == :queue} id={@id} snapshot={@snapshot} />
          <.config :if={@tab == :config} id={@id} config={@config} tree={@tree} q={@q} />
        </div>
      </div>
    </Layouts.app>
    """
  end

  defp tab_path(id, :checks), do: ~p"/nodes/#{id}"
  defp tab_path(id, tab), do: ~p"/nodes/#{id}?#{[tab: tab]}"

  defp address(node) do
    host = if String.contains?(node.host, ":"), do: "[#{node.host}]", else: node.host
    "#{node.scheme}://#{host}:#{node.port}"
  end

  defp roles(%{roles: [_ | _] = roles}), do: Enum.join(roles, ", ")
  defp roles(_health), do: "—"

  ## Checks

  attr :id, :string, required: true
  attr :snapshot, Snapshot, required: true

  defp checks(%{snapshot: %{ready: nil}} = assigns) do
    ~H"""
    <section id="node-checks">
      <.skeleton :if={@snapshot.status == :connecting} shape={:table} rows={4} />
      <.empty :if={@snapshot.status != :connecting} icon="hero-heart">
        {@id} has not answered /ready.
      </.empty>
    </section>
    """
  end

  defp checks(assigns) do
    assigns = assign(assigns, :rows, check_rows(assigns.snapshot.ready))

    ~H"""
    <section id="node-checks" class="space-y-3">
      <p class="text-base-content/70">
        <span class="font-mono">/ready</span>
        answers <span id="node-ready" class="font-medium text-base-content">{ready_word(@snapshot.ready.status)}</span>.
        A check that gates it takes the node out of its load balancer while it fails.
      </p>
      <.data_table id="node-check-rows" rows={@rows} row_id={&"check-#{&1.index}"}>
        <:col :let={row} label="Check">
          <span data-check={row.name} class="font-mono">{row.name}</span>
        </:col>
        <:col :let={row} label="State and reason">
          <div class="flex flex-wrap items-baseline gap-x-3 gap-y-0.5">
            <.status kind={:check} state={row.state} />
            <span :if={row.reason} data-reason={row.reason}>
              <span class="font-mono">{row.reason}</span>
              <span :if={row.sentence} class="text-base-content/70">{row.sentence}</span>
            </span>
          </div>
        </:col>
        <:col :let={row} label="What it checks">
          <span class="text-base-content/70">{row.about || "—"}</span>
        </:col>
        <:col :let={row} label="Gates /ready">{row.gates || "—"}</:col>
        <:empty>
          <.empty icon="hero-heart">This node runs no readiness check.</.empty>
        </:empty>
      </.data_table>
    </section>
    """
  end

  defp check_rows(%{checks: checks, reasons: reasons}) do
    checks
    |> Enum.sort()
    |> Enum.with_index()
    |> Enum.map(fn {{name, state}, index} ->
      {about, gates} = Map.get(@checks, name, {nil, nil})
      reason = Map.get(reasons, name)

      %{
        index: index,
        name: name,
        state: state,
        reason: reason,
        sentence: reason && Map.get(@reasons, reason),
        about: about,
        gates: gates
      }
    end)
  end

  defp ready_word(:ready), do: "ready"
  defp ready_word(:draining), do: "draining (503)"
  defp ready_word(:unavailable), do: "unavailable (503)"

  ## Queue

  attr :id, :string, required: true
  attr :snapshot, Snapshot, required: true

  defp queue(assigns) do
    snapshot = assigns.snapshot

    assigns =
      assign(assigns,
        gauges: snapshot.gauges,
        wal: snapshot.wal,
        rates: snapshot.rates,
        series: for({key, label, unit} <- @series, do: {key, label, unit, snapshot.series[key]}),
        tenants: Enum.with_index(snapshot.top_tenants),
        no_detail?: match?(%{metrics_detail: :none}, snapshot.facts)
      )

    ~H"""
    <section id="node-queue" phx-hook=".Flash" class="space-y-6">
      <div class="grid grid-cols-1 gap-6 lg:grid-cols-3">
        <div class="space-y-2">
          <h2 class="text-lg font-semibold">Queue</h2>
          <p :if={@wal == :disabled} id="node-wal-disabled" class="text-base-content/70">
            This node runs without a disk queue (wal.type: none).
          </p>
          <.kv>
            <:item label="Pending"><.num id="q-pending" value={@gauges[:queue_pending]} /></:item>
            <:item label="Scheduled">
              <.num id="q-scheduled" value={@gauges[:queue_scheduled]} />
            </:item>
            <:item label="In flight"><.num id="q-inflight" value={@gauges[:queue_inflight]} /></:item>
            <:item label="Oldest due">
              <.num id="q-oldest" value={@gauges[:queue_oldest_due_age_seconds]} unit="s" />
            </:item>
            <:item :if={@wal != :disabled} label="Next sequence">
              <.num id="wal-next-seq" value={wal(@wal, :next_seq)} />
            </:item>
            <:item :if={@wal != :disabled} label="Hooks stored">
              <.num id="wal-hooks" value={wal(@wal, :hooks)} />
            </:item>
            <:item :if={@wal != :disabled} label="Deliveries stored">
              <.num id="wal-deliveries" value={wal(@wal, :deliveries)} />
            </:item>
            <:item :if={@wal != :disabled} label="On disk">
              <.num id="wal-disk" value={wal(@wal, :disk_bytes)} bytes />
            </:item>
          </.kv>
        </div>

        <div class="space-y-2">
          <h2 class="text-lg font-semibold">Dead letters</h2>
          <.kv>
            <:item label="Rows"><.num id="dlq-rows" value={@gauges[:dlq_rows]} /></:item>
            <:item label="Size"><.num id="dlq-bytes" value={@gauges[:dlq_bytes]} bytes /></:item>
            <:item label="Dead-lettered">
              <.num id="dlq-rate" value={@rates[:dead_lettered]} unit="/s" />
            </:item>
          </.kv>
          <.link navigate={~p"/dlq?#{[node: @id]}"} class="link link-hover text-sm">
            Open {@id}'s dead letters
          </.link>
        </div>

        <div class="space-y-2">
          <h2 class="text-lg font-semibold">Quarantine pen</h2>
          <.kv>
            <:item label="Entries">
              <.num id="pen-entries" value={@gauges[:quarantine_entries]} />
            </:item>
            <:item label="Size">
              <span id="pen-bytes" data-flash class="font-mono">
                {bytes_shown(@gauges[:quarantine_bytes])}
                <span class="text-base-content/70">
                  of {bytes_shown(@gauges[:quarantine_max_bytes])}
                </span>
              </span>
            </:item>
            <:item label="Held hooks">
              <.num id="pen-held-hooks" value={@gauges[:quarantine_held_hooks]} />
            </:item>
            <:item label="Held tenants">
              <.num id="pen-held-tenants" value={@gauges[:quarantine_held_tenants]} />
            </:item>
          </.kv>
          <.link navigate={~p"/quarantine?#{[node: @id]}"} class="link link-hover text-sm">
            Open {@id}'s quarantine pen
          </.link>
        </div>
      </div>

      <div class="space-y-2">
        <h2 class="text-lg font-semibold">Rates</h2>
        <p class="text-sm text-base-content/70">
          The last 120 samples, one every 15 s, oldest first.
        </p>
        <.kv>
          <:item :for={{key, label, unit, values} <- @series} label={label}>
            <span id={"series-#{key}"} data-series={key} data-flash>
              <%= if values do %>
                <.sparkline
                  values={values}
                  label={label}
                  unit={unit}
                  value={count(List.last(values))}
                />
              <% else %>
                <span class="text-base-content/70">No sample yet.</span>
              <% end %>
            </span>
          </:item>
        </.kv>
      </div>

      <div class="space-y-2">
        <h2 class="text-lg font-semibold">Busiest tenants</h2>
        <.data_table
          id="node-tenants"
          rows={@tenants}
          row_id={fn {_tenant, i} -> "node-tenant-#{i}" end}
          row_item={&elem(&1, 0)}
        >
          <:col :let={tenant} label="Tenant">
            <.link
              :if={tenant_link?(tenant.tenant)}
              navigate={~p"/tenants/#{tenant.tenant}"}
              class="link link-hover font-mono"
            >
              {tenant.tenant}
            </.link>
            <span :if={!tenant_link?(tenant.tenant)} class="font-mono">{tenant.tenant}</span>
          </:col>
          <:col :let={tenant} label="Pending" numeric>{count(tenant.pending)}</:col>
          <:col :let={tenant} label="In flight" numeric>{count(tenant.inflight)}</:col>
          <:col :let={tenant} label="Ingest /s" numeric>{count(tenant.ingest_rate)}</:col>
          <:empty>
            <.empty icon="hero-user-group">
              <%= if @no_detail? do %>
                This node's metrics carry no tenant (metrics.detail: none).
              <% else %>
                No tenant is busy on this node.
              <% end %>
            </.empty>
          </:empty>
        </.data_table>
      </div>
    </section>
    <script :type={Phoenix.LiveView.ColocatedHook} name=".Flash">
      // A number that changed under the operator's eyes flashes once
      // (DESIGN.md, "Feedback and motion"); nothing flashes on load.
      const texts = root => {
        const seen = new Map()
        root.querySelectorAll("[data-flash]").forEach(el => seen.set(el.id, el.textContent.trim()))
        return seen
      }

      export default {
        mounted() {
          this.seen = texts(this.el)
          this.observer = new MutationObserver(() => {
            const now = texts(this.el)
            now.forEach((text, id) => {
              if (!this.seen.has(id) || this.seen.get(id) === text) return
              const el = document.getElementById(id)
              el.classList.remove("value-changed")
              void el.offsetWidth
              el.classList.add("value-changed")
            })
            this.seen = now
          })
          this.observer.observe(this.el, {childList: true, subtree: true, characterData: true})
        },
        destroyed() {
          this.observer.disconnect()
        },
      }
    </script>
    """
  end

  attr :id, :string, required: true
  attr :value, :any, required: true
  attr :unit, :string, default: nil
  attr :bytes, :boolean, default: false

  defp num(assigns) do
    ~H"""
    <span id={@id} data-flash class="font-mono">
      <%= if @bytes do %>
        {bytes_shown(@value)}
      <% else %>
        {count(@value)}<span :if={@unit && is_number(@value)} class="text-base-content/70">{" #{@unit}"}</span>
      <% end %>
    </span>
    """
  end

  defp wal(%{} = wal, key), do: Map.get(wal, key)
  defp wal(_none, _key), do: nil

  # A count from a gauge, which a node may write as a float.
  defp count(value) when is_float(value) and value == trunc(value), do: number(trunc(value))
  defp count(value) when is_number(value), do: number(value)
  defp count(_value), do: "—"

  defp bytes_shown(value) when is_number(value) and value >= 0, do: bytes(round(value))
  defp bytes_shown(_value), do: "—"

  defp tenant_link?(tenant), do: is_binary(tenant) and Regex.match?(@tenant, tenant)

  ## Config

  attr :id, :string, required: true
  attr :config, :any, required: true
  attr :tree, :any, required: true
  attr :q, :string, required: true

  defp config(%{config: {:error, _error}} = assigns) do
    ~H"""
    <section id="node-config">
      <.error
        id="node-config-error"
        title={"Could not read #{@id}'s config"}
        error={elem(@config, 1)}
        retry="refresh"
      />
    </section>
    """
  end

  defp config(%{tree: nil} = assigns) do
    ~H"""
    <section id="node-config"><.skeleton shape={:kv} rows={8} /></section>
    """
  end

  defp config(assigns) do
    assigns = assign(assigns, :filtered, String.trim(assigns.q) != "")

    ~H"""
    <section id="node-config" class="space-y-3">
      <.filter_bar
        id="node-config-filter"
        phx-change="filter"
        phx-submit="filter"
        clear={@filtered && ~p"/nodes/#{@id}?#{[tab: "config"]}"}
      >
        <label class="input input-sm w-full sm:w-80">
          <.icon name="hero-magnifying-glass-micro" class="size-4 text-base-content/70" />
          <span class="sr-only">Filter keys and values</span>
          <input
            id="node-config-q"
            type="search"
            name="q"
            value={@q}
            placeholder="Filter keys and values"
            phx-debounce="150"
            autocomplete="off"
            class="grow"
          />
        </label>
      </.filter_bar>

      <p id="node-config-count" class="text-sm text-base-content/70">
        <%= if @filtered do %>
          {count(@tree.matched)} of {count(@tree.leaves)} values match.
        <% else %>
          {count(@tree.leaves)} values as node {@id} redacts them, read with your token.
        <% end %>
        <span :if={@tree.truncated}>Showing the first 2 000 entries; filter to narrow.</span>
      </p>

      <div :if={@tree.entries != []} id="node-config-tree" class="text-sm">
        <ConfigTree.tree entries={@tree.entries} filtered={@filtered} />
      </div>
      <.empty :if={@tree.entries == []} id="node-config-none" icon="hero-magnifying-glass">
        No key or value contains “{@q}”.
      </.empty>
    </section>
    """
  end
end
