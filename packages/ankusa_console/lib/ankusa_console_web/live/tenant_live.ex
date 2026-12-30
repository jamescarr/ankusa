defmodule AnkusaConsoleWeb.TenantLive do
  @moduledoc """
  `/tenants/:tenant`: one tenant on every edge node.

  The header names the tenant, says whether it is Active or Suspended (and
  how), the state of its quota, and whether the nodes agree on its limit
  (and on its suspension, when they do not). `?tab=` picks what is below it:

    * `overview` (the default): a row per edge node with the limit in force
      and where it comes from, the quota's count and window, the queue, the
      held hooks beside the tenant's share, and the suspension; the totals a
      fleet adds up (`AnkusaConsole.Tenants.Usage`); links to the tenant's
      held hooks and dead letters;
    * `limit`, `suspension`, `routes`, `sources`: `TenantLive.LimitComponent`,
      `SuspensionComponent`, `RoutesComponent` and `SourcesComponent`, each a
      live component given `tenant`, `operator` (the credential every request
      it makes is sent under) and `usage` (the last `Usage` read, `nil` while
      the first one runs);
    * `activity`: each node's newest 50 audit rows of this tenant, merged by
      time, read when the tab opens.

  The usage is read once connected (`AnkusaConsoleWeb.Refresh`) and again,
  calmly, on `{:changed, :tenant, tenant}`, on `{:changed, :tenant, :all}`, and
  when a node's status or the fleet's membership changes. A value that
  changed between two reads flashes once. A node that refuses the operator's
  token ends the session (`AnkusaConsoleWeb.Auth.token_refused/1`).
  """
  use AnkusaConsoleWeb, :live_view
  use AnkusaConsoleWeb.Refresh

  alias AnkusaConsole.{Activity, Api, Changed, Fleet}
  alias AnkusaConsole.Api.{Admin, Error}
  alias AnkusaConsole.Tenants.Usage
  alias AnkusaConsoleWeb.Refresh

  alias AnkusaConsoleWeb.TenantLive.{
    LimitComponent,
    RoutesComponent,
    SourcesComponent,
    SuspensionComponent
  }

  @tabs [
    {"overview", "Overview"},
    {"limit", "Limit"},
    {"suspension", "Suspension"},
    {"routes", "Routes"},
    {"sources", "Sources"},
    {"activity", "Activity"}
  ]
  @tab_names Enum.map(@tabs, &elem(&1, 0))

  @activity_per_node 50
  @activity_max 200

  @impl true
  def mount(_params, _session, socket) do
    if connected?(socket) do
      :ok = Changed.subscribe()
      :ok = Fleet.subscribe()
    end

    {:ok,
     assign(socket,
       tenant: nil,
       valid?: false,
       tab: "overview",
       tabs: @tabs,
       usage: nil,
       error: nil,
       changed: MapSet.new(),
       load: 0,
       statuses: Fleet.statuses(),
       activity: nil,
       activity_changed: false
     )}
  end

  @impl true
  def handle_params(params, _uri, socket) do
    tenant = params["tenant"]
    tab = if params["tab"] in @tab_names, do: params["tab"], else: "overview"
    opened? = tenant != socket.assigns.tenant or tab != socket.assigns.tab

    socket =
      socket
      |> assign(:tab, tab)
      |> then(&if(tenant != &1.assigns.tenant, do: open(&1, tenant), else: &1))

    socket =
      if tab == "activity" and opened? and socket.assigns.valid? and connected?(socket),
        do: read_activity(socket),
        else: socket

    {:noreply, socket}
  end

  defp open(socket, tenant) do
    valid? = Api.identity?(tenant)

    socket =
      assign(socket,
        tenant: tenant,
        valid?: valid?,
        page_title: tenant,
        usage: nil,
        error: nil,
        changed: MapSet.new(),
        activity: nil,
        activity_changed: false
      )

    if valid?, do: Refresh.now(socket), else: socket
  end

  @impl Refresh
  def read(socket) do
    %{operator: operator, tenant: tenant} = socket.assigns
    fn -> Usage.read(operator, tenant) end
  end

  @impl Refresh
  def loaded({:ok, {:ok, %Usage{tenant: tenant} = usage}}, %{assigns: %{tenant: tenant}} = socket) do
    if refused?(usage.nodes) do
      AnkusaConsoleWeb.Auth.token_refused(socket)
    else
      assign(socket,
        usage: usage,
        error: nil,
        changed: Usage.changed(socket.assigns.usage, usage),
        load: socket.assigns.load + 1
      )
    end
  end

  # A read of the tenant the page showed before the operator opened another.
  def loaded({:ok, {:ok, %Usage{}}}, socket), do: socket
  def loaded({:ok, {:error, %Error{} = error}}, socket), do: assign(socket, :error, error)

  def loaded({:exit, _reason}, socket),
    do: assign(socket, :error, "The console could not read this tenant.")

  defp refused?(results),
    do: Enum.any?(results, &match?({_id, {:error, %Error{kind: :unauthorized}}}, &1))

  @impl true
  def handle_info({:changed, :tenant, key}, %{assigns: %{tenant: tenant}} = socket)
      when key == tenant or key == :all do
    socket = if socket.assigns.valid?, do: Refresh.dirty(socket), else: socket
    {:noreply, assign(socket, :activity_changed, socket.assigns.activity != nil)}
  end

  def handle_info({:fleet, :node, id}, socket) do
    status =
      case Fleet.snapshot(id) do
        nil -> nil
        snapshot -> snapshot.status
      end

    if status == Map.get(socket.assigns.statuses, id) do
      {:noreply, socket}
    else
      socket = update(socket, :statuses, &Map.put(&1, id, status))
      {:noreply, if(socket.assigns.valid?, do: Refresh.dirty(socket), else: socket)}
    end
  end

  def handle_info({:fleet, :nodes}, socket) do
    socket = assign(socket, :statuses, Fleet.statuses())
    {:noreply, if(socket.assigns.valid?, do: Refresh.dirty(socket), else: socket)}
  end

  def handle_info(_message, socket), do: {:noreply, socket}

  @impl true
  def handle_event("reload-activity", _params, socket), do: {:noreply, read_activity(socket)}

  # ── the activity tab ────────────────────────────────────────────────────────

  defp read_activity(socket) do
    %{operator: operator, tenant: tenant} = socket.assigns

    socket
    |> assign(activity_changed: false)
    |> start_async(:activity, fn ->
      results =
        Fleet.read_each(
          Fleet.nodes(),
          &Admin.list_audit(&1, operator, tenant: tenant, limit: @activity_per_node)
        )

      {tenant, results}
    end)
  end

  @impl true
  def handle_async(:activity, {:ok, {tenant, results}}, %{assigns: %{tenant: tenant}} = socket) do
    if refused?(results) do
      {:noreply, AnkusaConsoleWeb.Auth.token_refused(socket)}
    else
      {:noreply, assign(socket, :activity, activity(results))}
    end
  end

  def handle_async(:activity, {:ok, _other_tenant}, socket), do: {:noreply, socket}

  def handle_async(:activity, {:exit, _reason}, socket) do
    {:noreply,
     assign(socket, :activity, %{
       rows: [],
       failed: [],
       asked: 0,
       error: "The console could not read this tenant's activity."
     })}
  end

  defp activity(results) do
    rows =
      for {id, {:ok, %{body: %{"entries" => entries}}}} <- results,
          is_list(entries),
          entry <- entries,
          {:ok, row} <- [Activity.Row.from_json(id, entry)],
          do: row

    %{
      rows: rows |> Enum.sort_by(&Activity.Row.key/1, :desc) |> Enum.take(@activity_max),
      failed: for({id, {:error, error}} <- results, do: {id, error}),
      asked: length(results),
      error: nil
    }
  end

  # ── render ──────────────────────────────────────────────────────────────────

  @impl true
  def render(assigns) do
    ~H"""
    <Layouts.app flash={@flash} socket={@socket} current={:tenants}>
      <:header>
        <.page_header title={@tenant}>
          <:meta :if={@usage}>
            <.header_status
              id="tenant-state"
              changed={MapSet.member?(@changed, :state)}
              load={@load}
            >
              <.status kind={:tenant} state={Usage.state(@usage)} />
            </.header_status>
            <.header_status
              :if={@usage.totals.quota}
              id="tenant-quota"
              label="Quota"
              changed={MapSet.member?(@changed, :quota_state)}
              load={@load}
            >
              <.status kind={:quota} state={@usage.totals.quota.state} />
            </.header_status>
            <.header_status
              id="tenant-limit"
              label="Limit"
              changed={MapSet.member?(@changed, :limit)}
              load={@load}
            >
              <.status kind={:convergence} state={@usage.limit.status} />
            </.header_status>
            <.header_status
              :if={@usage.suspension.status == :drifted}
              id="tenant-suspension"
              label="Suspension"
              changed={MapSet.member?(@changed, :suspension)}
              load={@load}
            >
              <.status kind={:convergence} state={:drifted} />
            </.header_status>
          </:meta>
          <.link navigate={~p"/tenants"} class="link link-hover">Tenants</.link>
          <span :if={@usage}> · {reach(@usage)}</span>
        </.page_header>
      </:header>

      <.empty :if={!@valid?} id="tenant-invalid" icon="hero-user-group">
        A tenant id is 1 to 64 letters, digits, <code>_</code>
        or <code>-</code>; this one cannot name a tenant.
        <:action>
          <.link navigate={~p"/tenants"} class="btn btn-sm">Open Tenants</.link>
        </:action>
      </.empty>

      <div :if={@valid?} class="space-y-5">
        <nav aria-label="Tenant" class="tabs tabs-border">
          <.link
            :for={{name, label} <- @tabs}
            id={"tab-#{name}"}
            patch={tab_path(@tenant, name)}
            aria-current={name == @tab && "page"}
            class={["tab", name == @tab && "tab-active"]}
          >
            {label}
          </.link>
        </nav>

        <.overview
          :if={@tab == "overview"}
          tenant={@tenant}
          usage={@usage}
          error={@error}
          changed={@changed}
          load={@load}
        />

        <.live_component
          :if={@tab == "limit"}
          module={LimitComponent}
          id="tenant-limit-editor"
          tenant={@tenant}
          operator={@operator}
          usage={@usage}
        />
        <.live_component
          :if={@tab == "suspension"}
          module={SuspensionComponent}
          id="tenant-suspension-editor"
          tenant={@tenant}
          operator={@operator}
          usage={@usage}
        />
        <.live_component
          :if={@tab == "routes"}
          module={RoutesComponent}
          id="tenant-routes"
          tenant={@tenant}
          operator={@operator}
          usage={@usage}
        />
        <.live_component
          :if={@tab == "sources"}
          module={SourcesComponent}
          id="tenant-sources"
          tenant={@tenant}
          operator={@operator}
          usage={@usage}
        />

        <.activity_tab
          :if={@tab == "activity"}
          activity={@activity}
          changed={@activity_changed}
        />
      </div>
    </Layouts.app>
    """
  end

  defp tab_path(tenant, "overview"), do: ~p"/tenants/#{tenant}"
  defp tab_path(tenant, tab), do: ~p"/tenants/#{tenant}?#{[tab: tab]}"

  defp reach(usage) do
    total = length(usage.nodes)
    answered = Usage.answered(usage)

    cond do
      total == 0 -> "No edge node"
      answered == total -> "On #{plural(total, "edge node")}"
      true -> "#{answered} of #{plural(total, "node")} answered"
    end
  end

  attr :id, :string, required: true
  attr :label, :string, default: nil
  attr :changed, :boolean, required: true
  attr :load, :integer, required: true
  slot :inner_block, required: true

  # One part of the header, flashed once when it changed since the last read
  # (a new id makes it a new element, so the animation runs again).
  defp header_status(assigns) do
    ~H"""
    <span
      id={if @changed, do: "#{@id}-#{@load}", else: @id}
      data-part={@id}
      class={["inline-flex items-center gap-1.5 rounded-field px-1", @changed && "value-changed"]}
    >
      <span :if={@label} class="text-base-content/70">{@label}</span>
      {render_slot(@inner_block)}
    </span>
    """
  end

  @doc """
  The overview tab: the totals, the links to the tenant's held hooks and dead
  letters, and a row per edge node; the skeleton while the first read runs,
  the error when it failed.
  """
  attr :tenant, :string, required: true
  attr :usage, Usage, default: nil
  attr :error, :any, default: nil
  attr :changed, :any, default: MapSet.new()
  attr :load, :integer, default: 0

  def overview(assigns) do
    ~H"""
    <div id="tenant-overview" class="space-y-5">
      <.error
        :if={@error}
        id="tenant-error"
        title="This tenant could not be read"
        error={@error}
        retry="refresh"
      />

      <.skeleton :if={!@error && !@usage} id="tenant-loading" shape={:table} rows={2} />

      <.empty :if={!@error && @usage && @usage.nodes == []} id="tenant-no-nodes">
        No node of this fleet runs the edge role, so no node has usage for a tenant.
      </.empty>

      <%= if !@error && @usage && @usage.nodes != [] do %>
        <.partial_banner
          :if={Usage.missing(@usage) != []}
          id="tenant-partial"
          answered={Usage.answered(@usage)}
          total={length(@usage.nodes)}
          missing={Usage.missing(@usage)}
        />

        <div class="flex flex-wrap items-stretch gap-3">
          <.stat id="tenant-held" label="Held hooks" value={@usage.totals.held.hooks}>
            {UI.bytes(@usage.totals.held.bytes)}, added up over the nodes
          </.stat>
          <.stat
            :if={@usage.totals.quota && @usage.totals.quota.hooks_used}
            id="tenant-quota-hooks"
            label="Quota: hooks used"
            value={@usage.totals.quota.hooks_used}
          >
            {count_words(@usage.totals.quota)}
          </.stat>
          <.stat
            :if={@usage.totals.quota && @usage.totals.quota.bytes_used}
            id="tenant-quota-bytes"
            label="Quota: bytes used"
            value={UI.bytes(@usage.totals.quota.bytes_used)}
          >
            {count_words(@usage.totals.quota)}
          </.stat>
        </div>

        <div class="flex flex-wrap gap-x-5 gap-y-1 text-sm">
          <.link
            id="tenant-held-link"
            navigate={~p"/quarantine?#{[class: "policy", tenant: @tenant]}"}
            class="link link-hover inline-flex items-center gap-1.5"
          >
            <.icon name="hero-shield-exclamation-micro" class="size-4" /> Held hooks in Quarantine
          </.link>
          <.link
            id="tenant-dlq-link"
            navigate={~p"/dlq?#{[tenant: @tenant]}"}
            class="link link-hover inline-flex items-center gap-1.5"
          >
            <.icon name="hero-archive-box-x-mark-micro" class="size-4" /> Dead letters
          </.link>
        </div>

        <.data_table id="tenant-nodes" rows={@usage.nodes} row_id={&"tenant-node-#{elem(&1, 0)}"}>
          <:col :let={{id, _answer}} label="Node">
            <.link navigate={~p"/nodes/#{id}"} class="link link-hover font-mono">{id}</.link>
          </:col>
          <:col :let={{id, answer}} label="Limit">
            <.cell node={id} field={:limit} changed={@changed} load={@load}>
              <%= case answer do %>
                <% {:ok, body} -> %>
                  <.limit_cell limit={body["limit"]} />
                <% {:error, error} -> %>
                  <span class="inline-flex items-center gap-1.5">
                    <.icon name="hero-exclamation-circle-micro" class="size-4 text-error" />
                    {Error.message(error)}
                  </span>
              <% end %>
            </.cell>
          </:col>
          <:col :let={{id, answer}} label="Quota">
            <.cell node={id} field={:quota} changed={@changed} load={@load}>
              <.quota_cell :if={match?({:ok, _}, answer)} quota={elem(answer, 1)["quota"]} />
              <span :if={!match?({:ok, _}, answer)}>—</span>
            </.cell>
          </:col>
          <:col :let={{id, answer}} label="Queue" numeric>
            <.cell node={id} field={:queue} changed={@changed} load={@load}>
              {queue(answer)}
            </.cell>
          </:col>
          <:col :let={{id, answer}} label="Held">
            <.cell node={id} field={:held} changed={@changed} load={@load}>
              <.held_cell :if={match?({:ok, _}, answer)} held={elem(answer, 1)["held"]} />
              <span :if={!match?({:ok, _}, answer)}>—</span>
            </.cell>
          </:col>
          <:col :let={{id, answer}} label="Suspension">
            <.cell node={id} field={:suspension} changed={@changed} load={@load}>
              <.suspension_cell
                :if={match?({:ok, _}, answer)}
                id={"tenant-node-#{id}-since"}
                suspension={elem(answer, 1)["suspension"]}
              />
              <span :if={!match?({:ok, _}, answer)}>—</span>
            </.cell>
          </:col>
        </.data_table>
      <% end %>
    </div>
    """
  end

  defp count_words(%{scope: :fleet, fleet_unread: true}),
    do: "no node could read the fleet's count; the largest of their own"

  defp count_words(%{scope: :fleet, degraded: []}), do: "the fleet's count"

  defp count_words(%{scope: :fleet, degraded: degraded}),
    do: "the fleet's count; #{Enum.join(degraded, ", ")} shows its own"

  defp count_words(%{scope: :node}), do: "added up over the nodes"

  defp queue({:ok, %{"queue" => %{"hooks" => hooks}}}) when is_integer(hooks),
    do: UI.number(hooks)

  defp queue(_answer), do: "—"

  attr :node, :string, required: true
  attr :field, :atom, required: true
  attr :changed, :any, required: true
  attr :load, :integer, required: true
  slot :inner_block, required: true

  defp cell(assigns) do
    assigns =
      assign(assigns, :flash?, MapSet.member?(assigns.changed, {assigns.node, assigns.field}))

    ~H"""
    <div
      id={"tenant-node-#{@node}-#{@field}" <> if(@flash?, do: "-#{@load}", else: "")}
      class={["-mx-1 rounded-field px-1", @flash? && "value-changed"]}
    >
      {render_slot(@inner_block)}
    </div>
    """
  end

  attr :limit, :map, required: true

  defp limit_cell(assigns) do
    ~H"""
    <div class="flex flex-col">
      <span data-source={@limit["source"]}>{source_word(@limit["source"])}</span>
      <span :if={@limit["rate"]} class="font-mono text-sm text-base-content/70">
        {UI.number(@limit["rate"])}/s, burst {UI.number(@limit["burst"])}
      </span>
    </div>
    """
  end

  @doc "Where a node's limit for a tenant comes from, in words."
  @spec source_word(String.t() | nil) :: String.t()
  def source_word("override"), do: "Override"
  def source_word("config"), do: "Config file"
  def source_word("default"), do: "Default"
  def source_word("none"), do: "None (unlimited)"
  def source_word(other), do: to_string(other)

  attr :quota, :map, default: nil

  defp quota_cell(%{quota: nil} = assigns) do
    ~H"""
    <span class="text-base-content/70">No quota</span>
    """
  end

  defp quota_cell(assigns) do
    ~H"""
    <div class="flex flex-col gap-0.5">
      <.status kind={:quota} state={@quota["state"]} />
      <span :if={@quota["hooks"]} class="font-mono text-sm">
        {UI.number(@quota["hooks"]["used"])} of {UI.number(@quota["hooks"]["limit"])} hooks
      </span>
      <span :if={@quota["bytes"]} class="font-mono text-sm">
        {UI.bytes(@quota["bytes"]["used"])} of {UI.bytes(@quota["bytes"]["limit"])}
      </span>
      <span class="text-sm text-base-content/70">{window(@quota)}</span>
    </div>
    """
  end

  defp window(%{"period" => "manual"}), do: "Until reset"

  defp window(%{"period" => period, "resets_at" => resets_at}) when is_binary(resets_at) do
    case DateTime.from_iso8601(resets_at) do
      {:ok, at, _offset} ->
        "#{period_word(period)}, resets #{Calendar.strftime(at, "%Y-%m-%d %H:%M UTC")}"

      {:error, _reason} ->
        period_word(period)
    end
  end

  defp window(%{"period" => period}), do: period_word(period)

  defp period_word("day"), do: "Per UTC day"
  defp period_word("month"), do: "Per UTC month"
  defp period_word(other), do: to_string(other)

  attr :held, :map, required: true

  defp held_cell(assigns) do
    ~H"""
    <div class="flex flex-col">
      <span class="font-mono">{of(@held["hooks"], @held["max_hooks"], &UI.number/1)}</span>
      <span class="font-mono text-sm text-base-content/70">
        {of(@held["bytes"], @held["max_bytes"], &UI.bytes/1)}
      </span>
    </div>
    """
  end

  # "3 of 100": a count beside its share, or the count alone without one.
  defp of(value, nil, format), do: format.(value)
  defp of(value, max, format), do: "#{format.(value)} of #{format.(max)}"

  attr :id, :string, required: true
  attr :suspension, :map, default: nil

  defp suspension_cell(%{suspension: nil} = assigns) do
    ~H"""
    <span class="text-base-content/70">—</span>
    """
  end

  defp suspension_cell(assigns) do
    ~H"""
    <div class="flex flex-col gap-0.5">
      <.status kind={:tenant} state={{:suspended, @suspension["mode"]}} />
      <span :if={@suspension["reason"]} class="text-sm">{@suspension["reason"]}</span>
      <span :if={@suspension["since"]} class="text-sm text-base-content/70">
        since <.relative_time id={@id} at={@suspension["since"]} />
      </span>
    </div>
    """
  end

  attr :activity, :map, default: nil
  attr :changed, :boolean, default: false

  defp activity_tab(assigns) do
    assigns = assign(assigns, :per_node, @activity_per_node)

    ~H"""
    <div id="tenant-activity" class="space-y-4">
      <p class="text-base-content/70">
        Changes to this tenant, newest first: the newest {@per_node} on each node, among each node's newest 10 000 audit rows.
      </p>

      <.changed_banner :if={@changed} id="tenant-activity-changed" on_reload="reload-activity" />

      <.skeleton :if={!@activity} id="tenant-activity-loading" shape={:table} rows={4} />

      <.error
        :if={@activity && @activity.error}
        id="tenant-activity-error"
        title="This tenant's activity could not be read"
        error={@activity.error}
        retry="reload-activity"
      />

      <%= if @activity && !@activity.error do %>
        <.partial_banner
          :if={@activity.failed != []}
          id="tenant-activity-partial"
          answered={@activity.asked - length(@activity.failed)}
          total={@activity.asked}
          missing={Enum.map(@activity.failed, &elem(&1, 0))}
        />

        <.data_table
          id="tenant-activity-rows"
          rows={@activity.rows}
          row_id={&"tenant-activity-#{&1.node_id}-#{&1.seq}"}
        >
          <:col :let={row} label="When">
            <.relative_time id={"tenant-activity-at-#{row.node_id}-#{row.seq}"} at={row.at_ms} />
          </:col>
          <:col :let={row} label="Action"><span class="font-mono">{row.action}</span></:col>
          <:col :let={row} label="Node">
            <span class="font-mono">{row.node_id}</span>
          </:col>
          <:col :let={row} label="Actor"><span class="font-mono">{row.actor || "—"}</span></:col>
          <:col :let={row} label="Result">{row.result || "—"}</:col>
          <:empty>
            <.empty>No change to this tenant is among the nodes' newest audit rows.</.empty>
          </:empty>
        </.data_table>
      <% end %>
    </div>
    """
  end

  defp plural(1, noun), do: "1 #{noun}"
  defp plural(n, noun), do: "#{n} #{noun}s"
end
