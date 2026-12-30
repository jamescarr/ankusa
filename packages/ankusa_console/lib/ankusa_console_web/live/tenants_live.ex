defmodule AnkusaConsoleWeb.TenantsLive do
  @moduledoc """
  `/tenants`: open a tenant by id, and the lists of tenants the nodes can give
  (`AnkusaConsole.Tenants.Directory`). No endpoint lists a fleet's tenants or
  its suspensions, and the page says so.

    * Custom limits: a page of the tenants with a limit of their own, each with
      whether the nodes agree; `?cursor=<tenant>` is the page after that
      tenant. It reads again when a tenant changed, unless it is paged, when
      it says the list changed.
    * Busiest now: the snapshots' busiest tenants, merged; it follows the
      `"fleet"` topic and reads no node.
    * Suspended: recent suspensions from the nodes' audit trails, read only
      when the section is opened (`?suspended=1`) or read again on request,
      never on a change; beside each node's own count of suspended tenants.
  """
  use AnkusaConsoleWeb, :live_view
  use AnkusaConsoleWeb.Refresh

  alias AnkusaConsole.Api.Error
  alias AnkusaConsole.{Changed, Fleet}
  alias AnkusaConsole.Tenants.Directory
  alias AnkusaConsoleWeb.{Auth, Refresh}

  @impl true
  def mount(_params, _session, socket) do
    if connected?(socket) do
      Fleet.subscribe()
      Changed.subscribe()
    end

    nodes = Map.new(Fleet.snapshots(), &{&1.node_id, node_info(&1)})

    {:ok,
     socket
     |> assign(
       page_title: "Tenants",
       cursor: :unset,
       limits: nil,
       suspended_open: false,
       suspended: nil,
       open_value: "",
       open_error: nil,
       nodes: nodes,
       busiest: busiest_of(nodes)
     )
     |> stream_configure(:limits, dom_id: &"limit-#{&1.tenant}")
     |> stream(:limits, [])}
  end

  @impl true
  def handle_params(params, _uri, socket) do
    cursor = if params["cursor"] in [nil, ""], do: nil, else: params["cursor"]
    open? = params["suspended"] == "1"

    socket =
      if cursor == socket.assigns.cursor do
        socket
      else
        socket
        |> assign(cursor: cursor, limits: nil)
        |> Refresh.hold(cursor != nil)
        |> Refresh.now()
      end

    {:noreply, toggle_suspended(socket, socket.assigns.suspended_open, open?)}
  end

  defp toggle_suspended(socket, was_open, open) when was_open == open, do: socket

  defp toggle_suspended(socket, false, true),
    do: socket |> assign(suspended_open: true) |> read_suspended()

  defp toggle_suspended(socket, true, false) do
    socket =
      if socket.assigns.suspended == :loading, do: cancel_async(socket, :suspended), else: socket

    assign(socket, suspended_open: false, suspended: nil)
  end

  defp read_suspended(socket) do
    if connected?(socket) do
      credential = socket.assigns.operator

      socket
      |> assign(:suspended, :loading)
      |> start_async(:suspended, fn -> Directory.recent_suspensions(credential) end)
    else
      assign(socket, :suspended, :loading)
    end
  end

  # ── reads ──────────────────────────────────────────────────────────────────

  @impl Refresh
  def read(socket) do
    credential = socket.assigns.operator
    cursor = socket.assigns.cursor
    fn -> Directory.limits_page(credential, cursor) end
  end

  @impl Refresh
  def loaded({:ok, {:ok, page}}, socket) do
    if refused?(page.failed) do
      Auth.token_refused(socket)
    else
      socket
      |> assign(:limits, {:ok, Map.delete(page, :entries)})
      |> stream(:limits, page.entries, reset: true)
    end
  end

  def loaded({:ok, {:error, error}}, socket), do: assign(socket, :limits, {:error, error})

  def loaded({:exit, _reason}, socket),
    do: assign(socket, :limits, {:error, "The console could not read the limits."})

  @impl true
  def handle_async(:suspended, {:ok, result}, socket) do
    if refused?(result.failed),
      do: {:noreply, Auth.token_refused(socket)},
      else: {:noreply, assign(socket, :suspended, {:ok, result})}
  end

  def handle_async(:suspended, {:exit, _reason}, socket),
    do:
      {:noreply,
       assign(socket, :suspended, {:error, "The console could not read the audit trails."})}

  defp refused?(failed), do: Enum.any?(failed, &match?({_id, %Error{kind: :unauthorized}}, &1))

  # ── messages ───────────────────────────────────────────────────────────────

  @impl true
  def handle_info({:changed, :tenant, _key}, socket), do: {:noreply, Refresh.dirty(socket)}
  def handle_info({:changed, _kind, _key}, socket), do: {:noreply, socket}

  def handle_info({:fleet, :node, id}, socket) do
    nodes =
      case Fleet.snapshot(id) do
        nil -> Map.delete(socket.assigns.nodes, id)
        snapshot -> Map.put(socket.assigns.nodes, id, node_info(snapshot))
      end

    {:noreply, assign(socket, nodes: nodes, busiest: busiest_of(nodes))}
  end

  def handle_info({:fleet, :nodes}, socket) do
    nodes = Map.new(Fleet.snapshots(), &{&1.node_id, node_info(&1)})
    {:noreply, socket |> assign(nodes: nodes, busiest: busiest_of(nodes)) |> Refresh.dirty()}
  end

  defp node_info(snapshot) do
    %{
      top: snapshot.top_tenants,
      suspended: Map.get(snapshot.gauges, :tenants_suspended),
      detail: snapshot.facts && snapshot.facts.metrics_detail
    }
  end

  defp busiest_of(nodes), do: Directory.merge_busiest(for {id, info} <- nodes, do: {id, info.top})

  # ── events ─────────────────────────────────────────────────────────────────

  @impl true
  def handle_event("open", %{"tenant" => input}, socket) do
    case Directory.tenant_id(input) do
      {:ok, id} -> {:noreply, push_navigate(socket, to: ~p"/tenants/#{id}")}
      {:error, sentence} -> {:noreply, assign(socket, open_value: input, open_error: sentence)}
    end
  end

  def handle_event("open-change", %{"tenant" => input}, socket),
    do: {:noreply, assign(socket, open_value: input, open_error: nil)}

  def handle_event("suspended-reload", _params, socket), do: {:noreply, read_suspended(socket)}

  # ── render ─────────────────────────────────────────────────────────────────

  @impl true
  def render(assigns) do
    ~H"""
    <Layouts.app flash={@flash} socket={@socket} current={:tenants}>
      <:header>
        <.page_header title="Tenants">
          Open a tenant by id, or start from the lists the nodes can give.
          <:action>
            <.open_form value={@open_value} error={@open_error} />
          </:action>
        </.page_header>
      </:header>

      <div class="space-y-10">
        <p id="tenants-why" class="max-w-prose text-base-content/70">
          No Ankusa endpoint lists a fleet's tenants or its suspensions, so the console cannot
          list every tenant. It shows what the nodes can give: the tenants with a limit of their
          own, the busiest by the nodes' metrics, and recent suspensions from the audit trails.
          Any other tenant opens by its id.
        </p>

        <.custom_limits
          limits={@limits}
          rows={@streams.limits}
          cursor={@cursor}
          suspended_open={@suspended_open}
          list_changed={@list_changed}
        />

        <.busiest busiest={@busiest} nodes={@nodes} />

        <.suspended
          open={@suspended_open}
          suspended={@suspended}
          nodes={@nodes}
          cursor={@cursor}
        />
      </div>
    </Layouts.app>
    """
  end

  attr :value, :string, required: true
  attr :error, :string, default: nil

  defp open_form(assigns) do
    ~H"""
    <form id="open-tenant" phx-submit="open" phx-change="open-change" class="flex flex-col gap-1">
      <div class="flex items-center gap-2">
        <input
          id="open-tenant-id"
          type="text"
          name="tenant"
          value={@value}
          placeholder="Tenant id"
          aria-label="Tenant id"
          autocomplete="off"
          spellcheck="false"
          aria-invalid={@error && "true"}
          aria-describedby={@error && "open-tenant-error"}
          class={["input input-sm w-64 font-mono", @error && "input-error"]}
        />
        <button type="submit" class="btn btn-primary btn-sm">Open</button>
      </div>
      <p :if={@error} id="open-tenant-error" role="alert" class="flex items-center gap-1.5 text-sm">
        <.icon name="hero-exclamation-circle-micro" class="size-4 shrink-0 text-error" />
        {@error}
      </p>
    </form>
    """
  end

  attr :limits, :any, required: true
  attr :rows, :any, required: true
  attr :cursor, :string, default: nil
  attr :suspended_open, :boolean, required: true
  attr :list_changed, :boolean, required: true

  defp custom_limits(assigns) do
    ~H"""
    <section id="custom-limits" aria-labelledby="custom-limits-title" class="space-y-3">
      <div>
        <h2 id="custom-limits-title" class="text-base font-semibold">Custom limits</h2>
        <.default_line :if={match?({:ok, _}, @limits)} default={elem(@limits, 1).default} />
      </div>

      <%= case @limits do %>
        <% nil -> %>
          <.skeleton id="limits-loading" shape={:table} />
        <% {:error, error} -> %>
          <.error
            id="limits-error"
            title="The limits could not be read"
            error={error}
            retry="refresh"
          />
          <.link :if={@cursor} patch={tenants_path(nil, @suspended_open)} class="btn btn-sm">
            First page
          </.link>
        <% {:ok, %{asked: []}} -> %>
          <.empty id="limits-no-node">
            No node of this fleet takes limits yet: none has answered with the edge role.
          </.empty>
        <% {:ok, %{asked: asked, failed: [{_id, error} | _] = failed}}
           when length(failed) == length(asked) -> %>
          <.error
            id="limits-error"
            title="The limits could not be read"
            error={error}
            retry="refresh"
          />
        <% {:ok, page} -> %>
          <.partial_banner
            :if={page.failed != []}
            id="limits-partial"
            answered={length(page.asked) - length(page.failed)}
            total={length(page.asked)}
            missing={Enum.map(page.failed, &elem(&1, 0))}
          />
          <.changed_banner :if={@list_changed} id="limits-changed" />
          <.data_table
            id="limits"
            rows={@rows}
            row_click={&JS.navigate(~p"/tenants/#{&1.tenant}")}
          >
            <:col :let={entry} label="Tenant"><span class="font-mono">{entry.tenant}</span></:col>
            <:col :let={entry} label="Rate" numeric>{rate(entry.limit)}</:col>
            <:col :let={entry} label="Burst" numeric>{burst(entry.limit)}</:col>
            <:col :let={entry} label="Quota">{quota(entry.limit)}</:col>
            <:col :let={entry} label="Source">{source(entry.limit)}</:col>
            <:col :let={entry} label="Nodes">
              <div class="flex flex-wrap items-center gap-2">
                <.status kind={:convergence} state={entry.convergence.status} />
                <.node_chips
                  :if={entry.convergence.status in [:drifted, :unknown]}
                  nodes={chips(entry.convergence)}
                />
              </div>
            </:col>
            <:empty>
              <.empty id="limits-none">
                No tenant has a limit of its own here. Open a tenant by id to give it one.
              </.empty>
            </:empty>
          </.data_table>
          <nav
            :if={@cursor || page.next_cursor}
            aria-label="Custom limits pages"
            class="flex items-center gap-2"
          >
            <.link
              :if={@cursor}
              id="limits-first"
              patch={tenants_path(nil, @suspended_open)}
              class="btn btn-ghost btn-sm"
            >
              First page
            </.link>
            <.link
              :if={page.next_cursor}
              id="limits-next"
              patch={tenants_path(page.next_cursor, @suspended_open)}
              class="btn btn-sm"
            >
              Next <.icon name="hero-chevron-right-micro" class="size-4" />
            </.link>
          </nav>
      <% end %>
    </section>
    """
  end

  attr :default, :any, required: true

  defp default_line(assigns) do
    ~H"""
    <p id="limits-default" class="text-sm text-base-content/70">
      <%= case @default do %>
        <% %{status: :drifted} = default -> %>
          <span class="inline-flex flex-wrap items-center gap-2">
            The default limit differs between nodes: <.node_chips nodes={chips(default)} />
          </span>
        <% %{values: [%{value: nil}]} -> %>
          Every other tenant is unlimited: the nodes have no default limit.
        <% %{values: [%{value: value}]} -> %>
          Every other tenant has the default limit: {rate(value)}, burst {burst(value)}.
        <% _unknown -> %>
      <% end %>
    </p>
    """
  end

  attr :busiest, :list, required: true
  attr :nodes, :map, required: true

  defp busiest(assigns) do
    ~H"""
    <section id="busiest" aria-labelledby="busiest-title" class="space-y-3">
      <div>
        <h2 id="busiest-title" class="text-base font-semibold">Busiest now</h2>
        <p class="text-sm text-base-content/70">
          By hooks pending, in flight and arriving, from each node's metrics, about every 15 s.
        </p>
      </div>
      <.data_table
        id="busiest-tenants"
        rows={@busiest}
        row_id={&"busy-#{&1.tenant}"}
        row_click={&JS.navigate(~p"/tenants/#{&1.tenant}")}
      >
        <:col :let={busy} label="Tenant"><span class="font-mono">{busy.tenant}</span></:col>
        <:col :let={busy} label="Pending" numeric>{number(busy.pending)}</:col>
        <:col :let={busy} label="In flight" numeric>{number(busy.inflight)}</:col>
        <:col :let={busy} label="Ingest /s" numeric>{number(busy.ingest_rate)}</:col>
        <:col :let={busy} label="Nodes">
          <span class="font-mono">{Enum.join(busy.nodes, ", ")}</span>
        </:col>
        <:empty>
          <.empty id="busiest-empty">
            <%= if no_tenant_metrics?(@nodes) do %>
              The nodes' metrics do not name tenants (metrics.detail: none), so the console
              cannot tell which are busy.
            <% else %>
              No tenant has hooks pending, in flight or arriving right now.
            <% end %>
          </.empty>
        </:empty>
      </.data_table>
    </section>
    """
  end

  attr :open, :boolean, required: true
  attr :suspended, :any, required: true
  attr :nodes, :map, required: true
  attr :cursor, :string, default: nil

  defp suspended(assigns) do
    assigns = assign(assigns, :counts, suspended_counts(assigns.nodes))

    ~H"""
    <section id="suspended" aria-labelledby="suspended-title" class="space-y-3">
      <div class="space-y-1">
        <h2 id="suspended-title" class="text-base font-semibold">Suspended</h2>
        <div
          :if={@counts != []}
          id="suspended-counts"
          class="flex flex-wrap items-center gap-2 text-sm"
        >
          <span class="text-base-content/70">Suspended now, by each node's own count:</span>
          <.node_chips nodes={@counts} />
        </div>
      </div>

      <div :if={!@open} class="flex flex-wrap items-center gap-3">
        <p class="max-w-prose text-base-content/70">
          No endpoint lists suspensions. The console can look for recent ones in the nodes'
          audit trails.
        </p>
        <.link id="suspended-open" patch={tenants_path(@cursor, true)} class="btn btn-sm">
          Find recent suspensions
        </.link>
      </div>

      <div :if={@open} class="space-y-3">
        <div class="flex flex-wrap items-center gap-3">
          <p id="suspended-note" class="max-w-prose flex-1 text-sm text-base-content/70">
            Read from the newest 10,000 audit rows of {asked(@suspended)}: the tenants whose
            latest row there is a suspension, 50 at most. An older suspension is not listed
            here: open the tenant by its id.
          </p>
          <button
            type="button"
            id="suspended-reload"
            phx-click="suspended-reload"
            class="btn btn-ghost btn-sm"
          >
            Read again
          </button>
          <.link id="suspended-hide" patch={tenants_path(@cursor, false)} class="btn btn-ghost btn-sm">
            Hide
          </.link>
        </div>

        <%= case @suspended do %>
          <% {:ok, %{asked: [_ | _] = asked, failed: [{_id, error} | _] = failed}}
             when length(failed) >= length(asked) -> %>
            <.error
              id="suspended-error"
              title="The suspensions could not be read"
              error={error}
              retry="suspended-reload"
            />
          <% {:ok, result} -> %>
            <.partial_banner
              :if={result.failed != []}
              id="suspended-partial"
              answered={length(result.asked) - length(Enum.uniq_by(result.failed, &elem(&1, 0)))}
              total={length(result.asked)}
              missing={result.failed |> Enum.map(&elem(&1, 0)) |> Enum.uniq()}
            />
            <p :if={result.truncated} id="suspended-truncated" class="text-sm">
              The audit trails name more than 50 suspended tenants; these are the 50 most recent.
            </p>
            <.data_table
              id="suspended-tenants"
              rows={result.entries}
              row_id={&"suspended-#{&1.tenant}"}
              row_click={&JS.navigate(~p"/tenants/#{&1.tenant}")}
            >
              <:col :let={s} label="Tenant"><span class="font-mono">{s.tenant}</span></:col>
              <:col :let={s} label="State">
                <div class="flex flex-wrap items-center gap-x-2">
                  <.status kind={:tenant} state={suspension_state(s.mode)} />
                  <span :if={!s.confirmed} class="text-sm text-base-content/70">
                    Not confirmed by {s.node_id}
                  </span>
                </div>
              </:col>
              <:col :let={s} label="Reason">{s.reason || "—"}</:col>
              <:col :let={s} label="Since">
                <.relative_time id={"suspended-since-#{s.tenant}"} at={s.since || s.at} />
              </:col>
              <:col :let={s} label="Nodes">
                <span class="font-mono">{Enum.join(s.nodes, ", ")}</span>
              </:col>
              <:empty>
                <.empty id="suspended-empty">
                  No tenant's latest audit row is a suspension on the nodes asked.
                </.empty>
              </:empty>
            </.data_table>
          <% {:error, sentence} -> %>
            <.error
              id="suspended-error"
              title="The suspensions could not be read"
              error={sentence}
              retry="suspended-reload"
            />
          <% _loading -> %>
            <.skeleton id="suspended-loading" shape={:table} rows={3} />
        <% end %>
      </div>
    </section>
    """
  end

  # ── formatting ─────────────────────────────────────────────────────────────

  defp tenants_path(cursor, suspended_open) do
    query =
      Enum.reject([cursor: cursor, suspended: suspended_open && "1"], fn {_k, v} ->
        v in [nil, false]
      end)

    if query == [], do: ~p"/tenants", else: ~p"/tenants?#{query}"
  end

  defp rate(%{"rate" => rate}) when is_number(rate), do: "#{number(rate)}/s"
  defp rate(_limit), do: "—"

  defp burst(%{"burst" => burst}) when is_number(burst), do: number(burst)
  defp burst(_limit), do: "—"

  defp source(%{"source" => "override"}), do: "Override"
  defp source(%{"source" => "config"}), do: "Config file"
  defp source(%{"source" => source}) when is_binary(source), do: String.capitalize(source)
  defp source(_limit), do: "—"

  defp quota(%{"quota" => %{} = quota}) do
    counts =
      Enum.reject(
        [
          is_integer(quota["hooks"]) && plural(quota["hooks"], "hook"),
          is_integer(quota["bytes"]) && bytes(quota["bytes"])
        ],
        &(&1 in [nil, false])
      )

    Enum.join(counts, " and ") <> " " <> period(quota["period"])
  end

  defp quota(_limit), do: "—"

  defp plural(1, noun), do: "1 #{noun}"
  defp plural(n, noun), do: "#{number(n)} #{noun}s"

  defp period("day"), do: "per day"
  defp period("month"), do: "per month"
  defp period("manual"), do: "until reset"
  defp period(other), do: "per #{other}"

  # A chip per node: its limit, "none of its own", or "no answer".
  defp chips(convergence) do
    held = for %{value: value, nodes: ids} <- convergence.values, id <- ids, do: {id, held(value)}
    unanswered = for id <- convergence.unanswered, do: {id, "no answer"}
    Enum.sort(held ++ unanswered)
  end

  defp held(nil), do: "none of its own"
  defp held(limit), do: rate(limit)

  defp no_tenant_metrics?(nodes) do
    details = for {_id, %{detail: detail}} <- nodes, detail not in [nil, :unknown], do: detail
    details != [] and Enum.all?(details, &(&1 == :none))
  end

  defp suspended_counts(nodes) do
    for {id, %{suspended: n}} <- Enum.sort(nodes), is_number(n), do: {id, n}
  end

  defp asked({:ok, %{asked: [_ | _] = asked}}), do: Enum.join(asked, ", ")
  defp asked(_suspended), do: "each node"

  defp suspension_state(nil), do: "suspended"
  defp suspension_state(mode), do: {:suspended, mode}
end
