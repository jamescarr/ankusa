defmodule AnkusaConsoleWeb.RoutesLive do
  @moduledoc """
  `/routes`: the fleet's routes across its nodes (`AnkusaConsole.Routes`).

  `?tab=` picks what is below the header:

    * `routes` (the default): a page of the routes in id order, each with
      where it lives or whether the nodes agree; `?cursor=<id>` is the page
      after that route, `?enabled=true|false` shows only the enabled (or
      disabled) routes of the page, filtered in the console because a node
      walks its whole table to filter it. `?route=<id>` opens a route in the
      panel: its definition, each node's revision and time, the nodes that
      lack it; `?route=<id>&edit=1` and `?new=1` (with `tenant`, `source_id`
      and `path` to prefill it) open `RoutesLive.EditorComponent` there;
    * `ip-rules`: the global IP rules on every node
      (`AnkusaConsole.Routes.IpRules.read/2`), edited, reviewed and written
      in `RoutesLive.IpRulesComponent`;
    * `test`: `RoutesLive.DryRunComponent`, what each node would do with a
      request, prefilled from `method`, `path` and `ip`.

  The page reads again, calmly (`AnkusaConsoleWeb.Refresh`), on
  `{:changed, :route, _}` (`{:changed, :ip_rules, _}` on the IP rules tab)
  and when a node's status changes; a paged list
  says it changed instead. It says under the header on which nodes route
  management is disabled, and, when nodes keep routes in memory, that they
  forget the ones made here when they restart. A node that refuses the
  operator's token ends the session.
  """
  use AnkusaConsoleWeb, :live_view
  use AnkusaConsoleWeb.Refresh

  alias AnkusaConsole.Api.Error
  alias AnkusaConsole.{Changed, Fleet, Routes}
  alias AnkusaConsole.Routes.IpRules
  alias AnkusaConsoleWeb.{Auth, Refresh}
  alias AnkusaConsoleWeb.RoutesLive.{DryRunComponent, EditorComponent, IpRulesComponent}

  @tabs [{"routes", "Routes"}, {"ip-rules", "IP rules"}, {"test", "Test a request"}]
  @tab_names Enum.map(@tabs, &elem(&1, 0))

  # The address's parameters this page reads, in the order it writes them.
  @params ~w(tab enabled cursor route edit new tenant source_id path method ip)

  @impl true
  def mount(_params, _session, socket) do
    if connected?(socket) do
      :ok = Fleet.subscribe()
      :ok = Changed.subscribe()
    end

    snapshots = Fleet.snapshots()

    {:ok,
     assign(socket,
       page_title: "Routes",
       tabs: @tabs,
       query: %{},
       tab: "routes",
       enabled: nil,
       cursor: nil,
       route_id: nil,
       list_key: :unset,
       page: nil,
       entries: [],
       detail: nil,
       ip_rules: nil,
       open_value: "",
       open_error: nil,
       statuses: Map.new(snapshots, &{&1.node_id, &1.status})
     )
     |> put_facts(Map.new(snapshots, &{&1.node_id, &1.facts}))}
  end

  defp put_facts(socket, facts), do: assign(socket, facts: facts, storage: Routes.storage(facts))

  @impl true
  def handle_params(params, _uri, socket) do
    query =
      for key <- @params, value = params[key], value not in [nil, ""], into: %{}, do: {key, value}

    tab = if query["tab"] in @tab_names, do: query["tab"], else: "routes"
    cursor = query["cursor"]
    route_id = query["route"]

    list_key =
      case tab do
        "routes" -> {:routes, cursor}
        "ip-rules" -> :ip_rules
        _test -> nil
      end

    old = socket.assigns

    socket =
      assign(socket,
        query: query,
        tab: tab,
        enabled: enabled(query["enabled"]),
        cursor: cursor,
        route_id: route_id,
        list_key: list_key
      )

    socket =
      cond do
        list_key != old.list_key ->
          socket
          |> assign(page: nil, entries: [], detail: route_id && :loading, ip_rules: nil)
          |> Refresh.hold(tab == "routes" and cursor != nil)
          |> Refresh.now()

        route_id != old.route_id ->
          read_route(socket)

        true ->
          socket
      end

    {:noreply, socket}
  end

  defp enabled("true"), do: true
  defp enabled("false"), do: false
  defp enabled(_other), do: nil

  # ── reads ──────────────────────────────────────────────────────────────────

  @impl Refresh
  def read(socket) do
    %{operator: operator, tab: tab, cursor: cursor, route_id: route_id} = socket.assigns

    fn ->
      %{
        page: if(tab == "routes", do: Routes.page(operator, cursor: cursor)),
        route_id: route_id,
        detail: route_id && Routes.get(operator, route_id),
        ip_rules: if(tab == "ip-rules", do: IpRules.read(operator))
      }
    end
  end

  @impl Refresh
  def loaded(
        {:ok, %{page: page, route_id: route_id, detail: detail, ip_rules: ip_rules}},
        socket
      ) do
    if refused?(page) or refused?(detail) or refused?({:ok, ip_rules}) do
      Auth.token_refused(socket)
    else
      socket
      |> put_page(page)
      |> put_detail(route_id, detail)
      |> put_ip_rules(ip_rules)
    end
  end

  def loaded({:exit, _reason}, %{assigns: %{tab: "ip-rules"}} = socket),
    do: assign(socket, :ip_rules, {:error, "The console could not read the IP rules."})

  def loaded({:exit, _reason}, socket) do
    assign(socket,
      page: {:error, "The console could not read the routes."},
      entries: []
    )
  end

  # A reading of the IP rules is kept only while their tab is open.
  defp put_ip_rules(%{assigns: %{tab: "ip-rules"}} = socket, %{} = reading),
    do: assign(socket, :ip_rules, reading)

  defp put_ip_rules(socket, _reading), do: socket

  defp put_page(socket, nil), do: socket

  defp put_page(socket, {:ok, page}),
    do: assign(socket, page: {:ok, Map.delete(page, :entries)}, entries: page.entries)

  defp put_page(socket, {:error, error}), do: assign(socket, page: {:error, error}, entries: [])

  # A read of a route the operator has since closed or left is dropped.
  defp put_detail(%{assigns: %{route_id: id}} = socket, id, detail) when is_binary(id),
    do: assign(socket, :detail, detail)

  defp put_detail(socket, _route_id, _detail), do: socket

  defp read_route(%{assigns: %{route_id: nil}} = socket), do: assign(socket, :detail, nil)

  defp read_route(socket) do
    if connected?(socket) do
      %{operator: operator, route_id: id} = socket.assigns

      socket
      |> assign(:detail, :loading)
      |> start_async(:route, fn -> {id, Routes.get(operator, id)} end)
    else
      assign(socket, :detail, :loading)
    end
  end

  @impl true
  def handle_async(:route, {:ok, {id, detail}}, socket) do
    if refused?(detail),
      do: {:noreply, Auth.token_refused(socket)},
      else: {:noreply, put_detail(socket, id, detail)}
  end

  def handle_async(:route, {:exit, _reason}, %{assigns: %{route_id: nil}} = socket),
    do: {:noreply, socket}

  def handle_async(:route, {:exit, _reason}, socket),
    do: {:noreply, assign(socket, :detail, {:error, "The console could not read this route."})}

  defp refused?({:ok, %{failed: failed}}),
    do: Enum.any?(failed, &match?({_id, %Error{kind: :unauthorized}}, &1))

  defp refused?({:error, %Error{kind: :unauthorized}}), do: true
  defp refused?(_result), do: false

  # ── messages ───────────────────────────────────────────────────────────────

  @impl true
  # The IP rules tab reads only the rules: a route's change is not its own.
  def handle_info(
        {:changed, :route, _key},
        %{assigns: %{tab: "ip-rules", route_id: nil}} = socket
      ),
      do: {:noreply, socket}

  # A paged list holds still, but the open route's panel follows its route.
  def handle_info({:changed, :route, key}, socket) do
    %{cursor: cursor, route_id: route_id} = socket.assigns
    socket = Refresh.dirty(socket)

    if cursor && route_id && key in [route_id, :all],
      do: {:noreply, read_route(socket)},
      else: {:noreply, socket}
  end

  def handle_info({:changed, :ip_rules, _key}, %{assigns: %{tab: "ip-rules"}} = socket),
    do: {:noreply, Refresh.dirty(socket)}

  def handle_info({:changed, _kind, _key}, socket), do: {:noreply, socket}

  def handle_info({:fleet, :node, id}, socket) do
    snapshot = Fleet.snapshot(id)
    status = snapshot && snapshot.status
    facts = snapshot && snapshot.facts
    %{statuses: statuses, facts: all_facts} = socket.assigns

    if status == Map.get(statuses, id) and facts == Map.get(all_facts, id) do
      {:noreply, socket}
    else
      statuses = if snapshot, do: Map.put(statuses, id, status), else: Map.delete(statuses, id)
      all_facts = if snapshot, do: Map.put(all_facts, id, facts), else: Map.delete(all_facts, id)

      {:noreply,
       socket
       |> assign(:statuses, statuses)
       |> put_facts(all_facts)
       |> Refresh.dirty()}
    end
  end

  def handle_info({:fleet, :nodes}, socket) do
    snapshots = Fleet.snapshots()

    {:noreply,
     socket
     |> assign(:statuses, Map.new(snapshots, &{&1.node_id, &1.status}))
     |> put_facts(Map.new(snapshots, &{&1.node_id, &1.facts}))
     |> Refresh.dirty()}
  end

  def handle_info(_message, socket), do: {:noreply, socket}

  # ── events ─────────────────────────────────────────────────────────────────

  @impl true
  def handle_event("filter-change", params, socket) do
    socket = assign(socket, open_value: params["route"] || "", open_error: nil)
    enabled = if params["enabled"] in ["true", "false"], do: params["enabled"]

    if enabled == socket.assigns.query["enabled"],
      do: {:noreply, socket},
      else:
        {:noreply,
         push_patch(socket, to: routes_path(socket.assigns.query, %{"enabled" => enabled}))}
  end

  def handle_event("open", %{"route" => input}, socket) do
    case Routes.route_id(input) do
      {:ok, id} ->
        to = routes_path(socket.assigns.query, without_editor(%{"tab" => nil, "route" => id}))
        {:noreply, socket |> assign(open_value: "", open_error: nil) |> push_patch(to: to)}

      {:error, sentence} ->
        {:noreply, assign(socket, open_value: input, open_error: sentence)}
    end
  end

  def handle_event("reload-route", _params, socket), do: {:noreply, read_route(socket)}

  # ── addresses ──────────────────────────────────────────────────────────────

  # The page's address: the current parameters with `changes` (a nil drops
  # one), in a fixed order.
  defp routes_path(query, changes) do
    query = Map.merge(query, changes)

    query = for key <- @params, value = query[key], value not in [nil, ""], do: {key, value}

    if query == [], do: ~p"/routes", else: ~p"/routes?#{query}"
  end

  # A move that leaves the editor: no editor, and no prefill of one.
  defp without_editor(changes),
    do: Map.merge(%{"edit" => nil, "new" => nil, "tenant" => nil, "source_id" => nil}, changes)

  defp close_path(query) do
    path = if query["tab"] == "test", do: query["path"]
    routes_path(query, without_editor(%{"route" => nil, "path" => path}))
  end

  defp tab_path("routes"), do: ~p"/routes"
  defp tab_path(tab), do: ~p"/routes?#{[tab: tab]}"

  # ── render ─────────────────────────────────────────────────────────────────

  @impl true
  def render(assigns) do
    assigns =
      assign(assigns,
        editing?: assigns.query["edit"] == "1" and assigns.route_id != nil,
        new?: assigns.query["new"] == "1" and assigns.route_id == nil,
        editable?: match?({:ok, %{route: %{}}}, assigns.detail)
      )

    ~H"""
    <Layouts.app flash={@flash} socket={@socket} current={:routes}>
      <:header>
        <.page_header title="Routes">
          Which requests each node admits, and for which tenant and source.
          <:action>
            <.link
              id="route-new"
              patch={
                routes_path(@query, without_editor(%{"tab" => nil, "route" => nil, "new" => "1"}))
              }
              class="btn btn-primary btn-sm"
            >
              <.icon name="hero-plus-micro" class="size-4" /> New route
            </.link>
          </:action>
          <:filters>
            <.filter_bar id="routes-filter" phx-change="filter-change" phx-submit="open">
              <div class="flex flex-col gap-1">
                <div class="flex items-center gap-2">
                  <input
                    id="routes-open-id"
                    type="text"
                    name="route"
                    value={@open_value}
                    placeholder="Route id"
                    aria-label="Open a route by id"
                    autocomplete="off"
                    spellcheck="false"
                    aria-invalid={@open_error && "true"}
                    aria-describedby={@open_error && "routes-open-error"}
                    class={["input input-sm w-56 font-mono", @open_error && "input-error"]}
                  />
                  <button type="submit" class="btn btn-sm">Open</button>
                </div>
                <p
                  :if={@open_error}
                  id="routes-open-error"
                  role="alert"
                  class="flex items-center gap-1.5 text-sm"
                >
                  <.icon name="hero-exclamation-circle-micro" class="size-4 shrink-0 text-error" />
                  {@open_error}
                </p>
              </div>
              <label :if={@tab == "routes"} class="flex items-center gap-2 text-sm">
                <span class="text-base-content/70">Show</span>
                <select id="routes-enabled" name="enabled" class="select select-sm w-36">
                  <option value="" selected={is_nil(@enabled)}>All routes</option>
                  <option value="true" selected={@enabled == true}>Enabled</option>
                  <option value="false" selected={@enabled == false}>Disabled</option>
                </select>
              </label>
            </.filter_bar>
          </:filters>
        </.page_header>
      </:header>

      <div class="space-y-5">
        <.storage_notes storage={@storage} />

        <nav aria-label="Routes" class="tabs tabs-border">
          <.link
            :for={{name, label} <- @tabs}
            id={"tab-#{name}"}
            patch={tab_path(name)}
            aria-current={name == @tab && "page"}
            class={["tab", name == @tab && "tab-active"]}
          >
            {label}
          </.link>
        </nav>

        <.routes_tab
          :if={@tab == "routes"}
          page={@page}
          entries={@entries}
          enabled={@enabled}
          cursor={@cursor}
          query={@query}
          list_changed={@list_changed}
        />

        <.live_component
          :if={@tab == "ip-rules"}
          module={IpRulesComponent}
          id="routes-ip-rules"
          operator={@operator}
          rules={@ip_rules}
          storage={@storage}
        />

        <.live_component
          :if={@tab == "test"}
          module={DryRunComponent}
          id="routes-dry-run"
          operator={@operator}
          prefill={Map.take(@query, ~w(method path ip))}
        />
      </div>

      <.panel
        :if={@route_id || @new?}
        id="route-panel"
        title={panel_title(@route_id, @editing?)}
        close={close_path(@query)}
      >
        <:subtitle :if={@route_id && match?({:ok, _}, @detail)}>
          <.status kind={:convergence} state={elem(@detail, 1).convergence.status} />
        </:subtitle>

        <.live_component
          :if={@new? or (@editing? and @editable?)}
          module={EditorComponent}
          id="route-editor"
          operator={@operator}
          route={if @editing?, do: elem(@detail, 1)}
          prefill={Map.take(@query, ~w(tenant source_id path))}
          close={close_path(@query)}
        />

        <%!-- While an edit waits for the route, or it cannot be read, the panel says so. --%>
        <.route_detail
          :if={@route_id && !(@editing? and @editable?)}
          id={@route_id}
          detail={@detail}
        />

        <:footer :if={@route_id && !@editing? && @editable?}>
          <.link
            id="route-edit"
            patch={routes_path(@query, %{"edit" => "1"})}
            class="btn btn-sm"
          >
            <.icon name="hero-pencil-square-micro" class="size-4" /> Edit
          </.link>
        </:footer>
      </.panel>
    </Layouts.app>
    """
  end

  defp panel_title(nil, _editing), do: "New route"
  defp panel_title(id, true), do: "Edit #{id}"
  defp panel_title(id, false), do: id

  attr :storage, :map, required: true

  defp storage_notes(assigns) do
    ~H"""
    <div :if={@storage.memory != [] or @storage.off != []} class="space-y-2">
      <p
        :if={@storage.memory != []}
        id="routes-memory"
        class="flex max-w-prose items-start gap-2 text-sm text-base-content/70"
      >
        <.icon name="hero-information-circle-micro" class="mt-0.5 size-4 shrink-0 text-info" />
        <span :if={@storage.shared == [] and @storage.off == []}>
          Each node keeps routes in memory and forgets the ones made here when it restarts,
          unless they are in its routes.seed.
        </span>
        <span :if={@storage.shared != [] or @storage.off != []}>
          Routes on {names(@storage.memory)} live in that node's memory: a node forgets the ones
          made here when it restarts, unless they are in its routes.seed.
        </span>
      </p>
      <p
        :if={@storage.off != []}
        id="routes-off"
        class="flex max-w-prose items-start gap-2 text-sm text-base-content/70"
      >
        <.icon name="hero-information-circle-micro" class="mt-0.5 size-4 shrink-0 text-info" />
        <span>
          Route management is disabled on {names(@storage.off)}: no route is held or enforced
          there, and hooks are admitted as the URL resolves them.
        </span>
      </p>
    </div>
    """
  end

  attr :page, :any, required: true
  attr :entries, :list, required: true
  attr :enabled, :any, required: true
  attr :cursor, :string, default: nil
  attr :query, :map, required: true
  attr :list_changed, :boolean, required: true

  defp routes_tab(assigns) do
    assigns =
      assign(
        assigns,
        :rows,
        if(is_nil(assigns.enabled),
          do: assigns.entries,
          else: Enum.filter(assigns.entries, &Routes.enabled?(&1, assigns.enabled))
        )
      )

    ~H"""
    <section id="routes-list" aria-label="Routes" class="space-y-3">
      <%= case @page do %>
        <% nil -> %>
          <.skeleton id="routes-loading" shape={:table} />
        <% {:error, error} -> %>
          <.error
            id="routes-error"
            title="The routes could not be read"
            error={error}
            retry="refresh"
          />
          <.link :if={@cursor} patch={routes_path(@query, %{"cursor" => nil})} class="btn btn-sm">
            First page
          </.link>
        <% {:ok, %{asked: []}} -> %>
          <.empty id="routes-no-node" icon="hero-arrows-right-left">
            No node of this fleet manages routes: none has answered with the edge role and
            route management on.
          </.empty>
        <% {:ok, %{asked: asked, failed: [{_id, error} | _] = failed}}
           when length(failed) == length(asked) -> %>
          <.error
            id="routes-error"
            title="The routes could not be read"
            error={error}
            retry="refresh"
          />
        <% {:ok, page} -> %>
          <.partial_banner
            :if={page.failed != []}
            id="routes-partial"
            answered={length(page.asked) - length(page.failed)}
            total={length(page.asked)}
            missing={Enum.map(page.failed, &elem(&1, 0))}
          />
          <.changed_banner :if={@list_changed} id="routes-changed" />
          <p :if={!is_nil(@enabled)} id="routes-enabled-note" class="text-sm text-base-content/70">
            Showing only the {if @enabled, do: "enabled", else: "disabled"} routes of this page.
            <span :if={page.next_cursor}>Next continues with the routes after it.</span>
          </p>
          <.data_table
            id="routes"
            rows={@rows}
            row_id={&"route-#{&1.id}"}
            row_click={&JS.patch(routes_path(@query, without_editor(%{"route" => &1.id})))}
          >
            <:col :let={entry} label="Id"><span class="font-mono">{entry.id}</span></:col>
            <:col :let={entry} label="Tenant">
              <span class="font-mono">{entry.route["tenant_id"]}</span>
            </:col>
            <:col :let={entry} label="Path">
              <span class="font-mono">{entry.route["path"]}</span>
            </:col>
            <:col :let={entry} label="Methods">
              <span class="font-mono">{methods(entry.route)}</span>
            </:col>
            <:col :let={entry} label="Enabled"><.enabled_word route={entry.route} /></:col>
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
              <.empty id="routes-none" icon="hero-arrows-right-left">
                <%= cond do %>
                  <% !is_nil(@enabled) and @entries != [] -> %>
                    No {if @enabled, do: "enabled", else: "disabled"} route on this page.
                  <% @cursor -> %>
                    No route after {@cursor}.
                  <% true -> %>
                    No node holds a route. A route admits hooks for one path, for one tenant.
                <% end %>
                <:action>
                  <.link
                    patch={routes_path(@query, without_editor(%{"route" => nil, "new" => "1"}))}
                    class="btn btn-sm"
                  >
                    New route
                  </.link>
                </:action>
              </.empty>
            </:empty>
          </.data_table>
          <nav
            :if={@cursor || page.next_cursor}
            aria-label="Routes pages"
            class="flex items-center gap-2"
          >
            <.link
              :if={@cursor}
              id="routes-first"
              patch={routes_path(@query, without_editor(%{"cursor" => nil, "route" => nil}))}
              class="btn btn-ghost btn-sm"
            >
              First page
            </.link>
            <.link
              :if={page.next_cursor}
              id="routes-next"
              patch={
                routes_path(@query, without_editor(%{"cursor" => page.next_cursor, "route" => nil}))
              }
              class="btn btn-sm"
            >
              Next <.icon name="hero-chevron-right-micro" class="size-4" />
            </.link>
          </nav>
      <% end %>
    </section>
    """
  end

  attr :id, :string, required: true
  attr :detail, :any, required: true

  defp route_detail(assigns) do
    ~H"""
    <div id="route-detail" class="space-y-5">
      <%= case @detail do %>
        <% {:ok, detail} -> %>
          <.partial_banner
            :if={detail.failed != []}
            id="route-partial"
            answered={length(detail.asked) - length(detail.failed)}
            total={length(detail.asked)}
            missing={Enum.map(detail.failed, &elem(&1, 0))}
          />

          <p :if={detail.lacking != []} id="route-lacking" class="flex items-start gap-2">
            <.icon name="hero-exclamation-triangle-micro" class="mt-0.5 size-4 shrink-0 text-warning" />
            <span>
              <span class="font-mono">{names(detail.lacking)}</span>
              {if length(detail.lacking) == 1, do: "lacks", else: "lack"} this route.
            </span>
          </p>

          <p :if={detail.convergence.status == :shared} class="text-sm text-base-content/70">
            Shared: {names(Enum.flat_map(detail.nodes, & &1.group))} read it from one store.
          </p>

          <.route_definition :if={detail.route} route={detail.route} />

          <.empty :if={!detail.route} id="route-unheld">
            No node that answered holds this route.
          </.empty>

          <div :if={length(defined(detail)) > 1} class="space-y-2">
            <h3 class="font-medium">How the nodes differ</h3>
            <.diff
              id="route-diff"
              before={Routes.definition(hd(defined(detail)).value)}
              after={Routes.definition(Enum.at(defined(detail), 1).value)}
              before_label={"On " <> names(hd(defined(detail)).nodes)}
              after_label={"On " <> names(Enum.at(defined(detail), 1).nodes)}
            />
          </div>

          <div class="space-y-2">
            <h3 class="font-medium">On each node</h3>
            <.data_table id="route-nodes" rows={detail.nodes} row_id={&"route-node-#{&1.through}"}>
              <:col :let={node} label="Nodes">
                <span class="font-mono">
                  {Enum.join(node.group, ", ")}<span
                    :if={length(node.group) > 1}
                    class="text-base-content/70"
                  > through {node.through}</span>
                </span>
              </:col>
              <:col :let={node} label="Revision" numeric>{revision(node.answer)}</:col>
              <:col :let={node} label="Updated">
                <.node_updated id={"route-node-#{node.through}-updated"} answer={node.answer} />
              </:col>
            </.data_table>
          </div>
        <% {:error, %Error{kind: :not_found}} -> %>
          <.empty id="route-not-found" icon="hero-arrows-right-left">
            No node has a route <span class="font-mono">{@id}</span>.
          </.empty>
        <% {:error, error} -> %>
          <.error
            id="route-error"
            title="This route could not be read"
            error={error}
            retry="reload-route"
          />
        <% _loading -> %>
          <.skeleton id="route-loading" shape={:kv} rows={6} />
      <% end %>
    </div>
    """
  end

  attr :route, :map, required: true

  defp route_definition(assigns) do
    ~H"""
    <.kv>
      <:item label="Tenant">
        <%= if @route["tenant_id"] in [nil, "default"] do %>
          <span class="font-mono">default</span>
          <span class="text-sm text-base-content/70">(the shared tenant)</span>
        <% else %>
          <.link navigate={~p"/tenants/#{@route["tenant_id"]}"} class="link link-hover font-mono">
            {@route["tenant_id"]}
          </.link>
        <% end %>
      </:item>
      <:item label="Source">
        <span :if={@route["source_id"]} class="font-mono">{@route["source_id"]}</span>
        <span :if={!@route["source_id"]} class="text-base-content/70">Left to the resolver</span>
      </:item>
      <:item label="Path"><span class="font-mono">{@route["path"]}</span></:item>
      <:item label="Methods"><span class="font-mono">{methods(@route)}</span></:item>
      <:item label="Enabled"><.enabled_word route={@route} /></:item>
      <:item label="IP rules">
        <%= if @route["ip_rules"] in [nil, []] do %>
          <span class="text-base-content/70">The global rules apply</span>
        <% else %>
          <ol class="space-y-0.5">
            <li :for={rule <- @route["ip_rules"]} class="font-mono">
              {rule["action"]} {rule["cidr"]}
            </li>
          </ol>
          <p class="text-sm text-base-content/70">
            They replace the global rules for this route; a client matching none is denied.
          </p>
        <% end %>
      </:item>
      <:item label="Metadata">
        <%= if @route["metadata"] in [nil, %{}] do %>
          <span class="text-base-content/70">None</span>
        <% else %>
          <.json id="route-metadata" value={@route["metadata"]} label="Metadata" />
        <% end %>
      </:item>
    </.kv>
    """
  end

  attr :route, :map, required: true

  defp enabled_word(assigns) do
    ~H"""
    <span class="inline-flex items-center gap-1.5" data-enabled={to_string(@route["enabled"] == true)}>
      <.icon
        name={if @route["enabled"] == true, do: "hero-check-micro", else: "hero-minus-micro"}
        class="size-4 shrink-0 text-base-content/70"
      />
      {if @route["enabled"] == true, do: "Enabled", else: "Disabled"}
    </span>
    """
  end

  attr :id, :string, required: true
  attr :answer, :any, required: true

  defp node_updated(%{answer: {:ok, %{"updated_at" => at}}} = assigns) when is_binary(at) do
    ~H"""
    <.relative_time id={@id} at={@answer |> elem(1) |> Map.fetch!("updated_at")} />
    """
  end

  defp node_updated(%{answer: :missing} = assigns) do
    ~H"""
    <span class="inline-flex items-center gap-1.5">
      <.icon name="hero-exclamation-triangle-micro" class="size-4 shrink-0 text-warning" />
      Lacks this route
    </span>
    """
  end

  defp node_updated(%{answer: {:error, error}} = assigns) do
    assigns = assign(assigns, :sentence, Error.message(error))

    ~H"""
    <span class="inline-flex items-center gap-1.5">
      <.icon name="hero-exclamation-circle-micro" class="size-4 shrink-0 text-error" />
      {@sentence}
    </span>
    """
  end

  defp node_updated(assigns) do
    ~H"""
    <span>—</span>
    """
  end

  # ── formatting ─────────────────────────────────────────────────────────────

  defp methods(%{"methods" => [_ | _] = methods}), do: Enum.join(methods, ", ")
  defp methods(_route), do: "—"

  defp revision({:ok, %{"revision" => revision}}), do: revision
  defp revision(_answer), do: "—"

  # The definitions the nodes hold, each with its nodes: two or more is a
  # difference worth a diff.
  defp defined(detail), do: Enum.reject(detail.convergence.values, &is_nil(&1.value))

  # A chip per node: whether it has the route, lacks it, holds it otherwise,
  # or did not answer.
  defp chips(convergence) do
    held = Enum.reject(convergence.values, &is_nil(&1.value))
    word = if length(held) > 1, do: "differs", else: "has it"

    has =
      for %{value: value, nodes: ids} <- convergence.values,
          id <- ids,
          do: {id, if(is_nil(value), do: "lacks it", else: word)}

    Enum.sort(has ++ for(id <- convergence.unanswered, do: {id, "no answer"}))
  end

  defp names([one]), do: one
  defp names(ids), do: Enum.join(ids, ", ")
end
