defmodule AnkusaConsoleWeb.SourcesLive do
  @moduledoc """
  `/sources`: a tenant's webhook endpoints as the nodes hold them
  (`AnkusaConsole.Sources`), and the ones the nodes' config files define.

  `?tenant=<id>` names the tenant whose API-managed sources are listed, in
  name order, each with its source id, where a hook for it is posted as this
  fleet routes, its verifier, its sinks, and where it lives or whether the
  nodes agree; `?cursor=<name>` is the page after that source. `?source=<name>`
  opens a source in the panel: the entry as the nodes redact it, where it is
  posted, each node's copy when they differ and each node's revision, the
  nodes that lack it and, on a fleet with routes enabled, that a hook reaches
  it only through an enabled route, with the links that test the path and
  make that route. `?source=<name>&edit=1` and `?new=1` open
  `SourcesLive.EditorComponent` there.

  Below, always: the sources the nodes' config files define, which the
  sources API never lists, with the nodes that define each; read-only, linked
  to the node's Config tab. On a fleet whose source store is `static` the page
  says the API cannot change sources there and shows that list alone.

  The page writes sources (`AnkusaConsole.Sources.Changes`) to every node that
  keeps them, one write at a time: a source the editor reviewed, created or
  saved, and Delete behind a confirmation. A delete that a node refuses
  because its queue still holds deliveries of the source shows their counts
  and offers to dead-letter them and delete, behind a second confirmation.
  The write's result, each node's answer with Retry on the ones that failed,
  stays in the source's panel; one that finished while its panel was closed
  stays above the list until it is opened or dismissed. A source created on a
  fleet with routes enabled offers the route a hook needs to reach it.

  The page reads again, calmly (`AnkusaConsoleWeb.Refresh`), on
  `{:changed, :source, _}` of the shown tenant and when a node's status or
  facts change; a paged list says it changed instead. A node that refuses
  the operator's token ends the session.
  """
  use AnkusaConsoleWeb, :live_view
  use AnkusaConsoleWeb.Refresh

  alias AnkusaConsole.Api.Error
  alias AnkusaConsole.{Changed, Fleet, Sources}
  alias AnkusaConsole.Fleet.Write
  alias AnkusaConsole.Sources.Changes
  alias AnkusaConsole.Tenants.Directory
  alias AnkusaConsoleWeb.{Auth, Refresh}
  alias AnkusaConsoleWeb.SourcesLive.EditorComponent

  # The address's parameters this page reads, in the order it writes them.
  @params ~w(tenant cursor source edit new)

  @impl true
  def mount(_params, _session, socket) do
    if connected?(socket) do
      :ok = Fleet.subscribe()
      :ok = Changed.subscribe()
    end

    snapshots = Fleet.snapshots()

    {:ok,
     socket
     |> assign(
       page_title: "Sources",
       query: %{},
       tenant: nil,
       tenant_input: "",
       tenant_error: nil,
       cursor: nil,
       name: nil,
       list_key: :unset,
       page: nil,
       detail: nil,
       write: nil,
       statuses: Map.new(snapshots, &{&1.node_id, &1.status})
     )
     |> put_facts(Map.new(snapshots, &{&1.node_id, &1.facts}))}
  end

  defp put_facts(socket, facts) do
    assign(socket,
      facts: facts,
      storage: Sources.storage(facts),
      routes_on: Sources.routes_on(facts),
      config: Sources.from_config(facts)
    )
  end

  @impl true
  def handle_params(params, _uri, socket) do
    query =
      for key <- @params, value = params[key], value not in [nil, ""], into: %{}, do: {key, value}

    {tenant, tenant_input, tenant_error} =
      case query["tenant"] do
        nil ->
          {nil, socket.assigns.tenant_input, nil}

        input ->
          case Directory.tenant_id(input) do
            {:ok, id} -> {id, id, nil}
            {:error, sentence} -> {nil, input, sentence}
          end
      end

    cursor = if tenant, do: query["cursor"]
    name = if tenant, do: query["source"]
    list_key = {tenant, cursor}
    old = socket.assigns

    socket =
      assign(socket,
        query: query,
        tenant: tenant,
        tenant_input: tenant_input,
        tenant_error: tenant_error,
        cursor: cursor,
        name: name,
        list_key: list_key
      )
      |> drop_write()

    socket =
      cond do
        list_key != old.list_key and tenant ->
          socket
          |> assign(page: nil, detail: name && :loading)
          |> Refresh.hold(cursor != nil)
          |> Refresh.now()

        list_key != old.list_key ->
          socket |> assign(page: nil, detail: nil) |> Refresh.hold(false)

        name != old.name ->
          read_source(socket)

        true ->
          socket
      end

    {:noreply, socket}
  end

  # What the panel shows: a source's name, `:new` for the New form, or nothing.
  defp panel_subject(%{name: name}) when is_binary(name), do: name
  defp panel_subject(%{tenant: tenant, query: %{"new" => "1"}}) when is_binary(tenant), do: :new
  defp panel_subject(_assigns), do: nil

  # Whose panel a write belongs to: the tenant, and its source's name or `:new`.
  defp panel_key(assigns), do: {assigns.tenant, panel_subject(assigns)}

  # A write's result is shown in its panel. One the operator has seen there is
  # dropped when they leave it; one that finished while they were elsewhere
  # stays above the list until they open its source or dismiss it.
  defp drop_write(%{assigns: %{write: %{subject: subject} = write}} = socket) do
    cond do
      subject == panel_key(socket.assigns) -> assign(socket, :write, %{write | seen: true})
      write.seen and not write.running -> assign(socket, :write, nil)
      true -> socket
    end
  end

  defp drop_write(socket), do: socket

  # ── reads ──────────────────────────────────────────────────────────────────

  @impl Refresh
  def read(socket) do
    %{operator: operator, tenant: tenant, cursor: cursor, name: name} = socket.assigns

    fn ->
      %{
        key: {tenant, cursor},
        page: tenant && Sources.list(operator, tenant, cursor: cursor),
        name: name,
        detail: tenant && name && Sources.get(operator, tenant, name)
      }
    end
  end

  @impl Refresh
  def loaded({:ok, %{key: key, page: page, name: name, detail: detail}}, socket) do
    cond do
      refused?(page) or refused?(detail) -> Auth.token_refused(socket)
      key != socket.assigns.list_key -> socket
      true -> socket |> assign(:page, page) |> put_detail(name, detail)
    end
  end

  def loaded({:exit, _reason}, socket),
    do: assign(socket, :page, {:error, "The console could not read the sources."})

  # A read of a source the operator has since closed or left is dropped.
  defp put_detail(%{assigns: %{name: name}} = socket, name, detail) when is_binary(name),
    do: assign(socket, :detail, detail)

  defp put_detail(socket, _name, _detail), do: socket

  defp read_source(%{assigns: %{name: nil}} = socket), do: assign(socket, :detail, nil)

  # The source read again keeps what the panel shows until the read lands.
  defp read_source(socket) do
    %{tenant: tenant, name: name, detail: detail} = socket.assigns
    shown = if match?({:ok, %{name: ^name}}, detail), do: detail, else: :loading

    if connected?(socket) do
      operator = socket.assigns.operator

      socket
      |> assign(:detail, shown)
      |> start_async(:source, fn -> {name, Sources.get(operator, tenant, name)} end)
    else
      assign(socket, :detail, shown)
    end
  end

  @impl true
  def handle_async(:source, {:ok, {name, detail}}, socket) do
    if refused?(detail),
      do: {:noreply, Auth.token_refused(socket)},
      else: {:noreply, put_detail(socket, name, detail)}
  end

  def handle_async(:source, {:exit, _reason}, %{assigns: %{name: nil}} = socket),
    do: {:noreply, socket}

  def handle_async(:source, {:exit, _reason}, socket),
    do: {:noreply, assign(socket, :detail, {:error, "The console could not read this source."})}

  def handle_async(:write, {:ok, outcome}, socket) do
    {result, error} =
      case outcome do
        %Write.Result{} = result -> {result, nil}
        {:ok, %Write.Result{} = result} -> {result, nil}
        {:error, %Error{} = error} -> {nil, error}
      end

    if token_refused?(result, error) do
      {:noreply, Auth.token_refused(socket)}
    else
      write = %{
        socket.assigns.write
        | running: false,
          result: result,
          error: error,
          seen: socket.assigns.write.subject == panel_key(socket.assigns)
      }

      socket = socket |> assign(:write, write) |> follow(write)
      {:noreply, socket |> assign(:write, settle(socket.assigns.write)) |> Refresh.now()}
    end
  end

  def handle_async(:write, {:exit, _reason}, socket) do
    write = %{
      socket.assigns.write
      | running: false,
        error: "The console could not make this write.",
        seen: socket.assigns.write.subject == panel_key(socket.assigns)
    }

    {:noreply, assign(socket, :write, write)}
  end

  # A create or a save that a node applied belongs to its source's panel from
  # now on, wherever the operator is; once every node applied it, the spec
  # (which may hold a secret the operator typed) is no longer kept: nothing
  # is left to retry.
  defp settle(%{action: {action, _spec}, result: %Write.Result{} = result} = write)
       when action in [:create, :save] do
    write =
      if Enum.any?(result.outcomes, &(&1.result == :applied)),
        do: %{write | subject: {write.tenant, write.name}},
        else: write

    if result.status == :applied, do: %{write | action: {action, nil}}, else: write
  end

  defp settle(write), do: write

  defp token_refused?(%Write.Result{outcomes: outcomes}, _error),
    do: Enum.any?(outcomes, &match?(%{error: %Error{kind: :unauthorized}}, &1))

  defp token_refused?(nil, error), do: match?(%Error{kind: :unauthorized}, error)

  # A source a node took from the editor opens in the panel, its result above
  # it, while the operator is still in that editor.
  defp follow(socket, %{
         action: {action, _spec},
         tenant: tenant,
         name: name,
         subject: subject,
         result: %Write.Result{} = result
       })
       when action in [:create, :save] do
    %{query: query} = socket.assigns
    in_editor? = query["edit"] == "1" or query["new"] == "1"

    if in_editor? and subject == panel_key(socket.assigns) and
         Enum.any?(result.outcomes, &(&1.result == :applied)) do
      socket
      |> assign(:write, %{socket.assigns.write | subject: {tenant, name}})
      |> push_patch(to: sources_path(query, %{"source" => name, "edit" => nil, "new" => nil}))
    else
      socket
    end
  end

  defp follow(socket, _write), do: socket

  defp running?(%{running: true}), do: true
  defp running?(_write), do: false

  # One write at a time, in a task: the page stays live while the nodes answer.
  # `subject` is the panel it belongs to (`panel_key/1`).
  defp start_write(socket, {tenant, _} = subject, name, action, only \\ nil) do
    if running?(socket.assigns.write) do
      socket
    else
      operator = socket.assigns.operator
      opts = if only, do: [only: only], else: []

      run =
        case action do
          {:create, spec} ->
            fn -> Changes.create(operator, tenant, name, spec, opts) end

          {:save, spec} ->
            fn -> Changes.save(operator, tenant, name, spec, opts) end

          :delete ->
            fn -> Changes.delete(operator, tenant, name, opts) end

          :dead_letter_delete ->
            fn -> Changes.delete(operator, tenant, name, [deliveries: :dead_letter] ++ opts) end
        end

      socket
      |> assign(:write, %{
        name: name,
        tenant: tenant,
        subject: subject,
        action: action,
        running: true,
        result: nil,
        error: nil,
        seen: false
      })
      |> start_async(:write, run)
    end
  end

  defp refused?({:ok, %{failed: failed}}),
    do: Enum.any?(failed, &match?({_id, %Error{kind: :unauthorized}}, &1))

  defp refused?({:error, %Error{kind: :unauthorized}}), do: true
  defp refused?(_result), do: false

  # ── messages ───────────────────────────────────────────────────────────────

  @impl true
  # A paged list holds still, but the open source's panel follows its source.
  def handle_info({:changed, :source, key}, %{assigns: %{tenant: tenant}} = socket)
      when is_binary(tenant) do
    %{cursor: cursor, name: name} = socket.assigns

    case key do
      {^tenant, changed} ->
        socket = Refresh.dirty(socket)

        if cursor && name == changed,
          do: {:noreply, read_source(socket)},
          else: {:noreply, socket}

      :all ->
        socket = Refresh.dirty(socket)
        if cursor && name, do: {:noreply, read_source(socket)}, else: {:noreply, socket}

      _other_tenant ->
        {:noreply, socket}
    end
  end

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

  # The editor's reviewed source, to write.
  def handle_info({:source_write, action, name, spec}, %{assigns: %{tenant: tenant}} = socket)
      when action in [:create, :save] and is_binary(tenant),
      do: {:noreply, start_write(socket, panel_key(socket.assigns), name, {action, spec})}

  def handle_info(_message, socket), do: {:noreply, socket}

  # ── events ─────────────────────────────────────────────────────────────────

  @impl true
  def handle_event("tenant-change", %{"tenant" => input}, socket),
    do: {:noreply, assign(socket, tenant_input: input, tenant_error: nil)}

  def handle_event("open-tenant", %{"tenant" => input}, socket) do
    case Directory.tenant_id(input) do
      {:ok, id} ->
        {:noreply, push_patch(socket, to: sources_path(%{}, %{"tenant" => id}))}

      {:error, sentence} ->
        {:noreply, assign(socket, tenant_input: input, tenant_error: sentence)}
    end
  end

  def handle_event("reload-source", _params, socket), do: {:noreply, read_source(socket)}

  def handle_event("delete-source", _params, %{assigns: %{name: name}} = socket)
      when is_binary(name),
      do: {:noreply, start_write(socket, panel_key(socket.assigns), name, :delete)}

  # The nodes that refused the delete for their deliveries, asked again to
  # dead-letter them first.
  def handle_event("dead-letter-delete", _params, %{assigns: %{write: %{} = write}} = socket) do
    case holding_deliveries(write) do
      [] ->
        {:noreply, socket}

      outcomes ->
        only = Enum.flat_map(outcomes, & &1.group)
        {:noreply, start_write(socket, write.subject, write.name, :dead_letter_delete, only)}
    end
  end

  def handle_event(
        "retry-write",
        %{"nodes" => nodes},
        %{assigns: %{write: %{} = write}} = socket
      ),
      do:
        {:noreply,
         start_write(
           socket,
           write.subject,
           write.name,
           write.action,
           String.split(nodes, ",", trim: true)
         )}

  def handle_event("dismiss-write", _params, %{assigns: %{write: %{running: false}}} = socket),
    do: {:noreply, assign(socket, :write, nil)}

  def handle_event(event, _params, socket)
      when event in ~w(delete-source dead-letter-delete retry-write dismiss-write),
      do: {:noreply, socket}

  # The outcomes of a finished delete whose node refused for its deliveries.
  defp holding_deliveries(%{action: action, running: false, result: %Write.Result{} = result})
       when action in [:delete, :dead_letter_delete] do
    Enum.filter(
      result.outcomes,
      &match?(%{result: :failed, error: %Error{code: "source_has_deliveries"}}, &1)
    )
  end

  defp holding_deliveries(_write), do: []

  # ── addresses ──────────────────────────────────────────────────────────────

  # The page's address: the current parameters with `changes` (a nil drops
  # one), in a fixed order.
  defp sources_path(query, changes) do
    query = Map.merge(query, changes)
    query = for key <- @params, value = query[key], value not in [nil, ""], do: {key, value}
    if query == [], do: ~p"/sources", else: ~p"/sources?#{query}"
  end

  defp close_path(query),
    do: sources_path(query, %{"source" => nil, "edit" => nil, "new" => nil})

  # ── render ─────────────────────────────────────────────────────────────────

  @impl true
  def render(assigns) do
    storage = assigns.storage
    read_only? = match?({:error, :read_only}, assigns.page) or read_only?(storage)
    write = assigns.write
    key = panel_key(assigns)
    panel_write = if write && write.subject == key, do: write
    created_route? = created_route?(panel_write, assigns.routes_on)

    assigns =
      assign(assigns,
        read_only?: read_only?,
        editing?: assigns.query["edit"] == "1" and assigns.name != nil,
        new?: panel_subject(assigns) == :new and not read_only?,
        editable?: match?({:ok, %{source: %{}}}, assigns.detail) and not read_only?,
        panel_write: panel_write,
        other_write: if(write && write.subject != key && !write.seen, do: write),
        running: running?(write),
        created_route?: created_route?
      )

    ~H"""
    <Layouts.app flash={@flash} socket={@socket} current={:sources}>
      <:header>
        <.page_header title="Sources">
          A tenant's webhook endpoints as the nodes hold them, and the ones their config files define.
          <:action :if={@tenant && !@read_only?}>
            <.link
              id="source-new"
              patch={sources_path(@query, %{"source" => nil, "edit" => nil, "new" => "1"})}
              class="btn btn-primary btn-sm"
            >
              <.icon name="hero-plus-micro" class="size-4" /> New source
            </.link>
          </:action>
          <:filters>
            <.filter_bar id="sources-filter" phx-change="tenant-change" phx-submit="open-tenant">
              <div class="flex flex-col gap-1">
                <div class="flex items-center gap-2">
                  <input
                    id="sources-tenant"
                    type="text"
                    name="tenant"
                    value={@tenant_input}
                    placeholder="Tenant id"
                    aria-label="Tenant id"
                    autocomplete="off"
                    spellcheck="false"
                    aria-invalid={@tenant_error && "true"}
                    aria-describedby={@tenant_error && "sources-tenant-error"}
                    class={["input input-sm w-56 font-mono", @tenant_error && "input-error"]}
                  />
                  <button type="submit" class="btn btn-sm">Show sources</button>
                </div>
                <p
                  :if={@tenant_error}
                  id="sources-tenant-error"
                  role="alert"
                  class="flex items-center gap-1.5 text-sm"
                >
                  <.icon name="hero-exclamation-circle-micro" class="size-4 shrink-0 text-error" />
                  {@tenant_error}
                </p>
              </div>
            </.filter_bar>
          </:filters>
        </.page_header>
      </:header>

      <div class="space-y-10">
        <.other_write :if={@other_write} write={@other_write} facts={@facts} routes_on={@routes_on} />

        <.storage_notes storage={@storage} read_only?={@read_only?} />

        <.api_sources
          :if={!@read_only?}
          tenant={@tenant}
          page={@page}
          cursor={@cursor}
          query={@query}
          facts={@facts}
          list_changed={@list_changed}
        />

        <.config_sources config={@config} facts={@facts} />
      </div>

      <.panel
        :if={@name || @new?}
        id="source-panel"
        title={panel_title(@name, @editing?)}
        close={close_path(@query)}
      >
        <:subtitle :if={@name && match?({:ok, _}, @detail)}>
          <.status kind={:convergence} state={elem(@detail, 1).convergence.status} />
        </:subtitle>

        <.source_write
          :if={@panel_write}
          write={@panel_write}
          facts={@facts}
          routes_on={@routes_on}
        />

        <.live_component
          :if={@new? or (@editing? and @editable?)}
          module={EditorComponent}
          id="source-editor"
          tenant={@tenant}
          source={if @editing?, do: elem(@detail, 1)}
          close={if @editing?, do: sources_path(@query, %{"edit" => nil}), else: close_path(@query)}
          write={@panel_write}
          running={@running}
        />

        <%!-- While an edit waits for the source, or it cannot be read, the panel says so. --%>
        <.source_detail
          :if={@name && !(@editing? and @editable?)}
          tenant={@tenant}
          name={@name}
          detail={@detail}
          facts={@facts}
          routes_on={@routes_on}
          route_note={!@created_route?}
          editable={@editable?}
        />

        <.confirm
          :if={@name && !@editing? && @editable?}
          id="source-delete"
          title={"Delete source #{@name}?"}
          verb={"Delete source #{@name}"}
          on_confirm="delete-source"
        >
          It is removed from {names(holding(elem(@detail, 1)))}. Hooks posted to it are refused once
          it is gone. A node that still holds deliveries for it refuses, and says how many.<span :if={
            shared?(elem(@detail, 1))
          }> Through a shared store, only the node asked checks its own queue.</span>
        </.confirm>

        <:footer :if={@name && !@editing? && @editable?}>
          <.link
            id="source-edit"
            patch={sources_path(@query, %{"edit" => "1"})}
            class="btn btn-sm"
          >
            <.icon name="hero-pencil-square-micro" class="size-4" /> Edit
          </.link>
          <button
            id="source-delete-button"
            type="button"
            class="btn btn-ghost btn-sm"
            phx-click={open_confirm("source-delete")}
            disabled={@running}
          >
            <.icon name="hero-trash-micro" class="size-4" /> Delete
          </button>
        </:footer>
      </.panel>
    </Layouts.app>
    """
  end

  # The nodes that hold a source, by the groups that answered with it.
  defp holding(detail),
    do: for(%{answer: {:ok, _}, group: group} <- detail.nodes, id <- group, do: id)

  defp shared?(detail), do: Enum.any?(detail.nodes, &match?(%{group: [_, _ | _]}, &1))

  # A create a node applied, on a fleet where a hook needs a route.
  defp created_route?(%{action: {:create, _}, result: %Write.Result{outcomes: outcomes}}, [_ | _]),
       do: Enum.any?(outcomes, &(&1.result == :applied))

  defp created_route?(_write, _routes_on), do: false

  attr :write, :map, required: true
  attr :facts, :map, required: true
  attr :routes_on, :list, required: true

  # The panel's write: running, then each node's answer, kept on the page; a
  # delete refused for the source's deliveries, with the choice to dead-letter
  # them; a created source's route.
  defp source_write(assigns) do
    %{write: write} = assigns
    holding = holding_deliveries(write)
    source_id = "#{write.tenant}.#{write.name}"

    path =
      case Sources.ingest_paths(assigns.facts, write.tenant, source_id) do
        [%{path: path}] -> path
        _none_or_several -> nil
      end

    assigns =
      assign(assigns,
        holding: holding,
        holding_ids: Enum.flat_map(holding, & &1.group),
        created_route?: created_route?(write, assigns.routes_on),
        route_query: new_route(write.tenant, source_id, path)
      )

    ~H"""
    <div id="source-write" class="mb-5 space-y-3">
      <p :if={@write.running} id="source-writing" role="status" class="text-base-content/70">
        Writing to the nodes…
      </p>
      <.write_result
        :if={@write.result}
        id="source-result"
        result={@write.result}
        retry="retry-write"
      />
      <.error
        :if={@write.error}
        id="source-write-error"
        title="The source was not written"
        error={@write.error}
      />

      <section
        :if={@created_route?}
        id="source-created-route"
        class="space-y-2 rounded-box border border-base-300 bg-base-200 px-4 py-3"
      >
        <p class="flex items-start gap-2">
          <.icon name="hero-information-circle-micro" class="mt-0.5 size-4 shrink-0 text-info" />
          <span>Hooks reach this source only through an enabled route.</span>
        </p>
        <.link
          id="source-created-route-link"
          navigate={~p"/routes?#{@route_query}"}
          class="btn btn-sm"
        >
          Create a route
        </.link>
      </section>

      <section
        :if={@holding != []}
        id="source-has-deliveries"
        class="space-y-2 rounded-box border border-base-300 bg-base-200 px-4 py-3"
      >
        <p class="flex items-start gap-2">
          <.icon name="hero-exclamation-triangle-micro" class="mt-0.5 size-4 shrink-0 text-warning" />
          <span>The source was not deleted where its queue still holds deliveries:</span>
        </p>
        <ul class="ml-6 space-y-0.5">
          <li :for={outcome <- @holding} data-node={outcome.node_id}>
            <span class="font-mono">{outcome.node_id}</span>: {outcome.error.pending || 0} pending, {outcome.error.inflight ||
              0} in flight
          </li>
        </ul>
        <button
          id="source-dead-letter"
          type="button"
          class="btn btn-sm"
          phx-click={open_confirm("source-dead-letter-confirm")}
        >
          Dead-letter them and delete
        </button>
        <.confirm
          id="source-dead-letter-confirm"
          title={"Dead-letter the deliveries and delete #{@write.name}?"}
          verb={"Dead-letter and delete #{@write.name}"}
          on_confirm="dead-letter-delete"
        >
          On {names(@holding_ids)}, the deliveries waiting for this source are dead-lettered now and
          the source is deleted; the ones in flight settle on their own. A node without the dispatch
          role cannot dead-letter them and refuses.
        </.confirm>
      </section>
    </div>
    """
  end

  attr :write, :map, required: true
  attr :facts, :map, required: true
  attr :routes_on, :list, required: true

  # A write that finished, or still runs, while its panel is closed: above
  # the list, until its source is opened or it is dismissed.
  defp other_write(assigns) do
    ~H"""
    <section id="source-write-other" aria-label="A write of a source" class="space-y-2">
      <div class="flex flex-wrap items-center gap-3">
        <h2 class="font-medium">
          Source <span class="font-mono">{@write.name}</span>
          of <span class="font-mono">{@write.tenant}</span>
        </h2>
        <.link
          :if={@write.action not in [:delete, :dead_letter_delete]}
          patch={~p"/sources?#{[tenant: @write.tenant, source: @write.name]}"}
          class="btn btn-sm"
        >
          Open source {@write.name}
        </.link>
        <button
          :if={!@write.running}
          id="source-write-dismiss"
          type="button"
          class="btn btn-ghost btn-sm"
          phx-click="dismiss-write"
        >
          Dismiss
        </button>
      </div>
      <.source_write write={@write} facts={@facts} routes_on={@routes_on} />
    </section>
    """
  end

  defp panel_title(nil, _editing), do: "New source"
  defp panel_title(name, true), do: "Edit #{name}"
  defp panel_title(name, false), do: name

  # Every node whose facts are known keeps only its config file's sources.
  defp read_only?(%{static: [_ | _], node: [], shared: []}), do: true
  defp read_only?(_storage), do: false

  attr :storage, :map, required: true
  attr :read_only?, :boolean, required: true

  defp storage_notes(assigns) do
    ~H"""
    <div class="space-y-2">
      <p
        :if={@read_only?}
        id="sources-read-only"
        class="flex max-w-prose items-start gap-2 text-sm text-base-content/70"
      >
        <.icon name="hero-information-circle-micro" class="mt-0.5 size-4 shrink-0 text-info" />
        <span>
          Sources come from each node's config file on this fleet; the API cannot change them.
        </span>
      </p>
      <p
        :if={!@read_only? and @storage.static != []}
        id="sources-static"
        class="flex max-w-prose items-start gap-2 text-sm text-base-content/70"
      >
        <.icon name="hero-information-circle-micro" class="mt-0.5 size-4 shrink-0 text-info" />
        <span>
          {names(@storage.static)} {if length(@storage.static) == 1, do: "takes", else: "take"} sources from {if length(
                                                                                                                   @storage.static
                                                                                                                 ) ==
                                                                                                                   1,
                                                                                                                 do:
                                                                                                                   "its",
                                                                                                                 else:
                                                                                                                   "their"} config file
          only: the API cannot change them there.
        </span>
      </p>
      <p
        :if={!@read_only? and @storage.node != []}
        id="sources-per-node"
        class="flex max-w-prose items-start gap-2 text-sm text-base-content/70"
      >
        <.icon name="hero-information-circle-micro" class="mt-0.5 size-4 shrink-0 text-info" />
        <span>
          <%= if @storage.shared == [] and @storage.static == [] do %>
            Each node keeps the sources made through its API in its own store: one made on a
            node is that node's alone.
          <% else %>
            On {names(@storage.node)}, each node keeps the sources made through its API in its
            own store: one made on a node is that node's alone.
          <% end %>
        </span>
      </p>
    </div>
    """
  end

  attr :tenant, :string, default: nil
  attr :page, :any, required: true
  attr :cursor, :string, default: nil
  attr :query, :map, required: true
  attr :facts, :map, required: true
  attr :list_changed, :boolean, required: true

  defp api_sources(assigns) do
    ~H"""
    <section id="sources-list" aria-labelledby="sources-list-title" class="space-y-3">
      <h2 id="sources-list-title" class="text-base font-semibold">
        <%= if @tenant do %>
          API-managed sources of <span class="font-mono">{@tenant}</span>
        <% else %>
          API-managed sources
        <% end %>
      </h2>
      <%= case {@tenant, @page} do %>
        <% {nil, _page} -> %>
          <.empty id="sources-no-tenant" icon="hero-inbox-arrow-down">
            Type a tenant's id above to list the sources made for it through the API.
          </.empty>
        <% {_tenant, nil} -> %>
          <.skeleton id="sources-loading" shape={:table} rows={3} />
        <% {_tenant, {:error, error}} -> %>
          <.error
            id="sources-error"
            title="The sources could not be read"
            error={error}
            retry="refresh"
          />
          <.link :if={@cursor} patch={sources_path(@query, %{"cursor" => nil})} class="btn btn-sm">
            First page
          </.link>
        <% {_tenant, {:ok, %{asked: []}}} -> %>
          <.empty id="sources-no-node" icon="hero-inbox-arrow-down">
            No node of this fleet has answered with a source store the API can write to.
          </.empty>
        <% {_tenant, {:ok, %{asked: asked, failed: [{_id, error} | _] = failed}}}
           when length(failed) == length(asked) -> %>
          <.error
            id="sources-error"
            title="The sources could not be read"
            error={error}
            retry="refresh"
          />
        <% {tenant, {:ok, page}} -> %>
          <.partial_banner
            :if={page.failed != []}
            id="sources-partial"
            answered={length(page.asked) - length(page.failed)}
            total={length(page.asked)}
            missing={Enum.map(page.failed, &elem(&1, 0))}
          />
          <.changed_banner :if={@list_changed} id="sources-changed" />
          <.data_table
            id="sources"
            rows={page.entries}
            row_id={&"source-row-#{&1.name}"}
            row_click={
              &JS.patch(sources_path(@query, %{"source" => &1.name, "edit" => nil, "new" => nil}))
            }
          >
            <:col :let={entry} label="Name"><span class="font-mono">{entry.name}</span></:col>
            <:col :let={entry} label="Source id">
              <span class="font-mono">{entry.source["source_id"]}</span>
            </:col>
            <:col :let={entry} label="Ingest path">
              <.ingest_path paths={Sources.ingest_paths(@facts, tenant, entry.source["source_id"])} />
            </:col>
            <:col :let={entry} label="Verifier">
              <span class="font-mono">{verifier(entry.source)}</span>
            </:col>
            <:col :let={entry} label="Sinks">
              <span class="font-mono">{sinks(entry.source)}</span>
            </:col>
            <:col :let={entry} label="On verify failure">
              {on_verify_failure(entry.source)}
            </:col>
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
              <.empty id="sources-none" icon="hero-inbox-arrow-down">
                <%= if @cursor do %>
                  No source of {tenant} after {@cursor}.
                <% else %>
                  No source has been made for {tenant} through the API. Its hooks reach the
                  config file's sources below, as this fleet routes them.
                <% end %>
                <:action>
                  <.link
                    patch={sources_path(@query, %{"cursor" => nil, "new" => "1"})}
                    class="btn btn-sm"
                  >
                    New source for {tenant}
                  </.link>
                </:action>
              </.empty>
            </:empty>
          </.data_table>
          <nav
            :if={@cursor || page.next_cursor}
            aria-label="Pages of the sources"
            class="flex items-center gap-2"
          >
            <.link
              :if={@cursor}
              id="sources-first"
              patch={sources_path(@query, %{"cursor" => nil, "source" => nil, "edit" => nil})}
              class="btn btn-ghost btn-sm"
            >
              First page
            </.link>
            <.link
              :if={page.next_cursor}
              id="sources-next"
              patch={
                sources_path(@query, %{
                  "cursor" => page.next_cursor,
                  "source" => nil,
                  "edit" => nil
                })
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

  attr :config, :map, required: true
  attr :facts, :map, required: true

  defp config_sources(assigns) do
    ~H"""
    <section id="sources-config" aria-labelledby="sources-config-title" class="space-y-3">
      <h2 id="sources-config-title" class="text-base font-semibold">From the config file</h2>
      <p class="max-w-prose text-base-content/70">
        These sources are defined in a node's config file. The sources API does not serve them,
        so they cannot be changed here: a node's Config tab shows how each is set.
      </p>
      <.data_table id="config-sources" rows={@config.sources} row_id={&"config-source-#{&1.id}"}>
        <:col :let={source} label="Source id"><span class="font-mono">{source.id}</span></:col>
        <:col :let={source} label="Ingest path">
          <.ingest_path paths={
            Sources.ingest_paths(Map.take(@facts, source.nodes), "default", source.id)
          } />
        </:col>
        <:col :let={source} label="Defined on">
          <span class="flex flex-wrap gap-x-3">
            <.link
              :for={node_id <- source.nodes}
              navigate={~p"/nodes/#{node_id}?#{[tab: "config"]}"}
              class="link link-hover font-mono"
            >
              {node_id}
            </.link>
          </span>
        </:col>
        <:empty>
          <.empty id="config-sources-none" icon="hero-document-text">
            No node that answered defines a source in its config file.
          </.empty>
        </:empty>
      </.data_table>
      <p
        :if={@config.total > length(@config.sources) or @config.cut != []}
        id="config-sources-cut"
        class="text-sm text-base-content/70"
      >
        Showing {length(@config.sources)} of the sources the nodes report.<span :for={
          {node_id, count} <- @config.cut
        }>{node_id}'s config file defines {count}.</span>
      </p>
    </section>
    """
  end

  attr :paths, :list, required: true

  # Where a hook is posted: one path when the edge nodes route alike, else
  # each path with its nodes.
  defp ingest_path(assigns) do
    ~H"""
    <%= case @paths do %>
      <% [] -> %>
        <span class="text-base-content/70">No edge node has answered</span>
      <% [%{path: nil}] -> %>
        <span class="text-base-content/70">Set by the fleet's resolver</span>
      <% [%{path: path}] -> %>
        <span class="font-mono">{path}</span>
      <% paths -> %>
        <ul class="space-y-0.5">
          <li :for={%{path: path, nodes: nodes} <- paths}>
            <span class="font-mono">{path || "Set by the resolver"}</span>
            <span class="text-sm text-base-content/70">on {names(nodes)}</span>
          </li>
        </ul>
    <% end %>
    """
  end

  attr :tenant, :string, required: true
  attr :name, :string, required: true
  attr :detail, :any, required: true
  attr :facts, :map, required: true
  attr :routes_on, :list, required: true
  attr :route_note, :boolean, default: true, doc: "whether the summary says a hook needs a route"
  attr :editable, :boolean, default: false

  defp source_detail(assigns) do
    ~H"""
    <div id="source-detail" class="space-y-5">
      <%= case @detail do %>
        <% {:ok, detail} -> %>
          <.partial_banner
            :if={detail.failed != []}
            id="source-partial"
            answered={length(detail.asked) - length(detail.failed)}
            total={length(detail.asked)}
            missing={Enum.map(detail.failed, &elem(&1, 0))}
          />

          <p :if={detail.lacking != []} id="source-lacking" class="flex items-start gap-2">
            <.icon name="hero-exclamation-triangle-micro" class="mt-0.5 size-4 shrink-0 text-warning" />
            <span>
              <span class="font-mono">{names(detail.lacking)}</span>
              {if length(detail.lacking) == 1, do: "lacks", else: "lack"} this source.<span :if={
                @editable
              }> Edit and save it to create it there: a redacted entry cannot be copied from one node to another.</span>
            </span>
          </p>

          <p :if={detail.convergence.status == :shared} class="text-sm text-base-content/70">
            Shared: {names(Enum.flat_map(detail.nodes, & &1.group))} read it from one store.
          </p>

          <.source_summary
            :if={detail.source}
            tenant={@tenant}
            source={detail.source}
            facts={@facts}
            routes_on={if @route_note, do: @routes_on, else: []}
          />

          <.empty :if={!detail.source} id="source-unheld">
            No node that answered holds this source.
          </.empty>

          <%= case defined(detail) do %>
            <% [] -> %>
            <% [%{value: value}] -> %>
              <.json id="source-json" value={Sources.shown(value)} label="As the nodes hold it" />
            <% [first, second | _] = copies -> %>
              <div id="source-copies" class="space-y-3">
                <h3 class="font-medium">How the nodes differ</h3>
                <.diff
                  id="source-diff"
                  before={Sources.shown(first.value)}
                  after={Sources.shown(second.value)}
                  before_label={"On " <> names(first.nodes)}
                  after_label={"On " <> names(second.nodes)}
                />
                <.json
                  :for={copy <- copies}
                  id={"source-json-#{hd(copy.nodes)}"}
                  value={Sources.shown(copy.value)}
                  label={"On " <> names(copy.nodes)}
                />
              </div>
          <% end %>

          <div class="space-y-2">
            <h3 class="font-medium">On each node</h3>
            <.data_table id="source-nodes" rows={detail.nodes} row_id={&"source-node-#{&1.through}"}>
              <:col :let={node} label="Nodes">
                <span class="font-mono">
                  {Enum.join(node.group, ", ")}<span
                    :if={length(node.group) > 1}
                    class="text-base-content/70"
                  > through {node.through}</span>
                </span>
              </:col>
              <:col :let={node} label="Revision" numeric>{revision(node.answer)}</:col>
              <:col :let={node} label="State"><.node_state answer={node.answer} /></:col>
            </.data_table>
          </div>
        <% {:error, %Error{kind: :not_found}} -> %>
          <.empty id="source-not-found" icon="hero-inbox-arrow-down">
            No node has a source <span class="font-mono">{@name}</span>
            for <span class="font-mono">{@tenant}</span>.
          </.empty>
        <% {:error, :read_only} -> %>
          <.empty id="source-read-only" icon="hero-inbox-arrow-down">
            Sources come from each node's config file on this fleet; the API cannot change them.
          </.empty>
        <% {:error, error} -> %>
          <.error
            id="source-error"
            title="This source could not be read"
            error={error}
            retry="reload-source"
          />
        <% _loading -> %>
          <.skeleton id="source-loading" shape={:kv} rows={6} />
      <% end %>
    </div>
    """
  end

  attr :tenant, :string, required: true
  attr :source, :map, required: true
  attr :facts, :map, required: true
  attr :routes_on, :list, required: true

  defp source_summary(assigns) do
    paths = Sources.ingest_paths(assigns.facts, assigns.tenant, assigns.source["source_id"])

    path =
      case paths do
        [%{path: path}] -> path
        _none_or_several -> nil
      end

    assigns = assign(assigns, paths: paths, path: path)

    ~H"""
    <.kv>
      <:item label="Tenant">
        <.link navigate={~p"/tenants/#{@tenant}"} class="link link-hover font-mono">
          {@tenant}
        </.link>
      </:item>
      <:item label="Name"><span class="font-mono">{@source["name"]}</span></:item>
      <:item label="Source id"><span class="font-mono">{@source["source_id"]}</span></:item>
      <:item label="Ingest path"><.ingest_path paths={@paths} /></:item>
      <:item label="Verifier"><span class="font-mono">{verifier(@source)}</span></:item>
      <:item label="Sinks"><span class="font-mono">{sinks(@source)}</span></:item>
    </.kv>

    <section
      :if={@routes_on != []}
      id="source-route-note"
      class="space-y-2 rounded-box border border-base-300 bg-base-200 px-4 py-3"
    >
      <p class="flex items-start gap-2">
        <.icon name="hero-information-circle-micro" class="mt-0.5 size-4 shrink-0 text-info" />
        <span>
          This fleet admits a hook only through an enabled route: a source takes none until a
          route admits its path.
        </span>
      </p>
      <div class="flex flex-wrap gap-2">
        <.link
          :if={@path && !String.contains?(@path, "{tenant}")}
          id="source-test-path"
          navigate={~p"/routes?#{[tab: "test", method: "POST", path: @path]}"}
          class="btn btn-sm"
        >
          Test this path
        </.link>
        <.link
          id="source-create-route"
          navigate={~p"/routes?#{new_route(@tenant, @source["source_id"], @path)}"}
          class="btn btn-sm"
        >
          Create a route
        </.link>
      </div>
    </section>
    """
  end

  # The New route form's prefill: the tenant, the source and its path, with a
  # `{tenant}` placeholder written as the route's `:tenant` segment.
  defp new_route(tenant, source_id, path) do
    path = path && String.replace(path, "{tenant}", ":tenant")

    for {key, value} <- [new: "1", tenant: tenant, source_id: source_id, path: path],
        value not in [nil, ""],
        do: {key, value}
  end

  attr :answer, :any, required: true

  defp node_state(%{answer: {:ok, _source}} = assigns) do
    ~H"""
    <span class="inline-flex items-center gap-1.5">
      <.icon name="hero-check-micro" class="size-4 shrink-0 text-success" /> Holds it
    </span>
    """
  end

  defp node_state(%{answer: :missing} = assigns) do
    ~H"""
    <span class="inline-flex items-center gap-1.5">
      <.icon name="hero-exclamation-triangle-micro" class="size-4 shrink-0 text-warning" />
      Lacks this source
    </span>
    """
  end

  defp node_state(%{answer: {:error, error}} = assigns) do
    assigns = assign(assigns, :sentence, Error.message(error))

    ~H"""
    <span class="inline-flex items-center gap-1.5">
      <.icon name="hero-exclamation-circle-micro" class="size-4 shrink-0 text-error" />
      {@sentence}
    </span>
    """
  end

  # ── formatting ─────────────────────────────────────────────────────────────

  @doc false
  @spec verifier(map()) :: String.t()
  def verifier(%{"verify" => %{"type" => type}}) when is_binary(type), do: type
  def verifier(_source), do: "—"

  @doc false
  @spec sinks(map()) :: String.t()
  def sinks(%{"sinks" => [_ | _] = sinks}) do
    Enum.map_join(sinks, ", ", fn
      %{"type" => type} when is_binary(type) -> type
      %{"module" => module} when is_binary(module) -> module
      _other -> "?"
    end)
  end

  def sinks(_source), do: "—"

  defp on_verify_failure(%{"on_verify_failure" => value}) when is_binary(value), do: value
  defp on_verify_failure(_source), do: "The node's default"

  defp revision({:ok, %{"revision" => revision}}), do: revision
  defp revision(_answer), do: "—"

  # The entries the nodes hold, each with its nodes: two or more is a
  # difference worth a diff.
  defp defined(detail), do: Enum.reject(detail.convergence.values, &is_nil(&1.value))

  # A chip per node: whether it has the source, lacks it, holds it otherwise,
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
