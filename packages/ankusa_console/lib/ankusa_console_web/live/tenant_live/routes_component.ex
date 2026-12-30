defmodule AnkusaConsoleWeb.TenantLive.RoutesComponent do
  @moduledoc """
  The routes tab of `AnkusaConsoleWeb.TenantLive`: the routes the tenant owns,
  a page of each node's `GET /v1/tenants/{tenant}/routes` merged in id order
  (`AnkusaConsole.Routes.for_tenant/4`), each with whether the nodes agree. A
  row opens the route on the Routes page.

  Its assigns are the page's: `tenant`, `operator` (the credential every
  request it makes is sent under) and `usage` (unused here). It reads when it
  is shown for a tenant, and again on Read again; Next and First page move
  through the pages, which it keeps itself.
  """
  use AnkusaConsoleWeb, :live_component

  alias AnkusaConsole.Api.Error
  alias AnkusaConsole.Routes
  alias AnkusaConsoleWeb.Auth

  @impl true
  def mount(socket), do: {:ok, assign(socket, read_tenant: nil, cursor: nil, routes: nil)}

  @impl true
  def update(assigns, socket) do
    socket = assign(socket, assigns)

    if socket.assigns.read_tenant != socket.assigns.tenant and connected?(socket),
      do: {:ok, socket |> assign(read_tenant: socket.assigns.tenant, cursor: nil) |> read()},
      else: {:ok, socket}
  end

  defp read(socket) do
    %{operator: operator, tenant: tenant, cursor: cursor} = socket.assigns

    socket
    |> assign(:routes, nil)
    |> start_async(:routes, fn ->
      {tenant, cursor, Routes.for_tenant(operator, tenant, cursor)}
    end)
  end

  @impl true
  def handle_async(:routes, {:ok, {tenant, cursor, result}}, socket) do
    cond do
      tenant != socket.assigns.tenant or cursor != socket.assigns.cursor -> {:noreply, socket}
      refused?(result) -> {:noreply, Auth.token_refused(socket)}
      true -> {:noreply, assign(socket, :routes, result)}
    end
  end

  def handle_async(:routes, {:exit, _reason}, socket),
    do:
      {:noreply,
       assign(socket, :routes, {:error, "The console could not read this tenant's routes."})}

  defp refused?({:ok, %{failed: failed}}),
    do: Enum.any?(failed, &match?({_id, %Error{kind: :unauthorized}}, &1))

  defp refused?({:error, %Error{kind: :unauthorized}}), do: true
  defp refused?(_result), do: false

  @impl true
  def handle_event("reload", _params, socket), do: {:noreply, read(socket)}

  def handle_event("page", %{"cursor" => cursor}, socket),
    do: {:noreply, socket |> assign(:cursor, if(cursor == "", do: nil, else: cursor)) |> read()}

  @impl true
  def render(assigns) do
    ~H"""
    <section id={@id} aria-label="Routes of this tenant" class="space-y-3">
      <div class="flex flex-wrap items-center gap-3">
        <p class="max-w-prose flex-1 text-base-content/70">
          The routes {@tenant} owns: each admits hooks only into this tenant.
        </p>
        <button
          type="button"
          id="tenant-routes-reload"
          phx-click="reload"
          phx-target={@myself}
          class="btn btn-ghost btn-sm"
        >
          Read again
        </button>
      </div>

      <%= case @routes do %>
        <% nil -> %>
          <.skeleton id="tenant-routes-loading" shape={:table} rows={3} />
        <% {:error, error} -> %>
          <.error
            id="tenant-routes-error"
            title="This tenant's routes could not be read"
            error={error}
            retry="reload"
            target={@myself}
          />
        <% {:ok, %{asked: []}} -> %>
          <.empty id="tenant-routes-no-node" icon="hero-arrows-right-left">
            No node of this fleet manages routes: none has answered with the edge role and route
            management on.
          </.empty>
        <% {:ok, %{asked: asked, failed: [{_id, error} | _] = failed}}
           when length(failed) == length(asked) -> %>
          <.error
            id="tenant-routes-error"
            title="This tenant's routes could not be read"
            error={error}
            retry="reload"
            target={@myself}
          />
        <% {:ok, page} -> %>
          <.partial_banner
            :if={page.failed != []}
            id="tenant-routes-partial"
            answered={length(page.asked) - length(page.failed)}
            total={length(page.asked)}
            missing={Enum.map(page.failed, &elem(&1, 0))}
          />
          <.data_table
            id="tenant-routes-table"
            rows={page.entries}
            row_id={&"tenant-route-#{&1.id}"}
            row_click={&JS.navigate(~p"/routes?#{[route: &1.id]}")}
          >
            <:col :let={entry} label="Id"><span class="font-mono">{entry.id}</span></:col>
            <:col :let={entry} label="Path">
              <span class="font-mono">{entry.route["path"]}</span>
            </:col>
            <:col :let={entry} label="Methods">
              <span class="font-mono">{Enum.join(entry.route["methods"] || [], ", ")}</span>
            </:col>
            <:col :let={entry} label="Enabled">
              {if entry.route["enabled"] == true, do: "Enabled", else: "Disabled"}
            </:col>
            <:col :let={entry} label="Source">
              <span :if={entry.route["source_id"]} class="font-mono">{entry.route["source_id"]}</span>
              <span :if={!entry.route["source_id"]} class="text-base-content/70">The resolver's</span>
            </:col>
            <:col :let={entry} label="Nodes">
              <.status kind={:convergence} state={entry.convergence.status} />
            </:col>
            <:empty>
              <.empty id="tenant-routes-none" icon="hero-arrows-right-left">
                No route is owned by {@tenant}. Its hooks reach it only through a route of the
                shared tenant that admits them.
                <:action>
                  <.link navigate={~p"/routes?#{[new: "1", tenant: @tenant]}"} class="btn btn-sm">
                    New route for {@tenant}
                  </.link>
                </:action>
              </.empty>
            </:empty>
          </.data_table>
          <nav
            :if={@cursor || page.next_cursor}
            aria-label="Pages of this tenant's routes"
            class="flex items-center gap-2"
          >
            <button
              :if={@cursor}
              type="button"
              id="tenant-routes-first"
              phx-click="page"
              phx-value-cursor=""
              phx-target={@myself}
              class="btn btn-ghost btn-sm"
            >
              First page
            </button>
            <button
              :if={page.next_cursor}
              type="button"
              id="tenant-routes-next"
              phx-click="page"
              phx-value-cursor={page.next_cursor}
              phx-target={@myself}
              class="btn btn-sm"
            >
              Next <.icon name="hero-chevron-right-micro" class="size-4" />
            </button>
          </nav>
      <% end %>
    </section>
    """
  end
end
