defmodule AnkusaConsoleWeb.TenantLive.SourcesComponent do
  @moduledoc """
  The sources tab of `AnkusaConsoleWeb.TenantLive`: the sources made for the
  tenant through the API, one node of each target group read and the entries
  joined by name (`AnkusaConsole.Sources.list/3`), each with whether the nodes
  agree. A row opens the source on the Sources page.

  Its assigns are the page's: `tenant`, `operator` (the credential every
  request it makes is sent under) and `usage` (unused here). It reads when it
  is shown for a tenant, and again on Read again; Next and First page move
  through the pages, which it keeps itself.
  """
  use AnkusaConsoleWeb, :live_component

  alias AnkusaConsole.Api.Error
  alias AnkusaConsole.Sources
  alias AnkusaConsoleWeb.{Auth, SourcesLive}

  @impl true
  def mount(socket), do: {:ok, assign(socket, read_tenant: nil, cursor: nil, sources: nil)}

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
    |> assign(:sources, nil)
    |> start_async(:sources, fn ->
      {tenant, cursor, Sources.list(operator, tenant, cursor: cursor)}
    end)
  end

  @impl true
  def handle_async(:sources, {:ok, {tenant, cursor, result}}, socket) do
    cond do
      tenant != socket.assigns.tenant or cursor != socket.assigns.cursor -> {:noreply, socket}
      refused?(result) -> {:noreply, Auth.token_refused(socket)}
      true -> {:noreply, assign(socket, :sources, result)}
    end
  end

  def handle_async(:sources, {:exit, _reason}, socket),
    do:
      {:noreply,
       assign(socket, :sources, {:error, "The console could not read this tenant's sources."})}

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
    <section id={@id} aria-label="Sources of this tenant" class="space-y-3">
      <div class="flex flex-wrap items-center gap-3">
        <p class="max-w-prose flex-1 text-base-content/70">
          The sources made for {@tenant} through the API. The config file's sources, which any
          tenant may post to, are on the <.link
            navigate={~p"/sources?#{[tenant: @tenant]}"}
            class="link"
          >Sources page</.link>.
        </p>
        <button
          type="button"
          id="tenant-sources-reload"
          phx-click="reload"
          phx-target={@myself}
          class="btn btn-ghost btn-sm"
        >
          Read again
        </button>
      </div>

      <%= case @sources do %>
        <% nil -> %>
          <.skeleton id="tenant-sources-loading" shape={:table} rows={3} />
        <% {:error, :read_only} -> %>
          <.empty id="tenant-sources-read-only" icon="hero-inbox-arrow-down">
            Sources come from each node's config file on this fleet; the API cannot make one for {@tenant}.
          </.empty>
        <% {:error, error} -> %>
          <.error
            id="tenant-sources-error"
            title="This tenant's sources could not be read"
            error={error}
            retry="reload"
            target={@myself}
          />
        <% {:ok, %{asked: []}} -> %>
          <.empty id="tenant-sources-no-node" icon="hero-inbox-arrow-down">
            No node of this fleet has answered with a source store the API can write to.
          </.empty>
        <% {:ok, %{asked: asked, failed: [{_id, error} | _] = failed}}
           when length(failed) == length(asked) -> %>
          <.error
            id="tenant-sources-error"
            title="This tenant's sources could not be read"
            error={error}
            retry="reload"
            target={@myself}
          />
        <% {:ok, page} -> %>
          <.partial_banner
            :if={page.failed != []}
            id="tenant-sources-partial"
            answered={length(page.asked) - length(page.failed)}
            total={length(page.asked)}
            missing={Enum.map(page.failed, &elem(&1, 0))}
          />
          <.data_table
            id="tenant-sources-table"
            rows={page.entries}
            row_id={&"tenant-source-#{&1.name}"}
            row_click={&JS.navigate(~p"/sources?#{[tenant: @tenant, source: &1.name]}")}
          >
            <:col :let={entry} label="Name"><span class="font-mono">{entry.name}</span></:col>
            <:col :let={entry} label="Source id">
              <span class="font-mono">{entry.source["source_id"]}</span>
            </:col>
            <:col :let={entry} label="Verifier">
              <span class="font-mono">{SourcesLive.verifier(entry.source)}</span>
            </:col>
            <:col :let={entry} label="Sinks">
              <span class="font-mono">{SourcesLive.sinks(entry.source)}</span>
            </:col>
            <:col :let={entry} label="Nodes">
              <.status kind={:convergence} state={entry.convergence.status} />
            </:col>
            <:empty>
              <.empty id="tenant-sources-none" icon="hero-inbox-arrow-down">
                No source has been made for {@tenant} through the API.
                <:action>
                  <.link navigate={~p"/sources?#{[tenant: @tenant]}"} class="btn btn-sm">
                    Sources of {@tenant}
                  </.link>
                </:action>
              </.empty>
            </:empty>
          </.data_table>
          <nav
            :if={@cursor || page.next_cursor}
            aria-label="Pages of this tenant's sources"
            class="flex items-center gap-2"
          >
            <button
              :if={@cursor}
              type="button"
              id="tenant-sources-first"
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
              id="tenant-sources-next"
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
