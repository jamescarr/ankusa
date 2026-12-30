defmodule AnkusaConsoleWeb.GalleryLive do
  @moduledoc """
  `/dev/gallery`, in development only: every component of
  `AnkusaConsoleWeb.UI` in every state on one page, from made-up data, so a
  change to one is seen in both themes before a page uses it.

  A row of the table opens the panel (`?panel=<node>`); every button records
  what it sent under "Last event".
  """
  use AnkusaConsoleWeb, :live_view

  alias AnkusaConsole.Api.Error
  alias AnkusaConsole.Fleet.Write.Result

  @sections [
    {"status", "Status"},
    {"page-header", "Page header"},
    {"table-states", "Table"},
    {"filter-bar", "Filter bar"},
    {"panel", "Panel"},
    {"kv", "Key and value"},
    {"json", "JSON"},
    {"diff", "Diff"},
    {"numbers", "Sparkline and stat"},
    {"node-chips", "Node chips"},
    {"write-result", "Write result"},
    {"banners", "Banners"},
    {"empty", "Empty"},
    {"error", "Error"},
    {"skeleton", "Skeleton"},
    {"confirm", "Confirm"},
    {"keys", "Keys and time"},
    {"forms", "Forms"}
  ]

  @nodes [
    %{
      id: "a",
      status: :healthy,
      ingest: [12, 14, 13, 18, 22, 19, 25, 31, 28, 30],
      pending: 12_480,
      checked_s: 3
    },
    %{
      id: "b",
      status: :degraded,
      ingest: [8, 9, 9, 7, 6, 8, 5, 4, 6, 7],
      pending: 302,
      checked_s: 41
    },
    %{
      id: "c",
      status: :unreachable,
      ingest: [5, 5, 4, 0, 0, 0, 0, 0, 0, 0],
      pending: nil,
      checked_s: 4_000
    }
  ]

  @impl true
  def mount(_params, _session, socket) do
    {:ok,
     socket
     |> assign(
       page_title: "Gallery",
       sections: @sections,
       statuses: UI.statuses(),
       now: System.system_time(:millisecond),
       last_event: nil,
       panel: nil
     )
     |> stream(:gallery_nodes, @nodes)
     |> stream(:gallery_empty, [])}
  end

  @impl true
  def handle_params(params, _uri, socket) do
    {:noreply, assign(socket, :panel, Enum.find(@nodes, &(&1.id == params["panel"])))}
  end

  @impl true
  def handle_event(event, params, socket) do
    {:noreply, assign(socket, :last_event, "#{event} #{inspect(params)}")}
  end

  defp results do
    may_have_applied = "The node may have applied this; read it again before repeating."

    [
      {"Applied on every node",
       %Result{
         request_id: "console.4f1c2a9be03d77c1a5e2b6f0",
         status: :applied,
         outcomes: [
           outcome("a", ["a"], :applied, 200),
           outcome("b", ["b"], :applied, 200)
         ]
       }},
      {"Applied on one, failed on another",
       %Result{
         request_id: "console.9a07de51c3b24f8e6d10ab2c",
         status: :partial,
         outcomes: [
           outcome("a", ["a"], :applied, 200),
           %{
             node_id: "b",
             group: ["b"],
             result: :failed,
             response: nil,
             error: %Error{
               kind: :unreachable,
               node_id: "b",
               reason: :timeout,
               message: may_have_applied
             }
           }
         ]
       }},
      {"Shared through one node, and nothing to change",
       %Result{
         request_id: "console.0b3e9f6a2c18d4570e9fa1b3",
         status: :applied,
         outcomes: [
           outcome("a", ["a", "b"], :applied, 200),
           %{
             node_id: "c",
             group: ["c"],
             result: :unchanged,
             response: nil,
             error: %Error{kind: :not_found, node_id: "c", status: 404, code: "not_suspended"}
           },
           %{
             node_id: "d",
             group: ["d"],
             result: :skipped,
             response: nil,
             error: %Error{
               kind: :conflict,
               node_id: "d",
               status: 409,
               code: "role_not_enabled",
               role: "dispatch"
             }
           }
         ]
       }},
      {"Failed on every node",
       %Result{
         request_id: "console.77c0a15e8b2d4f9136ea0c5d",
         status: :failed,
         outcomes: [
           %{
             node_id: "a",
             group: ["a"],
             result: :failed,
             response: nil,
             error: %Error{
               kind: :forbidden,
               node_id: "a",
               status: 403,
               scope: "rate_limits:write"
             }
           },
           %{
             node_id: "b",
             group: ["b"],
             result: :failed,
             response: nil,
             error: %Error{
               kind: :forbidden,
               node_id: "b",
               status: 403,
               scope: "rate_limits:write"
             }
           }
         ]
       }}
    ]
  end

  defp outcome(node_id, group, result, status) do
    %{
      node_id: node_id,
      group: group,
      result: result,
      response: %{status: status, body: %{}},
      error: nil
    }
  end

  @source %{
    "tenant_id" => "acme",
    "name" => "billing",
    "id" => "acme.billing",
    "revision" => 3,
    "verify" => %{"type" => "hmac", "secret" => "[REDACTED]", "header" => "x-signature"},
    "sinks" => [
      %{"type" => "log"},
      %{"type" => "http", "url" => "https://billing.acme.test/hooks"}
    ],
    "on_verify_failure" => "quarantine",
    "metadata" => %{}
  }

  @limit_before %{
    "rate" => 50,
    "burst" => 100,
    "hold" => %{"max_hooks" => 1_000},
    "max_body_bytes" => 1_048_576
  }

  @limit_after %{
    "rate" => 120,
    "burst" => 100,
    "quota" => %{"period" => "month", "hooks" => 100_000, "on_exceed" => "reject"},
    "max_body_bytes" => 1_048_576
  }

  @impl true
  def render(assigns) do
    assigns =
      assign(assigns,
        results: results(),
        source: @source,
        limit_before: @limit_before,
        limit_after: @limit_after,
        nodes: @nodes
      )

    ~H"""
    <Layouts.app flash={@flash} socket={@socket} current={:overview}>
      <:header>
        <.page_header title="Component gallery">
          <:meta><.status kind={:convergence} state={:in_sync} /></:meta>
          Every component of AnkusaConsoleWeb.UI, in every state. Development only.
          <:action>
            <.button variant="primary" phx-click="gallery" phx-value-what="primary">
              Apply on 2 nodes
            </.button>
          </:action>
        </.page_header>
      </:header>

      <div class="mx-auto max-w-6xl space-y-12 pb-24">
        <nav aria-label="Sections" class="flex flex-wrap gap-x-4 gap-y-1 text-sm">
          <a :for={{id, label} <- @sections} href={"##{id}"} class="link link-hover">{label}</a>
        </nav>

        <p id="last-event" class="text-sm text-base-content/70">
          Last event: <span class="font-mono">{@last_event || "none"}</span>
        </p>

        <.section id="status" title="Status">
          <div class="overflow-x-auto">
            <table class="table table-sm">
              <tbody>
                <tr :for={{kind, states} <- @statuses} data-kind={kind}>
                  <th class="w-32 font-medium text-base-content/70">{kind}</th>
                  <td>
                    <div class="flex flex-wrap gap-x-5 gap-y-2">
                      <.status :for={{state, _word} <- states} kind={kind} state={state} />
                    </div>
                  </td>
                </tr>
              </tbody>
            </table>
          </div>
        </.section>

        <.section id="page-header" title="Page header">
          <p class="text-sm text-base-content/70">
            This page's header is one. Another, with filters and no action:
          </p>
          <div class="rounded-box border border-base-300 bg-base-200 px-6 py-3">
            <.page_header title="Routes">
              <:meta><.status kind={:convergence} state={:drifted} /></:meta>
              Each node keeps routes in memory and forgets the ones made here when it restarts.
              <:filters>
                <.filter_bar id="header-filters" phx-change="gallery">
                  <.input name="q" value="" placeholder="Route id" class="input input-sm w-48" />
                </.filter_bar>
              </:filters>
            </.page_header>
          </div>
        </.section>

        <.section id="table-states" title="Table">
          <.state_box label="Rows (a row opens the panel; a button in it keeps its click)">
            <.data_table
              id="gallery-nodes"
              rows={@streams.gallery_nodes}
              row_click={fn node -> JS.patch(~p"/dev/gallery?panel=#{node.id}") end}
            >
              <:col :let={node} label="Node"><span class="font-mono">{node.id}</span></:col>
              <:col :let={node} label="Status"><.status kind={:node} state={node.status} /></:col>
              <:col :let={node} label="Ingest">
                <.sparkline values={node.ingest} label={"Ingest on #{node.id}"} unit="/s" />
              </:col>
              <:col :let={node} label="Pending" numeric>{number(node.pending)}</:col>
              <:col :let={node} label="Checked">
                <.relative_time
                  id={"checked-#{node.id}"}
                  at={@now - node.checked_s * 1000}
                />
              </:col>
              <:col :let={node} label="Check">
                <form phx-submit="gallery">
                  <button
                    id={"gallery-check-#{node.id}"}
                    name="what"
                    value={"check-#{node.id}"}
                    class="btn btn-ghost btn-xs"
                  >
                    Check {node.id}
                  </button>
                </form>
              </:col>
            </.data_table>
          </.state_box>

          <.state_box label="Loading">
            <.skeleton id="table-loading" shape={:table} rows={3} />
          </.state_box>

          <.state_box label="Empty">
            <.data_table id="gallery-empty" rows={@streams.gallery_empty}>
              <:col label="Route">—</:col>
              <:col label="Tenant">—</:col>
              <:empty>
                <.empty id="table-empty">
                  No route on this page. A route admits hooks for one path.
                  <:action>
                    <.button phx-click="gallery" phx-value-what="new-route">New route</.button>
                  </:action>
                </.empty>
              </:empty>
            </.data_table>
          </.state_box>

          <.state_box label="Error">
            <.error
              id="table-error"
              title="The routes could not be read"
              error={%Error{kind: :unreachable, node_id: "b", reason: :econnrefused}}
              retry="gallery"
            />
          </.state_box>

          <.state_box label="Partial">
            <div class="space-y-3">
              <.partial_banner id="table-partial" answered={2} total={3} missing={["c"]} />
              <.data_table
                id="gallery-partial"
                rows={Enum.take(@nodes, 2)}
                row_id={fn node -> "partial-#{node.id}" end}
              >
                <:col :let={node} label="Node"><span class="font-mono">{node.id}</span></:col>
                <:col :let={node} label="Pending" numeric>{number(node.pending)}</:col>
              </.data_table>
            </div>
          </.state_box>

          <.state_box label="Changed">
            <div class="space-y-3">
              <.changed_banner id="table-changed" on_reload="gallery" />
              <.data_table
                id="gallery-changed"
                rows={Enum.take(@nodes, 2)}
                row_id={fn node -> "changed-#{node.id}" end}
              >
                <:col :let={node} label="Node"><span class="font-mono">{node.id}</span></:col>
                <:col :let={node} label="Status"><.status kind={:node} state={node.status} /></:col>
              </.data_table>
            </div>
          </.state_box>
        </.section>

        <.section id="filter-bar" title="Filter bar">
          <.filter_bar id="gallery-filters" phx-change="gallery" clear={~p"/dev/gallery"}>
            <.input name="tenant" label="Tenant" value="acme" class="input input-sm w-40" />
            <.input
              name="enabled"
              type="select"
              label="Enabled"
              options={[{"Any", ""}, {"Enabled", "true"}, {"Disabled", "false"}]}
              value=""
              class="select select-sm w-32"
            />
          </.filter_bar>
        </.section>

        <.section id="panel" title="Panel">
          <p class="text-sm text-base-content/70">
            Click a row of the table above, or focus it and press Enter. Esc or the close button
            closes the panel and puts the focus back on the row.
          </p>
          <.link patch={~p"/dev/gallery?panel=a"} class="btn btn-sm">Open node a's panel</.link>
        </.section>

        <.section id="kv" title="Key and value">
          <.kv>
            <:item label="Instance"><span class="font-mono">01JH4S8Q2W6X</span></:item>
            <:item label="Roles">dispatch, edge, storage</:item>
            <:item label="Limits"><.status kind={:convergence} state={:shared} /></:item>
            <:item label="Disk">{bytes(18_253_611_008)} of {bytes(64_424_509_440)}</:item>
          </.kv>
        </.section>

        <.section id="json" title="JSON">
          <.json id="gallery-json" value={@source} label="acme / billing, as node a holds it" />
          <.json id="gallery-json-empty" value={%{}} label="An empty object" />
        </.section>

        <.section id="diff" title="Diff">
          <.diff
            id="gallery-diff"
            before={@limit_before}
            after={@limit_after}
            before_label="In force"
            after_label="After the change"
          />
          <.diff id="gallery-diff-same" before={@limit_before} after={@limit_before} />
        </.section>

        <.section id="numbers" title="Sparkline and stat">
          <div class="flex flex-wrap gap-4">
            <.stat label="Ingest" value={1_284.5} unit="/s">
              <.sparkline values={[900, 1_020, 1_180, 1_300, 1_250, 1_284]} label="Ingest" />
            </.stat>
            <.stat label="Pending" value={124_801} />
            <.stat label="Dead letters" value={3}>on 1 of 2 nodes</.stat>
            <.stat label="Disk free" value={bytes(18_253_611_008)} />
          </div>
          <div class="flex flex-wrap gap-6">
            <.sparkline values={[3, 3, 3, 3]} label="A flat series" />
            <.sparkline values={[]} label="No samples yet" />
            <.sparkline values={[0.4, 2.5, 1.25]} label="Refused" unit="/s" />
          </div>
        </.section>

        <.section id="node-chips" title="Node chips">
          <.node_chips nodes={[{"a", 120}, {"b", 120}, {"c", nil}]} />
          <.node_chips nodes={[
            {"a", {:node, :healthy}},
            {"b", {:node, :unreachable}},
            {"c", {:tenant, {:suspended, "quarantine"}}}
          ]} />
          <.node_chips nodes={[{"a", "override"}, {"b", "default"}, {"c", 12_000_000}]} />
        </.section>

        <.section id="write-result" title="Write result">
          <.state_box :for={{{label, result}, i} <- Enum.with_index(@results)} label={label}>
            <.write_result id={"gallery-write-#{i}"} result={result} retry="gallery" />
          </.state_box>
        </.section>

        <.section id="banners" title="Banners">
          <.partial_banner answered={1} total={2} missing={["b"]} />
          <.partial_banner answered={1} total={3} missing={["b", "c"]} />
          <.changed_banner on_reload="gallery" />
        </.section>

        <.section id="empty" title="Empty">
          <.empty icon="hero-arrow-path">
            No replay has run on this fleet. A replay sends dead letters to their sinks again.
            <:action>
              <.button phx-click="gallery" phx-value-what="new-replay">New replay</.button>
            </:action>
          </.empty>
        </.section>

        <.section id="error" title="Error">
          <.error
            title="The limit was not written"
            error={
              %Error{
                kind: :invalid,
                node_id: "a",
                status: 422,
                code: "invalid_rate_limit",
                message: "burst must be at least 1"
              }
            }
          />
          <.error
            title="The config could not be read"
            error={%Error{kind: :forbidden, node_id: "b", status: 403, scope: "config:read"}}
            retry="gallery"
          />
          <.error title="The fleet could not be read" error="No node answered within 5 s." />
        </.section>

        <.section id="skeleton" title="Skeleton">
          <.state_box label="Tiles"><.skeleton shape={:tiles} rows={3} /></.state_box>
          <.state_box label="Key and value"><.skeleton shape={:kv} rows={4} /></.state_box>
        </.section>

        <.section id="confirm" title="Confirm">
          <button type="button" class="btn btn-sm" phx-click={open_confirm("gallery-confirm")}>
            Delete route drift-demo
          </button>
          <.confirm
            id="gallery-confirm"
            title="Delete route drift-demo?"
            verb="Delete route drift-demo"
            on_confirm="gallery"
            value={%{what: "delete-route"}}
          >
            It is removed from nodes a and b. Hooks for /webhooks/:tenant/drift are refused once it is gone.
          </.confirm>
        </.section>

        <.section id="keys" title="Keys and time">
          <p class="flex flex-wrap items-center gap-2">
            <.kbd>⌘ K</.kbd>
            the command palette,
            <.kbd>g</.kbd>
            <.kbd>t</.kbd>
            Tenants,
            <.kbd>/</.kbd>
            the filter,
            <.kbd>?</.kbd>
            the list of keys.
          </p>
          <ul class="space-y-1">
            <li>Now: <.relative_time id="time-now" at={@now} /></li>
            <li>12 s: <.relative_time id="time-12s" at={@now - 12_000} /></li>
            <li>5 min: <.relative_time id="time-5min" at={@now - 300_000} /></li>
            <li>3 h: <.relative_time id="time-3h" at={@now - 10_800_000} /></li>
            <li>2 d: <.relative_time id="time-2d" at={@now - 172_800_000} /></li>
          </ul>
        </.section>

        <.section id="forms" title="Forms">
          <form id="gallery-form" phx-submit="gallery" class="max-w-md space-y-1">
            <.input name="rate" label="Rate (per second)" value="120" />
            <.input name="burst" label="Burst" value="0" errors={["must be at least 1"]} />
            <div class="flex gap-2 pt-2">
              <.button variant="primary">Review</.button>
              <button type="button" class="btn" phx-click="gallery" phx-value-what="cancel">
                Cancel
              </button>
            </div>
          </form>
        </.section>
      </div>

      <.panel :if={@panel} id="gallery-panel" title={"Node #{@panel.id}"} close={~p"/dev/gallery"}>
        <:subtitle><.status kind={:node} state={@panel.status} /></:subtitle>
        <div class="space-y-6">
          <.kv>
            <:item label="Address"><span class="font-mono">http://127.0.0.1:4102</span></:item>
            <:item label="Pending">{number(@panel.pending)}</:item>
            <:item label="Ingest">
              <.sparkline values={@panel.ingest} label="Ingest" unit="/s" />
            </:item>
            <:item label="Checked">
              <.relative_time id="panel-checked" at={@now - @panel.checked_s * 1000} />
            </:item>
          </.kv>
          <.json id="panel-json" value={%{"id" => @panel.id, "status" => @panel.status}} />
        </div>
        <:footer>
          <.button phx-click="gallery" phx-value-what="drain">Drain {@panel.id}</.button>
          <button type="button" class="btn" phx-click={open_confirm("panel-confirm")}>
            Forget {@panel.id}
          </button>
        </:footer>
      </.panel>
      <.confirm
        :if={@panel}
        id="panel-confirm"
        title={"Forget node #{@panel.id}?"}
        verb={"Forget #{@panel.id}"}
        on_confirm="gallery"
        value={%{what: "forget"}}
      >
        The console stops polling it until it is listed again.
      </.confirm>
    </Layouts.app>
    """
  end

  attr :id, :string, required: true
  attr :title, :string, required: true
  slot :inner_block, required: true

  defp section(assigns) do
    ~H"""
    <section id={@id} aria-labelledby={"#{@id}-title"} class="scroll-mt-4 space-y-4">
      <h2 id={"#{@id}-title"} class="border-b border-base-300 pb-1 text-lg font-semibold">
        {@title}
      </h2>
      {render_slot(@inner_block)}
    </section>
    """
  end

  attr :label, :string, required: true
  slot :inner_block, required: true

  defp state_box(assigns) do
    ~H"""
    <div class="space-y-2">
      <h3 class="text-sm font-medium text-base-content/70">{@label}</h3>
      <div class="rounded-box border border-base-300 bg-base-100 p-4">
        {render_slot(@inner_block)}
      </div>
    </div>
    """
  end
end
