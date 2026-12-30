defmodule AnkusaConsoleWeb.QuarantineLive do
  @moduledoc """
  `/quarantine`, the quarantine pen: the hooks an edge node holds instead of
  delivering, purged or released from here (`AnkusaConsole.Quarantine`).

  The pen has two classes, a tab each: `verification` (hooks that failed
  verification) and `policy` (verified hooks held for their tenant, past its
  quota or while it is suspended). Each edge node keeps its own pen, so the
  page shows one node at a time: a tab per edge node with its count (from its
  metrics, no request) and its pen's numbers, and the newest entries of the
  class on that node, read with the operator's credential. The route has no
  cursor: a list is the newest 100, 500 or 1 000, and says so when there may
  be older ones. It takes no source filter, nor a tenant filter on the
  verification class, so those apply to the rows read, and the page says so.

  The address holds everything: `?class=`, `?node=`, the filters `tenant`,
  `source_id` and, on the policy class, `reason`; `?limit=` (500 or 1000) and
  `?entry=<id>`, the hook open in the panel.

  Purge deletes, on every edge node, up to 1 000 hooks matching the filter,
  after a confirmation that repeats the filter; its result says what each
  node deleted, and offers to purge again where more remain. "Purge this
  hook", in the panel, deletes one by id on its node. Release starts a
  quarantine replay job on every node that can release its pen, after a
  review naming them, and opens it; an edge node without the dispatch role
  cannot release its own pen, and the page says so.

  The list never moves under the operator: a `{:changed, :quarantine, _}`
  for the node shown, or a change of its count, shows "This list changed"
  with Reload (`AnkusaConsoleWeb.Refresh`, held). For 20 s after a write of
  its own the page reads such a change itself instead, since it is the echo
  of what the operator just did. A node that refuses the operator's token
  ends the session.
  """
  use AnkusaConsoleWeb, :live_view
  use AnkusaConsoleWeb.Refresh

  alias AnkusaConsole.Api.Error
  alias AnkusaConsole.{Changed, Fleet, Quarantine, Replays}
  alias AnkusaConsole.Fleet.Write
  alias AnkusaConsoleWeb.{Auth, Refresh}

  # The address's parameters, in the order the page writes them.
  @params ~w(class node tenant reason source_id limit entry)
  @filter_params ~w(tenant reason source_id)
  @no_filters Map.new(@filter_params, &{&1, nil})

  # How long after its own write the page reads a change itself.
  @settle_ms 20_000

  @classes [
    {"verification", "Verification",
     "Hooks that failed verification. A release checks each one again; those that pass are delivered."},
    {"policy", "Policy",
     "Verified hooks held for their tenant: past its quota, or while it is suspended. " <>
       "A release delivers them without a new check."}
  ]

  @reasons [{"quota_exceeded", "Past its quota"}, {"suspended", "While suspended"}]

  @impl true
  def mount(_params, _session, socket) do
    if connected?(socket) do
      :ok = Fleet.subscribe()
      :ok = Changed.subscribe()
    end

    {:ok,
     socket
     |> assign(
       page_title: "Quarantine",
       query: %{},
       class: "verification",
       node_id: nil,
       filters: %{},
       entry: nil,
       list_key: :unset,
       listing: nil,
       entries: [],
       pens: Quarantine.pens(),
       seen: nil,
       write: nil,
       reviewing: false,
       settle: nil
     )
     |> Refresh.hold(true)}
  end

  @impl true
  def handle_params(params, _uri, socket) do
    query =
      for key <- @params, value = params[key], value not in [nil, ""], into: %{}, do: {key, value}

    class = if query["class"] == "policy", do: "policy", else: "verification"
    query = if class == "policy", do: query, else: Map.drop(query, ["class", "reason"])
    query = if query["limit"] in ~w(500 1000), do: query, else: Map.delete(query, "limit")

    filters =
      %{
        class: class,
        tenant: query["tenant"],
        reason: query["reason"],
        source_id: query["source_id"],
        limit: Quarantine.limit(query["limit"])
      }

    {:noreply,
     socket
     |> assign(query: query, class: class, filters: filters, entry: query["entry"])
     |> select()}
  end

  # The node shown: the one the address names when it is a tab; else the one
  # already shown while it still is; else the first whose facts are known;
  # else the first tab. A change of node or filters reads the list.
  defp select(socket) do
    %{query: query, pens: pens, node_id: shown, filters: filters} = socket.assigns
    ids = Enum.map(pens, & &1.node_id)

    node_id =
      cond do
        query["node"] -> if query["node"] in ids, do: query["node"]
        shown in ids -> shown
        known = Enum.find(pens, &is_nil(&1.unknown)) -> known.node_id
        true -> List.first(ids)
      end

    list_key = {node_id, filters}

    cond do
      list_key == socket.assigns.list_key ->
        socket

      is_nil(node_id) ->
        assign(socket, node_id: nil, list_key: list_key, listing: nil, entries: [], seen: nil)

      true ->
        socket
        |> assign(node_id: node_id, list_key: list_key, listing: nil, entries: [], seen: nil)
        |> Refresh.now()
    end
  end

  # ── reads ──────────────────────────────────────────────────────────────────

  @impl Refresh
  def read(socket) do
    %{operator: operator, list_key: {node_id, filters} = key} = socket.assigns
    fn -> {key, Quarantine.list(operator, node_id, filters)} end
  end

  @impl Refresh
  def loaded({:ok, {key, _result}}, %{assigns: %{list_key: shown}} = socket) when key != shown,
    do: socket

  def loaded({:ok, {_key, {:error, %Error{kind: :unauthorized}}}}, socket),
    do: Auth.token_refused(socket)

  def loaded({:ok, {_key, {:ok, listing}}}, socket) do
    socket
    |> assign(listing: {:ok, Map.delete(listing, :entries)}, entries: listing.entries)
    |> assign(:seen, count_of(socket.assigns.pens, socket.assigns.node_id, socket.assigns.class))
  end

  def loaded({:ok, {_key, {:error, error}}}, socket),
    do: assign(socket, listing: {:error, error}, entries: [])

  def loaded({:exit, _reason}, socket),
    do: assign(socket, listing: {:error, "The console could not read the pen."}, entries: [])

  # ── messages ───────────────────────────────────────────────────────────────

  @impl true
  def handle_info({:changed, :quarantine, key}, %{assigns: %{node_id: node_id}} = socket)
      when is_binary(node_id) and key in [node_id, :all],
      do: {:noreply, Refresh.dirty(socket)}

  def handle_info({:changed, _kind, _key}, socket), do: {:noreply, socket}

  # Only a tab's node can change the tabs: an edge node, or one whose facts
  # are not known yet.
  def handle_info({:fleet, :node, id}, socket) do
    if Enum.any?(socket.assigns.pens, &(&1.node_id == id)),
      do: {:noreply, recount(socket)},
      else: {:noreply, socket}
  end

  def handle_info({:fleet, :nodes}, socket), do: {:noreply, recount(socket)}

  def handle_info({:settled, ref}, %{assigns: %{settle: ref}} = socket),
    do: {:noreply, socket |> assign(:settle, nil) |> Refresh.hold(true)}

  def handle_info(_message, socket), do: {:noreply, socket}

  # The tabs from the snapshots again. When the shown node's count of the
  # class is not the one the list was read at, its list may have moved: a
  # new held hook is in no audit row, so the count is what says so.
  defp recount(socket) do
    %{node_id: node_id, seen: seen, class: class} = socket.assigns
    pens = Quarantine.pens()
    now = count_of(pens, node_id, class)
    socket = assign(socket, :pens, pens)

    socket =
      if is_integer(seen) and is_integer(now) and seen != now,
        do: Refresh.dirty(socket),
        else: socket

    select(socket)
  end

  defp count_of(pens, node_id, class) do
    Enum.find_value(pens, fn
      %{node_id: ^node_id} = pen -> class_count(pen, class)
      _other -> nil
    end)
  end

  defp class_count(pen, "policy"), do: pen.held_hooks
  defp class_count(pen, _verification), do: pen.entries

  # ── events ─────────────────────────────────────────────────────────────────

  @impl true
  def handle_event("filter", params, socket) do
    query = socket.assigns.query

    changes =
      params
      |> Map.take(@filter_params)
      |> Map.new(fn {key, value} -> {key, value |> to_string() |> String.trim()} end)

    wanted = Map.merge(Map.take(query, @filter_params), changes)

    if normalized(wanted) == normalized(Map.take(query, @filter_params)) do
      {:noreply, socket}
    else
      {:noreply, push_patch(socket, to: quarantine_path(query, Map.put(changes, "entry", nil)))}
    end
  end

  def handle_event("purge", _params, socket),
    do: {:noreply, start_write(socket, {:purge, write_filters(socket.assigns)}, nil)}

  def handle_event("purge-entry", %{"id" => id}, %{assigns: %{node_id: node_id}} = socket)
      when is_binary(id) and is_binary(node_id),
      do:
        {:noreply,
         start_write(socket, {:purge, %{class: socket.assigns.class, id: id}}, [node_id])}

  def handle_event("purge-again", %{"nodes" => nodes}, %{assigns: %{write: write}} = socket)
      when is_map(write),
      do: {:noreply, start_write(socket, write.action, String.split(nodes, ",", trim: true))}

  def handle_event("release-review", _params, socket),
    do: {:noreply, assign(socket, :reviewing, true)}

  def handle_event("release-cancel", _params, socket),
    do: {:noreply, assign(socket, :reviewing, false)}

  def handle_event("release", _params, socket) do
    action = {:release, write_filters(socket.assigns), AnkusaConsole.UUID.v7()}
    {:noreply, socket |> assign(:reviewing, false) |> start_write(action, nil)}
  end

  def handle_event("retry", %{"nodes" => nodes}, %{assigns: %{write: write}} = socket)
      when is_map(write),
      do: {:noreply, start_write(socket, write.action, String.split(nodes, ",", trim: true))}

  def handle_event(_event, _params, socket), do: {:noreply, socket}

  defp normalized(map),
    do: for({key, value} <- map, value not in [nil, ""], into: %{}, do: {key, value})

  # What a purge or a release is filtered by: the address's.
  defp write_filters(%{class: class, query: query}) do
    %{
      class: class,
      tenant: query["tenant"],
      reason: query["reason"],
      source_id: query["source_id"]
    }
  end

  # ── writes ─────────────────────────────────────────────────────────────────

  # One write at a time, in a task: the page stays live while the nodes answer.
  defp start_write(%{assigns: %{write: %{running: true}}} = socket, _action, _only), do: socket

  defp start_write(socket, action, only) do
    operator = socket.assigns.operator
    opts = if only, do: [only: only], else: []

    run =
      case action do
        {:purge, filters} ->
          fn -> {:purge, Quarantine.purge(operator, filters, opts)} end

        {:release, filters, job_id} ->
          fn -> {:release, Quarantine.release(operator, filters, [job_id: job_id] ++ opts)} end
      end

    socket
    |> assign(:write, %{action: action, running: true, result: nil, error: nil, job_id: nil})
    |> start_async(:write, run)
  end

  @impl true
  def handle_async(:write, {:ok, {:purge, %Write.Result{} = result}}, socket) do
    if refused?(result),
      do: {:noreply, Auth.token_refused(socket)},
      else: {:noreply, written(socket, result, nil)}
  end

  def handle_async(:write, {:ok, {:release, {:ok, {job_id, %Write.Result{} = result}}}}, socket) do
    shown = shown_job(job_id, result)

    cond do
      refused?(result) ->
        {:noreply, Auth.token_refused(socket)}

      # The page is left for the job: nothing of it is read again.
      result.status == :applied and is_binary(shown) ->
        {:noreply, push_navigate(socket, to: ~p"/replays?#{[job: shown]}")}

      true ->
        {:noreply, written(socket, result, shown)}
    end
  end

  def handle_async(:write, {:ok, {:release, {:error, errors}}}, socket) do
    error = errors |> Map.values() |> Enum.join(" ")
    {:noreply, assign(socket, :write, %{socket.assigns.write | running: false, error: error})}
  end

  def handle_async(:write, {:exit, _reason}, socket) do
    write = %{
      socket.assigns.write
      | running: false,
        error: "The console could not make this write."
    }

    {:noreply, assign(socket, :write, write)}
  end

  defp refused?(%Write.Result{outcomes: outcomes}),
    do: Enum.any?(outcomes, &match?(%{error: %Error{kind: :unauthorized}}, &1))

  # A write ended: keep its result on the page, read the list now, and for a
  # while read the changes that echo it instead of announcing them.
  defp written(socket, %Write.Result{} = result, job_id) do
    ref = make_ref()
    Process.send_after(self(), {:settled, ref}, @settle_ms)
    write = %{socket.assigns.write | running: false, result: result, job_id: job_id}

    socket
    |> assign(write: write, settle: ref)
    |> Refresh.hold(false)
    |> then(&if(&1.assigns.node_id, do: Refresh.now(&1), else: &1))
  end

  # The job a release opens: the one it created when a node created it; else
  # the live job of the same filter a node already ran; else the one a node
  # already had under this id. Nothing, when no node took it.
  defp shown_job(job_id, %Write.Result{outcomes: outcomes} = result) do
    others = Replays.other_jobs(job_id, result)

    cond do
      Enum.any?(outcomes, &(&1.result == :applied)) -> job_id
      others != [] -> others |> hd() |> elem(1)
      Enum.any?(outcomes, &(&1.result == :unchanged)) -> job_id
      true -> nil
    end
  end

  # ── addresses ──────────────────────────────────────────────────────────────

  # The page's address: the current parameters with `changes` (a nil drops
  # one), in a fixed order.
  defp quarantine_path(query, changes) do
    query = Map.merge(query, changes)
    query = for key <- @params, value = query[key], value not in [nil, ""], do: {key, value}
    if query == [], do: ~p"/quarantine", else: ~p"/quarantine?#{query}"
  end

  # ── render ─────────────────────────────────────────────────────────────────

  @impl true
  def render(assigns) do
    pen = Enum.find(assigns.pens, &(&1.node_id == assigns.node_id))

    assigns =
      assign(assigns,
        pen: pen,
        filtered?: Enum.any?(@filter_params, &assigns.query[&1]),
        open_entry: assigns.entry && Enum.find(assigns.entries, &(&1["id"] == assigns.entry)),
        edge: Enum.map(assigns.pens, & &1.node_id),
        running: match?(%{running: true}, assigns.write)
      )

    ~H"""
    <Layouts.app flash={@flash} socket={@socket} current={:quarantine}>
      <:header>
        <.page_header title="Quarantine">
          Hooks a node holds instead of delivering. Each edge node keeps its own pen.
          <:action :if={@pen && @pen.release in [:ok, :unknown]}>
            <button
              id="quarantine-release"
              type="button"
              class="btn btn-primary btn-sm"
              phx-click="release-review"
              disabled={@running}
            >
              <.icon name="hero-arrow-path-micro" class="size-4" /> Release these
            </button>
          </:action>
          <:filters>
            <.filters query={@query} class={@class} filtered?={@filtered?} />
          </:filters>
        </.page_header>
      </:header>

      <div class="space-y-5">
        <.class_tabs class={@class} query={@query} />

        <%= cond do %>
          <% @pens == [] -> %>
            <.empty id="quarantine-no-edge" icon="hero-shield-exclamation">
              No node of this fleet keeps a quarantine pen yet: none has answered with the edge role.
            </.empty>
          <% @query["node"] && is_nil(@node_id) -> %>
            <.node_tabs pens={@pens} node_id={@node_id} query={@query} class={@class} />
            <.empty id="quarantine-no-node" icon="hero-shield-exclamation">
              <span class="font-mono">{@query["node"]}</span>
              is not an edge node of this fleet, so it keeps no quarantine pen.
              <:action>
                <.link
                  patch={quarantine_path(@query, %{"node" => nil, "entry" => nil})}
                  class="btn btn-sm"
                >
                  Show the pen
                </.link>
              </:action>
            </.empty>
          <% true -> %>
            <.node_tabs pens={@pens} node_id={@node_id} query={@query} class={@class} />
            <.pen_stats pen={@pen} />
            <p
              :if={@pen && @pen.release in [:no_dispatch, :no_queue]}
              id="quarantine-no-release"
              class="flex items-start gap-2 text-sm text-base-content/70"
            >
              <.icon name="hero-information-circle-micro" class="mt-0.5 size-4 shrink-0 text-info" />
              <span>{no_release(@pen)}</span>
            </p>
            <.release_review
              :if={@reviewing}
              class={@class}
              query={@query}
              edge={@edge}
              running={@running}
            />
            <.write_outcome write={@write} />
            <.held
              listing={@listing}
              entries={@entries}
              node_id={@node_id}
              class={@class}
              query={@query}
              filtered?={@filtered?}
              list_changed={@list_changed}
              running={@running}
            />
        <% end %>
      </div>

      <.confirm
        :if={@node_id}
        id="quarantine-purge-confirm"
        title="Purge these held hooks?"
        verb={"Purge on #{plural(length(@edge), "node")}"}
        on_confirm="purge"
      >
        <span id="quarantine-purge-words" class="block">
          Deletes {purge_words(@class, @query)} from the pen of {names(@edge)}: at most 1000 on
          each, oldest first.
        </span>
        <span class="mt-2 block">
          Deleted hooks are gone for good. To deliver the ones that should be, release them first.
        </span>
      </.confirm>

      <.panel
        :if={@entry && @node_id}
        id="quarantine-panel"
        title="Held hook"
        close={quarantine_path(@query, %{"entry" => nil})}
      >
        <:subtitle>
          on <span class="font-mono">{@node_id}</span>
        </:subtitle>
        <%= cond do %>
          <% is_nil(@listing) -> %>
            <.skeleton id="quarantine-entry-loading" shape={:kv} />
          <% match?({:error, _}, @listing) -> %>
            <.empty id="quarantine-entry-unread">
              The pen on {@node_id} could not be read, so this hook cannot be shown.
            </.empty>
          <% @open_entry -> %>
            <.entry_detail entry={@open_entry} />
          <% true -> %>
            <.empty id="quarantine-entry-gone">
              This hook is not among those shown: it may have been released or purged since, or it
              is older than the newest the list read.
            </.empty>
        <% end %>
        <:footer :if={@open_entry}>
          <button
            id="quarantine-purge-entry"
            type="button"
            class="btn btn-sm"
            phx-click={open_confirm("quarantine-purge-entry-confirm")}
            disabled={@running}
          >
            <.icon name="hero-trash-micro" class="size-4" /> Purge this hook
          </button>
        </:footer>
      </.panel>

      <.confirm
        :if={@open_entry}
        id="quarantine-purge-entry-confirm"
        title="Purge this hook?"
        verb="Purge this hook"
        on_confirm="purge-entry"
        value={%{"id" => @open_entry["id"]}}
      >
        The hook <span class="font-mono break-all">{@open_entry["id"]}</span>
        is deleted from the pen of {@node_id} for good.
      </.confirm>
    </Layouts.app>
    """
  end

  attr :query, :map, required: true
  attr :class, :string, required: true
  attr :filtered?, :boolean, required: true

  defp filters(assigns) do
    assigns =
      assign(assigns,
        reasons: @reasons,
        clear:
          if(assigns.filtered?,
            do: quarantine_path(assigns.query, Map.put(@no_filters, "entry", nil))
          )
      )

    ~H"""
    <.filter_bar id="quarantine-filter" phx-change="filter" phx-submit="filter" clear={@clear}>
      <label class="flex flex-col gap-1 text-sm">
        <span class="text-base-content/70">Tenant</span>
        <input
          id="quarantine-tenant"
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
        <span class="text-base-content/70">Source id</span>
        <input
          id="quarantine-source-id"
          type="text"
          name="source_id"
          value={@query["source_id"]}
          placeholder="Any source"
          autocomplete="off"
          spellcheck="false"
          phx-debounce="300"
          class="input input-sm w-40 font-mono"
        />
      </label>
      <label :if={@class == "policy"} class="flex flex-col gap-1 text-sm">
        <span class="text-base-content/70">Reason</span>
        <select id="quarantine-reason" name="reason" class="select select-sm w-40">
          <option value="" selected={is_nil(@query["reason"])}>Any reason</option>
          <option
            :for={{value, word} <- @reasons}
            value={value}
            selected={@query["reason"] == value}
          >
            {word}
          </option>
        </select>
      </label>
    </.filter_bar>
    """
  end

  attr :class, :string, required: true
  attr :query, :map, required: true

  defp class_tabs(assigns) do
    assigns = assign(assigns, classes: @classes)

    ~H"""
    <div class="space-y-2">
      <nav aria-label="Class of the pen" class="tabs tabs-box w-fit">
        <.link
          :for={{value, word, _sentence} <- @classes}
          id={"quarantine-class-#{value}"}
          patch={
            quarantine_path(@query, %{
              "class" => if(value == "policy", do: value),
              "reason" => nil,
              "limit" => nil,
              "entry" => nil
            })
          }
          aria-current={value == @class && "page"}
          class={["tab", value == @class && "tab-active"]}
        >
          {word}
        </.link>
      </nav>
      <p id="quarantine-class-sentence" class="text-sm text-base-content/70">
        {class_sentence(@class)}
      </p>
    </div>
    """
  end

  defp class_sentence(class) do
    Enum.find_value(@classes, fn
      {^class, _word, sentence} -> sentence
      _other -> nil
    end)
  end

  attr :pens, :list, required: true
  attr :node_id, :string, default: nil
  attr :query, :map, required: true
  attr :class, :string, required: true

  defp node_tabs(assigns) do
    ~H"""
    <nav aria-label="Edge nodes" class="tabs tabs-border">
      <.link
        :for={pen <- @pens}
        id={"quarantine-tab-#{pen.node_id}"}
        patch={quarantine_path(@query, %{"node" => pen.node_id, "entry" => nil})}
        aria-current={pen.node_id == @node_id && "page"}
        title={tab_title(pen, @class)}
        class={["tab gap-2", pen.node_id == @node_id && "tab-active"]}
      >
        <span class="font-mono">{pen.node_id}</span>
        <span data-count class="badge badge-sm font-mono">{number(class_count(pen, @class))}</span>
      </.link>
    </nav>
    """
  end

  defp tab_title(%{unknown: :not_reached, node_id: id}, _class),
    do: "#{id} has not answered since the console started"

  defp tab_title(%{unknown: {:forbidden, scope}}, _class), do: "The service token lacks #{scope}"

  defp tab_title(pen, class) do
    case class_count(pen, class) do
      nil -> "Not scraped yet: the count comes from the node's metrics"
      n -> "#{number(n)} #{hooks(n)} held on #{pen.node_id}, by its metrics"
    end
  end

  attr :pen, :map, default: nil

  defp pen_stats(assigns) do
    ~H"""
    <div :if={@pen} id="quarantine-pen" class="flex flex-wrap gap-3">
      <.stat id="quarantine-pen-entries" label="Failed verification" value={@pen.entries || "—"} />
      <.stat
        id="quarantine-pen-bytes"
        label="Their size"
        value={bytes(@pen.bytes)}
      >
        of {bytes(@pen.max_bytes)} the pen allows
      </.stat>
      <.stat
        id="quarantine-pen-held"
        label="Held for tenants"
        value={@pen.held_hooks || "—"}
      />
    </div>
    """
  end

  defp no_release(%{release: :no_dispatch, node_id: id}),
    do:
      "#{id} does not run the dispatch role, so it cannot release its own pen. Its hooks stay " <>
        "held until they are purged, or until it runs that role."

  defp no_release(%{release: :no_queue, node_id: id}),
    do:
      "#{id} has no disk queue, so it cannot release its own pen. Its hooks stay held until " <>
        "they are purged."

  attr :class, :string, required: true
  attr :query, :map, required: true
  attr :edge, :list, required: true
  attr :running, :boolean, required: true

  defp release_review(assigns) do
    targets = Replays.targets("quarantine")
    runs_on = targets.nodes ++ targets.unknown

    assigns =
      assign(assigns,
        runs_on: runs_on,
        unknown: targets.unknown,
        left_out: assigns.edge -- runs_on
      )

    ~H"""
    <section
      id="quarantine-release-review"
      aria-label="Release"
      class="space-y-3 rounded-box border border-base-300 bg-base-100 p-4"
    >
      <h2 class="font-semibold">Release {purge_words(@class, @query)}?</h2>
      <p class="text-sm text-base-content/70">
        <%= if @class == "policy" do %>
          They are delivered with their original ids, without a new check, and charge nothing
          against the tenant's quota.
        <% else %>
          Each is checked again against its source's verifier now; those that pass are delivered,
          the rest stay held.
        <% end %>
        One replay job, under one id, paced so live traffic keeps its room.
      </p>
      <p id="quarantine-release-nodes" class="text-sm">
        <%= if @runs_on == [] do %>
          No node of this fleet can release its pen: none runs both the edge and the dispatch role
          with a disk queue.
        <% else %>
          Runs on {names(@runs_on)}.
          <span :if={@unknown != []} class="text-base-content/70">
            The roles of {names(@unknown)} are not known yet, so {if length(@unknown) == 1,
              do: "it is",
              else: "they are"} asked too.
          </span>
        <% end %>
      </p>
      <p :if={@left_out != []} id="quarantine-release-left-out" class="text-sm text-base-content/70">
        {names(@left_out)} cannot release {if length(@left_out) == 1, do: "its", else: "their"} own pen
        (no dispatch role, or no disk queue): what {if length(@left_out) == 1,
          do: "it holds",
          else: "they hold"} stays held.
      </p>
      <div class="flex gap-2">
        <button
          id="quarantine-release-start"
          type="button"
          class="btn btn-primary btn-sm"
          phx-click="release"
          disabled={@running or @runs_on == []}
        >
          Start the release on {plural(length(@runs_on), "node")}
        </button>
        <button
          id="quarantine-release-cancel"
          type="button"
          class="btn btn-ghost btn-sm"
          phx-click="release-cancel"
        >
          Cancel
        </button>
      </div>
    </section>
    """
  end

  attr :write, :map, default: nil

  defp write_outcome(assigns) do
    assigns =
      assign(assigns,
        purged:
          case assigns.write do
            %{action: {:purge, _}, result: %Write.Result{} = result} -> Quarantine.deleted(result)
            _other -> []
          end
      )

    ~H"""
    <div :if={@write} id="quarantine-write" class="space-y-3">
      <p :if={@write.running} id="quarantine-writing" class="text-sm text-base-content/70">
        {writing_words(@write.action)}
      </p>
      <.error
        :if={@write.error}
        id="quarantine-write-error"
        title="The write was not made"
        error={@write.error}
      />
      <.write_result :if={@write.result} id="quarantine-result" result={@write.result} retry="retry" />
      <ul
        :if={@purged != []}
        id="quarantine-purged"
        aria-label="What each node deleted"
        class="divide-y divide-base-300 rounded-box border border-base-300 bg-base-100"
      >
        <li
          :for={{node_id, purged} <- @purged}
          data-node={node_id}
          class="flex flex-wrap items-baseline gap-x-4 gap-y-1 px-4 py-2"
        >
          <span class="font-mono">{node_id}</span>
          <span>{purged_words(purged)}</span>
          <span :if={purged.more} class="text-base-content/70">More may remain.</span>
        </li>
      </ul>
      <button
        :if={more_nodes(@purged) != []}
        id="quarantine-purge-again"
        type="button"
        class="btn btn-sm"
        phx-click="purge-again"
        phx-value-nodes={Enum.join(more_nodes(@purged), ",")}
        disabled={@write.running}
      >
        Purge again on {names(more_nodes(@purged))}
      </button>
      <.link
        :if={release_job(@write)}
        id="quarantine-open-replay"
        navigate={~p"/replays?#{[job: release_job(@write)]}"}
        class="btn btn-sm"
      >
        Open the replay
      </.link>
    </div>
    """
  end

  defp writing_words({:purge, %{id: id}}) when is_binary(id), do: "Purging the hook…"
  defp writing_words({:purge, _filters}), do: "Purging on every edge node…"
  defp writing_words({:release, _filters, _job_id}), do: "Starting the release…"

  defp purged_words(%{deleted: 0}), do: "None matched."

  defp purged_words(%{deleted: n, bytes: bytes}),
    do: "#{number(n)} #{if n == 1, do: "hook", else: "hooks"} deleted, #{bytes(bytes)} freed."

  defp more_nodes(purged), do: for({node_id, %{more: true}} <- purged, do: node_id)

  defp release_job(%{action: {:release, _, _}, running: false, job_id: id}) when is_binary(id),
    do: id

  defp release_job(_write), do: nil

  attr :listing, :any, required: true
  attr :entries, :list, required: true
  attr :node_id, :string, required: true
  attr :class, :string, required: true
  attr :query, :map, required: true
  attr :filtered?, :boolean, required: true
  attr :list_changed, :boolean, required: true
  attr :running, :boolean, required: true

  defp held(assigns) do
    ~H"""
    <section id="quarantine-list" aria-label={"Held on #{@node_id}"} class="space-y-3">
      <%= case @listing do %>
        <% nil -> %>
          <.skeleton id="quarantine-loading" shape={:table} />
        <% {:error, error} -> %>
          <.error
            id="quarantine-error"
            title={"The pen on #{@node_id} could not be read"}
            error={error_text(error)}
            retry="refresh"
          />
        <% {:ok, listing} -> %>
          <.changed_banner :if={@list_changed} id="quarantine-changed" />
          <div class="flex flex-wrap items-center justify-between gap-2">
            <p id="quarantine-count" class="text-sm text-base-content/70">
              {count_line(listing, length(@entries))}
            </p>
            <button
              id="quarantine-purge"
              type="button"
              class="btn btn-sm"
              phx-click={open_confirm("quarantine-purge-confirm")}
              disabled={@running}
            >
              <.icon name="hero-trash-micro" class="size-4" /> Purge these
            </button>
          </div>
          <.data_table
            id="quarantined"
            rows={@entries}
            row_id={&"hook-#{&1["id"]}"}
            row_click={&JS.patch(quarantine_path(@query, %{"entry" => &1["id"]}))}
          >
            <:col :let={entry} label="Received">
              <.relative_time id={"hook-at-#{entry["id"]}"} at={entry["received_at"]} />
            </:col>
            <:col :let={entry} label="Tenant">
              <span class="font-mono">{entry["tenant_id"] || "—"}</span>
            </:col>
            <:col :let={entry} label="Source">
              <span class="font-mono">{entry["source_id"]}</span>
            </:col>
            <:col :let={entry} label="Reason">
              <span
                class={["block max-w-72 truncate", @class == "verification" && "font-mono text-xs"]}
                title={entry["reason"]}
              >
                {reason_word(entry["reason"])}
              </span>
            </:col>
            <:col :let={entry} label="Size" numeric>
              <span class="whitespace-nowrap">{bytes(entry["size"])}</span>
            </:col>
            <:col :let={entry} label="Id">
              <span class="font-mono text-xs">{entry["id"]}</span>
            </:col>
            <:empty>
              <.empty id="quarantine-none" icon="hero-shield-check">
                {empty_line(listing, @node_id, @class, @filtered?)}
              </.empty>
            </:empty>
          </.data_table>
          <p
            :for={key <- listing.narrowed}
            id={"quarantine-narrowed-#{key}"}
            class="flex items-start gap-2 text-sm text-base-content/70"
          >
            <.icon name="hero-information-circle-micro" class="mt-0.5 size-4 shrink-0 text-info" />
            <span>{narrowed_line(key, listing)}</span>
          </p>
          <div
            :if={listing.full}
            id="quarantine-full"
            class="flex flex-wrap items-center gap-2 text-sm text-base-content/70"
          >
            <.icon name="hero-information-circle-micro" class="size-4 shrink-0 text-info" />
            <span>
              These are the newest {number(listing.limit)} on {@node_id}; older ones may follow. The
              pen's list has no next page.
            </span>
            <.link
              :for={limit <- Enum.filter([500, 1000], &(&1 > listing.limit))}
              id={"quarantine-limit-#{limit}"}
              patch={quarantine_path(@query, %{"limit" => Integer.to_string(limit), "entry" => nil})}
              class="btn btn-ghost btn-xs"
            >
              Show {number(limit)}
            </.link>
          </div>
      <% end %>
    </section>
    """
  end

  attr :entry, :map, required: true

  defp entry_detail(assigns) do
    ~H"""
    <div id="quarantine-entry" class="space-y-5">
      <.kv>
        <:item label="Id"><span class="font-mono break-all">{@entry["id"]}</span></:item>
        <:item label="Class">{class_word(@entry["class"])}</:item>
        <:item label="Tenant">
          <%= if AnkusaConsole.Api.identity?(@entry["tenant_id"]) do %>
            <.link navigate={~p"/tenants/#{@entry["tenant_id"]}"} class="link link-hover font-mono">
              {@entry["tenant_id"]}
            </.link>
          <% else %>
            <span class="text-base-content/70">Not recorded</span>
          <% end %>
        </:item>
        <:item label="Source"><span class="font-mono">{@entry["source_id"]}</span></:item>
        <:item label="Reason">
          <span id="quarantine-entry-reason" class="break-all">{reason_word(@entry["reason"])}</span>
        </:item>
        <:item label="Received">{utc(@entry["received_at"])}</:item>
        <:item label="Size">{bytes(@entry["size"])}</:item>
      </.kv>

      <p id="quarantine-entry-body" class="flex items-start gap-2 text-sm text-base-content/70">
        <.icon name="hero-information-circle-micro" class="mt-0.5 size-4 shrink-0 text-info" />
        <span>Bodies are never returned: a node lists a held hook's metadata only.</span>
      </p>

      <.json id="quarantine-entry-json" value={@entry} label="As the node lists it" />
    </div>
    """
  end

  # ── words ──────────────────────────────────────────────────────────────────

  defp class_word(class) do
    Enum.find_value(@classes, class || "—", fn
      {^class, word, _sentence} -> word
      _other -> nil
    end)
  end

  defp reason_word(nil), do: "—"

  defp reason_word(reason) do
    Enum.find_value(@reasons, reason, fn
      {^reason, word} -> word
      _other -> nil
    end)
  end

  # The filter of a purge or a release, in words.
  defp purge_words(class, query) do
    tenant = query["tenant"]
    source = query["source_id"] && " sent to source #{query["source_id"]}"

    what =
      case {class, query["reason"]} do
        {"verification", _reason} ->
          ["the hooks", tenant && " of tenant #{tenant}", " that failed verification"]

        {"policy", reason} ->
          [
            "the hooks held for ",
            if(tenant, do: "tenant #{tenant}", else: "tenants"),
            reason_words(reason, tenant)
          ]
      end

    IO.iodata_to_binary(Enum.reject(what ++ [source], &is_nil/1))
  end

  defp reason_words("quota_exceeded", nil), do: " past their quota"
  defp reason_words("quota_exceeded", _tenant), do: " past its quota"
  defp reason_words("suspended", _tenant), do: " while suspended"
  defp reason_words(_any, _tenant), do: nil

  defp count_line(listing, shown) do
    read = "#{number(listing.fetched)} #{hooks(listing.fetched)} read on #{listing.node_id}"

    if listing.narrowed == [],
      do: read <> ", newest first.",
      else:
        read <> "; #{number(shown)} #{if shown == 1, do: "matches", else: "match"} the filters."
  end

  defp hooks(1), do: "hook"
  defp hooks(_n), do: "hooks"

  defp narrowed_line(:tenant, listing),
    do:
      "#{listing.node_id} lists hooks that failed verification without a tenant filter, so the " <>
        "tenant filter applies to the #{number(listing.fetched)} read."

  defp narrowed_line(:source_id, listing),
    do:
      "#{listing.node_id} lists its pen without a source filter, so the source filter applies " <>
        "to the #{number(listing.fetched)} read."

  defp narrowed_line(key, listing),
    do: "The #{key} filter applies to the #{number(listing.fetched)} read."

  defp empty_line(%{narrowed: narrowed, full: true}, node_id, _class, true) when narrowed != [],
    do: "None of the newest hooks read on #{node_id} matches these filters."

  defp empty_line(_listing, node_id, _class, true),
    do: "No hook held on #{node_id} matches these filters."

  defp empty_line(_listing, node_id, "verification", false),
    do:
      "#{node_id} holds no hook that failed verification. A source whose on_verify_failure " <>
        "is quarantine puts them here."

  defp empty_line(_listing, node_id, "policy", false),
    do:
      "#{node_id} holds no hook for a tenant. A quota whose on_exceed is quarantine, or a " <>
        "suspension in quarantine mode, puts them here."

  defp utc(ms) when is_integer(ms),
    do: ms |> DateTime.from_unix!(:millisecond) |> Calendar.strftime("%Y-%m-%d %H:%M:%S UTC")

  defp utc(_ms), do: "—"

  # The node's refusal of a filter names only the field: a sentence for it.
  defp error_text(%Error{code: "invalid_filter", field: field} = error) when is_binary(field),
    do: "#{error.node_id} refused the filter #{field}: #{filter_rule(field)}"

  defp error_text(error), do: error

  defp filter_rule("tenant"), do: "a tenant is letters, digits, _ and -, at most 64."
  defp filter_rule("reason"), do: "only the policy class holds hooks for a reason."
  defp filter_rule(_field), do: "check its value."

  defp plural(1, noun), do: "1 #{noun}"
  defp plural(n, noun), do: "#{n} #{noun}s"

  defp names([]), do: "no node"
  defp names([one]), do: one
  defp names(ids), do: Enum.join(Enum.drop(ids, -1), ", ") <> " and " <> List.last(ids)
end
