defmodule AnkusaConsoleWeb.DlqLive do
  @moduledoc """
  `/dlq`, dead letters: what failed to deliver, on which node, for which
  tenant and sink (`AnkusaConsole.DeadLetters`).

  Each dispatch node keeps its own dead letters, so the page shows one node
  at a time: a tab per dispatch node with its count (from its metrics, no
  request), and a page of that node's `GET /v1/dlq`, newest first, read with
  the operator's credential.

  The address holds everything: `?node=` (the tab; without it the first node
  whose facts are known), the filters `tenant`, `source_id`, `sink` (the
  sink's position in its source, from 0), `error_class` and `since` (unix
  milliseconds), `?cursor=` (the node's own cursor of the page shown) and
  `?entry=<key>`, the entry open in the panel. The node examines at most
  10 000 dead letters a request, so a filtered page can be short while Next
  continues; the page says so. "Replay these" carries the filters to
  `/replays?new=dlq`.

  The list never moves under the operator: a `{:changed, :dlq, _}` for the
  node shown, or a change of its count, shows "This list changed" with
  Reload (`AnkusaConsoleWeb.Refresh`, held). A node that refuses the
  operator's token ends the session.
  """
  use AnkusaConsoleWeb, :live_view
  use AnkusaConsoleWeb.Refresh

  alias AnkusaConsole.Api.Error
  alias AnkusaConsole.{Changed, DeadLetters, Fleet}
  alias AnkusaConsoleWeb.{Auth, Refresh}

  # The address's parameters, in the order the page writes them.
  @params ~w(node tenant source_id sink error_class since cursor entry)
  @filter_params ~w(tenant source_id sink error_class since)
  @filter_keys %{
    "tenant" => :tenant,
    "source_id" => :source_id,
    "sink" => :sink,
    "error_class" => :error_class,
    "since" => :since
  }
  @no_filters Map.new(@filter_params, &{&1, nil})

  @error_classes [
    {"permanent", "Permanent",
     "The sink said it will never work, or the source, sink or hook is gone."},
    {"throttled", "Throttled",
     "The destination asked for a pause, and the retry horizon ended before it passed."},
    {"transient", "Transient", "The retries ran out on a failure that might have passed."}
  ]

  @impl true
  def mount(_params, _session, socket) do
    if connected?(socket) do
      :ok = Fleet.subscribe()
      :ok = Changed.subscribe()
    end

    {:ok,
     socket
     |> assign(
       page_title: "Dead letters",
       query: %{},
       node_id: nil,
       filters: %{},
       cursor: nil,
       entry: nil,
       list_key: :unset,
       page: nil,
       entries: [],
       counts: DeadLetters.counts(),
       seen_rows: nil
     )
     |> Refresh.hold(true)}
  end

  @impl true
  def handle_params(params, _uri, socket) do
    query =
      for key <- @params, value = params[key], value not in [nil, ""], into: %{}, do: {key, value}

    filters =
      for {param, key} <- @filter_keys, value = query[param], into: %{}, do: {key, value}

    {:noreply,
     socket
     |> assign(query: query, filters: filters, cursor: query["cursor"], entry: query["entry"])
     |> select()}
  end

  # The node shown: the one the address names when it is a tab; else the one
  # already shown while it still is; else the first whose facts are known;
  # else the first tab. A change of node, filters or cursor reads the page.
  defp select(socket) do
    %{query: query, counts: counts, node_id: shown, filters: filters, cursor: cursor} =
      socket.assigns

    ids = Enum.map(counts, & &1.node_id)

    node_id =
      cond do
        query["node"] -> if query["node"] in ids, do: query["node"]
        shown in ids -> shown
        known = Enum.find(counts, &is_nil(&1.unknown)) -> known.node_id
        true -> List.first(ids)
      end

    list_key = {node_id, filters, cursor}

    cond do
      list_key == socket.assigns.list_key ->
        socket

      is_nil(node_id) ->
        assign(socket, node_id: nil, list_key: list_key, page: nil, entries: [], seen_rows: nil)

      true ->
        socket
        |> assign(node_id: node_id, list_key: list_key, page: nil, entries: [], seen_rows: nil)
        |> Refresh.now()
    end
  end

  # ── reads ──────────────────────────────────────────────────────────────────

  @impl Refresh
  def read(socket) do
    %{operator: operator, list_key: {node_id, filters, cursor} = key} = socket.assigns
    fn -> {key, DeadLetters.page(operator, node_id, filters, cursor)} end
  end

  @impl Refresh
  def loaded({:ok, {key, _result}}, %{assigns: %{list_key: shown}} = socket) when key != shown,
    do: socket

  def loaded({:ok, {_key, {:error, %Error{kind: :unauthorized}}}}, socket),
    do: Auth.token_refused(socket)

  def loaded({:ok, {_key, {:ok, page}}}, socket) do
    socket
    |> assign(page: {:ok, Map.delete(page, :entries)}, entries: page.entries)
    |> assign(:seen_rows, seen_rows(page, socket.assigns))
  end

  def loaded({:ok, {_key, {:error, error}}}, socket),
    do: assign(socket, page: {:error, error}, entries: [])

  def loaded({:exit, _reason}, socket),
    do:
      assign(socket, page: {:error, "The console could not read the dead letters."}, entries: [])

  # ── messages ───────────────────────────────────────────────────────────────

  @impl true
  def handle_info({:changed, :dlq, key}, %{assigns: %{node_id: node_id}} = socket)
      when is_binary(node_id) and key in [node_id, :all],
      do: {:noreply, Refresh.dirty(socket)}

  def handle_info({:changed, _kind, _key}, socket), do: {:noreply, socket}

  # Only a tab's node can change the tabs: a dispatch node, or one whose facts
  # are not known yet.
  def handle_info({:fleet, :node, id}, socket) do
    if Enum.any?(socket.assigns.counts, &(&1.node_id == id)),
      do: {:noreply, recount(socket)},
      else: {:noreply, socket}
  end

  def handle_info({:fleet, :nodes}, socket), do: {:noreply, recount(socket)}

  def handle_info(_message, socket), do: {:noreply, socket}

  # The tabs from the snapshots again. When the shown node's count is not the
  # one the list was read at, its list may have moved: new dead letters are in
  # no audit row, so the count is what says so.
  defp recount(socket) do
    %{node_id: node_id, seen_rows: seen} = socket.assigns
    counts = DeadLetters.counts()
    now = rows_of(counts, node_id)

    socket = assign(socket, :counts, counts)

    socket =
      if is_integer(seen) and is_integer(now) and seen != now,
        do: Refresh.dirty(socket),
        else: socket

    select(socket)
  end

  # What the node's count was when the list was read: the node's own total of
  # an unfiltered list, else its count by its metrics at that moment.
  defp seen_rows(%{total: total}, %{filters: filters}) when filters == %{} and is_integer(total),
    do: total

  defp seen_rows(_page, %{counts: counts, node_id: node_id}), do: rows_of(counts, node_id)

  defp rows_of(counts, node_id) do
    Enum.find_value(counts, fn
      %{node_id: ^node_id, rows: rows} -> rows
      _other -> nil
    end)
  end

  # ── events ─────────────────────────────────────────────────────────────────

  @impl true
  def handle_event("filter", params, socket) do
    query = socket.assigns.query

    # The field shows `since` to the second: one the operator left as shown
    # keeps the address's own value.
    since =
      if since_ms(params["since"]) == since_ms(since_value(query["since"])),
        do: query["since"],
        else: since_ms(params["since"])

    changes =
      params
      |> Map.take(~w(tenant source_id sink error_class))
      |> Map.new(fn {key, value} -> {key, value |> to_string() |> String.trim()} end)
      |> Map.put("since", since)

    wanted = Map.merge(Map.take(query, @filter_params), changes)

    if normalized(wanted) == normalized(Map.take(query, @filter_params)) do
      {:noreply, socket}
    else
      to = dlq_path(query, Map.merge(changes, %{"cursor" => nil, "entry" => nil}))
      {:noreply, push_patch(socket, to: to)}
    end
  end

  defp normalized(map),
    do: for({key, value} <- map, value not in [nil, ""], into: %{}, do: {key, value})

  # A `datetime-local` value, read as UTC, as unix milliseconds; anything
  # else is no bound.
  defp since_ms(value) when is_binary(value) do
    value = String.trim(value)
    value = if byte_size(value) == 16, do: value <> ":00", else: value

    case NaiveDateTime.from_iso8601(value) do
      {:ok, naive} ->
        naive
        |> DateTime.from_naive!("Etc/UTC")
        |> DateTime.to_unix(:millisecond)
        |> Integer.to_string()

      {:error, _reason} ->
        nil
    end
  end

  defp since_ms(_value), do: nil

  # ── addresses ──────────────────────────────────────────────────────────────

  # The page's address: the current parameters with `changes` (a nil drops
  # one), in a fixed order.
  defp dlq_path(query, changes) do
    query = Map.merge(query, changes)
    query = for key <- @params, value = query[key], value not in [nil, ""], do: {key, value}
    if query == [], do: ~p"/dlq", else: ~p"/dlq?#{query}"
  end

  defp replay_path(query) do
    filters = for key <- @filter_params, value = query[key], do: {key, value}
    ~p"/replays?#{[{"new", "dlq"} | filters]}"
  end

  # ── render ─────────────────────────────────────────────────────────────────

  @impl true
  def render(assigns) do
    assigns =
      assign(assigns,
        filtered?: assigns.filters != %{},
        open_entry: open_entry(assigns.entries, assigns.entry)
      )

    ~H"""
    <Layouts.app flash={@flash} socket={@socket} current={:dlq}>
      <:header>
        <.page_header title="Dead letters">
          Deliveries a node gave up on, newest first. Each dispatch node keeps its own.
          <:action>
            <.link id="dlq-replay" navigate={replay_path(@query)} class="btn btn-primary btn-sm">
              <.icon name="hero-arrow-path-micro" class="size-4" /> Replay these
            </.link>
          </:action>
          <:filters>
            <.filters query={@query} filtered?={@filtered?} />
          </:filters>
        </.page_header>
      </:header>

      <div class="space-y-5">
        <%= cond do %>
          <% @counts == [] -> %>
            <.empty id="dlq-no-dispatch" icon="hero-archive-box-x-mark">
              No node of this fleet keeps dead letters yet: none has answered with the dispatch role.
            </.empty>
          <% @query["node"] && is_nil(@node_id) -> %>
            <.tabs counts={@counts} node_id={@node_id} query={@query} />
            <.empty id="dlq-no-node" icon="hero-archive-box-x-mark">
              <span class="font-mono">{@query["node"]}</span>
              is not a dispatch node of this fleet, so it keeps no dead letters.
              <:action>
                <.link
                  patch={dlq_path(@query, %{"node" => nil, "cursor" => nil, "entry" => nil})}
                  class="btn btn-sm"
                >
                  Show the dead letters
                </.link>
              </:action>
            </.empty>
          <% true -> %>
            <.tabs counts={@counts} node_id={@node_id} query={@query} />
            <.dead_letters
              page={@page}
              entries={@entries}
              node_id={@node_id}
              query={@query}
              cursor={@cursor}
              filtered?={@filtered?}
              list_changed={@list_changed}
            />
        <% end %>
      </div>

      <.panel
        :if={@entry && @node_id}
        id="dlq-panel"
        title="Dead letter"
        close={dlq_path(@query, %{"entry" => nil})}
      >
        <:subtitle>
          on <span class="font-mono">{@node_id}</span>
        </:subtitle>
        <%= cond do %>
          <% is_nil(@page) -> %>
            <.skeleton id="dlq-entry-loading" shape={:kv} />
          <% match?({:error, _}, @page) -> %>
            <.empty id="dlq-entry-unread">
              The dead letters on {@node_id} could not be read, so this one cannot be shown.
            </.empty>
          <% @open_entry -> %>
            <.entry_detail entry={@open_entry} />
          <% true -> %>
            <.empty id="dlq-entry-gone">
              This dead letter is not on the page shown: it may have been replayed or purged since,
              or it is on another page.
            </.empty>
        <% end %>
      </.panel>
    </Layouts.app>
    """
  end

  defp open_entry(_entries, nil), do: nil
  defp open_entry(entries, key), do: Enum.find(entries, &(DeadLetters.entry_key(&1) == key))

  attr :query, :map, required: true
  attr :filtered?, :boolean, required: true

  defp filters(assigns) do
    assigns =
      assign(assigns,
        since: since_value(assigns.query["since"]),
        classes: @error_classes,
        clear:
          if(assigns.filtered?,
            do:
              dlq_path(assigns.query, Map.merge(@no_filters, %{"cursor" => nil, "entry" => nil}))
          )
      )

    ~H"""
    <.filter_bar id="dlq-filter" phx-change="filter" phx-submit="filter" clear={@clear}>
      <label class="flex flex-col gap-1 text-sm">
        <span class="text-base-content/70">Tenant</span>
        <input
          id="dlq-tenant"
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
          id="dlq-source-id"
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
      <label class="flex flex-col gap-1 text-sm">
        <span class="text-base-content/70" title="The sink's position in its source: 0 is the first">
          Sink
        </span>
        <input
          id="dlq-sink"
          type="number"
          name="sink"
          min="0"
          step="1"
          value={@query["sink"]}
          placeholder="Any"
          aria-describedby="dlq-sink-hint"
          phx-debounce="300"
          class="input input-sm w-20 font-mono"
        />
        <span id="dlq-sink-hint" class="sr-only">The sink's position in its source, 0 the first</span>
      </label>
      <label class="flex flex-col gap-1 text-sm">
        <span class="text-base-content/70">Error class</span>
        <select id="dlq-error-class" name="error_class" class="select select-sm w-36">
          <option value="" selected={is_nil(@query["error_class"])}>Any class</option>
          <option
            :for={{value, word, _means} <- @classes}
            value={value}
            selected={@query["error_class"] == value}
          >
            {word}
          </option>
        </select>
      </label>
      <label class="flex flex-col gap-1 text-sm">
        <span class="text-base-content/70">Since (UTC)</span>
        <input
          id="dlq-since"
          type="datetime-local"
          name="since"
          step="1"
          value={@since}
          phx-debounce="blur"
          class="input input-sm w-52 font-mono"
        />
      </label>
    </.filter_bar>
    """
  end

  defp since_value(nil), do: nil

  defp since_value(ms) do
    case Integer.parse(ms) do
      {ms, ""} ->
        case DateTime.from_unix(ms, :millisecond) do
          {:ok, at} ->
            at
            |> DateTime.to_naive()
            |> NaiveDateTime.truncate(:second)
            |> NaiveDateTime.to_iso8601()

          {:error, _reason} ->
            nil
        end

      _other ->
        nil
    end
  end

  attr :counts, :list, required: true
  attr :node_id, :string, default: nil
  attr :query, :map, required: true

  defp tabs(assigns) do
    ~H"""
    <nav aria-label="Dispatch nodes" class="tabs tabs-border">
      <.link
        :for={count <- @counts}
        id={"dlq-tab-#{count.node_id}"}
        patch={dlq_path(@query, %{"node" => count.node_id, "cursor" => nil, "entry" => nil})}
        aria-current={count.node_id == @node_id && "page"}
        title={count_title(count)}
        class={["tab gap-2", count.node_id == @node_id && "tab-active"]}
      >
        <span class="font-mono">{count.node_id}</span>
        <span data-count class="badge badge-sm font-mono">{number(count.rows)}</span>
      </.link>
    </nav>
    """
  end

  defp count_title(%{unknown: :not_reached, node_id: id}),
    do: "#{id} has not answered since the console started"

  defp count_title(%{unknown: {:forbidden, scope}}), do: "The service token lacks #{scope}"
  defp count_title(%{rows: nil}), do: "Not scraped yet: the count comes from the node's metrics"

  defp count_title(%{rows: rows, node_id: id}),
    do:
      "#{number(rows)} dead #{if rows == 1, do: "letter", else: "letters"} on #{id}, by its metrics"

  attr :page, :any, required: true
  attr :entries, :list, required: true
  attr :node_id, :string, required: true
  attr :query, :map, required: true
  attr :cursor, :string, default: nil
  attr :filtered?, :boolean, required: true
  attr :list_changed, :boolean, required: true

  defp dead_letters(assigns) do
    ~H"""
    <section id="dlq-list" aria-label={"Dead letters on #{@node_id}"} class="space-y-3">
      <%= case @page do %>
        <% nil -> %>
          <.skeleton id="dlq-loading" shape={:table} />
        <% {:error, error} -> %>
          <.error
            id="dlq-error"
            title={"The dead letters on #{@node_id} could not be read"}
            error={error_text(error)}
            retry="refresh"
          />
          <.link
            :if={@cursor}
            id="dlq-first"
            patch={dlq_path(@query, %{"cursor" => nil, "entry" => nil})}
            class="btn btn-sm"
          >
            First page
          </.link>
        <% {:ok, page} -> %>
          <.changed_banner :if={@list_changed} id="dlq-changed" />
          <p :if={is_integer(page.total)} id="dlq-total" class="text-sm text-base-content/70">
            {total_line(page.total, @node_id, @filtered?)}
          </p>
          <.data_table
            id="dead-letters"
            rows={@entries}
            row_id={&"dlq-#{DeadLetters.entry_key(&1)}"}
            row_click={&JS.patch(dlq_path(@query, %{"entry" => DeadLetters.entry_key(&1)}))}
          >
            <:col :let={entry} label="Dead-lettered">
              <.relative_time
                id={"dlq-at-#{DeadLetters.entry_key(entry)}"}
                at={entry["dead_lettered_at"]}
              />
            </:col>
            <:col :let={entry} label="Tenant">
              <span class="font-mono">{entry["tenant_id"] || "—"}</span>
            </:col>
            <:col :let={entry} label="Source">
              <span class="font-mono">{entry["source_id"]}</span>
            </:col>
            <:col :let={entry} label="Sink" numeric>{number(entry["sink"])}</:col>
            <:col :let={entry} label="Error class">{error_class(entry["error_class"])}</:col>
            <:col :let={entry} label="Reason">
              <span class="block max-w-72 truncate font-mono text-xs" title={entry["reason"]}>
                {entry["reason"]}
              </span>
            </:col>
            <:col :let={entry} label="Size" numeric>
              <span class="whitespace-nowrap">{bytes(entry["size"])}</span>
            </:col>
            <:col :let={entry} label="Id">
              <span class="font-mono text-xs">{entry["id"]}</span>
            </:col>
            <:empty>
              <.empty id="dlq-none" icon="hero-archive-box-x-mark">
                {empty_line(page, @node_id, @filtered?, @cursor)}
              </.empty>
            </:empty>
          </.data_table>
          <p
            :if={page.short}
            id="dlq-short"
            class="flex items-start gap-2 text-sm text-base-content/70"
          >
            <.icon name="hero-information-circle-micro" class="mt-0.5 size-4 shrink-0 text-info" />
            <span>
              {@node_id} examines at most 10,000 dead letters for one request, so this page is
              short. Next continues from where it stopped.
            </span>
          </p>
          <nav
            :if={@cursor || page.next_cursor}
            aria-label="Dead letter pages"
            class="flex items-center gap-2"
          >
            <.link
              :if={@cursor}
              id="dlq-first"
              patch={dlq_path(@query, %{"cursor" => nil, "entry" => nil})}
              class="btn btn-ghost btn-sm"
            >
              First page
            </.link>
            <.link
              :if={page.next_cursor}
              id="dlq-next"
              patch={dlq_path(@query, %{"cursor" => page.next_cursor, "entry" => nil})}
              class="btn btn-sm"
            >
              Next <.icon name="hero-chevron-right-micro" class="size-4" />
            </.link>
          </nav>
      <% end %>
    </section>
    """
  end

  attr :entry, :map, required: true

  defp entry_detail(assigns) do
    ~H"""
    <div id="dlq-entry" class="space-y-5">
      <.kv>
        <:item label="Id"><span class="font-mono break-all">{@entry["id"]}</span></:item>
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
        <:item label="Sink">
          <%= if is_integer(@entry["sink"]) do %>
            <span class="font-mono">{@entry["sink"]}</span>
            <span class="text-sm text-base-content/70">(its position in the source, 0 the first)</span>
          <% else %>
            <span class="text-base-content/70">Not recorded</span>
          <% end %>
        </:item>
        <:item label="Error class">
          <span>{error_class(@entry["error_class"])}</span>
          <span :if={means(@entry["error_class"])} class="block text-sm text-base-content/70">
            {means(@entry["error_class"])}
          </span>
        </:item>
        <:item label="Reason">
          <span id="dlq-entry-reason" class="font-mono text-sm break-all">{@entry["reason"]}</span>
        </:item>
        <:item label="Dead-lettered">{utc(@entry["dead_lettered_at"])}</:item>
        <:item label="Received">{utc(@entry["received_at"])}</:item>
        <:item label="Size">{bytes(@entry["size"])}</:item>
        <:item label="Content type">
          <span class="font-mono">{@entry["content_type"] || "—"}</span>
        </:item>
        <:item label="Queue sequence">
          <span class="font-mono">{number(@entry["seq"])}</span>
        </:item>
      </.kv>

      <p id="dlq-entry-body" class="flex items-start gap-2 text-sm text-base-content/70">
        <.icon name="hero-information-circle-micro" class="mt-0.5 size-4 shrink-0 text-info" />
        <span>Bodies are never returned: a node lists a dead letter's metadata only.</span>
      </p>

      <.json id="dlq-entry-json" value={@entry} label="As the node lists it" />
    </div>
    """
  end

  # ── words ──────────────────────────────────────────────────────────────────

  defp error_class(nil), do: "—"

  defp error_class(class) do
    Enum.find_value(@error_classes, class, fn
      {^class, word, _means} -> word
      _other -> nil
    end)
  end

  defp means(class) do
    Enum.find_value(@error_classes, fn
      {^class, _word, means} -> means
      _other -> nil
    end)
  end

  defp utc(ms) when is_integer(ms),
    do: ms |> DateTime.from_unix!(:millisecond) |> Calendar.strftime("%Y-%m-%d %H:%M:%S UTC")

  defp utc(_ms), do: "—"

  defp total_line(total, node_id, true),
    do: "#{number(total)} #{letters(total)} on #{node_id} match these filters."

  defp total_line(total, node_id, false), do: "#{number(total)} #{letters(total)} on #{node_id}."

  defp letters(1), do: "dead letter"
  defp letters(_n), do: "dead letters"

  defp empty_line(%{next_cursor: next}, node_id, _filtered?, _cursor) when is_binary(next),
    do: "No dead letter on #{node_id} matched in the part this request examined."

  defp empty_line(_page, node_id, true, _cursor),
    do: "No dead letter on #{node_id} matches these filters."

  defp empty_line(_page, node_id, false, cursor) when is_binary(cursor),
    do: "No dead letter on #{node_id} after the last page."

  defp empty_line(_page, node_id, false, nil),
    do:
      "#{node_id} holds no dead letter. A delivery is dead-lettered when its sink refuses it " <>
        "for good or its retries run out."

  # The node's refusal of a filter names only the field: a sentence for it.
  defp error_text(%Error{code: "invalid_filter", field: "cursor"} = error),
    do: "#{error.node_id} did not give this page's cursor. Start again from the first page."

  defp error_text(%Error{code: "invalid_filter", field: field} = error) when is_binary(field),
    do: "#{error.node_id} refused the filter #{field}: #{filter_rule(field)}"

  defp error_text(error), do: error

  defp filter_rule("sink"), do: "a sink is its position in the source, a number from 0."
  defp filter_rule("since"), do: "it is a time, in unix milliseconds."
  defp filter_rule("error_class"), do: "it is permanent, throttled or transient."
  defp filter_rule(_field), do: "check its value."
end
