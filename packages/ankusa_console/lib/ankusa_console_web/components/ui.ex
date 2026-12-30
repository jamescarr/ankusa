defmodule AnkusaConsoleWeb.UI do
  @moduledoc """
  The components every page of the console is built from (DESIGN.md). A page
  uses these and `AnkusaConsoleWeb.CoreComponents` (`button/1`, `input/1`,
  `icon/1`, `flash/1`); a component only one page needs lives in that page.

  | Component | What it is |
  | --- | --- |
  | `status/1` | a dot or icon followed by the word of DESIGN.md's "Status words" |
  | `page_header/1` | the title, its line of context, at most one primary action, the filters |
  | `data_table/1` | a dense list (`table table-sm`), rows from a list or a stream, a row that opens |
  | `filter_bar/1` | a page's filters, as one form |
  | `panel/1` | the detail panel that slides over a list: addressable, closed by Esc |
  | `kv/1` | labels and their values |
  | `json/1` | a JSON value, pretty and monospace, with a copy button |
  | `diff/1` | two JSON values, the keys that change marked |
  | `sparkline/1` | a series as a line, with its last value as a number |
  | `stat/1` | one number and its label |
  | `node_chips/1` | a value or a status per node |
  | `write_result/1` | what each node answered to a write, and Retry for the ones that failed |
  | `partial_banner/1`, `changed_banner/1` | "1 of 2 nodes answered", "This list changed. Reload" |
  | `empty/1`, `error/1`, `skeleton/1` | the states of DESIGN.md's "States" |
  | `confirm/1` | the confirmation of a destructive action, a native `<dialog>` |
  | `kbd/1`, `relative_time/1` | a key; an age that ticks in the browser |

  Nothing here shows a state by color alone: a colored dot or icon always has
  its word beside it, and text is never colored. `number/1` and `bytes/1`
  write numbers the way DESIGN.md's "Words" asks.
  """
  use Phoenix.Component

  import AnkusaConsoleWeb.CoreComponents, only: [icon: 1]

  alias AnkusaConsole.Api.Error
  alias AnkusaConsole.Fleet.Write
  alias Phoenix.LiveView.JS

  ## Status

  # DESIGN.md, "Status words": per kind, each state's word, its color, and
  # its mark (a dot, a hollow dot, or the link icon).
  @statuses [
    node: [
      {"healthy", "Healthy", :success, :dot},
      {"degraded", "Degraded", :warning, :dot},
      {"not_ready", "Not ready", :error, :dot},
      {"draining", "Draining", :info, :dot},
      {"unreachable", "Unreachable", :error, :hollow},
      {"unauthorized", "Unauthorized", :error, :dot},
      {"connecting", "Connecting", :neutral, :dot}
    ],
    convergence: [
      {"shared", "Shared", :neutral, :link},
      {"in_sync", "In sync", :success, :dot},
      {"drifted", "Drifted", :warning, :dot},
      {"unknown", "Unknown", :neutral, :dot}
    ],
    outcome: [
      {"applied", "Applied", :success, :dot},
      {"unchanged", "No change", :neutral, :dot},
      {"skipped", "Not applicable", :neutral, :dot},
      {"failed", "Failed", :error, :dot}
    ],
    tenant: [
      {"active", "Active", :neutral, :dot},
      {"suspended_reject", "Suspended (reject)", :error, :dot},
      {"suspended_quarantine", "Suspended (quarantine)", :warning, :dot}
    ],
    quota: [
      {"ok", "Within quota", :success, :dot},
      {"warning", "Near quota", :warning, :dot},
      {"exceeded", "Over quota", :error, :dot}
    ],
    replay: [
      {"running", "Running", :info, :dot},
      {"paused", "Paused", :warning, :dot},
      {"done", "Done", :success, :dot},
      {"cancelled", "Cancelled", :neutral, :dot},
      {"failed", "Failed", :error, :dot}
    ],
    check: [
      {"ok", "OK", :success, :dot},
      {"failing", "Failing", :error, :dot},
      {"draining", "Draining", :info, :dot}
    ]
  ]

  @kinds Keyword.keys(@statuses)

  @lookup for {kind, states} <- @statuses,
              {state, word, color, mark} <- states,
              into: %{},
              do: {{kind, state}, {word, color, mark}}

  @typedoc "A kind of status: what the word is about."
  @type kind :: :node | :convergence | :outcome | :tenant | :quota | :replay | :check

  @doc """
  Every state of every kind, with its word, in DESIGN.md's order:
  `[{kind, [{state, word}]}]`. A tenant's suspension is the state
  `{:suspended, mode}`, written here as `"suspended_<mode>"`.
  """
  @spec statuses() :: [{kind(), [{String.t(), String.t()}]}]
  def statuses do
    for {kind, states} <- @statuses,
        do: {kind, for({state, word, _color, _mark} <- states, do: {state, word})}
  end

  @doc """
  A status: a colored dot (hollow for an unreachable node, the link icon for a
  shared object) followed by its word, from DESIGN.md's table.

  `state` is an atom or a string (`:in_sync`, `"in_sync"`), or for a tenant
  `:active` or `{:suspended, mode}`. A state the table does not have shows its
  own name, with a neutral dot.

      <.status kind={:node} state={:healthy} />
      <.status kind={:tenant} state={{:suspended, "quarantine"}} />
  """
  attr :kind, :atom, required: true, values: @kinds
  attr :state, :any, required: true
  attr :class, :any, default: nil
  attr :rest, :global

  def status(assigns) do
    key = state_key(assigns.state)
    {word, color, mark} = Map.get(@lookup, {assigns.kind, key}, {humanize(key), :neutral, :dot})
    assigns = assign(assigns, key: key, word: word, color: color, mark: mark)

    ~H"""
    <span
      data-status={"#{@kind}:#{@key}"}
      class={["inline-flex items-center gap-1.5 whitespace-nowrap", @class]}
      {@rest}
    >
      <span :if={@mark == :dot} aria-hidden="true" class={["status", dot_color(@color)]} />
      <span
        :if={@mark == :hollow}
        aria-hidden="true"
        class="status border-[1.5px] border-error bg-transparent!"
      />
      <.icon
        :if={@mark == :link}
        name="hero-link-micro"
        class="size-3.5 shrink-0 text-base-content/70"
      />
      <span>{@word}</span>
    </span>
    """
  end

  defp state_key({:suspended, mode}), do: "suspended_#{mode}"
  defp state_key(state) when is_atom(state), do: Atom.to_string(state)
  defp state_key(state) when is_binary(state), do: state

  defp humanize(key), do: key |> String.replace("_", " ") |> String.capitalize()

  defp dot_color(:success), do: "status-success"
  defp dot_color(:warning), do: "status-warning"
  defp dot_color(:error), do: "status-error"
  defp dot_color(:info), do: "status-info"
  defp dot_color(:neutral), do: "bg-base-content/40!"

  ## Page header

  @doc """
  A page's header, for `Layouts.app`'s `header` slot: the title with its
  statuses (`meta`), one line of context, at most one primary action, and the
  page's filters below.
  """
  attr :title, :string, required: true
  slot :meta, doc: "statuses beside the title"
  slot :inner_block, doc: "one line of context"
  slot :action, doc: "the page's one primary action"
  slot :filters

  def page_header(assigns) do
    ~H"""
    <div class="flex flex-wrap items-center gap-x-4 gap-y-2">
      <div class="min-w-0 flex-1">
        <div class="flex min-w-0 items-center gap-3">
          <h1 class="truncate text-xl font-semibold">{@title}</h1>
          <div :if={@meta != []} class="flex shrink-0 items-center gap-3 text-sm">
            {render_slot(@meta)}
          </div>
        </div>
        <p :if={@inner_block != []} class="truncate text-sm text-base-content/70">
          {render_slot(@inner_block)}
        </p>
      </div>
      <div :if={@action != []} class="flex shrink-0 items-center gap-2">
        {render_slot(@action)}
      </div>
    </div>
    <div :if={@filters != []} class="mt-2">{render_slot(@filters)}</div>
    """
  end

  ## Data table

  @doc """
  A dense list: `table table-sm`, at full width, its header row in weight 500.

  `rows` is a list or a LiveView stream. For a stream the row id is the
  stream's and each row's item is its value, unless `row_id` and `row_item`
  say otherwise. `row_click` takes a row's item and returns what clicking it,
  or pressing Enter on it, does (a `JS` command, usually `JS.patch/1` to the
  row's panel); such a row can be reached with Tab. Enter opens it only while
  the row itself has focus, and a link, button or field inside it keeps its
  clicks to itself, the click a key press makes of Enter or Space included.

  The `empty` slot is shown when there is no row, a stream's included. Under
  768 px the table keeps its first two columns.

      <.data_table id="routes" rows={@streams.routes} row_click={&JS.patch(~p"/routes?route=\#{&1.id}")}>
        <:col :let={route} label="Id">{route.id}</:col>
        <:empty><.empty>No route on this page.</.empty></:empty>
      </.data_table>
  """
  attr :id, :string, required: true
  attr :rows, :any, required: true, doc: "a list, or a LiveView stream"
  attr :row_id, :any, default: nil, doc: "a row's DOM id"
  attr :row_item, :any, default: nil, doc: "a row's item, given to the column slots"
  attr :row_click, :any, default: nil, doc: "a row's item -> the JS command that opens it"
  attr :class, :any, default: nil

  slot :col, required: true do
    attr :label, :string
    attr :numeric, :boolean, doc: "right-aligned, tabular numbers"
    attr :class, :any
  end

  slot :empty, doc: "what an empty table shows"

  def data_table(assigns) do
    stream? = match?(%Phoenix.LiveView.LiveStream{}, assigns.rows)

    assigns =
      assigns
      |> assign(:stream?, stream?)
      |> assign(:row_id, assigns.row_id || (stream? && fn {id, _item} -> id end))
      |> assign(:row_item, assigns.row_item || if(stream?, do: &elem(&1, 1), else: & &1))
      |> assign(:cols, Enum.with_index(assigns.col))

    ~H"""
    <div
      id={"#{@id}-table"}
      phx-hook=".DataTable"
      data-own-click={%JS{}}
      class={["overflow-x-auto", @class]}
    >
      <table class="table table-sm">
        <thead>
          <tr>
            <th
              :for={{col, i} <- @cols}
              class={[
                "font-medium text-base-content/70",
                i >= 2 && "max-md:hidden",
                col[:numeric] && "text-right"
              ]}
            >
              {col[:label]}
            </th>
          </tr>
        </thead>
        <tbody id={@id} phx-update={@stream? && "stream"}>
          <tr :if={@empty != []} id={"#{@id}-empty"} class="hidden only:table-row">
            <td colspan={length(@cols)}>{render_slot(@empty)}</td>
          </tr>
          <tr
            :for={row <- @rows}
            id={@row_id && @row_id.(row)}
            tabindex={@row_click && "0"}
            phx-click={@row_click && @row_click.(@row_item.(row))}
            phx-keydown={@row_click && @row_click.(@row_item.(row))}
            phx-key={@row_click && "Enter"}
            class={[
              @row_click &&
                "cursor-pointer transition-colors duration-150 hover:bg-base-200 focus-visible:bg-base-200 focus-visible:outline-offset-[-2px]"
            ]}
          >
            <td
              :for={{col, i} <- @cols}
              class={[
                i >= 2 && "max-md:hidden",
                col[:numeric] && "text-right font-mono",
                col[:class]
              ]}
            >
              {render_slot(col, @row_item.(row))}
            </td>
          </tr>
        </tbody>
      </table>
    </div>
    <script :type={Phoenix.LiveView.ColocatedHook} name=".DataTable">
      import {strays} from "@/js/rows"

      // LiveView gives a click to the nearest `phx-click`, which for a
      // control of a cell without one is the row. Such a control gets the
      // command that does nothing, before LiveView's listener on the window
      // looks, so the row stays shut.
      export default {
        mounted() {
          this.el.addEventListener("click", event => {
            if (strays(event.target, this.el)) {
              event.target.setAttribute("phx-click", this.el.dataset.ownClick)
            }
          })
        },
      }
    </script>
    """
  end

  ## Filter bar

  @doc """
  A page's filters, as one form whose fields change the page's address
  (`phx-change` and `phx-submit` among the global attributes). `clear` is the
  address without filters; when given, a Clear link patches to it.
  """
  attr :id, :string, required: true
  attr :clear, :string, default: nil
  attr :rest, :global, include: ~w(phx-change phx-submit phx-target)
  slot :inner_block, required: true

  def filter_bar(assigns) do
    ~H"""
    <form id={@id} role="search" class="flex flex-wrap items-end gap-3" {@rest}>
      {render_slot(@inner_block)}
      <.link :if={@clear} patch={@clear} class="btn btn-ghost btn-sm">Clear</.link>
    </form>
    """
  end

  ## Panel

  @doc """
  The detail panel that slides over a list from the right (560 px, the full
  width under 768 px). It is rendered when the page's address says it is open,
  and closed by patching to `close`: its close button, or Esc anywhere on the
  page unless a dialog is open. Focus moves into it when it opens and goes back
  to what opened it (a table row) when it closes.
  """
  attr :id, :string, required: true
  attr :title, :string, required: true
  attr :close, :string, required: true, doc: "the address of the page without the panel"
  slot :subtitle
  slot :inner_block, required: true
  slot :footer, doc: "the panel's actions"

  def panel(assigns) do
    ~H"""
    <aside
      id={@id}
      role="region"
      aria-labelledby={"#{@id}-title"}
      tabindex="-1"
      phx-hook=".Panel"
      data-close={@close}
      class="fixed inset-y-0 right-0 z-30 flex w-full flex-col border-l border-base-300 bg-base-100 outline-none transition-transform duration-200 ease-out md:w-[560px] motion-safe:starting:translate-x-full"
    >
      <header class="flex shrink-0 items-start gap-3 border-b border-base-300 bg-base-200 px-5 py-3">
        <div class="min-w-0 flex-1">
          <h2 id={"#{@id}-title"} class="truncate text-lg font-semibold">{@title}</h2>
          <div :if={@subtitle != []} class="text-sm text-base-content/70">
            {render_slot(@subtitle)}
          </div>
        </div>
        <.link
          patch={@close}
          aria-label="Close"
          title="Close (Esc)"
          class="btn btn-ghost btn-sm btn-square"
        >
          <.icon name="hero-x-mark" class="size-5" />
        </.link>
      </header>
      <div data-clamp-scroll class="min-h-0 flex-1 overflow-y-auto px-5 py-4">
        {render_slot(@inner_block)}
      </div>
      <footer
        :if={@footer != []}
        class="flex shrink-0 flex-wrap items-center gap-2 border-t border-base-300 px-5 py-3"
      >
        {render_slot(@footer)}
      </footer>
    </aside>
    <script :type={Phoenix.LiveView.ColocatedHook} name=".Panel">
      export default {
        mounted() {
          const opener = document.activeElement
          this.openerId = opener && opener !== document.body ? opener.id : null
          this.el.focus({preventScroll: true})
          this.onKey = event => {
            if (event.key !== "Escape" || event.defaultPrevented) return
            if (document.querySelector("dialog[open]")) return
            event.preventDefault()
            this.js().patch(this.el.dataset.close)
          }
          window.addEventListener("keydown", this.onKey)
        },
        destroyed() {
          window.removeEventListener("keydown", this.onKey)
          const lost = !document.activeElement || document.activeElement === document.body
          const opener = this.openerId && document.getElementById(this.openerId)
          if (lost && opener) opener.focus({preventScroll: true})
        },
      }
    </script>
    """
  end

  ## Key and value

  @doc "Labels and their values, as a definition list in two columns."
  slot :item, required: true do
    attr :label, :string, required: true
  end

  def kv(assigns) do
    ~H"""
    <dl class="grid grid-cols-[minmax(7rem,max-content)_minmax(0,1fr)] gap-x-6 gap-y-2">
      <%= for item <- @item do %>
        <dt class="font-medium text-base-content/70">{item.label}</dt>
        <dd class="min-w-0 break-words">{render_slot(item)}</dd>
      <% end %>
    </dl>
    """
  end

  ## JSON

  @doc """
  A JSON value, pretty-printed with its keys in order, in monospace, with a
  button that copies it.
  """
  attr :id, :string, required: true
  attr :value, :any, required: true
  attr :label, :string, default: "JSON"

  def json(assigns) do
    assigns = assign(assigns, :text, pretty(assigns.value))

    ~H"""
    <div id={@id} class="overflow-hidden rounded-box border border-base-300 bg-base-200">
      <div class="flex items-center justify-between gap-2 border-b border-base-300 py-1 pr-1 pl-3">
        <span class="text-xs font-medium text-base-content/70">{@label}</span>
        <button
          type="button"
          id={"#{@id}-copy"}
          phx-hook=".Copy"
          data-copy={"#{@id}-text"}
          class="btn btn-ghost btn-xs"
        >
          <.icon name="hero-clipboard-document-micro" class="size-3.5" />
          <span data-label>Copy</span>
        </button>
      </div>
      <pre
        id={"#{@id}-text"}
        tabindex="0"
        class="max-h-96 overflow-auto p-3 font-mono text-sm leading-relaxed"
      >{@text}</pre>
    </div>
    <script :type={Phoenix.LiveView.ColocatedHook} name=".Copy">
      export default {
        mounted() {
          this.el.addEventListener("click", async () => {
            const source = document.getElementById(this.el.dataset.copy)
            if (!source) return
            const text = source.textContent
            let copied = false
            try {
              await navigator.clipboard.writeText(text)
              copied = true
            } catch (_error) {
              const range = document.createRange()
              range.selectNodeContents(source)
              const selection = window.getSelection()
              selection.removeAllRanges()
              selection.addRange(range)
              copied = document.execCommand("copy")
            }
            const label = this.el.querySelector("[data-label]")
            label.textContent = copied ? "Copied" : "Select and copy"
            clearTimeout(this.reset)
            this.reset = setTimeout(() => (label.textContent = "Copy"), 1500)
          })
        },
        destroyed() {
          clearTimeout(this.reset)
        },
      }
    </script>
    """
  end

  @doc """
  A JSON value as text: two-space indents, an object's keys sorted, `[]` and
  `{}` for an empty list and object.
  """
  @spec pretty(term()) :: String.t()
  def pretty(value), do: value |> pretty(0) |> IO.iodata_to_binary()

  defp pretty(map, _depth) when map == %{}, do: "{}"

  defp pretty(map, depth) when is_map(map) and not is_struct(map) do
    pad = indent(depth + 1)

    fields =
      map
      |> Enum.map(fn {key, value} -> {to_string(key), value} end)
      |> Enum.sort_by(&elem(&1, 0))
      |> Enum.map(fn {key, value} -> [pad, JSON.encode!(key), ": ", pretty(value, depth + 1)] end)
      |> Enum.intersperse(",\n")

    ["{\n", fields, "\n", indent(depth), "}"]
  end

  defp pretty([], _depth), do: "[]"

  defp pretty(list, depth) when is_list(list) do
    pad = indent(depth + 1)
    items = list |> Enum.map(&[pad, pretty(&1, depth + 1)]) |> Enum.intersperse(",\n")
    ["[\n", items, "\n", indent(depth), "]"]
  end

  defp pretty(value, _depth), do: JSON.encode!(value)

  defp indent(depth), do: String.duplicate("  ", depth)

  ## Diff

  @doc """
  Two JSON values side by side, one row per key (a nested key as its path,
  `quota.hooks`, `ip_rules[0].cidr`): the rows whose value changes, appears or
  goes away are marked with a word and an icon, and a line above says how
  many do.
  """
  attr :id, :string, required: true
  attr :before, :any, required: true
  attr :after, :any, required: true
  attr :before_label, :string, default: "Before"
  attr :after_label, :string, default: "After"

  def diff(assigns) do
    rows = diff_rows(assigns.before, assigns.after)

    assigns =
      assign(assigns,
        rows: rows,
        changed: Enum.count(rows, &(&1.change != :same))
      )

    ~H"""
    <div id={@id} class="space-y-2">
      <p class="text-sm text-base-content/70">
        <%= if @changed == 0 do %>
          No changes.
        <% else %>
          {@changed} of {length(@rows)} {if length(@rows) == 1, do: "key", else: "keys"} change.
        <% end %>
      </p>
      <div class="overflow-x-auto rounded-box border border-base-300">
        <table class="table table-sm">
          <thead>
            <tr>
              <th class="font-medium text-base-content/70">Key</th>
              <th class="font-medium text-base-content/70">{@before_label}</th>
              <th class="font-medium text-base-content/70">{@after_label}</th>
              <th class="relative font-medium text-base-content/70">
                <span class="sr-only">Change</span>
              </th>
            </tr>
          </thead>
          <tbody>
            <tr
              :for={row <- @rows}
              data-path={row.path}
              data-change={row.change}
              class={change_row(row.change)}
            >
              <td class="font-mono">{row.path}</td>
              <td class="font-mono break-all">{row.before}</td>
              <td class="font-mono break-all">{row.after}</td>
              <td class="whitespace-nowrap">
                <span :if={row.change != :same} class="inline-flex items-center gap-1.5">
                  <.icon
                    name={change_icon(row.change)}
                    class={["size-3.5", change_color(row.change)]}
                  />
                  {change_word(row.change)}
                </span>
              </td>
            </tr>
          </tbody>
        </table>
      </div>
    </div>
    """
  end

  @doc """
  The rows of `diff/1`: every leaf of either value by its path, in the order
  of `before` then the paths only `after` has, with `:same`, `:changed`,
  `:added` or `:removed`. A value is shown as JSON, an absent one as "—".
  """
  @spec diff_rows(term(), term()) :: [
          %{
            path: String.t(),
            before: String.t(),
            after: String.t(),
            change: :same | :changed | :added | :removed
          }
        ]
  def diff_rows(before, after_value) do
    old_leaves = leaves(before, "")
    new_leaves = leaves(after_value, "")
    # An empty object or list the other side fills is shown by its new keys.
    old = drop_filled(old_leaves, new_leaves)
    new = drop_filled(new_leaves, old_leaves)
    old_map = Map.new(old)
    new_map = Map.new(new)

    paths =
      Enum.map(old, &elem(&1, 0)) ++
        for {path, _value} <- new, not Map.has_key?(old_map, path), do: path

    for path <- paths do
      case {Map.fetch(old_map, path), Map.fetch(new_map, path)} do
        {{:ok, a}, {:ok, a}} -> %{path: path, before: shown(a), after: shown(a), change: :same}
        {{:ok, a}, {:ok, b}} -> %{path: path, before: shown(a), after: shown(b), change: :changed}
        {{:ok, a}, :error} -> %{path: path, before: shown(a), after: "—", change: :removed}
        {:error, {:ok, b}} -> %{path: path, before: "—", after: shown(b), change: :added}
      end
    end
  end

  defp drop_filled(leaves, other) do
    Enum.reject(leaves, fn {path, value} ->
      value in [%{}, []] and Enum.any?(other, fn {other_path, _} -> inside?(other_path, path) end)
    end)
  end

  defp inside?(path, ""), do: path != ""

  defp inside?(path, prefix),
    do: String.starts_with?(path, prefix <> ".") or String.starts_with?(path, prefix <> "[")

  defp leaves(nil, ""), do: []

  defp leaves(map, prefix) when is_map(map) and not is_struct(map) and map_size(map) > 0 do
    map
    |> Enum.map(fn {key, value} -> {to_string(key), value} end)
    |> Enum.sort_by(&elem(&1, 0))
    |> Enum.flat_map(fn {key, value} -> leaves(value, join(prefix, key)) end)
  end

  defp leaves([_ | _] = list, prefix) do
    list
    |> Enum.with_index()
    |> Enum.flat_map(fn {value, i} -> leaves(value, "#{prefix}[#{i}]") end)
  end

  defp leaves(value, prefix), do: [{prefix, value}]

  defp join("", key), do: key
  defp join(prefix, key), do: prefix <> "." <> key

  defp shown(value), do: JSON.encode!(value)

  defp change_row(:changed), do: "bg-warning/10"
  defp change_row(:added), do: "bg-success/10"
  defp change_row(:removed), do: "bg-error/10"
  defp change_row(:same), do: "text-base-content/70"

  defp change_icon(:changed), do: "hero-pencil-square-micro"
  defp change_icon(:added), do: "hero-plus-micro"
  defp change_icon(:removed), do: "hero-minus-micro"

  defp change_color(:changed), do: "text-warning"
  defp change_color(:added), do: "text-success"
  defp change_color(:removed), do: "text-error"

  defp change_word(:changed), do: "Changed"
  defp change_word(:added), do: "Added"
  defp change_word(:removed), do: "Removed"

  ## Sparkline and stat

  @doc """
  A series as a line (inline SVG), with its last value as a number beside it:
  never a chart without a number. `value` replaces the number shown; `unit`
  follows it.
  """
  attr :values, :list, required: true
  attr :label, :string, required: true, doc: "what the series is, for a screen reader"
  attr :value, :string, default: nil
  attr :unit, :string, default: nil
  attr :class, :any, default: nil

  def sparkline(assigns) do
    last = List.last(assigns.values)

    assigns =
      assign(assigns,
        points: sparkline_points(assigns.values),
        shown: assigns.value || number(last)
      )

    ~H"""
    <span class={["inline-flex items-center gap-2", @class]}>
      <svg
        viewBox="0 0 100 24"
        preserveAspectRatio="none"
        role="img"
        aria-label={"#{@label}: #{@shown}#{@unit && " " <> @unit}"}
        class="h-6 w-24 shrink-0 text-base-content/60"
      >
        <polyline
          points={@points}
          fill="none"
          stroke="currentColor"
          stroke-width="1.5"
          stroke-linejoin="round"
          vector-effect="non-scaling-stroke"
        />
      </svg>
      <span class="font-mono">{@shown}<span :if={@unit} class="text-base-content/70">{" #{@unit}"}</span></span>
    </span>
    """
  end

  @doc """
  The points of a sparkline in a 100 × 24 box: the lowest value at the bottom
  and the highest at the top, a flat series in the middle, an empty one a flat
  line.
  """
  @spec sparkline_points([number()]) :: String.t()
  def sparkline_points([]), do: "0,12 100,12"
  def sparkline_points([value]), do: sparkline_points([value, value])

  def sparkline_points(values) do
    {low, high} = Enum.min_max(values)
    last = length(values) - 1

    values
    |> Enum.with_index()
    |> Enum.map_join(" ", fn {value, i} ->
      y = if high == low, do: 12.0, else: 22 - (value - low) / (high - low) * 20
      "#{coordinate(i * 100 / last)},#{coordinate(y)}"
    end)
  end

  defp coordinate(value), do: :erlang.float_to_binary(value / 1, decimals: 1)

  @doc """
  One number and its label, in a box. A number `value` is written with
  `number/1`; the inner block is a line of context or a sparkline.
  """
  attr :label, :string, required: true
  attr :value, :any, required: true
  attr :unit, :string, default: nil
  attr :rest, :global
  slot :inner_block

  def stat(assigns) do
    assigns =
      assign(
        assigns,
        :shown,
        if(is_number(assigns.value), do: number(assigns.value), else: assigns.value)
      )

    ~H"""
    <div class="min-w-36 rounded-box border border-base-300 bg-base-100 px-4 py-3" {@rest}>
      <div class="text-sm font-medium text-base-content/70">{@label}</div>
      <div class="font-mono text-2xl font-semibold">
        {@shown}<span :if={@unit} class="text-base font-normal text-base-content/70">{" #{@unit}"}</span>
      </div>
      <div :if={@inner_block != []} class="mt-1 text-sm text-base-content/70">
        {render_slot(@inner_block)}
      </div>
    </div>
    """
  end

  ## Node chips

  @doc """
  A value per node: one chip each, the node's label then its value. A value
  `{kind, state}` (a kind of `status/1`) is shown as that status, a number with
  `number/1`, `nil` as "—".

      <.node_chips nodes={[{"a", 120}, {"b", {:node, :unreachable}}]} />
  """
  attr :nodes, :list, required: true, doc: "[{node_id, value}]"
  attr :class, :any, default: nil

  def node_chips(assigns) do
    ~H"""
    <ul class={["flex flex-wrap gap-1.5", @class]}>
      <li
        :for={{node_id, value} <- @nodes}
        data-node={node_id}
        class="inline-flex items-center gap-2 rounded-field border border-base-300 bg-base-200 px-2 py-0.5 text-sm"
      >
        <span class="font-mono text-base-content/70">{node_id}</span>
        <.status :if={status_value?(value)} kind={elem(value, 0)} state={elem(value, 1)} />
        <span :if={!status_value?(value)} class="font-mono">{chip_value(value)}</span>
      </li>
    </ul>
    """
  end

  defp status_value?({kind, _state}) when kind in @kinds, do: true
  defp status_value?(_value), do: false

  defp chip_value(nil), do: "—"
  defp chip_value(value) when is_number(value), do: number(value)
  defp chip_value(value), do: to_string(value)

  ## A write's result

  @doc """
  What a write did on each node (`AnkusaConsole.Fleet.Write.Result`): a line
  saying how many nodes took it, then one row per node or shared group (a
  group as "a, b through a") with its outcome and the node's sentence. When a
  node failed and `retry` is given, a button "Retry on <nodes>" sends `retry`
  with `nodes`, the failed nodes' ids joined by commas.

  The result stays on the page: it is the record of the write, never a toast.
  """
  attr :id, :string, default: "write-result"
  attr :result, Write.Result, required: true
  attr :retry, :any, default: nil, doc: "the event (or JS command) that retries the failed nodes"
  attr :target, :any, default: nil

  def write_result(assigns) do
    %Write.Result{outcomes: outcomes} = assigns.result
    total = outcomes |> Enum.map(&length(&1.group)) |> Enum.sum()
    failed = for %{result: :failed, group: group} <- outcomes, id <- group, do: id

    assigns =
      assign(assigns,
        summary: write_summary(assigns.result.status, total, length(failed)),
        failed: failed
      )

    ~H"""
    <section
      id={@id}
      data-status={@result.status}
      aria-label="Result of the write"
      class="rounded-box border border-base-300 bg-base-100"
    >
      <header class="flex flex-wrap items-center justify-between gap-2 border-b border-base-300 px-4 py-2">
        <span class="inline-flex items-center gap-2 font-medium">
          <.icon
            name={write_icon(@result.status)}
            class={["size-5 shrink-0", write_color(@result.status)]}
          />
          {@summary}
        </span>
        <span
          class="font-mono text-xs text-base-content/70"
          title="The request id every node recorded"
        >
          {@result.request_id}
        </span>
      </header>
      <ul class="divide-y divide-base-300">
        <li
          :for={outcome <- @result.outcomes}
          data-node={outcome.node_id}
          data-result={outcome.result}
          class="grid grid-cols-[minmax(6rem,max-content)_minmax(7rem,max-content)_minmax(0,1fr)] items-baseline gap-x-4 px-4 py-2"
        >
          <span class="font-mono">
            {Enum.join(outcome.group, ", ")}<span
              :if={length(outcome.group) > 1}
              class="text-base-content/70"
            > through {outcome.node_id}</span>
          </span>
          <.status kind={:outcome} state={outcome.result} />
          <span class="min-w-0 text-base-content/70">{outcome_sentence(outcome)}</span>
        </li>
      </ul>
      <footer :if={@retry && @failed != []} class="border-t border-base-300 px-4 py-2">
        <button
          type="button"
          class="btn btn-sm"
          phx-click={@retry}
          phx-target={@target}
          phx-value-nodes={Enum.join(@failed, ",")}
        >
          <.icon name="hero-arrow-path-micro" class="size-4" /> Retry on {Enum.join(@failed, ", ")}
        </button>
      </footer>
    </section>
    """
  end

  defp write_summary(:applied, total, _failed), do: "Applied on #{plural(total, "node")}"

  defp write_summary(:partial, total, failed),
    do: "Applied on #{total - failed} of #{plural(total, "node")}; #{failed} failed"

  defp write_summary(:failed, 0, _failed), do: "No node to write to"
  defp write_summary(:failed, total, _failed), do: "Failed on #{plural(total, "node")}"

  defp write_icon(:applied), do: "hero-check-circle"
  defp write_icon(:partial), do: "hero-exclamation-triangle"
  defp write_icon(:failed), do: "hero-x-circle"

  defp write_color(:applied), do: "text-success"
  defp write_color(:partial), do: "text-warning"
  defp write_color(:failed), do: "text-error"

  @doc "The sentence a write's outcome on one node shows."
  @spec outcome_sentence(Write.Result.outcome()) :: String.t()
  def outcome_sentence(%{result: :failed, error: %Error{} = error}), do: Error.message(error)
  def outcome_sentence(%{result: :skipped, error: %Error{} = error}), do: Error.message(error)
  def outcome_sentence(%{result: :skipped}), do: "Does not apply to this node."
  def outcome_sentence(%{result: :unchanged}), do: "Nothing to change."

  def outcome_sentence(%{result: :applied, response: %{status: status}}),
    do: "Answered #{status}."

  ## Banners

  @doc """
  What arrived when some nodes did not answer: "1 of 2 nodes answered. b did
  not answer."
  """
  attr :answered, :integer, required: true
  attr :total, :integer, required: true
  attr :missing, :list, default: [], doc: "the ids of the nodes that did not answer"
  attr :id, :string, default: nil

  def partial_banner(assigns) do
    ~H"""
    <div
      id={@id}
      role="status"
      data-banner="partial"
      class="flex items-center gap-2 rounded-box border border-base-300 bg-base-200 px-3 py-2"
    >
      <.icon name="hero-exclamation-triangle" class="size-5 shrink-0 text-warning" />
      <p>
        {@answered} of {plural(@total, "node")} answered.<span :if={@missing != []}>
          {names(@missing)} did not answer.
        </span>
      </p>
    </div>
    """
  end

  @doc """
  A list the operator has paged changed under them: it does not move, it
  says so. Reload sends `on_reload` (`"refresh"`, which a page using
  `AnkusaConsoleWeb.Refresh` handles).
  """
  attr :on_reload, :any, default: "refresh"
  attr :target, :any, default: nil
  attr :id, :string, default: nil

  def changed_banner(assigns) do
    ~H"""
    <div
      id={@id}
      role="status"
      data-banner="changed"
      class="flex items-center gap-3 rounded-box border border-base-300 bg-base-200 px-3 py-2"
    >
      <.icon name="hero-arrow-path" class="size-5 shrink-0 text-info" />
      <p class="flex-1">This list changed.</p>
      <button type="button" class="btn btn-sm" phx-click={@on_reload} phx-target={@target}>
        Reload
      </button>
    </div>
    """
  end

  ## States

  @doc """
  An empty list or panel: one sentence saying what would be here, and the
  action that puts it there.
  """
  attr :icon, :string, default: "hero-inbox"
  attr :id, :string, default: nil
  slot :inner_block, required: true
  slot :action

  def empty(assigns) do
    ~H"""
    <div id={@id} class="flex flex-col items-center gap-3 px-6 py-10 text-center">
      <.icon name={@icon} class="size-6 text-base-content/70" />
      <p class="max-w-prose text-base-content/70">{render_slot(@inner_block)}</p>
      <div :if={@action != []}>{render_slot(@action)}</div>
    </div>
    """
  end

  @doc """
  Something failed: what (`title`), on which node, in the node's own words
  when it gave any (`AnkusaConsole.Api.Error.message/1`), and Retry.
  """
  attr :title, :string, required: true
  attr :error, :any, required: true, doc: "an `AnkusaConsole.Api.Error`, or a sentence"
  attr :retry, :any, default: nil, doc: "the event (or JS command) that tries again"
  attr :target, :any, default: nil
  attr :id, :string, default: nil

  def error(assigns) do
    sentence = error_sentence(assigns.error)
    node_id = error_node(assigns.error)

    # Named once: a sentence such as "b did not answer." already says where.
    node_id = if node_id && not String.starts_with?(sentence, node_id), do: node_id

    assigns = assign(assigns, node_id: node_id, sentence: sentence)

    ~H"""
    <div
      id={@id}
      role="alert"
      class="flex items-start gap-3 rounded-box border border-base-300 bg-base-100 px-4 py-3"
    >
      <.icon name="hero-exclamation-circle" class="mt-0.5 size-5 shrink-0 text-error" />
      <div class="min-w-0 flex-1 space-y-0.5">
        <p class="font-medium">{@title}</p>
        <p class="text-base-content/70">
          <span :if={@node_id} class="font-mono">{@node_id}: </span>{@sentence}
        </p>
      </div>
      <button :if={@retry} type="button" class="btn btn-sm" phx-click={@retry} phx-target={@target}>
        Retry
      </button>
    </div>
    """
  end

  defp error_node(%Error{node_id: node_id}), do: node_id
  defp error_node(_sentence), do: nil

  defp error_sentence(%Error{} = error), do: Error.message(error)
  defp error_sentence(sentence) when is_binary(sentence), do: sentence

  @doc """
  What is coming, in its shape (`:table`, `:tiles`, `:kv`), shown only after
  200 ms so a fast answer never flashes it. Never a spinner.
  """
  attr :shape, :atom, values: [:table, :tiles, :kv], default: :table
  attr :rows, :integer, default: 5
  attr :id, :string, default: nil

  def skeleton(assigns) do
    ~H"""
    <div
      id={@id}
      role="status"
      data-skeleton={@shape}
      class="relative transition-opacity delay-200 duration-0 starting:opacity-0"
    >
      <span class="sr-only">Loading</span>
      <div :if={@shape == :table} aria-hidden="true" class="space-y-3 py-2">
        <div class="flex gap-6">
          <div class="skeleton h-3 w-24"></div>
          <div class="skeleton h-3 w-32"></div>
          <div class="skeleton h-3 w-20"></div>
          <div class="skeleton h-3 w-16"></div>
        </div>
        <div :for={_ <- 1..@rows} class="flex gap-6">
          <div class="skeleton h-4 w-24"></div>
          <div class="skeleton h-4 w-32"></div>
          <div class="skeleton h-4 w-20"></div>
          <div class="skeleton h-4 w-16"></div>
        </div>
      </div>
      <div
        :if={@shape == :tiles}
        aria-hidden="true"
        class="grid grid-cols-1 gap-4 sm:grid-cols-2 xl:grid-cols-3"
      >
        <div :for={_ <- 1..@rows} class="skeleton h-32"></div>
      </div>
      <div
        :if={@shape == :kv}
        aria-hidden="true"
        class="grid grid-cols-[7rem_minmax(0,1fr)] gap-x-6 gap-y-3"
      >
        <%= for _ <- 1..@rows do %>
          <div class="skeleton h-4"></div>
          <div class="skeleton h-4 w-2/3"></div>
        <% end %>
      </div>
    </div>
    """
  end

  ## Confirm

  @doc """
  The confirmation of a destructive action: a native `<dialog>` that names the
  object and the nodes it touches (the inner block), with Cancel and a button
  whose label is the action's verb ("Delete route r1"). Esc and Cancel close
  it; the verb sends `on_confirm` (with `value`) and closes it.

  It opens with `open_confirm/2`:

      <button phx-click={open_confirm("delete-route")}>Delete</button>
      <.confirm id="delete-route" title="Delete route r1?" verb="Delete route r1" on_confirm="delete">
        It is removed from a and b.
      </.confirm>
  """
  attr :id, :string, required: true
  attr :title, :string, required: true
  attr :verb, :string, required: true
  attr :on_confirm, :any, required: true, doc: "the event (or JS command) the verb sends"
  attr :value, :map, default: %{}
  attr :target, :any, default: nil
  slot :inner_block, required: true

  def confirm(assigns) do
    confirm =
      case assigns.on_confirm do
        event when is_binary(event) ->
          JS.push(event, value: assigns.value, target: assigns.target)

        %JS{} = js ->
          js
      end

    assigns =
      assign(assigns, :confirm_js, JS.dispatch(confirm, "ankusa:close", to: "##{assigns.id}"))

    ~H"""
    <dialog
      id={@id}
      phx-hook=".Confirm"
      phx-mounted={JS.ignore_attributes("open")}
      aria-labelledby={"#{@id}-title"}
      class="modal"
    >
      <div class="modal-box max-w-md">
        <h3 id={"#{@id}-title"} class="text-lg font-semibold">{@title}</h3>
        <div class="py-3 text-base-content/70">{render_slot(@inner_block)}</div>
        <div class="modal-action">
          <form method="dialog">
            <button class="btn" autofocus>Cancel</button>
          </form>
          <button type="button" class="btn btn-error" phx-click={@confirm_js}>{@verb}</button>
        </div>
      </div>
      <form method="dialog" class="modal-backdrop">
        <button tabindex="-1">Close</button>
      </form>
    </dialog>
    <script :type={Phoenix.LiveView.ColocatedHook} name=".Confirm">
      export default {
        mounted() {
          this.el.addEventListener("ankusa:open", () => {
            if (this.el.open) return
            this.el.showModal()
            // Not every browser moves focus into a modal dialog by itself.
            const first = this.el.querySelector("[autofocus]")
            if (first && !this.el.contains(document.activeElement)) first.focus()
          })
          this.el.addEventListener("ankusa:close", () => this.el.close())
        },
      }
    </script>
    """
  end

  @doc "Open the `confirm/1` dialog `id`."
  def open_confirm(js \\ %JS{}, id), do: JS.dispatch(js, "ankusa:open", to: "##{id}")

  ## Key and time

  @doc "A key, or a chord of keys in sequence."
  slot :inner_block, required: true

  def kbd(assigns) do
    ~H"""
    <kbd class="kbd kbd-sm">{render_slot(@inner_block)}</kbd>
    """
  end

  @doc """
  An age, "12 s ago", with the absolute UTC time in its `title`. It ticks in
  the browser, every second, with no message from the server. `at` is a
  `DateTime`, an ISO 8601 string, or Unix milliseconds; `now` (Unix
  milliseconds) is for tests.
  """
  attr :id, :string, required: true
  attr :at, :any, required: true
  attr :now, :integer, default: nil

  def relative_time(assigns) do
    at = to_datetime(assigns.at)
    now = assigns.now || System.system_time(:millisecond)
    at_ms = DateTime.to_unix(at, :millisecond)

    assigns =
      assign(assigns,
        at_ms: at_ms,
        iso: DateTime.to_iso8601(at),
        absolute: Calendar.strftime(at, "%Y-%m-%d %H:%M:%S UTC"),
        words: ago(now - at_ms)
      )

    ~H"""
    <time
      id={@id}
      datetime={@iso}
      title={@absolute}
      data-at={@at_ms}
      phx-hook=".RelativeTime"
      class="whitespace-nowrap"
    >{@words}</time>
    <script :type={Phoenix.LiveView.ColocatedHook} name=".RelativeTime">
      // One timer for every age on the page; each hook adds its element.
      const shown = new Set()
      let timer = null

      const ago = ms => {
        const s = Math.floor(ms / 1000)
        if (s < 5) return "now"
        if (s < 60) return `${s} s ago`
        if (s < 3600) return `${Math.floor(s / 60)} min ago`
        if (s < 86400) return `${Math.floor(s / 3600)} h ago`
        return `${Math.floor(s / 86400)} d ago`
      }

      const tick = el => {
        const words = ago(Date.now() - Number(el.dataset.at))
        if (el.textContent !== words) el.textContent = words
      }

      export default {
        mounted() {
          shown.add(this.el)
          tick(this.el)
          if (!timer) timer = setInterval(() => shown.forEach(tick), 1000)
        },
        updated() {
          tick(this.el)
        },
        destroyed() {
          shown.delete(this.el)
          if (shown.size === 0) {
            clearInterval(timer)
            timer = null
          }
        },
      }
    </script>
    """
  end

  @doc ~S"""
  An age in words: "now" under 5 s, then "12 s ago", "3 min ago", "5 h ago",
  "2 d ago". A time in the future is "now".
  """
  @spec ago(integer()) :: String.t()
  def ago(ms) do
    s = div(max(ms, 0), 1000)

    cond do
      s < 5 -> "now"
      s < 60 -> "#{s} s ago"
      s < 3_600 -> "#{div(s, 60)} min ago"
      s < 86_400 -> "#{div(s, 3_600)} h ago"
      true -> "#{div(s, 86_400)} d ago"
    end
  end

  defp to_datetime(%DateTime{} = at), do: at
  defp to_datetime(ms) when is_integer(ms), do: DateTime.from_unix!(ms, :millisecond)

  defp to_datetime(iso) when is_binary(iso) do
    {:ok, at, _offset} = DateTime.from_iso8601(iso)
    at
  end

  ## Words

  @doc """
  A number as DESIGN.md writes it: an integer above 9 999 grouped by
  thousands with a narrow no-break space (`12 345`); a float under 100 with
  one decimal, a larger one rounded; `nil` as "—".
  """
  @spec number(number() | nil) :: String.t()
  def number(nil), do: "—"

  def number(value) when is_float(value) and abs(value) < 100,
    do: :erlang.float_to_binary(value, decimals: 1)

  def number(value) when is_float(value), do: value |> round() |> number()

  def number(value) when is_integer(value) and abs(value) <= 9_999, do: Integer.to_string(value)

  def number(value) when is_integer(value) do
    digits = value |> abs() |> Integer.to_string()

    grouped =
      digits
      |> String.reverse()
      |> String.graphemes()
      |> Enum.chunk_every(3)
      |> Enum.map_join("\u202F", &Enum.join/1)
      |> String.reverse()

    if value < 0, do: "-" <> grouped, else: grouped
  end

  @units ~w(KiB MiB GiB TiB)

  @doc """
  A size in binary units: `512 B`, `1.5 KiB`, `12 MiB` (one decimal under 10);
  `nil` as "—".
  """
  @spec bytes(non_neg_integer() | nil) :: String.t()
  def bytes(nil), do: "—"
  def bytes(n) when n < 1024, do: "#{n} B"

  def bytes(n) do
    {value, unit} = scale(n / 1024, @units)

    shown =
      if value < 10,
        do: :erlang.float_to_binary(value, decimals: 1),
        else: number(round(value))

    "#{shown} #{unit}"
  end

  defp scale(value, [unit]), do: {value, unit}
  defp scale(value, [unit | _bigger]) when value < 1024, do: {value, unit}
  defp scale(value, [_unit | bigger]), do: scale(value / 1024, bigger)

  defp plural(1, noun), do: "1 #{noun}"
  defp plural(n, noun), do: "#{n} #{noun}s"

  defp names([one]), do: one
  defp names(ids), do: Enum.join(Enum.drop(ids, -1), ", ") <> " and " <> List.last(ids)
end
