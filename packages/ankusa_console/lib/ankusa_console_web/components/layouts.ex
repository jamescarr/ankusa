defmodule AnkusaConsoleWeb.Layouts do
  @moduledoc """
  The console's shell (DESIGN.md, "Layout").

    * `app/1`, every signed-in page: the rail (the eight destinations in one
      order, the current one marked, collapsible to icons), and beside it the
      page header and the page. The rail's foot is `AnkusaConsoleWeb.ShellLive`,
      a LiveView of its own that stays mounted across navigation: the fleet's
      status dot, the theme toggle, the operator with Sign out, and the alerts.
    * `plain/1`, a page with no operator (sign-in): the brand, the theme toggle,
      and one centered column.
    * `command_palette/1` and `shortcuts/1`, the two dialogs of DESIGN.md's
      "Keys", which the shell renders for a signed-in operator: the palette
      (`Cmd/Ctrl+K`) and the list of keys (`?`). The palette's hook owns every
      key of the table: `g` then a destination's letter, `/`, `j`, `k` and the
      arrows (the decisions are `assets/js/keys.js`).

  A page renders itself inside `app/1`:

      <Layouts.app flash={@flash} socket={@socket} current={:tenants}>
        <:header><h1>Tenants</h1></:header>
        …
      </Layouts.app>
  """
  use AnkusaConsoleWeb, :html

  # Embed all files in layouts/* within this module.
  # The default root.html.heex file contains the HTML
  # skeleton of your application, namely HTML headers
  # and other static content.
  embed_templates "layouts/*"

  # `key` is the letter that follows `g` (DESIGN.md, "Keys").
  @destinations [
    %{id: :overview, label: "Overview", path: "/", icon: "hero-squares-2x2", key: "o"},
    %{id: :tenants, label: "Tenants", path: "/tenants", icon: "hero-user-group", key: "t"},
    %{id: :routes, label: "Routes", path: "/routes", icon: "hero-arrows-right-left", key: "r"},
    %{id: :sources, label: "Sources", path: "/sources", icon: "hero-inbox-arrow-down", key: "s"},
    %{id: :dlq, label: "Dead letters", path: "/dlq", icon: "hero-archive-box-x-mark", key: "d"},
    %{id: :replays, label: "Replays", path: "/replays", icon: "hero-arrow-path", key: "p"},
    %{
      id: :quarantine,
      label: "Quarantine",
      path: "/quarantine",
      icon: "hero-shield-exclamation",
      key: "q"
    },
    %{id: :activity, label: "Activity", path: "/activity", icon: "hero-clock", key: "a"}
  ]

  @current Enum.map(@destinations, & &1.id)

  @typedoc "One entry of the rail, and `key`, the letter that goes there after `g`."
  @type destination :: %{
          id: atom(),
          label: String.t(),
          path: String.t(),
          icon: String.t(),
          key: String.t()
        }

  @doc "The rail's eight destinations, in DESIGN.md's order."
  @spec destinations() :: [destination()]
  def destinations, do: @destinations

  @doc """
  A signed-in page: the rail, the page header and the page.

  `current` is the rail entry the page belongs to (a node's page is the
  Overview's, a tenant's the Tenants'). The `header` slot holds the title,
  one line of context and the page's one primary action; the live indicator
  sits at its right on every page.
  """
  attr :flash, :map, required: true, doc: "the map of flash messages"
  attr :socket, :any, required: true, doc: "the page's socket, which the shell is rendered from"
  attr :current, :atom, required: true, values: @current, doc: "the rail entry to mark"

  slot :header, doc: "the title, its line of context, the page's primary action"
  slot :inner_block, required: true

  def app(assigns) do
    assigns = assign(assigns, :destinations, @destinations)

    ~H"""
    <a
      href="#main"
      class="sr-only focus:not-sr-only focus:fixed focus:top-2 focus:left-2 focus:z-50 focus:rounded-field focus:bg-base-100 focus:px-3 focus:py-2"
    >
      Skip to content
    </a>

    <div class="flex h-dvh overflow-hidden">
      <aside
        id="rail"
        class="flex w-56 shrink-0 flex-col border-r border-base-300 bg-base-200 rail-collapsed:w-14"
      >
        <.link
          navigate={~p"/"}
          class="flex h-14 shrink-0 items-center gap-2 px-4 rail-collapsed:justify-center rail-collapsed:px-0"
        >
          <img src={~p"/images/ankusa.svg"} alt="" class="size-6 rounded-[0.3rem]" />
          <span class="font-semibold rail-collapsed:sr-only">Ankusa console</span>
        </.link>

        <nav aria-label="Console" class="px-2">
          <ul class="flex flex-col gap-0.5">
            <li :for={d <- @destinations}>
              <.link
                navigate={d.path}
                title={"#{d.label} (g then #{d.key})"}
                aria-current={d.id == @current && "page"}
                data-destination={d.id}
                class={[
                  "flex h-8 items-center gap-3 rounded-field px-2 transition-colors duration-150",
                  "rail-collapsed:justify-center rail-collapsed:px-0",
                  d.id == @current && "bg-primary/10 font-medium",
                  d.id != @current &&
                    "text-base-content/70 hover:bg-base-content/5 hover:text-base-content"
                ]}
              >
                <.icon
                  name={d.icon}
                  class={["size-[18px] shrink-0", d.id == @current && "text-primary"]}
                />
                <span class="truncate rail-collapsed:sr-only">{d.label}</span>
              </.link>
            </li>
          </ul>
        </nav>

        <div id="rail-toggle-wrap" phx-update="ignore" class="mt-1 hidden px-2 lg:block">
          <button
            type="button"
            id="rail-toggle"
            phx-hook="Rail"
            aria-controls="rail"
            aria-expanded="true"
            class="flex h-8 w-full cursor-pointer items-center gap-3 rounded-field px-2 text-base-content/70 transition-colors duration-150 hover:bg-base-content/5 hover:text-base-content rail-collapsed:justify-center rail-collapsed:px-0"
          >
            <.icon
              name="hero-chevron-double-left"
              class="size-[18px] shrink-0 rail-collapsed:hidden"
            />
            <.icon
              name="hero-chevron-double-right"
              class="hidden size-[18px] shrink-0 rail-collapsed:block"
            />
            <span class="rail-collapsed:hidden">Collapse</span>
            <span class="sr-only hidden rail-collapsed:inline">Expand</span>
          </button>
        </div>

        {live_render(@socket, AnkusaConsoleWeb.ShellLive, id: "shell", sticky: true)}
      </aside>

      <div class="flex min-w-0 flex-1 flex-col">
        <header class="flex min-h-14 shrink-0 items-center gap-4 border-b border-base-300 bg-base-200 px-6 py-2">
          <div class="min-w-0 flex-1">{render_slot(@header)}</div>
          <.palette_hint />
          <.live_indicator />
        </header>

        <main
          id="main"
          tabindex="-1"
          data-clamp-scroll
          class="min-h-0 flex-1 overflow-y-auto px-6 py-6 outline-none"
        >
          {render_slot(@inner_block)}
        </main>
      </div>
    </div>

    <.flash_group flash={@flash} />
    """
  end

  # The way to the palette for the mouse, with its chord: the same place on
  # every page, left of the live indicator.
  defp palette_hint(assigns) do
    ~H"""
    <button
      type="button"
      id="palette-hint"
      phx-click={JS.dispatch("ankusa:open", to: "#command-palette")}
      aria-keyshortcuts="Meta+K Control+K"
      aria-haspopup="dialog"
      aria-controls="command-palette"
      title="Go to a page, a tenant, a route or a node"
      class="btn btn-ghost btn-sm shrink-0 gap-2 border-base-300 bg-base-100 font-normal text-base-content/70 hover:text-base-content"
    >
      <.icon name="hero-magnifying-glass-micro" class="size-4" />
      <span class="max-md:sr-only">Go to…</span>
      <span class="flex items-center gap-0.5 max-md:hidden">
        <.palette_chord />
      </span>
    </button>
    """
  end

  # The palette's chord as this platform names it: ⌘ K on a Mac, Ctrl K
  # elsewhere (`data-platform` on <html>, from assets/js/prefs.js).
  defp palette_chord(assigns) do
    ~H"""
    <kbd class="kbd kbd-sm">
      <span class="[[data-platform=mac]_&]:hidden">Ctrl</span>
      <span class="hidden [[data-platform=mac]_&]:inline">⌘</span>
    </kbd>
    <kbd class="kbd kbd-sm">K</kbd>
    """
  end

  # Whether the page is connected to the console: Connecting until it joins,
  # Live after, Reconnecting while the connection is lost.
  defp live_indicator(assigns) do
    ~H"""
    <span
      id="live"
      data-state="connecting"
      phx-connected={JS.set_attribute({"data-state", "live"})}
      phx-disconnected={JS.set_attribute({"data-state", "reconnecting"})}
      class="group flex shrink-0 items-center gap-2 text-xs text-base-content/70"
    >
      <span class="status status-neutral group-data-[state=live]:status-success group-data-[state=reconnecting]:status-warning" />
      <span class="group-data-[state=live]:hidden group-data-[state=reconnecting]:hidden">
        Connecting
      </span>
      <span class="hidden group-data-[state=live]:inline">Live</span>
      <span class="hidden group-data-[state=reconnecting]:inline">Reconnecting</span>
    </span>
    """
  end

  @doc """
  A page with no operator, the sign-in page: the brand and the theme toggle
  above one centered column.
  """
  attr :flash, :map, required: true, doc: "the map of flash messages"
  slot :inner_block, required: true

  def plain(assigns) do
    ~H"""
    <div class="flex min-h-dvh flex-col bg-base-200">
      <header class="flex h-14 items-center justify-between px-6">
        <span class="flex items-center gap-2">
          <img src={~p"/images/ankusa.svg"} alt="" class="size-6 rounded-[0.3rem]" />
          <span class="font-semibold">Ankusa console</span>
        </span>
        <.theme_toggle />
      </header>

      <main id="main" class="flex flex-1 items-start justify-center px-4 pt-[12vh] pb-16">
        <div class="w-full max-w-sm">{render_slot(@inner_block)}</div>
      </main>
    </div>

    <.flash_group flash={@flash} />
    """
  end

  @doc """
  The theme toggle of three states, System, Light and Dark (`assets/js/prefs.js`
  keeps the choice). The pressed one is styled from `data-theme-choice` on
  `<html>`, so it is right before any script runs.
  """
  attr :id, :string, default: "theme-toggle"

  def theme_toggle(assigns) do
    assigns =
      assign(assigns, :choices, [
        {"system", "System", "hero-computer-desktop-micro",
         "[[data-theme-choice=system]_&]:bg-base-100 [[data-theme-choice=system]_&]:text-base-content"},
        {"light", "Light", "hero-sun-micro",
         "[[data-theme-choice=light]_&]:bg-base-100 [[data-theme-choice=light]_&]:text-base-content"},
        {"dark", "Dark", "hero-moon-micro",
         "[[data-theme-choice=dark]_&]:bg-base-100 [[data-theme-choice=dark]_&]:text-base-content"}
      ])

    ~H"""
    <div
      id={@id}
      phx-hook="Theme"
      phx-update="ignore"
      role="group"
      aria-label="Theme"
      class="inline-flex w-fit items-center gap-0.5 rounded-field border border-base-300 bg-base-300/60 p-0.5 rail-collapsed:flex-col"
    >
      <button
        :for={{value, label, icon, pressed} <- @choices}
        type="button"
        data-set-theme={value}
        aria-pressed="false"
        aria-label={label}
        title={label}
        class={[
          "flex size-6 cursor-pointer items-center justify-center rounded-[0.2rem] text-base-content/70 transition-colors duration-150 hover:text-base-content",
          pressed
        ]}
      >
        <.icon name={icon} class="size-4" />
      </button>
    </div>
    """
  end

  @doc """
  The command palette (DESIGN.md, "Keys"): a `<dialog>` that `Cmd/Ctrl+K`, or
  the header's "Go to…", opens over any page. It lists every destination with
  its chord, "Go to tenant…" and "Go to route…" (the typed text becomes the
  id), one entry per node, "Toggle theme", "Collapse rail", "Keyboard
  shortcuts" and, for an operator who signed in, "Sign out". Typing filters
  the list in the browser; the arrows and Enter choose.

  Its hook, `.CommandPalette`, also owns the keys of every page: `g` then a
  destination's letter, `/` (the page's filter), `j`, `k` and the arrows (the
  rows of a `data_table`) and `?` (`shortcuts/1`). What each press does is
  decided by `assets/js/keys.js`; the single-letter keys do nothing in a text
  field and while the operator turned them off.
  """
  attr :nodes, :list, required: true, doc: "the fleet's node ids, in order"
  attr :sign_out, :boolean, default: true, doc: "whether the entry Sign out is there"

  def command_palette(assigns) do
    assigns = assign(assigns, :destinations, @destinations)

    ~H"""
    <dialog
      id="command-palette"
      phx-hook=".CommandPalette"
      phx-mounted={JS.ignore_attributes("open")}
      aria-label="Command palette"
      class="modal items-start pt-[12vh] transition-none"
    >
      <%!-- No fade or scale: the palette is there in the frame of the key press. --%>
      <div class="modal-box flex max-h-[76vh] w-full max-w-xl flex-col overflow-hidden p-0 transition-none">
        <div class="flex items-center gap-2 border-b border-base-300 px-4">
          <.icon name="hero-magnifying-glass" class="size-5 shrink-0 text-base-content/70" />
          <span
            id="command-palette-mode"
            hidden
            class="badge badge-sm shrink-0 border-base-300 bg-base-200"
          ></span>
          <input
            id="command-palette-input"
            type="text"
            role="combobox"
            aria-label="Go to"
            aria-expanded="true"
            aria-controls="command-palette-list"
            aria-autocomplete="list"
            autocomplete="off"
            autocapitalize="off"
            spellcheck="false"
            autofocus
            placeholder="Go to a page, a tenant, a route or a node"
            data-placeholder="Go to a page, a tenant, a route or a node"
            class="h-12 min-w-0 flex-1 bg-transparent text-lg outline-none placeholder:text-base-content/70 focus-visible:outline-none"
          />
        </div>

        <div
          id="command-palette-list"
          role="listbox"
          aria-label="Destinations and actions"
          class="min-h-0 flex-1 overflow-y-auto p-2"
        >
          <div role="group" aria-labelledby="command-palette-go" data-palette-group>
            <p id="command-palette-go" class={group_class()}>Go to</p>
            <.link
              :for={d <- @destinations}
              navigate={d.path}
              id={"palette-#{d.id}"}
              role="option"
              aria-selected="false"
              tabindex="-1"
              data-palette-text={String.downcase(d.label)}
              data-palette-key={d.key}
              class={option_class()}
            >
              <.icon name={d.icon} class="size-[18px] shrink-0" />
              <span class="flex-1 truncate">{d.label}</span>
              <span class="flex items-center gap-0.5" aria-hidden="true">
                <kbd class="kbd kbd-sm">g</kbd><kbd class="kbd kbd-sm">{d.key}</kbd>
              </span>
            </.link>
          </div>

          <div
            :if={@nodes != []}
            role="group"
            aria-labelledby="command-palette-nodes"
            data-palette-group
          >
            <p id="command-palette-nodes" class={group_class()}>Nodes</p>
            <.link
              :for={id <- @nodes}
              navigate={~p"/nodes/#{id}"}
              id={"palette-node-#{id}"}
              role="option"
              aria-selected="false"
              tabindex="-1"
              data-palette-text={"node " <> String.downcase(id)}
              class={option_class()}
            >
              <.icon name="hero-server" class="size-[18px] shrink-0" />
              <span class="flex-1 truncate">Node <span class="font-mono">{id}</span></span>
            </.link>
          </div>

          <div role="group" aria-labelledby="command-palette-actions" data-palette-group>
            <p id="command-palette-actions" class={group_class()}>Actions</p>
            <button
              type="button"
              id="palette-theme"
              role="option"
              aria-selected="false"
              tabindex="-1"
              data-palette-text="toggle theme"
              data-palette-action="theme"
              class={option_class()}
            >
              <.icon name="hero-swatch" class="size-[18px] shrink-0" />
              <span class="flex-1 truncate">Toggle theme</span>
            </button>
            <button
              type="button"
              id="palette-rail"
              role="option"
              aria-selected="false"
              tabindex="-1"
              data-palette-text="collapse rail expand rail"
              data-palette-action="rail"
              class={option_class()}
            >
              <.icon name="hero-chevron-double-left" class="size-[18px] shrink-0" />
              <span class="flex-1 truncate">
                <span class="[[data-rail=collapsed]_&]:hidden">Collapse rail</span>
                <span class="hidden [[data-rail=collapsed]_&]:inline">Expand rail</span>
              </span>
            </button>
            <button
              type="button"
              id="palette-shortcuts"
              role="option"
              aria-selected="false"
              tabindex="-1"
              data-palette-text="keyboard shortcuts keys"
              data-palette-action="shortcuts"
              class={option_class()}
            >
              <.icon name="hero-command-line" class="size-[18px] shrink-0" />
              <span class="flex-1 truncate">Keyboard shortcuts</span>
              <kbd class="kbd kbd-sm" aria-hidden="true">?</kbd>
            </button>
            <.link
              :if={@sign_out}
              href={~p"/sign-out"}
              method="delete"
              id="palette-sign-out"
              role="option"
              aria-selected="false"
              tabindex="-1"
              data-palette-text="sign out"
              class={option_class()}
            >
              <.icon name="hero-arrow-right-start-on-rectangle" class="size-[18px] shrink-0" />
              <span class="flex-1 truncate">Sign out</span>
            </.link>
          </div>

          <%!-- Last, so that a word that is a page, a node or an action and
               also an id chooses the page, the node or the action first. --%>
          <div role="group" aria-labelledby="command-palette-ids" data-palette-group>
            <p id="command-palette-ids" class={group_class()}>By id</p>
            <button
              :for={
                {param, label, base, placeholder, icon} <- [
                  {"tenant", "Go to tenant", "/tenants/", "A tenant id, then Enter", "hero-user"},
                  {"route", "Go to route", "/routes?route=", "A route id, then Enter",
                   "hero-arrows-right-left"}
                ]
              }
              type="button"
              id={"palette-go-#{param}"}
              role="option"
              aria-selected="false"
              tabindex="-1"
              data-palette-text={String.downcase(label) <> "…"}
              data-palette-param={param}
              data-palette-base={base}
              data-palette-label={label}
              data-palette-placeholder={placeholder}
              class={option_class()}
            >
              <.icon name={icon} class="size-[18px] shrink-0" />
              <span class="flex-1 truncate" data-palette-shown>{label}…</span>
            </button>
          </div>
        </div>

        <%!-- Outside the listbox, which holds only options and their groups. --%>
        <p
          id="command-palette-empty"
          role="status"
          aria-live="polite"
          hidden
          class="px-3 py-6 text-center text-base-content/70"
        >
          Nothing matches. Type a tenant or route id to open it.
        </p>

        <div class="flex items-center gap-4 border-t border-base-300 bg-base-200 px-4 py-2 text-xs text-base-content/70">
          <span class="flex items-center gap-1">
            <kbd class="kbd kbd-xs">↑</kbd><kbd class="kbd kbd-xs">↓</kbd> move
          </span>
          <span class="flex items-center gap-1"><kbd class="kbd kbd-xs">Enter</kbd> choose</span>
          <span class="flex items-center gap-1"><kbd class="kbd kbd-xs">Esc</kbd> close</span>
        </div>
      </div>
      <form method="dialog" class="modal-backdrop">
        <button tabindex="-1">Close</button>
      </form>
    </dialog>
    <script :type={Phoenix.LiveView.ColocatedHook} name=".CommandPalette">
      import {CHORD_MS, interpret, isField, step, visible} from "@/js/keys"
      import {railCollapsed, setRailCollapsed, setTheme, singleKeys} from "@/js/prefs"

      export default {
        mounted() {
          this.input = this.el.querySelector("#command-palette-input")
          this.modeChip = this.el.querySelector("#command-palette-mode")
          this.mode = null
          this.activeId = null
          this.chordAt = -Infinity

          this.onKey = event => this.key(event)
          window.addEventListener("keydown", this.onKey)
          this.el.addEventListener("ankusa:open", () => this.open())
          this.el.addEventListener("close", () => this.reset())
          this.input.addEventListener("input", () => this.refresh())
          this.input.addEventListener("keydown", event => this.inputKey(event))
          this.el.addEventListener("click", event => this.click(event))
          // The pointer chooses an option only when it moves: a palette that
          // opens, or a list that shrinks, under a resting pointer keeps the
          // option the keys chose. Its position is followed on the whole page.
          this.onPointer = event => {
            const at = `${event.screenX},${event.screenY}`
            if (at === this.pointerAt) return
            this.pointerAt = at
            const option = this.el.open && event.target.closest && event.target.closest("[role=option]")
            if (option && this.el.contains(option) && option.id !== this.activeId) {
              this.activate(option.id, false)
            }
          }
          window.addEventListener("pointermove", this.onPointer)
          this.refresh()
        },

        updated() {
          // A patch of the shell puts the options, the mode's chip and the
          // placeholder back as rendered.
          this.setMode(this.mode)
          this.refresh()
        },

        destroyed() {
          window.removeEventListener("keydown", this.onKey)
          window.removeEventListener("pointermove", this.onPointer)
        },

        options() {
          return Array.from(this.el.querySelectorAll("[role=option]"))
        },

        sheet() {
          return document.getElementById("shortcuts")
        },

        // A key pressed anywhere on the page (DESIGN.md, "Keys").
        key(event) {
          if (event.defaultPrevented || ["Shift", "Meta", "Control", "Alt"].includes(event.key)) return
          const open = document.querySelector("dialog[open]")
          const dialog = !open ? null : open === this.el ? "palette" : open === this.sheet() ? "sheet" : "other"
          const keys = this.options().flatMap(o => (o.dataset.paletteKey ? [o.dataset.paletteKey] : []))
          const action = interpret(event, {
            field: isField(event.target),
            dialog,
            singleKeys: singleKeys(),
            pending: event.timeStamp - this.chordAt < CHORD_MS,
            keys,
          })
          this.chordAt = action && action.type === "pending" ? event.timeStamp : -Infinity
          if (!action) return

          switch (action.type) {
            case "palette":
              event.preventDefault()
              if (dialog === "palette") this.el.close()
              else this.open()
              break
            case "go": {
              event.preventDefault()
              const link = this.options().find(o => o.dataset.paletteKey === action.key)
              this.js().navigate(link.getAttribute("href"))
              break
            }
            case "filter": {
              const field = document.querySelector(
                "form[role=search] :is(input:not([type=hidden]):not([type=checkbox]):not([type=radio]), select, textarea)",
              )
              if (field) {
                event.preventDefault()
                field.focus()
                if (field.select) field.select()
              }
              break
            }
            case "move":
              this.moveRow(event, action.by)
              break
            case "sheet":
              event.preventDefault()
              this.sheet().showModal()
              break
          }
        },

        // j, k and the arrows: the rows of the open panel's table, else the page's.
        moveRow(event, by) {
          const inPanel = Array.from(document.querySelectorAll("#main aside[data-close] tbody > tr[tabindex]"))
          const rows = inPanel.length ? inPanel : Array.from(document.querySelectorAll("#main tbody > tr[tabindex]"))
          if (rows.length === 0) return
          event.preventDefault()
          const at = rows.findIndex(row => row.contains(document.activeElement))
          const row = rows[step(at, by, rows.length)]
          row.focus({preventScroll: true})
          row.scrollIntoView({block: "nearest"})
        },

        open() {
          if (this.el.open) return
          const sheet = this.sheet()
          if (sheet && sheet.open) sheet.close()
          this.reset()
          this.el.showModal()
          this.input.focus()
        },

        reset() {
          this.input.value = ""
          this.setMode(null)
          this.activeId = null
          this.refresh()
        },

        setMode(param) {
          this.mode = param
          const option = param && this.options().find(o => o.dataset.paletteParam === param)
          this.input.placeholder = option ? option.dataset.palettePlaceholder : this.input.dataset.placeholder
          this.modeChip.hidden = !option
          this.modeChip.textContent = option ? option.dataset.paletteLabel.replace(/^Go to /, "") : ""
        },

        // Shows the options the query matches, and marks the active one.
        refresh() {
          const options = this.options()
          const entries = options.map(o => ({
            id: o.id,
            text: o.dataset.paletteText,
            param: o.dataset.paletteParam || null,
          }))
          const shown = new Map(visible(entries, this.input.value, this.mode).map(e => [e.id, e.value]))

          for (const option of options) {
            option.hidden = !shown.has(option.id)
            if (option.dataset.paletteParam) {
              const value = shown.get(option.id) || null
              const label = option.dataset.paletteLabel
              if (value) option.dataset.paletteValue = value
              else delete option.dataset.paletteValue
              option.querySelector("[data-palette-shown]").textContent = value ? `${label} ${value}` : `${label}…`
            }
          }

          for (const group of this.el.querySelectorAll("[data-palette-group]")) {
            group.hidden = !group.querySelector("[role=option]:not([hidden])")
          }
          this.el.querySelector("#command-palette-empty").hidden = shown.size > 0

          const first = options.find(o => !o.hidden)
          const keep = this.activeId && shown.has(this.activeId)
          this.activate(keep ? this.activeId : first && first.id, false)
        },

        activate(id, scroll) {
          this.activeId = id || null
          for (const option of this.options()) {
            option.setAttribute("aria-selected", String(option.id === this.activeId))
          }
          if (this.activeId) this.input.setAttribute("aria-activedescendant", this.activeId)
          else this.input.removeAttribute("aria-activedescendant")
          const option = this.activeId && document.getElementById(this.activeId)
          if (option && scroll) option.scrollIntoView({block: "nearest"})
        },

        inputKey(event) {
          const shown = this.options().filter(o => !o.hidden)
          const at = shown.findIndex(o => o.id === this.activeId)

          if (event.key === "ArrowDown" || event.key === "ArrowUp") {
            event.preventDefault()
            if (shown.length === 0) return
            const by = event.key === "ArrowDown" ? 1 : -1
            this.activate(shown[(at + by + shown.length) % shown.length].id, true)
          } else if (event.key === "Enter" && !event.isComposing) {
            event.preventDefault()
            if (at >= 0) shown[at].click()
          } else if (event.key === "Backspace" && this.mode && this.input.value === "") {
            event.preventDefault()
            this.setMode(null)
            this.refresh()
          }
        },

        // An option chosen, by a click or by Enter.
        click(event) {
          const option = event.target.closest("[role=option]")
          if (!option || !this.el.contains(option)) return

          if (option.dataset.paletteParam) {
            event.preventDefault()
            const value = option.dataset.paletteValue
            if (value) {
              this.el.close()
              this.js().navigate(option.dataset.paletteBase + encodeURIComponent(value))
            } else if (!this.mode) {
              this.input.value = ""
              this.setMode(option.dataset.paletteParam)
              this.refresh()
              this.input.focus()
            }
          } else if (option.dataset.paletteAction) {
            event.preventDefault()
            this.el.close()
            this.run(option.dataset.paletteAction)
          } else {
            // A link: LiveView navigates, or phoenix_html signs out.
            this.el.close()
          }
        },

        run(action) {
          if (action === "theme") {
            setTheme(document.documentElement.dataset.theme === "ankusa-dark" ? "light" : "dark")
          } else if (action === "rail") {
            setRailCollapsed(!railCollapsed())
          } else if (action === "shortcuts") {
            this.sheet().showModal()
          }
        },
      }
    </script>
    """
  end

  defp group_class, do: "px-3 pt-2 pb-1 text-xs font-medium text-base-content/70"

  defp option_class do
    [
      "flex h-9 w-full cursor-pointer items-center gap-3 rounded-field px-3 text-left text-base-content/70",
      "aria-selected:bg-primary/10 aria-selected:text-base-content"
    ]
  end

  @doc """
  The list of keys (DESIGN.md, "Keys"), a `<dialog>` that `?` and the
  palette's "Keyboard shortcuts" open, and the switch that turns the
  single-letter keys off (kept in localStorage by `assets/js/prefs.js`).
  """
  def shortcuts(assigns) do
    assigns =
      assign(assigns,
        destinations: @destinations,
        keys: [
          {["/"], "Focus the page's filter"},
          {["j", "k", "↑", "↓"], "Move through a list"},
          {["Enter"], "Open the row"},
          {["Esc"], "Close the panel or the dialog"},
          {["?"], "The list of keys"}
        ]
      )

    ~H"""
    <dialog
      id="shortcuts"
      phx-update="ignore"
      aria-labelledby="shortcuts-title"
      class="modal transition-none"
    >
      <div class="modal-box max-w-md transition-none">
        <h3 id="shortcuts-title" class="text-lg font-semibold">Keyboard shortcuts</h3>

        <table class="table table-sm mt-3">
          <tbody>
            <tr>
              <td class="w-32 whitespace-nowrap"><.palette_chord /></td>
              <td>The command palette</td>
            </tr>
            <tr :for={d <- @destinations} data-shortcut={"g #{d.key}"}>
              <td class="whitespace-nowrap">
                <kbd class="kbd kbd-sm">g</kbd>
                <span class="px-0.5 text-xs text-base-content/70">then</span>
                <kbd class="kbd kbd-sm">{d.key}</kbd>
              </td>
              <td>{d.label}</td>
            </tr>
            <tr :for={{keys, does} <- @keys} data-shortcut={Enum.join(keys, " ")}>
              <td class="whitespace-nowrap">
                <kbd :for={key <- keys} class="kbd kbd-sm mr-0.5">{key}</kbd>
              </td>
              <td>{does}</td>
            </tr>
          </tbody>
        </table>

        <label class="mt-4 flex cursor-pointer items-start gap-3 rounded-box border border-base-300 p-3">
          <input
            type="checkbox"
            id="single-keys"
            phx-hook="SingleKeys"
            checked
            class="toggle toggle-sm mt-0.5"
          />
          <span class="space-y-0.5">
            <span class="block font-medium">Single-letter keys</span>
            <span class="block text-sm text-base-content/70">
              g, /, j, k and ?. Turned off, the palette's chord, the arrows, Enter and Esc still work.
            </span>
          </span>
        </label>

        <div class="modal-action">
          <form method="dialog">
            <button class="btn" autofocus>Close</button>
          </form>
        </div>
      </div>
      <form method="dialog" class="modal-backdrop">
        <button tabindex="-1">Close</button>
      </form>
    </dialog>
    """
  end

  @doc """
  Shows the flash group with standard titles and content.

  ## Examples

      <.flash_group flash={@flash} />
  """
  attr :flash, :map, required: true, doc: "the map of flash messages"
  attr :id, :string, default: "flash-group", doc: "the optional id of flash container"

  def flash_group(assigns) do
    ~H"""
    <div id={@id} aria-live="polite">
      <.flash kind={:info} flash={@flash} />
      <.flash kind={:error} flash={@flash} />

      <.flash
        id="client-error"
        kind={:error}
        title="We can't find the internet"
        phx-disconnected={
          show(".phx-client-error #client-error")
          |> JS.remove_attribute("hidden", to: ".phx-client-error #client-error")
        }
        phx-connected={hide("#client-error") |> JS.set_attribute({"hidden", ""})}
        hidden
      >
        Attempting to reconnect
        <.icon name="hero-arrow-path" class="ml-1 size-3 motion-safe:animate-spin" />
      </.flash>

      <.flash
        id="server-error"
        kind={:error}
        title="Something went wrong!"
        phx-disconnected={
          show(".phx-server-error #server-error")
          |> JS.remove_attribute("hidden", to: ".phx-server-error #server-error")
        }
        phx-connected={hide("#server-error") |> JS.set_attribute({"hidden", ""})}
        hidden
      >
        Attempting to reconnect
        <.icon name="hero-arrow-path" class="ml-1 size-3 motion-safe:animate-spin" />
      </.flash>
    </div>
    """
  end
end
