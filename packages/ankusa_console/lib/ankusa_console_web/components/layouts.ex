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

  @destinations [
    %{id: :overview, label: "Overview", path: "/", icon: "hero-squares-2x2"},
    %{id: :tenants, label: "Tenants", path: "/tenants", icon: "hero-user-group"},
    %{id: :routes, label: "Routes", path: "/routes", icon: "hero-arrows-right-left"},
    %{id: :sources, label: "Sources", path: "/sources", icon: "hero-inbox-arrow-down"},
    %{id: :dlq, label: "Dead letters", path: "/dlq", icon: "hero-archive-box-x-mark"},
    %{id: :replays, label: "Replays", path: "/replays", icon: "hero-arrow-path"},
    %{id: :quarantine, label: "Quarantine", path: "/quarantine", icon: "hero-shield-exclamation"},
    %{id: :activity, label: "Activity", path: "/activity", icon: "hero-clock"}
  ]

  @current Enum.map(@destinations, & &1.id)

  @typedoc "One entry of the rail."
  @type destination :: %{id: atom(), label: String.t(), path: String.t(), icon: String.t()}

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
                title={d.label}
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
          <.live_indicator />
        </header>

        <main id="main" tabindex="-1" class="min-h-0 flex-1 overflow-y-auto px-6 py-6 outline-none">
          {render_slot(@inner_block)}
        </main>
      </div>
    </div>

    <.flash_group flash={@flash} />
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
