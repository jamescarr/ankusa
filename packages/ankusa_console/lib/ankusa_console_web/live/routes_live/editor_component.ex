defmodule AnkusaConsoleWeb.RoutesLive.EditorComponent do
  @moduledoc """
  The route editor in the panel of `AnkusaConsoleWeb.RoutesLive`, opened by
  `?route=<id>&edit=1` and `?new=1`: not built yet. RTE-2 replaces this module,
  keeping its assigns: `operator` (the credential every request it makes is
  sent under), `route` (the route's `AnkusaConsole.Routes.get/3` detail when it
  edits one, `nil` for a new route), `prefill` (`"tenant"`, `"source_id"` and
  `"path"` from the address, for a new route) and `close` (the address the
  panel patches back to).
  """
  use AnkusaConsoleWeb, :live_component

  @impl true
  def render(assigns) do
    ~H"""
    <div
      id={@id}
      data-placeholder="route-editor"
      class="flex items-center gap-3 rounded-box border border-dashed border-base-300 p-6 text-base-content/70"
    >
      <.icon name="hero-wrench-screwdriver" class="size-5 shrink-0" />
      <p>Creating and editing routes is not built yet.</p>
    </div>
    """
  end
end
