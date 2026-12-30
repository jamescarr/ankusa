defmodule AnkusaConsoleWeb.RoutesLive.IpRulesComponent do
  @moduledoc """
  The IP rules tab of `AnkusaConsoleWeb.RoutesLive` (`?tab=ip-rules`): not built
  yet. RTE-3 replaces this module, keeping its assigns: `operator` (the
  credential every request it makes is sent under).
  """
  use AnkusaConsoleWeb, :live_component

  @impl true
  def render(assigns) do
    ~H"""
    <div
      id={@id}
      data-placeholder="ip-rules"
      class="flex max-w-xl items-center gap-3 rounded-box border border-dashed border-base-300 p-6 text-base-content/70"
    >
      <.icon name="hero-wrench-screwdriver" class="size-5 shrink-0" />
      <p>The IP rules are not built yet.</p>
    </div>
    """
  end
end
