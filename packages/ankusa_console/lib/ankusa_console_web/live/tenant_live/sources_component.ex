defmodule AnkusaConsoleWeb.TenantLive.SourcesComponent do
  @moduledoc """
  The sources tab of `AnkusaConsoleWeb.TenantLive`: not built yet. SRC-1 replaces
  this module, keeping its assigns: `tenant`, `operator` (the credential
  every request it makes is sent under) and `usage` (the page's last
  `AnkusaConsole.Tenants.Usage` read, `nil` while the first one runs).
  """
  use AnkusaConsoleWeb, :live_component

  @impl true
  def render(assigns) do
    ~H"""
    <div
      id={@id}
      data-placeholder="sources"
      class="flex max-w-xl items-center gap-3 rounded-box border border-dashed border-base-300 p-6 text-base-content/70"
    >
      <.icon name="hero-wrench-screwdriver" class="size-5 shrink-0" />
      <p>This tenant's sources are not built yet.</p>
    </div>
    """
  end
end
