defmodule AnkusaConsoleWeb.SourcesLive.EditorComponent do
  @moduledoc """
  The source editor in the panel of `AnkusaConsoleWeb.SourcesLive`, opened by
  `?tenant=<id>&source=<name>&edit=1` and `?tenant=<id>&new=1`: not built yet.
  SRC-2 replaces this module, keeping its assigns: `operator` (the credential
  every request it makes is sent under), `tenant`, `source` (the source's
  `AnkusaConsole.Sources.get/4` detail when it edits one, `nil` for a new
  source), `close` (the address the panel patches back to) and `storage`
  (`AnkusaConsole.Sources.storage/1` of the fleet).
  """
  use AnkusaConsoleWeb, :live_component

  @impl true
  def render(assigns) do
    ~H"""
    <div
      id={@id}
      data-placeholder="source-editor"
      class="flex items-center gap-3 rounded-box border border-dashed border-base-300 p-6 text-base-content/70"
    >
      <.icon name="hero-wrench-screwdriver" class="size-5 shrink-0" />
      <p>Creating and editing sources is not built yet.</p>
    </div>
    """
  end
end
