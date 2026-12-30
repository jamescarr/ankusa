defmodule AnkusaConsoleWeb.HomeLive do
  @moduledoc "The console's first page: the product name, inside the layout."
  use AnkusaConsoleWeb, :live_view

  @impl true
  def mount(_params, _session, socket) do
    {:ok, assign(socket, :page_title, "Ankusa console")}
  end

  @impl true
  def render(assigns) do
    ~H"""
    <Layouts.app flash={@flash}>
      <h1 class="text-2xl font-semibold">Ankusa console</h1>
      <p class="text-base-content/70">
        Administration of an Ankusa fleet, over its nodes' APIs and lifecycle events.
      </p>
    </Layouts.app>
    """
  end
end
