defmodule AnkusaConsoleWeb.HomeLive do
  @moduledoc """
  The console's first page: the product name inside the layout, and who is
  signed in (the token's fingerprint, never the token) with Sign out.
  """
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
      <p :if={@operator.kind == :operator} id="operator" class="flex items-center gap-3 text-sm">
        <span>
          Signed in with token <span class="font-mono">{@operator.fingerprint}</span>
        </span>
        <.link href={~p"/sign-out"} method="delete" class="link">Sign out</.link>
      </p>
    </Layouts.app>
    """
  end
end
