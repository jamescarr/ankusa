defmodule AnkusaConsoleWeb.Placeholder do
  @moduledoc """
  A page that is not built yet: its title and one sentence about what it will
  show, inside the shell, so every address of the console exists from the
  start. Each page's own bullet replaces its module.

      defmodule AnkusaConsoleWeb.TenantsLive do
        use AnkusaConsoleWeb.Placeholder,
          title: "Tenants",
          sentence: "Open a tenant by id, …",
          current: :tenants
      end

  `current` is the rail entry the page belongs to
  (`AnkusaConsoleWeb.Layouts.destinations/0`).
  """
  use AnkusaConsoleWeb, :html

  defmacro __using__(opts) do
    placeholder = %{
      title: Keyword.fetch!(opts, :title),
      sentence: Keyword.fetch!(opts, :sentence),
      current: Keyword.fetch!(opts, :current)
    }

    quote do
      use AnkusaConsoleWeb, :live_view

      @placeholder unquote(Macro.escape(placeholder))

      @impl true
      def mount(_params, _session, socket) do
        {:ok, assign(socket, page_title: @placeholder.title, placeholder: @placeholder)}
      end

      @impl true
      def render(assigns), do: AnkusaConsoleWeb.Placeholder.page(assigns)
    end
  end

  @doc "The page: its title and sentence in the header, and a note that it is not built yet."
  attr :flash, :map, required: true
  attr :socket, :any, required: true
  attr :placeholder, :map, required: true

  def page(assigns) do
    ~H"""
    <Layouts.app flash={@flash} socket={@socket} current={@placeholder.current}>
      <:header>
        <h1 class="text-xl font-semibold">{@placeholder.title}</h1>
        <p class="truncate text-sm text-base-content/70">{@placeholder.sentence}</p>
      </:header>

      <div
        id="placeholder"
        class="flex max-w-xl items-center gap-3 rounded-box border border-dashed border-base-300 p-6 text-base-content/70"
      >
        <.icon name="hero-wrench-screwdriver" class="size-5 shrink-0" />
        <p>This page is not built yet.</p>
      </div>
    </Layouts.app>
    """
  end
end
