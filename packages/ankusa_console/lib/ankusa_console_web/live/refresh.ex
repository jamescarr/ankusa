defmodule AnkusaConsoleWeb.Refresh do
  @moduledoc """
  How a page reads the fleet again when it changed, calmly (the plan's rule
  "A page refreshes itself calmly").

  A page never reads the fleet inside a `handle_info` for `"changed"` or
  `"fleet"`. It calls `dirty/1`, which marks it dirty and sets one timer of
  1 s; when the timer fires, the page's one read starts if none is running. A
  change that arrives while a read runs causes exactly one more read after
  it. So a page that gets a hundred messages in a second reads once, and once
  more if one of them arrived while it read.

  A list the operator has paged does not reload itself: while `hold/2` holds
  it, `dirty/1` only sets `@list_changed`, and the page shows
  `AnkusaConsoleWeb.UI.changed_banner/1`, whose Reload sends `"refresh"`.

      defmodule AnkusaConsoleWeb.RoutesLive do
        use AnkusaConsoleWeb, :live_view
        use AnkusaConsoleWeb.Refresh

        def mount(_params, _session, socket) do
          if connected?(socket), do: AnkusaConsole.Changed.subscribe()
          {:ok, socket |> assign(:routes, nil) |> Refresh.now()}
        end

        def handle_info({:changed, :route, _key}, socket), do: {:noreply, Refresh.dirty(socket)}

        @impl AnkusaConsoleWeb.Refresh
        def read(socket) do
          credential = socket.assigns.operator
          fn -> AnkusaConsole.Routes.page(credential, []) end
        end

        @impl AnkusaConsoleWeb.Refresh
        def loaded({:ok, page}, socket), do: assign(socket, :routes, page)
        def loaded({:exit, reason}, socket), do: assign(socket, :routes_error, reason)
      end

  `read/1` returns the read as a function of no arguments, which runs in a
  task (`Phoenix.LiveView.start_async/3`): it must take what it needs from
  the socket's assigns, never the socket. Its result reaches `loaded/2` as
  `{:ok, result}`, or `{:exit, reason}` when it raised. On a dead render
  (`connected?/1` is false) nothing is read: `now/1` and `dirty/1` do nothing.

  `use AnkusaConsoleWeb.Refresh` declares the behaviour and its `on_mount`,
  which assigns `list_changed: false` and handles the timer, the read's
  result and the `"refresh"` event itself; the page defines no
  `handle_async/3` for it.
  """

  import Phoenix.Component, only: [assign: 3]
  import Phoenix.LiveView

  alias Phoenix.LiveView.Socket

  @doc "The page's read: a function of no arguments that reads the fleet."
  @callback read(Socket.t()) :: (-> term())

  @doc "What the page does with the read's result."
  @callback loaded({:ok, term()} | {:exit, term()}, Socket.t()) :: Socket.t()

  @private :ankusa_refresh
  @async :ankusa_refresh_read
  @delay_ms 1_000

  defmacro __using__(_opts) do
    quote do
      @behaviour AnkusaConsoleWeb.Refresh
      on_mount AnkusaConsoleWeb.Refresh
    end
  end

  @doc false
  def on_mount(:default, _params, _session, socket) do
    socket =
      socket
      |> assign(:list_changed, false)
      |> put_private(@private, %{dirty: false, timer: nil, reading: false, held: false})
      |> attach_hook(@private, :handle_info, &handle_info/2)
      |> attach_hook(@private, :handle_async, &handle_async/3)
      |> attach_hook(@private, :handle_event, &handle_event/3)

    {:cont, socket}
  end

  @doc """
  Something the page shows changed: read again within a second, once, or set
  `@list_changed` while the list is held.
  """
  @spec dirty(Socket.t()) :: Socket.t()
  def dirty(socket) do
    state = state(socket)

    cond do
      not connected?(socket) -> socket
      state.held -> assign(socket, :list_changed, true)
      state.timer -> put_state(socket, %{state | dirty: true})
      true -> put_state(socket, %{state | dirty: true, timer: schedule()})
    end
  end

  @doc """
  Read now: on mount, when the page's address changed, on Reload or Retry. A
  read that is running is abandoned for this one, and `@list_changed` is
  cleared.
  """
  @spec now(Socket.t()) :: Socket.t()
  def now(socket) do
    if connected?(socket) do
      state = state(socket)
      socket = if state.reading, do: cancel_async(socket, @async), else: socket

      socket
      |> assign(:list_changed, false)
      |> put_state(%{state | dirty: false, timer: nil})
      |> start_read()
    else
      socket
    end
  end

  @doc """
  Hold the list (the operator paged it: `?cursor=` is set): a change no
  longer reads it again, it sets `@list_changed`. `hold(socket, false)`
  releases it.
  """
  @spec hold(Socket.t(), boolean()) :: Socket.t()
  def hold(socket, held) when is_boolean(held) do
    put_state(socket, %{state(socket) | held: held})
  end

  defp handle_info({__MODULE__, :tick, timer}, socket) do
    state = state(socket)

    socket =
      cond do
        state.timer != timer ->
          socket

        # Paged after the change arrived: it no longer reloads itself.
        state.held ->
          socket
          |> assign(:list_changed, state.dirty or socket.assigns.list_changed)
          |> put_state(%{state | timer: nil, dirty: false})

        state.dirty and not state.reading ->
          socket |> put_state(%{state | timer: nil}) |> start_read()

        true ->
          put_state(socket, %{state | timer: nil})
      end

    {:halt, socket}
  end

  defp handle_info(_message, socket), do: {:cont, socket}

  defp handle_async(@async, result, socket) do
    socket = socket.view.loaded(result, socket)
    state = %{state(socket) | reading: false}
    socket = put_state(socket, state)

    socket =
      if state.dirty and is_nil(state.timer) and not state.held,
        do: start_read(socket),
        else: socket

    {:halt, socket}
  end

  defp handle_async(_name, _result, socket), do: {:cont, socket}

  defp handle_event("refresh", _params, socket), do: {:halt, now(socket)}
  defp handle_event(_event, _params, socket), do: {:cont, socket}

  defp start_read(socket) do
    read = socket.view.read(socket)

    socket
    |> put_state(%{state(socket) | dirty: false, reading: true})
    |> start_async(@async, read)
  end

  defp schedule do
    timer = make_ref()
    Process.send_after(self(), {__MODULE__, :tick, timer}, @delay_ms)
    timer
  end

  defp state(socket), do: Map.fetch!(socket.private, @private)
  defp put_state(socket, state), do: put_private(socket, @private, state)
end
