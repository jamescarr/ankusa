defmodule AnkusaConsoleWeb.RefreshTest do
  use AnkusaConsoleWeb.ConnCase, async: true

  import ExUnit.CaptureLog
  import Phoenix.LiveViewTest

  alias AnkusaConsoleWeb.Refresh

  # How long a test waits for something it is told of: a safety net, never
  # what is measured. What must not happen is still refuted over a set time.
  @safety_ms 30_000

  # A page that uses Refresh: every `{:changed, …}` it gets marks it dirty.
  # Its read tells the test it started, then waits for the test's word: `:go`
  # to answer, `:raise` to fail.
  defmodule Page do
    use AnkusaConsoleWeb, :live_view
    use AnkusaConsoleWeb.Refresh

    alias AnkusaConsoleWeb.Refresh

    @impl true
    def mount(_params, %{"test" => test}, socket) do
      socket = assign(socket, test: test, reads: 0, result: nil)
      {:ok, if(connected?(socket), do: Refresh.now(socket), else: socket)}
    end

    @impl true
    def handle_info({:changed, _kind, _key}, socket), do: {:noreply, Refresh.dirty(socket)}
    def handle_info({:hold, held}, socket), do: {:noreply, Refresh.hold(socket, held)}

    @impl Refresh
    def read(socket) do
      test = socket.assigns.test
      n = socket.assigns.reads + 1

      fn ->
        send(test, {:reading, n, self()})

        receive do
          :go -> n
          :raise -> raise "the fleet did not answer"
        end
      end
    end

    @impl Refresh
    def loaded(result, socket) do
      send(socket.assigns.test, {:loaded, result})
      assign(socket, reads: socket.assigns.reads + 1, result: result)
    end

    @impl true
    def render(assigns) do
      ~H"""
      <p id="result">{inspect(@result)}</p>
      <p :if={@list_changed} id="list-changed">This list changed.</p>
      <button id="reload" phx-click="refresh">Reload</button>
      """
    end
  end

  defp start(conn) do
    {:ok, view, _html} = live_isolated(conn, Page, session: %{"test" => self()})
    assert_receive {:reading, 1, task}, @safety_ms
    send(task, :go)
    assert_receive {:loaded, {:ok, 1}}, @safety_ms
    view
  end

  defp changed(view), do: send(view.pid, {:changed, :tenant, "acme"})

  # What the page received, in order, up to and including its timer's tick,
  # from the trace of its receives: the trace of one process arrives in the
  # order it received.
  defp received_until_tick(pid, acc \\ []) do
    assert_receive {:trace, ^pid, :receive, message}, @safety_ms

    case message do
      {Refresh, :tick, _timer} -> Enum.reverse([message | acc])
      _other -> received_until_tick(pid, [message | acc])
    end
  end

  test "a page reads once on mount", %{conn: conn} do
    view = start(conn)
    assert view |> element("#result") |> render() =~ "{:ok, 1}"
    refute_receive {:reading, _n, _task}, 1_200
  end

  test "a hundred changes in a second read the fleet once, a second after the first", %{
    conn: conn
  } do
    view = start(conn)
    :erlang.trace(view.pid, true, [:receive])

    for _ <- 1..100, do: changed(view)

    # The first change set the timer; nothing read until it fired, and then
    # the one read covered all hundred.
    assert_receive {:reading, 2, task}, @safety_ms
    received = received_until_tick(view.pid)
    :erlang.trace(view.pid, false, [:receive])

    assert Enum.count(received, &match?({:changed, :tenant, "acme"}, &1)) == 100
    send(task, :go)
    assert_receive {:loaded, {:ok, 2}}, @safety_ms

    refute_receive {:reading, _n, _task}, 1_500
  end

  test "a change while it reads causes exactly one more read, after it", %{conn: conn} do
    view = start(conn)

    changed(view)
    assert_receive {:reading, 2, task}, @safety_ms

    for _ <- 1..50, do: changed(view)
    _ = :sys.get_state(view.pid)
    refute_received {:reading, _n, _task}

    send(task, :go)
    assert_receive {:loaded, {:ok, 2}}, @safety_ms
    assert_receive {:reading, 3, task}, @safety_ms
    send(task, :go)
    assert_receive {:loaded, {:ok, 3}}, @safety_ms

    refute_receive {:reading, _n, _task}, 1_500
  end

  test "a held list does not reload: it says it changed, and Reload reads it", %{conn: conn} do
    view = start(conn)
    send(view.pid, {:hold, true})

    changed(view)
    assert has_element?(view, "#list-changed")
    refute_receive {:reading, _n, _task}, 1_300

    view |> element("#reload") |> render_click()
    assert_receive {:reading, 2, task}, @safety_ms
    refute has_element?(view, "#list-changed")
    send(task, :go)
    assert_receive {:loaded, {:ok, 2}}, @safety_ms
  end

  test "a list paged while a change waits for its timer does not reload", %{conn: conn} do
    view = start(conn)

    changed(view)
    send(view.pid, {:hold, true})
    refute_receive {:reading, _n, _task}, 1_500
    assert has_element?(view, "#list-changed")
  end

  test "a read that fails reaches the page as an exit, and the next change still reads",
       %{conn: conn} do
    view = start(conn)

    capture_log(fn ->
      changed(view)
      assert_receive {:reading, 2, task}, @safety_ms
      send(task, :raise)

      assert_receive {:loaded, {:exit, {%RuntimeError{message: "the fleet did not answer"}, _}}},
                     @safety_ms
    end)

    changed(view)
    assert_receive {:reading, 3, task}, @safety_ms
    send(task, :go)
    assert_receive {:loaded, {:ok, 3}}, @safety_ms
  end

  test "Reload while a read runs abandons it for a new one", %{conn: conn} do
    view = start(conn)

    changed(view)
    assert_receive {:reading, 2, first}, @safety_ms
    monitor = Process.monitor(first)

    view |> element("#reload") |> render_click()
    assert_receive {:reading, 2, second}, @safety_ms
    refute first == second
    assert_receive {:DOWN, ^monitor, :process, ^first, _reason}, @safety_ms

    send(second, :go)
    assert_receive {:loaded, {:ok, 2}}, @safety_ms
    refute_receive {:loaded, _result}, 200
  end
end
