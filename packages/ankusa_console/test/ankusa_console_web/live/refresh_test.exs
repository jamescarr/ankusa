defmodule AnkusaConsoleWeb.RefreshTest do
  use AnkusaConsoleWeb.ConnCase, async: true

  import ExUnit.CaptureLog
  import Phoenix.LiveViewTest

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
    assert_receive {:reading, 1, task}
    send(task, :go)
    assert_receive {:loaded, {:ok, 1}}
    view
  end

  defp changed(view), do: send(view.pid, {:changed, :tenant, "acme"})

  test "a page reads once on mount", %{conn: conn} do
    view = start(conn)
    assert view |> element("#result") |> render() =~ "{:ok, 1}"
    refute_receive {:reading, _n, _task}, 1_200
  end

  test "a hundred changes in a second read the fleet once, a second after the first", %{
    conn: conn
  } do
    view = start(conn)

    for _ <- 1..100 do
      changed(view)
      Process.sleep(5)
    end

    # The first change set the timer; nothing reads before it fires.
    refute_received {:reading, _n, _task}
    assert_receive {:reading, 2, task}, 1_000
    send(task, :go)
    assert_receive {:loaded, {:ok, 2}}

    refute_receive {:reading, _n, _task}, 1_500
  end

  test "a change while it reads causes exactly one more read, after it", %{conn: conn} do
    view = start(conn)

    changed(view)
    assert_receive {:reading, 2, task}, 1_500

    for _ <- 1..50, do: changed(view)
    _ = :sys.get_state(view.pid)
    refute_received {:reading, _n, _task}

    send(task, :go)
    assert_receive {:loaded, {:ok, 2}}
    assert_receive {:reading, 3, task}, 1_500
    send(task, :go)
    assert_receive {:loaded, {:ok, 3}}

    refute_receive {:reading, _n, _task}, 1_500
  end

  test "a held list does not reload: it says it changed, and Reload reads it", %{conn: conn} do
    view = start(conn)
    send(view.pid, {:hold, true})

    changed(view)
    assert has_element?(view, "#list-changed")
    refute_receive {:reading, _n, _task}, 1_300

    view |> element("#reload") |> render_click()
    assert_receive {:reading, 2, task}
    refute has_element?(view, "#list-changed")
    send(task, :go)
    assert_receive {:loaded, {:ok, 2}}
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
      assert_receive {:reading, 2, task}, 1_500
      send(task, :raise)
      assert_receive {:loaded, {:exit, {%RuntimeError{message: "the fleet did not answer"}, _}}}
    end)

    changed(view)
    assert_receive {:reading, 3, task}, 1_500
    send(task, :go)
    assert_receive {:loaded, {:ok, 3}}
  end

  test "Reload while a read runs abandons it for a new one", %{conn: conn} do
    view = start(conn)

    changed(view)
    assert_receive {:reading, 2, first}, 1_500
    monitor = Process.monitor(first)

    view |> element("#reload") |> render_click()
    assert_receive {:reading, 2, second}
    refute first == second
    assert_receive {:DOWN, ^monitor, :process, ^first, _reason}

    send(second, :go)
    assert_receive {:loaded, {:ok, 2}}
    refute_receive {:loaded, _result}, 200
  end
end
