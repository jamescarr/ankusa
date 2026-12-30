# OVR-1: the overview. The running console's snapshots summed as the page
# sums them: both nodes healthy, the seed's dead letters among the numbers,
# and the sharing table saying that limits and sources are per node and
# routes are in each node's memory. The page itself, signed in through the
# endpoint as alice: a tile per node and those three rows. Then node b
# killed: a "fleet" message for b arrives within 20 s on which b's tile reads
# unreachable (what an open page re-renders), and the page, asked again,
# shows b's tile unreachable and "1 of 2 nodes answered". Node b is started
# again whatever happens.

fn ->
  alias AnkusaConsole.{Fleet, Overview}

  summary = fn -> Fleet.snapshots() |> Enum.map(&Overview.tile/1) |> Overview.summary() end
  row = fn sharing, resource -> Enum.find(sharing, &(&1.resource == resource)) end
  healthy? = fn id -> match?(%{status: :healthy, facts: %{}}, Fleet.snapshot(id)) end

  # The sink types of the lifecycle value that names `id`.
  sinks_of = fn sharing, id ->
    case Enum.find(row.(sharing, :lifecycle).values, &(id in &1.nodes)) do
      nil -> []
      %{value: sinks} -> Enum.map(sinks, & &1.type)
    end
  end

  # alice signed in through the endpoint (the form, its CSRF token and
  # cookie, the POST), as a browser does; `page.()` asks for `/` with her
  # cookie and returns the response.
  endpoint = AnkusaConsoleWeb.Endpoint
  key = System.unique_integer([:positive])
  remote = {10, 97, rem(div(key, 256), 256), rem(key, 256)}
  call = fn conn -> endpoint.call(%{conn | remote_ip: remote}, endpoint.init([])) end
  cookie = fn conn -> conn.resp_cookies["_ankusa_console_key"].value end

  sign_in = fn ->
    form = call.(Plug.Test.conn(:get, "/sign-in"))
    [_, csrf] = Regex.run(~r/name="_csrf_token"[^>]*value="([^"]+)"/, form.resp_body)

    signed_in =
      Plug.Test.conn(
        :post,
        "/sign-in",
        URI.encode_query(%{"_csrf_token" => csrf, "token" => Drill.token(:alice)})
      )
      |> Plug.Conn.put_req_header("content-type", "application/x-www-form-urlencoded")
      |> Plug.Test.put_req_cookie("_ankusa_console_key", cookie.(form))
      |> call.()

    unless signed_in.status == 302,
      do: raise("signing in through the endpoint answered #{signed_in.status}")

    cookie.(signed_in)
  end

  # Whether a `{:fleet, :node, "b"}` arrives before `deadline` on which b's
  # tile reads unreachable.
  announced = fn announced, deadline ->
    receive do
      {:fleet, :node, "b"} ->
        Overview.tile(Fleet.snapshot("b")).status == :unreachable or
          announced.(announced, deadline)
    after
      max(deadline - System.monotonic_time(:millisecond), 0) -> false
    end
  end

  flush = fn flush ->
    receive do
      {:fleet, _, _} -> flush.(flush)
      {:fleet, _} -> flush.(flush)
    after
      0 -> :ok
    end
  end

  try do
    # The seed's three dead letters reach a's gauges at its next scrape (every
    # 15 s).
    Drill.eventually(
      fn -> healthy?.("a") and healthy?.("b") and (summary.().dlq_rows || 0) >= 3 end,
      45_000
    )

    before = summary.()
    sharing = Overview.sharing()

    session = sign_in.()

    page = fn ->
      call.(Plug.Test.conn(:get, "/") |> Plug.Test.put_req_cookie("_ankusa_console_key", session))
    end

    first = page.()

    # Node b killed.
    :ok = Fleet.subscribe()
    flush.(flush)
    Drill.compose(["kill", "ankusa-b"])
    announced_on_stop = announced.(announced, System.monotonic_time(:millisecond) + 20_000)
    stopped = summary.()
    down = page.()

    tile_b_unreachable =
      Regex.match?(~r/data-node-id="b"\s+data-status="unreachable"/, down.resp_body)

    checks = [
      {first.status == 200, "the overview answered #{first.status}"},
      {first.resp_body =~ ~s|data-node-id="a"| and first.resp_body =~ ~s|data-node-id="b"|,
       "the overview has no tile for a or for b"},
      {Enum.all?(
         ~w(limits:node routes:memory sources:node),
         &(first.resp_body =~ ~s|data-sharing="#{&1}"|)
       ), "the overview does not say limits:node, routes:memory and sources:node"},
      {announced_on_stop, "no fleet message for b showed it unreachable within 20 s"},
      {down.status == 200 and tile_b_unreachable,
       "with b stopped the overview does not show b's tile unreachable"},
      {down.resp_body =~ "1 of 2 nodes answered",
       "with b stopped the overview does not say 1 of 2 nodes answered"}
    ]

    case Enum.find(checks, fn {ok?, _why} -> not ok? end) do
      nil ->
        {:ok,
         nodes: before.total,
         healthy: Map.get(before.by_status, :healthy, 0),
         limits: row.(sharing, :limits).state,
         routes: row.(sharing, :routes).state,
         sources: row.(sharing, :sources).state,
         lifecycle_a: sinks_of.(sharing, "a"),
         lifecycle_b: sinks_of.(sharing, "b"),
         dlq_rows_at_least_3: before.dlq_rows >= 3,
         b_stopped_healthy: Map.get(stopped.by_status, :healthy, 0),
         b_stopped_unreachable: Map.get(stopped.by_status, :unreachable, 0)}

      {false, why} ->
        {:error, why}
    end
  after
    # Idempotent: node b is running and healthy when the case returns.
    Drill.compose(["up", "-d", "--wait", "ankusa-b"])
    Drill.eventually(fn -> healthy?.("b") end, 30_000)
  end
end
