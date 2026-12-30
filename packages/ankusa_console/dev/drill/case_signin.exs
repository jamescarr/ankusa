# AUTH-1: sign in with an admin token. The fleet's tokens checked by
# `Auth.verify/2`: alice and bob are operators, acme's token is limited to one
# tenant, a wrong one is refused. Stub nodes for what the fleet cannot show on
# demand: a node that refuses `audit:read` or `config:read` to a token it
# otherwise takes, five nodes that answer 503 (three are asked), a slow node
# five verifications wait on while a sixth is refused. A closed port answers
# nothing. Sessions on the server: one created, fetched and deleted on the
# application's; one that expires and eleven attempts from one address on an
# instance of the case's own. Last, a real sign-in through the endpoint (the
# form, its CSRF token and cookie, then the POST): no cookie, session or page
# holds the token.

fn ->
  alias AnkusaConsole.{Auth, Credential, Sessions}

  key = System.unique_integer([:positive])
  alice = Drill.token(:alice)

  outcome = fn
    :ok -> :ok
    {:ok, %Credential{kind: kind}} -> kind
    {:error, {:missing_scope, scope}} -> "missing_scope:#{scope}"
    {:error, reason} -> reason
  end

  stub = fn id, fun ->
    %{host: host, port: port} = Drill.stub_node(fun)
    %{id: "#{id}-#{key}", label: id, scheme: "http", host: host, port: port}
  end

  lacking = fn path, scope ->
    stub.("lacks", fn conn ->
      if conn.request_path == path,
        do: {403, %{error: "forbidden", scope: scope}},
        else: {200, %{}}
    end)
  end

  # The fleet's tokens.
  alice_outcome = outcome.(Auth.verify(alice))
  bob_outcome = outcome.(Auth.verify(Drill.token(:bob)))
  acme_outcome = outcome.(Auth.verify(Drill.token(:acme_only)))
  wrong_outcome = outcome.(Auth.verify("not-a-token-#{key}"))

  # What the pollers show from their cache.
  no_audit = outcome.(Auth.verify(alice, nodes: [lacking.("/v1/audit", "audit:read")]))
  no_config = outcome.(Auth.verify(alice, nodes: [lacking.("/v1/config", "config:read")]))

  # A closed port.
  {:ok, socket} = :gen_tcp.listen(0, ip: {127, 0, 0, 1})
  {:ok, closed} = :inet.port(socket)
  :gen_tcp.close(socket)
  closed_node = %{id: "closed", label: "closed", scheme: "http", host: "127.0.0.1", port: closed}
  closed_port = outcome.(Auth.verify(alice, nodes: [closed_node]))

  # Five nodes that answer 503: at most three are asked.
  {:ok, asked} = Agent.start_link(fn -> MapSet.new() end)

  busy =
    for n <- 1..5 do
      stub.("busy#{n}", fn _conn ->
        Agent.update(asked, &MapSet.put(&1, n))
        {503, %{}}
      end)
    end

  busy_outcome = outcome.(Auth.verify(alice, nodes: busy))
  nodes_asked = Agent.get(asked, &MapSet.size/1)

  # Sessions on the application's.
  credential = Credential.operator(alice)
  id = Sessions.create(credential)
  session = if Sessions.fetch(id) == credential, do: :ok, else: :wrong
  Sessions.delete(id)
  after_delete = Sessions.fetch(id)

  # An instance of the case's own: a 50 ms TTL, and eleven attempts.
  own_table = :"drill_sessions_#{key}"
  {:ok, own} = Sessions.start_link(ttl_ms: 50, name: nil, table: own_table)
  idle = Sessions.create(credential, own)
  Process.sleep(120)
  expired = Sessions.fetch(idle, own_table)
  address = {10, 99, 0, rem(key, 256)}
  attempts = for _ <- 1..11, do: Sessions.throttle(address, own)
  eleventh = attempts |> List.last() |> outcome.()

  # Six at once against a slow node.
  slow =
    stub.("slow", fn _conn ->
      Process.sleep(500)
      {200, %{}}
    end)

  running = for _ <- 1..5, do: Task.async(fn -> Auth.verify(alice, nodes: [slow]) end)
  Process.sleep(200)
  sixth = outcome.(Auth.verify(alice, nodes: [slow]))
  five = Task.await_many(running, 15_000)

  # A real sign-in through the endpoint.
  endpoint = AnkusaConsoleWeb.Endpoint
  remote = {10, 98, rem(div(key, 256), 256), rem(key, 256)}

  call = fn conn -> endpoint.call(%{conn | remote_ip: remote}, endpoint.init([])) end

  form = call.(Plug.Test.conn(:get, "/sign-in"))
  [_, csrf] = Regex.run(~r/name="_csrf_token"[^>]*value="([^"]+)"/, form.resp_body)
  cookie = fn conn -> conn.resp_cookies["_ankusa_console_key"].value end

  signed_in =
    Plug.Test.conn(
      :post,
      "/sign-in",
      URI.encode_query(%{"_csrf_token" => csrf, "token" => alice})
    )
    |> Plug.Conn.put_req_header("content-type", "application/x-www-form-urlencoded")
    |> Plug.Test.put_req_cookie("_ankusa_console_key", cookie.(form))
    |> call.()

  page =
    Plug.Test.conn(:get, "/")
    |> Plug.Test.put_req_cookie("_ankusa_console_key", cookie.(signed_in))
    |> call.()

  carried =
    Enum.map(Plug.Conn.get_resp_header(signed_in, "set-cookie"), &{:cookie, &1}) ++
      [{:session, inspect(signed_in.private[:plug_session])}, {:page, page.resp_body}]

  cookie_has_token =
    Enum.any?(carried, fn {_where, text} ->
      String.contains?(text, alice) or String.contains?(text, Base.encode64(alice))
    end)

  checks = [
    {Enum.all?(Enum.take(attempts, 10), &(&1 == :ok)), "ten attempts gave #{inspect(attempts)}"},
    {busy_outcome == :fleet_unreachable, "five busy nodes gave #{inspect(busy_outcome)}"},
    {Enum.all?(five, &match?({:ok, _}, &1)), "the five slow verifications gave #{inspect(five)}"},
    {signed_in.status == 302 and Plug.Conn.get_resp_header(signed_in, "location") == ["/"],
     "signing in through the endpoint answered #{signed_in.status}"},
    {page.status == 200, "the console's page answered #{page.status} after signing in"}
  ]

  case Enum.find(checks, fn {ok?, _why} -> not ok? end) do
    nil ->
      {:ok,
       alice: alice_outcome,
       bob: bob_outcome,
       no_audit_scope: no_audit,
       no_config_scope: no_config,
       acme_only: acme_outcome,
       wrong: wrong_outcome,
       closed_port: closed_port,
       nodes_asked_max: nodes_asked,
       session: session,
       after_delete: after_delete,
       expired: expired,
       eleventh: eleventh,
       sixth_concurrent: sixth,
       cookie_has_token: cookie_has_token}

    {false, why} ->
      {:error, why}
  end
end
