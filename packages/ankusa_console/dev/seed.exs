# What the console's dev server, screenshots and drill expect to find on the
# test fleet (docker-compose.yml), written through the nodes' own APIs:
#
#   docker compose up -d --wait
#   mix run --no-start dev/seed.exs
#
# It may run again on the same fleet: every write is one the node takes as no
# change, and hooks are posted only as far as the counts read back lack them.
# The last line counts what it reads back from the nodes, and the script fails
# when that is not what it wrote:
#
#   SEEDED tenants=4 routes_a=4 routes_b=3 sources_a=2 sources_b=1 dead_letters=3 held=2 suspended=1
#
# No route is written: the fleet's four routes are the nodes' `routes.seed`
# (test/fleet/*.yml), so a node the drill restarts has them again.

Code.require_file("brokers.exs", __DIR__)

defmodule AnkusaConsole.Dev.Seed do
  @moduledoc false

  @token "alice-operator-token"
  @nodes %{
    a: %{
      admin: "http://127.0.0.1:4102",
      routes: "http://127.0.0.1:4103",
      ingest: "http://127.0.0.1:4100"
    },
    b: %{
      admin: "http://127.0.0.1:4112",
      routes: "http://127.0.0.1:4113",
      ingest: "http://127.0.0.1:4110"
    }
  }

  @limits %{
    "acme" => %{rate: 500, burst: 1000, quota: %{period: "month", hooks: 100_000}},
    "globex" => %{rate: 20, burst: 40},
    "initech" => %{
      rate: 50,
      burst: 100,
      quota: %{period: "manual", hooks: 1, on_exceed: "quarantine"}
    }
  }
  @tenants ~w(acme globex initech umbrella)
  @seed_routes ~w(orders dead acme-billing drift-demo)

  # The verifier's secret is the one value the console must never show.
  @billing %{
    name: "billing",
    verify: %{
      type: "hmac",
      secret: "seed-billing-secret-do-not-show",
      signature_header: "X-Billing-Signature",
      signed: "{body}",
      hash: "sha256",
      encoding: "hex"
    },
    sinks: [%{type: "log"}]
  }
  @audit %{name: "audit", verify: %{type: "none"}, sinks: [%{type: "log"}]}

  @expected "SEEDED tenants=4 routes_a=4 routes_b=3 sources_a=2 sources_b=1 " <>
              "dead_letters=3 held=2 suspended=1"

  def run do
    {:ok, _} = Application.ensure_all_started(:req)
    AnkusaConsole.Dev.Brokers.ensure!()

    for node <- [:a, :b], {tenant, limit} <- @limits do
      expect!(node, :put, "/v1/tenants/#{tenant}/rate-limit", [200], json: limit)
    end

    for node <- [:a, :b] do
      expect!(node, :put, "/v1/tenants/globex/suspension", [200],
        json: %{mode: "reject", reason: "non-payment"}
      )
    end

    create_source!(:a, @billing)
    create_source!(:b, @billing)
    create_source!(:a, @audit)

    hold_initech!()
    dead_letter_umbrella!()

    line = summary()
    IO.puts(line)
    line == @expected || raise "the fleet does not read back as seeded:\n  want #{@expected}"
  end

  # One hook accepted, then two held: the manual quota admits one hook and
  # quarantines the rest.
  defp hold_initech! do
    usage = usage(:a, "initech")

    if get_in(usage, ["quota", "hooks", "used"]) == 0,
      do: hook!(:a, "initech", "orders", 201)

    held = get_in(usage(:a, "initech"), ["held", "hooks"])
    for _ <- 1..(2 - held)//1, do: hook!(:a, "initech", "orders", 202)
  end

  # The `dead` source's only sink is refused by the egress policy, a permanent
  # failure: each hook is dead-lettered at once.
  defp dead_letter_umbrella! do
    for _ <- 1..(3 - dead_letters())//1, do: hook!(:a, "umbrella", "dead", 201)
    wait_until(fn -> dead_letters() >= 3 end, System.monotonic_time(:millisecond) + 30_000)
  end

  defp summary do
    fields = [
      tenants: Enum.count(@tenants, &seeded_limit?/1),
      routes_a: routes(:a),
      routes_b: routes(:b),
      sources_a: sources(:a),
      sources_b: sources(:b),
      dead_letters: dead_letters(),
      held: get_in(usage(:a, "initech"), ["held", "hooks"]),
      suspended: Enum.count(@tenants, &suspended?/1)
    ]

    "SEEDED " <> Enum.map_join(fields, " ", fn {key, value} -> "#{key}=#{value}" end)
  end

  defp seeded_limit?(tenant) do
    want = if Map.has_key?(@limits, tenant), do: "override", else: "default"
    Enum.all?([:a, :b], &(get_in(usage(&1, tenant), ["limit", "source"]) == want))
  end

  defp suspended?(tenant), do: Enum.all?([:a, :b], &(usage(&1, tenant)["suspension"] != nil))

  defp routes(node) do
    Enum.count(@seed_routes, fn id ->
      request(node, :routes, :get, "/admin/routes/#{id}", []).status == 200
    end)
  end

  defp sources(node) do
    length(expect!(node, :get, "/v1/tenants/acme/sources", [200]).body["entries"])
  end

  defp dead_letters do
    length(expect!(:a, :get, "/v1/dlq", [200], params: [tenant: "umbrella"]).body["entries"])
  end

  defp usage(node, tenant), do: expect!(node, :get, "/v1/tenants/#{tenant}/usage", [200]).body

  defp create_source!(node, spec) do
    response = request(node, :admin, :post, "/v1/tenants/acme/sources", json: spec)

    case response do
      %{status: 201} -> :ok
      %{status: 409, body: %{"error" => "source_exists"}} -> :ok
      _other -> fail!(node, :post, "/v1/tenants/acme/sources", response)
    end
  end

  defp hook!(node, tenant, source, status) do
    path = "/webhooks/#{tenant}/#{source}"
    body = %{seeded: true, at: System.system_time(:millisecond)}
    response = request(node, :ingest, :post, path, json: body)
    if response.status != status, do: fail!(node, :post, path, response)
  end

  defp expect!(node, method, path, statuses, opts \\ []) do
    response = request(node, :admin, method, path, opts)
    if response.status in statuses, do: response, else: fail!(node, method, path, response)
  end

  defp fail!(node, method, path, response) do
    raise "node #{node}: #{method |> to_string() |> String.upcase()} #{path} answered " <>
            "#{response.status} #{inspect(response.body)}"
  end

  defp request(node, listener, method, path, opts) do
    headers = if listener == :ingest, do: [], else: [{"authorization", "Bearer " <> @token}]

    Req.request!(
      [
        method: method,
        base_url: @nodes |> Map.fetch!(node) |> Map.fetch!(listener),
        url: path,
        headers: headers,
        retry: false,
        redirect: false,
        receive_timeout: 10_000
      ] ++ opts
    )
  end

  # Returns when `fun` holds or the deadline passed; the summary then says which.
  defp wait_until(fun, deadline) do
    unless fun.() or System.monotonic_time(:millisecond) > deadline do
      Process.sleep(200)
      wait_until(fun, deadline)
    end
  end
end

AnkusaConsole.Dev.Seed.run()
