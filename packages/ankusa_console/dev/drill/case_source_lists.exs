# SRC-1: a tenant's sources across the nodes. For a tenant of the case's own,
# `both` is made through both nodes' APIs and `aonly` (an hmac verifier with
# a secret) through node a's alone: the list holds the two, in sync and
# drifted. The config-file sources `dead`, `orders` and `plain` come from the
# nodes' facts and are never among the API-managed ones. The ingest path the
# console shows for `both` is refused on both nodes' ingest ports until a
# route admits it, and taken on both once the case made that route. The
# secret is in nothing the console read. A name no node has is not found; a
# tenant a node would refuse is refused without a request. The route and the
# sources are deleted whatever happens.

fn ->
  alias AnkusaConsole.{Credential, Fleet, Sources}
  alias AnkusaConsole.Fleet.Facts

  alice = Credential.operator(Drill.token(:alice))
  tenant = Drill.fresh("sl")
  route_id = Drill.fresh("sl")
  secret = Drill.fresh("secret")

  both = %{name: "both", verify: %{type: "none"}, sinks: [%{type: "log"}]}

  aonly = %{
    name: "aonly",
    verify: %{
      type: "hmac",
      secret: secret,
      signature_header: "X-Signature",
      signed: "{body}",
      hash: "sha256",
      encoding: "hex"
    },
    sinks: [%{type: "log"}]
  }

  Drill.eventually(
    fn -> Enum.all?(~w(a b), &match?(%{facts: %Facts{}}, Fleet.snapshot(&1))) end,
    10_000
  )

  create! = fn node, spec ->
    case Drill.admin(node, :alice, :post, "/v1/tenants/#{tenant}/sources", json: spec) do
      %{status: 201} -> :ok
      response -> raise "node #{node} answered #{response.status} #{inspect(response.body)}"
    end
  end

  # What a hook posted to `path` on each node's ingest port answered.
  hooks = fn path ->
    for node <- Drill.nodes() do
      Req.post!(Drill.node_url(node, :ingest) <> path,
        json: %{at: System.os_time()},
        retry: false,
        redirect: false
      ).status
    end
  end

  try do
    create!.(:a, both)
    create!.(:b, both)
    create!.(:a, aonly)

    {:ok, page} = Sources.list(alice, tenant)
    by_name = Map.new(page.entries, &{&1.name, &1})
    status = fn name -> get_in(by_name, [name, :convergence, Access.key(:status)]) end

    config = Sources.from_config()
    config_ids = Enum.map(config.sources, & &1.id)

    api_ids =
      Enum.flat_map(page.entries, &[&1.name, &1.source["source_id"]])

    facts = Fleet.snapshot("a").facts
    path = Sources.ingest_path(facts, tenant, "#{tenant}.both")
    before_route = hooks.(path)

    for node <- Drill.nodes() do
      %{status: 200} =
        Drill.routes(node, :alice, :put, "/admin/routes/#{route_id}",
          json: %{tenant_id: tenant, source_id: "#{tenant}.both", path: path}
        )
    end

    after_route = Drill.eventually(fn -> (h = hooks.(path)) == [201, 201] and h end, 5_000)

    {:ok, detail} = Sources.get(alice, tenant, "aonly")

    read =
      inspect({page, detail, Sources.shown(detail.source)},
        limit: :infinity,
        printable_limit: :infinity
      )

    secret_shown = String.contains?(read, secret)
    unknown = Sources.get(alice, tenant, Drill.fresh("none"))
    bad_tenant = Sources.list(alice, "not a tenant")

    checks = [
      {page.failed == [], "#{inspect(page.failed)} did not answer"},
      {length(page.entries) == 2, "the list holds #{inspect(Enum.map(page.entries, & &1.name))}"},
      {Enum.all?(~w(dead orders plain), &(&1 in config_ids)),
       "the config-file sources are #{inspect(config_ids)}"},
      {not Enum.any?(api_ids, &(&1 in config_ids)),
       "an API-managed source is listed as a config-file one"},
      {before_route == [404, 404], "before a route the path answered #{inspect(before_route)}"},
      {detail.lacking == ["b"], "aonly's detail names #{inspect(detail.lacking)} as lacking it"},
      {match?({:error, %{kind: :not_found}}, unknown),
       "an unknown name read #{inspect(unknown)}"},
      {match?({:error, %{kind: :invalid, status: nil}}, bad_tenant),
       "a bad tenant read #{inspect(bad_tenant)}"}
    ]

    case Enum.find(checks, fn {ok?, _why} -> not ok? end) do
      nil ->
        {:ok,
         listed: length(page.entries),
         both: status.("both"),
         a_only: status.("aonly"),
         config_sources: Enum.filter(config_ids, &(&1 in ~w(dead orders plain))),
         ingest_path: facts.routing,
         path_accepts_hook: after_route == [201, 201],
         secret_shown: secret_shown,
         unknown: elem(unknown, 1).kind,
         bad_tenant: elem(bad_tenant, 1).kind}

      {false, why} ->
        {:error, why}
    end
  after
    for node <- Drill.nodes() do
      Drill.routes(node, :alice, :delete, "/admin/routes/#{route_id}")

      for name <- ~w(both aonly) do
        Drill.admin(node, :alice, :delete, "/v1/tenants/#{tenant}/sources/#{name}",
          params: [deliveries: "dead_letter"]
        )
      end
    end
  end
end
