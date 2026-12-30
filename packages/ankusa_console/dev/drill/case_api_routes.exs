# API-2: the client of the route-management API against node a. One made-up
# route goes through its life (put, read, disable, listed, the tenant's list,
# a dry run that it no longer admits, deleted), the IP rules are read and
# written back as they were, and a bad route id is refused without a request.
# The route is deleted whatever happens.

fn ->
  alias AnkusaConsole.{Config, Credential}
  alias AnkusaConsole.Api.{Error, Routes}

  a = Enum.find(Config.get().nodes, &(&1.label == "a"))
  service = Credential.service(Drill.token(:service))
  alice = Credential.operator(Drill.token(:alice))
  id = Drill.fresh("api-route")
  tenant = Drill.fresh("api")
  path = "/webhooks/#{tenant}/#{id}"

  ok! = fn
    {:ok, %{status: status, body: body}}, _what -> {status, body}
    {:error, error}, what -> raise "#{what}: #{inspect(error)}"
  end

  error! = fn
    {:error, %Error{} = error}, _what -> error
    other, what -> raise "#{what} answered #{inspect(other)}, not an error"
  end

  # Every page of the node's routes, until `id` is on one.
  listed? = fn listed?, cursor ->
    {200, %{"routes" => routes, "next_cursor" => next}} =
      ok!.(Routes.list_routes(a, alice, limit: 200, cursor: cursor), "GET /admin/routes")

    cond do
      Enum.any?(routes, &(&1["id"] == id)) -> true
      next -> listed?.(listed?, next)
      true -> false
    end
  end

  try do
    {200, health} = ok!.(Routes.get_routes_health(a, service), "GET /health")

    {replace, _} =
      ok!.(Routes.replace_route(a, alice, id, %{tenant_id: tenant, path: path}), "PUT route")

    {get, route} = ok!.(Routes.get_route(a, alice, id), "GET route")
    {200, updated} = ok!.(Routes.update_route(a, alice, id, %{enabled: false}), "PATCH route")
    list_has = listed?.(listed?, nil)

    {200, %{"routes" => tenant_routes}} =
      ok!.(Routes.list_tenant_routes(a, alice, tenant), "GET the tenant's routes")

    {200, dry_run} =
      ok!.(
        Routes.test_route(a, alice, %{method: "POST", path: path, ip: "203.0.113.7"}),
        "POST /admin/routes/test"
      )

    {200, ip_rules} = ok!.(Routes.get_ip_rules(a, alice), "GET /admin/ip-rules")
    {200, put_back} = ok!.(Routes.put_ip_rules(a, alice, ip_rules), "PUT /admin/ip-rules")
    {delete, _} = ok!.(Routes.delete_route(a, alice, id), "DELETE route")
    after_delete = error!.(Routes.get_route(a, alice, id), "GET the deleted route")
    bad_id = error!.(Routes.get_route(a, alice, "Bad_ID"), "GET Bad_ID")

    checks = [
      {route["tenant_id"] == tenant, "the route read back as #{inspect(route)}"},
      {put_back == ip_rules, "the IP rules put back answered #{inspect(put_back)}"},
      {bad_id.status == nil, "Bad_ID was sent: #{inspect(bad_id)}"}
    ]

    case Enum.find(checks, fn {ok?, _why} -> not ok? end) do
      nil ->
        {:ok,
         health: health["status"],
         replace: replace,
         get: get,
         update_enabled: updated["enabled"],
         list_has: list_has,
         tenant_list: length(tenant_routes),
         test: dry_run["decision"],
         reason: dry_run["reason"],
         ip_rules_default: ip_rules["default"],
         delete: delete,
         after_delete: after_delete.kind,
         bad_id: bad_id.kind}

      {false, why} ->
        {:error, why}
    end
  after
    Drill.routes(:a, :alice, :delete, "/admin/routes/#{id}")
  end
end
