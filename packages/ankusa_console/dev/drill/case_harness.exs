# DRL-1: the drill's own helpers against the fleet. Both nodes answer
# `/health` with every role, and node a's config, as the service token reads
# it, says limits are per node, routes are enabled and sources are kept on the
# node's disk.

fn ->
  health =
    for node <- Drill.nodes() do
      response = Drill.admin(node, :service, :get, "/health")
      roles = if is_map(response.body), do: Enum.sort(response.body["roles"] || []), else: []
      {node, response.status, roles}
    end

  statuses = for {_node, status, _roles} <- health, do: status
  {:a, _status, roles_a} = List.keyfind(health, :a, 0)

  config = Drill.admin(:a, :service, :get, "/v1/config")
  body = if is_map(config.body), do: config.body, else: %{}
  overrides = get_in(body, ["rate_limits", "overrides"])
  routes_enabled = get_in(body, ["routes", "enabled"])
  source_store = get_in(body, ["source_store", "module"])

  roles = ["dispatch", "edge", "storage"]

  checks = [
    {Enum.all?(statuses, &(&1 == 200)), "GET /health answered #{inspect(statuses)}"},
    {Enum.all?(health, fn {_node, _status, r} -> r == roles end),
     "the nodes' roles are #{inspect(for {n, _s, r} <- health, do: {n, r})}, not #{inspect(roles)}"},
    {config.status == 200,
     "GET /v1/config on a answered #{config.status} #{inspect(config.body)}"},
    {overrides == "node", "rate_limits.overrides on a is #{inspect(overrides)}, not node"},
    {routes_enabled == true, "routes.enabled on a is #{inspect(routes_enabled)}"},
    {source_store == "Ankusa.SourceStore.Persistent",
     "source_store.module on a is #{inspect(source_store)}"}
  ]

  case Enum.find(checks, fn {ok?, _why} -> not ok? end) do
    nil ->
      {:ok,
       nodes: length(health),
       health: statuses,
       roles_a: roles_a,
       overrides: overrides,
       routes_enabled: routes_enabled,
       source_store: source_store}

    {false, why} ->
      {:error, why}
  end
end
