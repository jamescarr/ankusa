# RTE-2: a route written to every node. A route for a path no route admitted
# (`/webhooks/<a new tenant>/plain`, a config-file source no seed route
# names) is made from the editor's form and takes a hook on both nodes, which
# answered 404 before. A second enabled route for the same path and method is
# refused with the first one's id, and a path the nodes cannot read is refused
# at its field; a token without routes:write writes nothing. Disabling the
# route makes both nodes answer 404 again. A route put on node a alone through
# its API is made node b's with apply_from. Deleting the route removes it from
# both; a second delete changes nothing. Every route the case made is deleted
# whatever happens.

fn ->
  alias AnkusaConsole.{Credential, Fleet}
  alias AnkusaConsole.Api
  alias AnkusaConsole.Fleet.Facts
  alias AnkusaConsole.Routes.Changes

  alice = Credential.operator(Drill.token(:alice))
  bob = Credential.operator(Drill.token(:bob))
  tenant = Drill.fresh("rw")
  id = Changes.new_id()
  second = Changes.new_id()
  bad = Changes.new_id()
  only_a = Drill.fresh("rw")
  made = [id, second, bad, only_a]

  hooks = fn -> Enum.map(Drill.nodes(), &Drill.post_hook(&1, tenant, "plain", %{n: 1}).status) end

  until = fn wanted ->
    try do
      Drill.eventually(fn -> hooks.() == wanted end, 5_000)
    rescue
      _ -> :ok
    end

    hooks.()
  end

  on = fn node_id, route_id -> Api.Routes.get_route(Fleet.node(node_id), alice, route_id) end
  results = fn result -> result.outcomes |> Enum.map(& &1.result) |> Enum.uniq() end

  Drill.eventually(
    fn ->
      Fleet.statuses() == %{"a" => :healthy, "b" => :healthy} and
        Enum.all?(~w(a b), &match?(%{facts: %Facts{}}, Fleet.snapshot(&1)))
    end,
    30_000
  )

  try do
    prefill = %{"tenant" => tenant, "source_id" => "plain", "path" => "/webhooks/#{tenant}/plain"}
    {:ok, definition} = Changes.validate(Changes.params(nil, prefill))

    hook_before = hooks.()
    put = Changes.put(alice, id, definition)
    hook = until.([201, 201])

    duplicate = Changes.put(alice, second, definition)
    duplicate_codes = duplicate.outcomes |> Enum.map(& &1.error.code) |> Enum.uniq()
    conflicting = duplicate.outcomes |> Enum.map(& &1.error.conflicting_id) |> Enum.uniq()
    second_held = Enum.map(~w(a b), &match?({:ok, _}, on.(&1, second)))

    invalid = Changes.put(alice, bad, %{definition | "path" => "/webhooks/#{tenant}/../x"})
    invalid_fields = invalid.outcomes |> Enum.map(& &1.error.field) |> Enum.uniq()

    denied = Changes.put(bob, id, %{definition | "methods" => ["PUT"]})

    denied_errors =
      denied.outcomes |> Enum.map(&"#{&1.error.kind}:#{&1.error.scope}") |> Enum.uniq()

    disable = Changes.set_enabled(alice, id, false)

    enabled =
      Enum.map(~w(a b), fn node_id ->
        {:ok, %{body: route}} = on.(node_id, id)
        route["enabled"]
      end)

    hook_disabled = until.([404, 404])

    %{status: 200} =
      Drill.routes(:a, :alice, :put, "/admin/routes/#{only_a}",
        json: %{tenant_id: tenant, path: "/webhooks/#{only_a}", methods: ["PUT"]}
      )

    {:ok, from_a} = Changes.apply_from(alice, only_a, "a")

    only_a_definitions =
      Enum.map(~w(a b), fn node_id ->
        case on.(node_id, only_a) do
          {:ok, %{body: route}} -> AnkusaConsole.Routes.definition(route)
          other -> other
        end
      end)

    delete = Changes.delete(alice, id)

    after_delete =
      Enum.map(~w(a b), fn node_id ->
        case on.(node_id, id) do
          {:error, %{kind: kind}} -> kind
          {:ok, _} -> :found
        end
      end)

    again = Changes.delete(alice, id)

    checks = [
      {conflicting == [id], "the duplicate named #{inspect(conflicting)}, not #{id}"},
      {second_held == [false, false], "the refused duplicate is held: #{inspect(second_held)}"},
      {denied.status == :failed and denied_errors == ["forbidden:routes:write"],
       "bob's write: #{inspect(denied.status)} #{inspect(denied_errors)}"},
      {Enum.map(from_a.outcomes, & &1.node_id) == ["b"],
       "apply_from a wrote to #{inspect(Enum.map(from_a.outcomes, & &1.node_id))}"},
      {match?([%{"methods" => ["PUT"]} = same, same], only_a_definitions),
       "after apply_from the nodes hold #{inspect(only_a_definitions)}"}
    ]

    case Enum.find(checks, fn {ok?, _why} -> not ok? end) do
      nil ->
        {:ok,
         hook_before: hook_before,
         put: put.status,
         hook: hook,
         disable: disable.status,
         enabled: enabled,
         hook_disabled: hook_disabled,
         duplicate: duplicate_codes,
         conflicting_id: if(conflicting == [id], do: "present", else: "missing"),
         invalid_field: invalid_fields,
         apply_from_a: from_a.status,
         delete: delete.status,
         after: after_delete,
         delete_again: results.(again)}

      {false, why} ->
        {:error, why}
    end
  after
    for node <- Drill.nodes(),
        route_id <- made,
        do: Drill.routes(node, :alice, :delete, "/admin/routes/#{route_id}")
  end
end
