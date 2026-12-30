defmodule AnkusaConsole.Api.Routes do
  @moduledoc """
  Every operation of a node's route-management API (`routes.admin.port`,
  4003) the console calls: one function each, named for the OpenAPI
  `operationId` in snake case (`get_routes_health` is `getHealth` on this
  listener).

  Each takes the node, the credential, the path parameters, then the body (a
  write) or the query parameters (a list), then `opts` for
  `AnkusaConsole.Api.request/6` (`:request_id`, `:timeout_ms`), and returns
  its `result`. Requests go to the node's scheme and host with its
  `routes_port`; a node whose routes port is not known yet is not asked
  (`:unreachable`, `reason: :no_routes_port`). The method and path of each
  come from one table, `operations/0`, which the contract test holds against
  the OpenAPI document.

  A route is always written with `replace_route/5` under an id the console
  chose, never `POST /admin/routes`: a `PUT` repeated on every node is the
  same route everywhere. Of the tenant surface only `list_tenant_routes/5` is
  called.

  A route id that is not `^[a-z0-9](?:[a-z0-9_-]{0,62}[a-z0-9])?$` and a
  tenant that is not `[A-Za-z0-9_-]{1,64}` are refused without a request, as
  `{:error, %Api.Error{kind: :invalid}}` with no `status`, in the node's own
  words.
  """

  alias AnkusaConsole.{Api, Credential}
  alias AnkusaConsole.Api.Error

  @operations [
    get_routes_health: {:get, "/health"},
    list_routes: {:get, "/admin/routes"},
    get_route: {:get, "/admin/routes/{id}"},
    replace_route: {:put, "/admin/routes/{id}"},
    update_route: {:patch, "/admin/routes/{id}"},
    delete_route: {:delete, "/admin/routes/{id}"},
    list_tenant_routes: {:get, "/v1/tenants/{tenant}/routes"},
    get_ip_rules: {:get, "/admin/ip-rules"},
    put_ip_rules: {:put, "/admin/ip-rules"},
    test_route: {:post, "/admin/routes/test"}
  ]

  # The node's own rule and words for a route id
  # (`packages/ankusa/lib/ankusa/routes/route.ex`).
  @route_id ~r/\A[a-z0-9](?:[a-z0-9_-]{0,62}[a-z0-9])?\z/
  @route_id_message "must be a lowercase slug of at most 64 characters"

  @type node_ref :: Api.node_ref()
  @type params :: map() | keyword()

  @doc "Every operation as `{name, method, path_template}`."
  @spec operations() :: [{atom(), Api.method(), String.t()}]
  def operations, do: for({name, {method, path}} <- @operations, do: {name, method, path})

  @doc "`GET /health` on the routes listener: `status` and the node's route count."
  @spec get_routes_health(node_ref(), Credential.t(), keyword()) :: Api.result()
  def get_routes_health(node, cred, opts \\ []),
    do: call(node, cred, :get_routes_health, %{}, opts)

  @doc """
  `GET /admin/routes`: a page of routes in id order (`limit`, `cursor`,
  `enabled`), and the `next_cursor`.
  """
  @spec list_routes(node_ref(), Credential.t(), params(), keyword()) :: Api.result()
  def list_routes(node, cred, params \\ [], opts \\ []),
    do: call(node, cred, :list_routes, %{}, [query: params] ++ opts)

  @doc "`GET /admin/routes/{id}`."
  @spec get_route(node_ref(), Credential.t(), String.t(), keyword()) :: Api.result()
  def get_route(node, cred, id, opts \\ []), do: route_call(node, cred, :get_route, id, opts)

  @doc "`PUT /admin/routes/{id}`: create or replace the route under this id."
  @spec replace_route(node_ref(), Credential.t(), String.t(), map(), keyword()) ::
          Api.result()
  def replace_route(node, cred, id, body, opts \\ []),
    do: route_call(node, cred, :replace_route, id, [json: body] ++ opts)

  @doc "`PATCH /admin/routes/{id}`: change some fields of the route (`enabled`)."
  @spec update_route(node_ref(), Credential.t(), String.t(), map(), keyword()) ::
          Api.result()
  def update_route(node, cred, id, body, opts \\ []),
    do: route_call(node, cred, :update_route, id, [json: body] ++ opts)

  @doc "`DELETE /admin/routes/{id}`."
  @spec delete_route(node_ref(), Credential.t(), String.t(), keyword()) :: Api.result()
  def delete_route(node, cred, id, opts \\ []),
    do: route_call(node, cred, :delete_route, id, opts)

  @doc "`GET /v1/tenants/{tenant}/routes`: a page of the routes that tenant owns."
  @spec list_tenant_routes(node_ref(), Credential.t(), String.t(), params(), keyword()) ::
          Api.result()
  def list_tenant_routes(node, cred, tenant, params \\ [], opts \\ []) do
    if Api.identity?(tenant),
      do: call(node, cred, :list_tenant_routes, %{"tenant" => tenant}, [query: params] ++ opts),
      else: {:error, Api.invalid_identity("invalid_tenant", "tenant", tenant)}
  end

  @doc "`GET /admin/ip-rules`: the global `default` and the ordered `rules`."
  @spec get_ip_rules(node_ref(), Credential.t(), keyword()) :: Api.result()
  def get_ip_rules(node, cred, opts \\ []), do: call(node, cred, :get_ip_rules, %{}, opts)

  @doc "`PUT /admin/ip-rules`: replace the global rules whole (`default` and `rules`)."
  @spec put_ip_rules(node_ref(), Credential.t(), map(), keyword()) :: Api.result()
  def put_ip_rules(node, cred, body, opts \\ []),
    do: call(node, cred, :put_ip_rules, %{}, [json: body] ++ opts)

  @doc """
  `POST /admin/routes/test`: what the node would do with a request
  (`method`, `path`, `ip`): the `decision`, its `reason`, the `route_id` and
  the `ip_rule` that decided.
  """
  @spec test_route(node_ref(), Credential.t(), map(), keyword()) :: Api.result()
  def test_route(node, cred, body, opts \\ []),
    do: call(node, cred, :test_route, %{}, [json: body] ++ opts)

  # ── sending ─────────────────────────────────────────────────────────────────

  defp route_call(node, cred, name, id, opts) do
    if is_binary(id) and Regex.match?(@route_id, id),
      do: call(node, cred, name, %{"id" => id}, opts),
      else: {:error, %{Error.invalid("invalid_route", @route_id_message) | field: "id"}}
  end

  defp call(node, cred, name, path_params, opts) do
    {method, template} = Keyword.fetch!(@operations, name)
    Api.request(node, :routes, cred, method, Api.path(template, path_params), opts)
  end
end
