defmodule AnkusaConsole.Api.Admin do
  @moduledoc """
  Every operation of a node's operator API (`admin.port`, 4002) the console
  calls: one function each, named for the OpenAPI `operationId` in snake case.

  Each takes the node, the credential, the path parameters, then the body (a
  write) or the query parameters (a list), then `opts` for
  `AnkusaConsole.Api.request/6` (`:request_id`, `:timeout_ms`), and returns
  its `result`. The method and path of each come from one table,
  `operations/0`, which the contract test holds against the OpenAPI document;
  the five source operations are served by the node but not in that document.

  A tenant or source name that is not `[A-Za-z0-9_-]{1,64}` and a replay id
  that is not a lowercase UUID are refused without a request, as
  `{:error, %Api.Error{kind: :invalid}}` with no `status`.
  """

  alias AnkusaConsole.{Api, Credential, UUID}
  alias AnkusaConsole.Api.Error

  @operations [
    get_health: {:get, "/health"},
    get_ready: {:get, "/ready"},
    get_metrics: {:get, "/metrics"},
    get_config: {:get, "/v1/config"},
    get_wal: {:get, "/v1/wal"},
    list_dead_letters: {:get, "/v1/dlq"},
    create_replay: {:post, "/v1/replays"},
    list_replays: {:get, "/v1/replays"},
    get_replay: {:get, "/v1/replays/{id}"},
    update_replay: {:patch, "/v1/replays/{id}"},
    list_quarantined: {:get, "/v1/quarantine"},
    purge_quarantined: {:delete, "/v1/quarantine"},
    list_audit: {:get, "/v1/audit"},
    list_rate_limits: {:get, "/v1/rate-limits"},
    get_tenant_rate_limit: {:get, "/v1/tenants/{tenant}/rate-limit"},
    put_tenant_rate_limit: {:put, "/v1/tenants/{tenant}/rate-limit"},
    delete_tenant_rate_limit: {:delete, "/v1/tenants/{tenant}/rate-limit"},
    reset_tenant_quota: {:post, "/v1/tenants/{tenant}/quota/reset"},
    get_tenant_usage: {:get, "/v1/tenants/{tenant}/usage"},
    suspend_tenant: {:put, "/v1/tenants/{tenant}/suspension"},
    resume_tenant: {:delete, "/v1/tenants/{tenant}/suspension"},
    list_sources: {:get, "/v1/tenants/{tenant}/sources"},
    create_source: {:post, "/v1/tenants/{tenant}/sources"},
    get_source: {:get, "/v1/tenants/{tenant}/sources/{name}"},
    update_source: {:put, "/v1/tenants/{tenant}/sources/{name}"},
    delete_source: {:delete, "/v1/tenants/{tenant}/sources/{name}"}
  ]

  @type node_ref :: Api.node_ref()
  @type params :: map() | keyword()

  @doc "Every operation as `{name, method, path_template}`, in the document's order."
  @spec operations() :: [{atom(), Api.method(), String.t()}]
  def operations, do: for({name, {method, path}} <- @operations, do: {name, method, path})

  # ── the node ────────────────────────────────────────────────────────────────

  @doc "`GET /health`: the node's version, roles and instance."
  @spec get_health(node_ref(), Credential.t(), keyword()) :: Api.result()
  def get_health(node, cred, opts \\ []), do: call(node, cred, :get_health, %{}, opts)

  @doc """
  `GET /ready`. A `503` whose body carries `status` is the node's readiness
  report, not a failure: it is `{:ok, %{status: 503, body: body}}`.
  """
  @spec get_ready(node_ref(), Credential.t(), keyword()) :: Api.result()
  def get_ready(node, cred, opts \\ []) do
    case call(node, cred, :get_ready, %{}, opts) do
      {:error, %Error{status: 503, body: %{"status" => _} = body}} ->
        {:ok, %{status: 503, body: body}}

      other ->
        other
    end
  end

  @doc "`GET /metrics`: the Prometheus text, as a binary."
  @spec get_metrics(node_ref(), Credential.t(), keyword()) :: Api.result()
  def get_metrics(node, cred, opts \\ []),
    do: call(node, cred, :get_metrics, %{}, Keyword.put(opts, :raw, true))

  @doc "`GET /v1/config`: the node's config, redacted."
  @spec get_config(node_ref(), Credential.t(), keyword()) :: Api.result()
  def get_config(node, cred, opts \\ []), do: call(node, cred, :get_config, %{}, opts)

  @doc "`GET /v1/wal`: the node's queue."
  @spec get_wal(node_ref(), Credential.t(), keyword()) :: Api.result()
  def get_wal(node, cred, opts \\ []), do: call(node, cred, :get_wal, %{}, opts)

  # ── dead letters, replays, the pen, the audit trail ────────────────────────

  @doc "`GET /v1/dlq`: a page of dead letters."
  @spec list_dead_letters(node_ref(), Credential.t(), params(), keyword()) :: Api.result()
  def list_dead_letters(node, cred, params \\ [], opts \\ []),
    do: list(node, cred, :list_dead_letters, params, opts)

  @doc "`POST /v1/replays`: start a replay job (`202`), or find the same one (`200`)."
  @spec create_replay(node_ref(), Credential.t(), map(), keyword()) :: Api.result()
  def create_replay(node, cred, body, opts \\ []),
    do: call(node, cred, :create_replay, %{}, [json: body] ++ opts)

  @doc "`GET /v1/replays`: the node's replay jobs."
  @spec list_replays(node_ref(), Credential.t(), params(), keyword()) :: Api.result()
  def list_replays(node, cred, params \\ [], opts \\ []),
    do: list(node, cred, :list_replays, params, opts)

  @doc "`GET /v1/replays/{id}`."
  @spec get_replay(node_ref(), Credential.t(), String.t(), keyword()) :: Api.result()
  def get_replay(node, cred, id, opts \\ []),
    do: with_replay_id(id, fn -> call(node, cred, :get_replay, %{"id" => id}, opts) end)

  @doc "`PATCH /v1/replays/{id}`: pause, resume or cancel a job, or change its rate."
  @spec update_replay(node_ref(), Credential.t(), String.t(), map(), keyword()) ::
          Api.result()
  def update_replay(node, cred, id, body, opts \\ []) do
    with_replay_id(id, fn ->
      call(node, cred, :update_replay, %{"id" => id}, [json: body] ++ opts)
    end)
  end

  @doc "`GET /v1/quarantine`: what the pen holds."
  @spec list_quarantined(node_ref(), Credential.t(), params(), keyword()) :: Api.result()
  def list_quarantined(node, cred, params \\ [], opts \\ []),
    do: list(node, cred, :list_quarantined, params, opts)

  @doc "`DELETE /v1/quarantine`: purge the pen by the filter in `params`."
  @spec purge_quarantined(node_ref(), Credential.t(), params(), keyword()) :: Api.result()
  def purge_quarantined(node, cred, params \\ [], opts \\ []),
    do: list(node, cred, :purge_quarantined, params, opts)

  @doc "`GET /v1/audit`: a page of the audit trail, newest first."
  @spec list_audit(node_ref(), Credential.t(), params(), keyword()) :: Api.result()
  def list_audit(node, cred, params \\ [], opts \\ []),
    do: list(node, cred, :list_audit, params, opts)

  # ── tenants ─────────────────────────────────────────────────────────────────

  @doc "`GET /v1/rate-limits`: the default limit and a page of overrides."
  @spec list_rate_limits(node_ref(), Credential.t(), params(), keyword()) :: Api.result()
  def list_rate_limits(node, cred, params \\ [], opts \\ []),
    do: list(node, cred, :list_rate_limits, params, opts)

  @doc "`GET /v1/tenants/{tenant}/rate-limit`: the limit in force and where it comes from."
  @spec get_tenant_rate_limit(node_ref(), Credential.t(), String.t(), keyword()) ::
          Api.result()
  def get_tenant_rate_limit(node, cred, tenant, opts \\ []),
    do: tenant_call(node, cred, :get_tenant_rate_limit, tenant, opts)

  @doc "`PUT /v1/tenants/{tenant}/rate-limit`: set the tenant's override."
  @spec put_tenant_rate_limit(node_ref(), Credential.t(), String.t(), map(), keyword()) ::
          Api.result()
  def put_tenant_rate_limit(node, cred, tenant, body, opts \\ []),
    do: tenant_call(node, cred, :put_tenant_rate_limit, tenant, [json: body] ++ opts)

  @doc "`DELETE /v1/tenants/{tenant}/rate-limit`: remove the tenant's override."
  @spec delete_tenant_rate_limit(node_ref(), Credential.t(), String.t(), keyword()) ::
          Api.result()
  def delete_tenant_rate_limit(node, cred, tenant, opts \\ []),
    do: tenant_call(node, cred, :delete_tenant_rate_limit, tenant, opts)

  @doc "`POST /v1/tenants/{tenant}/quota/reset`: clear the count of the quota's window."
  @spec reset_tenant_quota(node_ref(), Credential.t(), String.t(), keyword()) :: Api.result()
  def reset_tenant_quota(node, cred, tenant, opts \\ []),
    do: tenant_call(node, cred, :reset_tenant_quota, tenant, opts)

  @doc "`GET /v1/tenants/{tenant}/usage`: where the tenant stands on this node."
  @spec get_tenant_usage(node_ref(), Credential.t(), String.t(), keyword()) :: Api.result()
  def get_tenant_usage(node, cred, tenant, opts \\ []),
    do: tenant_call(node, cred, :get_tenant_usage, tenant, opts)

  @doc "`PUT /v1/tenants/{tenant}/suspension`: suspend the tenant (`mode`, `reason`)."
  @spec suspend_tenant(node_ref(), Credential.t(), String.t(), map(), keyword()) ::
          Api.result()
  def suspend_tenant(node, cred, tenant, body, opts \\ []),
    do: tenant_call(node, cred, :suspend_tenant, tenant, [json: body] ++ opts)

  @doc "`DELETE /v1/tenants/{tenant}/suspension`: resume the tenant."
  @spec resume_tenant(node_ref(), Credential.t(), String.t(), keyword()) :: Api.result()
  def resume_tenant(node, cred, tenant, opts \\ []),
    do: tenant_call(node, cred, :resume_tenant, tenant, opts)

  # ── sources ─────────────────────────────────────────────────────────────────

  @doc "`GET /v1/tenants/{tenant}/sources`: the tenant's API-managed sources, redacted."
  @spec list_sources(node_ref(), Credential.t(), String.t(), keyword()) :: Api.result()
  def list_sources(node, cred, tenant, opts \\ []),
    do: tenant_call(node, cred, :list_sources, tenant, opts)

  @doc "`POST /v1/tenants/{tenant}/sources`: create a source; the body carries its `name`."
  @spec create_source(node_ref(), Credential.t(), String.t(), map(), keyword()) ::
          Api.result()
  def create_source(node, cred, tenant, body, opts \\ []),
    do: tenant_call(node, cred, :create_source, tenant, [json: body] ++ opts)

  @doc "`GET /v1/tenants/{tenant}/sources/{name}`."
  @spec get_source(node_ref(), Credential.t(), String.t(), String.t(), keyword()) ::
          Api.result()
  def get_source(node, cred, tenant, name, opts \\ []),
    do: source_call(node, cred, :get_source, tenant, name, opts)

  @doc "`PUT /v1/tenants/{tenant}/sources/{name}`: replace the source's spec."
  @spec update_source(node_ref(), Credential.t(), String.t(), String.t(), map(), keyword()) ::
          Api.result()
  def update_source(node, cred, tenant, name, body, opts \\ []),
    do: source_call(node, cred, :update_source, tenant, name, [json: body] ++ opts)

  @doc """
  `DELETE /v1/tenants/{tenant}/sources/{name}`. `deliveries: :dead_letter`
  dead-letters the source's pending deliveries first, instead of the node
  refusing with `409 source_has_deliveries`.
  """
  @spec delete_source(node_ref(), Credential.t(), String.t(), String.t(), keyword()) ::
          Api.result()
  def delete_source(node, cred, tenant, name, opts \\ []) do
    {deliveries, opts} = Keyword.pop(opts, :deliveries)
    query = if deliveries == :dead_letter, do: [query: [deliveries: "dead_letter"]], else: []
    source_call(node, cred, :delete_source, tenant, name, query ++ opts)
  end

  # ── sending ─────────────────────────────────────────────────────────────────

  defp list(node, cred, name, params, opts),
    do: call(node, cred, name, %{}, [query: params] ++ opts)

  defp tenant_call(node, cred, name, tenant, opts) do
    if Api.identity?(tenant),
      do: call(node, cred, name, %{"tenant" => tenant}, opts),
      else: {:error, invalid_identity("invalid_tenant", "tenant", tenant)}
  end

  defp source_call(node, cred, name, tenant, source, opts) do
    cond do
      not Api.identity?(tenant) ->
        {:error, invalid_identity("invalid_tenant", "tenant", tenant)}

      not Api.identity?(source) ->
        {:error, invalid_identity("invalid_source", "name", source)}

      true ->
        call(node, cred, name, %{"tenant" => tenant, "name" => source}, opts)
    end
  end

  # The node's own words for the same refusal.
  defp invalid_identity(code, what, value),
    do: Error.invalid(code, "#{what} #{inspect(value)} must match [A-Za-z0-9_-]{1,64}")

  defp with_replay_id(id, fun) do
    if UUID.valid?(id),
      do: fun.(),
      else: {:error, Error.invalid("invalid_request", "replay id must be a lowercase UUID")}
  end

  defp call(node, cred, name, path_params, opts) do
    {method, template} = Keyword.fetch!(@operations, name)

    path =
      Regex.replace(~r/\{(\w+)\}/, template, fn _whole, key -> Map.fetch!(path_params, key) end)

    Api.request(node, :admin, cred, method, path, opts)
  end
end
