defmodule Ankusa.Routes do
  @moduledoc """
  Route management: the allowlist guard's decisions, the CRUD over route
  definitions, and the boot validation for `config.routes`.

  This is the only module the guard and the admin API call. It owns the rules
  the stores can't know about — whether two enabled routes collide, which reason
  a rejection carries, what the dry run reports — and leaves the stores to hold
  definitions and the cache to remember decisions.

  ## Off by default, deny by default

  `enabled?: false` is the historical behaviour: every `POST` is captured. With
  routes on, a request is captured only if it passes the IP rules and matches an
  enabled route; everything else is rejected **before** the store is touched, so a
  rejected request never becomes a record, a dispatch, or a delivery.

  ## Decision order

    1. **Global IP rules.** Cheap bitmask scans, no route lookup, so a denied
       sender costs nothing else.
    2. **Route matching**, via `Ankusa.Routes.Cache` (keyed by the snapshot's
       epoch) and, on a miss, the compiled pattern list.
    3. **The route's own IP rules**, if it declares any: they *replace* the
       global list for that route, and deny when none of them matches. A global
       deny has already won by then.

  A route declares rules so a provider can be pinned to its published ranges
  while a global ban list still applies to everything — see
  `docs/configuration.md`.

  ## Tenants

  A route is owned by a tenant (`Ankusa.Routes.Route`) and its id is unique
  across all of them. The write and read functions take a `tenant:` option for
  a caller acting for one tenant (the tenant-scoped API): a route another tenant
  owns is then `{:error, :not_found}` to it, an id or path that another tenant
  holds is a conflict that does not name the holder (`{:conflict, nil}`), and
  the tenant in the body, if any, must be that tenant. Without the option the
  caller is the operator and sees every tenant's routes.
  """

  require Logger

  alias Ankusa.Audit
  alias Ankusa.Audit.Context
  alias Ankusa.Lifecycle
  alias Ankusa.Net
  alias Ankusa.Routes.{Cache, Matcher, Route, Snapshot, Store}

  @type decision :: {:ok, String.t()} | {:reject, :no_route | :method | :ip_denied}

  @type reason :: :matched | :no_route | :method | :ip_denied

  @default_limit 100
  @max_limit 200

  # A write validates against one snapshot, and the store applies it only if the
  # table is still at that snapshot's version; losing that race means re-reading
  # and re-validating. Every loss means another writer made progress, so the
  # bound only has to outlast the number of concurrent writers.
  @max_attempts 25

  @doc "Are routes enforced on this instance?"
  @spec enabled?(atom()) :: boolean()
  def enabled?(instance), do: Ankusa.config(instance).routes.enabled

  @doc """
  The route table's `:meta` row (`Ankusa.Routes.Snapshot`: generation,
  version, epoch, IP rules, trusted proxies, count), or `nil` when no store has
  published one.

  The guard treats `nil` as a rejection: routes are enabled, so a table that
  isn't loaded means "nothing is allowed", not "everything is".
  """
  @spec meta(atom()) :: Snapshot.meta() | nil
  def meta(instance), do: Snapshot.meta(instance)

  @doc """
  Decide a request against the IP rules and the route table; `segments` are
  already-normalized path segments (`Ankusa.Routes.Matcher.normalize/2`).
  """
  @spec authorize(atom(), String.t(), [String.t()], Net.ip()) :: decision()
  def authorize(instance, method, segments, ip) do
    %{decision: decision} = evaluate(instance, method, segments, ip)
    decision
  end

  @doc """
  `authorize/4` for a raw request, normalizing the path first and reporting
  whether route matching came from the cache — how the guard makes a cache hit
  observable in telemetry.
  """
  @spec authorize_path(atom(), String.t(), [String.t()], String.t(), Net.ip()) ::
          {decision(), boolean()}
  def authorize_path(instance, method, path_info, request_path, ip) do
    case capture(instance, method, path_info, request_path, ip) do
      {{:ok, %Route{id: id}}, cached} -> {{:ok, id}, cached}
      {{:reject, _reason} = rejected, cached} -> {rejected, cached}
    end
  end

  @doc """
  `authorize_path/5`, answering with the matched route itself rather than its
  id: the guard hands it to ingest, which holds the route's tenant and source
  binding against what the resolver says (`Ankusa.Edge.Ingest.lookup/3`). The
  route is the one the decision already read, so this costs nothing extra.
  """
  @spec capture(atom(), String.t(), [String.t()], String.t(), Net.ip()) ::
          {{:ok, Route.t()} | {:reject, :no_route | :method | :ip_denied}, boolean()}
  def capture(instance, method, path_info, request_path, ip),
    do: capture(instance, meta(instance), method, path_info, request_path, ip)

  @doc """
  `capture/5` against a route table the caller already read (`meta/1`), so the
  guard, which needs the table's trusted proxies to find the client address, does
  not copy it out of ETS a second time.
  """
  @spec capture(
          atom(),
          Snapshot.meta() | nil,
          String.t(),
          [String.t()],
          String.t(),
          Net.ip()
        ) ::
          {{:ok, Route.t()} | {:reject, :no_route | :method | :ip_denied}, boolean()}
  def capture(instance, table, method, path_info, request_path, ip) do
    case Matcher.normalize(path_info, request_path) do
      :error ->
        {{:reject, :no_route}, false}

      {:ok, segments} ->
        case evaluate_table(instance, table, method, segments, ip, true) do
          %{decision: {:ok, _id}, route: %Route{} = route, cached: cached} ->
            {{:ok, route}, cached}

          %{decision: {:reject, _reason} = rejected, cached: cached} ->
            {rejected, cached}
        end
    end
  end

  @doc """
  Explain what would happen to a request, without touching the decision cache
  and without capturing anything: the answer to "why was my webhook rejected".

  The request is `%{"method" =>, "path" =>, "ip" =>}`. The result names the
  decision, the reason, the route that matched (if any), and the IP rule that
  produced an IP decision, with the scope it came from.
  """
  @spec dry_run(atom(), map()) ::
          {:ok, map()} | {:error, {:invalid, String.t(), String.t()}}
  def dry_run(instance, request) when is_map(request) do
    with {:ok, method} <- method(request),
         {:ok, segments} <- request_path(request),
         {:ok, ip} <- request_ip(request) do
      do_dry_run(instance, method, segments, ip)
    end
  end

  def dry_run(_instance, _request), do: {:error, {:invalid, "request", "must be a JSON object"}}

  # ── listing and CRUD ────────────────────────────────────────────────────────

  @doc """
  List routes, id ascending, with cursor pagination.

  `cursor` is the last id of the previous page (ids are opaque slugs, so
  "greater than" is a total order over them). `limit` is clamped to `1..200` and
  `next_cursor` is only set when there is another page. `tenant:` lists one
  tenant's routes, by walking that tenant's index rather than the table.
  """
  @spec list(atom(), keyword()) ::
          {:ok, %{routes: [Route.t()], next_cursor: String.t() | nil}}
  def list(instance, opts \\ []) do
    enabled = Keyword.get(opts, :enabled)
    cursor = Keyword.get(opts, :cursor)
    limit = clamp_limit(Keyword.get(opts, :limit, @default_limit))

    routes =
      instance
      |> meta()
      |> candidates(instance, Keyword.get(opts, :tenant), cursor)
      |> Stream.filter(&(is_nil(enabled) or &1.enabled == enabled))
      |> Enum.take(limit + 1)

    page = Enum.take(routes, limit)

    # `clamp_limit/1` guarantees `limit >= 1`, so a non-empty page here is
    # non-nil: `length(routes) > limit` means there is another page.
    next_cursor = if length(routes) > limit, do: List.last(page).id

    {:ok, %{routes: page, next_cursor: next_cursor}}
  end

  defp candidates(nil, _instance, _tenant, _cursor), do: []

  defp candidates(meta, instance, nil, cursor),
    do: Snapshot.routes_after(instance, meta, cursor)

  defp candidates(meta, instance, tenant, cursor),
    do: Snapshot.tenant_routes(instance, meta, tenant, cursor)

  @doc "Fetch one route definition (`tenant:`: only if that tenant owns it)."
  @spec get(atom(), String.t(), keyword()) :: {:ok, Route.t()} | {:error, :not_found}
  def get(instance, id, opts \\ []) do
    case meta(instance) do
      nil -> {:error, :not_found}
      meta -> instance |> fetch(meta, id) |> owned_by(Keyword.get(opts, :tenant))
    end
  end

  @doc """
  Create a route.

  The id must be free, and an enabled route must not share a path with another
  enabled route serving one of the same methods — the two would both match, and
  "which one wins" would be an implementation detail. Disabled routes are free to
  collide: they capture nothing.

  Every write here is audited (`Ankusa.Audit`): the route store is pluggable (ETS,
  or Redis shared by a fleet), so the audit row cannot share a batch with the
  change. It is written first, pending, and finished with the outcome. Options:
  `audit:`, the `Ankusa.Audit.Context` of the change.
  """
  @spec create(atom(), term(), keyword()) ::
          {:ok, Route.t()}
          | {:error, {:invalid, String.t(), String.t()}}
          | {:error, {:conflict, String.t() | nil}}
          | {:error, :too_many_routes | :store_unavailable}
  def create(instance, attrs, opts \\ []) do
    tenant = Keyword.get(opts, :tenant)

    with {:ok, attrs} <- scoped_attrs(attrs, tenant),
         {:ok, route} <- Route.from_attrs(attrs) do
      audited(instance, opts, fn ->
        with {:ok, meta} <- writable_meta(instance),
             :ok <- unique_id(instance, meta, route, tenant),
             :ok <- no_conflict(instance, meta, route, tenant) do
          {:ok,
           plan(instance, "route.create", nil, route, route, fn ->
             Store.insert(instance, route, meta.version)
           end)}
        end
      end)
    end
  end

  @doc """
  Replace a route wholesale, addressed by `id` (`PUT` semantics, idempotent).

  A `PUT` for an id that does not exist yet creates it, so the cap applies; one
  for an existing id keeps its `inserted_at`. Audited like `create/3`.
  """
  @spec replace(atom(), String.t(), term(), keyword()) ::
          {:ok, Route.t()}
          | {:error, {:invalid, String.t(), String.t()}}
          | {:error, {:conflict, String.t() | nil}}
          | {:error, :too_many_routes | :store_unavailable}
  def replace(instance, id, attrs, opts \\ []) do
    tenant = Keyword.get(opts, :tenant)

    with {:ok, attrs} <- scoped_attrs(attrs, tenant),
         {:ok, route} <- Route.from_attrs(attrs, id: id) do
      audited(instance, opts, fn ->
        with {:ok, meta} <- writable_meta(instance),
             :ok <- no_conflict(instance, meta, route, tenant) do
          case Snapshot.fetch(instance, meta, id) do
            # Another tenant's id is not this caller's to replace, and the
            # answer does not say whose it is.
            {:ok, %Route{tenant_id: owner}} when not is_nil(tenant) and owner != tenant ->
              {:error, {:conflict, nil}}

            {:ok, existing} ->
              # The stored route is what gets returned: `inserted_at` is the one the
              # route already had, and the caller has to be told that, not the
              # timestamp this call happened to mint.
              stored = %{
                route
                | inserted_at: existing.inserted_at,
                  revision: existing.revision + 1
              }

              {:ok,
               plan(instance, "route.update", existing, stored, stored, fn ->
                 Store.replace(instance, stored, meta.version)
               end)}

            :error ->
              {:ok,
               plan(instance, "route.create", nil, route, route, fn ->
                 Store.insert(instance, route, meta.version)
               end)}
          end
        end
      end)
    end
  end

  @doc """
  Partial update: `enabled`, `methods`, `ip_rules`, and `metadata` only.

  `path`, `id`, `tenant_id` and `source_id` are immutable here — moving a route
  changes which requests it captures and which tenant and source it admits them
  into, which is a `PUT` (a full, reviewable definition), not a patch. Audited
  like `create/3`.
  """
  @spec update(atom(), String.t(), term(), keyword()) ::
          {:ok, Route.t()}
          | {:error, {:invalid, String.t(), String.t()}}
          | {:error, {:conflict, String.t() | nil}}
          | {:error, :not_found | :too_many_routes | :store_unavailable}
  def update(instance, id, patch, opts \\ []) do
    tenant = Keyword.get(opts, :tenant)

    # The route being patched and the conflict check are both validated against
    # ONE version: a concurrent writer that slips between the reads moves the
    # version, the store refuses this write as stale, and it is re-read.
    audited(instance, opts, fn ->
      with {:ok, meta} <- writable_meta(instance),
           {:ok, existing} <- instance |> fetch(meta, id) |> owned_by(tenant),
           {:ok, patch} <- patch_attrs(patch),
           attrs = Map.merge(attrs_of(existing), patch),
           {:ok, route} <- Route.from_attrs(attrs, id: id),
           route = %{route | inserted_at: existing.inserted_at, revision: existing.revision + 1},
           :ok <- no_conflict(instance, meta, route, tenant) do
        {:ok,
         plan(instance, "route.update", existing, route, route, fn ->
           Store.replace(instance, route, meta.version)
         end)}
      end
    end)
  end

  @doc """
  Delete a route definition. Audited like `create/3`. With `tenant:`, a route
  that tenant does not own is `{:error, :not_found}`, and the store checks the
  owner in the delete itself.
  """
  @spec delete(atom(), String.t(), keyword()) :: :ok | {:error, :not_found | :store_unavailable}
  def delete(instance, id, opts \\ []) do
    tenant = Keyword.get(opts, :tenant)

    # What the audit row says was deleted comes from this node's snapshot; the
    # store itself (Redis, shared by a fleet) decides whether there was a route.
    before =
      case get(instance, id, opts) do
        {:ok, route} -> route
        {:error, :not_found} -> nil
      end

    # A tenant only deletes what its own snapshot shows it owns.
    if tenant && is_nil(before) do
      {:error, :not_found}
    else
      delete_audited(instance, id, before, tenant, opts)
    end
  end

  defp delete_audited(instance, id, before, tenant, opts) do
    # The event of a deletion reports the route as it was: nothing is left to read.
    entity =
      Lifecycle.outbox(instance, fn ->
        if before, do: Route.to_json(before), else: %{"id" => id}
      end)

    result =
      audited(instance, opts, fn ->
        attrs =
          Map.merge(
            %{
              action: "route.delete",
              tenant: before && before.tenant_id,
              resource: id,
              before_hash: before && definition_hash(instance, before),
              revision: before && before.revision + 1
            },
            entity
          )

        {:ok, %{attrs: attrs, apply: fn -> Store.delete(instance, id, tenant) end, reply: :ok}}
      end)

    with {:ok, :ok} <- result, do: :ok
  end

  @doc """
  The global IP rules, parsed.

  Reads the snapshot, falling back to the configured rules when no table is
  published (a store that has not loaded). The guard is rejecting every request
  in that state anyway — routes enabled with nothing loaded means nothing is
  allowed — but the read stays total rather than crashing the API.
  """
  @spec ip_rules(atom()) :: %{default: :allow | :deny, rules: [Route.ip_rule()]}
  def ip_rules(instance) do
    case meta(instance) do
      nil ->
        %{default: default, rules: rules} = Ankusa.config(instance).routes.ip_rules

        case Route.parse_rules(rules) do
          {:ok, parsed} -> %{default: default, rules: parsed}
          {:error, _message} -> %{default: default, rules: []}
        end

      meta ->
        meta.ip_rules
    end
  end

  @doc """
  Replace the global IP rules.

  The list is ordered, first match wins, and `default` decides the case where
  nothing matched — the "obvious" `default: :allow` is only safe when the
  surrounding network is already trusted. Audited like `create/3`.
  """
  @spec put_ip_rules(atom(), term(), keyword()) ::
          {:ok, %{default: :allow | :deny, rules: [Route.ip_rule()]}}
          | {:error, {:invalid, String.t(), String.t()}}
          | {:error, :store_unavailable}
  def put_ip_rules(instance, attrs, opts \\ []) do
    with {:ok, ip_rules} <- Route.parse_ip_rules(attrs) do
      current = ip_rules(instance)

      audited(instance, opts, fn ->
        change = %{
          attrs: %{
            action: "ip_rules.put",
            resource: "ip_rules",
            before_hash: Ankusa.Audit.digest(instance, Route.rules_json(current)),
            after_hash: Ankusa.Audit.digest(instance, Route.rules_json(ip_rules)),
            detail: %{
              "default" => to_string(ip_rules.default),
              "rules" => length(ip_rules.rules)
            }
          },
          apply: fn -> Store.put_ip_rules(instance, ip_rules) end,
          reply: ip_rules
        }

        {:ok, change}
      end)
    end
  end

  # ── boot validation ─────────────────────────────────────────────────────────

  @doc """
  Validate `config.routes` at boot, raising `ArgumentError` — the same contract
  as `Ankusa.ClaimCheck.validate_config!/1`, and for the same reason: a
  misconfigured guard rejects real traffic, so it must not boot quietly.

  Configuration that is only meaningful when routes are on (the seed) is only
  checked when `enabled: true`; the rest is always checked, so a typo in a
  config that is about to be switched on is caught by the same run that
  loads it.
  """
  @spec validate_config!(Ankusa.Config.t()) :: :ok
  def validate_config!(%Ankusa.Config{routes: routes}) do
    validate_enabled!(routes.enabled)
    validate_limits!(routes)
    validate_cache!(routes.cache)
    validate_store!(routes.store)
    validate_proxies!(routes.trusted_proxies)
    validate_global_rules!(routes.ip_rules)
    validate_admin_port!(routes.admin.port)

    if routes.enabled do
      validate_seed!(routes)
    end

    :ok
  end

  # ── decision internals ──────────────────────────────────────────────────────

  # The single implementation: `authorize/4`, `authorize_path/5`, and the dry run
  # all come through here, so they cannot drift apart. It returns the decision,
  # whether route matching was served from the cache, the IP rule that decided an
  # IP question (the dry run's "which rule" answer), and the matched route's id
  # even when its own rules rejected the sender — that is the case an operator
  # most needs named.
  defp evaluate(instance, method, segments, ip, cache? \\ true),
    do: evaluate_table(instance, meta(instance), method, segments, ip, cache?)

  # No route table loaded: routes are on with nothing to match, so nothing is
  # allowed. The guard logs a warning and rejects the same way.
  defp evaluate_table(_instance, nil, _method, _segments, _ip, _cache?) do
    %{decision: {:reject, :no_route}, cached: false, ip_rule: nil, route_id: nil, route: nil}
  end

  defp evaluate_table(instance, table, method, segments, ip, cache?) do
    case first_rule(table.ip_rules, ip) do
      {:deny, rule} ->
        # Global deny wins outright, and it is decided before any route
        # lookup: a blocked sender costs one bitmask scan.
        %{
          decision: {:reject, :ip_denied},
          cached: false,
          ip_rule: ip_rule(rule, "global"),
          route_id: nil,
          route: nil
        }

      {:allow, _rule} ->
        cache_config = Ankusa.config(instance).routes.cache
        {match, cached} = route_match(instance, table, cache_config, method, segments, cache?)

        case match do
          {:reject, reason} ->
            %{
              decision: {:reject, reason},
              cached: cached,
              ip_rule: nil,
              route_id: nil,
              route: nil
            }

          {:match, id} ->
            case Snapshot.fetch(instance, table, id) do
              {:ok, route} ->
                route_ip(route, cached, ip)

              # Deleted between the match and this read.
              :error ->
                %{
                  decision: {:reject, :no_route},
                  cached: cached,
                  ip_rule: nil,
                  route_id: nil,
                  route: nil
                }
            end
        end
    end
  end

  # A route's own rules *replace* the global allow list for that route (a global
  # deny already won above), so a route that declares rules and matches none of
  # them denies: the point of pinning a provider's ranges is that anything else
  # is refused.
  defp route_ip(%Route{id: id} = route, cached, ip) do
    case route_rule(route, ip) do
      {:allow, rule} ->
        %{
          decision: {:ok, id},
          cached: cached,
          ip_rule: ip_rule(rule, "route"),
          route_id: id,
          route: route
        }

      {:deny, rule} ->
        %{
          decision: {:reject, :ip_denied},
          cached: cached,
          ip_rule: ip_rule(rule, "route"),
          route_id: id,
          route: route
        }
    end
  end

  defp route_rule(%Route{ip_rules: []}, _ip), do: {:allow, nil}

  defp route_rule(%Route{ip_rules: rules}, ip) do
    case find_rule(rules, ip) do
      nil -> {:deny, nil}
      rule -> {rule.action, rule}
    end
  end

  # Route matching only — never IP. The cache key is `{epoch, method, segments}`
  # and every published snapshot has a fresh epoch, so a mutation makes every
  # entry unreachable instead of having to delete them. A dry run passes
  # `cache?: false`: it must not read an answer another request cached, and it
  # must not spend cache entries on paths only an operator probed.
  defp route_match(instance, table, cache_config, method, segments, cache?) do
    if cache? and Cache.cacheable?(segments) do
      cached_match(instance, table, cache_config, method, segments)
    else
      {Snapshot.scan(instance, table, method, segments), false}
    end
  end

  defp cached_match(instance, table, cache_config, method, segments) do
    case Cache.lookup(instance, table.epoch, method, segments) do
      {:ok, decision} ->
        {decision, true}

      :error ->
        decision = Snapshot.scan(instance, table, method, segments)

        Cache.store(
          instance,
          table.epoch,
          method,
          segments,
          decision,
          ttl(cache_config, decision)
        )

        {decision, false}
    end
  end

  defp ttl(%{ttl_ms: ttl_ms}, {:match, _id}), do: ttl_ms
  defp ttl(%{negative_ttl_ms: ttl_ms}, {:reject, _reason}), do: ttl_ms

  # A CIDR membership test without bit math: `cidr` carries `first`/`last` as
  # `:inet` tuples, and Erlang term order compares tuples by size first, then
  # element by element. A 4-tuple is therefore below every 8-tuple, so across
  # families one of the two bounds always fails and the test is always false.
  defp contains?(cidr, ip), do: ip >= cidr.first and ip <= cidr.last

  defp find_rule(rules, ip), do: Enum.find(rules, &contains?(&1.cidr, ip))

  defp first_rule(%{default: default, rules: rules}, ip) do
    case find_rule(rules, ip) do
      nil -> {default, nil}
      rule -> {rule.action, rule}
    end
  end

  # Only a rule that actually matched is reported: a `default` decision has no
  # rule behind it, and inventing one would mislead the dry run.
  defp ip_rule(nil, _scope), do: nil

  defp ip_rule(rule, scope) do
    %{action: rule.action, cidr: to_string(rule.cidr), scope: scope}
  end

  defp do_dry_run(instance, method, segments, ip) do
    %{decision: decision, ip_rule: ip_rule, route_id: route_id} =
      evaluate(instance, method, segments, ip, false)

    {verdict, reason} =
      case decision do
        {:ok, _id} -> {:allow, :matched}
        {:reject, r} -> {:deny, r}
      end

    {:ok, %{decision: verdict, reason: reason, route_id: route_id, ip_rule: ip_rule}}
  end

  # ── request parsing for the dry run ─────────────────────────────────────────

  defp method(%{"method" => method}) when is_binary(method), do: {:ok, method}

  defp method(_request),
    do: {:error, {:invalid, "method", "is required and must be a string"}}

  defp request_path(%{"path" => path}) when is_binary(path) do
    case Matcher.normalize(String.split(path, "/", trim: true), path) do
      {:ok, segments} -> {:ok, segments}
      :error -> {:error, {:invalid, "path", "is not a matchable request path"}}
    end
  end

  defp request_path(_request),
    do: {:error, {:invalid, "path", "is required and must be a string"}}

  defp request_ip(%{"ip" => ip}) do
    case Net.parse(ip) do
      {:ok, parsed} -> {:ok, parsed}
      :error -> {:error, {:invalid, "ip", "must be an IPv4 or IPv6 address"}}
    end
  end

  defp request_ip(_request),
    do: {:error, {:invalid, "ip", "is required and must be a string"}}

  # ── CRUD internals ──────────────────────────────────────────────────────────

  # What `audited/3` takes from a validated change: the audit row's attrs, the
  # store call that makes it (`apply`), and what the caller gets back.
  defp plan(instance, action, before, %Route{} = route, reply, apply) do
    attrs =
      Map.merge(
        %{
          action: action,
          tenant: route.tenant_id,
          resource: route.id,
          before_hash: before && definition_hash(instance, before),
          after_hash: definition_hash(instance, route),
          revision: route.revision
        },
        Lifecycle.outbox(instance, fn -> Route.to_json(route) end)
      )

    %{attrs: attrs, apply: apply, reply: reply}
  end

  # A definition's hash covers what the route *is*, not when it was stored.
  # Public for `Ankusa.Lifecycle.reconcile/2`, which hashes the stored route the
  # same way to see whether a change that nobody saw finish was applied.
  @doc false
  @spec definition_hash(atom(), Route.t()) :: String.t() | nil
  def definition_hash(instance, %Route{} = route) do
    json = route |> Route.to_json() |> Map.drop(["inserted_at", "updated_at", "revision"])
    Audit.digest(instance, json)
  end

  # One audited write. `fun` validates against the current snapshot and answers
  # `{:ok, plan}` (see `plan/6`) or a rejection, which changes nothing and
  # leaves no audit row. The route store is not the node's `Ankusa.Store`, so
  # the row goes in first, pending, and is finished with the outcome (a
  # `kill -9` in between leaves it for the next boot to record as
  # "interrupted": see `Ankusa.Audit`).
  #
  # The store applies a write only if the table is still at the snapshot's
  # version, and answers `:stale` when it is not: it has already published the
  # newer snapshot, so the next attempt validates against what is really
  # there. One pending row serves every attempt of one request.
  defp audited(instance, opts, fun),
    do: attempt(instance, Context.from_opts(opts), fun, 1, nil)

  defp attempt(instance, context, fun, attempt, pending) do
    case fun.() do
      {:ok, %{attrs: attrs, apply: apply, reply: reply}} ->
        with {:ok, pending} <- pending_row(instance, context, attrs, pending) do
          case run(instance, pending, apply) do
            :ok ->
              settle(instance, pending, ok_update(attrs))
              {:ok, reply}

            {:error, :stale} when attempt < @max_attempts ->
              attempt(instance, context, fun, attempt + 1, pending)

            {:error, :stale} ->
              Logger.warning(
                "[ankusa] a route write lost #{@max_attempts} races in a row; answering " <>
                  "store_unavailable so the caller retries"
              )

              settle(instance, pending, Map.put(outcome(attrs), :result, "failed"))
              {:error, :store_unavailable}

            # The store refused it as a request, not as an outage: nothing changed.
            {:error, reason} = error when reason in [:not_found, :too_many_routes] ->
              abandon(instance, pending)
              error

            {:error, _reason} = error ->
              settle(instance, pending, Map.put(outcome(attrs), :result, "failed"))
              error
          end
        end

      {:error, _reason} = rejected ->
        abandon(instance, pending)
        rejected
    end
  end

  defp pending_row(instance, context, attrs, nil), do: Audit.begin(instance, context, attrs)
  defp pending_row(_instance, _context, _attrs, pending), do: {:ok, pending}

  defp run(instance, pending, apply) do
    apply.()
  catch
    kind, reason ->
      _ = Audit.finish(instance, pending, %{result: "interrupted"})
      :erlang.raise(kind, reason, __STACKTRACE__)
  end

  defp outcome(attrs),
    do: Map.take(attrs, [:resource, :before_hash, :after_hash, :revision, :detail, :entity])

  # A change that took effect: its row goes to the lifecycle outbox when the
  # change carries an entity (lifecycle events are on).
  defp ok_update(attrs),
    do: attrs |> outcome() |> Map.merge(%{result: "ok", publish: Map.has_key?(attrs, :entity)})

  defp settle(instance, pending, update) do
    with {:error, reason} <- Audit.finish(instance, pending, update) do
      Logger.error(
        "[ankusa] an audit row could not be finished: #{inspect(reason)}; " <>
          "it stays pending and is recorded as interrupted"
      )
    end
  end

  defp abandon(_instance, nil), do: :ok
  defp abandon(instance, pending), do: Audit.discard(instance, pending)

  # A store that has not published a table cannot be written through: there is no
  # version to validate against, and nothing to check a conflict against. That is
  # the transient store error, not a crash.
  defp writable_meta(instance) do
    case meta(instance) do
      nil -> {:error, :store_unavailable}
      meta -> {:ok, meta}
    end
  end

  defp clamp_limit(limit) when is_integer(limit), do: limit |> max(1) |> min(@max_limit)
  defp clamp_limit(_limit), do: @default_limit

  # The id is one namespace across tenants. A caller acting for a tenant is not
  # told whose route holds an id that is not its own.
  defp unique_id(instance, meta, route, tenant) do
    case Snapshot.fetch(instance, meta, route.id) do
      {:ok, holder} -> {:error, {:conflict, holder_id(holder, tenant)}}
      :error -> :ok
    end
  end

  defp holder_id(%Route{id: id, tenant_id: owner}, tenant) when is_nil(tenant) or owner == tenant,
    do: id

  defp holder_id(%Route{}, _tenant), do: nil

  defp fetch(instance, meta, id) do
    case Snapshot.fetch(instance, meta, id) do
      {:ok, route} -> {:ok, route}
      :error -> {:error, :not_found}
    end
  end

  # A route another tenant owns is not there, for a caller acting for one tenant.
  defp owned_by({:ok, %Route{tenant_id: owner}} = found, tenant)
       when is_nil(tenant) or owner == tenant,
       do: found

  defp owned_by(_other, _tenant), do: {:error, :not_found}

  # The tenant-scoped API names the tenant in the path, so a body that names a
  # different one is a bad request rather than a quiet move of the route.
  defp scoped_attrs(attrs, nil), do: {:ok, attrs}

  defp scoped_attrs(attrs, tenant) do
    with {:ok, attrs} <- Route.stringify(attrs, "route") do
      case Map.get(attrs, "tenant_id") do
        nil ->
          {:ok, Map.put(attrs, "tenant_id", tenant)}

        ^tenant ->
          {:ok, attrs}

        _other ->
          {:error,
           {:invalid, "tenant_id", "must be #{tenant}, the tenant in the path, or absent"}}
      end
    end
  end

  # Two *enabled* routes collide when they capture the same request class: the
  # same compiled pattern and at least one method in common. Disabled routes are
  # exempt — they capture nothing, so a staging definition may sit next to a live
  # one. The snapshot indexes enabled routes by `{compiled pattern, method}`, so
  # this is one lookup per method of the route, whatever the table holds.
  defp no_conflict(instance, meta, route, tenant) do
    if route.enabled do
      case Snapshot.conflict(instance, meta, route) do
        :none -> :ok
        {:ok, other} -> {:error, {:conflict, holder_id(other, tenant)}}
      end
    else
      :ok
    end
  end

  defp attrs_of(%Route{} = route),
    do: Map.drop(Route.to_json(route), ["inserted_at", "updated_at", "revision"])

  defp patch_attrs(patch) do
    with {:ok, patch} <- Route.stringify(patch, "route") do
      # Anything else in the patch — a typo, a forged `inserted_at` — is caught by
      # `Route.from_attrs/2` on the merged attributes.
      case Enum.find(Map.keys(patch), &(&1 in ["id", "path", "tenant_id", "source_id"])) do
        nil -> {:ok, patch}
        key -> {:error, {:invalid, key, "immutable; use PUT"}}
      end
    end
  end

  # ── boot validation internals ───────────────────────────────────────────────

  defp validate_enabled!(enabled) do
    unless is_boolean(enabled) do
      raise ArgumentError, "routes.enabled must be true or false, got #{inspect(enabled)}"
    end
  end

  defp validate_limits!(routes) do
    unless is_integer(routes.max_routes) and routes.max_routes >= 1 do
      raise ArgumentError,
            "routes.max_routes must be a positive integer, got #{inspect(routes.max_routes)}"
    end

    unless is_integer(routes.memory_budget_bytes) and routes.memory_budget_bytes >= 1 do
      raise ArgumentError,
            "routes.memory_budget_bytes must be a positive integer, got " <>
              inspect(routes.memory_budget_bytes)
    end

    # Checked at boot, before anything is loaded: a cap this node could not hold
    # is refused here instead of by the OOM killer once the table has grown.
    needed = Snapshot.estimated_bytes(routes.max_routes)

    if needed > routes.memory_budget_bytes do
      raise ArgumentError,
            "routes.max_routes (#{routes.max_routes}) is estimated to need #{needed} bytes, " <>
              "more than routes.memory_budget_bytes (#{routes.memory_budget_bytes}): " <>
              "lower max_routes or raise the budget"
    end

    unless is_integer(routes.log_sample) and routes.log_sample >= 0 do
      raise ArgumentError,
            "routes.log_sample must be a non-negative integer, got #{inspect(routes.log_sample)}"
    end

    unless routes.ip_denied_status in [403, 404] do
      raise ArgumentError,
            "routes.ip_denied_status must be 403 or 404, got #{inspect(routes.ip_denied_status)}"
    end
  end

  defp validate_cache!(cache) do
    unless is_map(cache) do
      raise ArgumentError, "routes.cache must be a map, got #{inspect(cache)}"
    end

    Enum.each([:max_size, :ttl_ms, :negative_ttl_ms, :gc_interval_ms], fn key ->
      value = Map.get(cache, key)

      unless is_integer(value) and value > 0 do
        raise ArgumentError,
              "routes.cache.#{key} must be a positive integer, got #{inspect(value)}"
      end
    end)

    if cache.ttl_ms >= cache.gc_interval_ms do
      raise ArgumentError,
            "routes.cache.ttl_ms (#{cache.ttl_ms}) must be under routes.cache.gc_interval_ms " <>
              "(#{cache.gc_interval_ms}): the local cache's garbage collector can drop a " <>
              "generation before an entry's own TTL is up"
    end
  end

  defp validate_store!({module, opts}) when is_atom(module) and (is_list(opts) or is_map(opts)),
    do: :ok

  defp validate_store!(other) do
    raise ArgumentError, "routes.store must be a {module, opts} pair, got #{inspect(other)}"
  end

  defp validate_proxies!(proxies) do
    unless is_list(proxies) do
      raise ArgumentError,
            "routes.trusted_proxies must be a list of CIDRs, got #{inspect(proxies)}"
    end

    Enum.each(proxies, fn cidr ->
      case Net.parse_cidr(cidr) do
        {:ok, _parsed} ->
          :ok

        {:error, :mapped_range} ->
          raise ArgumentError,
                not_a_cidr("trusted_proxies", cidr) <> ": " <> Net.mapped_range_hint()

        {:error, _message} ->
          raise ArgumentError, not_a_cidr("trusted_proxies", cidr)
      end
    end)
  end

  defp validate_global_rules!(%{default: default, rules: rules}) do
    unless default in [:allow, :deny] do
      raise ArgumentError,
            "routes.ip_rules.default must be :allow or :deny, got #{inspect(default)}"
    end

    case Route.parse_rules(rules) do
      {:ok, _parsed} ->
        :ok

      {:error, message} ->
        raise ArgumentError, "routes.ip_rules.rules are invalid: #{message}"
    end
  end

  defp validate_admin_port!(port) do
    unless is_integer(port) and port >= 0 and port <= 65_535 do
      raise ArgumentError, "routes.admin.port must be a TCP port, got #{inspect(port)}"
    end
  end

  defp validate_seed!(routes) do
    case Snapshot.initial_table(routes) do
      {:ok, _table} ->
        :ok

      {:error, {:seed_not_a_list, seed}} ->
        raise ArgumentError, "routes.seed must be a list of routes, got #{inspect(seed)}"

      {:error, {:seed_too_large, size, max}} ->
        raise ArgumentError,
              "routes.seed defines #{size} routes, more than routes.max_routes (#{max})"

      {:error, {:invalid_seed, index, field, message}} ->
        raise ArgumentError, "routes.seed[#{index}] is invalid: #{field} #{message}"

      {:error, {:duplicate_seed_ids, id, index}} ->
        raise ArgumentError,
              "routes.seed[#{index}] reuses route id #{inspect(id)}; route ids must be unique"

      {:error, {:seed_conflict, index, first_index, methods, path}} ->
        raise ArgumentError,
              "routes.seed[#{index}] conflicts with routes.seed[#{first_index}]: both capture " <>
                "#{methods} #{path}"

      {:error, {:invalid_ip_rules, _message}} ->
        :ok
    end
  end

  defp not_a_cidr(key, cidr) do
    "routes.#{key} entries must be CIDRs, got #{inspect(cidr)}"
  end
end
