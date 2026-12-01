defmodule Ankusa.Gateway.Supervisor do
  @moduledoc """
  The gateway's tree, started by `Ankusa.Gateway.child_spec/1` and registered
  as `Ankusa.Gateway.via(instance, :gateway)`. `:rest_for_one`:

    1. `Ankusa.Gateway.RegistryWatch` (significant: a restart of the
       registry stops the gateway, so its parent starts it again registered
       in the new one);
    2. with `metrics.enabled`, the `:metrics` failure domain: the Prometheus
       reporter (`Ankusa.Gateway.Metrics.reporter_child_spec/1`) and the process
       that renders it (`Ankusa.Gateway.Metrics.Scraper`);
    3. the `:gateway` failure domain (`Ankusa.Gateway.Isolated`), in order:
       the keys server of the chain's `jwt` authenticators, the three caches
       (`Ankusa.Gateway.Cache`: `:authn`, `:authz`, `:acl`), every
       authenticator's own children then every enricher's, one
       `Ankusa.Gateway.Caller` per `:remote` authorizer and every
       authorizer's own children, the connection pools of the claim and
       space stores (one call, so an endpoint both use gets one pool), the
       claim stores (`Ankusa.Gateway.ClaimCheck.Stores`, unless `claim_check`
       is `:external`), the claim read cache (`Ankusa.Gateway.ClaimCheck.Cache`,
       when the claims API is on and the engine's `read_cache_bytes > 0`), the
       reader (`Ankusa.Gateway.ClaimCheck.Reader`, always: it owns the request
       gate), `Ankusa.Gateway.Gauges`, and the listener, last;
    4. with `metrics.enabled`, the `:metrics_listener` failure domain: the
       metrics listener (`Ankusa.Gateway.Metrics.Router`) on `metrics.ip`,
       `metrics.port` and `metrics.tls`.

  The listeners take the gateway's `listener.*` limits
  (`Ankusa.Gateway.Listener.bandit_options/3`); the gateway's own takes
  `gateway.tls`, `gateway.ip` and `gateway.port`.

  With `claim_check: :external` the engine's config must already be stored
  (an Ankusa instance of the same name runs): `init/1` raises otherwise.
  """

  use Supervisor

  require Logger

  alias Ankusa.Gateway.{Authn, Authz, Cache, ClaimCheck, Config, Health, Isolated, Listener}

  @spec start_link(atom()) :: Supervisor.on_start()
  def start_link(instance) when is_atom(instance),
    do: Supervisor.start_link(__MODULE__, instance, name: Ankusa.Gateway.via(instance, :gateway))

  @impl true
  def init(instance) do
    gateway = Ankusa.Gateway.config(instance)
    Health.undrain(instance)

    if gateway.claim_check == :external and ClaimCheck.fetch_config(instance) == :error do
      raise ArgumentError,
            "Ankusa.Gateway: claim_check: :external needs the claim engine of #{instance}: " <>
              "start the Ankusa instance of that name first, or give the gateway its own " <>
              "claim_check"
    end

    tables!(instance)
    warn(gateway)

    children =
      [{Ankusa.Gateway.RegistryWatch, instance}] ++
        metrics_children(gateway) ++
        [
          {Isolated, instance: instance, domain: :gateway, children: domain_children(gateway)}
        ] ++ metrics_listener_children(gateway)

    Supervisor.init(children, strategy: :rest_for_one, auto_shutdown: :any_significant)
  end

  defp metrics_children(%Config{metrics: %{enabled: true}, instance: instance}) do
    [
      {Isolated,
       instance: instance,
       domain: :metrics,
       children: [
         Ankusa.Gateway.Metrics.reporter_child_spec(instance),
         {Ankusa.Gateway.Metrics.Scraper, instance: instance}
       ]}
    ]
  end

  defp metrics_children(_gateway), do: []

  defp metrics_listener_children(%Config{metrics: %{enabled: true} = metrics} = gateway) do
    listener =
      Supervisor.child_spec(
        {Bandit,
         Listener.bandit_options(gateway.listener, metrics.tls) ++
           [
             plug: {Ankusa.Gateway.Metrics.Router, [instance: gateway.instance]},
             ip: Listener.listen_ip!(metrics.ip, "metrics.ip"),
             port: metrics.port
           ]},
        id: Ankusa.Gateway.Metrics.Router
      )

    [
      {Isolated, instance: gateway.instance, domain: :metrics_listener, children: [listener]}
    ]
  end

  defp metrics_listener_children(_gateway), do: []

  # Tables that live as long as this supervisor: it owns them.
  defp tables!(instance) do
    :ets.new(Authz.log_table(instance), [:named_table, :public, :set])

    :ets.new(Authz.Table.tables_table(instance), [
      :named_table,
      :public,
      :set,
      read_concurrency: true
    ])

    Ankusa.Gateway.Objects.Budget.setup(instance)
  end

  defp domain_children(%Config{instance: instance} = gateway) do
    keys_children(gateway) ++
      cache_children(gateway) ++
      authn_children(gateway) ++
      Authz.caller_specs(gateway) ++
      sharing_children(gateway) ++
      authorizer_children(gateway) ++
      store_pools(gateway) ++
      engine_children(gateway) ++
      [
        {ClaimCheck.Reader, instance: instance},
        {Ankusa.Gateway.Gauges, instance: instance},
        listener(gateway)
      ]
  end

  @doc false
  # One keys server for every `jwt` authenticator of the chain, a realm each,
  # keyed by the authenticator's index. Public for tests that drive the
  # authentication plug without the whole tree.
  @spec keys_children(Config.t()) :: [Supervisor.child_spec() | {module(), keyword()}]
  def keys_children(%Config{instance: instance, auth: %{authenticators: authenticators}}) do
    realms =
      for {%{module: Authn.JWT, config: jwt}, index} <- Enum.with_index(authenticators),
          into: %{},
          do: {index, Map.put(jwt, :label, "gateway.auth.authenticators[#{index}]")}

    if realms == %{},
      do: [],
      else: [
        {Ankusa.Gateway.Authn.JWT.Keys,
         instance: instance, server: Authn.JWT.keys_server(), realms: realms}
      ]
  end

  # The connection pools of the owned engine's claim stores and the spaces'
  # stores, in one call: an endpoint both use gets one pool.
  defp store_pools(%Config{instance: instance, spaces: spaces} = gateway) do
    space_stores = for {_name, %{store: store}} <- Enum.sort(spaces), uniq: true, do: store
    Ankusa.Gateway.BlobStore.Pool.child_specs_for(instance, claim_stores(gateway) ++ space_stores)
  end

  defp claim_stores(%Config{claim_check: :external}), do: []
  defp claim_stores(%Config{claim_check: engine}), do: engine.blob_stores

  # The `:acl` caller the `grants` authorizer and ownership read through.
  defp sharing_children(%Config{sharing: %{enabled: true}, instance: instance}),
    do: [Ankusa.Gateway.ACL.Store.caller_spec(instance)]

  defp sharing_children(_gateway), do: []

  defp cache_children(%Config{instance: instance, auth: auth, authz: authz} = gateway) do
    authz_max_ttl =
      Enum.max([authz.cache.allow_ttl_ms, authz.cache.deny_ttl_ms, 60_000]) +
        authz.cache.serve_stale_ms

    [
      Cache.child_spec_for(instance, :authn,
        max_entries: auth.cache.max_entries,
        max_bytes: auth.cache.max_bytes,
        max_ttl_ms: max(auth.cache.ttl_ms, auth.cache.negative_ttl_ms)
      ),
      Cache.child_spec_for(instance, :authz,
        max_entries: authz.cache.max_entries,
        max_bytes: authz.cache.max_bytes,
        max_ttl_ms: authz_max_ttl
      ),
      Cache.child_spec_for(instance, :acl,
        max_entries: gateway.sharing.acl_cache_max_entries,
        max_bytes: gateway.sharing.acl_cache_max_bytes,
        max_ttl_ms: gateway.sharing.acl_cache_ttl_ms
      )
    ]
  end

  @doc false
  # Every authenticator's children, then every enricher's, in chain order.
  # Public for tests that drive the authentication plug without the whole tree.
  @spec authn_children(Config.t()) :: [Supervisor.child_spec() | {module(), keyword()}]
  def authn_children(%Config{} = config),
    do: authenticator_children(config) ++ enricher_children(config)

  defp authenticator_children(%Config{
         instance: instance,
         auth: %{authenticators: authenticators}
       }) do
    for {%{module: module, name: name, config: config}, index} <- Enum.with_index(authenticators),
        function_exported?(module, :child_specs, 1),
        spec <-
          module.child_specs(%{instance: instance, index: index, name: name, config: config}),
        do: spec
  end

  defp enricher_children(%Config{instance: instance, auth: %{enrichers: enrichers}}) do
    for {%{module: module, config: config}, index} <- Enum.with_index(enrichers),
        function_exported?(module, :child_specs, 3),
        spec <- module.child_specs(instance, index, config),
        do: spec
  end

  defp authorizer_children(%Config{instance: instance, authz: %{authorizers: authorizers}}) do
    for {name, %{module: module, state: state}} <- Enum.sort(authorizers),
        function_exported?(module, :child_specs, 3),
        spec <- module.child_specs(instance, name, state),
        do: spec
  end

  # The claim stores of an owned engine, then the read cache when the claims
  # API is on and the engine (owned or not) gives it bytes.
  defp engine_children(%Config{instance: instance} = gateway) do
    stores =
      if gateway.claim_check == :external,
        do: [],
        else: [{ClaimCheck.Stores, instance: instance}]

    cache =
      if gateway.claims.enabled and ClaimCheck.config(instance).read_cache_bytes > 0,
        do: [{ClaimCheck.Cache, instance: instance}],
        else: []

    stores ++ cache
  end

  defp listener(%Config{} = gateway) do
    Supervisor.child_spec(
      {Bandit,
       Listener.bandit_options(gateway.listener, gateway.tls) ++
         [
           plug: {Ankusa.Gateway.Router, [instance: gateway.instance]},
           ip: Listener.listen_ip!(gateway.ip, "gateway.ip"),
           port: gateway.port
         ]},
      id: Ankusa.Gateway.Router
    )
  end

  defp warn(gateway) do
    # The share-link authenticator alone (sharing on) leaves every other
    # request anonymous, as an empty chain does.
    own = Enum.reject(gateway.auth.authenticators, &(&1.type == :link))

    if own == [] and not match?(%{verify: :verify_peer}, gateway.tls) do
      Logger.warning(
        "[ankusa] gateway on #{address(gateway)} has no authentication " <>
          "(gateway.auth.authenticators is empty); add an authenticator before exposing it " <>
          "beyond this host"
      )
    end

    if gateway.sharing.enabled do
      for {name, %{store: {Ankusa.Gateway.BlobStore.LocalFS, _}}} <- Enum.sort(gateway.spaces) do
        Logger.warning(
          "[ankusa] gateway.sharing on a LocalFS space (#{name}): grant updates are only safe " <>
            "from one gateway node"
        )
      end
    end

    if gateway.claims.enabled and Enum.any?(claim_stores(gateway), &local_fs?/1) do
      Logger.warning(
        "[ankusa] the claim gateway reads claims from local disk (LocalFS); other nodes' " <>
          "claims are not here unless this directory is shared with them. Point " <>
          "claim_check.blob_stores at the stores the claims are written to."
      )
    end
  end

  defp local_fs?({module, _opts}), do: module == Ankusa.Gateway.BlobStore.LocalFS

  defp address(%Config{ip: ip, port: port}),
    do: "#{:inet.ntoa(Listener.listen_ip!(ip, "gateway.ip"))}:#{port}"
end
