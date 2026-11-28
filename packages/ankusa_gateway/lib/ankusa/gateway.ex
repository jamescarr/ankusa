defmodule Ankusa.Gateway do
  @moduledoc """
  The gateway: an object storage gateway with an HTTP listener that serves
  claim-check refs (`GET /v1/claims/:tenant_id/:claim_id`) and permissioned
  objects (`/v1/objects/:space/*key`), and authenticates and authorizes every
  request with a configurable chain (ADRs 0005 and 0006).

  It stands alone: start it under your own supervisor with its config, and
  it owns everything it serves from, the claim engine
  (`Ankusa.Gateway.ClaimCheck`: its stores, read cache and reader), the
  object stores' connection pools, its listener and its metrics.

      children = [
        {Ankusa.Gateway,
         Ankusa.Gateway.Config.new(
           instance: :default,
           port: 4001,
           claim_check: [blob_stores: [{Ankusa.Gateway.BlobStore.S3, bucket: "claims"}]]
         )}
      ]

  Embedded beside an Ankusa instance of the same name, whose claim engine
  the gateway should read through, give it `claim_check: :external` and start
  it after that instance: the gateway then starts no claim stores of its own
  and refuses to start while the engine's config is missing.

  The gateway's own failure domain is `:gateway` (`Ankusa.Gateway.Isolated`):
  a crash in it never restarts what supervises the gateway.

  ## Request pipeline

  Every route but `GET /health` and `GET /ready`:

    1. **Authenticate** (`Ankusa.Gateway.Authn`): the ordered authenticators of
       `gateway.auth.authenticators`. `401` when none accepts the request,
       `503 auth_unavailable` when one could not decide.
    2. **Authorize** (`Ankusa.Gateway.Authz`): the resource's policy, a list
       of authorizer steps. `403` on deny, `503 authz_unavailable` when a step
       could not decide and fails closed.
    3. **Admit**: at most `gateway.max_concurrent_requests` requests in flight
       on this node, else `503 overloaded`.
    4. **Serve**.

  ## Telemetry

    * `[:ankusa, :gateway, :request]` — `%{duration}`, metadata
      `%{instance, api, method, status}`: one per authorized request answered
      (`api` is `:claims` or `:objects`). `Ankusa.Gateway.Metrics` exports it
      as `ankusa_gateway_requests_total{api,status}` and
      `ankusa_gateway_request_duration_seconds{api}`, on the gateway's own
      `/metrics` with `metrics.enabled`.
  """

  require Logger

  alias Ankusa.Gateway.Config

  @doc """
  The child spec of the gateway `config` describes. Building it stores the
  config (`config/1` reads it back by instance name) and, when the gateway
  owns its claim engine, the engine's config, so build it only for a gateway
  you are about to start.
  """
  @spec child_spec(Config.t()) :: Supervisor.child_spec()
  def child_spec(%Config{instance: instance} = config) do
    put_config(config)

    %{
      id: {__MODULE__, instance},
      start: {Ankusa.Gateway.Supervisor, :start_link, [instance]},
      type: :supervisor
    }
  end

  @doc "Register/lookup name for a process of `instance`'s gateway."
  @spec via(atom(), term()) :: {:via, Registry, {module(), {atom(), term()}}}
  def via(instance, key), do: {:via, Registry, {Ankusa.Gateway.Registry, {instance, key}}}

  @doc "The running pid of a process of `instance`'s gateway, if any."
  @spec whereis(atom(), term()) :: pid() | nil
  def whereis(instance, key) do
    case Registry.lookup(Ankusa.Gateway.Registry, {instance, key}) do
      [{pid, _}] -> pid
      [] -> nil
    end
  end

  @doc "The config of `instance`'s gateway. Raises when none was stored."
  @spec config(atom()) :: Config.t()
  def config(instance), do: :persistent_term.get(key(instance))

  @doc "The config of `instance`'s gateway, or `:error` when none was stored."
  @spec fetch_config(atom()) :: {:ok, Config.t()} | :error
  def fetch_config(instance) do
    case :persistent_term.get(key(instance), nil) do
      nil -> :error
      config -> {:ok, config}
    end
  end

  @doc false
  # Store `config` without a child spec: tests that call the router directly.
  # An owned claim engine's config is stored with it.
  @spec put_config(Config.t()) :: :ok
  def put_config(%Config{instance: instance, claim_check: claim_check} = config) do
    :persistent_term.put(key(instance), config)
    if is_struct(claim_check), do: Ankusa.Gateway.ClaimCheck.put_config(claim_check)
    :ok
  end

  @doc """
  Start stopping `instance`'s gateway: `/ready` answers `503 draining`
  (`Ankusa.Gateway.Health.drain/1`), then this waits
  `listener.drain_delay_ms` so load balancers see the flip before the
  listener closes. Call it from your application's `prep_stop/1`.

  Answers `:ok` at once when no gateway of that name was configured, and
  `:ok` (logging why) when the drain itself fails: a stop never waits on it.
  """
  @spec drain(atom()) :: :ok
  def drain(instance) do
    case fetch_config(instance) do
      {:ok, config} ->
        Ankusa.Gateway.Health.drain(instance)
        Process.sleep(config.listener.drain_delay_ms)
        :ok

      :error ->
        :ok
    end
  rescue
    error ->
      Logger.error("[ankusa] drain of #{instance} failed: #{Exception.message(error)}")
      :ok
  catch
    :exit, reason ->
      Logger.error("[ankusa] drain of #{instance} failed: #{inspect(reason)}")
      :ok
  end

  defp key(instance), do: {__MODULE__, :config, instance}
end
