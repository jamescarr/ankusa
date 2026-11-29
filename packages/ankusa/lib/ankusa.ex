defmodule Ankusa do
  @moduledoc """
  A loosely coupled, high-throughput webhook ingestion framework.

  ## Core invariant

  Never return `2xx` until the hook is durably stored. The edge acks only after
  the group-commit batcher's store commit returns.

  ## Layers (all pluggable behaviours)

    * `Ankusa.Queue`       — the durable hook queue: hooks, delivery rows, DLQ, replay.
    * `Ankusa.Verifier`    — signature/timestamp checks (Standard Webhooks, Stripe…).
    * `Ankusa.SourceStore` — per-source config, secrets, and failure policy.
    * `Ankusa.Sink`        — what happens to a delivered hook.
    * `Ankusa.RetryPolicy` — dispatch backoff and give-up rules.
    * `Ankusa.BlobStore` / `Ankusa.Codec` — long-term segment storage.

  Every process is instance-scoped through `Ankusa.Registry`, so two independent
  instances can run in one VM. Read-mostly config lives in `:persistent_term`.
  """

  alias Ankusa.Config

  @doc "Register/lookup name for an instance-scoped process."
  @spec via(atom(), term()) :: {:via, Registry, {module(), {atom(), term()}}}
  def via(instance, key), do: {:via, Registry, {Ankusa.Registry, {instance, key}}}

  @doc "Look up the running pid for an instance-scoped process, if any."
  @spec whereis(atom(), term()) :: pid() | nil
  def whereis(instance, key) do
    case Registry.lookup(Ankusa.Registry, {instance, key}) do
      [{pid, _}] -> pid
      [] -> nil
    end
  end

  @doc """
  Store the instance config in `:persistent_term` for read-mostly access, and
  hand the claim engine its part of it (`Ankusa.ClaimCheck.publish/1`).
  """
  @spec put_config(Config.t()) :: :ok
  def put_config(%Config{instance: instance} = config) do
    :persistent_term.put({__MODULE__, :config, instance}, config)
    Ankusa.ClaimCheck.publish(config)
  end

  @doc "Fetch the instance config."
  @spec config(atom()) :: Config.t()
  def config(instance \\ :default) do
    :persistent_term.get({__MODULE__, :config, instance})
  end

  @doc "Fetch the instance config, or `:error` when the instance has none (it never started)."
  @spec fetch_config(atom()) :: {:ok, Config.t()} | :error
  def fetch_config(instance) do
    case :persistent_term.get({__MODULE__, :config, instance}, nil) do
      nil -> :error
      config -> {:ok, config}
    end
  end
end
