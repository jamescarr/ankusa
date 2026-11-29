defmodule Ankusa.Gateway.Application do
  @moduledoc false

  use Application

  @impl true
  def start(_type, _args) do
    # Node-wide credential and breaker caches: owned by the application's own
    # process, so they live as long as `:ankusa_gateway` does, not as long as
    # whichever request or task filled them first.
    :ok = Ankusa.Gateway.AWS.Credentials.create_table()
    :ok = Ankusa.Gateway.BlobStore.Azure.ManagedIdentity.create_table()
    :ok = Ankusa.Gateway.BlobStore.Breaker.create_table()
    :ok = Ankusa.Gateway.BlobStore.TokenCache.create_table()
    :ok = Ankusa.Gateway.HttpClient.Pools.create_table()

    # The node's outbound HTTP pools (`Ankusa.Gateway.HttpClient.Pools`): the
    # Finch first, then the process that opens, bounds and sweeps its pools,
    # then the registry every gateway's processes register in.
    children = [
      Ankusa.Gateway.HttpClient.Pools.finch_child_spec(),
      Ankusa.Gateway.HttpClient.Pools,
      {Registry, keys: :unique, name: Ankusa.Gateway.Registry}
    ]

    # `rest_for_one`: a restart of either pool process restarts the registry
    # after it, and a registry restart stops every gateway registered in it
    # (`Ankusa.Gateway.RegistryWatch`), so its supervisor starts it again.
    Supervisor.start_link(children,
      strategy: :rest_for_one,
      name: Ankusa.Gateway.Application.Supervisor
    )
  end
end
