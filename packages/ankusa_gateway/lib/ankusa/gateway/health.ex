defmodule Ankusa.Gateway.Health do
  @moduledoc """
  The gateway's `GET /ready`: `%{status: "ready", instance: "<name>",
  gateway: "ok"}` while the gateway runs, with `authorizers: %{name => "ok" |
  "not_ready"}` for every authorizer that exports `ready?/3`. A `not_ready`
  one makes the answer `503` with `status: "unavailable"`: only an authorizer
  that cannot decide anything until it has loaded (a `table` snapshot before
  its first load) ever says so, and only for a bounded time. An authorizer
  whose backend is down is not a readiness matter: its requests fail closed,
  per policy step.

  A gateway being stopped (`Ankusa.Gateway.drain/1`) answers `503` with
  `status: "draining"`, `drain: "draining"` and `reasons: %{drain:
  "shutting_down"}`, so a load balancer sends it nothing new before its
  listener closes.
  """

  @doc """
  Start answering `/ready` with `503` and `status: "draining"`. It stays that
  way until the gateway starts again (its supervisor clears it when it
  initialises).
  """
  @spec drain(atom()) :: :ok
  def drain(instance), do: :persistent_term.put(drain_key(instance), true)

  @doc "Whether `drain/1` has been called for `instance` since its gateway last started."
  @spec draining?(atom()) :: boolean()
  def draining?(instance), do: :persistent_term.get(drain_key(instance), false)

  @doc false
  # Erasing a `:persistent_term` scans every process (a global GC), so the key is
  # only erased when it is there: a gateway that never drained pays nothing.
  @spec undrain(atom()) :: :ok
  def undrain(instance) do
    if draining?(instance), do: :persistent_term.erase(drain_key(instance))
    :ok
  end

  defp drain_key(instance), do: {__MODULE__, :draining, instance}

  @doc "The readiness of `instance`'s gateway: `{:ok, body}` (`200`) or `{:error, body}` (`503`)."
  @spec ready(atom()) :: {:ok, map()} | {:error, map()}
  def ready(instance) do
    authorizers = authorizers(instance)
    not_ready? = Enum.any?(authorizers, fn {_name, state} -> state == "not_ready" end)

    body =
      %{status: "ready", instance: to_string(instance), gateway: "ok"}
      |> then(&if authorizers == %{}, do: &1, else: Map.put(&1, :authorizers, authorizers))

    cond do
      draining?(instance) ->
        {:error,
         Map.merge(body, %{
           status: "draining",
           drain: "draining",
           reasons: %{drain: "shutting_down"}
         })}

      not_ready? ->
        {:error, %{body | status: "unavailable"}}

      true ->
        {:ok, body}
    end
  end

  defp authorizers(instance) do
    case Ankusa.Gateway.fetch_config(instance) do
      {:ok, gateway} ->
        for {name, %{module: module, state: state}} <- gateway.authz.authorizers,
            function_exported?(module, :ready?, 3),
            into: %{},
            do: {name, if(module.ready?(instance, name, state), do: "ok", else: "not_ready")}

      :error ->
        %{}
    end
  end
end
