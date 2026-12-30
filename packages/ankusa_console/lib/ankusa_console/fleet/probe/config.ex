defmodule AnkusaConsole.Fleet.Probe.Config do
  @moduledoc """
  What the node is and where its state lives: `GET /health` (2 s), then
  `GET /v1/config` (5 s), every 60 s, and at once when the node's config may
  have changed (`{:changed, :node_config, id}`, which the poller turns into a
  run of this probe).

  It sets `facts` (`AnkusaConsole.Fleet.Facts.derive/2`) and drops both
  bodies: no snapshot holds a node's config. An answer it cannot use leaves the
  facts it had, with the error, except a `403`: a service token that may not
  read the config cannot know the node's roles or stores, so `facts` is `nil`.
  A `401` is `{:unauthorized, …}`; no answer is `{:unanswered, …}`.
  """

  @behaviour AnkusaConsole.Fleet.Probe

  alias AnkusaConsole.Api.{Admin, Error}
  alias AnkusaConsole.Fleet.Facts

  @interval_ms 60_000
  @health_timeout_ms 2_000
  @config_timeout_ms 5_000

  @impl true
  def init(_node), do: nil

  @impl true
  def interval_ms(_state), do: @interval_ms

  @impl true
  def timeout_ms(_state), do: @health_timeout_ms + @config_timeout_ms

  @impl true
  def run(node, credential, state) do
    with {:ok, %{body: health}} <-
           Admin.get_health(node, credential, timeout_ms: @health_timeout_ms),
         {:ok, %{body: config}} <-
           Admin.get_config(node, credential, timeout_ms: @config_timeout_ms) do
      {:ok, %{facts: Facts.derive(health, config)}, state}
    else
      {:error, error} -> failed(error, state)
    end
  end

  defp failed(%Error{kind: :unauthorized}, state), do: {:unauthorized, %{}, state}
  defp failed(%Error{kind: :unreachable} = error, state), do: {:unanswered, error, state}

  defp failed(%Error{kind: :forbidden} = error, state),
    do: {:ok, %{facts: nil, last_error: error}, state}

  defp failed(error, state), do: {:ok, %{last_error: error}, state}
end
