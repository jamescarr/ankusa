defmodule AnkusaConsole.Fleet.Probe.Liveness do
  @moduledoc """
  Is the node there, and is it ready: `GET /health`, then `GET /ready`, every
  5 s, each request given 2 s.

  `/health` sets `health` (the instance, the version, the roles, sorted) and
  `checked_at_ms`; no answer is a miss, and three in a row make the node
  unreachable (`AnkusaConsole.Fleet.Snapshot.status/3`). `/ready` sets
  `ready`: `status` (`:ready`, `:unavailable` or `:draining`), every check the
  node listed with its state, and the reasons it gave, as the node wrote them
  (`Ankusa.Health`). A node that answers `/health` and not `/ready` is
  reachable and `ready` is `nil`, with the error. A `401` on either is
  `{:unauthorized, …}`.

  Nothing a node sends becomes an atom, and what is kept is bounded: 8 roles,
  16 checks, 16 reasons.
  """

  @behaviour AnkusaConsole.Fleet.Probe

  alias AnkusaConsole.Api.{Admin, Error}

  @interval_ms 5_000
  @request_timeout_ms 2_000
  @max_roles 8
  @max_checks 16

  @impl true
  def init(_node), do: nil

  @impl true
  def interval_ms(_state), do: @interval_ms

  @impl true
  def timeout_ms(_state), do: 2 * @request_timeout_ms

  @impl true
  def run(node, credential, state) do
    case Admin.get_health(node, credential, timeout_ms: @request_timeout_ms) do
      {:ok, %{body: body}} ->
        fields = %{health: health(body), checked_at_ms: System.system_time(:millisecond)}
        ready(node, credential, fields, state)

      {:error, %Error{kind: :unauthorized}} ->
        {:unauthorized, %{}, state}

      {:error, error} ->
        {:unanswered, error, state}
    end
  end

  defp ready(node, credential, fields, state) do
    case Admin.get_ready(node, credential, timeout_ms: @request_timeout_ms) do
      {:ok, %{body: body}} -> {:ok, Map.put(fields, :ready, readiness(body)), state}
      {:error, %Error{kind: :unauthorized}} -> {:unauthorized, fields, state}
      {:error, error} -> {:ok, Map.merge(fields, %{ready: nil, last_error: error}), state}
    end
  end

  defp health(body) do
    %{
      instance: text(body["instance"]),
      version: text(body["version"]),
      roles: roles(body["roles"])
    }
  end

  defp roles(roles) when is_list(roles) do
    roles
    |> Enum.filter(&is_binary/1)
    |> Enum.take(@max_roles)
    |> Enum.map(&copy/1)
    |> Enum.sort()
  end

  defp roles(_roles), do: []

  defp readiness(body) do
    %{
      status: ready_status(body["status"]),
      checks: entries(Map.drop(body, ["status", "instance", "reasons"])),
      reasons: entries(body["reasons"])
    }
  end

  defp ready_status("ready"), do: :ready
  defp ready_status("draining"), do: :draining
  defp ready_status(_status), do: :unavailable

  defp entries(%{} = map) do
    map
    |> Enum.filter(fn {key, value} -> is_binary(key) and is_binary(value) end)
    |> Enum.sort()
    |> Enum.take(@max_checks)
    |> Map.new(fn {key, value} -> {copy(key), copy(value)} end)
  end

  defp entries(_other), do: %{}

  defp text(value) when is_binary(value), do: copy(value)
  defp text(_value), do: nil

  # A snapshot outlives the response: keep no reference into its body.
  defp copy(binary), do: :binary.copy(binary)
end
