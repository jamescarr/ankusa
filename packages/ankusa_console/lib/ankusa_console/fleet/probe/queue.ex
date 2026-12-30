defmodule AnkusaConsole.Fleet.Probe.Queue do
  @moduledoc """
  The node's queue: `GET /v1/wal` every 5 s.

  It sets `wal` to `%{next_seq, hooks, deliveries, disk_bytes}` (`next_seq`
  exact, `hooks` and `deliveries` the store's estimates; each `nil` when the
  node did not give it, as when its store is unreachable), or `:disabled` on a
  node that runs `wal.type: none` (`409 wal_disabled`). A `403` (the service
  token lacks `metrics:read`) sets `wal` to `nil` with the error; any other
  answer it cannot use leaves `wal` as it was, with the error. A `401` is
  `{:unauthorized, …}`; no answer is `{:unanswered, …}`.
  """

  @behaviour AnkusaConsole.Fleet.Probe

  alias AnkusaConsole.Api.{Admin, Error}

  @interval_ms 5_000
  @timeout_ms 5_000

  @impl true
  def init(_node), do: nil

  @impl true
  def interval_ms(_state), do: @interval_ms

  @impl true
  def timeout_ms(_state), do: @timeout_ms

  @impl true
  def run(node, credential, state) do
    case Admin.get_wal(node, credential, timeout_ms: @timeout_ms) do
      {:ok, %{body: body}} -> {:ok, %{wal: wal(body["wal"])}, state}
      {:error, %Error{kind: :conflict, code: "wal_disabled"}} -> {:ok, %{wal: :disabled}, state}
      {:error, %Error{kind: :unauthorized}} -> {:unauthorized, %{}, state}
      {:error, %Error{kind: :unreachable} = error} -> {:unanswered, error, state}
      {:error, %Error{kind: :forbidden} = error} -> {:ok, %{wal: nil, last_error: error}, state}
      {:error, error} -> {:ok, %{last_error: error}, state}
    end
  end

  defp wal(%{} = wal) do
    %{
      next_seq: count(wal["next_seq"]),
      hooks: count(wal["hooks"]),
      deliveries: count(wal["deliveries"]),
      disk_bytes: count(wal["disk_bytes"])
    }
  end

  defp wal(_wal), do: wal(%{})

  defp count(n) when is_integer(n) and n >= 0, do: n
  defp count(_n), do: nil
end
