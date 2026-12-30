defmodule AnkusaConsole.Activity.Row do
  @moduledoc """
  One row of a node's audit trail as the console keeps it: the node's fields
  (`GET /v1/audit`), the node it came from, and `at_ms`, its `at` parsed.

  Every binary is copied out of the response it came from, so a kept row
  never holds a node's whole answer in memory.
  """

  @enforce_keys [:node_id, :seq, :at_ms, :at]
  defstruct [
    :node_id,
    :seq,
    :at_ms,
    :at,
    :actor,
    :action,
    :tenant,
    :resource,
    :request_id,
    :result,
    :remote_ip,
    :revision,
    :detail,
    :before_hash,
    :after_hash
  ]

  @type t :: %__MODULE__{
          node_id: String.t(),
          seq: non_neg_integer(),
          at_ms: integer(),
          at: String.t(),
          actor: String.t() | nil,
          action: String.t() | nil,
          tenant: String.t() | nil,
          resource: String.t() | nil,
          request_id: String.t() | nil,
          result: String.t() | nil,
          remote_ip: String.t() | nil,
          revision: integer() | nil,
          detail: map() | nil,
          before_hash: String.t() | nil,
          after_hash: String.t() | nil
        }

  @strings ~w(actor action tenant resource request_id result remote_ip before_hash after_hash)a

  @typedoc "A row's key in the activity table."
  @type key :: {integer(), String.t(), non_neg_integer()}

  @doc "The row's key in the activity table: time order across nodes."
  @spec key(t()) :: key()
  def key(%__MODULE__{at_ms: at_ms, node_id: node_id, seq: seq}), do: {at_ms, node_id, seq}

  @doc """
  The row as the node wrote it: the fields of a `GET /v1/audit` entry, under
  their names.
  """
  @spec to_json(t()) :: %{String.t() => term()}
  def to_json(%__MODULE__{} = row) do
    %{
      "seq" => row.seq,
      "at" => row.at,
      "actor" => row.actor,
      "remote_ip" => row.remote_ip,
      "action" => row.action,
      "tenant" => row.tenant,
      "resource" => row.resource,
      "before_hash" => row.before_hash,
      "after_hash" => row.after_hash,
      "request_id" => row.request_id,
      "result" => row.result,
      "revision" => row.revision,
      "detail" => row.detail
    }
  end

  @doc """
  A row of `GET /v1/audit` from `node_id`, or `:error` when its `seq` is not a
  positive integer or its `at` is not an ISO 8601 time.
  """
  @spec from_json(String.t(), term()) :: {:ok, t()} | :error
  def from_json(node_id, %{"seq" => seq, "at" => at} = json)
      when is_integer(seq) and seq > 0 and is_binary(at) do
    case DateTime.from_iso8601(at) do
      {:ok, time, _offset} ->
        strings = Map.new(@strings, &{&1, string(json[Atom.to_string(&1)])})

        {:ok,
         struct!(
           __MODULE__,
           Map.merge(strings, %{
             node_id: node_id,
             seq: seq,
             at_ms: DateTime.to_unix(time, :millisecond),
             at: :binary.copy(at),
             revision: if(is_integer(json["revision"]), do: json["revision"]),
             detail: if(is_map(json["detail"]), do: copy(json["detail"]))
           })
         )}

      {:error, _reason} ->
        :error
    end
  end

  def from_json(_node_id, _json), do: :error

  @doc """
  The console's row for rows it jumped over on `node_id`: placed just below
  `lowest`, the oldest row it did read.
  """
  @spec gap(String.t(), t()) :: t()
  def gap(node_id, %__MODULE__{} = lowest) do
    %__MODULE__{
      node_id: node_id,
      seq: max(lowest.seq - 1, 0),
      at_ms: lowest.at_ms,
      at: lowest.at,
      actor: "console",
      action: "console.gap",
      result: "ok"
    }
  end

  @doc "The console's row saying `node_id`'s trail is not the one it was reading."
  @spec restarted(String.t(), integer()) :: t()
  def restarted(node_id, now_ms) do
    %__MODULE__{
      node_id: node_id,
      seq: 0,
      at_ms: now_ms,
      at: now_ms |> DateTime.from_unix!(:millisecond) |> DateTime.to_iso8601(),
      actor: "console",
      action: "console.trail_restarted",
      result: "ok"
    }
  end

  defp string(value) when is_binary(value), do: :binary.copy(value)
  defp string(_value), do: nil

  defp copy(value) when is_binary(value), do: :binary.copy(value)
  defp copy(value) when is_map(value), do: Map.new(value, fn {k, v} -> {copy(k), copy(v)} end)
  defp copy(value) when is_list(value), do: Enum.map(value, &copy/1)
  defp copy(value), do: value
end
