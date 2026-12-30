defmodule AnkusaConsole.DeadLetters do
  @moduledoc """
  Dead letters: the deliveries a dispatch node gave up on. Each dispatch node
  keeps its own, so they are read one node at a time.

    * `page/5`: a page of one node's `GET /v1/dlq`, newest first, under the
      operator's credential. The node pages with an opaque cursor of its own,
      and examines at most 10 000 dead keys a call: a filter that matches
      little can make a page short, or empty, while more follow (`short`).
    * `counts/0`: each dispatch node's number of dead letters, from the
      `dlq_rows` gauge of its snapshot (`AnkusaConsole.Fleet.Probe.Metrics`),
      so the tabs of the page cost no request.

  Bodies are never returned: a node lists a dead letter's metadata only.
  """

  alias AnkusaConsole.Api.{Admin, Error}
  alias AnkusaConsole.{Credential, Fleet}
  alias AnkusaConsole.Fleet.{Node, Snapshot, Targets}

  @page_limit 100
  @filters [:tenant, :source_id, :sink, :error_class, :since]

  @typedoc """
  What a page is filtered by, as the node takes it: `tenant`, `source_id`,
  `sink` (the sink's position in its source, from 0), `error_class`
  (`permanent`, `throttled`, `transient`) and `since` (unix milliseconds, an
  inclusive lower bound on when the hook was dead-lettered). A key that is
  absent, `nil` or `""` is not sent.
  """
  @type filters :: %{optional(atom()) => String.t() | integer() | nil}

  @typedoc """
  A page of one node's dead letters: its entries as the node wrote them
  (string keys), the node's cursor for the next page (`nil` on the last),
  the number of matches when the node knows it without a scan, and whether
  the page is short of #{@page_limit} while more follow.
  """
  @type page :: %{
          node_id: String.t(),
          entries: [map()],
          next_cursor: String.t() | nil,
          total: non_neg_integer() | nil,
          short: boolean()
        }

  @typedoc """
  A dispatch node's tab: its dead letters by its last metrics scrape (`nil`
  before one, or when its facts are not known), and why its facts are not
  known (`nil` when they are).
  """
  @type count :: %{
          node_id: String.t(),
          rows: non_neg_integer() | nil,
          unknown: Targets.unknown() | nil
        }

  @doc "The filters a page takes."
  @spec filters() :: [atom()]
  def filters, do: @filters

  @doc """
  A page of the dead letters of the node `node_id`: #{@page_limit} at most,
  filtered by `filters`, after `cursor` (the `next_cursor` of the previous
  page, `nil` for the first), read with `credential`.

  An id the fleet does not have is `{:error, %Api.Error{kind: :not_found}}`
  without a request; a node the liveness probe calls unreachable is not
  asked (`AnkusaConsole.Fleet.read_each/3`). The node's own refusals pass
  through: `400 invalid_filter` (with the `field` it refused, `cursor` for a
  cursor it did not give), `403` with the scope, `409 role_not_enabled` on a
  node without the dispatch role. A `200` that is not a page of dead letters
  is `:unexpected`.

  Options: `:node` (the `%Fleet.Node{}` to ask, in place of the fleet's node
  of that id), `:statuses`.
  """
  @spec page(Credential.t(), String.t(), filters(), String.t() | nil, keyword()) ::
          {:ok, page()} | {:error, Error.t()}
  def page(%Credential{} = credential, node_id, filters, cursor, opts \\ [])
      when is_binary(node_id) and is_map(filters) and (is_nil(cursor) or is_binary(cursor)) do
    case Keyword.get_lazy(opts, :node, fn -> Fleet.node(node_id) end) do
      %Node{} = node -> read_page(credential, node, filters, cursor, opts)
      nil -> {:error, no_node(node_id)}
    end
  end

  defp read_page(credential, node, filters, cursor, opts) do
    statuses = Keyword.get_lazy(opts, :statuses, &Fleet.statuses/0)
    params = [limit: @page_limit, cursor: cursor] ++ for(key <- @filters, do: {key, filters[key]})

    [{id, result}] =
      Fleet.read_each([node], &Admin.list_dead_letters(&1, credential, params),
        statuses: statuses
      )

    answer(id, result)
  end

  defp answer(id, {:ok, %{status: status, body: %{"entries" => entries} = body}})
       when is_list(entries) do
    next = body["next_cursor"]
    total = body["total"]

    if Enum.all?(entries, &entry?/1) and (is_nil(next) or is_binary(next)) and
         (is_nil(total) or is_integer(total)) do
      {:ok,
       %{
         node_id: id,
         entries: entries,
         next_cursor: next,
         total: total,
         short: next != nil and length(entries) < @page_limit
       }}
    else
      {:error, %Error{kind: :unexpected, node_id: id, status: status, body: body}}
    end
  end

  defp answer(id, {:ok, %{status: status, body: body}}),
    do: {:error, %Error{kind: :unexpected, node_id: id, status: status, body: body}}

  defp answer(_id, {:error, %Error{}} = error), do: error

  defp entry?(%{"id" => id, "dead_lettered_at" => at}) when is_binary(id) and is_integer(at),
    do: true

  defp entry?(_entry), do: false

  defp no_node(node_id) do
    %Error{
      kind: :not_found,
      node_id: node_id,
      code: "node_not_found",
      message: "The fleet has no node #{node_id}."
    }
  end

  @doc """
  The key of an entry on a page: its envelope id and its sink's position,
  `"<id>-<sink>"`, since one hook dead on two sinks is two entries; the id
  alone when the node did not record the sink.
  """
  @spec entry_key(map()) :: String.t()
  def entry_key(%{"id" => id, "sink" => sink}) when is_integer(sink), do: "#{id}-#{sink}"
  def entry_key(%{"id" => id}), do: id

  @doc """
  Each dispatch node's tab, in node id order: the nodes of the `:replays`
  targets (`AnkusaConsole.Fleet.Targets`: role `dispatch`, and a node whose
  facts are not known, as a group of its own), with the `dlq_rows` gauge of
  its snapshot.
  """
  @spec counts() :: [count()]
  def counts, do: counts(for node <- Fleet.nodes(), do: {node, Fleet.snapshot(node.id)})

  @doc "`counts/0` over the nodes given with their snapshots (`nil` for none yet)."
  @spec counts([{Node.t(), Snapshot.t() | nil}]) :: [count()]
  def counts(nodes) when is_list(nodes) do
    snapshots = Map.new(nodes, fn {node, snapshot} -> {node.id, snapshot} end)
    known = for {node, snapshot} <- nodes, do: {node, Targets.known(snapshot)}
    {:ok, groups} = Targets.groups(:replays, known)

    for %Targets.Group{nodes: [node | _], unknown: unknown} <- groups do
      %{node_id: node.id, rows: rows(unknown, snapshots[node.id]), unknown: unknown}
    end
  end

  defp rows(nil, %Snapshot{gauges: %{dlq_rows: rows}}) when is_number(rows), do: round(rows)
  defp rows(_unknown, _snapshot), do: nil
end
