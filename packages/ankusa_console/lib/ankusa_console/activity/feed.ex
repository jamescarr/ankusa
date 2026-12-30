defmodule AnkusaConsole.Activity.Feed do
  @moduledoc """
  What the Activity page's list of changes shows, and how it reads further
  back than the rows the console keeps.

  ## Groups

  A row of the list is a group of audit rows (`group/1`): the rows one write
  of the console left on every node it reached, which share a `console.`
  request id and an action, are one group; every other row is a group of its
  own. A group is `%{id, key, at_ms, lead, rows}`: `rows` newest first, `lead`
  the newest, `at_ms` the lead's, `id` its DOM id.

  ## Older rows

  `older/4` asks each node for the page of its trail below a cursor:
  `GET /v1/audit?cursor=<seq>&limit=100`, with the filters `tenant`, `actor`
  and `action` (an exact action: the node has no prefix match). A node skips
  rows the filters do not match within its scan budget and may answer an
  empty page with a `next_cursor`: that cursor is followed, three times at
  most.

  Two nodes' histories are not the same length, so their pages do not end at
  the same time. `cut/1` shows each node's rows down to the cut, the newest of
  the oldest row times among the nodes that returned a full page (one with a
  `next_cursor`), and gives each node's next cursor: the `seq` of the last row
  it showed. A node whose rows are older than the cut is asked for them again
  next time, so no row is ever skipped between two presses.
  """

  import Kernel, except: [node: 1]

  alias AnkusaConsole.Activity.Row
  alias AnkusaConsole.Api.{Admin, Error}
  alias AnkusaConsole.{Credential, Fleet}
  alias AnkusaConsole.Fleet.Node

  @page 100
  @follows 3
  @request_timeout_ms 5_000
  # Every request a node's walk makes, each with its deadline, and a margin.
  @timeout_ms (1 + @follows) * @request_timeout_ms + 2_000
  @markers ["console.gap", "console.trail_restarted"]
  @filters [:tenant, :actor, :action]

  @typedoc "A group's key: the write it belongs to, or the one row it is."
  @type key ::
          {:request, String.t(), String.t() | nil}
          | {:row, Row.key(), String.t() | nil}

  @typedoc "A row of the list."
  @type group :: %{
          id: String.t(),
          key: key(),
          at_ms: integer(),
          lead: Row.t(),
          rows: [Row.t()]
        }

  @typedoc "One node's page, newest first, and its next cursor."
  @type page :: %{rows: [Row.t()], next: pos_integer() | nil}

  @typedoc "What `older/4` and `cut/1` return."
  @type older :: %{
          rows: [Row.t()],
          cursors: %{String.t() => pos_integer()},
          done: [String.t()],
          failed: [{String.t(), Error.t()}]
        }

  @doc "The rows per node `older/4` asks for."
  @spec page_size() :: pos_integer()
  def page_size, do: @page

  @doc """
  A row's group key: `{:request, request_id, action}` for a row of a console
  write, else the row's own key and action (a console's `console.gap` row may
  share a key with a node's row it is placed beside).
  """
  @spec key(Row.t()) :: key()
  def key(%Row{request_id: "console." <> _rest = request_id, action: action}),
    do: {:request, request_id, action}

  def key(%Row{action: action} = row), do: {:row, Row.key(row), action}

  @doc "A group's DOM id: `chg-` and 16 URL-safe characters of its key's hash."
  @spec dom_id(key()) :: String.t()
  def dom_id(key) do
    <<hash::binary-size(12), _rest::binary>> = :crypto.hash(:sha256, :erlang.term_to_binary(key))
    "chg-" <> Base.url_encode64(hash, padding: false)
  end

  @doc """
  The rows, in any order, as groups, newest first: each group at the place of
  its newest row.
  """
  @spec group([Row.t()]) :: [group()]
  def group(rows) when is_list(rows) do
    {order, by_key} =
      rows
      |> Enum.sort_by(&Row.key/1, :desc)
      |> Enum.reduce({[], %{}}, fn row, {order, by_key} ->
        key = key(row)

        case by_key do
          %{^key => kept} -> {order, Map.put(by_key, key, [row | kept])}
          _new -> {[key | order], Map.put(by_key, key, [row])}
        end
      end)

    order
    |> Enum.reverse()
    |> Enum.map(&new(&1, by_key |> Map.fetch!(&1) |> Enum.reverse()))
  end

  @doc "A group of `rows`, given newest first, under `key`."
  @spec new(key(), [Row.t(), ...]) :: group()
  def new(key, [lead | _rest] = rows),
    do: %{id: dom_id(key), key: key, at_ms: lead.at_ms, lead: lead, rows: rows}

  @doc "A row's reference in an address: `<at_ms>.<seq>.<node_id>`."
  @spec ref(Row.t()) :: String.t()
  def ref(%Row{at_ms: at_ms, seq: seq, node_id: node_id}), do: "#{at_ms}.#{seq}.#{node_id}"

  @doc "The row key a reference names, or `:error`."
  @spec parse_ref(term()) :: {:ok, Row.key()} | :error
  def parse_ref(ref) when is_binary(ref) do
    with [at, seq, node_id] when node_id != "" <- String.split(ref, ".", parts: 3),
         {at_ms, ""} <- Integer.parse(at),
         {seq, ""} when seq >= 0 <- Integer.parse(seq) do
      {:ok, {at_ms, node_id, seq}}
    else
      _other -> :error
    end
  end

  def parse_ref(_ref), do: :error

  @doc "Whether the row is one the console wrote itself (a gap, a restarted trail)."
  @spec marker?(Row.t()) :: boolean()
  def marker?(%Row{action: action}), do: action in @markers

  @doc "The lowest `seq` of each node's rows, the console's own rows left out."
  @spec cursors([Row.t()]) :: %{String.t() => non_neg_integer()}
  def cursors(rows) do
    Enum.reduce(rows, %{}, fn row, acc ->
      if marker?(row),
        do: acc,
        else: Map.update(acc, row.node_id, row.seq, &min(&1, row.seq))
    end)
  end

  @doc """
  Each node's rows below its cursor (`nil`: its newest), with `filters`
  (`:tenant`, `:actor`, `:action`, sent as given), all nodes at once, through
  `cut/1`. Option `:statuses`, for `AnkusaConsole.Fleet.read_each/3`.
  """
  @spec older(Credential.t(), [{Node.t(), pos_integer() | nil}], keyword(), keyword()) :: older()
  def older(%Credential{} = credential, asks, filters, opts \\ []) when is_list(asks) do
    cursors = Map.new(asks, fn {node, cursor} -> {node.id, cursor} end)

    params =
      for key <- @filters,
          value = Keyword.get(filters, key),
          value not in [nil, ""],
          do: {key, value}

    asks
    |> Enum.map(&elem(&1, 0))
    |> Fleet.read_each(
      &walk(&1, credential, Map.fetch!(cursors, &1.id), params, 0),
      [timeout_ms: @timeout_ms] ++ Keyword.take(opts, [:statuses])
    )
    |> cut()
  end

  defp walk(node, credential, cursor, params, follows) do
    query = [limit: @page] ++ if(cursor, do: [cursor: cursor], else: []) ++ params

    with {:ok, page} <- read(node, credential, query) do
      if page.rows == [] and page.next != nil and follows < @follows,
        do: walk(node, credential, page.next, params, follows + 1),
        else: {:ok, page}
    end
  end

  defp read(node, credential, query) do
    id = node.id

    case Admin.list_audit(node, credential, query, timeout_ms: @request_timeout_ms) do
      {:ok, %{body: %{"entries" => entries} = body}} when is_list(entries) ->
        rows = for entry <- entries, {:ok, row} <- [Row.from_json(id, entry)], do: row

        with true <- length(rows) == length(entries),
             {:ok, next} <- next_cursor(body["next_cursor"]) do
          {:ok, %{rows: rows, next: next}}
        else
          _unreadable -> {:error, unexpected(id)}
        end

      {:ok, _other} ->
        {:error, unexpected(id)}

      {:error, error} ->
        {:error, error}
    end
  end

  defp next_cursor(nil), do: {:ok, nil}

  defp next_cursor(cursor) when is_binary(cursor) do
    case Integer.parse(cursor) do
      {seq, ""} when seq > 0 -> {:ok, seq}
      _other -> :error
    end
  end

  defp next_cursor(seq) when is_integer(seq) and seq > 0, do: {:ok, seq}
  defp next_cursor(_cursor), do: :error

  defp unexpected(id),
    do: %Error{kind: :unexpected, node_id: id, status: 200, reason: :audit_body}

  @doc """
  The rows to show of each node's page, and where each node goes on from (the
  module doc). `pages` is `[{node_id, {:ok, page} | {:error, error}}]`, a
  page's rows newest first.
  """
  @spec cut([{String.t(), {:ok, page()} | {:error, Error.t()}}]) :: older()
  def cut(pages) do
    answered = for {id, {:ok, page}} <- pages, do: {id, page}

    cut =
      answered
      |> Enum.filter(fn {_id, page} -> page.rows != [] and page.next != nil end)
      |> Enum.map(fn {_id, page} -> List.last(page.rows).at_ms end)
      |> Enum.max(fn -> nil end)

    shown = for {id, page} <- answered, do: {id, page, shown(page.rows, cut)}

    cursors =
      for {id, page, rows} <- shown, cursor = cursor(page, rows), into: %{}, do: {id, cursor}

    done =
      for {id, page, rows} <- shown,
          page.next == nil and length(rows) == length(page.rows),
          do: id

    %{
      rows: shown |> Enum.flat_map(&elem(&1, 2)) |> Enum.sort_by(&Row.key/1, :desc),
      cursors: cursors,
      done: done,
      failed: for({id, {:error, error}} <- pages, do: {id, error})
    }
  end

  # A node's rows down to the last one at or after the cut: a prefix of its
  # page in `seq` order, so its lowest shown `seq` skips nothing.
  defp shown(rows, nil), do: rows

  defp shown(rows, cut) do
    case rows |> Enum.with_index() |> Enum.filter(fn {row, _i} -> row.at_ms >= cut end) do
      [] -> []
      kept -> Enum.take(rows, (kept |> List.last() |> elem(1)) + 1)
    end
  end

  defp cursor(_page, [_ | _] = rows), do: List.last(rows).seq
  defp cursor(%{rows: [], next: next}, []), do: next
  defp cursor(_page, []), do: nil
end
