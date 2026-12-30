defmodule AnkusaConsole.Fleet.Probe.Audit do
  @moduledoc """
  The node's audit trail, followed: every change made on the node, by anyone,
  becomes a row of `AnkusaConsole.Activity`, a hint on `"changed"`
  (`AnkusaConsole.Changed`) and, for the changes an operator must see at once,
  an alert (`AnkusaConsole.Alerts`). Every 2 s, and at once on a poke
  (`AnkusaConsole.Fleet.poke(node_ids, :audit)`).

  ## Reading the trail

  `GET /v1/audit` is newest first, and a row's `seq` is commit order: a row
  that lands later never has a smaller `seq`. So the probe keeps the newest row
  it has read, as `{seq, at}`, and never sends `since` (the node's wall clock
  is not commit order, and `since` would cost the node a scan).

    * The first run reads the newest 50 rows as history: they go to
      `Activity`, and nothing is announced or raised for them.
    * Every later run asks `GET /v1/audit?limit=1`. The same row as the one
      kept: nothing new, and that one request is the whole run.
    * A higher `seq`: it reads `limit=200` pages, and asks for the next page
      only while every row of a page is above the kept `seq`, five pages at
      most. When five pages were all new, it records one `console.gap` row
      below them and follows from the newest; the rows it skipped are in the
      node's trail, not here. The rows above the kept `seq` are new.
    * A lower `seq`, the kept `seq` under another `at`, an emptied trail, or a
      new row whose action is `instance.restore`: the node's trail is not the
      one the probe was reading (its volume was replaced, or it was restored
      from a backup). It drops that node's rows from `Activity`, records one
      `console.trail_restarted` row, reads the newest 50 rows as history
      again, and sends `{:changed, kind, :all}` for every kind.

  A run whose request fails records nothing and keeps its place, so the next
  run starts from the same row.

  ## What a new row says

  New rows go to `Activity`, oldest first, then `{:activity, rows}` on
  `"activity"`, then `"changed"`: each distinct `{kind, key}` of the run once,
  or `{kind, :all}` instead when the run holds more than 20 keys of one kind.
  An action maps to a kind by its prefix:

  | Prefix | `{kind, key}` |
  | --- | --- |
  | `rate_limit.`, `quota.`, `tenant.` | `{:tenant, tenant}` (`:all` for a row with no tenant, as `rate_limit.bulk`) |
  | `route.` | `{:route, route id}` |
  | `ip_rules.` | `{:ip_rules, :all}` |
  | `source.` | `{:source, {tenant, name}}` |
  | `replay.` | `{:replay, job id}` |
  | `quarantine.`, `dlq.` | `{:quarantine, node id}`, `{:dlq, node id}` |
  | `config.`, `log_level.` | `{:node_config, node id}`, which also runs the node's config probe |
  | `instance.` | every kind, with `:all` |

  A row `tenant.suspend`, `tenant.resume`, `tenant.quota_warning`,
  `tenant.quota_exceeded` or `tenant.hold_full` whose result is `ok` raises
  the alert of its event type (`io.ankusa.tenant.suspended`, …) with the row's
  `resource` as `subject` and its `at` as `time`: the event the same row
  becomes carries the same two, so the alert is raised once whichever arrives
  first. After a restart of the trail, an `instance.restore` row of the last
  10 minutes raises `io.ankusa.instance.restored`.

  ## The snapshot

  It sets `audit` to `:following` once it reads the trail. A `403` (the service
  token lacks `audit:read`) sets `audit: :forbidden` with the error, and the
  probe asks again every 30 s instead of every 2 s. Any other answer it cannot
  use leaves its place, with the error. A `401` is `{:unauthorized, …}`; no
  answer is `{:unanswered, …}`.
  """

  @behaviour AnkusaConsole.Fleet.Probe

  alias AnkusaConsole.{Activity, Alerts, Api, Changed}
  alias AnkusaConsole.Activity.Row
  alias AnkusaConsole.Api.{Admin, Error}

  @interval_ms 2_000
  @paused_interval_ms 30_000
  @request_timeout_ms 5_000
  @history 50
  @page 200
  @max_pages 5
  @max_keys 20
  @restore_alert_ms 10 * 60 * 1_000

  @kinds [:tenant, :route, :ip_rules, :source, :replay, :quarantine, :dlq, :node_config]

  @alerts %{
    "tenant.suspend" => "io.ankusa.tenant.suspended",
    "tenant.resume" => "io.ankusa.tenant.resumed",
    "tenant.quota_warning" => "io.ankusa.tenant.quota_warning",
    "tenant.quota_exceeded" => "io.ankusa.tenant.quota_exceeded",
    "tenant.hold_full" => "io.ankusa.tenant.hold_full"
  }

  @type sinks :: %{
          activity: GenServer.server(),
          activity_topic: String.t(),
          changed: keyword(),
          alerts: GenServer.server()
        }

  @type state :: %{
          read?: boolean(),
          newest: {pos_integer(), String.t()} | nil,
          paused?: boolean(),
          sinks: sinks()
        }

  @doc "The kinds a `\"changed\"` message of this probe names."
  @spec kinds() :: [atom()]
  def kinds, do: @kinds

  @impl true
  def init(node), do: init(node, [])

  @doc """
  The probe's state for a node, with where it writes: `:activity` (the
  `AnkusaConsole.Activity` server), `:activity_topic` (`"activity"`),
  `:changed` (the options of `AnkusaConsole.Changed.broadcast/3`) and
  `:alerts` (the `AnkusaConsole.Alerts` server).
  """
  @spec init(Api.node_ref() | nil, keyword()) :: state()
  def init(_node, opts) do
    %{
      read?: false,
      newest: nil,
      paused?: false,
      sinks: %{
        activity: Keyword.get(opts, :activity, Activity),
        activity_topic: Keyword.get(opts, :activity_topic, "activity"),
        changed: Keyword.get(opts, :changed, []),
        alerts: Keyword.get(opts, :alerts, Alerts)
      }
    }
  end

  @impl true
  def interval_ms(%{paused?: true}), do: @paused_interval_ms
  def interval_ms(_state), do: @interval_ms

  # The most requests a run makes (the head, five pages, the history after a
  # restart), each with its deadline.
  @impl true
  def timeout_ms(_state), do: (2 + @max_pages) * @request_timeout_ms

  @impl true
  def run(node, credential, state) do
    id = Api.node_id(node)

    result =
      if state.read?,
        do: follow(node, credential, id, state),
        else: history(node, credential, id, state)

    case result do
      {:ok, state} -> {:ok, %{audit: :following}, %{state | paused?: false}}
      {:error, error} -> failed(error, state)
    end
  end

  defp failed(%Error{kind: :unauthorized}, state), do: {:unauthorized, %{}, state}
  defp failed(%Error{kind: :unreachable} = error, state), do: {:unanswered, error, state}

  defp failed(%Error{kind: :forbidden} = error, state),
    do: {:ok, %{audit: :forbidden, last_error: error}, %{state | paused?: true}}

  defp failed(error, state), do: {:ok, %{last_error: error}, state}

  # ── the runs ───────────────────────────────────────────────────────────────

  defp history(node, credential, id, state) do
    with {:ok, %{rows: rows}} <- read(node, credential, id, limit: @history) do
      :ok = Activity.record(rows, state.sinks.activity)
      {:ok, %{state | read?: true, newest: newest(rows)}}
    end
  end

  defp follow(node, credential, id, state) do
    with {:ok, %{rows: head}} <- read(node, credential, id, limit: 1) do
      case compare(state.newest, head) do
        :same -> {:ok, state}
        :newer -> newer(node, credential, id, state)
        :restarted -> restart(node, credential, id, state)
      end
    end
  end

  defp compare(nil, []), do: :same
  defp compare(nil, [_row]), do: :newer
  defp compare(_kept, []), do: :restarted
  defp compare({seq, at}, [%Row{seq: seq, at: at}]), do: :same
  defp compare({seq, _at}, [%Row{seq: head}]) when head > seq, do: :newer
  defp compare(_kept, _head), do: :restarted

  defp newer(node, credential, id, state) do
    kept = state.newest

    with {:ok, ending, new} <- pages(node, credential, id, kept_seq(kept), nil, 1, []) do
      cond do
        restarted?(ending, kept) or Enum.any?(new, &(&1.action == "instance.restore")) ->
          restart(node, credential, id, state)

        new == [] ->
          {:ok, state}

        true ->
          oldest_first = Enum.reverse(new)
          gap? = ending == :gap and hd(oldest_first).seq - 1 > kept_seq(kept)
          rows = if gap?, do: [Row.gap(id, hd(oldest_first)) | oldest_first], else: oldest_first
          announce(rows, id, gap?, state.sinks)
          {:ok, %{state | newest: newest(new)}}
      end
    end
  end

  # The rows above `kept_seq`, newest first, and how the walk ended: on the
  # first row not above it (`{:below, row}`), at the end of the trail
  # (`:end`), or after five pages that were all new (`:gap`).
  defp pages(node, credential, id, kept_seq, cursor, n, acc) do
    params = if cursor, do: [limit: @page, cursor: cursor], else: [limit: @page]

    with {:ok, %{rows: rows, next_cursor: next}} <- read(node, credential, id, params) do
      {above, rest} = Enum.split_while(rows, &(&1.seq > kept_seq))
      acc = [above | acc]

      cond do
        rest != [] -> {:ok, {:below, hd(rest)}, concat(acc)}
        is_nil(next) -> {:ok, :end, concat(acc)}
        n >= @max_pages -> {:ok, :gap, concat(acc)}
        true -> pages(node, credential, id, kept_seq, next, n + 1, acc)
      end
    end
  end

  defp concat(pages), do: pages |> Enum.reverse() |> Enum.concat()

  # The first row not above the kept one must be the kept one.
  defp restarted?({:below, %Row{seq: seq, at: at}}, {seq, at}), do: false
  defp restarted?({:below, _row}, _kept), do: true
  defp restarted?(_ending, _kept), do: false

  defp restart(node, credential, id, state) do
    with {:ok, %{rows: history}} <- read(node, credential, id, limit: @history) do
      now = System.system_time(:millisecond)
      marker = Row.restarted(id, now)
      :ok = Activity.reset(id, [marker | history], state.sinks.activity)
      Activity.broadcast([marker], state.sinks.activity_topic)
      for kind <- @kinds, do: Changed.broadcast(kind, :all, state.sinks.changed)

      for %Row{action: "instance.restore", result: "ok"} = row <- history,
          now - row.at_ms <= @restore_alert_ms,
          do: alert(row, "io.ankusa.instance.restored", id, state.sinks)

      {:ok, %{state | newest: newest(history)}}
    end
  end

  # ── what new rows say ──────────────────────────────────────────────────────

  defp announce(rows, id, gap?, sinks) do
    :ok = Activity.record(rows, sinks.activity)
    Activity.broadcast(rows, sinks.activity_topic)

    changes = if gap?, do: Enum.map(@kinds, &{&1, :all}), else: changes(rows, id)
    for {kind, key} <- changes, do: Changed.broadcast(kind, key, sinks.changed)

    for %Row{result: "ok"} = row <- rows,
        Map.has_key?(@alerts, row.action),
        do: alert(row, Map.fetch!(@alerts, row.action), id, sinks)

    :ok
  end

  defp alert(row, type, id, sinks),
    do:
      Alerts.raise(%{type: type, subject: row.resource, time: row.at, node_id: id}, sinks.alerts)

  @doc """
  The `{kind, key}` pairs a run's rows send on `"changed"`: each distinct pair
  once, in the order first seen, and `{kind, :all}` alone for a kind with
  more than #{@max_keys} keys or a row that does not name its subject.
  """
  @spec changes([Row.t()], String.t()) :: [{atom(), term()}]
  def changes(rows, node_id) do
    pairs = rows |> Enum.flat_map(&change(&1, node_id)) |> Enum.uniq()
    keys = Enum.group_by(pairs, &elem(&1, 0), &elem(&1, 1))

    pairs
    |> Enum.map(&elem(&1, 0))
    |> Enum.uniq()
    |> Enum.flat_map(fn kind ->
      case Map.fetch!(keys, kind) do
        many when length(many) > @max_keys -> [{kind, :all}]
        some -> if :all in some, do: [{kind, :all}], else: Enum.map(some, &{kind, &1})
      end
    end)
  end

  @doc "The `{kind, key}` pairs one row sends on `\"changed\"`."
  @spec change(Row.t(), String.t()) :: [{atom(), term()}]
  def change(%Row{action: action} = row, node_id) when is_binary(action) do
    case action |> String.split(".", parts: 2) |> hd() do
      prefix when prefix in ["rate_limit", "quota", "tenant"] -> [{:tenant, row.tenant || :all}]
      "route" -> [{:route, row.resource || :all}]
      "ip_rules" -> [{:ip_rules, :all}]
      "source" -> [{:source, source_key(row)}]
      "replay" -> [{:replay, row.resource || :all}]
      "quarantine" -> [{:quarantine, node_id}]
      "dlq" -> [{:dlq, node_id}]
      prefix when prefix in ["config", "log_level"] -> [{:node_config, node_id}]
      "instance" -> Enum.map(@kinds, &{&1, :all})
      _other -> []
    end
  end

  def change(_row, _node_id), do: []

  # A source's resource is `<tenant>.<name>`.
  defp source_key(%Row{tenant: tenant, resource: resource})
       when is_binary(tenant) and is_binary(resource) do
    case String.split_at(resource, byte_size(tenant) + 1) do
      {prefix, name} when prefix == tenant <> "." and name != "" -> {tenant, name}
      _other -> :all
    end
  end

  defp source_key(_row), do: :all

  # ── requests ───────────────────────────────────────────────────────────────

  # A page of rows, newest first, each read once into a `Row`; a row the
  # console cannot read (no positive `seq`, an `at` that is not a time) makes
  # the page unexpected.
  defp read(node, credential, id, params) do
    case Admin.list_audit(node, credential, params, timeout_ms: @request_timeout_ms) do
      {:ok, %{body: %{"entries" => entries} = body}} when is_list(entries) ->
        rows = for entry <- entries, {:ok, row} <- [Row.from_json(id, entry)], do: row

        if length(rows) == length(entries),
          do: {:ok, %{rows: rows, next_cursor: body["next_cursor"]}},
          else: {:error, unexpected(id)}

      {:ok, _other} ->
        {:error, unexpected(id)}

      {:error, error} ->
        {:error, error}
    end
  end

  defp unexpected(id),
    do: %Error{kind: :unexpected, node_id: id, status: 200, reason: :audit_body}

  defp newest([%Row{seq: seq, at: at} | _rest]), do: {seq, at}
  defp newest([]), do: nil

  defp kept_seq(nil), do: 0
  defp kept_seq({seq, _at}), do: seq
end
