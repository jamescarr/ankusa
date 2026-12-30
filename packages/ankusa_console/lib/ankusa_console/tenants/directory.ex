defmodule AnkusaConsole.Tenants.Directory do
  @moduledoc """
  The lists of tenants a fleet can give. No Ankusa endpoint lists a fleet's
  tenants or its suspensions, so the console starts from what the nodes do
  serve:

    * `limits_page/3`: the tenants with a limit of their own, a page of each
      node's `GET /v1/rate-limits` (one node of each target group of
      `:limits`), merged in name order, each with whether the nodes agree;
    * `busiest/0`: the tenants the nodes' metrics name as the busiest, from
      the snapshots (`AnkusaConsole.Fleet.Probe.Metrics`), merged;
    * `recent_suspensions/2`: the tenants whose latest suspension row in a
      node's newest 10 000 audit rows is a suspension, each confirmed with the
      tenant's usage on the node whose row it is.

  Any other tenant is opened by its id (`tenant_id/1`).
  """

  alias AnkusaConsole.{Api, Credential, Fleet}
  alias AnkusaConsole.Api.{Admin, Error}
  alias AnkusaConsole.Fleet.{Convergence, Node, Snapshot}
  alias AnkusaConsole.Fleet.Targets.Group

  @page_limit 100
  @audit_limit 100
  @max_suspended 50
  @confirm_concurrency 8
  @confirm_deadline_ms 10_000
  @confirm_request_ms 5_000
  # Two audit reads one after the other, each with a read's deadline.
  @audit_reads_ms 14_000
  @busiest_max 20
  @task_supervisor AnkusaConsole.TaskSupervisor

  @refused_id "A tenant id is 1 to 64 letters, digits, hyphens or underscores."

  @typedoc "A tenant of the custom-limits list: its limit when the nodes agree, and whether they do."
  @type limit_entry :: %{
          tenant: String.t(),
          limit: map() | nil,
          convergence: Convergence.t()
        }

  @typedoc "A page of the custom-limits list."
  @type limits_page :: %{
          entries: [limit_entry()],
          next_cursor: String.t() | nil,
          default: Convergence.t(),
          asked: [String.t()],
          failed: [{String.t(), Error.t()}]
        }

  @typedoc "A busy tenant: its numbers summed over the nodes that list it."
  @type busy :: %{
          tenant: String.t(),
          pending: number(),
          inflight: number(),
          ingest_rate: float(),
          nodes: [String.t()]
        }

  @typedoc "A tenant whose latest suspension row is a suspension."
  @type suspended :: %{
          tenant: String.t(),
          node_id: String.t(),
          nodes: [String.t()],
          mode: String.t() | nil,
          reason: String.t() | nil,
          since: String.t() | nil,
          at: String.t(),
          actor: String.t() | nil,
          confirmed: boolean()
        }

  @typedoc "The recent suspensions, and the nodes asked and those that did not answer."
  @type suspensions :: %{
          entries: [suspended()],
          asked: [String.t()],
          failed: [{String.t(), Error.t()}],
          truncated: boolean()
        }

  @doc """
  The tenant id an operator typed, trimmed: `{:ok, id}` when a node accepts
  it (`[A-Za-z0-9_-]{1,64}`), else `{:error, sentence}`.
  """
  @spec tenant_id(term()) :: {:ok, String.t()} | {:error, String.t()}
  def tenant_id(input) when is_binary(input) do
    id = String.trim(input)
    if Api.identity?(id), do: {:ok, id}, else: {:error, @refused_id}
  end

  def tenant_id(_input), do: {:error, @refused_id}

  # ── custom limits ──────────────────────────────────────────────────────────

  @doc """
  A page of the tenants with a limit of their own: one node of each target
  group of `:limits` asked for #{@page_limit} tenants after `cursor` (`nil`
  for the first page), the pages merged in name order
  (`AnkusaConsole.Fleet.merge_pages/3`, at most 200 tenants, the next cursor
  where no node's page is passed).

  Each entry carries the limit when every group that answered holds it alike
  (its `source` aside: the same numbers from an override on one node and the
  config file on another are the same limit in force), and the convergence
  over one answer per group: a group whose node does not list the tenant
  answered "none". `default` compares the nodes' default limits.

  A node that answers `409 role_not_enabled` holds no limits and is left out.
  A `cursor` that is not a tenant id is refused without a request.

  Options: `:targets` (the groups, in place of the fleet's), `:statuses`.
  """
  @spec limits_page(Credential.t(), String.t() | nil, keyword()) ::
          {:ok, limits_page()} | {:error, Error.t()}
  def limits_page(credential, cursor, opts \\ [])

  def limits_page(%Credential{} = credential, cursor, opts)
      when is_nil(cursor) or is_binary(cursor) do
    if is_nil(cursor) or Api.identity?(cursor) do
      {:ok, read_limits(credential, cursor, opts)}
    else
      {:error, Error.invalid("invalid_filter", "cursor must be a tenant id")}
    end
  end

  defp read_limits(credential, cursor, opts) do
    statuses = Keyword.get_lazy(opts, :statuses, &Fleet.statuses/0)
    groups = Keyword.get_lazy(opts, :targets, fn -> groups(:limits) end)
    picked = Enum.map(groups, &{&1, pick(&1, statuses)})

    answers =
      picked
      |> Enum.map(&elem(&1, 1))
      |> Fleet.read_each(
        &Admin.list_rate_limits(&1, credential, limit: @page_limit, cursor: cursor),
        statuses: statuses
      )
      |> Map.new(fn {id, result} -> {id, limits_answer(id, result)} end)

    # A node without the edge role holds no limits: not a group of this list.
    picked = Enum.reject(picked, fn {_group, node} -> answers[node.id] == :no_limits end)
    results = for {_group, node} <- picked, do: {node.id, answers[node.id]}

    merged =
      Fleet.merge_pages(
        for({id, result} <- results, do: {id, page_of(result)}),
        & &1["tenant"],
        normalize: &without_source/1
      )

    failed = Map.new(merged.failed)

    %{
      entries: Enum.map(merged.entries, &limit_entry(&1, picked, failed)),
      next_cursor: merged.next_cursor,
      default: default_convergence(picked, answers),
      asked: Enum.map(picked, fn {_group, node} -> node.id end),
      failed: merged.failed
    }
  end

  defp limits_answer(_id, {:ok, %{body: %{"tenants" => tenants} = body}}) when is_list(tenants),
    do: {:ok, %{entries: tenants, next_cursor: body["next_cursor"], default: body["default"]}}

  defp limits_answer(id, {:ok, %{status: status, body: body}}),
    do: {:error, %Error{kind: :unexpected, node_id: id, status: status, body: body}}

  defp limits_answer(_id, {:error, %Error{kind: :conflict, code: "role_not_enabled"}}),
    do: :no_limits

  defp limits_answer(_id, {:error, %Error{}} = error), do: error

  defp page_of({:ok, page}), do: {:ok, Map.take(page, [:entries, :next_cursor])}
  defp page_of(error), do: error

  defp limit_entry(merged, picked, failed) do
    answers =
      for {group, node} <- picked do
        case Map.fetch(failed, node.id) do
          {:ok, error} -> {group, {:error, error}}
          :error -> {group, {:ok, held(merged, node.id)}}
        end
      end

    %{
      tenant: merged.key,
      limit: merged.value && limit_of(merged.value),
      convergence: Convergence.compare(answers, &without_source/1)
    }
  end

  # What one node's page held of the tenant: its limit, or nil.
  defp held(%{per_node: nil, value: value}, _node_id), do: limit_of(value)

  defp held(%{per_node: per_node}, node_id) do
    case Map.get(per_node, node_id) do
      {:ok, entry} -> limit_of(entry)
      :missing -> nil
    end
  end

  defp limit_of(entry), do: Map.delete(entry, "tenant")

  defp without_source(%{} = limit), do: Map.drop(limit, ["source", "tenant"])
  defp without_source(nil), do: nil

  defp default_convergence(picked, answers) do
    picked
    |> Enum.map(fn {group, node} ->
      case answers[node.id] do
        {:ok, page} -> {group, {:ok, page.default}}
        {:error, error} -> {group, {:error, error}}
      end
    end)
    |> Convergence.compare()
  end

  # ── busiest ────────────────────────────────────────────────────────────────

  @doc """
  The busiest tenants of the fleet now, from every node's snapshot
  (`merge_busiest/1`). Reads ETS only.
  """
  @spec busiest() :: [busy()]
  def busiest do
    merge_busiest(for %Snapshot{} = s <- Fleet.snapshots(), do: {s.node_id, s.top_tenants})
  end

  @doc """
  Several nodes' busiest tenants as one list of at most #{@busiest_max}: each
  tenant's pending, in-flight and ingest numbers summed over the nodes that
  list it, ranked as a node's are (by pending, by in flight and by ingest,
  rank by rank across the three, so the first of each is always listed), then
  ordered by pending, in flight, ingest and name.
  """
  @spec merge_busiest([{String.t(), [Snapshot.top_tenant()]}]) :: [busy()]
  def merge_busiest(tops) when is_list(tops) do
    summed =
      Enum.reduce(tops, %{}, fn {node_id, tenants}, acc ->
        Enum.reduce(tenants, acc, fn top, acc ->
          Map.update(acc, top.tenant, busy(top, node_id), &add(&1, top, node_id))
        end)
      end)

    [:pending, :inflight, :ingest_rate]
    |> Enum.map(&ranking(summed, &1))
    |> interleave()
    |> Enum.uniq()
    |> Enum.take(@busiest_max)
    |> Enum.map(&Map.update!(summed[&1], :nodes, fn nodes -> Enum.sort(nodes) end))
    |> Enum.sort_by(&{-&1.pending, -&1.inflight, -&1.ingest_rate, &1.tenant})
  end

  defp busy(top, node_id) do
    %{
      tenant: top.tenant,
      pending: top.pending,
      inflight: top.inflight,
      ingest_rate: top.ingest_rate,
      nodes: [node_id]
    }
  end

  defp add(busy, top, node_id) do
    %{
      busy
      | pending: busy.pending + top.pending,
        inflight: busy.inflight + top.inflight,
        ingest_rate: busy.ingest_rate + top.ingest_rate,
        nodes: [node_id | busy.nodes]
    }
  end

  defp ranking(summed, field) do
    summed
    |> Map.values()
    |> Enum.filter(&(Map.fetch!(&1, field) > 0))
    |> Enum.sort_by(&{-Map.fetch!(&1, field), &1.tenant})
    |> Enum.take(@busiest_max)
    |> Enum.map(& &1.tenant)
  end

  defp interleave(rankings) do
    rankings
    |> Enum.flat_map(&Enum.with_index/1)
    |> Enum.sort_by(fn {_tenant, rank} -> rank end)
    |> Enum.map(&elem(&1, 0))
  end

  # ── recent suspensions ─────────────────────────────────────────────────────

  @doc """
  The tenants suspended recently: one node of each target group of
  `:suspension` asked for its newest #{@audit_limit} `tenant.suspend` rows and
  its newest #{@audit_limit} `tenant.resume` rows (two requests, each answered
  from the node's newest 10 000 audit rows). A tenant whose latest of those
  rows on a node is a suspension is a candidate; across nodes it is listed
  once, on the node with its latest row, and `nodes` names every node where
  it is one.

  The #{@max_suspended} most recent candidates are each confirmed with one
  `GET /v1/tenants/{tenant}/usage` on that node, #{@confirm_concurrency} at a
  time and #{div(@confirm_deadline_ms, 1000)} s for all: a tenant the node says
  is suspended is listed with its mode, reason and since; one it says is not
  is dropped; one it did not answer in time is listed as not confirmed, with
  the audit row's mode and reason. `truncated` says more than
  #{@max_suspended} qualified.

  Options: `:targets`, `:statuses`, `:deadline_ms` (#{@confirm_deadline_ms}).
  """
  @spec recent_suspensions(Credential.t(), keyword()) :: suspensions()
  def recent_suspensions(%Credential{} = credential, opts \\ []) do
    statuses = Keyword.get_lazy(opts, :statuses, &Fleet.statuses/0)
    groups = Keyword.get_lazy(opts, :targets, fn -> groups(:suspension) end)
    deadline_ms = Keyword.get(opts, :deadline_ms, @confirm_deadline_ms)
    nodes = Enum.map(groups, &pick(&1, statuses))

    results =
      Fleet.read_each(nodes, &suspension_rows(&1, credential),
        statuses: statuses,
        timeout_ms: @audit_reads_ms
      )

    {candidates, failed} =
      Enum.reduce(results, {[], []}, fn
        {id, {:ok, rows}}, {candidates, failed} -> {candidates ++ candidates(id, rows), failed}
        {id, {:error, error}}, {candidates, failed} -> {candidates, [{id, error} | failed]}
      end)

    ranked =
      candidates
      |> Enum.group_by(& &1.tenant)
      |> Enum.map(fn {_tenant, rows} -> latest(rows) end)
      |> Enum.sort_by(&{-&1.at_ms, &1.tenant})

    {kept, rest} = Enum.split(ranked, @max_suspended)
    by_id = Map.new(nodes, &{&1.id, &1})
    {entries, refused} = confirm(kept, by_id, credential, deadline_ms)

    %{
      entries: entries,
      asked: Enum.map(nodes, & &1.id),
      failed: Enum.reverse(failed) ++ refused,
      truncated: rest != []
    }
  end

  defp suspension_rows(node, credential) do
    with {:ok, suspends} <- audit(node, credential, "tenant.suspend"),
         {:ok, resumes} <- audit(node, credential, "tenant.resume") do
      {:ok, %{suspends: suspends, resumes: resumes}}
    end
  end

  defp audit(node, credential, action) do
    case Admin.list_audit(node, credential, action: action, limit: @audit_limit) do
      {:ok, %{body: %{"entries" => entries}}} when is_list(entries) ->
        {:ok, Enum.filter(entries, &countable?/1)}

      {:ok, %{status: status, body: body}} ->
        {:error, %Error{kind: :unexpected, node_id: node.id, status: status, body: body}}

      {:error, _error} = error ->
        error
    end
  end

  defp countable?(%{"result" => "ok", "tenant" => tenant, "seq" => seq})
       when is_binary(tenant) and is_integer(seq),
       do: true

  defp countable?(_row), do: false

  # The tenants whose newest suspend row on this node is above their newest
  # resume row.
  defp candidates(node_id, %{suspends: suspends, resumes: resumes}) do
    resumed =
      Enum.reduce(resumes, %{}, fn row, acc ->
        Map.update(acc, row["tenant"], row["seq"], &max(&1, row["seq"]))
      end)

    suspends
    |> Enum.group_by(& &1["tenant"])
    |> Enum.map(fn {_tenant, rows} -> Enum.max_by(rows, & &1["seq"]) end)
    |> Enum.filter(&(&1["seq"] > Map.get(resumed, &1["tenant"], 0)))
    |> Enum.map(&candidate(node_id, &1))
  end

  defp candidate(node_id, row) do
    detail = if is_map(row["detail"]), do: row["detail"], else: %{}

    %{
      tenant: row["tenant"],
      node_id: node_id,
      nodes: [node_id],
      mode: string(detail["mode"]),
      reason: string(detail["reason"]),
      at: row["at"],
      at_ms: at_ms(row["at"]),
      actor: string(row["actor"])
    }
  end

  defp latest(rows) do
    newest = Enum.max_by(rows, &{&1.at_ms, &1.node_id})
    %{newest | nodes: rows |> Enum.map(& &1.node_id) |> Enum.uniq() |> Enum.sort()}
  end

  defp at_ms(at) when is_binary(at) do
    case DateTime.from_iso8601(at) do
      {:ok, time, _offset} -> DateTime.to_unix(time, :millisecond)
      {:error, _reason} -> 0
    end
  end

  defp at_ms(_at), do: 0

  defp string(value) when is_binary(value), do: value
  defp string(_value), do: nil

  # One usage request per candidate, on the node whose row it is.
  defp confirm([], _by_id, _credential, _deadline_ms), do: {[], []}

  defp confirm(candidates, by_id, credential, deadline_ms) do
    deadline = System.monotonic_time(:millisecond) + deadline_ms

    @task_supervisor
    |> Task.Supervisor.async_stream_nolink(
      candidates,
      &usage(&1, Map.fetch!(by_id, &1.node_id), credential, deadline),
      max_concurrency: @confirm_concurrency,
      ordered: true,
      timeout: deadline_ms + 3_000,
      on_timeout: :kill_task
    )
    |> Enum.zip(candidates)
    |> Enum.reduce({[], []}, fn {outcome, candidate}, {entries, refused} ->
      case confirmed(outcome, candidate) do
        :resumed -> {entries, refused}
        {:listed, entry, nil} -> {[entry | entries], refused}
        {:listed, entry, error} -> {[entry | entries], [{candidate.node_id, error} | refused]}
      end
    end)
    |> then(fn {entries, refused} -> {Enum.reverse(entries), Enum.reverse(refused)} end)
  end

  defp usage(candidate, node, credential, deadline) do
    remaining = deadline - System.monotonic_time(:millisecond)

    if remaining > 0 do
      Admin.get_tenant_usage(node, credential, candidate.tenant,
        timeout_ms: min(remaining, @confirm_request_ms)
      )
    else
      :past_deadline
    end
  end

  defp confirmed({:ok, {:ok, %{body: %{"suspension" => %{} = suspension}}}}, candidate) do
    entry =
      entry(candidate, true, %{
        mode: string(suspension["mode"]) || candidate.mode,
        reason: string(suspension["reason"]),
        since: string(suspension["since"])
      })

    {:listed, entry, nil}
  end

  defp confirmed({:ok, {:ok, %{body: %{"suspension" => nil}}}}, _candidate), do: :resumed

  defp confirmed({:ok, {:error, %Error{kind: :unauthorized} = error}}, candidate),
    do: {:listed, entry(candidate, false, %{}), error}

  defp confirmed(_unconfirmed, candidate), do: {:listed, entry(candidate, false, %{}), nil}

  defp entry(candidate, confirmed?, fields) do
    candidate
    |> Map.take([:tenant, :node_id, :nodes, :mode, :reason, :at, :actor])
    |> Map.merge(%{since: nil, confirmed: confirmed?})
    |> Map.merge(fields)
  end

  # ── shared ─────────────────────────────────────────────────────────────────

  defp groups(resource) do
    {:ok, groups} = Fleet.targets(resource)
    groups
  end

  # The node a group is read through: the first that answers, by its status.
  @spec pick(Group.t(), %{String.t() => Snapshot.status()}) :: Node.t()
  defp pick(%Group{nodes: [first | _] = nodes}, statuses) do
    Enum.find(nodes, first, &(Map.get(statuses, &1.id) not in [:unreachable, :unauthorized]))
  end
end
