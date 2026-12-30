defmodule AnkusaConsole.Sources do
  @moduledoc """
  A tenant's webhook endpoints as the nodes hold them, read with the
  operator's credential through each node's operator API
  (`AnkusaConsole.Api.Admin`).

  There are two kinds of sources, and the sources API serves only one:

    * **API-managed** sources, made for a tenant through
      `POST /v1/tenants/{tenant}/sources`. A node keeps them in its own store,
      or in a store several nodes share (`AnkusaConsole.Fleet.targets/1` with
      `:sources`), so a list reads one node of each target group and joins
      their entries by name (`list/3`), each with whether the nodes agree;
      `get/4` reads one source on every group.
    * **Config-file** sources, which a node's config file defines
      (`source_store.opts.sources`). The sources API never lists them; the
      console knows their ids from the nodes' facts (`from_config/0`).

  A source is compared without its `revision`, which is each node's own. A
  node shows every secret of a source as `"[REDACTED]"`: two nodes holding
  different secrets under one key read alike, and the console never holds a
  secret to show.

  Where a hook for a source is posted depends on how the fleet routes
  (`ingest_path/3`): an entry's own `ingest_path` field ignores the node's
  routing and is never shown (`shown/1`).
  """

  alias AnkusaConsole.{Api, Credential, Fleet}
  alias AnkusaConsole.Api.Error
  alias AnkusaConsole.Fleet.{Convergence, Facts, Node, Snapshot, Targets}
  alias AnkusaConsole.Fleet.Targets.Group

  @page_limit 200
  @max_config_sources 200
  @shared_tenant "default"

  @typedoc "A source of a list: its entry as a node holds it, and whether the nodes agree."
  @type entry :: %{name: String.t(), source: map(), convergence: Convergence.t()}

  @typedoc "A page of a tenant's sources, the nodes asked, and those that did not answer."
  @type page :: %{
          tenant: String.t(),
          entries: [entry()],
          next_cursor: String.t() | nil,
          asked: [String.t()],
          failed: [{String.t(), Error.t()}]
        }

  @typedoc "What one target group said of a source: the source, that it lacks it, or why it did not answer."
  @type group_answer :: %{
          group: [String.t()],
          through: String.t(),
          answer: {:ok, map()} | :missing | {:error, Error.t()}
        }

  @typedoc "One source on every target group."
  @type detail :: %{
          tenant: String.t(),
          name: String.t(),
          source: map() | nil,
          convergence: Convergence.t(),
          nodes: [group_answer()],
          lacking: [String.t()],
          asked: [String.t()],
          failed: [{String.t(), Error.t()}]
        }

  @typedoc "A config-file source: its id and the nodes whose config file defines it."
  @type config_source :: %{id: String.t(), nodes: [String.t()]}

  @typedoc """
  The fleet's config-file sources: the first #{@max_config_sources} ids, how
  many distinct ids the nodes reported, and the nodes whose config defines
  more than their facts keep, with that count.
  """
  @type config_sources :: %{
          sources: [config_source()],
          total: non_neg_integer(),
          cut: [{String.t(), non_neg_integer()}]
        }

  @typedoc "Where the nodes keep the sources made through the API, by node id."
  @type storage :: %{static: [String.t()], node: [String.t()], shared: [String.t()]}

  @typedoc "Facts by node id, as a map or a list of pairs; `nil` when not known."
  @type facts_by_node :: Enumerable.t({String.t(), Facts.t() | nil})

  @doc "What of a source the nodes are compared on: the entry without its revision."
  @spec definition(map() | nil) :: map() | nil
  def definition(%{} = entry), do: Map.delete(entry, "revision")
  def definition(nil), do: nil

  @doc """
  What of a source a page shows: the entry without its revision and without
  the node's `ingest_path`, which ignores how the fleet routes
  (`ingest_path/3` is where a hook goes).
  """
  @spec shown(map()) :: map()
  def shown(%{} = entry), do: Map.drop(entry, ["revision", "ingest_path"])

  # ── lists ──────────────────────────────────────────────────────────────────

  @doc """
  The API-managed sources of `tenant`, in name order: one node of each target
  group of `:sources` asked `GET /v1/tenants/{tenant}/sources`, the entries
  joined by name.

  A node answers a tenant's whole list; the console pages it itself: the
  names after `:cursor` (none for the first page), at most #{@page_limit}, and
  the next cursor where no node's page is passed
  (`AnkusaConsole.Fleet.merge_pages/3`). Each entry is compared over one
  answer per group: a group whose list lacks the name answered "none", so a
  source on one node only is Drifted.

  `{:error, :read_only}` when every node keeps its sources in its config
  file. A tenant that is not `[A-Za-z0-9_-]{1,64}` and a cursor that is not a
  source name are refused without a request.

  Options: `:cursor`, `:targets` (the groups, or what
  `AnkusaConsole.Fleet.targets/1` answered, in place of the fleet's),
  `:statuses`.
  """
  @spec list(Credential.t(), String.t(), keyword()) ::
          {:ok, page()} | {:error, :read_only | Error.t()}
  def list(%Credential{} = credential, tenant, opts \\ []) do
    cursor = Keyword.get(opts, :cursor)

    with :ok <- check_tenant(tenant),
         :ok <- check_cursor(cursor),
         {:ok, statuses, picked} <- picked(opts) do
      {:ok, read_list(credential, tenant, cursor, statuses, picked)}
    end
  end

  defp read_list(credential, tenant, cursor, statuses, picked) do
    results =
      picked
      |> Enum.map(&elem(&1, 1))
      |> Fleet.read_each(&Api.Admin.list_sources(&1, credential, tenant), statuses: statuses)
      |> Enum.map(fn {id, result} -> {id, list_answer(id, result, cursor)} end)

    merged = Fleet.merge_pages(results, & &1["name"], normalize: &definition/1)
    failed = Map.new(merged.failed)

    %{
      tenant: tenant,
      entries: Enum.map(merged.entries, &entry(&1, picked, failed)),
      next_cursor: merged.next_cursor,
      asked: Enum.map(picked, fn {_group, node} -> node.id end),
      failed: merged.failed
    }
  end

  # A node's whole list as a page from `cursor`, in name order.
  defp list_answer(_id, {:ok, %{body: %{"entries" => entries}}}, cursor) when is_list(entries) do
    after_cursor =
      entries
      |> Enum.filter(fn
        %{"name" => name} when is_binary(name) -> is_nil(cursor) or name > cursor
        _other -> false
      end)
      |> Enum.sort_by(& &1["name"])

    {page, rest} = Enum.split(after_cursor, @page_limit)
    next = if rest != [], do: List.last(page)["name"]
    {:ok, %{entries: page, next_cursor: next}}
  end

  defp list_answer(id, {:ok, %{status: status, body: body}}, _cursor),
    do: {:error, %Error{kind: :unexpected, node_id: id, status: status, body: body}}

  defp list_answer(_id, {:error, %Error{}} = error, _cursor), do: error

  defp entry(merged, picked, failed) do
    answers =
      for {group, node} <- picked do
        case Map.fetch(failed, node.id) do
          {:ok, error} -> {group, {:error, error}}
          :error -> {group, {:ok, held(merged, node.id)}}
        end
      end

    %{
      name: merged.key,
      source: merged.value || first_held(merged.per_node),
      convergence: Convergence.compare(answers, &definition/1)
    }
  end

  # What one node's list held of the source: the entry, or nil.
  defp held(%{per_node: nil, value: value}, _node_id), do: value

  defp held(%{per_node: per_node}, node_id) do
    case Map.get(per_node, node_id) do
      {:ok, source} -> source
      _missing -> nil
    end
  end

  defp first_held(per_node) do
    per_node
    |> Enum.sort()
    |> Enum.find_value(fn
      {_id, {:ok, source}} -> source
      _missing -> nil
    end)
  end

  # ── one source ─────────────────────────────────────────────────────────────

  @doc """
  One source on every target group of `:sources`: one node of each asked
  `GET /v1/tenants/{tenant}/sources/{name}`. A group that answers `404` lacks
  the source, and every node of it is in `lacking`. The entry is compared
  over the groups; `nodes` keeps each group's answer, its revision included.

  `{:error, %Api.Error{kind: :not_found}}` when every group asked answered
  `404`; the first error when every one failed; `{:error, :read_only}` as
  `list/3`; a tenant or name that is not `[A-Za-z0-9_-]{1,64}` is refused
  without a request.

  Options: `:targets`, `:statuses`.
  """
  @spec get(Credential.t(), String.t(), String.t(), keyword()) ::
          {:ok, detail()} | {:error, :read_only | Error.t()}
  def get(%Credential{} = credential, tenant, name, opts \\ []) do
    with :ok <- check_tenant(tenant),
         :ok <- check_name(name),
         {:ok, statuses, picked} <- picked(opts) do
      read_source(credential, tenant, name, statuses, picked)
    end
  end

  defp read_source(credential, tenant, name, statuses, picked) do
    results =
      picked
      |> Enum.map(&elem(&1, 1))
      |> Fleet.read_each(&Api.Admin.get_source(&1, credential, tenant, name), statuses: statuses)
      |> Map.new()

    nodes =
      for {group, node} <- picked do
        %{
          group: Targets.node_ids(group),
          through: node.id,
          answer: source_answer(node.id, Map.fetch!(results, node.id))
        }
      end

    cond do
      nodes != [] and Enum.all?(nodes, &(&1.answer == :missing)) ->
        {:error, elem(Map.fetch!(results, hd(nodes).through), 1)}

      nodes != [] and Enum.all?(nodes, &match?({:error, _}, &1.answer)) ->
        {:error, nodes |> hd() |> Map.fetch!(:answer) |> elem(1)}

      true ->
        {:ok, detail(tenant, name, nodes)}
    end
  end

  defp source_answer(_id, {:ok, %{body: %{"name" => _} = source}}), do: {:ok, source}
  defp source_answer(_id, {:error, %Error{kind: :not_found}}), do: :missing
  defp source_answer(_id, {:error, %Error{} = error}), do: {:error, error}

  defp source_answer(id, {:ok, %{status: status, body: body}}),
    do: {:error, %Error{kind: :unexpected, node_id: id, status: status, body: body}}

  defp detail(tenant, name, nodes) do
    answers =
      Enum.map(nodes, fn
        %{group: group, answer: :missing} -> {group, {:ok, nil}}
        %{group: group, answer: answer} -> {group, answer}
      end)

    %{
      tenant: tenant,
      name: name,
      source: Enum.find_value(nodes, &held_source/1),
      convergence: Convergence.compare(answers, &definition/1),
      nodes: nodes,
      lacking: nodes |> Enum.filter(&(&1.answer == :missing)) |> Enum.flat_map(& &1.group),
      asked: Enum.map(nodes, & &1.through),
      failed: for(%{through: id, answer: {:error, error}} <- nodes, do: {id, error})
    }
  end

  defp held_source(%{answer: {:ok, source}}), do: source
  defp held_source(_answer), do: nil

  # ── the config file's sources ──────────────────────────────────────────────

  @doc """
  The sources the nodes' config files define, from the snapshots' facts: the
  sources API never lists them. See `from_config/1`.
  """
  @spec from_config() :: config_sources()
  def from_config, do: from_config(for(s <- Fleet.snapshots(), do: {s.node_id, s.facts}))

  @doc """
  The config-file sources of these nodes' facts: each id with the nodes that
  define it, in id order, the first #{@max_config_sources}; `total`, the
  distinct ids the nodes reported; `cut`, the nodes whose config file defines
  more sources than their facts keep, with how many it defines. A node whose
  facts are not known is left out.
  """
  @spec from_config(facts_by_node()) :: config_sources()
  def from_config(facts) do
    known = for {id, %Facts{} = f} <- facts, do: {id, f}

    by_id =
      for {node_id, f} <- known, source_id <- f.config_sources, reduce: %{} do
        acc -> Map.update(acc, source_id, [node_id], &[node_id | &1])
      end

    %{
      sources:
        by_id
        |> Enum.sort()
        |> Enum.take(@max_config_sources)
        |> Enum.map(fn {id, nodes} -> %{id: id, nodes: Enum.sort(nodes)} end),
      total: map_size(by_id),
      cut:
        for(
          {node_id, f} <- Enum.sort(known),
          f.config_source_count > length(f.config_sources),
          do: {node_id, f.config_source_count}
        )
    }
  end

  # ── where a hook goes ──────────────────────────────────────────────────────

  @doc """
  Where a hook for `source_id` of `tenant` is posted on a node with these
  facts: `/<prefix>/<source_id>` under `:path` routing,
  `/<prefix>/<tenant>/<source_id>` under `:tenant_path`, with `{tenant}` in
  the tenant's place for a source of the shared tenant `default` (any tenant
  may post to it). `nil` under `:custom` routing, which the console cannot
  read, and when the facts are not known.
  """
  @spec ingest_path(Facts.t() | nil, String.t(), String.t()) :: String.t() | nil
  def ingest_path(%Facts{routing: :path, prefix: prefix}, _tenant, source_id),
    do: path(prefix, [source_id])

  def ingest_path(%Facts{routing: :tenant_path, prefix: prefix}, tenant, source_id) do
    tenant = if tenant == @shared_tenant, do: "{tenant}", else: tenant
    path(prefix, [tenant, source_id])
  end

  def ingest_path(_facts, _tenant, _source_id), do: nil

  defp path(prefix, segments) when prefix in [nil, ""], do: "/" <> Enum.join(segments, "/")
  defp path(prefix, segments), do: "/" <> Enum.join([prefix | segments], "/")

  @doc """
  `ingest_path/3` on every edge node whose facts are known: each distinct
  path with its nodes, in the order of their first node id. One element when
  the nodes route alike; a `nil` path is a node whose routing the console
  cannot read.
  """
  @spec ingest_paths(facts_by_node(), String.t(), String.t()) ::
          [%{path: String.t() | nil, nodes: [String.t()]}]
  def ingest_paths(facts, tenant, source_id) do
    facts
    |> Enum.filter(fn
      {_id, %Facts{roles: roles}} -> "edge" in roles
      _unknown -> false
    end)
    |> Enum.sort()
    |> Enum.reduce([], fn {id, f}, acc ->
      path = ingest_path(f, tenant, source_id)

      case Enum.find_index(acc, &(&1.path == path)) do
        nil -> [%{path: path, nodes: [id]} | acc]
        i -> List.update_at(acc, i, &%{&1 | nodes: &1.nodes ++ [id]})
      end
    end)
    |> Enum.reverse()
  end

  @doc """
  Where the nodes whose facts are known keep the sources made through the
  API: nowhere (`static`: only the config file's, the API cannot change
  them), each in its own store (`node`), or in a store several share
  (`shared`).
  """
  @spec storage(facts_by_node()) :: storage()
  def storage(facts) do
    facts
    |> Enum.reduce(%{static: [], node: [], shared: []}, fn
      {id, %Facts{sources: sources}}, acc -> Map.update!(acc, kind(sources), &[id | &1])
      _unknown, acc -> acc
    end)
    |> Map.new(fn {kind, ids} -> {kind, Enum.sort(ids)} end)
  end

  defp kind(:static), do: :static
  defp kind(:node), do: :node
  defp kind({:shared, _store}), do: :shared

  @doc """
  The edge nodes with route management on: on them a hook is admitted only
  through an enabled route, whatever sources exist.
  """
  @spec routes_on(facts_by_node()) :: [String.t()]
  def routes_on(facts) do
    for(
      {id, %Facts{roles: roles, routes: routes}} <- facts,
      "edge" in roles,
      routes != :off,
      do: id
    )
    |> Enum.sort()
  end

  # ── shared ─────────────────────────────────────────────────────────────────

  defp check_tenant(tenant) do
    if Api.identity?(tenant),
      do: :ok,
      else: {:error, Api.invalid_identity("invalid_tenant", "tenant", tenant)}
  end

  defp check_name(name) do
    if Api.identity?(name),
      do: :ok,
      else: {:error, Api.invalid_identity("invalid_source", "name", name)}
  end

  defp check_cursor(cursor) do
    if is_nil(cursor) or Api.identity?(cursor),
      do: :ok,
      else: {:error, Error.invalid("invalid_filter", "cursor must be a source name")}
  end

  defp picked(opts) do
    statuses = Keyword.get_lazy(opts, :statuses, &Fleet.statuses/0)

    targets =
      case Keyword.get_lazy(opts, :targets, fn -> Fleet.targets(:sources) end) do
        groups when is_list(groups) -> {:ok, groups}
        answer -> answer
      end

    with {:ok, groups} <- targets do
      {:ok, statuses, Enum.map(groups, &{&1, pick(&1, statuses)})}
    end
  end

  # The node a group is read through: the first that answers, by its status.
  @spec pick(Group.t(), %{String.t() => Snapshot.status()}) :: Node.t()
  defp pick(%Group{nodes: [first | _] = nodes}, statuses) do
    Enum.find(nodes, first, &(Map.get(statuses, &1.id) not in [:unreachable, :unauthorized]))
  end
end
