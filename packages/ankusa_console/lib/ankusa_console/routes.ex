defmodule AnkusaConsole.Routes do
  @moduledoc """
  The fleet's routes as the nodes hold them, read with the operator's
  credential through each node's route-management API
  (`AnkusaConsole.Api.Routes`).

  Routes are written to every node that keeps its own table, or once to a
  shared store (`AnkusaConsole.Fleet.targets/1` with `:routes`), so a list
  reads one node of each target group and puts their pages in one id order
  (`AnkusaConsole.Fleet.merge_pages/3`):

    * `page/2`: a page of the fleet's routes, at most 100 asked of each
      node, each route with whether the nodes agree on it;
    * `get/3`: one route on every group, which nodes lack it, and each node's
      own revision and timestamps;
    * `for_tenant/4`: a page of the routes one tenant owns.

  A route's definition is what an operator writes: `tenant_id`, `source_id`,
  `path`, `methods`, `enabled`, `ip_rules` and `metadata`. Its `revision`,
  `inserted_at` and `updated_at` are each node's own and are never compared.

  A list never asks a node for `enabled`: a node filters it after walking its
  whole table, so the page filters what it was given (`enabled?/2`).
  """

  alias AnkusaConsole.{Api, Credential, Fleet}
  alias AnkusaConsole.Api.Error
  alias AnkusaConsole.Fleet.{Convergence, Facts, Node, Snapshot, Targets}
  alias AnkusaConsole.Fleet.Targets.Group

  @page_limit 100
  @definition ~w(tenant_id source_id path methods enabled ip_rules metadata)

  # The node's own rule for a route id (`packages/ankusa/lib/ankusa/routes/route.ex`).
  @route_id ~r/\A[a-z0-9](?:[a-z0-9_-]{0,62}[a-z0-9])?\z/
  @route_id_message "must be a lowercase slug of at most 64 characters"
  @refused_id "A route id is a lowercase slug of at most 64 characters: letters, digits, " <>
                "hyphens or underscores, starting and ending with a letter or digit."

  @typedoc "A route of a merged page: its definition as a node holds it, and whether the nodes agree."
  @type entry :: %{id: String.t(), route: map(), convergence: Convergence.t()}

  @typedoc "A page of routes, the nodes asked, and those that did not answer."
  @type page :: %{
          entries: [entry()],
          next_cursor: String.t() | nil,
          asked: [String.t()],
          failed: [{String.t(), Error.t()}]
        }

  @typedoc "What one target group said of a route: the route, that it lacks it, or why it did not answer."
  @type group_answer :: %{
          group: [String.t()],
          through: String.t(),
          answer: {:ok, map()} | :missing | {:error, Error.t()}
        }

  @typedoc "One route on every target group."
  @type detail :: %{
          id: String.t(),
          route: map() | nil,
          convergence: Convergence.t(),
          nodes: [group_answer()],
          lacking: [String.t()],
          asked: [String.t()],
          failed: [{String.t(), Error.t()}]
        }

  @typedoc "Where the edge nodes keep their routes, by node id."
  @type storage :: %{memory: [String.t()], shared: [String.t()], off: [String.t()]}

  @doc """
  The route id an operator typed, trimmed: `{:ok, id}` when a node accepts it,
  else `{:error, sentence}`.
  """
  @spec route_id(term()) :: {:ok, String.t()} | {:error, String.t()}
  def route_id(input) when is_binary(input) do
    id = String.trim(input)
    if route_id?(id), do: {:ok, id}, else: {:error, @refused_id}
  end

  def route_id(_input), do: {:error, @refused_id}

  @doc "What of a route the nodes are compared on: its definition, without revision and timestamps."
  @spec definition(map() | nil) :: map() | nil
  def definition(%{} = route), do: Map.take(route, @definition)
  def definition(nil), do: nil

  # ── lists ──────────────────────────────────────────────────────────────────

  @doc """
  A page of the fleet's routes in id order: one node of each target group of
  `:routes` asked for #{@page_limit} routes after `:cursor` (none for the
  first page), the pages merged (at most 200 routes, the next cursor where no
  node's page is passed).

  Each entry is compared over one answer per group: a group whose page lacks
  the route answered "none", so a route on one node only is Drifted. A
  `:cursor` that is not a route id is refused without a request.

  Options: `:cursor`, `:targets` (the groups, in place of the fleet's),
  `:statuses`.
  """
  @spec page(Credential.t(), keyword()) :: {:ok, page()} | {:error, Error.t()}
  def page(%Credential{} = credential, opts \\ []) do
    cursor = Keyword.get(opts, :cursor)

    with :ok <- check_cursor(cursor) do
      {:ok,
       read_page(
         &Api.Routes.list_routes(&1, credential, limit: @page_limit, cursor: cursor),
         opts
       )}
    end
  end

  @doc """
  A page of the routes `tenant` owns, as `page/2`, from each node's
  `GET /v1/tenants/{tenant}/routes`. A tenant that is not
  `[A-Za-z0-9_-]{1,64}` and a cursor that is not a route id are refused
  without a request.

  Options: `:targets`, `:statuses`.
  """
  @spec for_tenant(Credential.t(), String.t(), String.t() | nil, keyword()) ::
          {:ok, page()} | {:error, Error.t()}
  def for_tenant(%Credential{} = credential, tenant, cursor, opts \\ []) do
    with :ok <- check_tenant(tenant), :ok <- check_cursor(cursor) do
      {:ok,
       read_page(
         &Api.Routes.list_tenant_routes(&1, credential, tenant,
           limit: @page_limit,
           cursor: cursor
         ),
         opts
       )}
    end
  end

  defp check_tenant(tenant) do
    if Api.identity?(tenant),
      do: :ok,
      else: {:error, Api.invalid_identity("invalid_tenant", "tenant", tenant)}
  end

  defp check_cursor(cursor) do
    if is_nil(cursor) or route_id?(cursor),
      do: :ok,
      else: {:error, Error.invalid("invalid_filter", "cursor must be a route id")}
  end

  defp read_page(list, opts) do
    {statuses, picked} = picked(opts)

    results =
      picked
      |> Enum.map(&elem(&1, 1))
      |> Fleet.read_each(list, statuses: statuses)
      |> Enum.map(fn {id, result} -> {id, page_answer(id, result)} end)

    merged = Fleet.merge_pages(results, & &1["id"], normalize: &definition/1)
    failed = Map.new(merged.failed)

    %{
      entries: Enum.map(merged.entries, &entry(&1, picked, failed)),
      next_cursor: merged.next_cursor,
      asked: Enum.map(picked, fn {_group, node} -> node.id end),
      failed: merged.failed
    }
  end

  defp page_answer(_id, {:ok, %{body: %{"routes" => routes} = body}}) when is_list(routes),
    do: {:ok, %{entries: routes, next_cursor: body["next_cursor"]}}

  defp page_answer(id, {:ok, %{status: status, body: body}}),
    do: {:error, %Error{kind: :unexpected, node_id: id, status: status, body: body}}

  defp page_answer(_id, {:error, %Error{}} = error), do: error

  defp entry(merged, picked, failed) do
    answers =
      for {group, node} <- picked do
        case Map.fetch(failed, node.id) do
          {:ok, error} -> {group, {:error, error}}
          :error -> {group, {:ok, held(merged, node.id)}}
        end
      end

    %{
      id: merged.key,
      route: merged.value || first_held(merged.per_node),
      convergence: Convergence.compare(answers, &definition/1)
    }
  end

  # What one node's page held of the route: the route, or nil.
  defp held(%{per_node: nil, value: value}, _node_id), do: value

  defp held(%{per_node: per_node}, node_id) do
    case Map.get(per_node, node_id) do
      {:ok, route} -> route
      _missing -> nil
    end
  end

  defp first_held(per_node) do
    per_node
    |> Enum.sort()
    |> Enum.find_value(fn
      {_id, {:ok, route}} -> route
      _missing -> nil
    end)
  end

  @doc """
  Whether a node holds this entry of a page with `enabled` set as given: the
  page's filter, applied to what the nodes answered.
  """
  @spec enabled?(entry(), boolean()) :: boolean()
  def enabled?(%{convergence: %Convergence{values: values}}, enabled) when is_boolean(enabled) do
    Enum.any?(values, &match?(%{value: %{"enabled" => ^enabled}}, &1))
  end

  # ── one route ──────────────────────────────────────────────────────────────

  @doc """
  One route on every target group of `:routes`: one node of each asked
  `GET /admin/routes/{id}`. A group that answers `404` lacks the route, and
  every node of it is in `lacking`. The definition is compared over the
  groups; `nodes` keeps each group's answer, its revision and timestamps
  included.

  `{:error, %Api.Error{kind: :not_found}}` when every group asked answered
  `404`; the first error when every one failed; an id that is not a route id
  is refused without a request.

  Options: `:targets`, `:statuses`.
  """
  @spec get(Credential.t(), String.t(), keyword()) :: {:ok, detail()} | {:error, Error.t()}
  def get(%Credential{} = credential, id, opts \\ []) do
    if route_id?(id) do
      read_route(credential, id, opts)
    else
      {:error, %{Error.invalid("invalid_route", @route_id_message) | field: "id"}}
    end
  end

  defp read_route(credential, id, opts) do
    {statuses, picked} = picked(opts)

    results =
      picked
      |> Enum.map(&elem(&1, 1))
      |> Fleet.read_each(&Api.Routes.get_route(&1, credential, id), statuses: statuses)
      |> Map.new()

    nodes =
      for {group, node} <- picked do
        %{
          group: Targets.node_ids(group),
          through: node.id,
          answer: route_answer(node.id, Map.fetch!(results, node.id))
        }
      end

    cond do
      nodes != [] and Enum.all?(nodes, &(&1.answer == :missing)) ->
        {:error, Enum.find_value(nodes, &not_found(results[&1.through]))}

      nodes != [] and Enum.all?(nodes, &match?({:error, _}, &1.answer)) ->
        {:error, nodes |> hd() |> Map.fetch!(:answer) |> elem(1)}

      true ->
        {:ok, detail(id, nodes)}
    end
  end

  defp route_answer(_id, {:ok, %{body: %{"id" => _} = route}}), do: {:ok, route}
  defp route_answer(_id, {:error, %Error{kind: :not_found}}), do: :missing
  defp route_answer(_id, {:error, %Error{} = error}), do: {:error, error}

  defp route_answer(id, {:ok, %{status: status, body: body}}),
    do: {:error, %Error{kind: :unexpected, node_id: id, status: status, body: body}}

  defp not_found({:error, %Error{kind: :not_found} = error}), do: error

  defp detail(id, nodes) do
    answers =
      Enum.map(nodes, fn
        %{group: group, answer: :missing} -> {group, {:ok, nil}}
        %{group: group, answer: answer} -> {group, answer}
      end)

    %{
      id: id,
      route: Enum.find_value(nodes, &match_route/1),
      convergence: Convergence.compare(answers, &definition/1),
      nodes: nodes,
      lacking: nodes |> Enum.filter(&(&1.answer == :missing)) |> Enum.flat_map(& &1.group),
      asked: Enum.map(nodes, & &1.through),
      failed: for(%{through: id, answer: {:error, error}} <- nodes, do: {id, error})
    }
  end

  defp match_route(%{answer: {:ok, route}}), do: route
  defp match_route(_answer), do: nil

  # ── where routes live ──────────────────────────────────────────────────────

  @doc """
  Where each edge node keeps its routes, from its facts (`[{node_id, facts}]`,
  or a map of them): in its own memory (it forgets the ones made through the
  API when it restarts, but for its `routes.seed`), in a shared store, or
  nowhere (route management off). A node whose facts are not known yet, or
  without the edge role, is in none.
  """
  @spec storage(Enumerable.t({String.t(), Facts.t() | nil})) :: storage()
  def storage(facts) do
    facts
    |> Enum.reduce(%{memory: [], shared: [], off: []}, fn
      {id, %Facts{roles: roles, routes: routes}}, acc ->
        if "edge" in roles, do: Map.update!(acc, kind(routes), &[id | &1]), else: acc

      _unknown, acc ->
        acc
    end)
    |> Map.new(fn {kind, ids} -> {kind, Enum.sort(ids)} end)
  end

  defp kind(:memory), do: :memory
  defp kind(:off), do: :off
  defp kind({:shared, _store}), do: :shared

  # ── shared ─────────────────────────────────────────────────────────────────

  defp route_id?(id), do: is_binary(id) and Regex.match?(@route_id, id)

  defp picked(opts) do
    statuses = Keyword.get_lazy(opts, :statuses, &Fleet.statuses/0)

    groups =
      Keyword.get_lazy(opts, :targets, fn ->
        {:ok, groups} = Fleet.targets(:routes)
        groups
      end)

    {statuses, Enum.map(groups, &{&1, pick(&1, statuses)})}
  end

  # The node a group is read through: the first that answers, by its status.
  @spec pick(Group.t(), %{String.t() => Snapshot.status()}) :: Node.t()
  defp pick(%Group{nodes: [first | _] = nodes}, statuses) do
    Enum.find(nodes, first, &(Map.get(statuses, &1.id) not in [:unreachable, :unauthorized]))
  end
end
