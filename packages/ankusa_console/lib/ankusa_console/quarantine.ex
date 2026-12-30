defmodule AnkusaConsole.Quarantine do
  @moduledoc """
  The quarantine pen: the hooks an edge node holds instead of delivering.
  Each edge node keeps its own pen, in two classes:

    * `verification`: hooks that failed verification, for a source whose
      `on_verify_failure` is `quarantine`;
    * `policy`: verified hooks held for their tenant, past its quota
      (`quota_exceeded`) or while it is suspended (`suspended`).

  `list/4` reads one node's pen with the operator's credential. The route has
  no cursor and takes no `source_id`, so a list is the newest 100, 500 or
  1 000 entries of a class, and a source filter applies to the rows returned.
  The verification class takes no `tenant` either: the node would fold its
  whole pen to find a tenant's rows, so the request never carries one and the
  tenant filter, too, applies to the rows returned.

  `purge/3` deletes, on every edge node (`AnkusaConsole.Fleet.Write.run/4`,
  `:quarantine`), up to 1 000 entries a node matching the filter, oldest
  first, and `deleted/1` says what each node deleted. `release/3` starts a
  quarantine replay job (`AnkusaConsole.Replays.start/3`), which runs on the
  nodes that have both the edge and the dispatch role and a disk queue: an
  edge node without dispatch cannot release its own pen.

  `pens/0` is each edge node's pen by its last metrics scrape, so the tabs of
  the page cost no request.
  """

  alias AnkusaConsole.{Api, Credential, Fleet, Replays}
  alias AnkusaConsole.Api.{Admin, Error}
  alias AnkusaConsole.Fleet.{Facts, Node, Snapshot, Targets, Write}

  @classes ~w(verification policy)
  @reasons ~w(quota_exceeded suspended)
  @limits [100, 500, 1000]
  @default_limit 100
  @purge_limit 1000
  @write_opts [:only, :targets, :statuses, :timeout_ms]
  @release_opts [:job_id | @write_opts]

  @typedoc """
  What a list or a purge is filtered by, as atoms: `class` (`verification`,
  the default, or `policy`), `reason` (`quota_exceeded` or `suspended`, the
  policy class only), `tenant`, `source_id`, `id` (a purge only), `since` and
  `until` (unix milliseconds, inclusive bounds on `received_at`) and `limit`
  (a list only: 100, 500 or 1 000). A key that is absent, `nil` or `""` is
  not used.
  """
  @type filters :: %{optional(atom()) => String.t() | integer() | nil}

  @typedoc """
  One node's pen, as listed: its entries as the node wrote them (string keys,
  newest first, narrowed in the console by the keys of `narrowed`), how many
  the node returned (`fetched`), the limit asked, and whether the node
  returned as many as asked (`full`: older entries may exist, and the route
  has no next page).
  """
  @type listing :: %{
          node_id: String.t(),
          class: String.t(),
          entries: [map()],
          fetched: non_neg_integer(),
          limit: pos_integer(),
          full: boolean(),
          narrowed: [atom()]
        }

  @typedoc """
  An edge node's pen by its last metrics scrape: `entries`, `bytes` and
  `max_bytes` of the verification class, `held_hooks` of the policy class
  (`nil` before a scrape, or when its facts are not known), why its facts
  are not known, and whether it can release its own pen: `:ok`,
  `:no_dispatch` (it does not run the dispatch role), `:no_queue` (it has no
  disk queue) or `:unknown`.
  """
  @type pen :: %{
          node_id: String.t(),
          unknown: Targets.unknown() | nil,
          entries: non_neg_integer() | nil,
          bytes: non_neg_integer() | nil,
          max_bytes: non_neg_integer() | nil,
          held_hooks: non_neg_integer() | nil,
          release: :ok | :no_dispatch | :no_queue | :unknown
        }

  @typedoc "What one node's purge did."
  @type purged :: %{deleted: non_neg_integer(), bytes: non_neg_integer(), more: boolean()}

  @doc "The pen's two classes."
  @spec classes() :: [String.t()]
  def classes, do: @classes

  @doc "Why the policy class holds a hook."
  @spec reasons() :: [String.t()]
  def reasons, do: @reasons

  @doc "The sizes a list can be."
  @spec limits() :: [pos_integer()]
  def limits, do: @limits

  # ── reading ────────────────────────────────────────────────────────────────

  @doc """
  The newest entries of one class of the pen of the node `node_id`, read
  with `credential`, filtered by `filters`.

  The policy class sends `class`, `limit`, `reason`, `since`, `until` and
  `tenant` to the node. The verification class sends `class` and `limit`
  only, and applies `tenant`, `since` and `until` to the rows returned. Both
  apply `source_id` to the rows returned.

  A class that is not one of the two, a reason with the verification class,
  and a tenant that is not `[A-Za-z0-9_-]{1,64}` are
  `{:error, %Api.Error{kind: :invalid, code: "invalid_filter"}}` naming the
  field, without a request: the node refuses the same with the same code. An
  id the fleet does not have is `:not_found`; a node the liveness probe calls
  unreachable is not asked. The node's own refusals pass through (`403` with
  the scope, `409 role_not_enabled` on a node without the edge role). A `200`
  that is not a list of entries is `:unexpected`.

  Options: `:node` (the `%Fleet.Node{}` to ask, in place of the fleet's node
  of that id), `:statuses`.
  """
  @spec list(Credential.t(), String.t(), filters(), keyword()) ::
          {:ok, listing()} | {:error, Error.t()}
  def list(%Credential{} = credential, node_id, filters, opts \\ [])
      when is_binary(node_id) and is_map(filters) do
    filters = present(filters)

    with :ok <- check(node_id, filters),
         %Node{} = node <- Keyword.get_lazy(opts, :node, fn -> Fleet.node(node_id) end) do
      read(credential, node, filters, opts)
    else
      {:error, %Error{}} = error -> error
      nil -> {:error, no_node(node_id)}
    end
  end

  defp present(filters),
    do: for({key, value} <- filters, value not in [nil, ""], into: %{}, do: {key, value})

  defp check(node_id, filters) do
    class = Map.get(filters, :class, "verification")

    cond do
      class not in @classes ->
        {:error, invalid(node_id, "class", "The class is verification or policy.")}

      class == "verification" and Map.has_key?(filters, :reason) ->
        {:error, invalid(node_id, "reason", "Only the policy class holds hooks for a reason.")}

      class == "policy" and Map.has_key?(filters, :reason) and filters.reason not in @reasons ->
        {:error, invalid(node_id, "reason", "The reason is quota_exceeded or suspended.")}

      Map.has_key?(filters, :tenant) and not Api.identity?(filters.tenant) ->
        {:error, invalid(node_id, "tenant", "A tenant is letters, digits, _ and -, at most 64.")}

      true ->
        :ok
    end
  end

  defp invalid(node_id, field, message),
    do: %Error{
      kind: :invalid,
      node_id: node_id,
      code: "invalid_filter",
      field: field,
      message: message
    }

  defp read(credential, node, filters, opts) do
    class = Map.get(filters, :class, "verification")
    limit = limit(filters[:limit])
    statuses = Keyword.get_lazy(opts, :statuses, &Fleet.statuses/0)
    {params, local} = split(class, filters)

    [{id, result}] =
      Fleet.read_each(
        [node],
        &Admin.list_quarantined(&1, credential, [class: class, limit: limit] ++ params),
        statuses: statuses
      )

    with {:ok, fetched} <- entries(id, result) do
      {:ok,
       %{
         node_id: id,
         class: class,
         entries: Enum.filter(fetched, &matches?(&1, local)),
         fetched: length(fetched),
         limit: limit,
         full: length(fetched) >= limit,
         narrowed: local |> Map.keys() |> Enum.sort()
       }}
    end
  end

  @doc "A list's size from what the address or a caller gave: 100, 500 or 1 000."
  @spec limit(term()) :: pos_integer()
  def limit(value) when value in @limits, do: value

  def limit(value) when is_binary(value) do
    case Integer.parse(value) do
      {n, ""} -> limit(n)
      _other -> @default_limit
    end
  end

  def limit(_value), do: @default_limit

  # What the node is asked, and what is applied to the rows it returns.
  defp split("policy", filters) do
    {for(key <- [:reason, :since, :until, :tenant], do: {key, filters[key]}),
     Map.take(filters, [:source_id])}
  end

  defp split("verification", filters),
    do: {[], Map.take(filters, [:tenant, :since, :until, :source_id])}

  defp matches?(entry, local) do
    Enum.all?(local, fn
      {:tenant, tenant} -> entry["tenant_id"] == tenant
      {:source_id, source_id} -> entry["source_id"] == source_id
      {:since, since} -> entry["received_at"] >= to_ms(since)
      {:until, until} -> entry["received_at"] <= to_ms(until)
    end)
  end

  defp to_ms(ms) when is_integer(ms), do: ms

  defp to_ms(ms) when is_binary(ms) do
    case Integer.parse(ms) do
      {n, ""} -> n
      _other -> 0
    end
  end

  defp entries(id, {:ok, %{status: status, body: %{"entries" => entries} = body}})
       when is_list(entries) do
    if Enum.all?(entries, &entry?/1),
      do: {:ok, entries},
      else: {:error, %Error{kind: :unexpected, node_id: id, status: status, body: body}}
  end

  defp entries(id, {:ok, %{status: status, body: body}}),
    do: {:error, %Error{kind: :unexpected, node_id: id, status: status, body: body}}

  defp entries(_id, {:error, %Error{}} = error), do: error

  defp entry?(%{"id" => id, "received_at" => at}) when is_binary(id) and is_integer(at),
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

  # ── purging ────────────────────────────────────────────────────────────────

  @doc """
  Delete, on every edge node (`:quarantine` targets, each node its own), up
  to #{@purge_limit} entries of the class matching `filters` (`class`,
  `reason`, `tenant`, `source_id`, `id`, `since`, `until`), oldest first.
  Deleted hooks are gone for good.

  Every filter given is sent: a purge is never widened. A node that deleted
  nothing is `:unchanged`; one without the edge role `:skipped`. A `200` that
  is not what a purge answers is failed as a write the node may have applied.
  `deleted/1` gives what each node deleted. A node that applied it announces
  `{:changed, :quarantine, :all}`.

  Options: `:only` (the node ids to purge on: a retry, or one entry's node),
  and `:targets`, `:statuses` and `:timeout_ms` for `Fleet.Write.run/4`.
  """
  @spec purge(Credential.t(), filters(), keyword()) :: Write.Result.t()
  def purge(%Credential{} = credential, filters, opts \\ []) when is_map(filters) do
    filters = present(filters)
    class = Map.get(filters, :class, "verification")

    unless class in @classes,
      do:
        raise(ArgumentError, "the pen's class is verification or policy, got: #{inspect(class)}")

    params =
      [class: class, limit: @purge_limit] ++
        for key <- [:reason, :tenant, :source_id, :id, :since, :until], do: {key, filters[key]}

    Write.run(
      :quarantine,
      credential,
      fn node, cred, request_opts ->
        node |> Admin.purge_quarantined(cred, params, request_opts) |> purged(node.id)
      end,
      [changed: {:quarantine, :all}] ++ Keyword.take(opts, @write_opts)
    )
  end

  defp purged({:ok, %{body: %{"deleted" => 0, "bytes" => bytes, "more" => more}}} = answer, _id)
       when is_integer(bytes) and is_boolean(more),
       do: {:unchanged, answer}

  defp purged({:ok, %{body: %{"deleted" => n, "bytes" => bytes, "more" => more}}} = answer, _id)
       when is_integer(n) and n > 0 and is_integer(bytes) and is_boolean(more),
       do: answer

  defp purged({:ok, %{status: status, body: body}}, id),
    do: {:error, %Error{kind: :unexpected, node_id: id, status: status, body: body}}

  defp purged({:error, %Error{}} = error, _id), do: error

  @doc """
  What each node of a `purge/3` result deleted, in the outcomes' order:
  `[{node_id, %{deleted, bytes, more}}]`, for every node that answered.
  `more` is true when the node said matches may remain past what one call
  examines, or when it deleted as many as one call deletes.
  """
  @spec deleted(Write.Result.t()) :: [{String.t(), purged()}]
  def deleted(%Write.Result{outcomes: outcomes}) do
    for %{node_id: id, response: %{body: %{"deleted" => n, "bytes" => bytes, "more" => more}}} <-
          outcomes do
      {id, %{deleted: n, bytes: bytes, more: more or n >= @purge_limit}}
    end
  end

  # ── releasing ──────────────────────────────────────────────────────────────

  @doc """
  Release what the pen holds that matches `filters` (`class`, `reason`,
  `tenant`, `source_id`): one quarantine replay job, under one id, on every
  node that can release its pen (`AnkusaConsole.Replays.start/3`). The
  verification class checks each hook again and delivers those that pass;
  the policy class delivers without a new check.

  Returns the job's id and the write's result, or the fields the filter
  failed on (`AnkusaConsole.Replays.validate/1`), before any request.
  Options: `:job_id` (a retry keeps the id), and `:only`, `:targets`,
  `:statuses` and `:timeout_ms` for `Fleet.Write.run/4`.
  """
  @spec release(Credential.t(), filters(), keyword()) ::
          {:ok, {String.t(), Write.Result.t()}} | {:error, Replays.errors()}
  def release(%Credential{} = credential, filters, opts \\ []) when is_map(filters) do
    params =
      filters
      |> Map.take([:class, :reason, :tenant, :source_id])
      |> Map.new(fn {key, value} -> {Atom.to_string(key), value} end)
      |> Map.put("kind", "quarantine")

    with {:ok, spec} <- Replays.validate(params) do
      {:ok, Replays.start(credential, spec, Keyword.take(opts, @release_opts))}
    end
  end

  # ── the pens ───────────────────────────────────────────────────────────────

  @doc """
  Each edge node's pen, in node id order: the nodes of the `:quarantine`
  targets (`AnkusaConsole.Fleet.Targets`: role `edge`, and a node whose
  facts are not known, as a group of its own), with its pen gauges.
  """
  @spec pens() :: [pen()]
  def pens, do: pens(for node <- Fleet.nodes(), do: {node, Fleet.snapshot(node.id)})

  @doc "`pens/0` over the nodes given with their snapshots (`nil` for none yet)."
  @spec pens([{Node.t(), Snapshot.t() | nil}]) :: [pen()]
  def pens(nodes) when is_list(nodes) do
    snapshots = Map.new(nodes, fn {node, snapshot} -> {node.id, snapshot} end)
    known = for {node, snapshot} <- nodes, do: {node, Targets.known(snapshot)}
    facts = Map.new(known, fn {node, facts} -> {node.id, facts} end)
    {:ok, groups} = Targets.groups(:quarantine, known)

    for %Targets.Group{nodes: [node | _], unknown: unknown} <- groups do
      gauges = gauges(unknown, snapshots[node.id])

      %{
        node_id: node.id,
        unknown: unknown,
        entries: gauge(gauges, :quarantine_entries),
        bytes: gauge(gauges, :quarantine_bytes),
        max_bytes: gauge(gauges, :quarantine_max_bytes),
        held_hooks: gauge(gauges, :quarantine_held_hooks),
        release: release(facts[node.id])
      }
    end
  end

  defp gauges(nil, %Snapshot{gauges: gauges}) when is_map(gauges), do: gauges
  defp gauges(_unknown, _snapshot), do: %{}

  defp gauge(gauges, key) do
    case Map.get(gauges, key) do
      n when is_number(n) -> round(n)
      _other -> nil
    end
  end

  defp release(%Facts{roles: roles, wal: wal}) do
    cond do
      "dispatch" not in roles -> :no_dispatch
      wal == :none -> :no_queue
      true -> :ok
    end
  end

  defp release(_unknown), do: :unknown
end
