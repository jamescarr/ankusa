defmodule AnkusaConsole.Fleet.Write do
  @moduledoc """
  One change spread over the fleet: the console's write of a limit, a
  suspension, a route, a source, a replay or a purge to every node that needs
  it, under the operator's credential and one request id.

  `run/4` writes once per target group (`AnkusaConsole.Fleet.targets/1`): a
  node of its own, or the nodes that share one store, written through one of
  them. Every group runs at once, and the result has one outcome per group,
  so a page can say which nodes took the change and which did not. Each
  node's audit trail names the operator's token and carries the same
  `x-request-id`, so the rows of one write can be joined.

  Nothing is repeated that a node may already have applied. Inside a group of
  several nodes the write goes to the first node that is not unreachable or
  unauthorized, and moves to the next (three at most) only when the node
  provably did not take it:

    * the connection was never made (`AnkusaConsole.Api.Error.not_sent?/1`);
    * a `503` whose body carries one of the node's own codes
      (`store_unavailable`, `audit_backlog`, `dispatch_unavailable`);
    * `409 policy_unreadable`: this node cannot read the record, another may.

  A timeout, a closed connection, a `503` without such a code (a proxy or a
  mesh between the console and the node may already have passed the request
  on), any other `5xx` or an answer the route does not give ends that group's
  run as `:failed` with "The node may have applied this; read it again before
  repeating." A `409 policy_conflict` (another node changed the tenant at the
  same moment, and nothing was written) is repeated once on the same node
  after 1 200 ms. Nothing else is retried. A node that answers
  `409 role_not_enabled` is `:skipped`.

  A group of nodes whose facts are not known sends nothing: it fails with the
  reason (`AnkusaConsole.Fleet.Targets`). `AnkusaConsole.Api.Error.message/1`
  of an outcome's `error` is the sentence a page shows.

  After a run in which at least one node applied the write, it sends the
  `{kind, key}` the caller passed as `:changed` on `"changed"`
  (`AnkusaConsole.Changed.broadcast/2`) and asks the nodes that applied it to
  read their audit trail now (`AnkusaConsole.Fleet.poke/2`, probe `:audit`).
  """

  alias AnkusaConsole.Api.Error
  alias AnkusaConsole.{Changed, Credential, Fleet, RequestId}
  alias AnkusaConsole.Fleet.{Node, Targets}
  alias AnkusaConsole.Fleet.Targets.Group

  @task_supervisor AnkusaConsole.TaskSupervisor

  # One request's deadline: 2 s for a connection, 10 s for a write's answer.
  # The task that makes it is shut down 1 s after.
  @request_deadline_ms 12_000
  @shutdown_grace_ms 1_000
  @conflict_pause_ms 1_200
  @max_tries 3

  @node_codes ~w(store_unavailable audit_backlog dispatch_unavailable)

  @may_have_applied "The node may have applied this; read it again before repeating."

  defmodule Result do
    @moduledoc """
    What a write did: its request id, `:applied` when no group failed,
    `:partial` when some did, `:failed` when every one did (or there was none
    to write to), and one outcome per group, in the groups' order.

    An outcome names the node that answered (the group's first node when none
    was asked) and the ids of its group's nodes; `response` is the node's
    answer (`%{status, body}`) when it took the write, and `error` the
    `AnkusaConsole.Api.Error` when it did not.
    """

    @enforce_keys [:request_id, :status, :outcomes]
    defstruct [:request_id, :status, outcomes: []]

    @type result :: :applied | :unchanged | :skipped | :failed

    @type outcome :: %{
            node_id: String.t(),
            group: [String.t()],
            result: result(),
            response: %{status: non_neg_integer(), body: term()} | nil,
            error: Error.t() | nil
          }

    @type t :: %__MODULE__{
            request_id: String.t(),
            status: :applied | :partial | :failed,
            outcomes: [outcome()]
          }
  end

  @typedoc """
  The request one node is sent: `fun.(node, credential, opts)`, where `opts`
  carries the `:request_id` to pass on to the `AnkusaConsole.Api` call. It
  returns that call's result, or `{:unchanged | :skipped, result}` when the
  caller has already judged what the node's answer means for this write (a
  repeat the node already had, a quota reset on a tenant without one).
  """
  @type request_fun ::
          (Node.t(), Credential.t(), keyword() ->
             AnkusaConsole.Api.result() | {:unchanged | :skipped, AnkusaConsole.Api.result()})

  @doc """
  Write `resource` with `fun`, once per target group.

  Options:

    * `:changed` — `{kind, key}` to send on `"changed"` when a node applied it;
    * `:only` — node ids: only the groups holding one of them run (the retry
      of the nodes that failed);
    * `:targets` — the groups to write to, in place of `Fleet.targets/1`'s
      (a list of `AnkusaConsole.Fleet.Targets.Group`, or what `targets/1`
      returns);
    * `:absent_is_unchanged` — a `404` is `:unchanged` (a `DELETE` of what is
      already gone);
    * `:statuses` — the node statuses to go by (`Fleet.statuses/0`);
    * `:timeout_ms` — one request's deadline (#{@request_deadline_ms}); the
      task that makes it is shut down #{@shutdown_grace_ms} ms after.
  """
  @spec run(Targets.resource(), Credential.t(), request_fun(), keyword()) :: Result.t()
  def run(resource, %Credential{} = credential, fun, opts \\ [])
      when is_atom(resource) and is_function(fun, 3) do
    ctx = %{
      credential: credential,
      fun: fun,
      request_id: RequestId.generate(),
      timeout: Keyword.get(opts, :timeout_ms, @request_deadline_ms),
      absent_is_unchanged: Keyword.get(opts, :absent_is_unchanged, false),
      statuses: Keyword.get_lazy(opts, :statuses, &Fleet.statuses/0)
    }

    only = Keyword.get(opts, :only)

    outcomes =
      case targets(resource, opts) do
        {:ok, groups} -> groups |> select(only) |> run_groups(ctx)
        {:error, :read_only} -> read_only(only)
      end

    result = %Result{request_id: ctx.request_id, status: status(outcomes), outcomes: outcomes}
    announce(outcomes, Keyword.get(opts, :changed))
    result
  end

  defp targets(resource, opts) do
    case Keyword.fetch(opts, :targets) do
      {:ok, groups} when is_list(groups) -> {:ok, groups}
      {:ok, targets} -> targets
      :error -> Fleet.targets(resource)
    end
  end

  defp select(groups, nil), do: groups

  defp select(groups, only) when is_list(only),
    do: Enum.filter(groups, fn group -> Enum.any?(Targets.node_ids(group), &(&1 in only)) end)

  # Every group at once. A group's task ends before this backstop (each
  # request has its own deadline); one that did not, or crashed, is failed as
  # a write that may have been applied.
  defp run_groups(groups, ctx) do
    backstop =
      (@max_tries + 1) * (ctx.timeout + @shutdown_grace_ms) + @conflict_pause_ms +
        @shutdown_grace_ms

    groups
    |> Enum.map(fn group ->
      Task.Supervisor.async_nolink(@task_supervisor, fn -> run_group(group, ctx) end)
    end)
    |> Task.yield_many(timeout: backstop, on_timeout: :kill_task)
    |> Enum.zip(groups)
    |> Enum.map(fn
      {{_task, {:ok, outcome}}, _group} ->
        outcome

      {{_task, other}, %Group{nodes: [node | _]} = group} ->
        error = %Error{kind: :unexpected, node_id: node.id, reason: other}
        failed(node.id, group, may_have_applied(error))
    end)
  end

  defp run_group(%Group{unknown: unknown, nodes: [node | _]} = group, _ctx)
       when not is_nil(unknown),
       do: failed(node.id, group, unknown_error(node.id, unknown))

  defp run_group(%Group{nodes: [first | _] = nodes} = group, ctx) do
    candidates =
      nodes
      |> Enum.reject(&(Map.get(ctx.statuses, &1.id) == :unreachable))
      |> Enum.sort_by(&(Map.get(ctx.statuses, &1.id) == :unauthorized))
      |> Enum.take(@max_tries)

    case candidates do
      [] -> failed(first.id, group, Error.unreachable(first.id, :not_asked))
      _ -> try_nodes(candidates, group, ctx, true)
    end
  end

  defp try_nodes([node | rest], group, ctx, may_repeat?) do
    case classify(call(node, ctx), ctx) do
      {:conflict, _error} when may_repeat? ->
        Process.sleep(@conflict_pause_ms)
        try_nodes([node | rest], group, ctx, false)

      {:conflict, error} ->
        failed(node.id, group, error)

      {:next, _error} when rest != [] ->
        try_nodes(rest, group, ctx, may_repeat?)

      {:next, error} ->
        failed(node.id, group, error)

      {result, response, error} ->
        outcome(node.id, group, result, response, error)
    end
  end

  # One request, in a task of its own: a `fun` that raises or never returns
  # is that node's error, not the group's.
  defp call(node, ctx) do
    task =
      Task.Supervisor.async_nolink(@task_supervisor, fn ->
        ctx.fun.(node, ctx.credential, request_id: ctx.request_id)
      end)

    case Task.yield(task, ctx.timeout + @shutdown_grace_ms) || Task.shutdown(task, :brutal_kill) do
      {:ok, answer} ->
        answer

      {:exit, reason} ->
        {:error, %Error{kind: :unexpected, node_id: node.id, reason: {:exit, reason}}}

      nil ->
        {:error, Error.unreachable(node.id, :timeout)}
    end
  end

  defp classify({:ok, response}, _ctx), do: {:applied, response, nil}

  defp classify({result, {:ok, response}}, _ctx) when result in [:unchanged, :skipped],
    do: {result, response, nil}

  defp classify({result, {:error, %Error{} = error}}, _ctx)
       when result in [:unchanged, :skipped],
       do: {result, nil, error}

  defp classify({:error, %Error{} = error}, ctx) do
    cond do
      error.kind == :conflict and error.code == "role_not_enabled" ->
        {:skipped, nil, error}

      error.kind == :not_found and ctx.absent_is_unchanged ->
        {:unchanged, nil, error}

      error.kind == :conflict and error.code == "policy_conflict" ->
        {:conflict, error}

      not_taken?(error) ->
        {:next, error}

      error.kind in [:unreachable, :unavailable, :unexpected] ->
        {:failed, nil, may_have_applied(error)}

      true ->
        {:failed, nil, error}
    end
  end

  # The node provably did not take the write, so another node of the group may.
  defp not_taken?(%Error{} = error) do
    Error.not_sent?(error) or
      (error.kind == :conflict and error.code == "policy_unreadable") or
      (error.status == 503 and error.code in @node_codes)
  end

  defp may_have_applied(%Error{} = error), do: %{error | message: @may_have_applied}

  defp unknown_error(id, :not_reached) do
    %Error{
      kind: :unreachable,
      node_id: id,
      reason: :not_reached,
      message: "Not reached since the console started; its roles are unknown."
    }
  end

  defp unknown_error(id, {:forbidden, scope}) do
    %Error{
      kind: :forbidden,
      node_id: id,
      scope: scope,
      message: "The service token lacks #{scope} on #{id}; its roles are unknown."
    }
  end

  # Sources on a fleet whose every node keeps them in its config file: no
  # node can take the write, and each one says so.
  defp read_only(only) do
    for node <- Fleet.nodes(), is_nil(only) or node.id in only do
      error = %Error{kind: :conflict, node_id: node.id, code: "source_store_read_only"}
      outcome(node.id, %Group{nodes: [node]}, :failed, nil, error)
    end
  end

  defp failed(node_id, group, error), do: outcome(node_id, group, :failed, nil, error)

  defp outcome(node_id, group, result, response, error) do
    %{
      node_id: node_id,
      group: Targets.node_ids(group),
      result: result,
      response: response,
      error: error
    }
  end

  defp status(outcomes) do
    failed = Enum.count(outcomes, &(&1.result == :failed))

    cond do
      failed == length(outcomes) -> :failed
      failed == 0 -> :applied
      true -> :partial
    end
  end

  defp announce(outcomes, changed) do
    case for(%{result: :applied, node_id: id} <- outcomes, do: id) do
      [] ->
        :ok

      applied ->
        case changed do
          {kind, key} -> Changed.broadcast(kind, key)
          nil -> :ok
        end

        Fleet.poke(applied, :audit)
    end
  end
end
