defmodule AnkusaConsole.Auth do
  @moduledoc """
  Whether a bearer token may sign in to the console: `verify/2` asks the
  fleet.

  An operator's token must hold `tenant:*`: the console shows the whole fleet,
  and a node holds a token limited to some tenants to them whatever it asks.
  It must also hold what the shared pollers show every operator from their
  cache (the audit trail, the queue, the config, the replay jobs), so that
  cache shows nothing the token could not read itself.

  `verify/2` asks at most three nodes, the ones not known to be unreachable
  first, one after another until one answers, 8 s in all. On a node it reads
  `GET /v1/rate-limits?tenant=<probe>&limit=1` with the token, where the probe
  is `console-probe-` and 16 random hex characters, a tenant nobody has:

    * `401` is `{:error, :invalid_token}`;
    * `200`, or `409 role_not_enabled` (the node does not run the role that
      serves it), is an operator, as far as this route goes;
    * `403` naming `tenant:<probe>` is `{:error, :tenant_limited}`: the token
      holds the scope but not `tenant:*`;
    * `403` naming the route's scope moves on to `/v1/dlq`, `/v1/replays` and
      `/v1/quarantine` with the same parameters, and four such refusals are
      `{:error, :no_read_scope}`.

  For an operator it then reads, on the node that answered,
  `GET /v1/audit?limit=1` (`audit:read`), `GET /v1/wal` (`metrics:read`),
  `GET /v1/config` (`config:read`) and `GET /v1/replays?tenant=<probe>`
  (`replays:read`): a `403` on any of them is `{:error, {:missing_scope,
  scope}}`; `409 role_not_enabled` and `409 wal_disabled` pass.

  Any other answer from a node (no answer, a `5xx`, something unexpected)
  moves on to the next node; no node left is `{:error, :fleet_unreachable}`.
  At most five verifications run at once (`AnkusaConsole.Sessions.checkout/1`):
  the sixth is `{:error, :throttled}` without a request.
  """

  alias AnkusaConsole.Api.{Admin, Error}
  alias AnkusaConsole.{Credential, Fleet, Sessions}

  @max_nodes 3
  @budget_ms 8_000
  @request_ms 2_500

  # The token as an HTTP header value carries it: visible ASCII, no space.
  @token_re ~r/\A[\x21-\x7E]{1,4096}\z/

  @type reason ::
          :invalid_token
          | :tenant_limited
          | :no_read_scope
          | {:missing_scope, String.t()}
          | :fleet_unreachable
          | :throttled

  @doc """
  Checks `token` against the fleet; `{:ok, credential}` for an operator.

  Options: `:nodes`, the nodes to ask instead of the fleet's (in that order).
  """
  @spec verify(String.t(), keyword()) :: {:ok, Credential.t()} | {:error, reason()}
  def verify(token, opts \\ [])

  def verify(token, opts) when is_binary(token) do
    if Regex.match?(@token_re, token), do: checked(token, opts), else: {:error, :invalid_token}
  end

  def verify(_token, _opts), do: {:error, :invalid_token}

  @doc "The sentence the sign-in page shows for a refusal."
  @spec message(reason()) :: String.t()
  def message(:invalid_token), do: "The fleet did not accept this token."

  def message(:tenant_limited),
    do: "This token is limited to some tenants. The console needs one that holds tenant:*."

  def message(:no_read_scope),
    do:
      "This token holds none of the read scopes the console signs in with " <>
        "(rate_limits:read, dlq:read, replays:read, quarantine:read)."

  def message({:missing_scope, scope}), do: "This token lacks #{scope}."
  def message(:fleet_unreachable), do: "No node of the fleet answered. Try again in a moment."
  def message(:throttled), do: "Too many sign-ins are being checked. Try again in a moment."

  defp checked(token, opts) do
    case Sessions.checkout() do
      {:ok, slot} ->
        try do
          run(Credential.operator(token), nodes(opts))
        after
          Sessions.checkin(slot)
        end

      {:error, :throttled} ->
        {:error, :throttled}
    end
  end

  # The fleet's nodes, those not known to be unreachable first.
  defp nodes(opts) do
    case Keyword.fetch(opts, :nodes) do
      {:ok, nodes} ->
        Enum.take(nodes, @max_nodes)

      :error ->
        statuses = Fleet.statuses()

        Fleet.nodes()
        |> Enum.sort_by(&(Map.get(statuses, &1.id) == :unreachable))
        |> Enum.take(@max_nodes)
    end
  end

  # In a task, so a node that takes its connect timeout on top of a request's
  # cannot hold the sign-in past the budget.
  defp run(credential, nodes) do
    deadline = now_ms() + @budget_ms
    probe = "console-probe-" <> Base.encode16(:crypto.strong_rand_bytes(8), case: :lower)

    task =
      Task.Supervisor.async_nolink(AnkusaConsole.TaskSupervisor, fn ->
        ask(nodes, credential, probe, deadline)
      end)

    case Task.yield(task, @budget_ms + 1_000) || Task.shutdown(task, :brutal_kill) do
      {:ok, result} -> result
      {:exit, reason} -> exit(reason)
      nil -> {:error, :fleet_unreachable}
    end
  end

  defp ask([], _credential, _probe, _deadline), do: {:error, :fleet_unreachable}

  defp ask([node | rest], credential, probe, deadline) do
    case on_node(node, credential, probe, deadline) do
      :no_answer -> ask(rest, credential, probe, deadline)
      :ok -> {:ok, credential}
      {:error, _reason} = refused -> refused
    end
  end

  defp on_node(node, credential, probe, deadline) do
    with :ok <- sign_in_scope(node, credential, probe, deadline),
         do: cached_scopes(node, credential, probe, deadline)
  end

  # The four routes an operator may be recognised by, in order.
  defp sign_in_scope(node, credential, probe, deadline) do
    params = [tenant: probe, limit: 1]

    [
      &Admin.list_rate_limits/4,
      &Admin.list_dead_letters/4,
      &Admin.list_replays/4,
      &Admin.list_quarantined/4
    ]
    |> Enum.reduce_while({:error, :no_read_scope}, fn list, refused ->
      answer = within(deadline, &list.(node, credential, params, timeout_ms: &1))

      case sign_in_answer(answer) do
        :next -> {:cont, refused}
        other -> {:halt, other}
      end
    end)
  end

  defp sign_in_answer({:ok, _response}), do: :ok
  defp sign_in_answer({:error, %Error{kind: :conflict, code: "role_not_enabled"}}), do: :ok
  defp sign_in_answer({:error, %Error{kind: :unauthorized}}), do: {:error, :invalid_token}

  defp sign_in_answer({:error, %Error{kind: :forbidden, scope: "tenant:" <> _tenant}}),
    do: {:error, :tenant_limited}

  defp sign_in_answer({:error, %Error{kind: :forbidden}}), do: :next
  defp sign_in_answer({:error, _no_answer}), do: :no_answer

  # What the shared pollers show every operator from their cache.
  defp cached_scopes(node, credential, probe, deadline) do
    [
      {"audit:read", &Admin.list_audit(node, credential, [limit: 1], timeout_ms: &1)},
      {"metrics:read", &Admin.get_wal(node, credential, timeout_ms: &1)},
      {"config:read", &Admin.get_config(node, credential, timeout_ms: &1)},
      {"replays:read", &Admin.list_replays(node, credential, [tenant: probe], timeout_ms: &1)}
    ]
    |> Enum.reduce_while(:ok, fn {scope, read}, :ok ->
      case scope_answer(within(deadline, read), scope) do
        :ok -> {:cont, :ok}
        other -> {:halt, other}
      end
    end)
  end

  defp scope_answer({:ok, _response}, _scope), do: :ok

  defp scope_answer({:error, %Error{kind: :conflict, code: code}}, _scope)
       when code in ["role_not_enabled", "wal_disabled"],
       do: :ok

  defp scope_answer({:error, %Error{kind: :forbidden, scope: scope}}, expected),
    do: {:error, {:missing_scope, scope || expected}}

  defp scope_answer({:error, %Error{kind: :unauthorized}}, _scope), do: {:error, :invalid_token}
  defp scope_answer({:error, _no_answer}, _scope), do: :no_answer

  # One request with what is left of the budget, at most `@request_ms`.
  defp within(deadline, request) do
    case deadline - now_ms() do
      left when left > 0 -> request.(min(left, @request_ms))
      _spent -> {:error, :out_of_time}
    end
  end

  defp now_ms, do: System.monotonic_time(:millisecond)
end
