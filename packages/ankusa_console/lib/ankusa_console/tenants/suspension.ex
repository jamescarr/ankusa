defmodule AnkusaConsole.Tenants.Suspension do
  @moduledoc """
  A tenant's suspension, set and lifted on every node that needs it, and its
  quota count reset on every edge node.

  A suspension is kept with the tenant's limit override: it is a node's own
  unless `rate_limits.overrides: fleet` shares it through the fleet's store
  (docs/multi-tenancy.md, "Suspending a tenant"). So `suspend/5` and
  `resume/3` go through `AnkusaConsole.Fleet.Write.run/4` on the
  `:suspension` targets: once per node that keeps its own, once per shared
  store, under the operator's credential and one request id. A quota count is
  always a node's own, even where the fleet counts it (`POST …/quota/reset`
  clears the count of the node it is sent to), so `reset_quota/3` writes to
  every edge node, each a group of its own (`:quota`).

  `mode: reject` answers every hook the tenant sends `403`; `mode: quarantine`
  holds every verified one in the tenant's share of the pen, which a node
  without a disk queue refuses (`400 invalid_suspension`): its sentence is
  shown as it wrote it. A write that a node applied announces
  `{:changed, :tenant, tenant}`.
  """

  alias AnkusaConsole.Api.{Admin, Error}
  alias AnkusaConsole.Credential
  alias AnkusaConsole.Fleet.Write

  @modes ~w(reject quarantine)
  @max_reason_bytes 256

  @write_opts [:only, :targets, :statuses, :timeout_ms]

  @typedoc "A suspension as the form describes it."
  @type suspension :: %{mode: String.t(), reason: String.t() | nil}

  @typedoc ~S|What the form failed on: `"mode"` or `"reason"`, and its sentence.|
  @type errors :: %{optional(String.t()) => String.t()}

  @doc """
  Check the suspension form: `"mode"` (`reject` or `quarantine`) and an
  optional `"reason"` of at most #{@max_reason_bytes} bytes, kept as typed. A
  blank reason is none.
  """
  @spec validate(map()) :: {:ok, suspension()} | {:error, errors()}
  def validate(params) when is_map(params) do
    mode = Map.get(params, "mode")

    reason =
      case Map.get(params, "reason") do
        reason when is_binary(reason) -> if String.trim(reason) == "", do: nil, else: reason
        _absent -> nil
      end

    errors =
      %{}
      |> then(
        &if(mode in @modes, do: &1, else: Map.put(&1, "mode", "Choose reject or quarantine."))
      )
      |> then(fn errors ->
        if reason && byte_size(reason) > @max_reason_bytes,
          do:
            Map.put(
              errors,
              "reason",
              "At most #{@max_reason_bytes} bytes; this is #{byte_size(reason)}."
            ),
          else: errors
      end)

    if errors == %{}, do: {:ok, %{mode: mode, reason: reason}}, else: {:error, errors}
  end

  @doc """
  Suspend `tenant` in `mode` with `reason` (or none) on every `:suspension`
  target. On a node where the tenant is already suspended it changes the mode
  or reason and keeps `since`; the node answers `200` either way.

  Options: `:only` (the node ids to retry), and `:targets`, `:statuses` and
  `:timeout_ms` for `Fleet.Write.run/4`.
  """
  @spec suspend(Credential.t(), String.t(), String.t(), String.t() | nil, keyword()) ::
          Write.Result.t()
  def suspend(%Credential{} = credential, tenant, mode, reason, opts \\ []) do
    body = %{"mode" => mode, "reason" => reason}

    Write.run(
      :suspension,
      credential,
      &Admin.suspend_tenant(&1, &2, tenant, body, &3),
      [changed: {:tenant, tenant}] ++ Keyword.take(opts, @write_opts)
    )
  end

  @doc """
  Lift the tenant's suspension on every `:suspension` target. A node where it
  is not suspended (`404 not_suspended`) is `:unchanged`. What was held while
  it was suspended stays held until released. Options as `suspend/5`.
  """
  @spec resume(Credential.t(), String.t(), keyword()) :: Write.Result.t()
  def resume(%Credential{} = credential, tenant, opts \\ []) do
    Write.run(
      :suspension,
      credential,
      fn node, cred, request_opts ->
        case Admin.resume_tenant(node, cred, tenant, request_opts) do
          {:error, %Error{kind: :not_found, code: "not_suspended"}} = answer ->
            {:unchanged, answer}

          answer ->
            answer
        end
      end,
      [changed: {:tenant, tenant}] ++ Keyword.take(opts, @write_opts)
    )
  end

  @doc """
  Reset the tenant's quota count on every edge node (`:quota`), each its own.
  A node whose limit for the tenant carries no quota (`409 no_quota`) is
  `:skipped`, with a sentence saying so. Each node that reset its count
  answers what it cleared: `previous/1`. Options as `suspend/5`.
  """
  @spec reset_quota(Credential.t(), String.t(), keyword()) :: Write.Result.t()
  def reset_quota(%Credential{} = credential, tenant, opts \\ []) do
    Write.run(
      :quota,
      credential,
      fn node, cred, request_opts ->
        case Admin.reset_tenant_quota(node, cred, tenant, request_opts) do
          {:error, %Error{kind: :conflict, code: "no_quota"} = error} ->
            message =
              "No quota applies to this tenant on #{node.id}; there is nothing to reset."

            {:skipped, {:error, %{error | message: message}}}

          answer ->
            answer
        end
      end,
      [changed: {:tenant, tenant}] ++ Keyword.take(opts, @write_opts)
    )
  end

  @doc """
  What each node that reset the count cleared: `[{node_id, %{hooks, bytes}}]`,
  in the outcomes' order, from a `reset_quota/3` result.
  """
  @spec previous(Write.Result.t()) :: [
          {String.t(), %{hooks: non_neg_integer(), bytes: non_neg_integer()}}
        ]
  def previous(%Write.Result{outcomes: outcomes}) do
    for %{result: :applied, node_id: id, response: %{body: %{"previous" => %{} = previous}}} <-
          outcomes,
        do: {id, %{hooks: count(previous["hooks"]), bytes: count(previous["bytes"])}}
  end

  defp count(n) when is_integer(n), do: n
  defp count(_n), do: 0
end
