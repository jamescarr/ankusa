defmodule AnkusaConsole.Tenants.Limits do
  @moduledoc """
  A tenant's limit override, written to every node that needs it.

  A limit is a node's own unless `rate_limits.overrides: fleet` shares it
  through the fleet's store (docs/multi-tenancy.md, "Setting a tenant's
  plan"), so `put/4`, `delete/3` and `apply_from/4` go through
  `AnkusaConsole.Fleet.Write.run/4` on the `:limits` targets: once per node
  that keeps its own, once per shared store, under the operator's credential
  and one request id. A write that a node applied announces
  `{:changed, :tenant, tenant}`.

  `validate/1` checks what the limit editor's form holds before anything is
  sent, by the rules of `RateLimit`, `Quota` and `Hold` in core's OpenAPI
  document; what only a node can know (its largest body, whether it has a disk
  queue for `on_exceed: quarantine`) is the node's to refuse, and its sentence
  is shown as it wrote it. An override replaces the configured limit whole: a
  key left out is unset, not inherited.
  """

  alias AnkusaConsole.Api.{Admin, Error}
  alias AnkusaConsole.{Credential, Fleet}
  alias AnkusaConsole.Fleet.{Targets, Write}

  @typedoc "A limit as a node takes it: JSON-shaped, string keys."
  @type limit :: %{optional(String.t()) => term()}

  @typedoc "What the form failed on: a dotted path (`quota.hooks`) and its sentence."
  @type errors :: %{optional(String.t()) => String.t()}

  # The limit's own keys, the quota's and the hold's, each with its rule.
  @limit_fields [
    {"rate", :positive, :required},
    {"burst", :count, :required},
    {"bytes_per_second", :positive, :optional},
    {"burst_bytes", :count, :optional},
    {"max_body_bytes", :count, :optional},
    {"max_queue", :count, :optional},
    {"max_queue_bytes", :count, :optional}
  ]

  @quota_fields ~w(period hooks bytes on_exceed warn_percent)
  @periods ~w(day month manual)

  @hold_fields [
    {"max_hooks", :count},
    {"max_bytes", :count},
    {"days", {:range, 1, 365}},
    {"rate", :positive},
    {"burst", :count}
  ]

  @write_opts [:only, :targets, :statuses, :timeout_ms]

  @doc """
  Check the editor's form and return the limit it describes.

  `params` is the form's string-keyed map: the limit's keys, `"quota"` and
  `"hold"` as maps of theirs. A value is a string as a form sends it, or a
  number; blank is absent; a key the form does not have is ignored. A quota is
  there when one of its fields is filled (`on_exceed: reject` alone is not:
  it is the default, and it is left out of the limit), a hold likewise. A
  whole number written as a decimal (`120.0`) is that integer.
  """
  @spec validate(map()) :: {:ok, limit()} | {:error, errors()}
  def validate(params) when is_map(params) do
    {limit, errors} =
      Enum.reduce(@limit_fields, {%{}, %{}}, fn {key, rule, presence}, acc ->
        field(acc, key, key, Map.get(params, key), rule, presence)
      end)

    errors =
      case Map.get(limit, "burst_bytes") do
        nil -> errors
        _ when is_map_key(limit, "bytes_per_second") -> errors
        _ -> Map.put_new(errors, "burst_bytes", "Needs bytes per second.")
      end

    {limit, errors} = quota(section(params, "quota"), {limit, errors})
    {limit, errors} = hold(section(params, "hold"), {limit, errors})

    if errors == %{}, do: {:ok, limit}, else: {:error, errors}
  end

  defp section(params, key) do
    case Map.get(params, key) do
      %{} = section -> section
      _absent -> %{}
    end
  end

  defp quota(quota, {limit, errors}) do
    if filled?(Map.delete(quota, "on_exceed")) or Map.get(quota, "on_exceed") == "quarantine" do
      {q, errors} =
        {%{}, errors}
        |> period(quota["period"])
        |> field("hooks", "quota.hooks", quota["hooks"], :count, :optional)
        |> field("bytes", "quota.bytes", quota["bytes"], :count, :optional)
        |> on_exceed(quota["on_exceed"])
        |> field(
          "warn_percent",
          "quota.warn_percent",
          quota["warn_percent"],
          {:range, 1, 99},
          :optional
        )

      errors =
        if blank?(quota["hooks"]) and blank?(quota["bytes"]),
          do:
            Map.put_new(errors, "quota.hooks", "A quota needs at least one of hooks and bytes."),
          else: errors

      {Map.put(limit, "quota", q), errors}
    else
      {limit, errors}
    end
  end

  defp period({q, errors}, value) do
    case text(value) do
      nil ->
        {q,
         Map.put(errors, "quota.period", "Choose a period, or clear the quota's other fields.")}

      period when period in @periods ->
        {Map.put(q, "period", period), errors}

      _other ->
        {q, Map.put(errors, "quota.period", "Must be one of day, month, manual.")}
    end
  end

  defp on_exceed({q, errors}, value) do
    case text(value) do
      nil -> {q, errors}
      "reject" -> {q, errors}
      "quarantine" -> {Map.put(q, "on_exceed", "quarantine"), errors}
      _other -> {q, Map.put(errors, "quota.on_exceed", "Must be one of reject, quarantine.")}
    end
  end

  defp hold(hold, {limit, errors}) do
    if filled?(hold) do
      {h, errors} =
        Enum.reduce(@hold_fields, {%{}, errors}, fn {key, rule}, acc ->
          field(acc, key, "hold." <> key, hold[key], rule, :optional)
        end)

      {Map.put(limit, "hold", h), errors}
    else
      {limit, errors}
    end
  end

  defp filled?(section), do: Enum.any?(section, fn {_key, value} -> not blank?(value) end)

  defp field({acc, errors}, key, path, value, rule, presence) do
    case number(value) do
      :absent when presence == :required -> {acc, Map.put(errors, path, "Required.")}
      :absent -> {acc, errors}
      number -> check(rule, number, acc, errors, key, path)
    end
  end

  defp check(:positive, n, acc, errors, key, _path) when is_number(n) and n > 0,
    do: {Map.put(acc, key, n), errors}

  defp check(:positive, _n, acc, errors, _key, path),
    do: {acc, Map.put(errors, path, "Must be a number greater than 0.")}

  defp check(:count, n, acc, errors, key, _path) when is_integer(n) and n >= 1,
    do: {Map.put(acc, key, n), errors}

  defp check(:count, _n, acc, errors, _key, path),
    do: {acc, Map.put(errors, path, "Must be a whole number of at least 1.")}

  defp check({:range, low, high}, n, acc, errors, key, _path)
       when is_integer(n) and n >= low and n <= high,
       do: {Map.put(acc, key, n), errors}

  defp check({:range, low, high}, _n, acc, errors, _key, path),
    do: {acc, Map.put(errors, path, "Must be a whole number from #{low} to #{high}.")}

  # A form's value as a number: an integer when it is whole, `:absent` when
  # blank, `:not_a_number` for anything else.
  defp number(nil), do: :absent
  defp number(value) when is_integer(value), do: value
  defp number(value) when is_float(value), do: whole(value)

  defp number(value) when is_binary(value) do
    case String.trim(value) do
      "" ->
        :absent

      text ->
        case Integer.parse(text) do
          {n, ""} ->
            n

          _ ->
            case Float.parse(text) do
              {f, ""} -> whole(f)
              _ -> :not_a_number
            end
        end
    end
  end

  defp number(_value), do: :not_a_number

  defp whole(f) when f == trunc(f) and abs(f) < 1.0e15, do: trunc(f)
  defp whole(f), do: f

  defp text(value) when is_binary(value) do
    case String.trim(value) do
      "" -> nil
      text -> text
    end
  end

  defp text(_value), do: nil

  defp blank?(value), do: is_nil(value) or (is_binary(value) and String.trim(value) == "")

  @doc """
  A node's limit entry (`GET /v1/tenants/{tenant}/rate-limit`, or a usage
  body's `limit`) as `put/4` would write it: without `tenant` and `source`,
  without what reads the same as its absence (an `on_exceed` of `reject`, an
  empty `hold`). `nil` for an unlimited tenant (`source: none`).
  """
  @spec definition(map() | nil) :: limit() | nil
  def definition(%{"rate" => rate} = entry) when is_number(rate) do
    entry
    |> Map.drop(["tenant", "source"])
    |> Map.update("quota", nil, fn
      %{"on_exceed" => "reject"} = quota -> Map.delete(quota, "on_exceed")
      quota -> quota
    end)
    |> Enum.reject(fn {key, value} -> is_nil(value) or (key == "hold" and value == %{}) end)
    |> Map.new()
  end

  def definition(_entry), do: nil

  @doc """
  The editor's form for a limit: every field as a string, `""` where the limit
  has none, `"quota"` and `"hold"` always present. `validate/1` of it gives the
  limit back.
  """
  @spec params(limit() | nil) :: map()
  def params(limit) do
    limit = limit || %{}
    quota = Map.get(limit, "quota") || %{}
    hold = Map.get(limit, "hold") || %{}

    @limit_fields
    |> Map.new(fn {key, _rule, _presence} -> {key, shown(limit[key])} end)
    |> Map.put("quota", Map.new(@quota_fields, &{&1, shown(quota[&1])}))
    |> Map.put("hold", Map.new(@hold_fields, fn {key, _rule} -> {key, shown(hold[key])} end))
  end

  defp shown(nil), do: ""
  defp shown(value) when is_binary(value), do: value
  defp shown(value) when is_integer(value), do: Integer.to_string(value)
  defp shown(value) when is_float(value), do: value |> whole() |> to_string()

  @doc """
  Set the tenant's override to `limit` on every `:limits` target.

  Options: `:only` (the node ids to retry), and `:targets`, `:statuses` and
  `:timeout_ms` for `Fleet.Write.run/4`.
  """
  @spec put(Credential.t(), String.t(), limit(), keyword()) :: Write.Result.t()
  def put(%Credential{} = credential, tenant, limit, opts \\ []) when is_map(limit) do
    Write.run(
      :limits,
      credential,
      &Admin.put_tenant_rate_limit(&1, &2, tenant, limit, &3),
      [changed: {:tenant, tenant}] ++ Keyword.take(opts, @write_opts)
    )
  end

  @doc """
  Remove the tenant's override on every `:limits` target: each node applies
  its configured limit again. A node that has none (`404
  rate_limit_not_found`) is `:unchanged`. Options as `put/4`.
  """
  @spec delete(Credential.t(), String.t(), keyword()) :: Write.Result.t()
  def delete(%Credential{} = credential, tenant, opts \\ []) do
    Write.run(
      :limits,
      credential,
      &Admin.delete_tenant_rate_limit(&1, &2, tenant, &3),
      [changed: {:tenant, tenant}, absent_is_unchanged: true] ++ Keyword.take(opts, @write_opts)
    )
  end

  @doc """
  Make the other nodes' limit for `tenant` the one `node_id` has: its override
  is put on every other `:limits` group; when `node_id` has no override (its
  limit is the configured one), the other groups' overrides are removed.

  The node's limit is read first, with the same credential; an error of that
  read is returned as it is. Options as `put/4` (`:only` limits the write, not
  the read).
  """
  @spec apply_from(Credential.t(), String.t(), String.t(), keyword()) ::
          {:ok, Write.Result.t()} | {:error, Error.t()}
  def apply_from(%Credential{} = credential, tenant, node_id, opts \\ []) do
    groups =
      case Keyword.get_lazy(opts, :targets, fn -> Fleet.targets(:limits) end) do
        {:ok, groups} -> groups
        groups when is_list(groups) -> groups
      end

    case Enum.split_with(groups, &(node_id in Targets.node_ids(&1))) do
      {[], _others} ->
        {:error,
         %Error{
           kind: :not_found,
           node_id: node_id,
           message: "#{node_id} is not an edge node of this fleet."
         }}

      {[group | _], others} ->
        source = Enum.find(group.nodes, &(&1.id == node_id))
        opts = Keyword.put(opts, :targets, others)

        case Admin.get_tenant_rate_limit(source, credential, tenant) do
          {:ok, %{body: %{"source" => "override"} = entry}} ->
            {:ok, put(credential, tenant, definition(entry), opts)}

          {:ok, %{body: %{}}} ->
            {:ok, delete(credential, tenant, opts)}

          {:ok, %{status: status}} ->
            {:error, %Error{kind: :unexpected, node_id: node_id, status: status}}

          {:error, %Error{} = error} ->
            {:error, error}
        end
    end
  end
end
