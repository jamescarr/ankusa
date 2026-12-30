defmodule AnkusaConsole.Replays do
  @moduledoc """
  Replay jobs across the fleet: one job started on every node that can run
  it, under one id, then followed and steered as one.

  A job lives on one node (`Ankusa.Replay`): it re-sends that node's dead
  letters, or releases that node's quarantine pen, so a fleet's replay is one
  job per node. `start/3` sends the same `POST /v1/replays` with one `job_id`
  (`AnkusaConsole.UUID.v7/0`) to every node through
  `AnkusaConsole.Fleet.Write.run/4`: a dead-letter replay (`kind: dlq`) to the
  `:replays` targets (role `dispatch`), a quarantine release
  (`kind: quarantine`) to the `:release` targets (roles `edge` and
  `dispatch`, a disk queue). A node answers `202` for the job it created and
  `200` for one it already had (the same id, or a live job of the same kind
  and filter), which is no change; starting again with the same id after a
  node failed is therefore safe.

  `jobs/0` is the fleet's view of the jobs, from what each node's replays
  probe (`AnkusaConsole.Fleet.Probe.Replays`) last read: no request. `patch/4`
  pauses, resumes, cancels or re-rates a job on every node that has it; a
  node where it is finished answers `409 replay_finished`, which is no change.
  """

  alias AnkusaConsole.{Api, Credential, Fleet, UUID}
  alias AnkusaConsole.Api.{Admin, Error}
  alias AnkusaConsole.Fleet.{Probe, Targets, Write}

  @write_opts [:only, :targets, :statuses, :timeout_ms]

  @kinds %{"dlq" => :replays, "quarantine" => :release}
  @error_classes ~w(permanent throttled transient)
  @classes ~w(verification policy)
  @reasons ~w(quota_exceeded suspended)
  @states ~w(running paused cancelled)
  # The state a job shows when its nodes differ: the first one any node is in.
  @precedence ~w(running paused failed cancelled done)
  @min_rate 1
  @max_rate 100_000
  @min_max_lag_ms 100
  @max_max_lag_ms 600_000
  # The last millisecond of the year 9999: a time a page can still write.
  @max_time_ms 253_402_300_799_999
  @counters ~w(moved scanned skipped delivered dead)a

  @typedoc """
  A job across the fleet: its id, kind, filter, `tenant_count` and when it
  was first created; `state`, the state the fleet shows (`running` when any
  node runs it, else `paused`, `failed`, `cancelled`, `done` in that order);
  each node's copy, by node id; and the counters summed over the nodes.
  """
  @type job :: %{
          id: String.t(),
          kind: String.t(),
          filter: map(),
          tenant_count: non_neg_integer(),
          created_at: integer() | nil,
          state: String.t(),
          nodes: [{String.t(), Probe.Replays.job()}],
          moved: non_neg_integer(),
          scanned: non_neg_integer(),
          skipped: non_neg_integer(),
          delivered: non_neg_integer(),
          dead: non_neg_integer()
        }

  @typedoc "What the New form failed on: a field and its sentence."
  @type errors :: %{optional(String.t()) => String.t()}

  @doc "The kinds a job can be started as from the console."
  @spec kinds() :: [String.t()]
  def kinds, do: Map.keys(@kinds)

  @doc "The fleet's jobs, newest first, from the replays probe's table."
  @spec jobs() :: [job()]
  def jobs do
    ids = MapSet.new(Fleet.nodes(), & &1.id)
    jobs(for {id, _jobs} = row <- Probe.Replays.rows(), MapSet.member?(ids, id), do: row)
  end

  @doc "`jobs/0` over the rows given, `[{node_id, [job]}]`."
  @spec jobs([{String.t(), [Probe.Replays.job()]}]) :: [job()]
  def jobs(rows) when is_list(rows) do
    rows
    |> Enum.flat_map(fn {node_id, jobs} -> Enum.map(jobs, &{node_id, &1}) end)
    |> Enum.group_by(fn {_node_id, job} -> job.id end)
    |> Enum.map(fn {id, copies} -> group(id, Enum.sort_by(copies, &elem(&1, 0))) end)
    |> Enum.sort_by(&{&1.created_at || 0, &1.id}, :desc)
  end

  defp group(id, [{_node_id, first} | _] = copies) do
    jobs = Enum.map(copies, &elem(&1, 1))
    states = Enum.map(jobs, & &1.state)

    %{
      id: id,
      kind: first.kind,
      filter: first.filter,
      tenant_count: first.tenant_count,
      created_at:
        jobs |> Enum.map(& &1.created_at) |> Enum.reject(&is_nil/1) |> Enum.min(fn -> nil end),
      state: Enum.find(@precedence, hd(states), &(&1 in states)),
      nodes: copies
    }
    |> Map.merge(
      Map.new(@counters, fn key -> {key, jobs |> Enum.map(&Map.fetch!(&1, key)) |> Enum.sum()} end)
    )
  end

  @doc "One job of `jobs/0` by id, or `nil`."
  @spec job(String.t()) :: job() | nil
  def job(id) when is_binary(id), do: Enum.find(jobs(), &(&1.id == id))

  @doc """
  The nodes a job of `kind` (`"dlq"` or `"quarantine"`) is started on:
  `nodes`, whose facts say they run it, and `unknown`, whose facts are not
  known and which are asked too (`AnkusaConsole.Fleet.Targets`).
  """
  @spec targets(String.t()) :: %{nodes: [String.t()], unknown: [String.t()]}
  def targets(kind) do
    {:ok, groups} = kind |> resource!() |> Fleet.targets()
    {unknown, known} = Enum.split_with(groups, & &1.unknown)

    %{
      nodes: Enum.flat_map(known, &Targets.node_ids/1),
      unknown: Enum.flat_map(unknown, &Targets.node_ids/1)
    }
  end

  defp resource!(kind) do
    case Map.fetch(@kinds, kind) do
      {:ok, resource} -> resource
      :error -> raise ArgumentError, "a replay's kind is dlq or quarantine, got: #{inspect(kind)}"
    end
  end

  # ── the New form ───────────────────────────────────────────────────────────

  @doc """
  Check the New form (string keys) and give the spec it sends, or the fields
  it failed on.

  `"kind"` is `dlq` or `quarantine`. A `dlq` job takes `tenant`, `source_id`,
  `sink` (the sink's position in its source, from 0), `error_class`
  (`permanent`, `throttled`, `transient`) and `since` (unix milliseconds); a
  `quarantine` job takes `class` (`verification`, the node's default and not
  sent, or `policy`), `reason` (`quota_exceeded` or `suspended`, taken with
  `policy` only and dropped otherwise), `tenant` and `source_id`. Both take
  `rate` (#{@min_rate} to
  #{@max_rate} a second) and `max_lag_ms` (#{@min_max_lag_ms} to
  #{@max_max_lag_ms}); a blank one is the node's default (1 000 and 2 000). A
  blank field is not sent, and a field the kind does not take is dropped.
  """
  @spec validate(map()) :: {:ok, map()} | {:error, errors()}
  def validate(params) when is_map(params) do
    params = Map.new(params, fn {key, value} -> {to_string(key), blank(value)} end)

    case params["kind"] do
      kind when kind in ["dlq", "quarantine"] ->
        {spec, errors} =
          kind
          |> fields()
          |> Enum.reduce({%{"kind" => kind}, %{}}, fn field, acc ->
            check(field, params[field], params, acc)
          end)

        if errors == %{}, do: {:ok, spec}, else: {:error, errors}

      _other ->
        {:error, %{"kind" => "Choose dead letters or quarantine."}}
    end
  end

  defp fields("dlq"), do: ~w(tenant source_id sink error_class since rate max_lag_ms)
  defp fields("quarantine"), do: ~w(class reason tenant source_id rate max_lag_ms)

  defp blank(value) when is_binary(value) do
    case String.trim(value) do
      "" -> nil
      trimmed -> trimmed
    end
  end

  defp blank(value), do: value

  defp check(_field, nil, _params, acc), do: acc

  defp check("tenant", value, _params, acc) do
    if Api.identity?(value),
      do: put(acc, "tenant", value),
      else: error(acc, "tenant", "Letters, digits, _ and -, at most 64.")
  end

  defp check("source_id", value, _params, acc) when is_binary(value),
    do: put(acc, "source_id", value)

  defp check("sink", value, _params, acc),
    do: integer(acc, "sink", value, 0, nil, "The sink's position in its source: 0 or more.")

  defp check("since", value, _params, acc),
    do: integer(acc, "since", value, 0, @max_time_ms, "A time, in unix milliseconds.")

  defp check("error_class", value, _params, acc) do
    if value in @error_classes,
      do: put(acc, "error_class", value),
      else: error(acc, "error_class", "Permanent, throttled or transient.")
  end

  # The verification class is the node's default: a job without `class`.
  defp check("class", value, _params, acc) do
    cond do
      value not in @classes -> error(acc, "class", "Verification or policy.")
      value == "verification" -> acc
      true -> put(acc, "class", value)
    end
  end

  # Only the policy class holds hooks for a reason: the form shows no reason
  # for the verification class, so one left from before is dropped.
  defp check("reason", value, params, acc) do
    cond do
      params["class"] != "policy" ->
        acc

      value in @reasons ->
        put(acc, "reason", value)

      true ->
        error(acc, "reason", "Past the quota, or suspended.")
    end
  end

  defp check("rate", value, _params, acc),
    do: integer(acc, "rate", value, @min_rate, @max_rate, "From 1 to 100,000 a second.")

  defp check("max_lag_ms", value, _params, acc),
    do:
      integer(
        acc,
        "max_lag_ms",
        value,
        @min_max_lag_ms,
        @max_max_lag_ms,
        "From 100 to 600,000 milliseconds."
      )

  defp check(field, _value, _params, acc), do: error(acc, field, "Not a valid value.")

  defp integer(acc, field, value, min, max, sentence) do
    case to_integer(value) do
      n when is_integer(n) and n >= min and (is_nil(max) or n <= max) -> put(acc, field, n)
      _other -> error(acc, field, sentence)
    end
  end

  defp to_integer(n) when is_integer(n), do: n

  defp to_integer(value) when is_binary(value) do
    case Integer.parse(value) do
      {n, ""} -> n
      _other -> nil
    end
  end

  defp to_integer(_value), do: nil

  defp put({spec, errors}, field, value), do: {Map.put(spec, field, value), errors}
  defp error({spec, errors}, field, sentence), do: {spec, Map.put(errors, field, sentence)}

  # ── writes ─────────────────────────────────────────────────────────────────

  @doc """
  Start the job `spec` (`validate/1`'s) on every node of its kind, with one
  `job_id`: `opts[:job_id]` (a retry on the nodes that failed keeps the id),
  else a new one. Returns the id and the write's result: a node that created
  the job is `:applied`, one that already had it `:unchanged`, one without the
  role `:skipped`. A node that refuses names why: `too_many_replays` (16 jobs
  live on it), a filter it does not take, a scope the token lacks.

  The nodes that took it are asked to read their jobs at once. Options:
  `:job_id`, and `:only`, `:targets`, `:statuses` and `:timeout_ms` for
  `Fleet.Write.run/4`.
  """
  @spec start(Credential.t(), map(), keyword()) :: {String.t(), Write.Result.t()}
  def start(%Credential{} = credential, %{"kind" => kind} = spec, opts \\ []) do
    resource = resource!(kind)
    job_id = Keyword.get_lazy(opts, :job_id, &UUID.v7/0)
    body = Map.put(spec, "job_id", job_id)

    result =
      Write.run(
        resource,
        credential,
        fn node, cred, request_opts ->
          node |> Admin.create_replay(cred, body, request_opts) |> started(node.id)
        end,
        [changed: {:replay, job_id}] ++ Keyword.take(opts, @write_opts)
      )

    follow(result, [:applied, :unchanged])
    {job_id, result}
  end

  defp started({:ok, %{status: 200}} = answer, _node_id), do: {:unchanged, answer}
  defp started({:ok, _created} = answer, _node_id), do: answer

  defp started({:error, %Error{kind: :conflict, code: "too_many_replays"} = error}, node_id),
    do:
      {:error,
       %{
         error
         | message: "#{node_id} already runs 16 replay jobs; let one finish, or cancel one."
       }}

  defp started({:error, %Error{code: "invalid_filter", field: field} = error}, node_id)
       when is_binary(field),
       do: {:error, %{error | message: "#{node_id} refused the field #{field}."}}

  defp started(answer, _node_id), do: answer

  @doc """
  The nodes of a `start/3` result that answered with another job than
  `job_id`: a live job of the same kind and filter they already ran, as
  `[{node_id, other_id}]`.
  """
  @spec other_jobs(String.t(), Write.Result.t()) :: [{String.t(), String.t()}]
  def other_jobs(job_id, %Write.Result{outcomes: outcomes}) do
    for %{node_id: node_id, response: %{body: %{"id" => id}}} <- outcomes,
        is_binary(id) and id != job_id,
        do: {node_id, id}
  end

  @doc """
  Pause, resume, cancel or re-rate the job `id` on every node that has it:
  `patch` holds `"state"` (`running`, `paused` or `cancelled`), `"rate"` and
  `"max_lag_ms"`. It is sent to every dispatch node; one that does not have
  the job (`404 replay_not_found`) is `:skipped`, and one where the job is
  finished (`409 replay_finished`) is `:unchanged`.

  The nodes that applied it, and those where it had finished (their list may
  still show it live), are asked to read their jobs at once. Options as
  `start/3`, without `:job_id`.
  """
  @spec patch(Credential.t(), String.t(), map(), keyword()) :: Write.Result.t()
  def patch(%Credential{} = credential, id, patch, opts \\ [])
      when is_binary(id) and is_map(patch) do
    patch =
      for {key, value} <- patch, key in ~w(state rate max_lag_ms), into: %{}, do: {key, value}

    unless Map.get(patch, "state") in [nil | @states],
      do: raise(ArgumentError, "a job's state is running, paused or cancelled")

    result =
      Write.run(
        :replays,
        credential,
        fn node, cred, request_opts ->
          case Admin.update_replay(node, cred, id, patch, request_opts) do
            {:error, %Error{kind: :conflict, code: "replay_finished"} = error} ->
              {:unchanged, {:error, %{error | message: "The job is finished on #{node.id}."}}}

            {:error, %Error{kind: :not_found, code: "replay_not_found"} = error} ->
              {:skipped, {:error, %{error | message: "#{node.id} does not have this job."}}}

            answer ->
              answer
          end
        end,
        [changed: {:replay, id}] ++ Keyword.take(opts, @write_opts)
      )

    follow(result, [:applied, :unchanged])
    result
  end

  defp follow(%Write.Result{outcomes: outcomes}, results) do
    case for(%{result: result, node_id: id} <- outcomes, result in results, do: id) do
      [] -> :ok
      ids -> Fleet.poke(ids, :replays)
    end
  end
end
