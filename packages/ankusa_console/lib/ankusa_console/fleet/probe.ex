defmodule AnkusaConsole.Fleet.Probe do
  @moduledoc """
  One thing a poller (`AnkusaConsole.Fleet.Poller`) asks a node, on an
  interval: a module with this behaviour.

    * `init/1` gives the probe's state for a node; the poller keeps it and
      hands it to every run (a previous sample, say).
    * `interval_ms/1` is how long between two runs; the poller adds ±10 %
      jitter.
    * `timeout_ms/1` is the most a run's requests may take, their deadlines
      added up. The poller shuts a run down 1 s after it, and counts it as
      unanswered.
    * `run/3` makes the requests, with the credential it is given, and
      returns:
      * `{:ok, fields, state}`: the node answered. `fields` are the snapshot
        fields it changed (`AnkusaConsole.Fleet.Snapshot.probe_fields/0`);
        `:last_error` among them is this probe's error, cleared when absent;
      * `{:unauthorized, fields, state}`: the node answered `401`;
      * `{:unanswered, %AnkusaConsole.Api.Error{}, state}`: no answer.

  A run executes in a task, through `run/4`, so a probe that raises or hangs
  never stops its poller.
  """

  alias AnkusaConsole.{Api, Credential}
  alias AnkusaConsole.Api.Error
  alias AnkusaConsole.Fleet.Snapshot

  @type state :: term()
  @type fields :: %{optional(atom()) => term()}
  @type result ::
          {:ok, fields(), state()}
          | {:unauthorized, fields(), state()}
          | {:unanswered, Error.t(), state()}

  @callback init(Api.node_ref()) :: state()
  @callback interval_ms(state()) :: pos_integer()
  @callback timeout_ms(state()) :: pos_integer()
  @callback run(Api.node_ref(), Credential.t(), state()) :: result()

  @doc """
  Run `module` once, and hold its result to the shapes above: anything else,
  or a field a probe may not set, raises `ArgumentError`.
  """
  @spec run(module(), Api.node_ref(), Credential.t(), state()) :: result()
  def run(module, node, credential, state) do
    case module.run(node, credential, state) do
      {tag, fields, _state} = result when tag in [:ok, :unauthorized] and is_map(fields) ->
        check_fields!(module, fields)
        result

      {:unanswered, %Error{}, _state} = result ->
        result

      _other ->
        raise ArgumentError,
              "#{inspect(module)}.run/3 returned neither {:ok, fields, state}, " <>
                "{:unauthorized, fields, state} nor {:unanswered, %Api.Error{}, state}"
    end
  end

  defp check_fields!(module, fields) do
    case Map.keys(fields) -- Snapshot.probe_fields() do
      [] ->
        :ok

      unknown ->
        raise ArgumentError,
              "#{inspect(module)}.run/3 set fields a probe may not: #{inspect(unknown)}"
    end
  end
end
