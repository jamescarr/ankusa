defmodule AnkusaConsole.Alerts do
  @moduledoc """
  The alerts an operator sees as they happen: a tenant suspended or resumed,
  near or over its quota, its hold share full, a node restored from a backup.

  `raise/2` sends `{:alert, %{type, subject, time, node_id}}` on `"alerts"`
  once per `{type, subject, time}`: the audit probe raises one from an audit
  row (`AnkusaConsole.Fleet.Probe.Audit`) and the event intake from the event
  the same row becomes, whose `subject` is the row's `resource` and whose
  `time` is the row's `at`, so the two never raise one change twice. The last
  1 000 keys are kept; the oldest is forgotten first.
  """

  use GenServer

  import Kernel, except: [raise: 1, raise: 2]

  @topic "alerts"
  @max_keys 1_000

  @types ~w(
    io.ankusa.tenant.suspended
    io.ankusa.tenant.resumed
    io.ankusa.tenant.quota_warning
    io.ankusa.tenant.quota_exceeded
    io.ankusa.tenant.hold_full
    io.ankusa.instance.restored
  )

  @type alert :: %{
          type: String.t(),
          subject: String.t() | nil,
          time: String.t(),
          node_id: String.t() | nil
        }

  @doc "The event types an alert is raised for."
  @spec types() :: [String.t()]
  def types, do: @types

  @doc """
  Start the keeper of raised keys. Options: `:name` (`#{inspect(__MODULE__)}`),
  `:topic` (`#{inspect(@topic)}`), `:max_keys` (#{@max_keys}).
  """
  @spec start_link(keyword()) :: GenServer.on_start()
  def start_link(opts \\ []) do
    GenServer.start_link(__MODULE__, opts, name: Keyword.get(opts, :name, __MODULE__))
  end

  @doc """
  Raise an alert: `:raised` and one message on the topic the first time its
  `{type, subject, time}` is seen, `:duplicate` after.
  """
  @spec raise(alert(), GenServer.server()) :: :raised | :duplicate
  def raise(%{type: type, subject: _, time: time, node_id: _} = alert, server \\ __MODULE__)
      when type in @types and is_binary(time) do
    GenServer.call(server, {:raise, Map.take(alert, [:type, :subject, :time, :node_id])})
  end

  @doc "Subscribe the calling process to `#{inspect(@topic)}`."
  @spec subscribe(String.t()) :: :ok | {:error, term()}
  def subscribe(topic \\ @topic), do: Phoenix.PubSub.subscribe(AnkusaConsole.PubSub, topic)

  @impl true
  def init(opts) do
    {:ok,
     %{
       topic: Keyword.get(opts, :topic, @topic),
       max_keys: Keyword.get(opts, :max_keys, @max_keys),
       keys: MapSet.new(),
       order: :queue.new()
     }}
  end

  @impl true
  def handle_call({:raise, alert}, _from, state) do
    key = {alert.type, alert.subject, alert.time}

    if MapSet.member?(state.keys, key) do
      {:reply, :duplicate, state}
    else
      Phoenix.PubSub.broadcast(AnkusaConsole.PubSub, state.topic, {:alert, alert})
      {:reply, :raised, remember(state, key)}
    end
  end

  defp remember(state, key) do
    state = %{state | keys: MapSet.put(state.keys, key), order: :queue.in(key, state.order)}

    if MapSet.size(state.keys) > state.max_keys do
      {{:value, oldest}, order} = :queue.out(state.order)
      %{state | keys: MapSet.delete(state.keys, oldest), order: order}
    else
      state
    end
  end
end
