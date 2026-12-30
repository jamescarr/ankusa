defmodule AnkusaConsole.Events.Source do
  @moduledoc """
  A source of lifecycle events: the behaviour a broker's module implements
  (NATS, Kafka, Redis), and the one process every source runs as.

  A source never crashes on its broker. Its child is this GenServer, whose
  `init/1` connects to nothing: it reports `:connecting` and connects right
  after, through the module's `c:connect/1`, which starts the broker's client
  and subscriber linked to this process. It traps their exits. Whatever goes
  wrong (a refused connection, a client that exits, a callback that raises) is
  reported as `{:disconnected, reason}` (`AnkusaConsole.Events.status/3`),
  what was started is stopped (`c:disconnect/1`), and it connects again 5 s
  later. No broker client is a direct child of
  `AnkusaConsole.Events.Supervisor`.

  Every other message goes to the module's `c:handle_info/2`, which turns it
  into a payload for `AnkusaConsole.Events.ingest/3`, a status, nothing, or a
  reason to reconnect. When more than 50 000 messages wait in its mailbox (the
  intake cannot keep up), it unsubscribes, reports
  `{:disconnected, :overloaded}`, drops them, and subscribes again 5 s later:
  the audit trail still brings every change, two seconds later.

  The callbacks run in this process, so a module gives every blocking call
  (a connect, a metadata read) a timeout of its own. A reason reported as
  `{:disconnected, reason}` keeps its atoms only (`{:exit, :econnrefused}`):
  a client's exit reason may carry the options it was started with.

  A module `use`s this one with its source's name:

      use AnkusaConsole.Events.Source, source: :nats

  which defines `child_spec/1` from the source's config. The config is held
  behind a function, so neither a supervisor's report of the child nor a
  crash report of this process prints a broker's credentials.
  """

  use GenServer

  require Logger

  alias AnkusaConsole.Events

  @retry_ms 5_000
  @max_mailbox 50_000

  @typedoc "What the module's `c:connect/1` started: anything it needs to read and stop it."
  @type link :: term()

  @doc "The child spec of the source, from its config."
  @callback child_spec(config :: term()) :: Supervisor.child_spec()

  @doc """
  Start the broker's client and subscriber, linked to the calling process.
  `{:ok, link, :connected}` when it is already subscribed; `{:ok, link}` when
  the module reports `:connected` later, from `c:handle_info/2`.
  """
  @callback connect(config :: term()) ::
              {:ok, link()} | {:ok, link(), :connected} | {:error, term()}

  @doc """
  A message this process received while connected: a payload to ingest, a
  status to report, nothing, or a reason to disconnect and connect again.
  """
  @callback handle_info(message :: term(), link()) ::
              {:payload, binary(), link()}
              | {:status, Events.status(), link()}
              | {:ignore, link()}
              | {:reconnect, term(), link()}

  @doc "Stop what `c:connect/1` started."
  @callback disconnect(link()) :: term()

  defmacro __using__(opts) do
    source = Keyword.fetch!(opts, :source)

    quote do
      @behaviour AnkusaConsole.Events.Source

      @impl AnkusaConsole.Events.Source
      def child_spec(config),
        do: AnkusaConsole.Events.Source.child_spec(__MODULE__, unquote(source), config)

      defoverridable child_spec: 1
    end
  end

  @doc """
  The child spec of `module`'s source named `source`. `opts` go to
  `start_link/1`.
  """
  @spec child_spec(module(), Events.source(), term(), keyword()) :: Supervisor.child_spec()
  def child_spec(module, source, config, opts \\ []) when is_atom(module) and is_atom(source) do
    %{
      id: source,
      start:
        {__MODULE__, :start_link,
         [[module: module, source: source, config: fn -> config end] ++ opts]},
      restart: :permanent,
      type: :worker
    }
  end

  @doc """
  Start a source. Options: `:module`, `:source` and `:config` (a function of
  no arguments returning the source's config), all required; `:intake`
  (`AnkusaConsole.Events.intake/1`), `:retry_ms` (#{@retry_ms}),
  `:max_mailbox` (#{@max_mailbox}), `:name`.
  """
  @spec start_link(keyword()) :: GenServer.on_start()
  def start_link(opts) do
    case Keyword.fetch(opts, :name) do
      {:ok, name} -> GenServer.start_link(__MODULE__, opts, name: name)
      :error -> GenServer.start_link(__MODULE__, opts)
    end
  end

  @impl GenServer
  def init(opts) do
    Process.flag(:trap_exit, true)

    state = %{
      module: Keyword.fetch!(opts, :module),
      source: Keyword.fetch!(opts, :source),
      config: Keyword.fetch!(opts, :config),
      intake: Keyword.get_lazy(opts, :intake, &Events.intake/0),
      retry_ms: Keyword.get(opts, :retry_ms, @retry_ms),
      max_mailbox: Keyword.get(opts, :max_mailbox, @max_mailbox),
      link: nil
    }

    report(state, :connecting)
    {:ok, state, {:continue, :connect}}
  end

  @impl GenServer
  def handle_continue(:connect, state), do: {:noreply, connect(state)}

  @impl GenServer
  def handle_info(:connect, %{link: nil} = state), do: {:noreply, connect(state)}
  def handle_info(:connect, state), do: {:noreply, state}

  def handle_info({:EXIT, _pid, reason}, %{link: link} = state) when link != nil,
    do: {:noreply, down(state, {:exit, reason})}

  def handle_info(_message, %{link: nil} = state), do: {:noreply, state}

  def handle_info(message, state) do
    {:message_queue_len, waiting} = Process.info(self(), :message_queue_len)

    if waiting > state.max_mailbox,
      do: {:noreply, overloaded(state)},
      else: {:noreply, dispatch(message, state)}
  end

  @impl GenServer
  def terminate(_reason, state) do
    disconnect(state)
    :ok
  end

  @impl GenServer
  def format_status(status) do
    Map.update(status, :state, nil, fn
      %{config: _, link: _} = state -> %{state | config: :redacted, link: :redacted}
      other -> other
    end)
  end

  # ── connecting ─────────────────────────────────────────────────────────────

  defp connect(state) do
    case call(fn -> state.module.connect(state.config.()) end) do
      {:ok, {:ok, link}} ->
        %{state | link: link}

      {:ok, {:ok, link, :connected}} ->
        report(state, :connected)
        %{state | link: link}

      {:ok, {:error, reason}} ->
        down(state, reason)

      {:ok, _other} ->
        down(state, :bad_return)

      {:crashed, kind} ->
        down(state, {:crashed, kind})
    end
  end

  defp dispatch(message, state) do
    case call(fn -> state.module.handle_info(message, state.link) end) do
      {:ok, {:payload, payload, link}} when is_binary(payload) ->
        Events.ingest(state.source, payload, state.intake)
        %{state | link: link}

      {:ok, {:status, status, link}} ->
        report(state, status)
        %{state | link: link}

      {:ok, {:ignore, link}} ->
        %{state | link: link}

      {:ok, {:reconnect, reason, link}} ->
        down(%{state | link: link}, reason)

      {:ok, _other} ->
        down(state, :bad_return)

      {:crashed, kind} ->
        down(state, {:crashed, kind})
    end
  end

  # Disconnected for `reason`: stop what was started, say so, try again later.
  defp down(state, reason) do
    disconnect(state)
    report(state, {:disconnected, reason})

    Logger.warning(
      "lifecycle events from #{state.source}: disconnected, connecting again in #{state.retry_ms} ms"
    )

    Process.send_after(self(), :connect, state.retry_ms)
    %{state | link: nil}
  end

  defp overloaded(state) do
    disconnect(state)
    report(state, {:disconnected, :overloaded})

    Logger.warning(
      "lifecycle events from #{state.source}: more than #{state.max_mailbox} messages waiting; " <>
        "dropped them, subscribing again in #{state.retry_ms} ms"
    )

    drop_waiting([])
    Process.send_after(self(), :connect, state.retry_ms)
    %{state | link: nil}
  end

  # Every waiting message is dropped but the ones the process itself must
  # answer (calls, casts, system messages, exits), which go back in order.
  defp drop_waiting(kept) do
    receive do
      {:EXIT, _pid, _reason} = message -> drop_waiting([message | kept])
      {:system, _from, _request} = message -> drop_waiting([message | kept])
      {:"$gen_call", _from, _request} = message -> drop_waiting([message | kept])
      {:"$gen_cast", _request} = message -> drop_waiting([message | kept])
      _dropped -> drop_waiting(kept)
    after
      0 -> kept |> Enum.reverse() |> Enum.each(&send(self(), &1))
    end
  end

  defp disconnect(%{link: nil}), do: :ok

  defp disconnect(state) do
    call(fn -> state.module.disconnect(state.link) end)
    :ok
  end

  defp report(state, {:disconnected, reason}),
    do: Events.status(state.source, {:disconnected, safe(reason)}, state.intake)

  defp report(state, status), do: Events.status(state.source, status, state.intake)

  # A reason as the status keeps it: its atoms only. A client's exit reason
  # may hold the arguments of the call that failed, credentials included.
  defp safe(reason) when is_atom(reason), do: reason
  defp safe({tag, inner}) when is_atom(tag), do: {tag, safe(inner)}
  defp safe(%{__exception__: true, reason: inner}), do: safe(inner)
  defp safe(_other), do: :unreadable

  # A callback's answer, or how it failed: its reason is not kept, since it
  # may carry the config it was given.
  defp call(fun) do
    {:ok, fun.()}
  rescue
    _exception -> {:crashed, :error}
  catch
    :throw, _value -> {:crashed, :throw}
    :exit, _reason -> {:crashed, :exit}
  end
end
