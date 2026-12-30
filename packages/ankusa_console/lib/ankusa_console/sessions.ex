defmodule AnkusaConsole.Sessions do
  @moduledoc """
  The operators signed in to this console, kept on the server: the browser's
  cookie holds only a session id, never a token.

  A session is a random 32-byte id mapped to the operator's credential
  (`AnkusaConsole.Credential`) in the ETS table `:ankusa_console_sessions`,
  which this process owns. `fetch/2` reads it without calling the process and
  marks the session used; a session unused for longer than its TTL
  (`ANKUSA_CONSOLE_SESSION_TTL_S`, 12 hours by default) is gone, at the next
  `fetch/2` or at the sweep that runs every 60 s. At most 10 000 sessions:
  past that, `create/2` drops the one unused the longest.

  The same process limits sign-in:

    * `throttle/2` counts attempts per remote address, ten a minute. An IPv6
      address counts as its /64, the block one host usually holds. At most
      10 000 addresses are counted; while the table is full, a new address is
      refused and the ones already counted go on as before. The sweep empties
      the table of finished minutes.
    * `checkout/1` and `checkin/2` hold one of five slots while a token is
      checked against the fleet, so a burst of sign-ins cannot keep more than
      five verifications running. A slot whose holder dies is freed.
  """

  use GenServer

  alias AnkusaConsole.Credential

  @table :ankusa_console_sessions
  @max_sessions 10_000
  @max_addresses 10_000
  @attempts_per_window 10
  @window_ms 60_000
  @sweep_ms 60_000
  @slots 5
  @id_bytes 32

  @type id :: binary()

  @doc """
  Start the sessions process.

  Options: `:ttl_ms` (required), how long an unused session lives; `:name`
  (this module; `nil` for none); `:table` (`#{inspect(@table)}`);
  `:max_sessions` (#{@max_sessions}); `:max_addresses` (#{@max_addresses});
  `:sweep_ms` (#{@sweep_ms}); `:window_ms` (#{@window_ms}), the window ten
  attempts are counted in; `:now`, a function of no arguments that returns the
  time in milliseconds (the VM's monotonic clock), so a test moves time
  itself.
  """
  @spec start_link(keyword()) :: GenServer.on_start()
  def start_link(opts) do
    case Keyword.get(opts, :name, __MODULE__) do
      nil -> GenServer.start_link(__MODULE__, opts)
      name -> GenServer.start_link(__MODULE__, opts, name: name)
    end
  end

  @doc "A new session for this credential; returns its id, 32 random bytes."
  @spec create(Credential.t(), GenServer.server()) :: id()
  def create(%Credential{} = credential, server \\ __MODULE__),
    do: GenServer.call(server, {:create, credential})

  @doc """
  The credential of a live session, marking it used; `nil` for an id that
  is unknown, deleted or idle past its TTL. Reads the table without calling
  the process. `now` is the time in milliseconds on the clock the process
  was started with (a test passes its own clock's).
  """
  @spec fetch(term(), atom(), integer()) :: Credential.t() | nil
  def fetch(id, table \\ @table, now \\ now_ms())

  def fetch(id, table, now) when is_binary(id) do
    case :ets.lookup(table, id) do
      [{^id, credential, last_seen, ttl}] when now - last_seen <= ttl ->
        :ets.update_element(table, id, {3, now})
        credential

      [{^id, _credential, _last_seen, _ttl}] ->
        :ets.delete(table, id)
        nil

      [] ->
        nil
    end
  end

  def fetch(_id, _table, _now), do: nil

  @doc "Deletes a session. An unknown id is no change."
  @spec delete(term(), atom()) :: :ok
  def delete(id, table \\ @table)

  def delete(id, table) when is_binary(id) do
    :ets.delete(table, id)
    :ok
  end

  def delete(_id, _table), do: :ok

  @doc """
  Counts one sign-in attempt from `address`: `:ok`, or `{:error, :throttled}`
  for the eleventh within one minute, or for a new address while #{@max_addresses}
  are counted.
  """
  @spec throttle(:inet.ip_address(), GenServer.server()) :: :ok | {:error, :throttled}
  def throttle(address, server \\ __MODULE__), do: GenServer.call(server, {:throttle, address})

  @doc """
  Takes one of the #{@slots} verification slots for the calling process:
  `{:ok, ref}`, or `{:error, :throttled}` when all are held.
  """
  @spec checkout(GenServer.server()) :: {:ok, reference()} | {:error, :throttled}
  def checkout(server \\ __MODULE__), do: GenServer.call(server, :checkout)

  @doc "Returns a slot `checkout/1` gave."
  @spec checkin(reference(), GenServer.server()) :: :ok
  def checkin(ref, server \\ __MODULE__), do: GenServer.call(server, {:checkin, ref})

  @doc "How many sessions are live, expired ones not yet swept included."
  @spec count(atom()) :: non_neg_integer()
  def count(table \\ @table), do: :ets.info(table, :size)

  # ── the process ─────────────────────────────────────────────────────────────

  @impl true
  def init(opts) do
    table = Keyword.get(opts, :table, @table)

    :ets.new(table, [
      :named_table,
      :public,
      :set,
      read_concurrency: true,
      write_concurrency: true
    ])

    state = %{
      table: table,
      attempts: :ets.new(:ankusa_console_sign_in_attempts, [:set, :private]),
      ttl_ms: Keyword.fetch!(opts, :ttl_ms),
      max_sessions: Keyword.get(opts, :max_sessions, @max_sessions),
      max_addresses: Keyword.get(opts, :max_addresses, @max_addresses),
      window_ms: Keyword.get(opts, :window_ms, @window_ms),
      sweep_ms: Keyword.get(opts, :sweep_ms, @sweep_ms),
      now: Keyword.get(opts, :now, &now_ms/0),
      slots: %{}
    }

    schedule_sweep(state)
    {:ok, state}
  end

  @impl true
  def handle_call({:create, credential}, _from, state) do
    if :ets.info(state.table, :size) >= state.max_sessions, do: drop_longest_idle(state.table)
    id = :crypto.strong_rand_bytes(@id_bytes)
    :ets.insert(state.table, {id, credential, state.now.(), state.ttl_ms})
    {:reply, id, state}
  end

  def handle_call({:throttle, address}, _from, state) do
    {:reply, count_attempt(address_key(address), state), state}
  end

  def handle_call(:checkout, {pid, _tag}, state) do
    if map_size(state.slots) >= @slots do
      {:reply, {:error, :throttled}, state}
    else
      ref = Process.monitor(pid)
      {:reply, {:ok, ref}, %{state | slots: Map.put(state.slots, ref, pid)}}
    end
  end

  def handle_call({:checkin, ref}, _from, state) do
    Process.demonitor(ref, [:flush])
    {:reply, :ok, %{state | slots: Map.delete(state.slots, ref)}}
  end

  @impl true
  def handle_info({:DOWN, ref, :process, _pid, _reason}, state),
    do: {:noreply, %{state | slots: Map.delete(state.slots, ref)}}

  def handle_info(:sweep, state) do
    now = state.now.()

    # Sessions unused past their own TTL, and the counts of finished windows.
    :ets.select_delete(state.table, [
      {{:_, :_, :"$1", :"$2"}, [{:>, {:-, now, :"$1"}, :"$2"}], [true]}
    ])

    window = window(now, state)
    :ets.select_delete(state.attempts, [{{:_, :"$1", :_}, [{:<, :"$1", window}], [true]}])

    schedule_sweep(state)
    {:noreply, state}
  end

  defp schedule_sweep(state), do: Process.send_after(self(), :sweep, state.sweep_ms)

  # One pass over the table: 10 000 rows at most, and only when it is full.
  defp drop_longest_idle(table) do
    oldest =
      :ets.foldl(
        fn {id, _credential, last_seen, _ttl}, acc ->
          case acc do
            {_id, seen} when seen <= last_seen -> acc
            _ -> {id, last_seen}
          end
        end,
        nil,
        table
      )

    with {id, _seen} <- oldest, do: :ets.delete(table, id)
  end

  defp count_attempt(key, state) do
    window = window(state.now.(), state)

    case :ets.lookup(state.attempts, key) do
      [{^key, ^window, count}] when count >= @attempts_per_window ->
        {:error, :throttled}

      [{^key, ^window, count}] ->
        :ets.insert(state.attempts, {key, window, count + 1})
        :ok

      [{^key, _older, _count}] ->
        :ets.insert(state.attempts, {key, window, 1})
        :ok

      [] ->
        if :ets.info(state.attempts, :size) >= state.max_addresses do
          {:error, :throttled}
        else
          :ets.insert(state.attempts, {key, window, 1})
          :ok
        end
    end
  end

  defp window(now, state), do: Integer.floor_div(now, state.window_ms)

  # An IPv4 address is itself, also when it arrives IPv4-mapped; an IPv6
  # address is its /64.
  defp address_key({_, _, _, _} = ipv4), do: ipv4

  defp address_key({0, 0, 0, 0, 0, 0xFFFF, high, low}),
    do:
      {Bitwise.bsr(high, 8), Bitwise.band(high, 0xFF), Bitwise.bsr(low, 8),
       Bitwise.band(low, 0xFF)}

  defp address_key({a, b, c, d, _, _, _, _}), do: {:ipv6, a, b, c, d}
  defp address_key(other), do: other

  defp now_ms, do: System.monotonic_time(:millisecond)
end
