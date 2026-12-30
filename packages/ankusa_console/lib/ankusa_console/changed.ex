defmodule AnkusaConsole.Changed do
  @moduledoc """
  The `"changed"` topic: `{:changed, kind, key}` says something of the fleet
  changed and a page showing it should read it again.

  It is a hint, not a queue. `broadcast/3` sends a `{kind, key}` at most once
  per 500 ms: the first call goes out at once and the rest of that window
  is dropped, since one reload shows all of them. A page that cares marks
  itself dirty and reads once.

  The time each `{kind, key}` was last sent is kept in the public ETS table
  `:ankusa_console_changed` (created by `AnkusaConsole.Fleet.Supervisor`), so a
  broadcast calls no process. At most 10 000 keys are kept: when the table
  is full, rows older than the window are swept (once per window), and a key
  that still finds no room is sent as `{:changed, kind, :all}`, which is never
  wrong, only broader.
  """

  @table :ankusa_console_changed
  @topic "changed"
  @window_ms 500
  @max_keys 10_000

  @doc "Create the table. Returns its name."
  @spec create_table(atom()) :: atom()
  def create_table(name \\ @table) do
    :ets.new(name, [
      :named_table,
      :public,
      :set,
      read_concurrency: true,
      write_concurrency: true
    ])
  end

  @doc "Subscribe the calling process to `#{inspect(@topic)}`."
  @spec subscribe(String.t()) :: :ok | {:error, term()}
  def subscribe(topic \\ @topic), do: Phoenix.PubSub.subscribe(AnkusaConsole.PubSub, topic)

  @doc """
  Send `{:changed, kind, key}` on `"changed"`, unless it was sent in the last
  #{@window_ms} ms. Options: `:table`, `:topic`.
  """
  @spec broadcast(atom(), term(), keyword()) :: :ok
  def broadcast(kind, key, opts \\ []) when is_atom(kind) do
    table = Keyword.get(opts, :table, @table)
    topic = Keyword.get(opts, :topic, @topic)
    now = System.monotonic_time(:millisecond)

    key =
      if key == :all or room?(table) or :ets.member(table, {kind, key}) do
        key
      else
        if claim(table, :sweep, now), do: sweep(table, now)
        if room?(table), do: key, else: :all
      end

    if claim(table, {kind, key}, now),
      do: Phoenix.PubSub.broadcast(AnkusaConsole.PubSub, topic, {:changed, kind, key})

    :ok
  end

  defp room?(table), do: :ets.info(table, :size) < @max_keys

  # Whether this caller is the one that sends `id` now. Of callers racing on
  # one id, only the one whose insert lands sends.
  defp claim(table, id, now) do
    case :ets.lookup(table, id) do
      [{^id, at}] when now - at < @window_ms ->
        false

      [{^id, _at} = expired] ->
        :ets.delete_object(table, expired)
        :ets.insert_new(table, {id, now})

      [] ->
        :ets.insert_new(table, {id, now})
    end
  end

  defp sweep(table, now) do
    cutoff = now - @window_ms
    :ets.select_delete(table, [{{:_, :"$1"}, [{:"=<", :"$1", cutoff}], [true]}])
  end
end
