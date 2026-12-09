defmodule Ankusa.Store do
  @moduledoc """
  The node's local store: one RocksDB database per instance, under
  `Config.path(config, "store")`.

  Holds hooks, one delivery row per hook and sink (the DLQ is the dead rows),
  the quarantine pen, API-managed sources, rate-limit overrides and the
  archive catalogue. Column families:

    * `default` — sequence, the store format version (`m:format_version`),
      migration markers, sources and their revisions, rate limits, replay jobs,
      the audit sequence and key, the next tenant ordinal (`m:next_ord`)
    * `hooks` — `<<seq::64>>` → envelope
    * `deliveries` — `<<seq::64, sink::16>>` → delivery row
    * `index` — due/inflight/dead rows (tenant-ordinal first, the key
      constructors are in `store/keys.ex`), the by-tenant dead index, active-tenant markers,
      archive obligations, cleared markers, claim-check refs
    * `archive` — segment catalogue and imported legacy locations
    * `quarantine` — quarantined envelopes
    * `audit` — the audit trail (`<<?a, seq::64, at::64>>`) and the rows of
      mutations still in flight (`<<?p, seq::64>>`), see `Ankusa.Audit`
    * `tenants` — tenant ordinal ↔ tenant id (`queue/tenants.ex`)
    * `counters` — per-tenant and node-wide queue counters, written only as
      `{:merge, :counters, key, delta}` operands (`queue/deliveries/counters.ex`)

  `Ankusa.Store` is the one process that owns the database handle; every other
  caller reads or writes through the functions here, which run the RocksDB
  NIFs (on the dirty schedulers) from the calling process and look the handles
  up in ETS on every call. Durability is per call: `sync: true` means the
  write is on disk before the call returns.

  RocksDB is one WAL per store, so a `sync: false` writer's bytes are durable
  as soon as any later synced commit lands. Every write is atomic, and the
  recovery mode tolerates only a torn tail, never earlier damage.

  `checkpoint/2` is how `Ankusa.Store.Backup` snapshots the store: a consistent
  copy (hard links where it can) in a directory that must not exist yet. With
  `backup.enabled`, a store directory that holds no database is restored from
  the latest backup before it is opened (see `Ankusa.Store.Backup.restore/3`).
  """

  use GenServer

  require Logger

  alias Ankusa.Config
  alias Ankusa.Store.Backup
  alias Ankusa.Store.Keys
  alias Ankusa.Store.Migrate
  alias Ankusa.Telemetry

  @cf_names ~w(default hooks deliveries index archive quarantine audit tenants counters)a

  # How long a store that failed to reopen waits before its first retry. Every
  # failed retry doubles it up to `@retry_open_max_ms`, and each wait is
  # jittered down by up to a quarter (`retry_delay_ms/3`), so a fleet whose
  # disks came back together does not replay its WALs in step.
  @retry_open_ms 5_000
  @retry_open_max_ms 60_000

  # The least time between two reopens a failed write asks for. A reopen
  # replays the WAL and many writers fail together, so one reopen answers them
  # all.
  @reopen_interval_ms 5_000

  # A readiness answer is reused for this long, so a probe storm from load
  # balancers and the container healthcheck costs one synced write a second.
  @ready_cache_ms 1_000

  # A write any process saw fail keeps the node unready this long. The probe
  # alone is not enough: on a full disk RocksDB's preallocated WAL still takes
  # its few bytes while an ingest batch of real hooks is refused.
  @write_failure_window_ms 5_000

  # The database options that are not tunable. `tolerate_corrupted_tail_records`
  # drops a torn tail and fails the open on any damage before it.
  # `paranoid_checks` makes every read report corruption instead of returning
  # possibly-wrong bytes. The tunables (`queue.rocksdb`) are added in `db_opts/1`.
  @fixed_db_opts [
    create_if_missing: true,
    create_missing_column_families: true,
    paranoid_checks: true,
    wal_recovery_mode: :tolerate_corrupted_tail_records,
    max_total_wal_size: 512 * 1024 * 1024,
    db_write_buffer_size: 256 * 1024 * 1024,
    keep_log_file_num: 5,
    max_log_file_size: 16 * 1024 * 1024
  ]

  # ── lifecycle ─────────────────────────────────────────────────────────────

  def start_link(opts) do
    instance = Keyword.fetch!(opts, :instance)
    GenServer.start_link(__MODULE__, opts, name: Ankusa.via(instance, :store))
  end

  def child_spec(opts) do
    %{
      id: {__MODULE__, Keyword.fetch!(opts, :instance)},
      start: {__MODULE__, :start_link, [opts]},
      shutdown: 30_000
    }
  end

  # rocksdb's spec says `new_cache/2` cannot fail, but the open path answers an
  # unexpected `{:error, _}` with a refused open rather than a crash.
  @dialyzer {:no_match, init: 1, open_native: 1}
  @impl true
  def init(opts) do
    instance = Keyword.fetch!(opts, :instance)
    config = Ankusa.config(instance)
    path = Config.path(config, "store")

    Process.flag(:trap_exit, true)

    retry_open_ms = Keyword.get(opts, :retry_open_ms, @retry_open_ms)
    retry_open_max_ms = Keyword.get(opts, :retry_open_max_ms, @retry_open_max_ms)
    reopen_interval_ms = Keyword.get(opts, :reopen_interval_ms, @reopen_interval_ms)

    # `origin` is how the directory came to hold a database; `migrations` is the
    # format registry this open applies (a test passes its own).
    migrations = Keyword.get(opts, :migrations, Migrate.migrations())

    with :ok <- Ankusa.Fsync.mkdir_p(path, config.data_dir),
         {:ok, origin} <- maybe_restore(config, path, migrations) do
      boot = %{origin: origin, migrations: migrations}

      case open_native(config.queue.rocksdb) do
        {:ok, native} ->
          with {:ok, state} <- open_and_publish(instance, path, native, config, boot) do
            # The series exists from boot, so an alert on it has a 0 to compare.
            Telemetry.emit([:store, :unavailable], %{seconds: 0}, %{
              instance: instance,
              class: :none
            })

            {:ok,
             Map.merge(state, %{
               instance: instance,
               retry_open_ms: retry_open_ms,
               retry_open_max_ms: retry_open_max_ms,
               retry_ref: nil,
               retry_attempt: 0,
               closed_at: nil,
               open_failure: nil,
               reopen_interval_ms: reopen_interval_ms,
               last_reopen: nil,
               reopen_probe: Path.join(state.path, "REOPEN_PROBE"),
               ready_at: nil,
               ready_result: :ok,
               last_write_failure: nil,
               last_write_class: nil,
               checkpoint: nil
             })}
          end

        {:error, reason} ->
          open_failed(path, reason)
      end
    else
      {:restore_failed, reason} -> restore_failed(path, reason)
      {:error, reason} -> open_failed(path, reason)
    end
  end

  # A directory with no `CURRENT` holds no database: a new node, or one whose
  # disk was replaced. With a backup configured that is never taken as "empty"
  # on faith: the latest backup is restored, or the backup location is shown
  # to hold none, before RocksDB creates a fresh store there. A database whose
  # restore marker is still there was restored (or created fresh) by a boot
  # that died before reconciling it with the archive: reconcile it now.
  defp maybe_restore(%Config{backup: %{enabled: true}} = config, path, migrations) do
    cond do
      not File.exists?(Path.join(path, "CURRENT")) ->
        case Backup.restore(config, path, format: Migrate.current_format(migrations)) do
          {:ok, origin} -> {:ok, origin}
          {:error, reason} -> {:restore_failed, reason}
        end

      Backup.reconcile_pending?(path) ->
        Logger.warning(
          "[ankusa] store at #{path}: a restore finished but the archive was not reconciled; " <>
            "reconciling now"
        )

        {:ok, :restored}

      true ->
        {:ok, :existing}
    end
  end

  defp maybe_restore(_config, _path, _migrations), do: {:ok, :existing}

  defp restore_failed(path, reason) do
    Logger.error(
      "[ankusa] store at #{path} could not be restored from backup: #{inspect(reason)}. " <>
        "Refusing to start: an empty store directory with a backup configured is never treated as empty."
    )

    {:stop, {:store_restore_failed, path, reason}}
  end

  defp open_and_publish(instance, path, native, config, boot) do
    case :rocksdb.open(String.to_charlist(path), db_opts(native), descriptors(native)) do
      {:ok, db, cf_handles} ->
        cfs = @cf_names |> Enum.zip(cf_handles) |> Map.new()

        case put_sentinels(db, cfs) do
          :ok -> publish(instance, path, native, db, cfs, config, boot)
          {:error, reason} -> close_and_fail(path, native, db, cfs, {:sentinels, reason})
        end

      {:error, reason} ->
        release_native(native)
        open_failed(path, reason)
    end
  end

  # The instance name is operator config: one atom per instance, never request input.
  # sobelow_skip ["DOS.BinToAtom"]
  defp publish(instance, path, native, db, cfs, config, boot) do
    table = :"ankusa_store_#{instance}"

    created =
      try do
        ^table = :ets.new(table, [:named_table, :protected, read_concurrency: true])
        true
      rescue
        ArgumentError -> false
      end

    if created do
      true = :ets.insert(table, {:handles, %{db: db, cache: native.cache, cfs: cfs}})

      Logger.info("[ankusa] store at #{path}. #{durability(config)}")

      Logger.info(
        "[ankusa] store files rely on volume encryption; #{Ankusa.Crypto.Envelope.describe(config)}"
      )

      # Handles are published, so the import and the archive reconciliation
      # can use `write/3` and `get/3`.
      case after_open(config, boot, path) do
        :ok ->
          {:ok, %{db: db, native: native, cfs: cfs, table: table, path: path}}

        {:error, reason} ->
          # A store newer than this release, a format migration that failed, a
          # 0.3 data dir this node could not read completely and trustworthily,
          # and a restored store whose archive could not be squared with the
          # bucket must not boot as if they were fine.
          # The reason names what failed; the artifact is untouched. Nobody
          # else has the handles yet, so the table can go after the close.
          {_, _} = close_db(db, cfs)
          :ets.delete(table)
          release_native(native)
          {:stop, reason}
      end
    else
      close_and_fail(path, native, db, cfs, :ets_table_exists)
    end
  end

  defp durability(%Config{wal: :dual} = config), do: Ankusa.Intake.durability(config)

  defp durability(%Config{backup: %{enabled: true, interval_ms: interval}} = config) do
    {mod, _opts, _prefix} = Ankusa.BlobStore.resolve_config(config, :backup)

    secondary =
      case Ankusa.BlobStore.secondary_config(config) do
        {second, _opts, _prefix} -> " and to #{inspect(second)}"
        nil -> ""
      end

    "Durable to power loss on this host; backed up to #{inspect(mod)}#{secondary} every " <>
      "#{interval} ms (and once more on a clean stop) " <>
      "— a lost host loses at most the hooks acked since the last backup."
  end

  defp durability(_config), do: "Durable to power loss on THIS host only."

  defp after_open(config, %{origin: origin, migrations: migrations}, path) do
    note_origin(config, origin)

    with :ok <- run_migration(config, migrations),
         :ok <- mint_incarnation(config.instance, origin) do
      reconcile_archive(config, origin, path)
    end
  end

  # How the directory came to hold a database, for boot recovery of `wal: :dual`
  # (`Ankusa.Intake.Recovery`): a restored store whose log starts above its
  # offset refuses, an existing one only warns.
  defp note_origin(%Config{wal: :dual, instance: instance}, origin) do
    if Ankusa.Intake.Pending.exists?(instance),
      do: Ankusa.Intake.Pending.put_meta(Ankusa.Intake.Pending.table(instance), :origin, origin)

    :ok
  end

  defp note_origin(_config, _origin), do: :ok

  # A store that came back from a backup is a new incarnation of the instance:
  # it re-issues audit sequence numbers the lost one already published, so the
  # lifecycle event ids of the new ones must differ. The fresh id is left as
  # `m:incarnation_pending`; `Ankusa.Audit` turns it into the history entry and
  # announces it (`io.ankusa.instance.restored`) before it takes any change.
  defp mint_incarnation(instance, :restored) do
    id = Base.encode32(:crypto.strong_rand_bytes(10), case: :lower, padding: false)

    case write(instance, [{:put, :default, Keys.meta("incarnation_pending"), id}], sync: true) do
      :ok -> :ok
      {:error, reason} -> {:error, {:incarnation_failed, reason}}
    end
  end

  defp mint_incarnation(_instance, _origin), do: :ok

  # A store that started over (restored, or fresh with a backup configured)
  # may be behind the bucket: segments archived after its backup carry seqs it
  # never handed out, and catalogue rows it never wrote. The restore marker
  # goes only once that is done; a marker that cannot be removed just means
  # the next boot reconciles again, which changes nothing a second time.
  defp reconcile_archive(config, origin, path) when origin in [:restored, :fresh] do
    case Backup.reconcile_archive(config) do
      :ok ->
        with {:error, reason} <- Backup.clear_restore_marker(path) do
          Logger.warning("[ankusa] could not clear the restore marker: #{inspect(reason)}")
        end

        :ok

      {:error, reason} ->
        reason = {:archive_reconcile_failed, reason}

        Logger.error(
          "[ankusa] store at #{path} could not be reconciled with the archive: #{inspect(reason)}. " <>
            "Refusing to start: new segments could overwrite archived ones."
        )

        {:error, {:store_restore_failed, path, reason}}
    end
  end

  defp reconcile_archive(_config, :existing, _path), do: :ok

  # The import reads files 0.3 wrote, any of which may be damaged in ways no
  # parser anticipates (a valid CRC around a term that will not decode, an I/O
  # error mid-read). Whatever it raises becomes a refusal to start, which goes
  # through the same close path as any other: never `init/1` crashing with the
  # database still open.
  defp run_migration(config, migrations) do
    Migrate.run(config, migrations)
  rescue
    exception ->
      Logger.error(
        "[ankusa] importing the 0.3 data dir failed: " <>
          Exception.format(:error, exception, __STACKTRACE__)
      )

      {:error, {:legacy_import_failed, Exception.message(exception)}}
  catch
    kind, reason ->
      Logger.error("[ankusa] importing the 0.3 data dir failed: #{inspect({kind, reason})}")
      {:error, {:legacy_import_failed, {kind, reason}}}
  end

  defp close_and_fail(path, native, db, cfs, reason) do
    {_, _} = close_db(db, cfs)
    release_native(native)
    open_failed(path, reason)
  end

  # Close with the column-family handles still referenced by the caller.
  #
  # The binding frees each handle's lock and condition variable when its last
  # reference goes, and tears the same handle down inside `close`. A reference
  # dropped on another thread while `close` runs races that teardown: it was
  # seen as an abort inside `:rocksdb.close/1` (the destructor notifying a
  # condition variable the cleanup had just deleted). ETS frees its copies
  # asynchronously, so a handle held only there can be dropped mid-close.
  # Returning `cfs` after the close is what keeps the caller holding it across
  # the call; drop it only afterwards.
  defp close_db(db, cfs), do: {:rocksdb.close(db), cfs}

  # The end-of-range markers `fold/6` relies on. Idempotent: every open
  # rewrites them, so a store created before a family existed gains it.
  defp put_sentinels(db, cfs) do
    {:ok, batch} = :rocksdb.batch()

    try do
      for {cf, key} <- Keys.sentinels(),
          do: :ok = :rocksdb.batch_put(batch, Map.fetch!(cfs, cf), key, <<>>)

      :rocksdb.write_batch(db, batch, sync: true)
    after
      :rocksdb.release_batch(batch)
    end
  end

  defp open_failed(path, reason) do
    Logger.error(
      "[ankusa] store at #{path} could not be opened: #{inspect(reason)}. " <>
        "Refusing to start: a store this node cannot read is never treated as empty."
    )

    {:stop, {:store_open_failed, path, reason}}
  end

  @impl true
  def handle_call(:reopen, _from, state) do
    case reopen_db(state) do
      {:ok, state} -> {:reply, :ok, state}
      {:error, reason, state} -> {:reply, {:error, reason}, state}
    end
  end

  def handle_call(:ready, _from, %{db: nil} = state),
    do: {:reply, {:error, {:store_unavailable, state.open_failure || :other}}, state}

  def handle_call(:ready, _from, state) do
    now = System.monotonic_time(:millisecond)

    cond do
      state.last_write_failure != nil and
          now - state.last_write_failure < @write_failure_window_ms ->
        {:reply, {:error, {:write_failed, state.last_write_class || :other}}, state}

      state.ready_at != nil and now - state.ready_at < @ready_cache_ms ->
        {:reply, state.ready_result, state}

      true ->
        {result, state} = probe_write(state)

        {:reply, result,
         %{state | ready_at: System.monotonic_time(:millisecond), ready_result: result}}
    end
  end

  def handle_call({:checkpoint, _dir}, _from, %{db: nil} = state),
    do: {:reply, {:error, :store_unavailable}, state}

  def handle_call({:checkpoint, _dir}, _from, %{checkpoint: %{}} = state),
    do: {:reply, {:error, :checkpoint_in_progress}, state}

  # The NIF runs in a process of its own, on the published handle (every
  # `write/3` caller uses it from its own process too), so `ready/1` and the
  # write-failure reports keep being answered while the memtables flush.
  def handle_call({:checkpoint, dir}, from, state) do
    db = state.db
    path = dir |> Path.expand() |> String.to_charlist()

    {pid, ref} =
      spawn_monitor(fn -> exit({:checkpoint_result, :rocksdb.checkpoint(db, path)}) end)

    {:noreply, %{state | checkpoint: %{pid: pid, ref: ref, from: from}}}
  end

  # One synced write of a meta key: the cheapest operation that exercises the
  # same path an ingest commit does (WAL append + fsync). A failure takes the
  # reopen path a failed commit report takes, so a latched background error is
  # cleared by the probe as well.
  defp probe_write(state) do
    value = <<System.system_time(:millisecond)::64>>
    cf = Map.fetch!(state.cfs, :default)

    case :rocksdb.put(state.db, cf, Keys.meta("ready_probe"), value, sync: true) do
      :ok ->
        {:ok, state}

      {:error, reason} ->
        class = failure_class(reason)
        Logger.warning("[ankusa] readiness probe write failed (#{class}): #{inspect(reason)}")
        emit_write_failed(state.instance, class, reason)

        {{:error, {:write_failed, class}}, reopen_after_failure(state)}
    end
  end

  # A write failed in some process (see `report_write_failure/2`). A closed
  # store is already retrying by itself, and a reopen that just ran has done
  # what another one would.
  @impl true
  def handle_cast({:write_failed, reason}, %{db: nil} = state) do
    {:noreply,
     %{
       state
       | last_write_failure: System.monotonic_time(:millisecond),
         last_write_class: failure_class(reason)
     }}
  end

  def handle_cast({:write_failed, reason}, state) do
    state = %{
      state
      | last_write_failure: System.monotonic_time(:millisecond),
        last_write_class: failure_class(reason)
    }

    if reopen_due?(state) do
      Logger.warning(
        "[ankusa] store write failed (#{failure_class(reason)}): #{inspect(reason)}; " <>
          "reopening to clear a latched error once the disk takes a synced write"
      )
    end

    {:noreply, reopen_after_failure(state)}
  end

  defp reopen_due?(%{last_reopen: nil}), do: true

  defp reopen_due?(%{last_reopen: last, reopen_interval_ms: interval}),
    do: System.monotonic_time(:millisecond) - last >= interval

  # The reopen a failed write asks for, once it is due. Stamped when it is over:
  # a slow WAL replay must not make every report that queued up behind it look
  # overdue.
  defp reopen_after_failure(state) do
    if reopen_due?(state) do
      state = attempt_reopen(state)
      %{state | last_reopen: System.monotonic_time(:millisecond)}
    else
      state
    end
  end

  # A reopen closes a database that still answers reads and opens one whose
  # recovery flushes the WAL to a new SST. While the disk still refuses writes
  # that costs the node its reads, and a recovery that fails halfway leaves a
  # directory the next open may reject, so the reopen waits for a synced file
  # write next to the database to work, and the next failed write asks again.
  defp attempt_reopen(state) do
    case disk_write(state.reopen_probe) do
      :ok -> settled(reopen_db(state))
      {:error, reason} -> defer_reopen(state, reason)
    end
  end

  defp settled({:ok, state}), do: state
  defp settled({:error, _reason, state}), do: state

  defp defer_reopen(state, reason) do
    class = failure_class(reason)

    Logger.warning(
      "[ankusa] store at #{state.path} not reopened: the disk still refuses a synced " <>
        "write (#{class}): #{inspect(reason)}"
    )

    Telemetry.emit([:store, :reopened], %{duration: 0, unavailable_ms: 0}, %{
      instance: state.instance,
      result: :deferred,
      class: class
    })

    state
  end

  # One small synced file write: what a WAL append and its fsync need from the
  # directory, without touching the database. The path is the store's own
  # directory plus a fixed name, never request input.
  # sobelow_skip ["Traversal.FileModule"]
  defp disk_write(path) do
    with {:ok, io} <- :file.open(path, [:write, :raw, :binary]) do
      try do
        with :ok <- :file.write(io, <<System.system_time(:millisecond)::64>>),
             do: :file.sync(io)
      after
        :file.close(io)
        _ = File.rm(path)
      end
    end
  end

  # A store left closed by a failed reopen opens itself again. With no ingest
  # nothing else would ask, and dispatch, the pen and the admin API all answer
  # `:store_unavailable` until something does.
  @impl true
  def handle_info(:retry_open, %{db: nil} = state) do
    case reopen_db(%{state | retry_ref: nil}) do
      {:ok, state} ->
        Logger.warning("[ankusa] store at #{state.path} is open again")
        {:noreply, state}

      {:error, _reason, state} ->
        {:noreply, state}
    end
  end

  def handle_info(:retry_open, state), do: {:noreply, %{state | retry_ref: nil}}

  def handle_info({:DOWN, ref, :process, _pid, exit}, %{checkpoint: %{ref: ref}} = state) do
    GenServer.reply(state.checkpoint.from, checkpoint_reply(exit))
    {:noreply, %{state | checkpoint: nil}}
  end

  def handle_info(message, state) do
    Logger.warning("[ankusa] store received an unexpected message: #{inspect(message)}")
    {:noreply, state}
  end

  defp checkpoint_reply({:checkpoint_result, :ok}), do: :ok
  defp checkpoint_reply({:checkpoint_result, {:error, reason}}), do: {:error, reason}
  defp checkpoint_reply(other), do: {:error, {:checkpoint_crashed, other}}

  # A checkpoint in flight holds the database handle, and closing a handle a
  # NIF is still using is the use-after-close `close_db/2` guards against: the
  # close waits for the checkpoint to end. Killing it would not be quicker, a
  # kill lands only once the NIF returns. The caller gets the real result: a
  # checkpoint that finished before the close is a complete one.
  defp await_checkpoint(%{checkpoint: %{ref: ref, from: from}} = state) do
    receive do
      {:DOWN, ^ref, :process, _pid, exit} -> GenServer.reply(from, checkpoint_reply(exit))
    end

    %{state | checkpoint: nil}
  end

  defp await_checkpoint(state), do: state

  @impl true
  def terminate(_reason, state) do
    # First, so callers see `:store_unavailable` rather than a closing database.
    _ = :ets.delete(state.table)
    state = await_checkpoint(state)
    if state.db, do: {_, _} = close_db(state.db, state.cfs)
    _ = release_native(state.native)
    :ok
  end

  defp reopen_db(state) do
    started = System.monotonic_time()
    # When the store first stopped answering; kept across failed retries, so
    # `[:ankusa, :store, :unavailable]` reports the whole outage.
    state = %{state | closed_at: state.closed_at || System.monotonic_time(:millisecond)}

    # Drop the published handles first, so callers see `:store_unavailable`
    # instead of racing the close. `state.cfs` keeps them alive until the close
    # is done (see `close_db/2`).
    :ets.delete(state.table, :handles)
    state = await_checkpoint(state)
    if state.db, do: {_, _} = close_db(state.db, state.cfs)

    case :rocksdb.open(
           String.to_charlist(state.path),
           db_opts(state.native),
           descriptors(state.native)
         ) do
      {:ok, db, cf_handles} ->
        cfs = @cf_names |> Enum.zip(cf_handles) |> Map.new()

        true =
          :ets.insert(state.table, {:handles, %{db: db, cache: state.native.cache, cfs: cfs}})

        emit_reopened(state, :ok, nil, started)

        {:ok, cancel_retry(%{state | db: db, cfs: cfs, closed_at: nil, open_failure: nil})}

      {:error, reason} ->
        # Stay up and unpublished: every call answers `:store_unavailable` until
        # a later reopen works, which `schedule_retry/1` makes happen on its own.
        class = failure_class(reason)

        Logger.error(
          "[ankusa] store at #{state.path} could not be reopened (#{class}): #{inspect(reason)}"
        )

        emit_reopened(state, :error, class, started)
        {:error, reason, schedule_retry(%{state | db: nil, cfs: %{}, open_failure: class})}
    end
  end

  # One `:reopened` per attempt: `:duration` is the close plus the open, which
  # is the WAL replay. `:unavailable_ms` is how long the store has been closed;
  # `[:ankusa, :store, :unavailable]` carries it as the gauge, `0` once open.
  defp emit_reopened(state, result, class, started) do
    down_ms = System.monotonic_time(:millisecond) - state.closed_at

    Telemetry.emit(
      [:store, :reopened],
      %{duration: System.monotonic_time() - started, unavailable_ms: down_ms},
      %{instance: state.instance, result: result, class: class}
    )

    Telemetry.emit(
      [:store, :unavailable],
      %{seconds: if(result == :ok, do: 0, else: down_ms / 1000)},
      %{instance: state.instance, class: class || :none}
    )
  end

  defp emit_write_failed(instance, class, reason) do
    Telemetry.emit([:store, :write_failed], %{count: 1}, %{
      instance: instance,
      class: class,
      reason: reason
    })
  end

  @doc """
  The class of a RocksDB or file system failure, for the `class` label and the
  `/ready` `reason`: `:no_space` (ENOSPC), `:io_error` (EIO and the rest of
  RocksDB's `IO error`s), `:read_only`, `:corruption`, `:busy` (the database
  lock is held, or a resource is temporarily unavailable) or `:other`. A fixed
  set, so no label is ever built from an error string.
  """
  @spec failure_class(term()) :: :no_space | :io_error | :read_only | :corruption | :busy | :other
  def failure_class(:enospc), do: :no_space
  def failure_class(:eio), do: :io_error
  def failure_class(:erofs), do: :read_only
  def failure_class({:corruption, _}), do: :corruption
  def failure_class({:io_error, reason}), do: io_default(failure_class(reason))
  def failure_class(reason) when is_atom(reason), do: :other

  def failure_class(reason) do
    text = reason |> failure_text() |> String.downcase()

    cond do
      String.contains?(text, ["no space", "enospc"]) -> :no_space
      String.contains?(text, ["read-only", "read only", "erofs"]) -> :read_only
      String.contains?(text, "corruption") -> :corruption
      String.contains?(text, ["lock hold", "lock held", "temporarily unavailable"]) -> :busy
      String.contains?(text, ["io error", "input/output", "eio"]) -> :io_error
      true -> :other
    end
  end

  # `{:io_error, _}` is an I/O error unless its message says which kind.
  defp io_default(:other), do: :io_error
  defp io_default(class), do: class

  defp failure_text(reason) when is_binary(reason), do: reason

  defp failure_text(reason) when is_list(reason) do
    List.to_string(reason)
  rescue
    _ in [ArgumentError, UnicodeConversionError] -> inspect(reason)
  end

  defp failure_text(reason), do: inspect(reason)

  # The wait before retry number `attempt` (0 for the first): `base`, doubled
  # per failed retry up to `max`, less a random share of up to a quarter.
  @doc false
  @spec retry_delay_ms(non_neg_integer(), pos_integer(), pos_integer()) :: pos_integer()
  def retry_delay_ms(attempt, base, max) do
    ceiling = min(base * Integer.pow(2, min(attempt, 30)), max)
    low = ceiling - div(ceiling, 4)
    low + :rand.uniform(ceiling - low + 1) - 1
  end

  defp schedule_retry(%{retry_ref: nil} = state) do
    delay = retry_delay_ms(state.retry_attempt, state.retry_open_ms, state.retry_open_max_ms)

    %{
      state
      | retry_ref: Process.send_after(self(), :retry_open, delay),
        retry_attempt: state.retry_attempt + 1
    }
  end

  defp schedule_retry(state), do: state

  defp cancel_retry(%{retry_ref: nil} = state), do: %{state | retry_attempt: 0}

  defp cancel_retry(%{retry_ref: ref} = state) do
    Process.cancel_timer(ref)
    %{state | retry_ref: nil, retry_attempt: 0}
  end

  @doc """
  Closes and reopens the database at the same path, then republishes the
  handles.

  RocksDB latches a background error after a failed WAL append (the disk was
  full) and keeps rejecting writes after space is freed. Reopening replays the
  WAL, drops a torn tail, and clears the latch. `write/3` asks for it itself
  through `report_write_failure/2`, at most once every few seconds. A failed reopen
  leaves the store unavailable, not crashed, and the store then retries by
  itself, after 5 s and then twice as long each time up to 60 s (each wait
  jittered down by up to a quarter), until it opens. Every attempt emits
  `[:ankusa, :store, :reopened]` and `[:ankusa, :store, :unavailable]`.
  """
  @spec reopen(atom()) :: :ok | {:error, term()}
  def reopen(instance) do
    GenServer.call(Ankusa.via(instance, :store), :reopen, 60_000)
  end

  @doc """
  Readiness: whether the store can take a synced write right now.

  `{:error, {:write_failed, class}}` while any write reported through
  `report_write_failure/2` failed in the last 5 s: a full disk can refuse an
  ingest batch while a few bytes still fit. Otherwise writes one meta key with
  `sync: true` (the same WAL append and fsync an ingest commit needs) and
  answers `:ok`, or `{:error, {:write_failed, class}}` when the write fails — in
  which case the store also reopens itself, as for any failed write.
  `{:error, {:store_unavailable, class}}` when the store is closed (`class` is
  why its last open failed) or does not answer within 5 s (`:timeout`, or
  `:not_running` when no store runs). `class` is a `failure_class/1`.
  The probe's answer is cached for 1 s.
  """
  @spec ready(atom()) :: :ok | {:error, {:store_unavailable | :write_failed, atom()}}
  def ready(instance) do
    GenServer.call(Ankusa.via(instance, :store), :ready, 5_000)
  catch
    :exit, {:timeout, _} -> {:error, {:store_unavailable, :timeout}}
    :exit, _ -> {:error, {:store_unavailable, :not_running}}
  end

  @doc """
  Writes a consistent snapshot of the store to `dir`, which must not exist
  (RocksDB creates it). Memtables are flushed first, so the snapshot is SST and
  blob files plus the manifest — hard links when `dir` is on the store's
  filesystem, copies otherwise. Runs off the store process: readiness keeps
  answering while it does. One at a time: `{:error, :checkpoint_in_progress}`
  while another runs; `{:error, :store_unavailable}` when the store is closed
  or does not answer within 120 s.
  """
  @spec checkpoint(atom(), Path.t()) :: :ok | {:error, term()}
  def checkpoint(instance, dir) do
    GenServer.call(Ankusa.via(instance, :store), {:checkpoint, dir}, 120_000)
  catch
    :exit, _ -> {:error, :store_unavailable}
  end

  @doc """
  Tell the store a write failed. A failed WAL append (a full disk) can leave
  RocksDB with a latched background error that outlives the freed space; the
  store reopens itself to clear it, at most once per `reopen_interval_ms`
  (5 s), whichever process saw the failure. Emits
  `[:ankusa, :store, :write_failed]` from the calling process. Never blocks.
  """
  @spec report_write_failure(atom(), term()) :: :ok
  def report_write_failure(instance, reason) do
    emit_write_failed(instance, failure_class(reason), reason)
    GenServer.cast(Ankusa.via(instance, :store), {:write_failed, reason})
  end

  # The native resources a store shares across opens: the block cache, the
  # rate limiter (`nil` when `rate_limiter_bytes_per_sec` is 0) and the
  # settings (`queue.rocksdb`) the database and its families are opened with.
  # They outlive a reopen and are released when the store stops.
  defp open_native(rocksdb) do
    case :rocksdb.new_cache(:lru, rocksdb.block_cache_bytes) do
      {:ok, cache} -> {:ok, %{cache: cache, limiter: new_limiter(rocksdb), rocksdb: rocksdb}}
      {:error, reason} -> {:error, reason}
    end
  end

  defp new_limiter(%{rate_limiter_bytes_per_sec: 0}), do: nil

  defp new_limiter(%{rate_limiter_bytes_per_sec: rate}) do
    {:ok, limiter} = :rocksdb.new_rate_limiter(rate, false)
    limiter
  end

  defp release_native(%{cache: cache, limiter: limiter}) do
    if limiter, do: :rocksdb.release_rate_limiter(limiter)
    :rocksdb.release_cache(cache)
  end

  defp db_opts(%{rocksdb: rocksdb, limiter: limiter}) do
    opts =
      [max_open_files: rocksdb.max_open_files, max_background_jobs: rocksdb.max_background_jobs] ++
        @fixed_db_opts

    if limiter, do: [{:rate_limiter, limiter} | opts], else: opts
  end

  defp descriptors(%{cache: cache, rocksdb: rocksdb}) do
    Enum.map(@cf_names, fn name ->
      opts =
        [
          block_based_table_options: table_options(name, cache, rocksdb),
          compaction_style: rocksdb.compaction_style,
          write_buffer_size: Map.fetch!(rocksdb.write_buffer_bytes, name)
        ] ++ cf_opts(name)

      {Atom.to_charlist(name), opts}
    end)
  end

  # The families whose reads are point lookups of keys that are mostly absent
  # (a first-seen dedupe key in `index`; `deliveries` rows) carry a bloom filter
  # on whole keys (`whole_key_filtering` is RocksDB's default), kept in the
  # block cache beside the index blocks so a filter or index block can never
  # pin memory outside `block_cache_bytes`. `index` holds ordered scans too
  # (due, inflight, dead), so it has no prefix extractor: a prefix filter would
  # make every iterator choose between a total-order and a prefix seek. With
  # `bloom_bits_per_key: 0` the table options are the plain block cache.
  @filtered_cfs [:index, :deliveries]

  defp table_options(name, cache, %{bloom_bits_per_key: bits})
       when name in @filtered_cfs and bits > 0 do
    [block_cache: cache, bloom_filter_policy: bits, cache_index_and_filter_blocks: true]
  end

  defp table_options(_name, cache, _rocksdb), do: [block_cache: cache]

  # Compression is pointless for fixed-size rows (deliveries) and index keys
  # whose values are a few bytes; it pays only on the hook payloads and
  # quarantined bodies. Those two go through zstd into blob files, so large
  # values land outside the block cache's LSM region.
  defp cf_opts(name) when name in [:hooks, :quarantine], do: large_cf_opts()

  # Blind merge operands (`{:merge, ...}` ops) add into one row each, 64 bits
  # wide (`counter_merge_operator` is a 32-bit `stoi`). A read applies every
  # operand the memtable still holds for the key, so this family flushes early
  # (its `write_buffer_bytes` default is 1 MiB) and a flush collapses them.
  defp cf_opts(:counters), do: [compression: :none, merge_operator: :erlang_merge_operator]

  defp cf_opts(_name), do: [compression: :none]

  # Blob files are capped at 64 MiB (RocksDB's default is 256 MiB), like the
  # SST files: a backup uploads one whole file at a time, so this bounds the
  # memory an upload or a restore holds.
  defp large_cf_opts do
    [
      compression: :zstd,
      enable_blob_files: true,
      min_blob_size: 4096,
      blob_file_size: 64 * 1024 * 1024,
      blob_compression_type: :zstd,
      enable_blob_garbage_collection: true
    ]
  end

  # ── writes ────────────────────────────────────────────────────────────────

  @type op ::
          {:put, atom(), binary(), binary()}
          | {:delete, atom(), binary()}
          | {:delete_range, atom(), binary(), binary()}
          | {:merge, atom(), binary(), integer()}

  @doc """
  Writes `ops` as one atomic batch. `sync: true` returns only once the batch
  is durable. `[]` is a no-op success. Keys and values must be binaries: a
  malformed op raises, it is never reported as an unavailable store.

  `{:merge, cf, key, delta}` adds `delta` to the integer at `key` without
  reading it (a RocksDB merge operand, `:erlang_merge_operator`'s `int_add`):
  concurrent batches from different processes cannot lose each other's counts.
  Only a column family opened with that operator (`counters`) may be merged into.
  """
  @spec write(atom(), [op()], keyword()) :: :ok | {:error, term()}
  def write(instance, ops, opts \\ [])
  def write(_instance, [], _opts), do: :ok

  def write(instance, ops, opts) when is_list(ops) do
    with_handles(instance, fn handles ->
      sync = Keyword.get(opts, :sync, false)

      with {:ok, batch} <- :rocksdb.batch() do
        try do
          Enum.each(ops, &add_op(batch, handles.cfs, &1))
          write_batch(instance, handles.db, batch, sync)
        after
          :rocksdb.release_batch(batch)
        end
      end
    end)
  end

  # A refused batch may be the latched error a full disk leaves behind, which
  # only a reopen clears: tell the store, whichever process saw the failure.
  defp write_batch(instance, db, batch, sync) do
    case :rocksdb.write_batch(db, batch, sync: sync) do
      :ok ->
        :ok

      {:error, reason} = error ->
        report_write_failure(instance, reason)
        error
    end
  end

  @doc """
  Makes every write applied so far with `sync: false` durable: one fsync of the
  WAL (`SyncWAL()`), which does not take RocksDB's write lock, so a writer
  applying the next batch meanwhile is not held up. `:ok` means every batch whose
  `write/3` returned before this call began is on disk. A failure is reported
  like a failed write (`report_write_failure/2`: the store reopens to clear a
  latched error), and the caller must treat everything it applied since its last
  successful sync as not durable.
  """
  @spec sync_wal(atom()) :: :ok | {:error, term()}
  def sync_wal(instance) do
    with_handles(instance, fn handles ->
      case :rocksdb.sync_wal(handles.db) do
        :ok ->
          :ok

        {:error, reason} = error ->
          report_write_failure(instance, reason)
          error
      end
    end)
  end

  defp add_op(batch, cfs, {:put, cf, k, v}) when is_binary(k) and is_binary(v),
    do: :rocksdb.batch_put(batch, Map.fetch!(cfs, cf), k, v)

  defp add_op(batch, cfs, {:delete, cf, k}) when is_binary(k),
    do: :rocksdb.batch_delete(batch, Map.fetch!(cfs, cf), k)

  defp add_op(batch, cfs, {:delete_range, cf, from, to}) when is_binary(from) and is_binary(to),
    do: :rocksdb.batch_delete_range(batch, Map.fetch!(cfs, cf), from, to)

  defp add_op(batch, cfs, {:merge, :counters, k, delta}) when is_binary(k) and is_integer(delta),
    do:
      :rocksdb.batch_merge(
        batch,
        Map.fetch!(cfs, :counters),
        k,
        :erlang.term_to_binary({:int_add, delta})
      )

  # ── reads ─────────────────────────────────────────────────────────────────

  @doc """
  Reads `key` from column family `cf`. Corruption is reported, never hidden.
  """
  @spec get(atom(), atom(), binary()) :: {:ok, binary()} | :not_found | {:error, term()}
  def get(instance, cf, key) when is_atom(cf) and is_binary(key) do
    with_handles(instance, fn handles ->
      :rocksdb.get(handles.db, Map.fetch!(handles.cfs, cf), key, [])
    end)
  end

  @doc """
  Reads `keys` from column family `cf`, results in key order. Any per-key
  error turns the whole call into an error.
  """
  @spec multi_get(atom(), atom(), [binary()]) ::
          {:ok, [{:ok, binary()} | :not_found]} | {:error, term()}
  def multi_get(instance, cf, keys) when is_atom(cf) and is_list(keys) do
    Enum.each(keys, fn key ->
      is_binary(key) or raise ArgumentError, "store keys must be binaries, got: #{inspect(key)}"
    end)

    with_handles(instance, fn handles ->
      results = :rocksdb.multi_get(handles.db, Map.fetch!(handles.cfs, cf), keys, [])

      case Enum.find(results, &match?({:error, _}, &1)) do
        {:error, reason} -> {:error, reason}
        nil -> {:ok, results}
      end
    end)
  end

  @doc """
  Folds a scanned key `family` (an internal key family such as `:hooks`, `:due` or `:dead`) over the
  half-open key range `{lower, upper}`. `fun.(key, value, acc)` returns
  `{:cont, acc}` or `{:halt, acc}`; `reverse: true` walks newest-first.

  The RocksDB binding reports corruption met during iteration as a clean end
  of the scan (`invalid_iterator`), so a scan is only believed when it
  *proves* it finished: forward it must reach a key at or beyond `upper` (the
  family's high sentinel always exists to stop on), reverse a key below `lower`
  or the low sentinel. A scan that goes invalid before that returns
  `{:error, {:corruption, _}}` instead of a silently shortened result. Stopping
  early with `{:halt, acc}` is the caller's choice and needs no proof.
  Sentinels are never passed to `fun`.
  """
  @spec fold(
          atom(),
          atom(),
          {binary(), binary()},
          acc,
          (binary(), binary(), acc ->
             {:cont, acc} | {:halt, acc}),
          keyword()
        ) ::
          {:ok, acc} | {:error, term()}
        when acc: term()
  def fold(instance, family, range, acc, fun, opts \\ []),
    do: scan_range(instance, family, range, acc, fun, opts)

  @doc """
  The first key and value of `family` in the half-open range `{lower, upper}`
  (the last, with `reverse: true`), or `nil`: one seek, with `fold/6`'s proof
  that the scan was not cut short by corruption.
  """
  @spec first(atom(), atom(), {binary(), binary()}, keyword()) ::
          {:ok, {binary(), binary()} | nil} | {:error, term()}
  def first(instance, family, range, opts \\ []) do
    scan_range(
      instance,
      family,
      range,
      nil,
      fn key, value, _acc -> {:halt, {key, value}} end,
      opts
    )
  end

  defp scan_range(instance, family, {lower, upper}, acc, fun, opts)
       when is_atom(family) and is_binary(lower) and is_binary(upper) do
    %{cf: cf, lo: lo, hi: hi} = Keys.family(family)
    reverse? = Keyword.get(opts, :reverse, false)
    spec = %{family: family, lower: lower, upper: upper, lo: lo, hi: hi, reverse?: reverse?}

    case scan_bounds(spec) do
      :empty ->
        {:ok, acc}

      {read_opts, first} ->
        with_handles(instance, fn handles ->
          case :rocksdb.iterator(handles.db, Map.fetch!(handles.cfs, cf), read_opts) do
            {:ok, itr} ->
              try do
                scan(itr, first, spec, fun, acc)
              after
                :rocksdb.iterator_close(itr)
              end

            {:error, reason} ->
              {:error, reason}
          end
        end)
    end
  end

  # Forward scans cover the sentinels' inside: from just above `lo` to `hi`
  # inclusive. Reverse scans run from just below `min(upper, hi)` down to `lo`
  # inclusive. Either way the iterator is bounded by sentinels that exist.
  defp scan_bounds(%{reverse?: false} = s) do
    lower_bound = <<s.lo::binary, 0>>
    upper_bound = <<s.hi::binary, 0>>
    start = max(s.lower, lower_bound)

    if start >= upper_bound do
      :empty
    else
      {[iterate_lower_bound: lower_bound, iterate_upper_bound: upper_bound], {:seek, start}}
    end
  end

  defp scan_bounds(%{reverse?: true} = s) do
    upper_bound = min(s.upper, s.hi)

    if upper_bound <= s.lo do
      :empty
    else
      {[iterate_lower_bound: s.lo, iterate_upper_bound: upper_bound], :last}
    end
  end

  defp scan(itr, move, s, fun, acc) do
    case :rocksdb.iterator_move(itr, move) do
      {:ok, key, value} ->
        if scan_done?(s, key) do
          {:ok, acc}
        else
          case decode_step(fun, key, value, acc, s.family) do
            {:cont, acc} -> scan(itr, if(s.reverse?, do: :prev, else: :next), s, fun, acc)
            {:halt, acc} -> {:ok, acc}
            {:error, _} = error -> error
          end
        end

      {:error, :invalid_iterator} ->
        Logger.error(
          "[ankusa] scan of #{s.family} ended before its end-of-range marker: " <>
            "the store is corrupt or unreadable past this point"
        )

        {:error, {:corruption, ~c"scan ended before its end-of-range marker"}}

      {:error, reason} ->
        {:error, reason}
    end
  end

  # Fold callbacks decode stored values (`Envelope.from_binary/1`,
  # `:erlang.binary_to_term/1`). A value that does not decode is corrupt data,
  # not a reason to crash the caller (which would only crash identically on
  # every restart); it becomes a named error the caller can surface.
  defp decode_step(fun, key, value, acc, family) do
    fun.(key, value, acc)
  rescue
    e in ArgumentError ->
      Logger.error(
        "[ankusa] #{family} scan hit a value that does not decode (key #{inspect(key)}): " <>
          Exception.message(e)
      )

      {:error, {:corrupt_value, family, Exception.message(e)}}
  end

  # Forward: a key at/after the end of the range, or the high sentinel itself.
  # Reverse: a key before the start of the range, or the low sentinel itself.
  defp scan_done?(%{reverse?: false} = s, key), do: key >= s.upper or key == s.hi
  defp scan_done?(%{reverse?: true} = s, key), do: key < s.lower or key == s.lo

  @doc """
  Reads a RocksDB CF property like `"rocksdb.estimate-num-keys"`,
  `"rocksdb.total-sst-files-size"` or `"rocksdb.total-blob-file-size"`,
  parsed to an integer.
  """
  @spec property(atom(), atom(), String.t()) :: {:ok, non_neg_integer()} | {:error, term()}
  def property(instance, cf, name) do
    with_handles(instance, fn handles ->
      native_property(handles.db, Map.fetch!(handles.cfs, cf), name)
    end)
  end

  defp native_property(db, cf_handle, name) do
    case :rocksdb.get_property(db, cf_handle, name) do
      {:ok, bin} when is_binary(bin) -> parse_property(bin)
      {:error, reason} -> {:error, reason}
    end
  end

  defp parse_property(bin) do
    case Integer.parse(String.trim(bin)) do
      {n, _} -> {:ok, n}
      :error -> {:error, {:bad_property_value, bin}}
    end
  end

  @doc """
  The memory RocksDB holds outside the Erlang VM, from its own counters (none of
  it is in `:erlang.memory/0`):

    * `block_cache_bytes` — the blocks in the LRU cache every column family
      shares. It starts empty, fills to `queue.rocksdb.block_cache_bytes` and
      stays there: a block leaves only when a newer one needs its room, even
      after the rows in it are deleted.
    * `memtable_bytes` — the memtables of every column family, active and not
      yet flushed (`rocksdb.size-all-mem-tables`).
  """
  @spec memory(atom()) ::
          {:ok, %{block_cache_bytes: non_neg_integer(), memtable_bytes: non_neg_integer()}}
          | {:error, term()}
  def memory(instance) do
    with_handles(instance, fn %{db: db, cfs: cfs} ->
      # One cache serves every family, so any family reports it.
      with {:ok, cache} <- native_property(db, cfs.default, "rocksdb.block-cache-usage"),
           {:ok, memtables} <- sum_property(db, Map.values(cfs), "rocksdb.size-all-mem-tables") do
        {:ok, %{block_cache_bytes: cache, memtable_bytes: memtables}}
      end
    end)
  end

  defp sum_property(db, cf_handles, name) do
    Enum.reduce_while(cf_handles, {:ok, 0}, fn cf_handle, {:ok, sum} ->
      case native_property(db, cf_handle, name) do
        {:ok, n} -> {:cont, {:ok, sum + n}}
        {:error, _reason} = error -> {:halt, error}
      end
    end)
  end

  @doc """
  For each key prefix, whether `family` holds any key that starts with it, in
  the order given. One iterator serves the whole list, so probing a batch costs
  a seek per prefix instead of an iterator per prefix.

  It carries `fold/6`'s guarantee: the family's high sentinel always exists, so
  a seek that finds nothing at all means the iterator went invalid on damage,
  and the answer is `{:error, {:corruption, _}}`, never a quiet `false`.
  """
  @spec prefixes_present(atom(), atom(), [binary()]) :: {:ok, [boolean()]} | {:error, term()}
  def prefixes_present(_instance, _family, []), do: {:ok, []}

  def prefixes_present(instance, family, prefixes) when is_atom(family) and is_list(prefixes) do
    %{cf: cf, lo: lo, hi: hi} = Keys.family(family)
    read_opts = [iterate_lower_bound: <<lo::binary, 0>>, iterate_upper_bound: <<hi::binary, 0>>]

    with_handles(instance, fn handles ->
      case :rocksdb.iterator(handles.db, Map.fetch!(handles.cfs, cf), read_opts) do
        {:ok, itr} ->
          try do
            probe(itr, prefixes, [])
          after
            :rocksdb.iterator_close(itr)
          end

        {:error, reason} ->
          {:error, reason}
      end
    end)
  end

  defp probe(_itr, [], acc), do: {:ok, Enum.reverse(acc)}

  defp probe(itr, [prefix | rest], acc) when is_binary(prefix) do
    case :rocksdb.iterator_move(itr, {:seek, prefix}) do
      {:ok, key, _value} ->
        probe(itr, rest, [String.starts_with?(key, prefix) | acc])

      {:error, :invalid_iterator} ->
        Logger.error("[ankusa] probe ended before its end-of-range marker: the store is corrupt")
        {:error, {:corruption, ~c"probe ended before its end-of-range marker"}}

      {:error, reason} ->
        {:error, reason}
    end
  end

  # ── handle plumbing ───────────────────────────────────────────────────────

  # Every call looks the handles up fresh: a handle is a NIF resource whose
  # owner is the Store process, so caching one in a caller would survive the
  # owner's death and raise `ArgumentError` on every later use.
  #
  # Only an `ArgumentError` the NIF raises means that, and it becomes
  # `:store_unavailable`. Anything else (a fold callback that could not decode
  # a stored value) becomes a distinguishable `:corrupt_value` error instead:
  # re-raising would only crash the caller identically on every restart.
  defp with_handles(instance, fun) do
    case handles(instance) do
      {:ok, handles} ->
        try do
          fun.(handles)
        rescue
          e in ArgumentError ->
            if raised_by_nif?(__STACKTRACE__) do
              Logger.error("[ankusa] store handle is stale: #{Exception.message(e)}")
              {:error, :store_unavailable}
            else
              Logger.error("[ankusa] store call failed on bad data: #{Exception.message(e)}")
              {:error, {:corrupt_value, Exception.message(e)}}
            end
        end

      {:error, :store_unavailable} = error ->
        error
    end
  end

  defp raised_by_nif?([{:rocksdb, _fun, _args, _location} | _]), do: true
  defp raised_by_nif?(_stacktrace), do: false

  # The instance name is operator config: one atom per instance, never request input.
  # sobelow_skip ["DOS.BinToAtom"]
  defp handles(instance) do
    table = :"ankusa_store_#{instance}"

    try do
      case :ets.lookup(table, :handles) do
        [{:handles, handles}] -> {:ok, handles}
        [] -> unavailable(instance)
      end
    rescue
      ArgumentError -> unavailable(instance)
    end
  end

  defp unavailable(instance) do
    Logger.error("[ankusa] store for instance #{inspect(instance)} is not running")
    {:error, :store_unavailable}
  end
end
