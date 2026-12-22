defmodule Ankusa.Health.Check.Archive do
  @moduledoc """
  `archive`, on a node with the `:storage` role whose archive is its own disk
  (`storage.blob_store` is `LocalFS`, the default): whether anything bounds
  that archive. While `archive.retention_days` is `nil` (the default) every
  segment is kept until someone deletes it, so on a default install the
  archive is the one thing on the volume that only grows; the reason is
  `no_retention`. The node also says so once at boot
  (`Ankusa.Instance`).

  A label, never a reason to be unready: the node takes hooks as before, and
  the `disk` check (`listener.ready_min_free_bytes`) is what gates on the
  volume itself. Set `archive.retention_days`, or archive to an object store,
  and the check is `ok` or gone.
  """

  @behaviour Ankusa.Health.Check

  @impl true
  def name, do: :archive

  @impl true
  def applies?(config) do
    Ankusa.Config.role?(config, :storage) and
      case config.storage.blob_store do
        {mod, _opts} -> Ankusa.BlobStore.local_fs?(mod)
        _other -> false
      end
  end

  @impl true
  def gates?(_config), do: false

  @impl true
  def run(%{archive: %{retention_days: nil}}), do: {:failing, :no_retention}
  def run(_config), do: :ok
end
