defmodule Ankusa.BlobStore.LocalFS do
  @moduledoc """
  Default `Ankusa.BlobStore`: immutable objects on the local filesystem.

  Objects live under `opts[:root]` (an absolute path), by default
  `Config.path(config, "segments")`. A dedicated claim store
  (`claim_check.blob_stores: [{LocalFS, root: "/shared/claims"}]`) points it
  elsewhere — at a directory every node and the gateway mount, say.

  Writes are atomic (temp file + rename) and durable (file and directory
  fsyncs), so a reader never sees a half-written object and a committed one
  survives power loss. Reads use `:file.pread/3` for a single-record range
  `GET` without slurping the whole object into memory.

  This module implements the immutable-object callbacks only (`put/4`,
  `put_if_absent/4`, `get/3`, `get_range/5`, `delete/3`, `list/3`): what
  segments, backups and claim packs need. The store behind the gateway's
  objects API (metadata, versions, conditional writes, listing pages) is
  `Ankusa.Gateway.BlobStore.LocalFS`, in the optional `ankusa_gateway` package.
  """

  @behaviour Ankusa.BlobStore

  alias Ankusa.Config

  @impl true
  def put(instance, key, data, opts) do
    root = root(instance, opts)
    path = Path.join(root, key)

    with :ok <- Ankusa.Fsync.mkdir_p(Path.dirname(path), root) do
      Ankusa.Fsync.write_file(path, data)
    end
  end

  # Not atomic across processes (the file is written to a temporary name and
  # renamed over `key`, which replaces): one node's keys are unique by
  # construction, and a claim pack's id carries 64 random bits.
  @impl true
  def put_if_absent(instance, key, data, opts) do
    if File.exists?(Path.join(root(instance, opts), key)) do
      Ankusa.BlobStore.same_object(__MODULE__, instance, key, data, opts)
    else
      put(instance, key, data, opts)
    end
  end

  @impl true
  # The path comes from operator config or this node's own index, never request input.
  # sobelow_skip ["Traversal.FileModule"]
  def get(instance, key, opts) do
    case File.read(Path.join(root(instance, opts), key)) do
      {:ok, bin} -> {:ok, bin}
      {:error, :enoent} -> {:error, :not_found}
      {:error, reason} -> {:error, reason}
    end
  end

  @impl true
  def get_range(instance, key, offset, length, opts) do
    case :file.open(Path.join(root(instance, opts), key), [:read, :raw, :binary]) do
      {:ok, fd} ->
        result = :file.pread(fd, offset, length)
        :file.close(fd)

        case result do
          {:ok, bin} -> {:ok, bin}
          :eof -> {:error, :eof}
          {:error, reason} -> {:error, reason}
        end

      {:error, :enoent} ->
        {:error, :not_found}

      {:error, reason} ->
        {:error, reason}
    end
  end

  @impl true
  # The path comes from operator config or this node's own index, never request input.
  # sobelow_skip ["Traversal.FileModule"]
  def delete(instance, key, opts) do
    _ = File.rm(Path.join(root(instance, opts), key))
    :ok
  end

  # A root that does not exist yet holds no keys.
  @impl true
  def list(instance, prefix, opts) do
    root = root(instance, opts)

    keys =
      root
      |> Path.join(prefix_dir(prefix))
      |> Path.join("**")
      |> Path.wildcard()
      |> Enum.filter(&File.regular?/1)
      |> Enum.map(&Path.relative_to(&1, root))
      |> Enum.filter(&String.starts_with?(&1, prefix))
      |> Enum.sort()

    {:ok, keys}
  end

  @doc "The directory objects live under: `opts[:root]`, else the instance's `segments` dir."
  @spec root(atom(), keyword()) :: String.t()
  def root(instance, opts) do
    case Keyword.get(opts, :root) do
      nil -> Config.path(Ankusa.config(instance), "segments")
      root -> root
    end
  end

  # Walk only the prefix's containing directory, not the whole store root —
  # a deep prefix (`claims/<tenant>/`) shouldn't have to glob every segment
  # to find its own keys. A bare prefix with no `/` (e.g. `"seg"`) still
  # walks the whole root, same as before.
  defp prefix_dir(prefix) do
    case Path.dirname(prefix) do
      "." -> ""
      dir -> dir
    end
  end
end
