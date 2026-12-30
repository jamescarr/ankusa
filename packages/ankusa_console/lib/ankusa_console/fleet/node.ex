defmodule AnkusaConsole.Fleet.Node do
  @moduledoc """
  One node of the fleet: what `AnkusaConsole.Api.request/6` takes as its
  `node`.

  An entry of `ANKUSA_CONSOLE_NODES` is one node reached by its name, with its
  label as `id`; or, when its name resolves to several addresses, one node per
  address, each with the id `<label>@<address>` and the address as its host
  (`AnkusaConsole.Fleet.Discovery`). `routes_port` is the entry's routes port,
  or `nil` until the node's own config says it.
  """

  @enforce_keys [:id, :label, :scheme, :host, :port]
  defstruct [:id, :label, :scheme, :host, :port, :routes_port]

  @type t :: %__MODULE__{
          id: String.t(),
          label: String.t(),
          scheme: String.t(),
          host: String.t(),
          port: :inet.port_number(),
          routes_port: :inet.port_number() | nil
        }

  @doc "An entry as one node, reached by its name: its id is its label."
  @spec named(AnkusaConsole.Config.node_entry()) :: t()
  def named(entry), do: new(entry, entry.label, entry.host)

  @doc """
  One address of an entry whose name has several: its id is
  `<label>@<address>`, and requests go to the address, so a node replaced on
  another address is a node that left and one that came.
  """
  @spec pinned(AnkusaConsole.Config.node_entry(), :inet.ip_address()) :: t()
  def pinned(entry, address) do
    host = address |> :inet.ntoa() |> to_string()
    new(entry, "#{entry.label}@#{host}", host)
  end

  @doc "Whether the node is one address of a name with several."
  @spec pinned?(t()) :: boolean()
  def pinned?(%__MODULE__{id: id, label: label}), do: id != label

  defp new(entry, id, host) do
    %__MODULE__{
      id: id,
      label: entry.label,
      scheme: entry.scheme,
      host: host,
      port: entry.port,
      routes_port: entry.routes_port
    }
  end
end
