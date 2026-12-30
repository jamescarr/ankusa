defmodule AnkusaConsole.Fleet do
  @moduledoc """
  The fleet the console follows: its nodes, read without calling a process,
  and the topic that says when they changed.

  The nodes come from `ANKUSA_CONSOLE_NODES` (`AnkusaConsole.Fleet.Discovery`):
  a name with several addresses is one node per address, looked up again every
  30 s, at most 50 nodes.
  """

  import Kernel, except: [node: 1]

  alias AnkusaConsole.Fleet.{Discovery, Node}

  @topic "fleet"

  @doc "The fleet's nodes, by label."
  @spec nodes() :: [Node.t()]
  def nodes, do: Discovery.nodes()

  @doc "The node with this id, or `nil`."
  @spec node(String.t()) :: Node.t() | nil
  def node(id), do: Discovery.node(id)

  @doc """
  Subscribe the calling process to `#{inspect(@topic)}`: `{:fleet, :nodes}`
  when the fleet's membership changed.
  """
  @spec subscribe() :: :ok | {:error, term()}
  def subscribe, do: Phoenix.PubSub.subscribe(AnkusaConsole.PubSub, @topic)
end
