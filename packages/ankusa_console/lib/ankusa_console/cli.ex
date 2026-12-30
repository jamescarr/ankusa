defmodule AnkusaConsole.CLI do
  @moduledoc """
  The `bin/ankusa_console eval` entry points behind the image's `check-config`
  and `version` commands (`rel/docker-entrypoint.sh`). Each prints one line to
  stdout and exits `0` without starting the console; `check-config` with a bad
  environment prints `config error: <message>` on stderr and exits `78`
  (`EX_CONFIG`), as the console itself does at boot.
  """

  alias AnkusaConsole.Config

  @version Mix.Project.config()[:version]

  @doc "Check the environment, print a one-line summary, exit 0. Exit 78 on error."
  @spec check_config() :: no_return()
  def check_config do
    config = Config.load_or_halt!()

    # An event source this build lacks stops the console at boot: so here.
    with {:error, message} <- AnkusaConsole.Events.Supervisor.sources(config),
         do: Config.halt!(message)

    IO.puts(check_config_line(config))
    System.halt(0)
  end

  @doc false
  # The line `check_config/0` prints: what the image's smoke test reads.
  @spec check_config_line(Config.t()) :: String.t()
  def check_config_line(%Config{nodes: nodes, auth: auth, events: events}) do
    "config ok: #{count(length(nodes))}, auth #{auth}, events #{events(events)}"
  end

  defp count(1), do: "1 node"
  defp count(n), do: "#{n} nodes"

  defp events([]), do: "none"
  defp events(events), do: Enum.join(events, ",")

  @doc "Print the console's name and version, exit 0."
  @spec version() :: no_return()
  def version do
    IO.puts(version_line())
    System.halt(0)
  end

  @doc false
  @spec version_line() :: String.t()
  def version_line, do: "ankusa_console #{@version}"
end
