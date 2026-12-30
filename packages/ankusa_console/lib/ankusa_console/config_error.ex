defmodule AnkusaConsole.ConfigError do
  @moduledoc """
  An environment the console cannot run with. Its `message` names the variable
  and what is wrong with it; `AnkusaConsole.Config.load/1` returns it as
  `{:error, message}` and `load_or_halt!/0` prints it as `config error:
  <message>`.
  """

  defexception [:message]
end
