defmodule AnkusaConsoleWeb.Plugs.Session do
  @moduledoc """
  `Plug.Session` with options decided at boot: the cookie is `Secure` when
  the console's URL (`ANKUSA_CONSOLE_URL`) is https, which the endpoint's own
  compile-time `@session_options` could not know.

  The cookie holds only the session id (`AnkusaConsole.Sessions`), signed and
  encrypted, `SameSite=Lax`. The LiveView socket reads the same options
  through `AnkusaConsoleWeb.Endpoint.session_options/0`.
  """

  @behaviour Plug

  alias AnkusaConsole.Config

  @key {__MODULE__, :options}

  @doc "The session options a configuration asks for."
  @spec options(Config.t()) :: keyword()
  def options(%Config{url: url}) do
    [
      store: :cookie,
      key: "_ankusa_console_key",
      signing_salt: "CH2PgrcE",
      encryption_salt: "q0nGd8sZ",
      same_site: "Lax",
      secure: url.scheme == "https"
    ]
  end

  @doc "Sets what every request goes through from now on."
  @spec configure(Config.t()) :: :ok
  def configure(%Config{} = config) do
    options = options(config)
    :persistent_term.put(@key, {options, Plug.Session.init(options)})
  end

  @doc "The options in force."
  @spec options() :: keyword()
  def options, do: @key |> :persistent_term.get() |> elem(0)

  @impl Plug
  def init(opts), do: opts

  @impl Plug
  def call(conn, _opts), do: Plug.Session.call(conn, @key |> :persistent_term.get() |> elem(1))
end
