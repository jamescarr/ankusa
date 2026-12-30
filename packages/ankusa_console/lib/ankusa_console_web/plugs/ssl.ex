defmodule AnkusaConsoleWeb.Plugs.SSL do
  @moduledoc """
  `Plug.SSL` when the console's URL (`ANKUSA_CONSOLE_URL`) is https: a plain
  request is redirected to the URL's host over https, and an https one gets
  HSTS. `x-forwarded-proto` is believed, for a proxy that ends TLS in front of
  the console. Requests for `localhost` and `127.0.0.1` are left alone, so a
  probe on the container stays plain HTTP. With an http URL it does nothing.

  Decided at boot, not compile time as Phoenix's own `force_ssl` is: the same
  image runs behind a TLS proxy and on a plain port.
  """

  @behaviour Plug

  alias AnkusaConsole.Config

  @key {__MODULE__, :options}

  @doc "The `Plug.SSL` options a configuration asks for, or nil for an http URL."
  @spec options(Config.t()) :: tuple() | nil
  def options(%Config{url: %URI{scheme: "https"} = url}) do
    Plug.SSL.init(
      rewrite_on: [:x_forwarded_proto],
      exclude: [hosts: ["localhost", "127.0.0.1"]],
      host: host(url)
    )
  end

  def options(%Config{}), do: nil

  @doc "Sets what every request goes through from now on."
  @spec configure(Config.t()) :: :ok
  def configure(%Config{} = config), do: :persistent_term.put(@key, options(config))

  @impl Plug
  def init(opts), do: opts

  @impl Plug
  def call(conn, _opts) do
    case :persistent_term.get(@key, nil) do
      nil -> conn
      options -> Plug.SSL.call(conn, options)
    end
  end

  defp host(%URI{host: host, port: 443}), do: host
  defp host(%URI{host: host, port: port}), do: "#{host}:#{port}"
end
