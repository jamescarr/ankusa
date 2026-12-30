defmodule AnkusaConsoleWeb.HealthController do
  @moduledoc "`GET /health`: the console is up, and which version it is."
  use AnkusaConsoleWeb, :controller

  @version Mix.Project.config()[:version]

  def index(conn, _params), do: json(conn, %{status: "ok", version: @version})
end
