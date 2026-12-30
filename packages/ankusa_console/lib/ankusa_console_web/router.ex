defmodule AnkusaConsoleWeb.Router do
  use AnkusaConsoleWeb, :router

  # No inline script and no third-party origin: every script is a file served
  # by the console itself. One literal, so sobelow's Config.CSP can read it.
  @browser_headers %{
    "content-security-policy" =>
      "default-src 'self'; img-src 'self' data:; style-src 'self' 'unsafe-inline'; frame-ancestors 'none'; base-uri 'self'; form-action 'self'"
  }

  pipeline :browser do
    plug :accepts, ["html"]
    plug :fetch_session
    plug :fetch_live_flash
    plug :put_root_layout, html: {AnkusaConsoleWeb.Layouts, :root}
    plug :protect_from_forgery
    plug :put_secure_browser_headers, @browser_headers
  end

  # The probe of the image's healthcheck and of an orchestrator: no session, no
  # CSRF token.
  scope "/", AnkusaConsoleWeb do
    get "/health", HealthController, :index
  end

  scope "/", AnkusaConsoleWeb do
    pipe_through :browser

    live "/", HomeLive
  end
end
