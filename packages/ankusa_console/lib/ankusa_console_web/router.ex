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

  # A signed-in operator (`AnkusaConsoleWeb.Auth`), else a redirect to /sign-in.
  pipeline :require_operator do
    plug AnkusaConsoleWeb.Auth, :require_operator
  end

  # The probe of the image's healthcheck and of an orchestrator: no session, no
  # CSRF token.
  scope "/", AnkusaConsoleWeb do
    get "/health", HealthController, :index
  end

  scope "/", AnkusaConsoleWeb do
    pipe_through :browser

    get "/sign-in", SessionController, :new
    post "/sign-in", SessionController, :create
    delete "/sign-out", SessionController, :delete
  end

  scope "/", AnkusaConsoleWeb do
    pipe_through [:browser, :require_operator]

    # Every page of the console, in one live_session, so moving between them
    # keeps the shell (`AnkusaConsoleWeb.ShellLive`) mounted.
    live_session :console, on_mount: [{AnkusaConsoleWeb.Auth, :require_operator}] do
      live "/", OverviewLive
      live "/nodes/:id", NodeLive
      live "/tenants", TenantsLive
      live "/tenants/:tenant", TenantLive
      live "/routes", RoutesLive
      live "/sources", SourcesLive
      live "/dlq", DlqLive
      live "/replays", ReplaysLive
      live "/quarantine", QuarantineLive
      live "/activity", ActivityLive

      # Every component of `AnkusaConsoleWeb.UI` in every state, in
      # development (and under test) only.
      if Application.compile_env(:ankusa_console, :dev_routes) do
        live "/dev/gallery", GalleryLive
      end
    end
  end
end
