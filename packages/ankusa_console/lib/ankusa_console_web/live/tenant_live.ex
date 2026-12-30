defmodule AnkusaConsoleWeb.TenantLive do
  @moduledoc """
  `/tenants/:tenant`, tenant: not built yet (`AnkusaConsoleWeb.Placeholder`).
  """
  use AnkusaConsoleWeb.Placeholder,
    title: "Tenant",
    sentence:
      "One tenant on every node: its usage, limit, quota, hold share, suspension, routes and sources.",
    current: :tenants
end
