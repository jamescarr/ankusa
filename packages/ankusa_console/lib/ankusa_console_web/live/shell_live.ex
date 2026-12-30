defmodule AnkusaConsoleWeb.ShellLive do
  @moduledoc """
  The live part of the shell, at the foot of the rail on every page
  (`AnkusaConsoleWeb.Layouts.app/1` renders it with `sticky: true`, so it stays
  mounted while the operator moves between pages):

    * the fleet's status dot with "n of m nodes" healthy, from
      `AnkusaConsole.Fleet.statuses/0`, read again on every `"fleet"` message;
    * the theme toggle;
    * the operator, as the token's fingerprint, and Sign out;
    * the alerts (`"alerts"`), the newest five, each dismissible and linking to
      its subject;
    * the command palette and the list of keys (`Layouts.command_palette/1`,
      `Layouts.shortcuts/1`), whose hook owns the keys of every page; the
      palette's nodes are read again when the fleet's membership changes.

  It reads the operator from the session itself: a nested LiveView does not
  run the `live_session`'s `on_mount`. With no operator it shows nothing and
  subscribes to nothing.
  """
  use AnkusaConsoleWeb, :live_view

  alias AnkusaConsole.{Alerts, Fleet}

  @max_alerts 5
  @subject ~r/\A[A-Za-z0-9_-]{1,64}\z/

  @impl true
  def mount(_params, session, socket) do
    operator = AnkusaConsoleWeb.Auth.operator(session["session_id"])

    if operator && connected?(socket) do
      :ok = Fleet.subscribe()
      :ok = Alerts.subscribe()
    end

    {:ok,
     socket
     |> assign(operator: operator, alerts: [])
     |> assign_fleet()
     |> assign_nodes(), layout: false}
  end

  @impl true
  def handle_info({:fleet, :node, _id}, socket), do: {:noreply, assign_fleet(socket)}

  def handle_info({:fleet, :nodes}, socket),
    do: {:noreply, socket |> assign_fleet() |> assign_nodes()}

  def handle_info({:alert, alert}, socket) do
    shown = shown(alert)
    rest = Enum.reject(socket.assigns.alerts, &(&1.key == shown.key))
    {:noreply, assign(socket, :alerts, Enum.take([shown | rest], @max_alerts))}
  end

  @impl true
  def handle_event("dismiss", %{"key" => key}, socket) do
    {:noreply, assign(socket, :alerts, Enum.reject(socket.assigns.alerts, &(&1.key == key)))}
  end

  @doc """
  The fleet's dot from its nodes' statuses: how many are healthy, how many
  there are, and the color of the worst status among them (`"error"` for
  unreachable, unauthorized or not ready; `"warning"` for degraded; `"info"`
  for draining; `"neutral"` while one is connecting or there is no node;
  `"success"` when every node is healthy).
  """
  @spec fleet_summary(%{String.t() => atom()}) :: %{
          healthy: non_neg_integer(),
          total: non_neg_integer(),
          level: String.t()
        }
  def fleet_summary(statuses) do
    values = Map.values(statuses)
    %{healthy: Enum.count(values, &(&1 == :healthy)), total: length(values), level: level(values)}
  end

  defp level([]), do: "neutral"

  defp level(values) do
    cond do
      Enum.any?(values, &(&1 in [:unreachable, :unauthorized, :not_ready])) -> "error"
      :degraded in values -> "warning"
      :draining in values -> "info"
      :connecting in values -> "neutral"
      true -> "success"
    end
  end

  defp assign_fleet(%{assigns: %{operator: nil}} = socket), do: assign(socket, :fleet, nil)
  defp assign_fleet(socket), do: assign(socket, :fleet, fleet_summary(Fleet.statuses()))

  # The palette's nodes: the ids of `Fleet.nodes/0` (at most 50, one ETS read).
  defp assign_nodes(%{assigns: %{operator: nil}} = socket), do: assign(socket, :nodes, [])
  defp assign_nodes(socket), do: assign(socket, :nodes, Enum.map(Fleet.nodes(), & &1.id))

  # What an alert shows: its sentence, the level of its icon, and the page of
  # its subject when it names one the console can open.
  defp shown(%{type: type, subject: subject, time: time} = alert) do
    node_id = Map.get(alert, :node_id)
    {sentence, level, icon} = words(type, subject, node_id)

    %{
      key: Integer.to_string(:erlang.phash2({type, subject, time})),
      sentence: sentence,
      level: level,
      icon: icon,
      time: time,
      link: link(type, subject, node_id)
    }
  end

  defp words("io.ankusa.instance.restored", _subject, node_id),
    do: {"#{node_id || "A node"} was restored from a backup", "info", "hero-information-circle"}

  defp words(type, subject, node_id) do
    {what, level, icon} = tenant_words(type)
    {"#{subject || "A tenant"} #{what}#{on(node_id)}", level, icon}
  end

  defp tenant_words("io.ankusa.tenant.suspended"),
    do: {"was suspended", "error", "hero-no-symbol"}

  defp tenant_words("io.ankusa.tenant.resumed"),
    do: {"was resumed", "success", "hero-check-circle"}

  defp tenant_words("io.ankusa.tenant.quota_warning"),
    do: {"is near its quota", "warning", "hero-exclamation-triangle"}

  defp tenant_words("io.ankusa.tenant.quota_exceeded"),
    do: {"is over its quota", "error", "hero-exclamation-circle"}

  defp tenant_words("io.ankusa.tenant.hold_full"),
    do: {"has a full hold share", "warning", "hero-exclamation-triangle"}

  defp on(nil), do: ""
  defp on(node_id), do: " on #{node_id}"

  defp link("io.ankusa.instance.restored", _subject, node_id) when is_binary(node_id),
    do: {"Open #{node_id}", ~p"/nodes/#{node_id}"}

  defp link("io.ankusa.instance.restored", _subject, _node_id), do: nil

  defp link(_type, subject, _node_id) when is_binary(subject) do
    if Regex.match?(@subject, subject), do: {"Open #{subject}", ~p"/tenants/#{subject}"}
  end

  defp link(_type, _subject, _node_id), do: nil

  @impl true
  def render(assigns) do
    ~H"""
    <div :if={@operator} class="mt-auto flex flex-col gap-2 border-t border-base-300 p-2">
      <.link
        id="fleet-status"
        navigate={~p"/"}
        data-level={@fleet.level}
        title={"#{@fleet.healthy} of #{@fleet.total} nodes healthy"}
        class="flex h-8 items-center gap-2 rounded-field px-2 transition-colors duration-150 hover:bg-base-content/5 rail-collapsed:justify-center rail-collapsed:px-0"
      >
        <span aria-hidden="true" class={["status", status_color(@fleet.level)]} />
        <span class="rail-collapsed:sr-only">
          {@fleet.healthy} of {@fleet.total} nodes<span class="sr-only"> healthy</span>
        </span>
      </.link>

      <div class="px-1 rail-collapsed:flex rail-collapsed:justify-center rail-collapsed:px-0">
        <Layouts.theme_toggle />
      </div>

      <div
        :if={@operator.kind == :operator}
        id="operator"
        class="flex items-center justify-between gap-2 px-2 text-xs text-base-content/70 rail-collapsed:flex-col rail-collapsed:px-0"
      >
        <span class="flex min-w-0 items-center gap-1.5" title="The fingerprint of your token">
          <.icon name="hero-key-micro" class="size-3.5 shrink-0" />
          <span class="truncate font-mono rail-collapsed:sr-only">{@operator.fingerprint}</span>
        </span>
        <.link
          href={~p"/sign-out"}
          method="delete"
          title="Sign out"
          class="flex shrink-0 items-center gap-1 rounded-field px-1 py-0.5 hover:bg-base-content/5 hover:text-base-content"
        >
          <.icon name="hero-arrow-right-start-on-rectangle-micro" class="size-3.5" />
          <span class="rail-collapsed:sr-only">Sign out</span>
        </.link>
      </div>
    </div>

    <div
      :if={@operator}
      id="alerts"
      aria-live="polite"
      aria-label="Alerts"
      class="pointer-events-none fixed right-4 bottom-4 z-40 flex w-80 flex-col-reverse gap-2"
    >
      <div
        :for={alert <- @alerts}
        id={"alert-#{alert.key}"}
        data-level={alert.level}
        class="pointer-events-auto flex items-start gap-3 rounded-box border border-base-300 bg-base-100 p-3"
      >
        <.icon name={alert.icon} class={["mt-0.5 size-5 shrink-0", icon_color(alert.level)]} />
        <div class="min-w-0 flex-1 space-y-1">
          <p title={alert.time}>{alert.sentence}</p>
          <.link
            :if={alert.link}
            navigate={elem(alert.link, 1)}
            class="link link-hover text-sm text-base-content/70"
          >
            {elem(alert.link, 0)}
          </.link>
        </div>
        <button
          type="button"
          phx-click="dismiss"
          phx-value-key={alert.key}
          aria-label="Dismiss"
          title="Dismiss"
          class="shrink-0 cursor-pointer rounded-field p-0.5 text-base-content/70 hover:bg-base-content/5 hover:text-base-content"
        >
          <.icon name="hero-x-mark-micro" class="size-4" />
        </button>
      </div>
    </div>

    <Layouts.command_palette
      :if={@operator}
      nodes={@nodes}
      sign_out={@operator.kind == :operator}
    />
    <Layouts.shortcuts :if={@operator} />
    """
  end

  defp status_color("error"), do: "status-error"
  defp status_color("warning"), do: "status-warning"
  defp status_color("info"), do: "status-info"
  defp status_color("success"), do: "status-success"
  defp status_color(_neutral), do: "status-neutral"

  defp icon_color("error"), do: "text-error"
  defp icon_color("warning"), do: "text-warning"
  defp icon_color("info"), do: "text-info"
  defp icon_color(_success), do: "text-success"
end
