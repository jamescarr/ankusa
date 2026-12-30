defmodule AnkusaConsoleWeb.TenantLive.SuspensionComponent do
  @moduledoc """
  The suspension tab of `AnkusaConsoleWeb.TenantLive`: the tenant's
  suspension on every node, set and lifted on every node that needs it, and
  its quota count reset on every edge node (`AnkusaConsole.Tenants.Suspension`).

  Its assigns are the page's: `tenant`, `operator` (the credential every
  request it makes is sent under) and `usage` (the page's last
  `AnkusaConsole.Tenants.Usage` read, `nil` while the first one runs). It reads
  nothing itself until the operator writes: the suspension in force and the
  quota counts are the usage's, and where a write goes comes from the fleet's
  facts.

  The form holds the mode (`reject`: every hook `403`; `quarantine`: verified
  hooks held, which a node without a disk queue refuses, so that choice names
  those nodes) and an optional reason. "Suspend <tenant>" asks first, naming
  the nodes it writes to; "Resume <tenant>" lifts it, and the held hooks stay
  held until released; "Reset quota" asks first, and its result says what each
  node's count was. Every result stays on the page, with Retry on the nodes
  that failed.
  """
  use AnkusaConsoleWeb, :live_component

  alias AnkusaConsole.Api.Error
  alias AnkusaConsole.Fleet
  alias AnkusaConsole.Fleet.{Facts, Targets, Write}
  alias AnkusaConsole.Tenants.{Suspension, Usage}

  @blank %{"mode" => "reject", "reason" => ""}

  @mode_words [
    {"reject", "Reject", "Every hook the tenant sends is answered 403."},
    {"quarantine", "Quarantine",
     "A hook that verified is held in the tenant's share of the pen and answered 202."}
  ]

  @impl true
  def mount(socket), do: {:ok, assign(socket, fresh_state(nil))}

  @impl true
  def update(assigns, socket) do
    socket = assign(socket, assigns)

    socket =
      if socket.assigns.seed_tenant != socket.assigns.tenant,
        do: assign(socket, fresh_state(socket.assigns.tenant)),
        else: socket

    {:ok, groups} = Fleet.targets(:suspension)
    {:ok, quota_groups} = Fleet.targets(:quota)

    {:ok,
     socket
     |> assign(groups: groups, quota_groups: quota_groups, wal_none: wal_none(groups))
     |> sync()}
  end

  defp fresh_state(tenant) do
    %{
      seed_tenant: tenant,
      params: @blank,
      touched: false,
      errors: %{},
      writing: nil,
      last_write: nil,
      result: nil,
      previous: [],
      write_error: nil
    }
  end

  defp wal_none(groups) do
    for %Targets.Group{nodes: nodes} <- groups,
        node <- nodes,
        match?(%{facts: %Facts{wal: :none}}, Fleet.snapshot(node.id)),
        do: node.id
  end

  # While the operator has not touched the form it holds the suspension in
  # force: what a node that answered has, else reject and no reason.
  defp sync(
         %{assigns: %{touched: false, usage: %Usage{tenant: tenant} = usage, tenant: tenant}} =
           socket
       ) do
    params =
      case in_force(usage) do
        %{"mode" => mode} = suspension ->
          %{"mode" => mode, "reason" => suspension["reason"] || ""}

        nil ->
          @blank
      end

    assign(socket, params: params, errors: %{})
  end

  defp sync(socket), do: socket

  defp in_force(%Usage{nodes: nodes}) do
    Enum.find_value(nodes, fn
      {_id, {:ok, %{"suspension" => %{"mode" => _} = suspension}}} -> suspension
      _other -> nil
    end)
  end

  # ── events ──────────────────────────────────────────────────────────────────

  @impl true
  def handle_event("change", %{"suspension" => params}, socket) do
    params = %{
      "mode" => Map.get(params, "mode", socket.assigns.params["mode"]),
      "reason" => Map.get(params, "reason", socket.assigns.params["reason"])
    }

    {:noreply, assign(socket, params: params, touched: true, errors: errors(params))}
  end

  def handle_event("suspend", _params, socket) do
    case Suspension.validate(socket.assigns.params) do
      {:ok, %{mode: mode, reason: reason}} ->
        {:noreply, start_write(socket, {:suspend, mode, reason}, nil)}

      {:error, errors} ->
        {:noreply, assign(socket, :errors, errors)}
    end
  end

  def handle_event("resume", _params, socket), do: {:noreply, start_write(socket, :resume, nil)}

  def handle_event("reset-quota", _params, socket),
    do: {:noreply, start_write(socket, :reset_quota, nil)}

  def handle_event("retry", %{"nodes" => nodes}, %{assigns: %{last_write: write}} = socket)
      when not is_nil(write),
      do: {:noreply, start_write(socket, write, String.split(nodes, ",", trim: true))}

  def handle_event("retry", _params, socket), do: {:noreply, socket}

  defp errors(params) do
    case Suspension.validate(params) do
      {:ok, _suspension} -> %{}
      {:error, errors} -> errors
    end
  end

  # One write at a time, in a task: the page stays live while the nodes answer.
  defp start_write(%{assigns: %{writing: nil}} = socket, write, only) do
    %{operator: credential, tenant: tenant} = socket.assigns
    opts = if only, do: [only: only], else: []

    run =
      case write do
        {:suspend, mode, reason} ->
          fn -> Suspension.suspend(credential, tenant, mode, reason, opts) end

        :resume ->
          fn -> Suspension.resume(credential, tenant, opts) end

        :reset_quota ->
          fn -> Suspension.reset_quota(credential, tenant, opts) end
      end

    # What a reset cleared is the page's only record of it: a retry of the
    # nodes that failed keeps the counts the others answered.
    previous = if only && write == :reset_quota, do: socket.assigns.previous, else: []

    socket
    |> assign(
      writing: write,
      last_write: write,
      result: nil,
      write_error: nil,
      previous: previous
    )
    |> start_async(:write, fn -> {tenant, run.()} end)
  end

  defp start_write(socket, _write, _only), do: socket

  @impl true
  def handle_async(
        :write,
        {:ok, {tenant, %Write.Result{} = result}},
        %{assigns: %{tenant: tenant}} = socket
      ) do
    # The page reads the usage again; a token the fleet no longer accepts ends
    # the session there.
    send(self(), {:changed, :tenant, tenant})

    socket =
      assign(socket,
        writing: nil,
        result: result,
        previous: previous(socket.assigns.last_write, socket.assigns.previous, result)
      )

    # What a node applied is in force now: the form takes the next read.
    if Enum.any?(result.outcomes, &(&1.result == :applied)),
      do: {:noreply, assign(socket, :touched, false)},
      else: {:noreply, socket}
  end

  # A write of the tenant the page showed before the operator opened another:
  # its state was reset with the tenant.
  def handle_async(:write, {:ok, _other_tenant}, socket), do: {:noreply, socket}

  def handle_async(:write, {:exit, _reason}, %{assigns: %{writing: nil}} = socket),
    do: {:noreply, socket}

  def handle_async(:write, {:exit, _reason}, socket) do
    {:noreply,
     assign(socket, writing: nil, write_error: "The console could not make this write.")}
  end

  # ── render ──────────────────────────────────────────────────────────────────

  @impl true
  def render(assigns) do
    assigns =
      assign(assigns,
        target_ids: Enum.flat_map(assigns.groups, &Targets.node_ids/1),
        quota_ids: Enum.flat_map(assigns.quota_groups, &Targets.node_ids/1)
      )

    ~H"""
    <div id={@id} class="max-w-5xl space-y-5">
      <.skeleton :if={!@usage} id="suspension-loading" shape={:kv} rows={4} />

      <.empty :if={@usage && @usage.nodes == []} id="suspension-no-nodes">
        No node of this fleet runs the edge role, so no node takes a tenant's suspension.
      </.empty>

      <.error
        :if={@usage && @usage.nodes != [] && Usage.answered(@usage) == 0}
        id="suspension-error"
        title="This tenant's suspension could not be read"
        error={first_error(@usage)}
        retry="refresh"
      />

      <%= if @usage && Usage.answered(@usage) > 0 do %>
        <.partial_banner
          :if={Usage.missing(@usage) != []}
          id="suspension-partial"
          answered={Usage.answered(@usage)}
          total={length(@usage.nodes)}
          missing={Usage.missing(@usage)}
        />

        <.write_result
          :if={@result}
          id="suspension-result"
          result={@result}
          retry="retry"
          target={@myself}
        />

        <ul
          :if={@previous != []}
          id="quota-reset-previous"
          aria-label="What each node's count was"
          class="space-y-1"
        >
          <li :for={{id, %{hooks: hooks, bytes: bytes}} <- @previous} data-node={id}>
            <span class="font-mono">{id}</span>
            cleared <span class="font-mono">{UI.number(hooks)}</span>
            {if hooks == 1, do: "hook", else: "hooks"},
            <span class="font-mono">{UI.bytes(bytes)}</span>
          </li>
        </ul>

        <.error
          :if={@write_error}
          id="suspension-write-error"
          title="Nothing was written"
          error={@write_error}
        />

        <p :if={@writing} id="suspension-writing" role="status" class="text-base-content/70">
          Writing to the nodes…
        </p>

        <section id="suspension-in-force" class="space-y-3">
          <h2 class="inline-flex items-center gap-2 text-base font-semibold">
            In force <.status kind={:convergence} state={@usage.suspension.status} />
          </h2>
          <p :if={@usage.suspension.status == :drifted} class="text-base-content/70">
            The nodes do not agree on this suspension. Suspend or Resume writes to every node.
          </p>
          <.data_table
            id="suspension-nodes"
            rows={@usage.nodes}
            row_id={&"suspension-node-#{elem(&1, 0)}"}
          >
            <:col :let={{id, _answer}} label="Node">
              <.link navigate={~p"/nodes/#{id}"} class="link link-hover font-mono">{id}</.link>
            </:col>
            <:col :let={{_id, answer}} label="State">
              <%= case answer do %>
                <% {:ok, %{"suspension" => %{"mode" => mode}}} -> %>
                  <.status kind={:tenant} state={{:suspended, mode}} />
                <% {:ok, _body} -> %>
                  <.status kind={:tenant} state={:active} />
                <% {:error, error} -> %>
                  <span class="inline-flex items-center gap-1.5">
                    <.icon name="hero-exclamation-circle-micro" class="size-4 text-error" />
                    {Error.message(error)}
                  </span>
              <% end %>
            </:col>
            <:col :let={{_id, answer}} label="Reason">
              {reason(answer)}
            </:col>
            <:col :let={{id, answer}} label="Since">
              <.relative_time
                :if={since(answer)}
                id={"suspension-node-#{id}-since"}
                at={since(answer)}
              />
              <span :if={!since(answer)} class="text-base-content/70">—</span>
            </:col>
          </.data_table>
        </section>

        <%!-- After a resume the note stays: what was held is still held. --%>
        <section
          :if={resumable?(@usage) or @last_write == :resume}
          id="suspension-resume"
          class="space-y-2"
        >
          <button
            :if={resumable?(@usage)}
            id="suspension-resume-button"
            type="button"
            class="btn"
            phx-click="resume"
            phx-target={@myself}
            disabled={@writing != nil or @target_ids == []}
          >
            Resume {@tenant}
          </button>
          <p class="text-sm text-base-content/70">
            Held hooks stay held until released.
            <.link
              id="suspension-held-link"
              navigate={~p"/quarantine?class=policy&tenant=#{@tenant}&reason=suspended"}
              class="link"
            >
              Open the hooks held while suspended
            </.link>
          </p>
        </section>

        <.suspension_form
          tenant={@tenant}
          params={@params}
          errors={@errors}
          writing={@writing}
          wal_none={@wal_none}
          suspended={Usage.state(@usage) != :active}
          can_write={@target_ids != []}
          myself={@myself}
        />

        <.confirm
          id="suspension-confirm"
          title={"Suspend #{@tenant}?"}
          verb={"Suspend #{@tenant}"}
          on_confirm="suspend"
          target={@myself}
        >
          {mode_sentence(@params["mode"])} It is written {where(@groups)}.
          <span :if={@params["mode"] == "quarantine" && @wal_none != []}>
            {names(@wal_none)} {if length(@wal_none) == 1, do: "has", else: "have"} no disk queue and will refuse it.
          </span>
        </.confirm>

        <section id="quota-reset" class="space-y-3">
          <h2 class="text-base font-semibold">Quota</h2>
          <.node_chips nodes={quotas(@usage)} />
          <button
            id="quota-reset-button"
            type="button"
            class="btn"
            phx-click={open_confirm("quota-reset-confirm")}
            disabled={@writing != nil or @quota_ids == []}
          >
            Reset quota
          </button>
        </section>

        <.confirm
          id="quota-reset-confirm"
          title={"Reset #{@tenant}'s quota count?"}
          verb="Reset quota"
          on_confirm="reset-quota"
          target={@myself}
        >
          The count of the quota's current window is cleared on {names(@quota_ids)}, and each answers what its count was. The tenant's next hook begins a new count.
        </.confirm>
      <% end %>
    </div>
    """
  end

  @doc """
  The suspension form: the mode, each with what it does (Quarantine naming
  the nodes without a disk queue, which refuse it), an optional reason, and
  "Suspend <tenant>", which opens the confirmation.
  """
  attr :tenant, :string, required: true
  attr :params, :map, required: true
  attr :errors, :map, default: %{}
  attr :writing, :any, default: nil
  attr :wal_none, :list, default: []
  attr :suspended, :boolean, default: false
  attr :can_write, :boolean, default: true
  attr :myself, :any, default: nil

  def suspension_form(assigns) do
    assigns = assign(assigns, :modes, @mode_words)

    ~H"""
    <.form
      for={to_form(@params, as: :suspension)}
      id="suspension-form"
      phx-change="change"
      phx-submit="change"
      phx-target={@myself}
      novalidate
      class="space-y-4"
    >
      <fieldset disabled={@writing != nil} class="space-y-4">
        <fieldset class="fieldset rounded-box border border-base-300 px-4 pb-3">
          <legend class="fieldset-legend">Suspend</legend>
          <p :if={@suspended} class="text-sm text-base-content/70">
            {@tenant} is suspended: suspending again changes the mode or reason, and keeps since.
          </p>
          <div class="space-y-2">
            <label
              :for={{mode, word, sentence} <- @modes}
              for={"suspension-mode-#{mode}"}
              class="flex cursor-pointer items-start gap-3"
            >
              <input
                type="radio"
                id={"suspension-mode-#{mode}"}
                name="suspension[mode]"
                value={mode}
                checked={@params["mode"] == mode}
                class="radio radio-sm mt-0.5"
              />
              <span class="flex flex-col">
                <span class="font-medium">{word}</span>
                <span class="text-sm text-base-content/70">{sentence}</span>
                <span
                  :if={mode == "quarantine" && @wal_none != []}
                  id="suspension-wal-none"
                  class="mt-0.5 inline-flex items-center gap-1.5 text-sm text-base-content/70"
                >
                  <.icon
                    name="hero-exclamation-triangle-micro"
                    class="size-4 shrink-0 text-warning"
                  />
                  {names(@wal_none)} {if length(@wal_none) == 1,
                    do: "has no disk queue and refuses",
                    else: "have no disk queue and refuse"} Quarantine.
                </span>
              </span>
            </label>
          </div>
          <p :if={@errors["mode"]} class="mt-1.5 flex items-center gap-2 text-sm">
            <.icon name="hero-exclamation-circle" class="size-5 shrink-0 text-error" />
            {@errors["mode"]}
          </p>
          <div class="mt-2 max-w-xl">
            <.input
              type="text"
              id="suspension-reason"
              name="suspension[reason]"
              label="Reason (optional, at most 256 bytes)"
              value={@params["reason"]}
              autocomplete="off"
              errors={List.wrap(@errors["reason"])}
            />
          </div>
        </fieldset>

        <button
          id="suspension-suspend-button"
          type="button"
          class="btn"
          phx-click={open_confirm("suspension-confirm")}
          disabled={@writing != nil or @errors != %{} or not @can_write}
        >
          Suspend {@tenant}
        </button>
      </fieldset>
    </.form>
    """
  end

  defp mode_sentence(mode) do
    case List.keyfind(@mode_words, mode, 0) do
      {_mode, _word, sentence} -> sentence
      nil -> ""
    end
  end

  # The counts a reset answered, by node: a retry's answers replace those of
  # the same nodes and keep the others'.
  defp previous(:reset_quota, kept, %Write.Result{} = result) do
    answered = Suspension.previous(result)

    kept
    |> Enum.reject(fn {id, _count} -> List.keymember?(answered, id, 0) end)
    |> Enum.concat(answered)
    |> Enum.sort_by(&elem(&1, 0))
  end

  defp previous(_write, _kept, _result), do: []

  defp first_error(%Usage{nodes: nodes}),
    do: hd(for({_id, {:error, error}} <- nodes, do: error))

  # Resume is offered while a node that answered has the tenant suspended, or
  # a node did not answer and may.
  defp resumable?(%Usage{} = usage),
    do: Usage.state(usage) != :active or Usage.missing(usage) != []

  defp reason({:ok, %{"suspension" => %{"reason" => reason}}}) when is_binary(reason), do: reason
  defp reason(_answer), do: "—"

  defp since({:ok, %{"suspension" => %{"since" => since}}}) when is_binary(since), do: since
  defp since(_answer), do: nil

  defp quotas(%Usage{nodes: nodes}) do
    for {id, answer} <- nodes do
      case answer do
        {:ok, %{"quota" => %{} = quota}} -> {id, quota_words(quota)}
        {:ok, _body} -> {id, "No quota"}
        {:error, _error} -> {id, {:node, :unreachable}}
      end
    end
  end

  defp quota_words(quota) do
    hooks =
      with %{"used" => used, "limit" => limit} <- quota["hooks"],
           do: "#{UI.number(used)} of #{UI.number(limit)} hooks"

    bytes =
      with %{"used" => used, "limit" => limit} <- quota["bytes"],
           do: "#{UI.bytes(used)} of #{UI.bytes(limit)}"

    [hooks, bytes] |> Enum.filter(&is_binary/1) |> Enum.join(", ")
  end

  # Where a write of the suspension goes, in words: one write per node, or
  # once through a shared store.
  defp where([]), do: "to no node: no node of this fleet runs the edge role"

  defp where([%Targets.Group{nodes: [_, _ | _]} = group]),
    do: "once, shared through the fleet's store (#{names(Targets.node_ids(group))})"

  defp where(groups) do
    if Enum.all?(groups, &match?(%Targets.Group{nodes: [_]}, &1)) do
      ids = Enum.flat_map(groups, &Targets.node_ids/1)
      "on #{plural(length(ids), "node")}: #{names(ids)}"
    else
      "#{length(groups)} times: " <> Enum.map_join(groups, "; ", &group_words/1)
    end
  end

  defp group_words(%Targets.Group{nodes: [node]}), do: "on #{node.id}"

  defp group_words(group),
    do: "once for #{names(Targets.node_ids(group))}, through their shared store"

  defp plural(1, noun), do: "1 #{noun}"
  defp plural(n, noun), do: "#{n} #{noun}s"

  defp names([]), do: "no node"
  defp names([one]), do: one
  defp names(ids), do: Enum.join(Enum.drop(ids, -1), ", ") <> " and " <> List.last(ids)
end
