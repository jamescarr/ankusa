defmodule AnkusaConsoleWeb.TenantLive.LimitComponent do
  @moduledoc """
  The limit tab of `AnkusaConsoleWeb.TenantLive`: the tenant's limit, edited,
  reviewed, then written to every node that needs it
  (`AnkusaConsole.Tenants.Limits`).

  Its assigns are the page's: `tenant`, `operator` (the credential every
  request it makes is sent under) and `usage` (the page's last
  `AnkusaConsole.Tenants.Usage` read, `nil` while the first one runs). It reads
  nothing itself until the operator writes: the limit in force is the usage's
  (an override when a node has one), and where a write goes comes from the
  fleet's facts.

  The form holds the limit in force: rate and burst, body bytes, queue caps,
  a quota and a hold. Review shows the change key by key and where it will be
  written; Apply writes it and the result stays on the page, a node's refusal
  in the node's own words under it. Remove override hands every node back to
  its configured limit; on a drifted limit, "Apply node a's limit to all"
  makes the others' the one a node has. When the limit changes on the nodes
  while the operator edits, nothing moves under them: a banner offers to load
  it.
  """
  use AnkusaConsoleWeb, :live_component

  alias AnkusaConsole.Api.Error
  alias AnkusaConsole.Fleet
  alias AnkusaConsole.Fleet.{Facts, Targets, Write}
  alias AnkusaConsole.Tenants.{Limits, Usage}
  alias AnkusaConsoleWeb.TenantLive

  @periods [
    {"No quota", ""},
    {"Per UTC day", "day"},
    {"Per UTC month", "month"},
    {"Until reset (manual)", "manual"}
  ]

  @on_exceed [
    {"Reject: answer 429 (the default)", ""},
    {"Quarantine: hold the hook", "quarantine"}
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

    {:ok, groups} = Fleet.targets(:limits)
    {:ok, socket |> assign(groups: groups, wal_none: wal_none(groups)) |> sync()}
  end

  defp fresh_state(tenant) do
    %{
      seed_tenant: tenant,
      in_force: nil,
      seeded_from: :none,
      params: Limits.params(nil),
      touched: false,
      attempted: false,
      errors: %{},
      step: :form,
      pending: nil,
      result: nil,
      refused: [],
      write_error: nil,
      writing: nil,
      last_write: nil,
      stale: false
    }
  end

  defp wal_none(groups) do
    for %Targets.Group{nodes: nodes} <- groups,
        node <- nodes,
        match?(%{facts: %Facts{wal: :none}}, Fleet.snapshot(node.id)),
        do: node.id
  end

  # The limit in force follows the usage: the form takes it while the operator
  # has not touched it, else a banner says it changed.
  defp sync(%{assigns: %{usage: %Usage{tenant: tenant} = usage, tenant: tenant}} = socket) do
    in_force = Limits.definition(in_force_entry(usage))
    socket = assign(socket, :in_force, in_force)

    cond do
      socket.assigns.seeded_from == in_force -> assign(socket, :stale, false)
      editing?(socket.assigns) -> assign(socket, :stale, true)
      true -> seed(socket)
    end
  end

  defp sync(socket), do: socket

  defp in_force_entry(%Usage{limit: %{values: values}}) do
    entries = Enum.map(values, & &1.value)
    Enum.find(entries, &match?(%{"source" => "override"}, &1)) || List.first(entries)
  end

  defp editing?(assigns),
    do: assigns.touched or assigns.step == :review or assigns.writing != nil

  defp seed(socket) do
    assign(socket,
      params: Limits.params(socket.assigns.in_force),
      seeded_from: socket.assigns.in_force,
      touched: false,
      attempted: false,
      errors: %{},
      stale: false,
      step: :form,
      pending: nil
    )
  end

  # ── events ──────────────────────────────────────────────────────────────────

  @impl true
  def handle_event("change", %{"limit" => params}, socket) do
    params = form_params(params)

    {:noreply,
     assign(socket,
       params: params,
       touched: true,
       errors: errors(params, socket.assigns),
       refused: [],
       write_error: nil
     )}
  end

  def handle_event("review", %{"limit" => params}, socket) do
    params = form_params(params)
    socket = assign(socket, params: params, touched: true, attempted: true)

    case Limits.validate(params) do
      {:ok, limit} -> {:noreply, assign(socket, step: :review, pending: limit, errors: %{})}
      {:error, errors} -> {:noreply, assign(socket, :errors, errors)}
    end
  end

  def handle_event("edit", _params, socket), do: {:noreply, assign(socket, :step, :form)}

  def handle_event("reseed", _params, socket),
    do: {:noreply, socket |> seed() |> assign(refused: [], write_error: nil)}

  def handle_event("apply", _params, %{assigns: %{step: :review, pending: limit}} = socket),
    do: {:noreply, start_write(socket, {:put, limit}, nil)}

  def handle_event("apply", _params, socket), do: {:noreply, socket}
  def handle_event("remove", _params, socket), do: {:noreply, start_write(socket, :delete, nil)}

  def handle_event("apply-from", %{"node" => node_id}, socket),
    do: {:noreply, start_write(socket, {:apply_from, node_id}, nil)}

  def handle_event("retry", %{"nodes" => nodes}, %{assigns: %{last_write: write}} = socket)
      when not is_nil(write),
      do: {:noreply, start_write(socket, write, String.split(nodes, ",", trim: true))}

  def handle_event("retry", _params, socket), do: {:noreply, socket}

  defp errors(params, %{attempted: true}) do
    case Limits.validate(params) do
      {:ok, _limit} -> %{}
      {:error, errors} -> errors
    end
  end

  defp errors(_params, _assigns), do: %{}

  # The form's fields, whatever else the browser sent (`_target`, `_unused_`).
  defp form_params(params) do
    Map.new(Limits.params(nil), fn
      {key, %{} = blank} ->
        section = if is_map(params[key]), do: params[key], else: %{}

        {key,
         Map.new(blank, fn {field, default} -> {field, Map.get(section, field, default)} end)}

      {key, default} ->
        {key, Map.get(params, key, default)}
    end)
  end

  # One write at a time, in a task: the page stays live while the nodes answer.
  defp start_write(%{assigns: %{writing: nil}} = socket, write, only) do
    %{operator: credential, tenant: tenant} = socket.assigns
    opts = if only, do: [only: only], else: []

    run =
      case write do
        {:put, limit} -> fn -> Limits.put(credential, tenant, limit, opts) end
        :delete -> fn -> Limits.delete(credential, tenant, opts) end
        {:apply_from, node_id} -> fn -> Limits.apply_from(credential, tenant, node_id, opts) end
      end

    socket
    |> assign(writing: write, last_write: write, result: nil, refused: [], write_error: nil)
    |> start_async(:write, fn -> {tenant, run.()} end)
  end

  defp start_write(socket, _write, _only), do: socket

  @impl true
  def handle_async(:write, {:ok, {tenant, outcome}}, %{assigns: %{tenant: tenant}} = socket) do
    # The page reads the usage again; a token the fleet no longer accepts ends
    # the session there.
    send(self(), {:changed, :tenant, tenant})
    {:noreply, socket |> assign(:writing, nil) |> written(outcome)}
  end

  # A write of the tenant the page showed before the operator opened another:
  # its state was reset with the tenant.
  def handle_async(:write, {:ok, _other_tenant}, socket), do: {:noreply, socket}

  def handle_async(:write, {:exit, _reason}, %{assigns: %{writing: nil}} = socket),
    do: {:noreply, socket}

  def handle_async(:write, {:exit, _reason}, socket) do
    {:noreply,
     assign(socket,
       writing: nil,
       step: :form,
       write_error: "The console could not make this write."
     )}
  end

  defp written(socket, {:ok, %Write.Result{} = result}), do: written(socket, result)
  defp written(socket, {:error, %Error{} = error}), do: assign(socket, :write_error, error)

  defp written(socket, %Write.Result{outcomes: outcomes} = result) do
    refused =
      outcomes
      |> Enum.filter(&match?(%{result: :failed, error: %Error{code: "invalid_rate_limit"}}, &1))
      |> Enum.group_by(&Error.message(&1.error), & &1.group)
      |> Enum.map(fn {message, groups} -> {groups |> List.flatten() |> Enum.sort(), message} end)
      |> Enum.sort()

    socket = assign(socket, result: result, refused: refused, step: :form)

    # What a node applied is the limit in force now: the form takes the next
    # usage read whatever it holds, and a change seen while the write ran is
    # this write's own.
    if Enum.any?(outcomes, &(&1.result == :applied)),
      do: assign(socket, touched: false, stale: false, seeded_from: :none),
      else: socket
  end

  # ── render ──────────────────────────────────────────────────────────────────

  @impl true
  def render(assigns) do
    assigns =
      assign(assigns,
        overrides: overrides(assigns.usage),
        target_ids: Enum.flat_map(assigns.groups, &Targets.node_ids/1),
        periods: @periods,
        on_exceed: @on_exceed
      )

    ~H"""
    <div id={@id} class="max-w-5xl space-y-5">
      <.skeleton :if={!@usage} id="limit-loading" shape={:kv} rows={4} />

      <.empty :if={@usage && @usage.nodes == []} id="limit-no-nodes">
        No node of this fleet runs the edge role, so no node takes a tenant's limit.
      </.empty>

      <.error
        :if={@usage && @usage.nodes != [] && Usage.answered(@usage) == 0}
        id="limit-error"
        title="This tenant's limit could not be read"
        error={first_error(@usage)}
        retry="refresh"
      />

      <%= if @usage && Usage.answered(@usage) > 0 do %>
        <.partial_banner
          :if={Usage.missing(@usage) != []}
          id="limit-partial"
          answered={Usage.answered(@usage)}
          total={length(@usage.nodes)}
          missing={Usage.missing(@usage)}
        />

        <.write_result
          :if={@result}
          id="limit-result"
          result={@result}
          retry="retry"
          target={@myself}
        />

        <.error
          :if={@write_error}
          id="limit-write-error"
          title="The limit was not written"
          error={@write_error}
        />

        <p :if={@writing} id="limit-writing" role="status" class="text-base-content/70">
          Writing to the nodes…
        </p>

        <div id="limit-in-force" class="flex flex-wrap items-center gap-x-4 gap-y-2">
          <span class="inline-flex items-center gap-2">
            <span class="font-medium">In force</span>
            <.status kind={:convergence} state={@usage.limit.status} />
          </span>
          <.node_chips nodes={sources(@usage)} />
        </div>

        <.drift
          :if={@usage.limit.status == :drifted}
          values={@usage.limit.values}
          writing={@writing}
          myself={@myself}
        />

        <div
          :if={@stale}
          id="limit-stale"
          role="status"
          class="flex flex-wrap items-center gap-3 rounded-box border border-base-300 bg-base-200 px-3 py-2"
        >
          <.icon name="hero-arrow-path" class="size-5 shrink-0 text-info" />
          <p class="flex-1">The limit changed on the nodes since this form was loaded.</p>
          <button type="button" class="btn btn-sm" phx-click="reseed" phx-target={@myself}>
            Load the limit in force
          </button>
        </div>

        <.limit_form
          :if={@step == :form}
          params={@params}
          errors={@errors}
          writing={@writing}
          overrides={@overrides}
          wal_none={@wal_none}
          periods={@periods}
          on_exceed={@on_exceed}
          myself={@myself}
        />

        <%!-- A node's refusal stays under the form, beside what is to fix. --%>
        <.error
          :for={{nodes, message} <- @refused}
          :if={@step == :form}
          id={"limit-refused-#{hd(nodes)}"}
          title={"#{names(nodes)} refused this limit"}
          error={message}
        />

        <section :if={@step == :review} id="limit-review" class="space-y-4">
          <h2 class="text-base font-semibold">Review the limit of {@tenant}</h2>
          <.diff
            id="limit-diff"
            before={@in_force}
            after={@pending}
            before_label="In force"
            after_label="After"
          />
          <p id="limit-where">It will be written {where(@groups)}.</p>
          <p
            :if={quarantine?(@pending) && @wal_none != []}
            id="limit-review-wal"
            class="flex items-center gap-2"
          >
            <.icon name="hero-exclamation-triangle" class="size-5 shrink-0 text-warning" />
            {names(@wal_none)} {if length(@wal_none) == 1, do: "has", else: "have"} no disk queue and will refuse a quota that quarantines.
          </p>
          <div class="flex flex-wrap items-center gap-2">
            <.button
              id="limit-apply"
              variant="primary"
              phx-click="apply"
              phx-target={@myself}
              disabled={@writing != nil or @target_ids == []}
            >
              Apply on {plural(length(@target_ids), "node")}
            </.button>
            <button
              type="button"
              class="btn btn-ghost"
              phx-click="edit"
              phx-target={@myself}
              disabled={@writing != nil}
            >
              Back to the form
            </button>
          </div>
        </section>

        <.confirm
          id="limit-remove"
          title={"Remove #{@tenant}'s override?"}
          verb="Remove override"
          on_confirm="remove"
          target={@myself}
        >
          It is removed on {names(@target_ids)}, which then apply their configured limit to {@tenant}.
        </.confirm>
      <% end %>
    </div>
    """
  end

  attr :values, :list, required: true
  attr :writing, :any, required: true
  attr :myself, :any, required: true

  defp drift(assigns) do
    ~H"""
    <section id="limit-drift" class="space-y-3">
      <p>The nodes do not agree on this limit. Make one of them the limit of all:</p>
      <div class="grid gap-3 md:grid-cols-2">
        <div
          :for={%{value: value, nodes: [first | _] = nodes} <- @values}
          id={"limit-value-#{first}"}
          class="space-y-2 rounded-box border border-base-300 p-3"
        >
          <p class="font-mono text-sm">{Enum.join(nodes, ", ")}</p>
          <.json
            id={"limit-value-json-#{first}"}
            value={Limits.definition(value) || %{}}
            label={TenantLive.source_word(value["source"])}
          />
          <p :if={value["source"] != "override"} class="text-sm text-base-content/70">
            {first} has no override: this removes the override on the other nodes.
          </p>
          <button
            type="button"
            class="btn btn-sm"
            phx-click="apply-from"
            phx-value-node={first}
            phx-target={@myself}
            disabled={@writing != nil}
          >
            Apply node {first}'s limit to all
          </button>
        </div>
      </div>
    </section>
    """
  end

  attr :params, :map, required: true
  attr :errors, :map, required: true
  attr :writing, :any, required: true
  attr :overrides, :list, required: true
  attr :wal_none, :list, required: true
  attr :periods, :list, required: true
  attr :on_exceed, :list, required: true
  attr :myself, :any, required: true

  defp limit_form(assigns) do
    ~H"""
    <.form
      for={to_form(@params, as: :limit)}
      id="limit-form"
      phx-change="change"
      phx-submit="review"
      phx-target={@myself}
      novalidate
      class="space-y-4"
    >
      <%!-- Nothing to edit while a write runs: what the nodes take is the limit in force. --%>
      <fieldset disabled={@writing != nil} class="space-y-4">
        <p class="text-base-content/70">
          An override replaces the configured limit whole: a key left empty is unset, not inherited.
        </p>

        <fieldset class="fieldset rounded-box border border-base-300 px-4 pb-2">
          <legend class="fieldset-legend">Rate</legend>
          <div class="grid gap-x-4 sm:grid-cols-2 lg:grid-cols-3">
            <.number_field path="rate" label="Hooks per second" params={@params} errors={@errors} />
            <.number_field
              path="burst"
              label="Burst (hooks back to back)"
              params={@params}
              errors={@errors}
            />
          </div>
        </fieldset>

        <fieldset class="fieldset rounded-box border border-base-300 px-4 pb-2">
          <legend class="fieldset-legend">Body bytes</legend>
          <div class="grid gap-x-4 sm:grid-cols-2 lg:grid-cols-3">
            <.number_field
              path="bytes_per_second"
              label="Bytes per second"
              params={@params}
              errors={@errors}
              bytes
            />
            <.number_field
              path="burst_bytes"
              label="Burst bytes"
              params={@params}
              errors={@errors}
              bytes
            />
            <.number_field
              path="max_body_bytes"
              label="Largest body"
              params={@params}
              errors={@errors}
              bytes
            />
          </div>
        </fieldset>

        <fieldset class="fieldset rounded-box border border-base-300 px-4 pb-2">
          <legend class="fieldset-legend">Queue caps on each node</legend>
          <div class="grid gap-x-4 sm:grid-cols-2 lg:grid-cols-3">
            <.number_field path="max_queue" label="Hooks" params={@params} errors={@errors} />
            <.number_field
              path="max_queue_bytes"
              label="Bytes"
              params={@params}
              errors={@errors}
              bytes
            />
          </div>
        </fieldset>

        <fieldset class="fieldset rounded-box border border-base-300 px-4 pb-2">
          <legend class="fieldset-legend">Quota</legend>
          <div class="grid gap-x-4 sm:grid-cols-2 lg:grid-cols-3">
            <.input
              type="select"
              id="limit-quota-period"
              name="limit[quota][period]"
              label="Period"
              value={@params["quota"]["period"]}
              options={@periods}
              errors={field_errors(@errors, "quota.period")}
            />
            <.number_field path="quota.hooks" label="Hooks" params={@params} errors={@errors} />
            <.number_field path="quota.bytes" label="Bytes" params={@params} errors={@errors} bytes />
            <div>
              <.input
                type="select"
                id="limit-quota-on_exceed"
                name="limit[quota][on_exceed]"
                label="Past the quota"
                value={@params["quota"]["on_exceed"]}
                options={@on_exceed}
                errors={field_errors(@errors, "quota.on_exceed")}
              />
              <p
                :if={@wal_none != []}
                id="limit-wal-none"
                class="-mt-1 flex items-center gap-1.5 text-sm text-base-content/70"
              >
                <.icon name="hero-exclamation-triangle-micro" class="size-4 shrink-0 text-warning" />
                {names(@wal_none)} {if length(@wal_none) == 1, do: "has", else: "have"} no disk queue and refuse Quarantine.
              </p>
            </div>
            <.number_field
              path="quota.warn_percent"
              label="Warn at (percent, 80 when empty)"
              params={@params}
              errors={@errors}
            />
          </div>
        </fieldset>

        <fieldset class="fieldset rounded-box border border-base-300 px-4 pb-2">
          <legend class="fieldset-legend">Hold</legend>
          <p class="text-sm text-base-content/70">
            The tenant's share of the quarantine pen on each node. A key left empty is the node's.
          </p>
          <div class="grid gap-x-4 sm:grid-cols-2 lg:grid-cols-3">
            <.number_field
              path="hold.max_hooks"
              label="Hooks held at most"
              params={@params}
              errors={@errors}
            />
            <.number_field
              path="hold.max_bytes"
              label="Bytes held at most"
              params={@params}
              errors={@errors}
              bytes
            />
            <.number_field path="hold.days" label="Days kept" params={@params} errors={@errors} />
            <.number_field
              path="hold.rate"
              label="Holds per second"
              params={@params}
              errors={@errors}
            />
            <.number_field
              path="hold.burst"
              label="Holds back to back"
              params={@params}
              errors={@errors}
            />
          </div>
        </fieldset>

        <div class="flex flex-wrap items-center gap-2">
          <.button id="limit-review-button" variant="primary" disabled={@writing != nil}>
            Review
          </.button>
          <button
            :if={@overrides != []}
            id="limit-remove-button"
            type="button"
            class="btn btn-ghost"
            phx-click={open_confirm("limit-remove")}
            disabled={@writing != nil}
          >
            Remove override
          </button>
        </div>
      </fieldset>
    </.form>
    """
  end

  attr :path, :string, required: true
  attr :label, :string, required: true
  attr :params, :map, required: true
  attr :errors, :map, required: true
  attr :bytes, :boolean, default: false

  # One number of the form: its field, its errors, and for a size, the size in
  # binary units under it.
  defp number_field(assigns) do
    keys = String.split(assigns.path, ".")
    value = get_in(assigns.params, keys)

    assigns =
      assign(assigns,
        id: "limit-" <> Enum.join(keys, "-"),
        name: "limit" <> Enum.map_join(keys, &"[#{&1}]"),
        value: value,
        size: if(assigns.bytes, do: size(value))
      )

    ~H"""
    <div>
      <.input
        type="text"
        inputmode="decimal"
        autocomplete="off"
        id={@id}
        name={@name}
        label={@label}
        value={@value}
        errors={field_errors(@errors, @path)}
      />
      <p :if={@size} class="-mt-1 font-mono text-xs text-base-content/70">{@size}</p>
    </div>
    """
  end

  defp size(value) when is_binary(value) do
    case Integer.parse(String.trim(value)) do
      {n, ""} when n >= 1024 -> UI.bytes(n)
      _ -> nil
    end
  end

  defp size(_value), do: nil

  defp field_errors(errors, path) do
    case Map.fetch(errors, path) do
      {:ok, message} -> [message]
      :error -> []
    end
  end

  defp overrides(%Usage{nodes: nodes}),
    do: for({id, {:ok, %{"limit" => %{"source" => "override"}}}} <- nodes, do: id)

  defp overrides(nil), do: []

  defp sources(%Usage{nodes: nodes}) do
    for {id, answer} <- nodes do
      case answer do
        {:ok, %{"limit" => %{"source" => source}}} -> {id, TenantLive.source_word(source)}
        _error -> {id, {:node, :unreachable}}
      end
    end
  end

  defp first_error(%Usage{nodes: nodes}),
    do: hd(for({_id, {:error, error}} <- nodes, do: error))

  defp quarantine?(%{"quota" => %{"on_exceed" => "quarantine"}}), do: true
  defp quarantine?(_limit), do: false

  # Where a write of the limit goes, in words: one write per node, or once
  # through a shared store.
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
