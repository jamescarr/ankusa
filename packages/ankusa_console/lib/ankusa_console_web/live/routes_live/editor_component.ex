defmodule AnkusaConsoleWeb.RoutesLive.EditorComponent do
  @moduledoc """
  The route editor in the panel of `AnkusaConsoleWeb.RoutesLive`, opened by
  `?route=<id>&edit=1` and `?new=1`: the form of a route, then its review.

  The form holds the route's id (fixed once created; empty for a generated
  one), its tenant, source id, path, methods, whether it is enabled, its own
  IP rules as rows of action and network, and its metadata as JSON. A new
  route takes `tenant`, `source_id` and `path` from the address. The form is
  checked by `AnkusaConsole.Routes.Changes.validate/1` before anything is
  sent; a new route's typed id is checked against the nodes, because a `PUT`
  under an id a node has would replace that route.

  Review shows the change key by key, where it will be written, and on nodes
  that keep routes in memory, that they forget it when they restart. Apply
  asks the page to write it (`{:route_put, id, definition}`): the page runs
  every route write and keeps its result, which outlives this form. A node's
  refusal comes back beside the field it names, in the node's words; a
  `duplicate_route` names the route that holds the path, as a link.

  Assigns: `operator` (the credential the id check is sent under), `route`
  (the route's `AnkusaConsole.Routes.get/3` detail when it edits one, `nil`
  for a new route), `prefill` (`"tenant"`, `"source_id"` and `"path"` from the
  address), `close` (where Cancel goes), `storage` (where the edge nodes keep
  their routes, `AnkusaConsole.Routes.storage/1`), `write` (the page's write
  of this panel, or `nil`) and `running` (whether the page runs a write, of
  this route or another: it runs one at a time).
  """
  use AnkusaConsoleWeb, :live_component

  alias AnkusaConsole.Api.Error
  alias AnkusaConsole.{Fleet, Routes}
  alias AnkusaConsole.Fleet.Targets
  alias AnkusaConsole.Routes.Changes
  alias AnkusaConsoleWeb.Auth

  @fields ~w(id tenant_id source_id path methods enabled ip_rules metadata)

  @impl true
  def mount(socket) do
    {:ok,
     assign(socket,
       seed_key: nil,
       params: Changes.params(nil),
       in_force: nil,
       seeded_from: nil,
       touched: false,
       attempted: false,
       errors: %{},
       step: :form,
       pending: nil,
       checking: nil,
       taken: nil,
       stale: false,
       seen: nil,
       dismissed: nil
     )}
  end

  @impl true
  def update(assigns, socket) do
    socket = assign(socket, assigns)
    route = socket.assigns.route

    key =
      if route,
        do: {:edit, route.id},
        else: {:new, Map.take(socket.assigns.prefill, ~w(tenant source_id path))}

    socket = if key != socket.assigns.seed_key, do: seed(socket, key), else: sync(socket)

    groups =
      case Fleet.targets(:routes) do
        {:ok, groups} -> groups
        {:error, _reason} -> []
      end

    {:ok, socket |> assign(:groups, groups) |> written()}
  end

  defp seed(socket, key) do
    route = socket.assigns.route
    in_force = route && Routes.definition(route.route)

    assign(socket,
      seed_key: key,
      params: Changes.params(route && route.route, socket.assigns.prefill),
      in_force: in_force,
      seeded_from: in_force,
      touched: false,
      attempted: false,
      errors: %{},
      step: :form,
      pending: nil,
      checking: nil,
      taken: nil,
      stale: false,
      # The nodes' refusals of an earlier attempt are not this form's.
      dismissed: result_id(socket.assigns.write)
    )
  end

  # An edited route follows the nodes while the operator has not touched the
  # form; else a banner says it changed.
  defp sync(%{assigns: %{route: %{route: %{} = held}}} = socket) do
    in_force = Routes.definition(held)
    socket = assign(socket, :in_force, in_force)

    cond do
      socket.assigns.seeded_from == in_force -> assign(socket, :stale, false)
      editing?(socket.assigns) -> assign(socket, :stale, true)
      true -> seed(socket, socket.assigns.seed_key)
    end
  end

  defp sync(socket), do: socket

  defp editing?(assigns),
    do: assigns.touched or assigns.step == :review or assigns.running

  # A put's result that arrived: back to the form, where the nodes' refusals
  # are shown. When a node applied it the page moves to the route itself.
  defp written(%{assigns: %{write: %{action: {:put, _}, result: %{request_id: id}}}} = socket)
       when id != socket.assigns.seen,
       do: assign(socket, step: :form, seen: id)

  defp written(socket), do: socket

  # ── events ──────────────────────────────────────────────────────────────────

  @impl true
  def handle_event("change", %{"route" => params}, socket) do
    params = form_params(params, socket.assigns)

    {:noreply,
     assign(socket,
       params: params,
       touched: true,
       errors: errors(params, socket.assigns),
       taken: nil,
       dismissed: result_id(socket.assigns.write)
     )}
  end

  def handle_event("add-rule", _params, socket) do
    params = socket.assigns.params
    rules = params["ip_rules"] ++ [%{"action" => "allow", "cidr" => ""}]
    {:noreply, assign(socket, params: Map.put(params, "ip_rules", rules), touched: true)}
  end

  def handle_event("remove-rule", %{"index" => index}, socket) do
    case Integer.parse(index) do
      {n, ""} ->
        params = socket.assigns.params
        params = Map.put(params, "ip_rules", List.delete_at(params["ip_rules"], n))

        {:noreply,
         assign(socket, params: params, touched: true, errors: errors(params, socket.assigns))}

      _not_an_index ->
        {:noreply, socket}
    end
  end

  def handle_event("review", %{"route" => params}, socket) do
    params = form_params(params, socket.assigns)
    socket = assign(socket, params: params, touched: true, attempted: true, taken: nil)

    case Changes.validate(params) do
      {:error, errors} ->
        {:noreply, assign(socket, :errors, errors)}

      {:ok, %{"id" => id} = definition} when is_nil(socket.assigns.route) ->
        %{operator: operator} = socket.assigns

        {:noreply,
         socket
         |> assign(errors: %{}, checking: id, pending: {id, Map.delete(definition, "id")})
         |> start_async(:taken, fn -> {id, Routes.get(operator, id)} end)}

      {:ok, definition} ->
        id = (socket.assigns.route && socket.assigns.route.id) || Changes.new_id()

        {:noreply,
         assign(socket,
           params: Map.put(params, "id", id),
           errors: %{},
           step: :review,
           pending: {id, Map.delete(definition, "id")}
         )}
    end
  end

  def handle_event("edit", _params, socket), do: {:noreply, assign(socket, :step, :form)}

  def handle_event("reseed", _params, socket),
    do: {:noreply, seed(socket, socket.assigns.seed_key)}

  def handle_event(
        "apply",
        _params,
        %{assigns: %{step: :review, pending: {id, definition}}} = socket
      ) do
    unless socket.assigns.running, do: send(self(), {:route_put, id, definition})
    {:noreply, socket}
  end

  def handle_event("apply", _params, socket), do: {:noreply, socket}

  defp errors(params, %{attempted: true}) do
    case Changes.validate(params) do
      {:ok, _definition} -> %{}
      {:error, errors} -> errors
    end
  end

  defp errors(_params, _assigns), do: %{}

  # The form's fields, whatever else the browser sent; an edited route keeps
  # its id; the IP rules as a list in their order.
  defp form_params(params, assigns) do
    params =
      Map.new(@fields, fn
        "ip_rules" -> {"ip_rules", rule_rows(params["ip_rules"])}
        key -> {key, Map.get(params, key, assigns.params[key])}
      end)

    if assigns.route, do: Map.put(params, "id", assigns.route.id), else: params
  end

  # A row whose index is not a number was not sent by this form, and is left out.
  defp rule_rows(%{} = by_index) do
    rows =
      for {index, %{} = rule} <- by_index, {n, ""} <- [Integer.parse(index)] do
        {n, %{"action" => rule["action"] || "allow", "cidr" => rule["cidr"] || ""}}
      end

    rows |> Enum.sort_by(&elem(&1, 0)) |> Enum.map(&elem(&1, 1))
  end

  defp rule_rows(_absent), do: []

  defp result_id(%{result: %{request_id: id}}), do: id
  defp result_id(_write), do: nil

  # ── the id check ────────────────────────────────────────────────────────────

  @impl true
  def handle_async(:taken, {:ok, {id, answer}}, %{assigns: %{checking: id}} = socket) do
    socket = assign(socket, :checking, nil)

    case answer do
      {:error, %Error{kind: :not_found}} ->
        {:noreply, assign(socket, :step, :review)}

      {:ok, %{route: nil}} ->
        {:noreply, assign(socket, :step, :review)}

      {:ok, detail} ->
        held = for %{answer: {:ok, _}, group: group} <- detail.nodes, node <- group, do: node

        {:noreply,
         assign(socket,
           taken: {id, held},
           errors: %{"id" => "A route #{id} already exists on #{names(held)}."}
         )}

      {:error, %Error{kind: :unauthorized}} ->
        {:noreply, Auth.token_refused(socket)}

      {:error, %Error{} = error} ->
        {:noreply,
         assign(socket,
           errors: %{"id" => "Could not check whether #{id} is free: #{Error.message(error)}"}
         )}
    end
  end

  def handle_async(:taken, {:ok, _other}, socket), do: {:noreply, socket}

  def handle_async(:taken, {:exit, _reason}, %{assigns: %{checking: nil}} = socket),
    do: {:noreply, socket}

  def handle_async(:taken, {:exit, _reason}, socket) do
    id = socket.assigns.checking

    {:noreply,
     assign(socket,
       checking: nil,
       errors: %{"id" => "Could not check whether #{id} is free: the console could not read it."}
     )}
  end

  # ── render ──────────────────────────────────────────────────────────────────

  @impl true
  def render(assigns) do
    refusals = refusals(assigns.write, assigns.dismissed)

    assigns =
      assign(assigns,
        refused: refusals.fields,
        refused_other: refusals.other,
        duplicates: refusals.duplicates,
        target_ids: Enum.flat_map(assigns.groups, &Targets.node_ids/1),
        new?: is_nil(assigns.route)
      )

    ~H"""
    <div id={@id} class="space-y-5">
      <div
        :if={@stale}
        id="route-editor-stale"
        role="status"
        class="flex flex-wrap items-center gap-3 rounded-box border border-base-300 bg-base-200 px-3 py-2"
      >
        <.icon name="hero-arrow-path" class="size-5 shrink-0 text-info" />
        <p class="flex-1">This route changed on the nodes since this form was loaded.</p>
        <button type="button" class="btn btn-sm" phx-click="reseed" phx-target={@myself}>
          Load the route's definition
        </button>
      </div>

      <.form
        :if={@step == :form}
        for={to_form(@params, as: :route)}
        id="route-editor-form"
        phx-change="change"
        phx-submit="review"
        phx-target={@myself}
        novalidate
        class="space-y-4"
      >
        <fieldset disabled={@running} class="space-y-1">
          <div>
            <.input
              type="text"
              id="route-editor-id"
              name="route[id]"
              label="Id"
              value={@params["id"]}
              readonly={!@new?}
              autocomplete="off"
              spellcheck="false"
              class="w-full input font-mono"
              errors={field_errors(@errors, @refused, "id")}
            />
            <p :if={@new?} class="-mt-1 text-sm text-base-content/70">
              Fixed once created. Leave empty for a generated id.
            </p>
            <.link
              :if={@taken}
              id="route-editor-taken"
              patch={~p"/routes?#{[route: elem(@taken, 0)]}"}
              class="link text-sm"
            >
              Open it to edit
            </.link>
          </div>

          <div>
            <.input
              type="text"
              id="route-editor-tenant_id"
              name="route[tenant_id]"
              label="Tenant"
              value={@params["tenant_id"]}
              autocomplete="off"
              spellcheck="false"
              class="w-full input font-mono"
              errors={field_errors(@errors, @refused, "tenant_id")}
            />
            <p class="-mt-1 text-sm text-base-content/70">
              default is the shared tenant: the route binds none.
            </p>
          </div>

          <div>
            <.input
              type="text"
              id="route-editor-source_id"
              name="route[source_id]"
              label="Source id"
              value={@params["source_id"]}
              autocomplete="off"
              spellcheck="false"
              class="w-full input font-mono"
              errors={field_errors(@errors, @refused, "source_id")}
            />
            <p class="-mt-1 text-sm text-base-content/70">
              Empty leaves the source to the resolver.
            </p>
          </div>

          <div>
            <.input
              type="text"
              id="route-editor-path"
              name="route[path]"
              label="Path"
              value={@params["path"]}
              autocomplete="off"
              spellcheck="false"
              placeholder="/webhooks/stripe"
              class="w-full input font-mono"
              errors={field_errors(@errors, @refused, "path")}
            />
            <p class="-mt-1 text-sm text-base-content/70">
              Segments are literals, :params, or a trailing *.
            </p>
            <p
              :for={{nodes, error} <- @duplicates}
              id="route-editor-duplicate"
              role="alert"
              class="mt-1 flex items-start gap-1.5 text-sm"
            >
              <.icon name="hero-exclamation-circle-micro" class="mt-0.5 size-4 shrink-0 text-error" />
              <span :if={error.conflicting_id}>
                The enabled route
                <.link
                  patch={~p"/routes?#{[route: error.conflicting_id]}"}
                  class="link font-mono"
                >{error.conflicting_id}</.link>
                already captures this path and one of these methods (on {names(nodes)}).
              </span>
              <span :if={!error.conflicting_id}>
                Another tenant's enabled route already captures this path and one of these methods (on {names(
                  nodes
                )}).
              </span>
            </p>
          </div>

          <div>
            <.input
              type="text"
              id="route-editor-methods"
              name="route[methods]"
              label="Methods"
              value={@params["methods"]}
              autocomplete="off"
              spellcheck="false"
              class="w-full input font-mono"
              errors={field_errors(@errors, @refused, "methods")}
            />
            <p class="-mt-1 text-sm text-base-content/70">Separated by commas.</p>
          </div>

          <.input
            type="checkbox"
            id="route-editor-enabled"
            name="route[enabled]"
            label="Enabled"
            value={@params["enabled"]}
          />

          <fieldset
            id="route-editor-ip-rules"
            class="fieldset rounded-box border border-base-300 px-4 pb-3"
          >
            <legend class="fieldset-legend">IP rules</legend>
            <p class="text-sm text-base-content/70">
              Empty: the global rules apply. A rule here replaces them for this route, and a client
              matching none is denied.
            </p>
            <div
              :for={{rule, index} <- Enum.with_index(@params["ip_rules"])}
              id={"route-editor-rule-#{index}"}
              class="space-y-1"
            >
              <div class="flex items-center gap-2">
                <select
                  id={"route-editor-rule-#{index}-action"}
                  name={"route[ip_rules][#{index}][action]"}
                  aria-label={"Rule #{index + 1}: action"}
                  class="select select-sm w-28"
                >
                  {Phoenix.HTML.Form.options_for_select(
                    [{"Allow", "allow"}, {"Deny", "deny"}],
                    rule["action"]
                  )}
                </select>
                <input
                  type="text"
                  id={"route-editor-rule-#{index}-cidr"}
                  name={"route[ip_rules][#{index}][cidr]"}
                  value={rule["cidr"]}
                  placeholder="203.0.113.0/24"
                  aria-label={"Rule #{index + 1}: network"}
                  autocomplete="off"
                  spellcheck="false"
                  class={[
                    "input input-sm flex-1 font-mono",
                    Map.has_key?(@errors, "ip_rules.#{index}") && "input-error"
                  ]}
                />
                <button
                  type="button"
                  class="btn btn-ghost btn-sm btn-square"
                  phx-click="remove-rule"
                  phx-value-index={index}
                  phx-target={@myself}
                  aria-label={"Remove rule #{index + 1}"}
                >
                  <.icon name="hero-x-mark-micro" class="size-4" />
                </button>
              </div>
              <p :if={@errors["ip_rules.#{index}"]} class="flex items-center gap-1.5 text-sm">
                <.icon name="hero-exclamation-circle-micro" class="size-4 shrink-0 text-error" />
                {@errors["ip_rules.#{index}"]}
              </p>
            </div>
            <p
              :for={line <- field_errors(%{}, @refused, "ip_rules")}
              class="flex items-center gap-1.5 text-sm"
            >
              <.icon name="hero-exclamation-circle-micro" class="size-4 shrink-0 text-error" />
              {line}
            </p>
            <div>
              <button
                id="route-editor-add-rule"
                type="button"
                class="btn btn-sm"
                phx-click="add-rule"
                phx-target={@myself}
              >
                <.icon name="hero-plus-micro" class="size-4" /> Add a rule
              </button>
            </div>
          </fieldset>

          <div>
            <.input
              type="textarea"
              id="route-editor-metadata"
              name="route[metadata]"
              label="Metadata"
              value={@params["metadata"]}
              rows="4"
              spellcheck="false"
              class="w-full textarea font-mono"
              errors={field_errors(@errors, @refused, "metadata")}
            />
            <p class="-mt-1 text-sm text-base-content/70">
              A JSON object for the operator: an owner, a sender name.
            </p>
          </div>

          <div :if={@refused_other != []} id="route-editor-refused" role="alert" class="space-y-1">
            <p :for={line <- @refused_other} class="flex items-start gap-1.5 text-sm">
              <.icon name="hero-exclamation-circle-micro" class="mt-0.5 size-4 shrink-0 text-error" />
              {line}
            </p>
          </div>

          <div class="flex flex-wrap items-center gap-2 pt-2">
            <.button
              id="route-editor-review-button"
              variant="primary"
              disabled={@running or @checking != nil}
            >
              {if @checking, do: "Checking that #{@checking} is free…", else: "Review"}
            </.button>
            <.link patch={@close} class="btn btn-ghost">Cancel</.link>
          </div>
        </fieldset>
      </.form>

      <section :if={@step == :review} id="route-editor-review" class="space-y-4">
        <h3 class="text-base font-semibold">Review route {elem(@pending, 0)}</h3>
        <.diff
          id="route-editor-diff"
          before={@in_force}
          after={elem(@pending, 1)}
          before_label="Now"
          after_label="After"
        />
        <p id="route-editor-where">It will be written {where(@groups)}.</p>
        <p
          :if={@route && @route.convergence.status == :drifted}
          id="route-editor-drifted"
          class="flex items-start gap-2"
        >
          <.icon name="hero-exclamation-triangle" class="size-5 shrink-0 text-warning" />
          The nodes differ on this route now; this writes one definition to all.
        </p>
        <p :if={@storage.memory != []} id="route-editor-memory" class="flex items-start gap-2">
          <.icon name="hero-information-circle" class="size-5 shrink-0 text-info" />
          {memory_sentence(@storage.memory)}
        </p>
        <div class="flex flex-wrap items-center gap-2">
          <.button
            id="route-editor-apply"
            variant="primary"
            phx-click="apply"
            phx-target={@myself}
            disabled={@running or @target_ids == []}
          >
            Apply on {plural(length(@target_ids), "node")}
          </.button>
          <button
            type="button"
            class="btn btn-ghost"
            phx-click="edit"
            phx-target={@myself}
            disabled={@running}
          >
            Back to the form
          </button>
        </div>
      </section>
    </div>
    """
  end

  # What the nodes refused of the last put, unless the operator has changed
  # the form since: `invalid_route` by field, `duplicate_route` apart.
  defp refusals(%{action: {:put, _}, result: %{request_id: id, outcomes: outcomes}}, dismissed)
       when id != dismissed do
    failed =
      for %{result: :failed, error: %Error{} = error, group: group} <- outcomes,
          do: {group, error}

    fields =
      for {group, %Error{code: "invalid_route", field: field} = error} <- failed,
          is_binary(field),
          reduce: %{} do
        acc ->
          line = node_message(error)
          Map.update(acc, field, [{group, line}], &[{group, line} | &1])
      end

    fields =
      Map.new(fields, fn {field, lines} ->
        {field,
         lines
         |> Enum.group_by(&elem(&1, 1), &elem(&1, 0))
         |> Enum.map(fn {line, groups} ->
           "#{names(groups |> List.flatten() |> Enum.sort())}: #{line}"
         end)
         |> Enum.sort()}
      end)

    {known, other} = Map.split(fields, ~w(id tenant_id source_id path methods ip_rules metadata))

    duplicates =
      failed
      |> Enum.filter(&match?({_group, %Error{code: "duplicate_route"}}, &1))
      |> Enum.group_by(fn {_group, error} -> error.conflicting_id end)
      |> Enum.map(fn {_other, [{_, error} | _] = list} ->
        {list |> Enum.flat_map(&elem(&1, 0)) |> Enum.sort(), error}
      end)
      |> Enum.sort_by(&elem(&1, 0))

    %{fields: known, other: other |> Map.values() |> List.flatten(), duplicates: duplicates}
  end

  defp refusals(_write, _dismissed), do: %{fields: %{}, other: [], duplicates: []}

  # The node's own words for an invalid field, as its body wrote them.
  defp node_message(%Error{body: %{"message" => message}}) when is_binary(message), do: message
  defp node_message(%Error{} = error), do: Error.message(error)

  defp field_errors(errors, refused, field) do
    List.wrap(errors[field]) ++ Map.get(refused, field, [])
  end

  defp memory_sentence([one]),
    do:
      "#{one} keeps routes in memory and forgets this one when it restarts, " <>
        "unless it is in its routes.seed."

  defp memory_sentence(ids),
    do:
      "#{names(ids)} keep routes in memory and forget this one when they restart, " <>
        "unless it is in their routes.seed."

  # Where a write of the route goes, in words: one write per node, or once
  # through a shared store.
  defp where([]), do: "to no node: no node of this fleet manages routes"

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
