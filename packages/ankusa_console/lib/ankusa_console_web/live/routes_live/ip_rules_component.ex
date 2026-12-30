defmodule AnkusaConsoleWeb.RoutesLive.IpRulesComponent do
  @moduledoc """
  The IP rules tab of `AnkusaConsoleWeb.RoutesLive` (`?tab=ip-rules`): the
  fleet's global IP rules, edited, reviewed, then written to every node that
  needs them (`AnkusaConsole.Routes.IpRules`).

  Its assigns are the page's: `operator` (the credential every request it
  makes is sent under), `rules` (the page's last `IpRules.read/2`, `nil`
  while the first one runs, `{:error, sentence}` when it could not run) and
  `storage` (where the edge nodes keep their routes,
  `AnkusaConsole.Routes.storage/1`). It reads nothing itself: the page reads
  again when the rules change.

  The form holds the rules in force: the default and the ordered rules, each
  an action and a network, which can be added, removed and moved. Review
  shows the change key by key and where it will be written; Apply writes it
  and the result stays on the page, a node's refusal in the node's own words
  under the form. On drifted rules, "Edit node a's rules" puts one node's list
  in the form. When the rules change on the nodes while the operator edits,
  nothing moves under them: a banner offers to load them.
  """
  use AnkusaConsoleWeb, :live_component

  alias AnkusaConsole.Api.Error
  alias AnkusaConsole.Fleet
  alias AnkusaConsole.Fleet.{Targets, Write}
  alias AnkusaConsole.Routes.IpRules

  @blank %{"default" => "allow", "rules" => []}
  @new_rule %{"action" => "deny", "cidr" => ""}

  @impl true
  def mount(socket) do
    {:ok,
     assign(socket,
       in_force: nil,
       seeded_from: :none,
       draft: @blank,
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
     )}
  end

  @impl true
  def update(assigns, socket) do
    {:ok, groups} = Fleet.targets(:routes)
    {:ok, socket |> assign(assigns) |> assign(:groups, groups) |> sync()}
  end

  # The rules in force follow the page's reading: the form takes them while
  # the operator has not touched it, else a banner says they changed.
  defp sync(%{assigns: %{rules: %{rules: %{} = in_force}}} = socket) do
    socket = assign(socket, :in_force, in_force)

    cond do
      socket.assigns.seeded_from == in_force -> assign(socket, :stale, false)
      editing?(socket.assigns) -> assign(socket, :stale, true)
      true -> seed(socket)
    end
  end

  defp sync(socket), do: socket

  defp editing?(assigns),
    do: assigns.touched or assigns.step == :review or assigns.writing != nil

  defp seed(socket) do
    assign(socket,
      draft: socket.assigns.in_force,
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
  def handle_event("change", %{"ip_rules" => params}, socket),
    do: {:noreply, socket |> edit(draft(params)) |> assign(refused: [], write_error: nil)}

  def handle_event("add", _params, socket) do
    %{draft: draft} = socket.assigns
    {:noreply, edit(socket, %{draft | "rules" => draft["rules"] ++ [@new_rule]})}
  end

  def handle_event("remove", %{"index" => index}, socket) do
    %{draft: draft} = socket.assigns
    index = int(index)

    if index in 0..(length(draft["rules"]) - 1)//1,
      do: {:noreply, edit(socket, %{draft | "rules" => List.delete_at(draft["rules"], index)})},
      else: {:noreply, socket}
  end

  def handle_event("move", %{"index" => index, "by" => by}, socket) do
    %{draft: draft} = socket.assigns
    {:noreply, edit(socket, %{draft | "rules" => move(draft["rules"], int(index), int(by))})}
  end

  def handle_event("review", %{"ip_rules" => params}, socket) do
    socket = assign(socket, draft: draft(params), touched: true, attempted: true)

    case IpRules.validate(socket.assigns.draft) do
      {:ok, rules} -> {:noreply, assign(socket, step: :review, pending: rules, errors: %{})}
      {:error, errors} -> {:noreply, assign(socket, :errors, errors)}
    end
  end

  def handle_event("edit", _params, socket), do: {:noreply, assign(socket, :step, :form)}

  def handle_event("reseed", _params, socket),
    do: {:noreply, socket |> seed() |> assign(refused: [], write_error: nil)}

  def handle_event("load-from", %{"node" => node_id}, socket) do
    with %{convergence: %{values: values}} <- socket.assigns.rules,
         %{value: %{} = rules} <- Enum.find(values, &(node_id in &1.nodes)) do
      {:noreply, socket |> edit(rules) |> assign(:step, :form)}
    else
      _none -> {:noreply, socket}
    end
  end

  def handle_event("apply", _params, %{assigns: %{step: :review, pending: rules}} = socket),
    do: {:noreply, start_write(socket, rules, nil)}

  def handle_event("apply", _params, socket), do: {:noreply, socket}

  def handle_event("retry", %{"nodes" => nodes}, %{assigns: %{last_write: rules}} = socket)
      when not is_nil(rules),
      do: {:noreply, start_write(socket, rules, String.split(nodes, ",", trim: true))}

  def handle_event("retry", _params, socket), do: {:noreply, socket}

  # The form's rules, whatever else the browser sent (`_target`, `_unused_`).
  defp draft(params) do
    default = if params["default"] in ~w(allow deny), do: params["default"], else: "allow"
    %{"default" => default, "rules" => IpRules.rows(params["rules"])}
  end

  defp edit(socket, draft) do
    errors =
      if socket.assigns.attempted do
        case IpRules.validate(draft) do
          {:ok, _rules} -> %{}
          {:error, errors} -> errors
        end
      else
        %{}
      end

    assign(socket, draft: draft, touched: true, errors: errors)
  end

  defp move(rules, index, by) when is_integer(index) and is_integer(by) do
    to = index + by

    if index in 0..(length(rules) - 1)//1 and to in 0..(length(rules) - 1)//1 do
      {rule, rest} = List.pop_at(rules, index)
      List.insert_at(rest, to, rule)
    else
      rules
    end
  end

  defp move(rules, _index, _by), do: rules

  defp int(value) when is_integer(value), do: value

  defp int(value) when is_binary(value) do
    case Integer.parse(value) do
      {n, ""} -> n
      _other -> nil
    end
  end

  defp int(_value), do: nil

  # One write at a time, in a task: the page stays live while the nodes answer.
  defp start_write(%{assigns: %{writing: nil}} = socket, rules, only) do
    credential = socket.assigns.operator
    opts = if only, do: [only: only], else: []

    socket
    |> assign(writing: rules, last_write: rules, result: nil, refused: [], write_error: nil)
    |> start_async(:write, fn -> IpRules.put(credential, rules, opts) end)
  end

  defp start_write(socket, _rules, _only), do: socket

  @impl true
  def handle_async(:write, {:ok, %Write.Result{outcomes: outcomes} = result}, socket) do
    # The page reads the rules again.
    send(self(), {:changed, :ip_rules, :all})

    refused =
      outcomes
      |> Enum.filter(&match?(%{result: :failed, error: %Error{code: "invalid_ip_rules"}}, &1))
      |> Enum.group_by(&Error.message(&1.error), & &1.group)
      |> Enum.map(fn {message, groups} -> {groups |> List.flatten() |> Enum.sort(), message} end)
      |> Enum.sort()

    socket = assign(socket, writing: nil, result: result, refused: refused, step: :form)

    # What a node applied is the rules in force now: the form takes the next
    # reading whatever it holds.
    if Enum.any?(outcomes, &(&1.result == :applied)),
      do: {:noreply, assign(socket, touched: false, stale: false, seeded_from: :none)},
      else: {:noreply, socket}
  end

  def handle_async(:write, {:exit, _reason}, socket) do
    {:noreply,
     assign(socket,
       writing: nil,
       step: :form,
       write_error: "The console could not make this write."
     )}
  end

  # ── render ──────────────────────────────────────────────────────────────────

  @impl true
  def render(assigns) do
    assigns = assign(assigns, :target_ids, Enum.flat_map(assigns.groups, &Targets.node_ids/1))

    ~H"""
    <section id={@id} aria-label="IP rules" class="max-w-4xl space-y-5">
      <%= case @rules do %>
        <% nil -> %>
          <.skeleton id="ip-rules-loading" shape={:kv} rows={4} />
        <% {:error, error} -> %>
          <.error
            id="ip-rules-error"
            title="The IP rules could not be read"
            error={error}
            retry="refresh"
          />
        <% %{asked: []} -> %>
          <.empty id="ip-rules-no-node" icon="hero-shield-check">
            No node of this fleet manages routes: none has answered with the edge role and route
            management on, so no node holds IP rules.
          </.empty>
        <% %{asked: asked, failed: [{_id, error} | _] = failed} when length(failed) == length(asked) -> %>
          <.error
            id="ip-rules-error"
            title="The IP rules could not be read"
            error={error}
            retry="refresh"
          />
        <% reading -> %>
          <.partial_banner
            :if={reading.failed != []}
            id="ip-rules-partial"
            answered={length(reading.asked) - length(reading.failed)}
            total={length(reading.asked)}
            missing={Enum.map(reading.failed, &elem(&1, 0))}
          />

          <.write_result
            :if={@result}
            id="ip-rules-result"
            result={@result}
            retry="retry"
            target={@myself}
          />

          <.error
            :if={@write_error}
            id="ip-rules-write-error"
            title="The IP rules were not written"
            error={@write_error}
          />

          <p :if={@writing} id="ip-rules-writing" role="status" class="text-base-content/70">
            Writing to the nodes…
          </p>

          <div id="ip-rules-in-force" class="flex flex-wrap items-center gap-x-4 gap-y-2">
            <span class="inline-flex items-center gap-2">
              <span class="font-medium">In force</span>
              <.status kind={:convergence} state={reading.convergence.status} />
            </span>
            <.node_chips nodes={chips(reading)} />
          </div>

          <.drift
            :if={reading.convergence.status == :drifted}
            values={reading.convergence.values}
            writing={@writing}
            myself={@myself}
          />

          <div
            :if={@stale}
            id="ip-rules-stale"
            role="status"
            class="flex flex-wrap items-center gap-3 rounded-box border border-base-300 bg-base-200 px-3 py-2"
          >
            <.icon name="hero-arrow-path" class="size-5 shrink-0 text-info" />
            <p class="flex-1">The IP rules changed on the nodes since this form was loaded.</p>
            <button type="button" class="btn btn-sm" phx-click="reseed" phx-target={@myself}>
              Load the rules in force
            </button>
          </div>

          <.rules_form
            :if={@step == :form}
            draft={@draft}
            errors={@errors}
            writing={@writing}
            memory={@storage.memory}
            myself={@myself}
          />

          <%!-- A node's refusal stays under the form, beside what is to fix. --%>
          <.error
            :for={{nodes, message} <- @refused}
            :if={@step == :form}
            id={"ip-rules-refused-#{hd(nodes)}"}
            title={"#{names(nodes)} refused these rules"}
            error={message}
          />

          <section :if={@step == :review} id="ip-rules-review" class="space-y-4">
            <h2 class="text-base font-semibold">Review the IP rules</h2>
            <.diff
              id="ip-rules-diff"
              before={@in_force}
              after={@pending}
              before_label="In force"
              after_label="After"
            />
            <p id="ip-rules-where">They will be written {where(@groups)}.</p>
            <p
              :if={@storage.memory != []}
              id="ip-rules-review-memory"
              class="flex items-start gap-2 text-base-content/70"
            >
              <.icon name="hero-information-circle" class="mt-0.5 size-5 shrink-0 text-info" />
              <.memory_words nodes={@storage.memory} />
            </p>
            <p :if={lockout?(@pending)} id="ip-rules-lockout" class="flex items-start gap-2">
              <.icon name="hero-exclamation-triangle" class="mt-0.5 size-5 shrink-0 text-warning" />
              The default is deny and no rule allows an address: every node will refuse every request.
            </p>
            <div class="flex flex-wrap items-center gap-2">
              <.button
                id="ip-rules-apply"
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
      <% end %>
    </section>
    """
  end

  attr :values, :list, required: true
  attr :writing, :any, required: true
  attr :myself, :any, required: true

  defp drift(assigns) do
    ~H"""
    <section id="ip-rules-drift" class="space-y-3">
      <p>The nodes do not hold the same rules. Start from one node's list, then apply it to all:</p>
      <div class="grid gap-3 md:grid-cols-2">
        <div
          :for={%{value: value, nodes: [first | _] = nodes} <- @values}
          id={"ip-rules-value-#{first}"}
          class="space-y-2 rounded-box border border-base-300 p-3"
        >
          <p class="font-mono text-sm">{Enum.join(nodes, ", ")}</p>
          <.json id={"ip-rules-value-json-#{first}"} value={value} label={"The rules on #{first}"} />
          <button
            type="button"
            class="btn btn-sm"
            phx-click="load-from"
            phx-value-node={first}
            phx-target={@myself}
            disabled={@writing != nil}
          >
            Edit node {first}'s rules
          </button>
        </div>
      </div>
    </section>
    """
  end

  attr :draft, :map, required: true
  attr :errors, :map, required: true
  attr :writing, :any, required: true
  attr :memory, :list, required: true
  attr :myself, :any, required: true

  defp rules_form(assigns) do
    assigns = assign(assigns, :count, length(assigns.draft["rules"]))

    ~H"""
    <.form
      for={to_form(%{}, as: :ip_rules)}
      id="ip-rules-form"
      phx-change="change"
      phx-submit="review"
      phx-target={@myself}
      novalidate
      class="space-y-4"
    >
      <%!-- Nothing to edit while a write runs: what the nodes take is the rules in force. --%>
      <fieldset disabled={@writing != nil} class="space-y-4">
        <div class="max-w-prose space-y-2 text-base-content/70">
          <p>
            The global rules are a floor every route inherits. A route's own rules replace this list
            for that route, but a deny here has already won.
          </p>
          <p id="ip-rules-whole">
            The list is replaced whole, and the first rule that matches a client's address wins;
            when none matches, the default applies.
          </p>
          <p :if={@memory != []} id="ip-rules-memory" class="flex items-start gap-2">
            <.icon name="hero-information-circle-micro" class="mt-0.5 size-4 shrink-0 text-info" />
            <.memory_words nodes={@memory} />
          </p>
        </div>

        <div class="max-w-xs">
          <.input
            type="select"
            id="ip-rules-default"
            name="ip_rules[default]"
            label="When no rule matches"
            value={@draft["default"]}
            options={[{"Allow the request", "allow"}, {"Deny the request", "deny"}]}
            errors={field_errors(@errors, "default")}
          />
        </div>

        <fieldset class="fieldset rounded-box border border-base-300 px-4 pb-3">
          <legend class="fieldset-legend">Rules, in order</legend>
          <p :if={@count == 0} id="ip-rules-none" class="text-base-content/70">
            No rules: the default decides every request.
          </p>
          <ol :if={@count > 0} id="ip-rules-rows" class="space-y-2">
            <li
              :for={{rule, i} <- Enum.with_index(@draft["rules"])}
              id={"ip-rule-#{i}"}
              class="flex flex-wrap items-start gap-2"
            >
              <span class="w-6 pt-1.5 text-right font-mono text-sm text-base-content/70">
                {i + 1}
              </span>
              <select
                id={"ip-rule-#{i}-action"}
                name={"ip_rules[rules][#{i}][action]"}
                aria-label={"Rule #{i + 1}: action"}
                class={[
                  "select select-sm w-28",
                  field_errors(@errors, "rules.#{i}.action") != [] && "select-error"
                ]}
              >
                {Phoenix.HTML.Form.options_for_select(
                  [{"Deny", "deny"}, {"Allow", "allow"}],
                  rule["action"]
                )}
              </select>
              <div class="min-w-56 flex-1">
                <input
                  type="text"
                  id={"ip-rule-#{i}-cidr"}
                  name={"ip_rules[rules][#{i}][cidr]"}
                  value={rule["cidr"]}
                  placeholder="203.0.113.0/24"
                  autocomplete="off"
                  spellcheck="false"
                  aria-label={"Rule #{i + 1}: network"}
                  aria-invalid={field_errors(@errors, "rules.#{i}.cidr") != [] && "true"}
                  aria-describedby={
                    field_errors(@errors, "rules.#{i}.cidr") != [] && "ip-rule-#{i}-cidr-error"
                  }
                  class={[
                    "input input-sm w-full font-mono",
                    field_errors(@errors, "rules.#{i}.cidr") != [] && "input-error"
                  ]}
                />
                <p
                  :for={message <- field_errors(@errors, "rules.#{i}.cidr")}
                  id={"ip-rule-#{i}-cidr-error"}
                  class="mt-1 flex items-center gap-1.5 text-sm"
                >
                  <.icon name="hero-exclamation-circle-micro" class="size-4 shrink-0 text-error" />
                  {message}
                </p>
                <p
                  :for={message <- field_errors(@errors, "rules.#{i}.action")}
                  class="mt-1 flex items-center gap-1.5 text-sm"
                >
                  <.icon name="hero-exclamation-circle-micro" class="size-4 shrink-0 text-error" />
                  {message}
                </p>
              </div>
              <div class="flex items-center gap-1">
                <button
                  type="button"
                  id={"ip-rule-#{i}-up"}
                  class="btn btn-ghost btn-sm btn-square"
                  phx-click="move"
                  phx-value-index={i}
                  phx-value-by="-1"
                  phx-target={@myself}
                  disabled={i == 0}
                  aria-label={"Move rule #{i + 1} up"}
                  title="Move up"
                >
                  <.icon name="hero-arrow-up-micro" class="size-4" />
                </button>
                <button
                  type="button"
                  id={"ip-rule-#{i}-down"}
                  class="btn btn-ghost btn-sm btn-square"
                  phx-click="move"
                  phx-value-index={i}
                  phx-value-by="1"
                  phx-target={@myself}
                  disabled={i == @count - 1}
                  aria-label={"Move rule #{i + 1} down"}
                  title="Move down"
                >
                  <.icon name="hero-arrow-down-micro" class="size-4" />
                </button>
                <button
                  type="button"
                  id={"ip-rule-#{i}-remove"}
                  class="btn btn-ghost btn-sm btn-square"
                  phx-click="remove"
                  phx-value-index={i}
                  phx-target={@myself}
                  aria-label={"Remove rule #{i + 1}"}
                  title="Remove"
                >
                  <.icon name="hero-x-mark-micro" class="size-4" />
                </button>
              </div>
            </li>
          </ol>
          <div>
            <button
              type="button"
              id="ip-rules-add"
              class="btn btn-sm"
              phx-click="add"
              phx-target={@myself}
            >
              <.icon name="hero-plus-micro" class="size-4" /> Add a rule
            </button>
          </div>
        </fieldset>

        <.button id="ip-rules-review-button" variant="primary" disabled={@writing != nil}>
          Review
        </.button>
      </fieldset>
    </.form>
    """
  end

  attr :nodes, :list, required: true

  defp memory_words(assigns) do
    ~H"""
    <span>
      {names(@nodes)} {if length(@nodes) == 1, do: "keeps", else: "keep"} these rules in memory: a node returns to its configured rules (routes.ip_rules) when it restarts.
    </span>
    """
  end

  # ── formatting ─────────────────────────────────────────────────────────────

  defp field_errors(errors, key) do
    case Map.fetch(errors, key) do
      {:ok, message} -> [message]
      :error -> []
    end
  end

  # A chip per node: its default and how many rules it holds, or no answer.
  defp chips(reading) do
    for %{group: group, answer: answer} <- reading.nodes, id <- group do
      case answer do
        {:ok, %{"default" => default, "rules" => rules}} ->
          {id, "#{default}, #{plural(length(rules), "rule")}"}

        {:error, _error} ->
          {id, {:node, :unreachable}}
      end
    end
  end

  defp lockout?(%{"default" => "deny", "rules" => rules}),
    do: not Enum.any?(rules, &(&1["action"] == "allow"))

  defp lockout?(_rules), do: false

  # Where a write of the rules goes, in words: one write per node, or once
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
