defmodule AnkusaConsoleWeb.SourcesLive.EditorComponent do
  @moduledoc """
  The source editor in the panel of `AnkusaConsoleWeb.SourcesLive`, opened by
  `?tenant=<id>&source=<name>&edit=1` and `?tenant=<id>&new=1`: a source's
  JSON spec, then its review.

  A new source has a name, fixed once created, and starts from a spec with no
  verifier and one log sink. An edit starts from the entry the nodes show,
  without its identity keys: every secret in it reads `"[REDACTED]"`, and the
  form cannot be reviewed while one does (`AnkusaConsole.Sources.Changes.redacted_paths/1`).
  Only `verify.secret` may be removed instead, and each node keeps the one it
  has. The spec is parsed on every change, and what is wrong with it is shown
  beside it.

  Review shows the change key by key, where it will be written, and on an
  edit the nodes that lack the source, which a save creates it on. Apply asks
  the page to write it (`{:source_write, :create | :save, name, spec}`): the
  page runs every source write and keeps its result, which outlives this
  form. A node's refusal comes back under the spec in the node's words; a
  name that exists links to that source.

  Assigns: `tenant`, `source` (the source's `AnkusaConsole.Sources.get/4`
  detail when it edits one, `nil` for a new source), `close` (where Cancel
  goes), `write` (the page's write of this panel, or `nil`) and `running`
  (whether the page runs a write: it runs one at a time).
  """
  use AnkusaConsoleWeb, :live_component

  alias AnkusaConsole.Api.Error
  alias AnkusaConsole.Fleet
  alias AnkusaConsole.Fleet.Targets
  alias AnkusaConsole.Sources.Changes

  @impl true
  def mount(socket) do
    {:ok,
     assign(socket,
       seed_key: nil,
       name: "",
       text: "",
       parsed: nil,
       name_error: nil,
       in_force: nil,
       seeded_from: nil,
       touched: false,
       attempted: false,
       stale: false,
       step: :form,
       pending: nil,
       seen: nil,
       dismissed: nil
     )}
  end

  @impl true
  def update(assigns, socket) do
    socket = assign(socket, assigns)
    detail = socket.assigns.source

    key =
      if detail,
        do: {:edit, socket.assigns.tenant, detail.name},
        else: {:new, socket.assigns.tenant}

    socket = if key != socket.assigns.seed_key, do: seed(socket, key), else: sync(socket)

    groups =
      case Fleet.targets(:sources) do
        {:ok, groups} -> groups
        {:error, _reason} -> []
      end

    {:ok, socket |> assign(:groups, groups) |> written()}
  end

  defp seed(socket, key) do
    detail = socket.assigns.source
    in_force = detail && Changes.spec(detail.source)
    text = Changes.encode(in_force || Changes.template())

    assign(socket,
      seed_key: key,
      name: (detail && detail.name) || "",
      text: text,
      parsed: Changes.parse(text),
      name_error: nil,
      in_force: in_force,
      seeded_from: in_force,
      touched: false,
      attempted: false,
      stale: false,
      step: :form,
      pending: nil,
      # The nodes' refusals of an earlier attempt are not this form's.
      dismissed: result_id(socket.assigns.write)
    )
  end

  # An edited source follows the nodes while the operator has not touched the
  # form; else a banner says it changed.
  defp sync(%{assigns: %{source: %{source: %{} = held}}} = socket) do
    in_force = Changes.spec(held)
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

  # A create's or a save's result that arrived: back to the form, where the
  # nodes' refusals are shown. When a node applied it the page moves to the
  # source itself.
  defp written(%{assigns: %{write: %{action: {action, _}, result: %{request_id: id}}}} = socket)
       when action in [:create, :save] and id != socket.assigns.seen,
       do: assign(socket, step: :form, seen: id)

  defp written(socket), do: socket

  # ── events ──────────────────────────────────────────────────────────────────

  @impl true
  def handle_event("change", %{"source" => params}, socket) do
    text = text(params["spec"], socket.assigns.text)
    name = if socket.assigns.source, do: socket.assigns.name, else: params["name"] || ""

    {:noreply,
     assign(socket,
       name: name,
       text: text,
       parsed: Changes.parse(text),
       name_error: name_error(name, socket.assigns),
       touched: true,
       dismissed: result_id(socket.assigns.write)
     )}
  end

  def handle_event("review", %{"source" => params}, socket) do
    text = text(params["spec"], socket.assigns.text)
    name = if socket.assigns.source, do: socket.assigns.name, else: params["name"] || ""
    parsed = Changes.parse(text)

    socket =
      assign(socket,
        name: name,
        text: text,
        parsed: parsed,
        touched: true,
        attempted: true,
        name_error: name_error(name, Map.put(socket.assigns, :attempted, true))
      )

    with {:ok, name} <- reviewed_name(name, socket.assigns),
         {:ok, spec} <- parsed,
         [] <- Changes.redacted_paths(spec) do
      {:noreply, assign(socket, step: :review, pending: {name, spec})}
    else
      _refused -> {:noreply, socket}
    end
  end

  def handle_event("edit", _params, socket), do: {:noreply, assign(socket, :step, :form)}

  def handle_event("reseed", _params, socket),
    do: {:noreply, seed(socket, socket.assigns.seed_key)}

  def handle_event(
        "apply",
        _params,
        %{assigns: %{step: :review, pending: {name, spec}}} = socket
      ) do
    action = if socket.assigns.source, do: :save, else: :create
    unless socket.assigns.running, do: send(self(), {:source_write, action, name, spec})
    {:noreply, socket}
  end

  def handle_event("apply", _params, socket), do: {:noreply, socket}

  defp text(value, _current) when is_binary(value), do: value
  defp text(_absent, current), do: current

  defp reviewed_name(name, %{source: nil}), do: Changes.name(name)
  defp reviewed_name(name, _assigns), do: {:ok, name}

  defp name_error(_name, %{source: %{}}), do: nil
  defp name_error(_name, %{attempted: false}), do: nil

  defp name_error(name, _assigns) do
    case Changes.name(name) do
      {:ok, _name} -> nil
      {:error, sentence} -> sentence
    end
  end

  defp result_id(%{result: %{request_id: id}}), do: id
  defp result_id(_write), do: nil

  # ── render ──────────────────────────────────────────────────────────────────

  @impl true
  def render(assigns) do
    refusals = refusals(assigns.write, assigns.dismissed)

    redacted =
      case assigns.parsed do
        {:ok, spec} -> Changes.redacted_paths(spec)
        _not_parsed -> []
      end

    assigns =
      assign(assigns,
        refused: refusals.lines,
        exists: refusals.exists,
        redacted: redacted,
        spec_errors: spec_errors(assigns),
        target_ids: Enum.flat_map(assigns.groups, &Targets.node_ids/1),
        new?: is_nil(assigns.source)
      )

    ~H"""
    <div id={@id} class="space-y-5">
      <div
        :if={@stale}
        id="source-editor-stale"
        role="status"
        class="flex flex-wrap items-center gap-3 rounded-box border border-base-300 bg-base-200 px-3 py-2"
      >
        <.icon name="hero-arrow-path" class="size-5 shrink-0 text-info" />
        <p class="flex-1">This source changed on the nodes since this form was loaded.</p>
        <button type="button" class="btn btn-sm" phx-click="reseed" phx-target={@myself}>
          Load the source's entry
        </button>
      </div>

      <.form
        :if={@step == :form}
        for={to_form(%{}, as: :source)}
        id="source-editor-form"
        phx-change="change"
        phx-submit="review"
        phx-target={@myself}
        novalidate
        class="space-y-4"
      >
        <fieldset disabled={@running} class="space-y-1">
          <div :if={@new?}>
            <.input
              type="text"
              id="source-editor-name"
              name="source[name]"
              label="Name"
              value={@name}
              autocomplete="off"
              spellcheck="false"
              class="w-full input font-mono"
              errors={List.wrap(@name_error)}
            />
            <p class="-mt-1 text-sm text-base-content/70">
              Fixed once created. Its source id is <span class="font-mono">{@tenant}.{if @name == "", do: "<name>", else: @name}</span>.
            </p>
            <.link
              :if={@exists}
              id="source-editor-exists"
              patch={~p"/sources?#{[tenant: @tenant, source: @exists]}"}
              class="link text-sm"
            >
              Open it to edit
            </.link>
          </div>

          <div>
            <.input
              type="textarea"
              id="source-editor-spec"
              name="source[spec]"
              label="Spec"
              value={@text}
              rows="18"
              spellcheck="false"
              phx-debounce="300"
              class="w-full textarea font-mono text-sm leading-relaxed"
              errors={@spec_errors}
            />
            <p :if={@new?} class="-mt-1 text-sm text-base-content/70">
              The keys a source takes in a node's config file: verify, sinks, on_verify_failure,
              retry and the rest. The node checks the spec and answers in its own words.
            </p>
            <p :if={!@new?} id="source-editor-shown" class="-mt-1 text-sm text-base-content/70">
              A node shows a source's verify, on_verify_failure, trust_url_tenant, sinks, retry and
              event_type. A save replaces the spec whole: an option the node does not show (dedupe,
              forward_headers, max_headers, forward_headers_max_bytes, store_headers) is dropped
              unless you add it here.
            </p>
          </div>

          <div
            :if={@redacted != []}
            id="source-editor-redacted"
            role={@attempted && "alert"}
            class="space-y-2 rounded-box border border-base-300 bg-base-200 px-4 py-3"
          >
            <p class="flex items-start gap-2">
              <.icon
                name={
                  if @attempted,
                    do: "hero-exclamation-circle-micro",
                    else: "hero-exclamation-triangle-micro"
                }
                class={[
                  "mt-0.5 size-4 shrink-0",
                  if(@attempted, do: "text-error", else: "text-warning")
                ]}
              />
              <span>The node never shows these values:</span>
            </p>
            <ul class="ml-6 list-disc space-y-0.5">
              <li :for={path <- @redacted}><code class="font-mono">{path}</code></li>
            </ul>
            <p>
              Replace each with the real value. Only <code class="font-mono">verify.secret</code>
              may be removed instead: the node then keeps the one it has.
            </p>
          </div>

          <div :if={@refused != []} id="source-editor-refused" role="alert" class="space-y-1">
            <p :for={line <- @refused} class="flex items-start gap-1.5 text-sm">
              <.icon name="hero-exclamation-circle-micro" class="mt-0.5 size-4 shrink-0 text-error" />
              {line}
            </p>
          </div>

          <div class="flex flex-wrap items-center gap-2 pt-2">
            <.button id="source-editor-review-button" variant="primary" disabled={@running}>
              Review
            </.button>
            <.link patch={@close} class="btn btn-ghost">Cancel</.link>
          </div>
        </fieldset>
      </.form>

      <section :if={@step == :review} id="source-editor-review" class="space-y-4">
        <h3 class="text-base font-semibold">Review source {elem(@pending, 0)}</h3>
        <.diff
          id="source-editor-diff"
          before={@in_force}
          after={Changes.preview(elem(@pending, 1), @in_force)}
          before_label="Now"
          after_label="After"
        />
        <p
          :if={Changes.keeps_secret?(elem(@pending, 1), @in_force)}
          id="source-editor-secret-kept"
          class="flex items-start gap-2"
        >
          <.icon name="hero-key" class="size-5 shrink-0 text-info" />
          <span>
            <code class="font-mono">verify.secret</code>
            is not in this spec: each node keeps the one it has.
          </span>
        </p>
        <p id="source-editor-where">It will be written {where(@groups)}.</p>
        <p
          :if={@source && @source.lacking != []}
          id="source-editor-lacking"
          class="flex items-start gap-2"
        >
          <.icon name="hero-information-circle" class="size-5 shrink-0 text-info" />
          <span>
            {names(@source.lacking)} {if length(@source.lacking) == 1, do: "lacks", else: "lack"} this source: saving creates it there.<span :if={
              Changes.keeps_secret?(elem(@pending, 1), @in_force)
            }> It has no secret to keep: give verify.secret, or a verifier that needs one is refused there.</span>
          </span>
        </p>
        <p
          :if={@source && @source.lacking == [] && @source.convergence.status == :drifted}
          id="source-editor-drifted"
          class="flex items-start gap-2"
        >
          <.icon name="hero-exclamation-triangle" class="size-5 shrink-0 text-warning" />
          The nodes differ on this source now; this writes one spec to all.
        </p>
        <div class="flex flex-wrap items-center gap-2">
          <.button
            id="source-editor-apply"
            variant="primary"
            phx-click="apply"
            phx-target={@myself}
            disabled={@running or @target_ids == []}
          >
            {if @new?, do: "Create", else: "Save"} on {plural(length(@target_ids), "node")}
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

  # The spec's parse error, once the operator has typed or tried to review.
  defp spec_errors(%{parsed: {:error, sentence}} = assigns)
       when assigns.touched or assigns.attempted,
       do: [sentence]

  defp spec_errors(_assigns), do: []

  # What the nodes refused of the last create or save, unless the operator has
  # changed the form since: each sentence with its nodes, and the name of a
  # source that exists.
  defp refusals(
         %{action: {action, _}, name: name, result: %{request_id: id, outcomes: outcomes}},
         dismissed
       )
       when action in [:create, :save] and id != dismissed do
    failed =
      for %{result: :failed, error: %Error{kind: kind} = error, group: group} <- outcomes,
          kind in [:invalid, :conflict],
          do: {group, error}

    {exists, others} =
      Enum.split_with(failed, &match?({_group, %Error{code: "source_exists"}}, &1))

    lines =
      others
      |> Enum.group_by(fn {_group, error} -> Error.message(error) end, &elem(&1, 0))
      |> Enum.map(fn {line, groups} ->
        "#{names(groups |> List.flatten() |> Enum.sort())}: #{line}"
      end)
      |> Enum.sort()

    exists_lines =
      for {group, error} <- exists, do: "#{names(group)}: #{Error.message(error)}"

    %{lines: exists_lines ++ lines, exists: if(exists != [], do: name)}
  end

  defp refusals(_write, _dismissed), do: %{lines: [], exists: nil}

  # Where a write of the source goes, in words: one write per node, or once
  # through a shared store.
  defp where([]), do: "to no node: every node takes its sources from its config file"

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
