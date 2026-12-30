defmodule AnkusaConsoleWeb.RoutesLive.DryRunComponent do
  @moduledoc """
  The dry-run tab of `AnkusaConsoleWeb.RoutesLive` (`?tab=test`): what each
  node would do with a request, by its routes and IP rules as they are now
  (`AnkusaConsole.Routes.IpRules.dry_run/3`). Nothing reaches a source.

  Its assigns are the page's: `operator` (the credential every request it
  makes is sent under) and `prefill` (`"method"`, `"path"` and `"ip"` from the
  address). The form takes the address's request; one that carries all three
  is tested as soon as the page is connected, and Test writes the request into
  the address, so a result can be linked to.

  One row per node: the decision, why in words, the route that matched (a
  link that opens it) and the IP rule that decided, with the list it came
  from. When the nodes would not treat the request alike, the page says so.
  A node's refusal of the request (`invalid_request`) is shown beside the
  field it names.
  """
  use AnkusaConsoleWeb, :live_component

  alias AnkusaConsole.Api.Error
  alias AnkusaConsole.Routes.IpRules
  alias AnkusaConsoleWeb.Auth

  @methods ~w(GET POST PUT PATCH DELETE HEAD OPTIONS)
  @fields ~w(method path ip)

  @impl true
  def mount(socket) do
    {:ok,
     assign(socket,
       seen: :none,
       params: %{"method" => "POST", "path" => "", "ip" => ""},
       errors: %{},
       request: nil,
       run: nil
     )}
  end

  @impl true
  def update(assigns, socket) do
    socket = assign(socket, assigns)
    prefill = Map.take(socket.assigns.prefill, @fields)

    if prefill == socket.assigns.seen do
      {:ok, socket}
    else
      params = %{
        "method" => String.upcase(prefill["method"] || "POST"),
        "path" => prefill["path"] || "",
        "ip" => prefill["ip"] || ""
      }

      socket = assign(socket, seen: prefill, params: params, errors: %{})

      case IpRules.validate_request(params) do
        {:ok, request} when map_size(prefill) == 3 ->
          {:ok, if(connected?(socket), do: run(socket, request), else: socket)}

        # A request in the address that cannot be tested says why, by field.
        {:error, errors} when map_size(prefill) == 3 ->
          {:ok, assign(socket, :errors, errors)}

        _incomplete ->
          {:ok, socket}
      end
    end
  end

  # ── events ──────────────────────────────────────────────────────────────────

  @impl true
  def handle_event("change", %{"dry_run" => params}, socket),
    do: {:noreply, assign(socket, params: form_params(params), errors: %{})}

  def handle_event("test", %{"dry_run" => params}, socket) do
    params = form_params(params)
    socket = assign(socket, :params, params)

    case IpRules.validate_request(params) do
      {:ok, request} ->
        to =
          ~p"/routes?#{[tab: "test", path: request["path"], method: request["method"], ip: request["ip"]]}"

        {:noreply,
         socket
         |> assign(seen: request, errors: %{})
         |> run(request)
         |> push_patch(to: to)}

      {:error, errors} ->
        {:noreply, assign(socket, :errors, errors)}
    end
  end

  defp form_params(params), do: Map.new(@fields, &{&1, Map.get(params, &1, "")})

  defp run(socket, request) do
    operator = socket.assigns.operator

    socket
    |> assign(request: request, run: :running)
    |> start_async(:dry_run, fn -> {request, IpRules.dry_run(operator, request)} end)
  end

  @impl true
  # A run the operator has since replaced with another is dropped.
  def handle_async(:dry_run, {:ok, {request, _result}}, %{assigns: %{request: other}} = socket)
      when request != other,
      do: {:noreply, socket}

  def handle_async(:dry_run, {:ok, {_request, result}}, socket) do
    if Enum.any?(result.failed, &match?({_id, %Error{kind: :unauthorized}}, &1)) do
      {:noreply, Auth.token_refused(socket)}
    else
      case refused_fields(result) do
        errors when errors == %{} -> {:noreply, assign(socket, :run, result)}
        errors -> {:noreply, assign(socket, run: nil, errors: errors)}
      end
    end
  end

  def handle_async(:dry_run, {:exit, _reason}, socket),
    do: {:noreply, assign(socket, :run, {:error, "The console could not run this test."})}

  # Every node refused the request itself: its sentence goes beside the field.
  defp refused_fields(%{rows: [_ | _] = rows}) do
    refusals =
      for %{answer: answer} <- rows do
        case answer do
          {:error, %Error{code: "invalid_request", field: field} = error} when field in @fields ->
            {field, Error.message(error)}

          _other ->
            nil
        end
      end

    if Enum.all?(refusals, & &1), do: Map.new(refusals), else: %{}
  end

  defp refused_fields(_result), do: %{}

  # ── render ──────────────────────────────────────────────────────────────────

  @impl true
  def render(assigns) do
    method = assigns.params["method"]

    assigns =
      assign(assigns,
        methods: if(method in @methods or method == "", do: @methods, else: @methods ++ [method])
      )

    ~H"""
    <section id={@id} aria-label="Test a request" class="max-w-5xl space-y-5">
      <p class="max-w-prose text-base-content/70">
        What each node would do with this request, by its routes and IP rules as they are now.
        Nothing is sent to a source.
      </p>

      <.form
        for={to_form(@params, as: :dry_run)}
        id="dry-run-form"
        phx-change="change"
        phx-submit="test"
        phx-target={@myself}
        novalidate
        class="space-y-2"
      >
        <div class="grid gap-x-4 sm:grid-cols-[8rem_minmax(0,1fr)_14rem_auto] sm:items-end">
          <.input
            type="select"
            id="dry-run-method"
            name="dry_run[method]"
            label="Method"
            value={@params["method"]}
            options={@methods}
            errors={field_errors(@errors, "method")}
          />
          <.input
            type="text"
            id="dry-run-path"
            name="dry_run[path]"
            label="Path"
            value={@params["path"]}
            placeholder="/webhooks/acme/orders"
            autocomplete="off"
            spellcheck="false"
            class="w-full input font-mono"
            errors={field_errors(@errors, "path")}
          />
          <.input
            type="text"
            id="dry-run-ip"
            name="dry_run[ip]"
            label="Client address"
            value={@params["ip"]}
            placeholder="203.0.113.7"
            autocomplete="off"
            spellcheck="false"
            class="w-full input font-mono"
            errors={field_errors(@errors, "ip")}
          />
          <div class="fieldset mb-2">
            <.button id="dry-run-submit" variant="primary" disabled={@run == :running}>
              Test
            </.button>
          </div>
        </div>
        <p class="text-sm text-base-content/70">
          The address is taken as given: resolving X-Forwarded-For is the node's guard's job, not the
          dry run's.
        </p>
      </.form>

      <%= case @run do %>
        <% nil -> %>
        <% :running -> %>
          <.skeleton id="dry-run-loading" shape={:table} rows={2} />
        <% {:error, error} -> %>
          <.error id="dry-run-error" title="The test did not run" error={error} />
        <% %{rows: []} -> %>
          <.empty id="dry-run-no-node" icon="hero-arrows-right-left">
            No node of this fleet manages routes: none has answered with the edge role and route
            management on.
          </.empty>
        <% result -> %>
          <section id="dry-run-result" class="space-y-3">
            <h2 class="text-base font-semibold">
              <span class="font-mono">{result.request["method"]} {result.request["path"]}</span>
              from <span class="font-mono">{result.request["ip"]}</span>
            </h2>
            <.partial_banner
              :if={result.failed != []}
              id="dry-run-partial"
              answered={length(result.asked) - length(result.failed)}
              total={length(result.asked)}
              missing={Enum.map(result.failed, &elem(&1, 0))}
            />
            <p
              :if={result.convergence.status == :drifted}
              id="dry-run-differ"
              class="flex items-center gap-2"
            >
              <.icon name="hero-exclamation-triangle" class="size-5 shrink-0 text-warning" />
              The nodes would not treat this request alike.
            </p>
            <.data_table
              id="dry-run-results"
              rows={result.rows}
              row_id={&"dry-run-node-#{&1.node_id}"}
            >
              <:col :let={row} label="Node">
                <span class="inline-flex items-center gap-2">
                  <span class="font-mono">{row.node_id}</span>
                  <span
                    :if={row.node_id in differing(result.convergence)}
                    data-differs
                    class="inline-flex items-center gap-1 text-sm"
                  >
                    <.icon
                      name="hero-exclamation-triangle-micro"
                      class="size-4 shrink-0 text-warning"
                    /> Differs
                  </span>
                </span>
              </:col>
              <:col :let={row} label="Decision"><.decision answer={row.answer} /></:col>
              <:col :let={row} label="Why"><.reason answer={row.answer} /></:col>
              <:col :let={row} label="Route">
                <.route_link answer={row.answer} request={result.request} />
              </:col>
              <:col :let={row} label="IP rule"><.ip_rule answer={row.answer} /></:col>
            </.data_table>
          </section>
      <% end %>
    </section>
    """
  end

  attr :answer, :any, required: true

  defp decision(%{answer: {:ok, %{"decision" => decision}}} = assigns) do
    assigns = assign(assigns, :decision, decision)

    ~H"""
    <span class="inline-flex items-center gap-1.5 font-medium" data-decision={@decision}>
      <.icon
        name={if @decision == "allow", do: "hero-check-circle-micro", else: "hero-no-symbol-micro"}
        class={["size-4 shrink-0", if(@decision == "allow", do: "text-success", else: "text-error")]}
      />
      {if @decision == "allow", do: "Allow", else: "Deny"}
    </span>
    """
  end

  defp decision(assigns) do
    ~H"""
    <span class="inline-flex items-center gap-1.5" data-decision="none">
      <.icon name="hero-exclamation-circle-micro" class="size-4 shrink-0 text-error" /> No answer
    </span>
    """
  end

  attr :answer, :any, required: true

  defp reason(%{answer: {:ok, %{"reason" => reason}}} = assigns) do
    assigns = assign(assigns, :reason, reason)

    ~H"""
    <span data-reason={@reason}>{reason_words(@reason)}</span>
    """
  end

  defp reason(%{answer: {:error, %Error{} = error}} = assigns) do
    assigns = assign(assigns, :sentence, Error.message(error))

    ~H"""
    <span class="text-base-content/70">{@sentence}</span>
    """
  end

  attr :answer, :any, required: true
  attr :request, :map, required: true

  defp route_link(%{answer: {:ok, %{"route_id" => id}}} = assigns) when is_binary(id) do
    assigns = assign(assigns, :route_id, id)

    ~H"""
    <.link
      patch={
        ~p"/routes?#{[tab: "test", route: @route_id, path: @request["path"], method: @request["method"], ip: @request["ip"]]}"
      }
      class="link link-hover font-mono"
    >
      {@route_id}
    </.link>
    """
  end

  defp route_link(assigns) do
    ~H"""
    <span class="text-base-content/70">—</span>
    """
  end

  attr :answer, :any, required: true

  defp ip_rule(
         %{answer: {:ok, %{"ip_rule" => %{"action" => action, "cidr" => cidr} = rule}}} = assigns
       ) do
    assigns = assign(assigns, action: action, cidr: cidr, scope: rule["scope"])

    ~H"""
    <span class="inline-flex flex-wrap items-baseline gap-x-1.5" data-scope={@scope}>
      <span class="font-mono">{@action} {@cidr}</span>
      <%= if @scope == "global" do %>
        <span class="text-base-content/70">in the</span>
        <.link patch={~p"/routes?#{[tab: "ip-rules"]}"} class="link link-hover">global rules</.link>
      <% else %>
        <span class="text-base-content/70">in this route's own rules</span>
      <% end %>
    </span>
    """
  end

  defp ip_rule(%{answer: {:ok, %{"reason" => reason}}} = assigns)
       when reason in ["matched", "ip_denied"] do
    ~H"""
    <span class="text-base-content/70">No rule matched: a list's default applied</span>
    """
  end

  defp ip_rule(assigns) do
    ~H"""
    <span class="text-base-content/70">—</span>
    """
  end

  # The nodes whose answer is not the one most nodes gave, when they differ.
  defp differing(%{status: :drifted, values: values}) do
    majority = Enum.max_by(values, &length(&1.nodes))
    values |> Enum.reject(&(&1 == majority)) |> Enum.flat_map(& &1.nodes)
  end

  defp differing(_convergence), do: []

  defp reason_words("matched"), do: "A route admits it"
  defp reason_words("no_route"), do: "No enabled route has this path"
  defp reason_words("method"), do: "A route has this path, but not this method"
  defp reason_words("ip_denied"), do: "The client address is denied"
  defp reason_words(other), do: other

  defp field_errors(errors, key) do
    case Map.fetch(errors, key) do
      {:ok, message} -> [message]
      :error -> []
    end
  end
end
