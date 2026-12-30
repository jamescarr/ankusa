defmodule AnkusaConsoleWeb.ReplaysLive do
  @moduledoc """
  `/replays`, replay jobs: one job on every node that can run it, under one
  id, followed and steered as one (`AnkusaConsole.Replays`).

  The list is the fleet's jobs as each node's replays probe last read them
  (`AnkusaConsole.Fleet.Probe.Replays`), so it costs no request: started, kind,
  filter, each node's state, and the counters summed. A
  `{:changed, :replay, _}` reads it again (`AnkusaConsoleWeb.Refresh`).

  `?job=<id>` opens a job in the panel: per node its state (and why it paused
  itself or failed), scanned, moved, skipped, delivered, dead and rate; Pause,
  Resume, Cancel (asked first) and the rate, each written to every node that
  has the job, with each node's answer kept on the page.

  `?new=dlq` or `?new=quarantine` opens the New form, prefilled from the
  address (`tenant`, `source_id`, `sink`, `error_class`, `since`, `class`,
  `reason`: what "Replay these" on Dead letters carries). Review says which
  nodes it will run on; Start sends one job id to every one of them and opens
  the job. A node that refuses the operator's token ends the session.
  """
  use AnkusaConsoleWeb, :live_view
  use AnkusaConsoleWeb.Refresh

  alias AnkusaConsole.Api.Error
  alias AnkusaConsole.{Changed, Fleet, Replays}
  alias AnkusaConsole.Fleet.{Facts, Snapshot, Write}
  alias AnkusaConsoleWeb.{Auth, Refresh}

  @params ~w(job new tenant source_id sink error_class since class reason)
  @prefill ~w(tenant source_id sink error_class since class reason)

  @error_classes [
    {"permanent", "Permanent"},
    {"throttled", "Throttled"},
    {"transient", "Transient"}
  ]
  @classes [
    {"verification", "Verification",
     "Hooks that failed verification, checked again against the source's verifier now."},
    {"policy", "Policy", "Verified hooks held for their tenant, released without a new check."}
  ]
  @reasons [{"quota_exceeded", "Past its quota"}, {"suspended", "While suspended"}]

  @impl true
  def mount(_params, _session, socket) do
    if connected?(socket) do
      :ok = Fleet.subscribe()
      :ok = Changed.subscribe()
    end

    {:ok,
     assign(socket,
       page_title: "Replays",
       query: %{},
       job_id: nil,
       new_kind: nil,
       prefill_key: nil,
       form: %{},
       errors: %{},
       reviewed: nil,
       write: nil,
       rate_error: nil,
       jobs: Replays.jobs(),
       fleet: fleet()
     )}
  end

  # Each node's status and roles, from the snapshots.
  defp fleet, do: Map.new(Fleet.snapshots(), &{&1.node_id, node_view(&1)})

  defp node_view(%Snapshot{status: status, facts: facts}) do
    %{
      status: status,
      dispatch:
        case facts do
          %Facts{roles: roles} -> "dispatch" in roles
          nil -> nil
        end
    }
  end

  @impl true
  def handle_params(params, _uri, socket) do
    query =
      for key <- @params, value = params[key], value not in [nil, ""], into: %{}, do: {key, value}

    new_kind = if query["new"] in Replays.kinds(), do: query["new"]
    prefill_key = new_kind && {new_kind, Map.take(query, @prefill)}

    socket =
      assign(socket,
        query: query,
        job_id: if(is_nil(new_kind), do: query["job"]),
        new_kind: new_kind
      )

    socket =
      if prefill_key != socket.assigns.prefill_key do
        form = Map.put(Map.take(query, @prefill), "kind", new_kind)
        assign(socket, prefill_key: prefill_key, form: form, errors: %{}, reviewed: nil)
      else
        socket
      end

    {:noreply, socket}
  end

  # ── reads ──────────────────────────────────────────────────────────────────

  @impl Refresh
  def read(_socket), do: fn -> Replays.jobs() end

  @impl Refresh
  def loaded({:ok, jobs}, socket), do: assign(socket, :jobs, jobs)
  def loaded({:exit, _reason}, socket), do: socket

  @impl true
  def handle_info({:changed, :replay, _key}, socket), do: {:noreply, Refresh.dirty(socket)}
  def handle_info({:changed, _kind, _key}, socket), do: {:noreply, socket}

  def handle_info({:fleet, :node, id}, socket) do
    fleet =
      case Fleet.snapshot(id) do
        nil -> Map.delete(socket.assigns.fleet, id)
        snapshot -> Map.put(socket.assigns.fleet, id, node_view(snapshot))
      end

    {:noreply, assign(socket, :fleet, fleet)}
  end

  def handle_info({:fleet, :nodes}, socket),
    do: {:noreply, socket |> assign(:fleet, fleet()) |> Refresh.dirty()}

  def handle_info(_message, socket), do: {:noreply, socket}

  # ── events ─────────────────────────────────────────────────────────────────

  @impl true
  def handle_event("form", %{"replay" => params}, socket) do
    form =
      socket.assigns.form
      |> Map.merge(Map.take(params, @prefill ++ ~w(rate max_lag_ms)))
      |> Map.update("since", nil, &since_param/1)

    errors =
      case Replays.validate(form) do
        {:ok, _spec} -> %{}
        {:error, errors} -> errors
      end

    {:noreply, assign(socket, form: form, errors: errors, reviewed: nil)}
  end

  def handle_event("review", _params, socket) do
    case Replays.validate(socket.assigns.form) do
      {:ok, spec} -> {:noreply, assign(socket, reviewed: spec, errors: %{})}
      {:error, errors} -> {:noreply, assign(socket, errors: errors)}
    end
  end

  def handle_event("edit", _params, socket), do: {:noreply, assign(socket, :reviewed, nil)}

  def handle_event("start", _params, %{assigns: %{reviewed: spec}} = socket) when is_map(spec),
    do: {:noreply, start_write(socket, {:start, spec, nil})}

  def handle_event("start", _params, socket), do: {:noreply, socket}

  def handle_event("state", %{"state" => state}, %{assigns: %{job_id: id}} = socket)
      when is_binary(id) and state in ~w(running paused),
      do: {:noreply, start_write(socket, {:patch, id, %{"state" => state}})}

  def handle_event("cancel", _params, %{assigns: %{job_id: id}} = socket) when is_binary(id),
    do: {:noreply, start_write(socket, {:patch, id, %{"state" => "cancelled"}})}

  def handle_event("rate", %{"rate" => rate}, %{assigns: %{job_id: id}} = socket)
      when is_binary(id) do
    case Integer.parse(String.trim(rate)) do
      {n, ""} when n >= 1 and n <= 100_000 ->
        {:noreply, start_write(socket, {:patch, id, %{"rate" => n}})}

      _other ->
        {:noreply, assign(socket, :rate_error, "From 1 to 100,000 a second.")}
    end
  end

  def handle_event("retry", %{"nodes" => nodes}, %{assigns: %{write: %{action: action}}} = socket) do
    only = String.split(nodes, ",", trim: true)
    {:noreply, start_write(socket, action, only)}
  end

  def handle_event(_event, _params, socket), do: {:noreply, socket}

  # A `datetime-local` value, read as UTC, as unix milliseconds; a value that
  # is already milliseconds (the address's) stays; anything else is no bound.
  defp since_param(nil), do: nil

  defp since_param(value) do
    value = String.trim(value)

    cond do
      value == "" ->
        nil

      Regex.match?(~r/\A\d+\z/, value) ->
        value

      true ->
        value = if byte_size(value) == 16, do: value <> ":00", else: value

        case NaiveDateTime.from_iso8601(value) do
          {:ok, naive} ->
            naive
            |> DateTime.from_naive!("Etc/UTC")
            |> DateTime.to_unix(:millisecond)
            |> Integer.to_string()

          {:error, _reason} ->
            value
        end
    end
  end

  # ── writes ─────────────────────────────────────────────────────────────────

  # One write at a time, in a task: the page stays live while the nodes answer.
  defp start_write(socket, action, only \\ nil)

  defp start_write(%{assigns: %{write: %{running: true}}} = socket, _action, _only), do: socket

  defp start_write(socket, action, only) do
    operator = socket.assigns.operator
    opts = if only, do: [only: only], else: []

    {job_id, run} =
      case action do
        {:start, spec, nil} ->
          job_id = AnkusaConsole.UUID.v7()
          {job_id, fn -> Replays.start(operator, spec, [job_id: job_id] ++ opts) end}

        {:start, spec, job_id} ->
          {job_id, fn -> Replays.start(operator, spec, [job_id: job_id] ++ opts) end}

        {:patch, id, patch} ->
          {id, fn -> {id, Replays.patch(operator, id, patch, opts)} end}
      end

    action = with {:start, spec, _} <- action, do: {:start, spec, job_id}

    socket
    |> assign(:rate_error, nil)
    |> assign(:write, %{
      action: action,
      job_id: job_id,
      running: true,
      result: nil,
      error: nil,
      others: []
    })
    |> start_async(:write, run)
  end

  @impl true
  def handle_async(:write, {:ok, {job_id, %Write.Result{} = result}}, socket) do
    if Enum.any?(result.outcomes, &match?(%{error: %Error{kind: :unauthorized}}, &1)) do
      {:noreply, Auth.token_refused(socket)}
    else
      others = Replays.other_jobs(job_id, result)
      shown = shown_job(job_id, result, others)

      write = %{
        socket.assigns.write
        | running: false,
          result: result,
          job_id: shown,
          others: others
      }

      socket = socket |> assign(:write, write) |> Refresh.now()

      case write.action do
        {:start, _spec, _id} when is_binary(shown) ->
          {:noreply, push_patch(socket, to: ~p"/replays?#{[job: shown]}")}

        _other ->
          {:noreply, socket}
      end
    end
  end

  def handle_async(:write, {:exit, _reason}, socket) do
    write = %{
      socket.assigns.write
      | running: false,
        error: "The console could not make this write."
    }

    {:noreply, assign(socket, :write, write)}
  end

  # The job a start opens: the one it created when a node created it; else,
  # when a node answered with a live job of the same kind and filter it
  # already ran, that one; else the one a node already had under this id.
  # Nothing, when no node took it.
  defp shown_job(job_id, %Write.Result{outcomes: outcomes}, others) do
    cond do
      Enum.any?(outcomes, &(&1.result == :applied)) -> job_id
      others != [] -> others |> hd() |> elem(1)
      Enum.any?(outcomes, &(&1.result == :unchanged)) -> job_id
      true -> nil
    end
  end

  # ── render ─────────────────────────────────────────────────────────────────

  @impl true
  def render(assigns) do
    dispatch = for {id, %{dispatch: dispatch}} <- assigns.fleet, dispatch != false, do: id
    stale = for id <- dispatch, stale?(assigns.fleet[id]), do: id

    assigns =
      assign(assigns,
        dispatch: Enum.sort(dispatch),
        stale: Enum.sort(stale),
        open_job: assigns.job_id && Enum.find(assigns.jobs, &(&1.id == assigns.job_id))
      )

    ~H"""
    <Layouts.app flash={@flash} socket={@socket} current={:replays}>
      <:header>
        <.page_header title="Replays">
          Jobs that send dead letters, or held hooks, through again. Each node runs its own copy of a job.
          <:action :if={is_nil(@new_kind)}>
            <.link id="replay-new-button" patch={~p"/replays?new=dlq"} class="btn btn-primary btn-sm">
              <.icon name="hero-plus-micro" class="size-4" /> New replay
            </.link>
          </:action>
        </.page_header>
      </:header>

      <div class="space-y-5">
        <.partial_banner
          :if={@stale != [] and @dispatch != []}
          id="replays-partial"
          answered={length(@dispatch) - length(@stale)}
          total={length(@dispatch)}
          missing={@stale}
        />
        <p :if={@stale != [] and @dispatch != []} class="text-sm text-base-content/70">
          The jobs of {names(@stale)} are as the console last read them.
        </p>

        <.data_table
          id="replays"
          rows={@jobs}
          row_id={&"replay-#{&1.id}"}
          row_click={&JS.patch(~p"/replays?#{[job: &1.id]}")}
        >
          <:col :let={job} label="Started">
            <.relative_time :if={job.created_at} id={"replay-at-#{job.id}"} at={job.created_at} />
          </:col>
          <:col :let={job} label="Kind">{kind_word(job)}</:col>
          <:col :let={job} label="Filter">
            <span class="block max-w-80 truncate font-mono text-xs" title={filter_words(job)}>
              {filter_words(job)}
            </span>
          </:col>
          <:col :let={job} label="Nodes">
            <.node_chips nodes={for {id, copy} <- job.nodes, do: {id, {:replay, copy.state}}} />
          </:col>
          <:col :let={job} label="Moved" numeric>{number(job.moved)}</:col>
          <:col :let={job} label="Delivered" numeric>{number(job.delivered)}</:col>
          <:col :let={job} label="Dead" numeric>{number(job.dead)}</:col>
          <:col :let={job} label="Rate" numeric>
            <span class="whitespace-nowrap">{rate_words(job)}</span>
          </:col>
          <:empty>
            <.empty :if={@dispatch == []} id="replays-no-dispatch" icon="hero-arrow-path">
              No node of this fleet runs the dispatch role yet, so none can replay.
            </.empty>
            <.empty :if={@dispatch != []} id="replays-none" icon="hero-arrow-path">
              No replay has run on this fleet. A replay sends dead letters to their sinks again,
              or releases what the quarantine pen holds.
              <:action>
                <.link patch={~p"/replays?new=dlq"} class="btn btn-sm">New replay</.link>
              </:action>
            </.empty>
          </:empty>
        </.data_table>
      </div>

      <.panel :if={@job_id} id="replay-panel" title="Replay job" close={~p"/replays"}>
        <:subtitle><span class="font-mono">{@job_id}</span></:subtitle>
        <.job_detail
          job={@open_job}
          job_id={@job_id}
          write={@write}
          dispatch={@dispatch}
          rate_error={@rate_error}
        />
        <:footer :if={@open_job && @open_job.state in ["running", "paused"]}>
          <.job_actions job={@open_job} write={@write} rate_error={@rate_error} />
        </:footer>
      </.panel>

      <.panel :if={@new_kind} id="replay-new" title="New replay" close={~p"/replays"}>
        <.new_form
          kind={@new_kind}
          form={@form}
          errors={@errors}
          reviewed={@reviewed}
          write={@write}
          query={@query}
        />
      </.panel>

      <.confirm
        :if={@open_job && @open_job.state in ["running", "paused"]}
        id="replay-cancel-confirm"
        title="Cancel this replay?"
        verb="Cancel the job"
        on_confirm="cancel"
      >
        The job stops on {names(
          for {id, copy} <- @open_job.nodes, copy.state in ["running", "paused"], do: id
        )} and cannot be resumed. What it moved stays moved; start a new job for the rest.
      </.confirm>
    </Layouts.app>
    """
  end

  defp stale?(%{status: status, dispatch: dispatch}),
    do: status in [:unreachable, :unauthorized, :connecting] or is_nil(dispatch)

  attr :job, :map, default: nil
  attr :job_id, :string, required: true
  attr :write, :map, default: nil
  attr :dispatch, :list, required: true
  attr :rate_error, :string, default: nil

  defp job_detail(assigns) do
    assigns =
      assign(assigns,
        result: write_for(assigns.write, assigns.job_id),
        lacking:
          if(assigns.job,
            do: assigns.dispatch -- Enum.map(assigns.job.nodes, &elem(&1, 0)),
            else: []
          )
      )

    ~H"""
    <div id="replay-job" class="space-y-5">
      <.write_result :if={@result} id="replay-result" result={@result} retry="retry" />
      <p
        :if={@write && @write.job_id == @job_id && @write.others != []}
        id="replay-others"
        class="flex items-start gap-2 text-sm text-base-content/70"
      >
        <.icon name="hero-information-circle-micro" class="mt-0.5 size-4 shrink-0 text-info" />
        <span>
          <%= for {{node_id, other}, i} <- Enum.with_index(@write.others) do %>
            {if i > 0, do: " "}{node_id} already runs a job with this kind and filter: <.link
              patch={~p"/replays?#{[job: other]}"}
              class="link font-mono"
            >{other}</.link>.
          <% end %>
        </span>
      </p>
      <p
        :if={@write && @write.job_id == @job_id && @write.running}
        role="status"
        class="text-base-content/70"
      >
        Writing to the nodes…
      </p>
      <.error
        :if={@write && @write.job_id == @job_id && @write.error}
        id="replay-write-error"
        title="Nothing was written"
        error={@write.error}
      />

      <%= if @job do %>
        <.kv>
          <:item label="Kind">{kind_word(@job)}</:item>
          <:item label="Filter"><span class="font-mono text-sm">{filter_words(@job)}</span></:item>
          <:item label="State"><.status kind={:replay} state={@job.state} /></:item>
          <:item label="Started">{utc(@job.created_at)}</:item>
          <:item label="Rate">{rate_words(@job)}</:item>
        </.kv>

        <div class="flex flex-wrap gap-3">
          <.stat label="Moved" value={@job.moved} id="replay-moved" />
          <.stat label="Delivered" value={@job.delivered} id="replay-delivered" />
          <.stat label="Dead" value={@job.dead} id="replay-dead" />
        </div>

        <.data_table id="replay-nodes" rows={@job.nodes} row_id={&"replay-node-#{elem(&1, 0)}"}>
          <:col :let={{id, _copy}} label="Node">
            <.link navigate={~p"/nodes/#{id}"} class="link link-hover font-mono">{id}</.link>
          </:col>
          <:col :let={{_id, copy}} label="State">
            <.status kind={:replay} state={copy.state} />
            <span :if={copy.error} class="block max-w-56 text-xs text-base-content/70">{copy.error}</span>
          </:col>
          <:col :let={{_id, copy}} label="Scanned" numeric>{number(copy.scanned)}</:col>
          <:col :let={{_id, copy}} label="Moved" numeric>{number(copy.moved)}</:col>
          <:col :let={{_id, copy}} label="Skipped" numeric>{number(copy.skipped)}</:col>
          <:col :let={{_id, copy}} label="Delivered" numeric>{number(copy.delivered)}</:col>
          <:col :let={{_id, copy}} label="Dead" numeric>{number(copy.dead)}</:col>
        </.data_table>

        <p :if={@lacking != []} id="replay-lacking" class="text-sm text-base-content/70">
          {names(@lacking)} {if length(@lacking) == 1, do: "does", else: "do"} not list this job.
        </p>
      <% else %>
        <.empty id="replay-unknown" icon="hero-arrow-path">
          No node lists this job. A node keeps its 100 newest finished jobs, and a job just
          started appears within a few seconds.
        </.empty>
      <% end %>
    </div>
    """
  end

  attr :job, :map, required: true
  attr :write, :map, default: nil
  attr :rate_error, :string, default: nil

  defp job_actions(assigns) do
    states = Enum.map(assigns.job.nodes, &elem(&1, 1).state)

    assigns =
      assign(assigns,
        running: "running" in states,
        paused: "paused" in states,
        busy: match?(%{running: true}, assigns.write)
      )

    ~H"""
    <button
      :if={@running}
      id="replay-pause"
      type="button"
      class="btn btn-sm"
      phx-click="state"
      phx-value-state="paused"
      disabled={@busy}
    >
      Pause
    </button>
    <button
      :if={@paused}
      id="replay-resume"
      type="button"
      class="btn btn-sm"
      phx-click="state"
      phx-value-state="running"
      disabled={@busy}
    >
      Resume
    </button>
    <button
      id="replay-cancel"
      type="button"
      class="btn btn-sm"
      phx-click={open_confirm("replay-cancel-confirm")}
      disabled={@busy}
    >
      Cancel job
    </button>
    <form id="replay-rate" phx-submit="rate" class="ml-auto flex items-end gap-2">
      <label class="flex flex-col gap-1 text-sm">
        <span class="text-base-content/70">Rate, a second</span>
        <input
          id="replay-rate-input"
          type="number"
          name="rate"
          min="1"
          max="100000"
          step="1"
          value={first_rate(@job)}
          aria-describedby={@rate_error && "replay-rate-error"}
          class="input input-sm w-28 font-mono"
        />
      </label>
      <button type="submit" class="btn btn-sm" disabled={@busy}>Set rate</button>
      <span :if={@rate_error} id="replay-rate-error" class="text-sm">{@rate_error}</span>
    </form>
    """
  end

  attr :kind, :string, required: true
  attr :form, :map, required: true
  attr :errors, :map, required: true
  attr :reviewed, :map, default: nil
  attr :write, :map, default: nil
  attr :query, :map, required: true

  defp new_form(assigns) do
    targets = Replays.targets(assigns.kind)

    assigns =
      assign(assigns,
        targets: targets,
        left_out: Enum.map(Fleet.nodes(), & &1.id) -- (targets.nodes ++ targets.unknown),
        result: start_result(assigns.write),
        classes: @classes,
        reasons: @reasons,
        error_classes: @error_classes,
        since: since_value(assigns.form["since"])
      )

    ~H"""
    <div class="space-y-5">
      <nav aria-label="Kind of replay" class="tabs tabs-border">
        <.link
          :for={{kind, word} <- [{"dlq", "Dead letters"}, {"quarantine", "Quarantine"}]}
          id={"replay-kind-#{kind}"}
          patch={~p"/replays?#{[new: kind] ++ kept(@query)}"}
          aria-current={kind == @kind && "page"}
          class={["tab", kind == @kind && "tab-active"]}
        >
          {word}
        </.link>
      </nav>

      <p class="text-sm text-base-content/70">
        <%= if @kind == "dlq" do %>
          Sends a node's dead letters to their sinks again, at a pace that leaves live traffic
          room. A job touches only what was dead-lettered before it started.
        <% else %>
          Releases what a node's quarantine pen holds: hooks that failed verification, checked
          again, or hooks held for their tenant.
        <% end %>
      </p>

      <.write_result
        :if={@result && @result.status == :failed}
        id="replay-new-result"
        result={@result}
        retry="retry"
      />

      <%= if @reviewed do %>
        <section id="replay-review" class="space-y-3">
          <h3 class="font-semibold">Review</h3>
          <.kv>
            <:item label="Kind">{kind_word(%{kind: @kind, filter: @reviewed})}</:item>
            <:item label="Filter">
              <span class="font-mono text-sm">{filter_words(%{filter: @reviewed, tenant_count: 0})}</span>
            </:item>
            <:item label="Rate">{rate(@reviewed["rate"] || 1000)}</:item>
            <:item label="Runs on">
              <span id="replay-review-nodes">{runs_on(@targets)}</span>
            </:item>
          </.kv>
          <p :if={@left_out != []} id="replay-left-out" class="text-sm text-base-content/70">
            {names(@left_out)} {left_out_words(@kind, length(@left_out))}
          </p>
          <div class="flex gap-2">
            <button
              id="replay-start"
              type="button"
              class="btn btn-primary btn-sm"
              phx-click="start"
              disabled={match?(%{running: true}, @write) or @targets.nodes ++ @targets.unknown == []}
            >
              Start on {plural(length(@targets.nodes ++ @targets.unknown), "node")}
            </button>
            <button id="replay-edit" type="button" class="btn btn-ghost btn-sm" phx-click="edit">
              Edit
            </button>
          </div>
        </section>
      <% else %>
        <.form
          for={to_form(@form, as: :replay)}
          id="replay-form"
          phx-change="form"
          phx-submit="review"
          class="space-y-4"
        >
          <fieldset :if={@kind == "quarantine"} class="space-y-2">
            <legend class="text-sm font-medium">Class</legend>
            <label
              :for={{value, word, sentence} <- @classes}
              class="flex cursor-pointer items-start gap-3"
            >
              <input
                type="radio"
                id={"replay-class-#{value}"}
                name="replay[class]"
                value={value}
                checked={(@form["class"] || "verification") == value}
                class="radio radio-sm mt-0.5"
              />
              <span class="flex flex-col">
                <span class="font-medium">{word}</span>
                <span class="text-sm text-base-content/70">{sentence}</span>
              </span>
            </label>
          </fieldset>

          <.input
            :if={@kind == "quarantine" and @form["class"] == "policy"}
            type="select"
            id="replay-reason"
            name="replay[reason]"
            label="Held"
            value={@form["reason"]}
            prompt="For any reason"
            options={for {value, word} <- @reasons, do: {word, value}}
            errors={List.wrap(@errors["reason"])}
          />

          <.input
            type="text"
            id="replay-tenant"
            name="replay[tenant]"
            label="Tenant"
            value={@form["tenant"]}
            placeholder="Every tenant"
            autocomplete="off"
            errors={List.wrap(@errors["tenant"])}
          />
          <.input
            type="text"
            id="replay-source-id"
            name="replay[source_id]"
            label="Source id"
            value={@form["source_id"]}
            placeholder="Every source"
            autocomplete="off"
            errors={List.wrap(@errors["source_id"])}
          />

          <%= if @kind == "dlq" do %>
            <.input
              type="number"
              id="replay-sink"
              name="replay[sink]"
              label="Sink (its position in the source, 0 the first)"
              value={@form["sink"]}
              min="0"
              placeholder="Every sink"
              errors={List.wrap(@errors["sink"])}
            />
            <.input
              type="select"
              id="replay-error-class"
              name="replay[error_class]"
              label="Error class"
              value={@form["error_class"]}
              prompt="Any class"
              options={for {value, word} <- @error_classes, do: {word, value}}
              errors={List.wrap(@errors["error_class"])}
            />
            <.input
              type="datetime-local"
              id="replay-since"
              name="replay[since]"
              label="Dead-lettered since (UTC)"
              value={@since}
              step="1"
              errors={List.wrap(@errors["since"])}
            />
          <% end %>

          <div class="flex flex-wrap gap-4">
            <.input
              type="number"
              id="replay-rate-new"
              name="replay[rate]"
              label="Rate, a second"
              value={@form["rate"]}
              placeholder="1000"
              min="1"
              max="100000"
              errors={List.wrap(@errors["rate"])}
            />
            <.input
              type="number"
              id="replay-max-lag"
              name="replay[max_lag_ms]"
              label="Slows down past a lag of (ms)"
              value={@form["max_lag_ms"]}
              placeholder="2000"
              min="100"
              max="600000"
              errors={List.wrap(@errors["max_lag_ms"])}
            />
          </div>

          <button id="replay-review-button" type="submit" class="btn btn-sm" disabled={@errors != %{}}>
            Review
          </button>
        </.form>
      <% end %>
    </div>
    """
  end

  # The address's prefill a switch of kind keeps.
  defp kept(query), do: for(key <- ~w(tenant source_id), value = query[key], do: {key, value})

  defp write_for(%{job_id: id, result: %Write.Result{} = result}, id), do: result
  defp write_for(_write, _id), do: nil

  defp start_result(%{action: {:start, _spec, _id}, result: %Write.Result{} = result}), do: result
  defp start_result(_write), do: nil

  # ── words ──────────────────────────────────────────────────────────────────

  @doc false
  def kind_word(%{kind: "dlq"}), do: "Dead letters"
  def kind_word(%{kind: "quarantine", filter: %{"class" => "policy"}}), do: "Quarantine (policy)"
  def kind_word(%{kind: "quarantine"}), do: "Quarantine (verification)"
  def kind_word(%{kind: "archive"}), do: "Archive"
  def kind_word(%{kind: "lifecycle"}), do: "Lifecycle events"
  def kind_word(%{kind: kind}), do: kind

  @doc false
  # A job's filter in words, as one line.
  def filter_words(%{filter: filter} = job) do
    parts =
      [
        tenants(filter, Map.get(job, :tenant_count, 0)),
        filter["source_id"] && "source #{filter["source_id"]}",
        is_integer(filter["sink"]) && "sink #{filter["sink"]}",
        filter["error_class"],
        filter["reason"] && reason_word(filter["reason"]),
        filter["id"] && "hook #{filter["id"]}",
        is_integer(filter["since"]) && "since #{utc(filter["since"])}",
        is_integer(filter["until"]) && "until #{utc(filter["until"])}",
        is_integer(filter["from"]) && "from #{utc(filter["from"])}",
        is_integer(filter["to"]) && "to #{utc(filter["to"])}"
      ]
      |> Enum.filter(&is_binary/1)

    if parts == [], do: "Everything", else: Enum.join(parts, " · ")
  end

  defp tenants(%{"tenant" => tenant}, _count) when is_binary(tenant), do: "tenant #{tenant}"
  defp tenants(%{"tenants" => [one]}, count) when count <= 1, do: "tenant #{one}"

  defp tenants(%{"tenants" => [_ | _] = tenants}, count) do
    more = max(count - length(tenants), 0)
    "tenants " <> Enum.join(tenants, ", ") <> if(more > 0, do: " and #{more} more", else: "")
  end

  defp tenants(_filter, _count), do: nil

  defp reason_word(reason) do
    case List.keyfind(@reasons, reason, 0) do
      {_reason, word} -> String.downcase(word)
      nil -> reason
    end
  end

  defp rate_words(%{nodes: nodes}) do
    case nodes |> Enum.map(&elem(&1, 1).rate) |> Enum.reject(&is_nil/1) |> Enum.uniq() do
      [] -> "—"
      [one] -> rate(one)
      rates -> Enum.map_join(rates, ", ", &rate/1)
    end
  end

  defp first_rate(%{nodes: nodes}), do: Enum.find_value(nodes, &elem(&1, 1).rate)

  defp rate(nil), do: "—"
  defp rate(n), do: "#{number(n)}/s"

  defp runs_on(%{nodes: [], unknown: []}), do: "No node: none runs the roles this job needs."

  defp runs_on(%{nodes: nodes, unknown: unknown}) do
    known = if nodes != [], do: names(nodes)

    unknown =
      if unknown != [],
        do: "#{names(unknown)}, whose roles are not known yet, which refuses it if it cannot"

    Enum.reject([known, unknown], &is_nil/1) |> Enum.join(", and ")
  end

  defp left_out_words("dlq", 1),
    do: "does not run the dispatch role, so it keeps no dead letters."

  defp left_out_words("dlq", _n),
    do: "do not run the dispatch role, so they keep no dead letters."

  defp left_out_words(_quarantine, 1),
    do: "cannot release its pen: it needs both the edge and the dispatch role, and a disk queue."

  defp left_out_words(_quarantine, _n),
    do:
      "cannot release their pens: each needs both the edge and the dispatch role, and a disk queue."

  defp utc(ms) when is_integer(ms) do
    case DateTime.from_unix(ms, :millisecond) do
      {:ok, at} -> Calendar.strftime(at, "%Y-%m-%d %H:%M:%S UTC")
      {:error, _reason} -> Integer.to_string(ms)
    end
  end

  defp utc(_ms), do: "—"

  defp since_value(nil), do: nil

  defp since_value(ms) do
    with {ms, ""} <- Integer.parse(ms),
         {:ok, at} <- DateTime.from_unix(ms, :millisecond) do
      at |> DateTime.to_naive() |> NaiveDateTime.truncate(:second) |> NaiveDateTime.to_iso8601()
    else
      _other -> nil
    end
  end

  defp plural(1, noun), do: "1 #{noun}"
  defp plural(n, noun), do: "#{n} #{noun}s"

  defp names([]), do: "no node"
  defp names([one]), do: one
  defp names(ids), do: Enum.join(Enum.drop(ids, -1), ", ") <> " and " <> List.last(ids)
end
