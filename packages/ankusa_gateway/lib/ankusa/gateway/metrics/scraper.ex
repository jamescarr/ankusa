defmodule Ankusa.Gateway.Metrics.Scraper do
  @moduledoc """
  The one process that renders a standalone gateway's metrics
  (`Ankusa.Gateway.Metrics.scrape/1`), and folds the reporter's histogram
  samples when nobody scrapes.

  `TelemetryMetricsPrometheus.Core` records a distribution observation as one
  row in an ETS table and aggregates those rows into buckets only when a scrape
  renders them. A gateway with `metrics.enabled` and nothing scraping it would
  keep every request, authorization and read sample since boot. So this process
  renders on its own, discarding the text, once 15 seconds have gone by without
  a scrape: that drains the samples into their buckets. A gateway that is
  scraped at least that often never renders for this reason.

  The fold must not run beside a scrape: the reporter's aggregation is a
  read-add-write per bucket row, and two renders interleaving would lose
  samples. That is the second reason every scrape goes through this process: it
  renders one at a time.

  A render that raises fails the caller (`scrape/1` re-raises there), not this
  process. A failed fold is logged and tried again at the next one.

  A node that runs Ankusa core has its own scraper for its own reporter; this one
  is for a gateway that runs without a core node, which has no gauge interval to
  take the fold period from.
  """

  use GenServer

  require Logger

  alias Ankusa.Gateway.Metrics

  @fold_ms 15_000
  @scrape_timeout 30_000

  @spec child_spec(keyword()) :: Supervisor.child_spec()
  def child_spec(opts) do
    instance = Keyword.fetch!(opts, :instance)
    %{id: {__MODULE__, instance}, start: {__MODULE__, :start_link, [instance]}}
  end

  @spec start_link(atom()) :: GenServer.on_start()
  def start_link(instance),
    do:
      GenServer.start_link(__MODULE__, instance,
        name: Ankusa.Gateway.via(instance, :metrics_scraper)
      )

  @doc "Render `instance`'s standalone reporter in Prometheus text exposition format."
  @spec scrape(atom()) :: String.t()
  def scrape(instance) do
    case GenServer.call(
           Ankusa.Gateway.via(instance, :metrics_scraper),
           :scrape,
           @scrape_timeout
         ) do
      {:ok, text} -> text
      {:error, kind, reason, stacktrace} -> :erlang.raise(kind, reason, stacktrace)
    end
  end

  @impl true
  def init(instance) do
    Process.send_after(self(), :fold, @fold_ms)
    {:ok, %{instance: instance, scraped_at: now()}}
  end

  @impl true
  def handle_call(:scrape, _from, state) do
    {:reply, render(state.instance), %{state | scraped_at: now()}}
  end

  @impl true
  def handle_info(:fold, state) do
    state =
      if now() - state.scraped_at >= @fold_ms do
        case render(state.instance) do
          {:ok, _text} ->
            :ok

          {:error, kind, reason, _stacktrace} ->
            Logger.warning(
              "[ankusa] gateway metrics fold failed: #{Exception.format_banner(kind, reason)}"
            )
        end

        %{state | scraped_at: now()}
      else
        state
      end

    Process.send_after(self(), :fold, @fold_ms)
    {:noreply, state}
  end

  defp render(instance) do
    {:ok, TelemetryMetricsPrometheus.Core.scrape(Metrics.reporter_name(instance))}
  catch
    kind, reason -> {:error, kind, reason, __STACKTRACE__}
  end

  defp now, do: System.monotonic_time(:millisecond)
end
