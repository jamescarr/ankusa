defmodule Ankusa.Metrics.Scraper do
  @moduledoc """
  The one process that renders an instance's metrics (`Ankusa.Metrics.scrape/1`),
  and folds the reporter's histogram samples when nobody scrapes.

  `TelemetryMetricsPrometheus.Core` records a distribution observation as one
  row in an ETS table and aggregates those rows into buckets only when a scrape
  renders them. A node with the admin API on and nothing scraping it (the
  server image's default until Prometheus is pointed at it) would keep every
  ingest, attempt, delivery, commit and fsync sample since boot. So this process
  renders on its own, discarding the text, once `admin.gauge_interval_ms` has
  gone by without a scrape: that drains the samples into their buckets. A node
  that is scraped at least once per interval never renders for this reason.

  The fold must not run beside a scrape: the reporter's aggregation is a
  read-add-write per bucket row, and two renders interleaving would lose
  samples. That is the second reason every scrape goes through this process: it
  renders one at a time.

  A render that raises fails the caller (`scrape/1` re-raises there), not this
  process: a crash would restart the reporter beside it and empty every series.
  A failed fold is logged and tried again on the next interval.
  """

  use GenServer

  require Logger

  alias Ankusa.Metrics

  @scrape_timeout 30_000

  @spec child_spec(keyword()) :: Supervisor.child_spec()
  def child_spec(opts) do
    instance = Keyword.fetch!(opts, :instance)
    %{id: {__MODULE__, instance}, start: {__MODULE__, :start_link, [instance]}}
  end

  @spec start_link(atom()) :: GenServer.on_start()
  def start_link(instance),
    do: GenServer.start_link(__MODULE__, instance, name: Ankusa.via(instance, :metrics_scraper))

  @doc "Render `instance`'s metrics in Prometheus text exposition format."
  @spec scrape(atom()) :: String.t()
  def scrape(instance) do
    case GenServer.call(Ankusa.via(instance, :metrics_scraper), :scrape, @scrape_timeout) do
      {:ok, text} -> text
      {:error, kind, reason, stacktrace} -> :erlang.raise(kind, reason, stacktrace)
    end
  end

  @impl true
  def init(instance) do
    state = %{instance: instance, scraped_at: now()}
    arm(state)
    {:ok, state}
  end

  @impl true
  def handle_call(:scrape, _from, state) do
    {:reply, render(state.instance), %{state | scraped_at: now()}}
  end

  @impl true
  def handle_info(:fold, state) do
    state =
      if now() - state.scraped_at >= interval(state.instance) do
        case render(state.instance) do
          {:ok, _text} ->
            :ok

          {:error, kind, reason, _stacktrace} ->
            Logger.warning(
              "[ankusa] metrics fold failed: #{Exception.format_banner(kind, reason)}"
            )
        end

        %{state | scraped_at: now()}
      else
        state
      end

    arm(state)
    {:noreply, state}
  end

  # `admin.gauge_interval_ms` is read at every arming, so a config reload that
  # changes it applies from the next one.
  defp arm(state), do: Process.send_after(self(), :fold, interval(state.instance))

  defp interval(instance), do: Ankusa.config(instance).admin.gauge_interval_ms

  defp render(instance) do
    {:ok, TelemetryMetricsPrometheus.Core.scrape(Metrics.reporter_name(instance))}
  catch
    kind, reason -> {:error, kind, reason, __STACKTRACE__}
  end

  defp now, do: System.monotonic_time(:millisecond)
end
