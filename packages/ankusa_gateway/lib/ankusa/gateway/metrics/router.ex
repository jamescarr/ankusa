defmodule Ankusa.Gateway.Metrics.Router do
  @moduledoc """
  The gateway's metrics listener (`metrics.enabled`, default port 4004):

    * `GET /health` — liveness: `200 {"status":"ok"}`.
    * `GET /ready` — readiness (`Ankusa.Gateway.Health`), as the gateway's own
      listener answers it: `200`, or `503` with `retry-after: 1`.
    * `GET /metrics` — the Prometheus text exposition of the gateway's series
      (`Ankusa.Gateway.Metrics.scrape/1`).
    * anything else — `404 {"error":"not_found"}`.

  A scraper or a kubelet probe gets a route to those three and none to the
  claims or objects API. Like every listener it carries no authentication of
  its own: bind it to an interface only the scraper reaches, or give it a
  `metrics.tls` block with `verify: :verify_peer`.

  Mount it with the instance it serves: `plug: {Ankusa.Gateway.Metrics.Router,
  [instance: :default]}`.
  """

  use Plug.Router, copy_opts_to_assign: :ankusa_opts

  alias Ankusa.Gateway.Http

  plug(:match)
  plug(:dispatch)

  get "/health" do
    Http.send_json(conn, 200, %{status: "ok"})
  end

  get "/ready" do
    case Ankusa.Gateway.Health.ready(instance(conn)) do
      {:ok, body} ->
        Http.send_json(conn, 200, body)

      {:error, body} ->
        conn
        |> Plug.Conn.put_resp_header("retry-after", "1")
        |> Http.send_json(503, body)
    end
  end

  get "/metrics" do
    conn
    # Prometheus's text exposition format version is a parameter, not a
    # charset: the header is written verbatim.
    |> Plug.Conn.put_resp_header("content-type", "text/plain; version=0.0.4")
    |> Plug.Conn.send_resp(200, Ankusa.Gateway.Metrics.scrape(instance(conn)))
  end

  match _ do
    Http.send_json(conn, 404, %{error: "not_found"})
  end

  defp instance(%Plug.Conn{} = conn),
    do: Keyword.get(conn.assigns[:ankusa_opts] || [], :instance, :default)
end
