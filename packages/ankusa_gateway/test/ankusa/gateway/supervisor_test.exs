defmodule Ankusa.Gateway.SupervisorTest do
  @moduledoc """
  The gateway as an embedder starts it, `{Ankusa.Gateway, config}` alone, over
  real sockets: its own claim engine, its own metrics listener, its failure
  domains, draining, and `claim_check: :external` reading through an engine
  something else configured.
  """

  use ExUnit.Case, async: false

  import Ankusa.Gateway.TestHelpers

  alias Ankusa.Gateway.BlobStore.LocalFS
  alias Ankusa.Gateway.ClaimCheck
  alias Ankusa.Gateway.ClaimCheck.Ref

  defp get(port, path), do: Req.get!("http://127.0.0.1:#{port}#{path}", retry: false)

  defp start(opts \\ []) do
    metrics_port = free_port()
    port = free_port()

    gateway =
      gateway_config(
        [port: port, metrics: [enabled: true, port: metrics_port]] ++
          Keyword.put_new(opts, :listener, drain_delay_ms: 0)
      )

    start_supervised!({Ankusa.Gateway, gateway})
    %{inst: gateway.instance, port: port, metrics_port: metrics_port}
  end

  @tag :capture_log
  test "standalone: health, readiness and the metrics of a claim request over real sockets" do
    %{inst: inst, port: port, metrics_port: metrics_port} = start()

    assert %{status: 200, body: %{"status" => "ok"}} = get(port, "/health")

    assert %{status: 200, body: %{"gateway" => "ok", "status" => "ready"} = ready} =
             get(port, "/ready")

    assert ready["instance"] == to_string(inst)

    {:ok, claims} = ClaimCheck.check_in(inst, "acme", [%{id: "a", body: "hello"}])
    assert %{status: 200, body: "hello"} = get(port, Ref.path(claims["a"].ref))

    scrape = get(metrics_port, "/metrics")
    assert scrape.status == 200
    assert Req.Response.get_header(scrape, "content-type") == ["text/plain; version=0.0.4"]

    assert scrape.body =~
             ~r/ankusa_gateway_requests_total\{api="claims",instance="#{inst}",status="200"\} 1/

    assert scrape.body =~ "ankusa_gateway_request_duration_seconds_bucket{"
    assert scrape.body =~ "ankusa_claim_check_reads_total{"
  end

  @tag :capture_log
  test "the metrics listener serves the probes and nothing else" do
    %{metrics_port: metrics_port} = start()

    assert %{status: 200, body: %{"status" => "ok"}} = get(metrics_port, "/health")

    assert %{status: 200, body: %{"gateway" => "ok", "status" => "ready"}} =
             get(metrics_port, "/ready")

    assert %{status: 404, body: %{"error" => "not_found"}} =
             get(metrics_port, "/v1/claims/acme/01M39VMD8RA3C5HR4RBV67Y002")
  end

  @tag :capture_log
  test "the gateway's failure domains, under its own supervisor" do
    %{inst: inst} = start()
    assert is_pid(Ankusa.Gateway.whereis(inst, :gateway))

    for domain <- [:gateway, :metrics, :metrics_listener] do
      assert is_pid(Ankusa.Gateway.Isolated.subtree(inst, domain)), "#{domain}"
    end
  end

  @tag :capture_log
  test "without metrics.enabled there is no metrics domain" do
    gateway = gateway_config(port: 0)
    start_supervised!({Ankusa.Gateway, gateway})

    assert is_pid(Ankusa.Gateway.Isolated.subtree(gateway.instance, :gateway))
    assert Ankusa.Gateway.Isolated.subtree(gateway.instance, :metrics) == nil
    assert Ankusa.Gateway.Isolated.subtree(gateway.instance, :metrics_listener) == nil
  end

  @tag :capture_log
  test "drain/1 turns /ready to 503 draining; a restart clears it" do
    %{inst: inst, port: port} = start()

    assert :ok = Ankusa.Gateway.drain(inst)

    assert %{status: 503, body: body} = get(port, "/ready")

    assert %{
             "status" => "draining",
             "drain" => "draining",
             "reasons" => %{"drain" => "shutting_down"}
           } = body

    stop_supervised!({Ankusa.Gateway, inst})
    start_supervised!({Ankusa.Gateway, Ankusa.Gateway.config(inst)})
    assert %{status: 200} = get(port, "/ready")
  end

  test "drain/1 of a gateway never configured is :ok at once" do
    assert :ok = Ankusa.Gateway.drain(unique_instance())
  end

  test "claim_check: :external without the engine's config raises" do
    inst = unique_instance()
    config = gateway_config(instance: inst, port: 0, claim_check: :external)

    assert {:error, {{%ArgumentError{message: message}, _stack}, _spec}} =
             start_supervised({Ankusa.Gateway, config})

    assert message ==
             "Ankusa.Gateway: claim_check: :external needs the claim engine of #{inst}: " <>
               "start the Ankusa instance of that name first, or give the gateway its own " <>
               "claim_check"
  end

  @tag :capture_log
  test "claim_check: :external reads through the engine something else configured" do
    inst = unique_instance()
    dir = unique_data_dir(inst)
    on_exit(fn -> File.rm_rf(dir) end)

    engine = ClaimCheck.Config.new(instance: inst, blob_stores: [{LocalFS, root: dir}])
    ClaimCheck.put_config(engine)
    start_supervised!({ClaimCheck.Stores, instance: inst})

    port = free_port()
    gateway = gateway_config(instance: inst, port: port, claim_check: :external)
    start_supervised!({Ankusa.Gateway, gateway})

    {:ok, claims} = ClaimCheck.check_in(inst, "acme", [%{id: "a", body: "hello"}])
    assert %{status: 200, body: "hello"} = get(port, Ref.path(claims["a"].ref))
  end
end
