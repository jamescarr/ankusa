defmodule AnkusaGatewayServer.TracingTest do
  # Starts and stops the OpenTelemetry SDK, which is global to the VM.
  use ExUnit.Case, async: false

  alias AnkusaGatewayServer.Tracing

  @on %{enabled: true, otlp_endpoint: "http://127.0.0.1:1", sample_ratio: 0.5}
  @service %{name: "ankusa-gateway", version: "0.0.0"}

  test "tracing off starts nothing: the API stays a no-op" do
    assert Tracing.start(%{@on | enabled: false}, @service) == :ok

    assert {:otel_tracer_noop, _} = tracer()
    refute List.keymember?(Application.started_applications(), :opentelemetry, 0)
  end

  test "the SDK environment is a parent-based sampler over the ratio, an OTLP/HTTP exporter" do
    assert Tracing.sdk_env(@on, @service)[:sampler] ==
             {:parent_based, %{root: {:trace_id_ratio_based, 0.5}}}

    assert Tracing.sdk_env(@on, @service)[:traces_exporter] == {:opentelemetry_exporter, %{}}
    assert Tracing.sdk_env(@on, @service)[:resource].service == @service

    assert Tracing.exporter_env(@on) ==
             [otlp_protocol: :http_protobuf, otlp_endpoint: "http://127.0.0.1:1"]
  end

  describe "tracing on" do
    setup do
      on_exit(fn ->
        Application.stop(:opentelemetry)
        Application.stop(:opentelemetry_exporter)

        # The SDK parks its tracers in `:persistent_term`; left behind they point
        # at a dead provider.
        for {key, _value} <- :persistent_term.get(),
            match?({:opentelemetry, _, :tracer, _}, key) or
              key == {:opentelemetry, :otel_module_to_application_key},
            do: :persistent_term.erase(key)

        for key <- [:sampler, :processors, :traces_exporter, :resource],
            do: Application.delete_env(:opentelemetry, key)

        for key <- [:otlp_protocol, :otlp_endpoint],
            do: Application.delete_env(:opentelemetry_exporter, key)
      end)
    end

    test "starts the SDK and the exporter, and spans are recorded" do
      assert Tracing.start(@on, @service) == :ok

      refute match?({:otel_tracer_noop, _}, tracer())

      assert Application.fetch_env!(:opentelemetry_exporter, :otlp_endpoint) ==
               "http://127.0.0.1:1"

      assert Application.fetch_env!(:opentelemetry, :sampler) ==
               Tracing.sdk_env(@on, @service)[:sampler]

      # A span is real: it has valid ids, and a context to store on a hook.
      carrier =
        :otel_tracer.with_span(tracer(), "ankusa.test", %{}, fn _span_ctx ->
          :otel_propagator_text_map.inject_from(
            :otel_ctx.get_current(),
            :otel_propagator_trace_context,
            []
          )
        end)

      assert {"traceparent", "00-" <> _} = List.keyfind(carrier, "traceparent", 0)
    end
  end

  # The tracer a library module gets: the no-op one until an SDK is started.
  defp tracer, do: :opentelemetry.get_application_tracer(__MODULE__)
end
