# DLQ-2: a dead letter on the wire (ADR 0009 §2), the encoder called directly
# and one HTTP delivery to a listener on loopback.
#
#   * `Ankusa.Sink.Message.encode/4` with `ctx.dead_letter` writes a
#     `dead_letter` object of exactly `attempts`, `dead_lettered_at`,
#     `error_class`, `reason` and `sink`; the same hook without one has no
#     `dead_letter` key and is otherwise the same message;
#   * a reason of 5 000 bytes arrives as 1 024;
#   * `Ankusa.Sink.Http.deliver/3`, under an egress policy that admits
#     `127.0.0.0/8` over plain http, sends the five `x-ankusa-dead-*` headers,
#     and a reason holding a newline and a non-ASCII character arrives as
#     printable ASCII.

defmodule Bench.TenantDrill.DeadLetterMessage.Listener do
  @moduledoc false
  # Sends the request headers to the case's process and answers 200.
  @behaviour Plug

  @impl true
  def init(opts), do: opts

  @impl true
  def call(conn, opts) do
    send(Keyword.fetch!(opts, :pid), {:dead_letter_headers, conn.req_headers})
    Plug.Conn.send_resp(conn, 200, "ok")
  end
end

fn ->
  alias Ankusa.Sink.{Http, Message}

  dead = %{
    sink: 1,
    error_class: :permanent,
    reason: "{:sink, Ankusa.Sink.Http, {:status, 410}}",
    attempts: 3,
    dead_lettered_at: 1_737_500_000_500
  }

  env = Bench.TenantDrill.envelope("acme")
  ctx = %{source_id: "demo", tenant_id: "acme", attempt: 1}

  {:ok, with_json} = Message.encode(env, Map.put(ctx, :dead_letter, dead), 65_536)
  {:ok, without_json} = Message.encode(env, ctx, 65_536)
  with_dead = JSON.decode!(with_json)
  without = JSON.decode!(without_json)
  keys = with_dead |> Map.get("dead_letter", %{}) |> Map.keys() |> Enum.sort()

  long = %{dead | reason: String.duplicate("r", 5000)}
  {:ok, long_json} = Message.encode(env, Map.put(ctx, :dead_letter, long), 65_536)
  reason_bytes = long_json |> JSON.decode!() |> get_in(["dead_letter", "reason"]) |> byte_size()

  instance = :"drill_dead_letter_#{System.unique_integer([:positive])}"

  Ankusa.put_config(
    Ankusa.Config.new(
      instance: instance,
      egress: %{allow_insecure_http: true, allow_cidrs: ["127.0.0.0/8"]}
    )
  )

  {:ok, listener} =
    Bandit.start_link(
      plug: {Bench.TenantDrill.DeadLetterMessage.Listener, pid: self()},
      scheme: :http,
      ip: {127, 0, 0, 1},
      port: 0
    )

  try do
    {:ok, {_ip, port}} = ThousandIsland.listener_info(listener)
    http_dead = %{dead | reason: "boom\nat line 2 — é"}

    delivered =
      Http.deliver(
        env,
        Map.merge(ctx, %{instance: instance, dead_letter: http_dead}),
        url: "http://127.0.0.1:#{port}/dead",
        allow_unsigned: true
      )

    headers =
      receive do
        {:dead_letter_headers, headers} -> headers
      after
        5_000 -> []
      end

    dead_headers =
      Enum.filter(headers, fn {name, _} -> String.starts_with?(name, "x-ankusa-dead-") end)

    reason_header = headers |> List.keyfind("x-ankusa-dead-reason", 0, {nil, ""}) |> elem(1)

    ascii? =
      reason_header != "" and Enum.all?(:binary.bin_to_list(reason_header), &(&1 in 0x20..0x7E))

    checks = [
      {keys == ~w(attempts dead_lettered_at error_class reason sink),
       "the dead letter's keys are #{inspect(keys)}"},
      {with_dead["dead_letter"]["error_class"] == "permanent" and
         with_dead["dead_letter"]["sink"] == 1,
       "the dead letter is #{inspect(with_dead["dead_letter"])}"},
      {not Map.has_key?(without, "dead_letter"),
       "the message without a dead letter has #{inspect(without["dead_letter"])}"},
      {Map.delete(with_dead, "dead_letter") == without,
       "the dead letter's message differs from the plain one beyond dead_letter"},
      {reason_bytes == 1024, "a 5 000-byte reason arrived as #{reason_bytes} bytes"},
      {delivered == :ok, "the HTTP delivery answered #{inspect(delivered)}"},
      {length(dead_headers) == 5, "the HTTP delivery carried #{inspect(dead_headers)}"},
      {ascii? and reason_header == "boom?at line 2 ??? ??",
       "x-ankusa-dead-reason arrived as #{inspect(reason_header)}"}
    ]

    case Enum.find(checks, fn {ok?, _why} -> not ok? end) do
      nil ->
        {:ok,
         keys: keys,
         without: if(Map.has_key?(without, "dead_letter"), do: "present", else: "absent"),
         reason_bytes: reason_bytes,
         http_headers: length(dead_headers),
         reason_header: if(ascii?, do: "ascii", else: "binary")}

      {false, why} ->
        {:error, why}
    end
  after
    Supervisor.stop(listener)
    :persistent_term.erase({Ankusa, :config, instance})
  end
end
