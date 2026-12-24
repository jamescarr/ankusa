defmodule Ankusa.Sink.Messaging do
  @moduledoc """
  What a queue-style sink shares: `use` it, implement `c:publish/4`, and the
  sink is an `Ankusa.Sink` whose `deliver/3` encodes the hook as
  `Ankusa.Sink.Message` (inline up to `:inline_max_bytes`, a claim ticket
  above it — `c:Ankusa.Sink.inline_max_bytes/1` is implemented for you) and
  hands the payload to `publish/4`. Everything transport-specific — the
  destination, headers (`Ankusa.Sink.Message.headers/2` /
  `Ankusa.Sink.Message.attributes/2`), the size gate
  (`Ankusa.Sink.Message.fits/2`), the connection (`Ankusa.Sink.Connections`)
  and the error classes — is the sink's. `durable?/1` and `describe/2` are
  still the sink's to add.

      defmodule MyApp.Sink.Queue do
        use Ankusa.Sink.Messaging

        @impl true
        def publish(payload, env, _ctx, opts) do
          MyApp.Queue.send(Keyword.fetch!(opts, :queue), payload, message_id: env.id)
        end
      end

  An option that may differ per hook — a routing key, a subject, a record key
  — is a `t:per_hook/1`: one string for every hook, a function of the
  `Ankusa.Envelope`, or a `{{ var }}` template the YAML loader and the admin
  API can state (`Ankusa.Sink.Template`, compiled when the source is built).
  `resolve/2` is its value for one hook and `static/1` the value a
  `describe/2` can name (`nil` when a function or a template computes it).
  `endpoints/1` reads a broker list in every shape an adapter accepts: a list
  of `"host:port"` strings or `{host, port}` tuples, or one comma-separated
  string from a YAML loader.

  A sink that needs its own `deliver/3` implements `Ankusa.Sink` directly
  instead, as `Ankusa.Sink.Http` does.
  """

  alias Ankusa.Envelope
  alias Ankusa.Sink.Message

  @doc """
  Publish `payload`, the encoded `Ankusa.Sink.Message` for `env`. `:ok` only
  once the transport confirmed it; otherwise `{:error, reason}` in the classes
  `Ankusa.Sink` documents.
  """
  @callback publish(payload :: binary(), Envelope.t(), Ankusa.Sink.ctx(), opts :: keyword()) ::
              :ok | {:error, Ankusa.Sink.failure()}

  @doc """
  The largest message this sink publishes. Implemented for you: the
  `:max_message_bytes` option, default 1 MiB (`Ankusa.Sink.Message.max_bytes/1`).
  Override it for a transport with another limit or another option name.

  `Ankusa.Sink.Message.encode/4` checks the message against it before
  `publish/4` runs: a message over it goes to the claim check, and a body that
  is over it by itself is `{:error, {:permanent, {:message_too_large, size,
  max}}}` without a publish. A transport that counts more than the payload
  (a key, attributes) still gates its own total with
  `Ankusa.Sink.Message.fits/2`.
  """
  @callback max_message_bytes(opts :: keyword()) :: pos_integer()

  defmacro __using__(_opts) do
    quote do
      @behaviour Ankusa.Sink
      @behaviour Ankusa.Sink.Messaging

      @impl Ankusa.Sink
      def deliver(%Ankusa.Envelope{} = env, ctx, opts),
        do: Ankusa.Sink.Messaging.deliver(__MODULE__, env, ctx, opts)

      @impl Ankusa.Sink
      def inline_max_bytes(opts), do: Ankusa.Sink.Message.inline_max_bytes(opts)

      @impl Ankusa.Sink.Messaging
      def max_message_bytes(opts), do: Ankusa.Sink.Message.max_bytes(opts)

      defoverridable max_message_bytes: 1
    end
  end

  @doc """
  Raise `ArgumentError` for the first option of `opts` written under a name
  `renamed` (`old: :new`) lists. A sink's `c:Ankusa.Sink.validate_opts!/1` calls
  it for an option that was renamed, so the old spelling is refused instead of
  ignored (a dropped `ssl: true` would connect in plaintext).
  """
  @spec refuse_renamed!(module(), keyword(), [{atom(), atom()}]) :: :ok
  def refuse_renamed!(mod, opts, renamed) do
    Enum.each(renamed, fn {old, new} ->
      if Keyword.has_key?(opts, old),
        do: raise(ArgumentError, "#{inspect(mod)}: #{old} was renamed #{new}")
    end)
  end

  @doc """
  `c:Ankusa.Sink.deliver/3` for a sink that `use`s this module: encode, then
  `mod.publish/4`. A failed claim check-in is `{:error, {:claim_check,
  reason}}`, and a message over `c:max_message_bytes/1` that no claim check can
  shrink is `{:error, {:permanent, {:message_too_large, size, max}}}`;
  `publish/4` never runs for either.
  """
  @spec deliver(module(), Envelope.t(), Ankusa.Sink.ctx(), keyword()) :: :ok | {:error, term()}
  def deliver(mod, %Envelope{} = env, ctx, opts) do
    with {:ok, payload} <-
           Message.encode(env, ctx, Message.inline_max_bytes(opts), mod.max_message_bytes(opts)),
         do: mod.publish(payload, env, ctx, opts)
  end

  @typedoc """
  A sink option that is one value for every hook, a function of the hook, or a
  compiled `Ankusa.Sink.Template`.
  """
  @type per_hook(value) :: value | (Envelope.t() -> value) | Ankusa.Sink.Template.t()

  @doc """
  A `t:per_hook/1` option's value for `env`; `nil` stays `nil`. A template whose
  variable has no value and no fallback raises `Ankusa.Sink.Template.MissingError`,
  which `Ankusa.Sink.safe_deliver/4` turns into a permanent failure.
  """
  @spec resolve(per_hook(String.t()) | nil, Envelope.t()) :: String.t() | nil
  def resolve(nil, _env), do: nil
  def resolve(value, _env) when is_binary(value), do: value
  def resolve(fun, %Envelope{} = env) when is_function(fun, 1), do: fun.(env)

  def resolve({:template, _parts} = template, %Envelope{} = env) do
    case Ankusa.Sink.Template.render(template, env) do
      {:ok, value} -> value
      {:error, {:template_missing, var}} -> raise Ankusa.Sink.Template.MissingError, var: var
    end
  end

  @doc """
  The one value a `t:per_hook/1` option has for every hook, or `nil` when a
  function or a template computes it, so a description cannot name it.
  """
  @spec static(per_hook(String.t()) | nil) :: String.t() | nil
  def static(value) when is_binary(value), do: value
  def static(_fun_or_nil), do: nil

  @doc """
  Broker endpoints as `{host, port}` pairs with an integer port, from a list
  of `"host:port"` strings and/or `{host, port}` tuples, or one
  comma-separated `"host:port,host:port"` string (what a YAML loader hands
  over). Raises `ArgumentError` on an entry with no port.
  """
  @spec endpoints(String.t() | [String.t() | {String.t() | charlist(), pos_integer()}]) ::
          [{String.t(), pos_integer()}]
  def endpoints(servers) when is_binary(servers) do
    servers
    |> String.split(",")
    |> Enum.map(&String.trim/1)
    |> Enum.reject(&(&1 == ""))
    |> endpoints()
  end

  def endpoints(servers) when is_list(servers), do: Enum.map(servers, &endpoint/1)

  defp endpoint({host, port}) when is_integer(port) and port > 0, do: {to_string(host), port}

  defp endpoint(host_port) when is_binary(host_port) do
    case String.split(host_port, ":", parts: 2) do
      [host, port] when host != "" ->
        {host, String.to_integer(port)}

      _ ->
        raise ArgumentError, "expected \"host:port\" or {host, port}, got: #{inspect(host_port)}"
    end
  end

  defp endpoint(other),
    do: raise(ArgumentError, "expected \"host:port\" or {host, port}, got: #{inspect(other)}")
end
