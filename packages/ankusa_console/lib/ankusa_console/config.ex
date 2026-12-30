defmodule AnkusaConsole.Config do
  @moduledoc """
  The console's configuration: environment variables, checked once at boot.

  `load/1` turns a map of them into a `%AnkusaConsole.Config{}` or the one
  sentence that says what is wrong; it reads no other variable than the ones
  `variables/0` lists. `AnkusaConsole.Application` calls `load_or_halt!/0`
  before anything starts: its source is the application env `:env` when it is
  set (`config/dev.exs` and `config/test.exs` point it at the test fleet),
  else the process environment, and a bad one prints `config error: <message>`
  on stderr and exits 78 (`EX_CONFIG`).

  | Variable | Default |
  | --- | --- |
  | `ANKUSA_CONSOLE_NODES` | required: `[label=][scheme://]host[:port[:routes-port]]`, comma-separated |
  | `ANKUSA_CONSOLE_SERVICE_TOKEN` | none: the pollers send no `authorization` header |
  | `ANKUSA_CONSOLE_AUTH` | `token` (or `none`, on a loopback IP or with the next) |
  | `ANKUSA_CONSOLE_ALLOW_INSECURE` | `false` |
  | `ANKUSA_CONSOLE_IP` | `127.0.0.1` |
  | `ANKUSA_CONSOLE_PORT` | `4005` |
  | `ANKUSA_CONSOLE_URL` | `http://localhost:<port>`: the address browsers use |
  | `SECRET_KEY_BASE` | required, at least 64 bytes |
  | `ANKUSA_CONSOLE_SESSION_TTL_S` | `43200` |
  | `ANKUSA_CONSOLE_CACERTFILE` | none: the CA bundle for `https` nodes |
  | `ANKUSA_CONSOLE_EVENTS` | none: `nats`, `kafka`, `redis`, comma-separated |
  | `ANKUSA_CONSOLE_NATS_{SERVERS,SUBJECT,USERNAME,PASSWORD,TOKEN,TLS}` | the first two required with `nats` |
  | `ANKUSA_CONSOLE_KAFKA_{BROKERS,TOPIC,TLS,SASL_MECHANISM,SASL_USERNAME,SASL_PASSWORD}` | the first two required with `kafka` |
  | `ANKUSA_CONSOLE_REDIS_{URL,CHANNEL}` | required with `redis` |

  A variable set to an empty or blank value is unset. Tokens, passwords, the
  secret key base and the Redis URL are taken as given; every other value is
  trimmed. None of them is in `inspect/1` of the struct.
  """

  alias AnkusaConsole.ConfigError

  @variables ~w(
    ANKUSA_CONSOLE_NODES
    ANKUSA_CONSOLE_SERVICE_TOKEN
    ANKUSA_CONSOLE_AUTH
    ANKUSA_CONSOLE_ALLOW_INSECURE
    ANKUSA_CONSOLE_IP
    ANKUSA_CONSOLE_PORT
    ANKUSA_CONSOLE_URL
    SECRET_KEY_BASE
    ANKUSA_CONSOLE_SESSION_TTL_S
    ANKUSA_CONSOLE_CACERTFILE
    ANKUSA_CONSOLE_EVENTS
    ANKUSA_CONSOLE_NATS_SERVERS
    ANKUSA_CONSOLE_NATS_SUBJECT
    ANKUSA_CONSOLE_NATS_USERNAME
    ANKUSA_CONSOLE_NATS_PASSWORD
    ANKUSA_CONSOLE_NATS_TOKEN
    ANKUSA_CONSOLE_NATS_TLS
    ANKUSA_CONSOLE_KAFKA_BROKERS
    ANKUSA_CONSOLE_KAFKA_TOPIC
    ANKUSA_CONSOLE_KAFKA_TLS
    ANKUSA_CONSOLE_KAFKA_SASL_MECHANISM
    ANKUSA_CONSOLE_KAFKA_SASL_USERNAME
    ANKUSA_CONSOLE_KAFKA_SASL_PASSWORD
    ANKUSA_CONSOLE_REDIS_URL
    ANKUSA_CONSOLE_REDIS_CHANNEL
  )

  @nodes_syntax "[label=][scheme://]host[:port[:routes-port]]"
  @default_node_port 4002
  @label_re ~r/\A[A-Za-z0-9_-]{1,32}\z/
  @host_re ~r/\A[A-Za-z0-9._-]+\z/
  @port_re ~r/\A[0-9]{1,5}\z/
  @sources %{"nats" => :nats, "kafka" => :kafka, "redis" => :redis}
  @mechanisms %{
    "plain" => :plain,
    "scram_sha_256" => :scram_sha_256,
    "scram_sha_512" => :scram_sha_512
  }

  @typedoc "One entry of `ANKUSA_CONSOLE_NODES`, before any name is resolved."
  @type node_entry :: %{
          label: String.t(),
          scheme: String.t(),
          host: String.t(),
          port: :inet.port_number(),
          routes_port: :inet.port_number() | nil
        }

  @type nats :: %{
          servers: [%{host: String.t(), port: :inet.port_number()}],
          subject: String.t(),
          username: String.t() | nil,
          password: String.t() | nil,
          token: String.t() | nil,
          tls: boolean()
        }

  @type kafka :: %{
          brokers: [{String.t(), :inet.port_number()}],
          topic: String.t(),
          tls: boolean(),
          sasl: {:plain | :scram_sha_256 | :scram_sha_512, String.t(), String.t()} | nil
        }

  @type redis :: %{url: String.t(), channel: String.t()}

  @type t :: %__MODULE__{
          nodes: [node_entry()],
          service_token: String.t() | nil,
          auth: :token | :none,
          allow_insecure: boolean(),
          ip: :inet.ip_address(),
          port: :inet.port_number(),
          url: URI.t(),
          secret_key_base: String.t(),
          session_ttl_s: pos_integer(),
          cacertfile: String.t() | nil,
          events: [:nats | :kafka | :redis],
          nats: nats() | nil,
          kafka: kafka() | nil,
          redis: redis() | nil
        }

  @derive {Inspect,
           only: [
             :nodes,
             :auth,
             :allow_insecure,
             :ip,
             :port,
             :url,
             :session_ttl_s,
             :cacertfile,
             :events
           ]}
  @enforce_keys [:nodes, :auth, :ip, :port, :url, :secret_key_base]
  defstruct [
    :nodes,
    :service_token,
    :auth,
    :ip,
    :port,
    :url,
    :secret_key_base,
    :cacertfile,
    :nats,
    :kafka,
    :redis,
    allow_insecure: false,
    session_ttl_s: 43_200,
    events: []
  ]

  @doc "The 25 environment variables the console reads, and no other."
  @spec variables() :: [String.t()]
  def variables, do: @variables

  @doc """
  The configuration a map of environment variables describes, or the sentence
  that says what is wrong with it. Pure: it reads nothing but `env` (the CA
  file aside, whose readability it checks).
  """
  @spec load(%{optional(String.t()) => String.t()}) :: {:ok, t()} | {:error, String.t()}
  def load(env) when is_map(env) do
    env = Map.take(env, @variables)
    nodes = nodes!(trimmed(env, "ANKUSA_CONSOLE_NODES"))
    auth = auth!(trimmed(env, "ANKUSA_CONSOLE_AUTH"))
    allow_insecure = boolean!(env, "ANKUSA_CONSOLE_ALLOW_INSECURE")
    ip = ip!(trimmed(env, "ANKUSA_CONSOLE_IP"))
    exposure!(auth, ip, allow_insecure)
    port = port!(trimmed(env, "ANKUSA_CONSOLE_PORT"))
    events = events!(trimmed(env, "ANKUSA_CONSOLE_EVENTS"))

    {:ok,
     %__MODULE__{
       nodes: nodes,
       service_token: verbatim(env, "ANKUSA_CONSOLE_SERVICE_TOKEN"),
       auth: auth,
       allow_insecure: allow_insecure,
       ip: ip,
       port: port,
       url: url!(trimmed(env, "ANKUSA_CONSOLE_URL"), port),
       secret_key_base: secret_key_base!(verbatim(env, "SECRET_KEY_BASE")),
       session_ttl_s: session_ttl!(trimmed(env, "ANKUSA_CONSOLE_SESSION_TTL_S")),
       cacertfile: cacertfile!(trimmed(env, "ANKUSA_CONSOLE_CACERTFILE")),
       events: events,
       nats: if(:nats in events, do: nats!(env)),
       kafka: if(:kafka in events, do: kafka!(env)),
       redis: if(:redis in events, do: redis!(env))
     }}
  rescue
    error in ConfigError -> {:error, error.message}
  end

  @doc """
  `load/1` over the application env `:env` when it is set, else the process
  environment. A bad one is printed as `config error: <message>` on stderr and
  the VM exits 78.
  """
  @spec load_or_halt!() :: t()
  def load_or_halt! do
    case load(Application.get_env(:ankusa_console, :env) || System.get_env()) do
      {:ok, config} ->
        config

      {:error, message} ->
        halt!(message)
    end
  end

  @doc """
  Print `config error: <message>` on stderr and stop the VM with status 78:
  an environment the console cannot run with.
  """
  @spec halt!(String.t()) :: no_return()
  def halt!(message) when is_binary(message) do
    IO.write(:stderr, "config error: " <> message <> "\n")
    System.halt(78)
  end

  @doc "Keeps the configuration the application booted with."
  @spec put(t()) :: :ok
  def put(%__MODULE__{} = config), do: :persistent_term.put(__MODULE__, config)

  @doc "The configuration the application booted with; read without a process."
  @spec get() :: t()
  def get, do: :persistent_term.get(__MODULE__)

  @doc """
  The endpoint's settings that come from the environment, merged into its
  application env before it starts.
  """
  @spec endpoint(t()) :: keyword()
  def endpoint(%__MODULE__{} = config) do
    [
      http: [ip: config.ip, port: config.port],
      url: [scheme: config.url.scheme, host: config.url.host, port: config.url.port],
      secret_key_base: config.secret_key_base,
      check_origin: [URI.to_string(config.url)]
    ]
  end

  # Values: blank is unset; secrets as given, everything else trimmed.

  defp verbatim(env, name) do
    case Map.get(env, name) do
      value when is_binary(value) -> if String.trim(value) == "", do: nil, else: value
      _ -> nil
    end
  end

  defp trimmed(env, name) do
    case verbatim(env, name) do
      nil -> nil
      value -> String.trim(value)
    end
  end

  defp fail!(message), do: raise(ConfigError, message: message)

  # ANKUSA_CONSOLE_NODES

  defp nodes!(list) do
    case String.split(list || "", ",") |> Enum.map(&String.trim/1) |> Enum.reject(&(&1 == "")) do
      [] -> fail!("ANKUSA_CONSOLE_NODES is required: a comma-separated list of #{@nodes_syntax}")
      entries -> entries |> Enum.map(&node!/1) |> unique_labels!()
    end
  end

  defp node!(entry) do
    case parse_node(entry) do
      {:ok, node} -> node
      :error -> fail!("ANKUSA_CONSOLE_NODES: #{inspect(entry)} is not #{@nodes_syntax}")
    end
  end

  defp parse_node(entry) do
    with {:ok, label, rest} <- split_label(entry),
         {:ok, scheme, rest} <- split_scheme(rest),
         {:ok, host, port, routes_port} <- split_ports(rest),
         true <- Regex.match?(@host_re, host) do
      {:ok,
       %{
         label: label || "#{host}-#{port}",
         scheme: scheme,
         host: host,
         port: port,
         routes_port: routes_port
       }}
    else
      _ -> :error
    end
  end

  defp split_label(entry) do
    case String.split(entry, "=", parts: 2) do
      [rest] -> {:ok, nil, rest}
      [label, rest] -> if Regex.match?(@label_re, label), do: {:ok, label, rest}, else: :error
    end
  end

  defp split_scheme(rest) do
    case String.split(rest, "://", parts: 2) do
      [rest] -> {:ok, "http", rest}
      [scheme, rest] when scheme in ["http", "https"] -> {:ok, scheme, rest}
      _ -> :error
    end
  end

  defp split_ports(rest) do
    case String.split(rest, ":") do
      [host] ->
        {:ok, host, @default_node_port, nil}

      [host, port] ->
        with {:ok, port} <- port_number(port), do: {:ok, host, port, nil}

      [host, port, routes_port] ->
        with {:ok, port} <- port_number(port),
             {:ok, routes_port} <- port_number(routes_port),
             do: {:ok, host, port, routes_port}

      _ ->
        :error
    end
  end

  defp unique_labels!(nodes) do
    twice =
      Enum.reduce_while(nodes, MapSet.new(), fn %{label: label}, seen ->
        if MapSet.member?(seen, label),
          do: {:halt, {:twice, label}},
          else: {:cont, MapSet.put(seen, label)}
      end)

    case twice do
      {:twice, label} -> fail!("ANKUSA_CONSOLE_NODES: label #{inspect(label)} is used twice")
      _seen -> nodes
    end
  end

  # The listener

  defp auth!(nil), do: :token
  defp auth!("token"), do: :token
  defp auth!("none"), do: :none

  defp auth!(other),
    do: fail!("ANKUSA_CONSOLE_AUTH must be token or none, got #{inspect(other)}")

  # `auth: none` makes everyone who reaches the port an operator: as the
  # nodes' own `admin.auth.mode: none`, only on loopback unless overridden.
  defp exposure!(:none, ip, false) do
    if loopback?(ip),
      do: :ok,
      else:
        fail!(
          "ANKUSA_CONSOLE_AUTH=none needs a loopback ANKUSA_CONSOLE_IP, or ANKUSA_CONSOLE_ALLOW_INSECURE=true"
        )
  end

  defp exposure!(_auth, _ip, _allow_insecure), do: :ok

  defp loopback?({127, _, _, _}), do: true
  defp loopback?({0, 0, 0, 0, 0, 0, 0, 1}), do: true
  defp loopback?({0, 0, 0, 0, 0, 0xFFFF, high, _low}), do: Bitwise.bsr(high, 8) == 127
  defp loopback?(_ip), do: false

  defp ip!(nil), do: {127, 0, 0, 1}

  defp ip!(value) do
    case :inet.parse_strict_address(String.to_charlist(value)) do
      {:ok, ip} -> ip
      {:error, _} -> fail!("ANKUSA_CONSOLE_IP: #{inspect(value)} is not an IP address")
    end
  end

  defp port!(nil), do: 4005

  defp port!(value) do
    case port_number(value) do
      {:ok, port} -> port
      :error -> fail!("ANKUSA_CONSOLE_PORT must be a port, got #{inspect(value)}")
    end
  end

  defp port_number(text) do
    with true <- Regex.match?(@port_re, text),
         port when port in 1..65_535 <- String.to_integer(text) do
      {:ok, port}
    else
      _ -> :error
    end
  end

  defp url!(nil, port), do: %URI{scheme: "http", host: "localhost", port: port}

  defp url!(value, _port) do
    with {:ok, %URI{scheme: scheme, host: host, port: port, path: path} = uri}
         when scheme in ["http", "https"] and is_binary(host) and host != "" and
                port in 1..65_535 and path in [nil, "", "/"] <- URI.new(value),
         %URI{userinfo: nil, query: nil, fragment: nil} <- uri do
      %URI{scheme: scheme, host: host, port: port}
    else
      _ -> fail!("ANKUSA_CONSOLE_URL: #{inspect(value)} is not an http(s) URL")
    end
  end

  defp secret_key_base!(value) when is_binary(value) and byte_size(value) >= 64, do: value
  defp secret_key_base!(_value), do: fail!("SECRET_KEY_BASE is required (at least 64 bytes)")

  defp session_ttl!(nil), do: 43_200

  defp session_ttl!(value) do
    with true <- Regex.match?(~r/\A[0-9]{1,9}\z/, value),
         seconds when seconds > 0 <- String.to_integer(value) do
      seconds
    else
      _ ->
        fail!(
          "ANKUSA_CONSOLE_SESSION_TTL_S must be a number of seconds above 0, got #{inspect(value)}"
        )
    end
  end

  defp cacertfile!(nil), do: nil

  # The path comes from operator config, read once at boot, never request input.
  # sobelow_skip ["Traversal.FileModule"]
  defp cacertfile!(path) do
    case File.open(path, [:read], fn _io -> :ok end) do
      {:ok, :ok} -> path
      {:error, _} -> fail!("ANKUSA_CONSOLE_CACERTFILE: #{path} cannot be read")
    end
  end

  defp boolean!(env, name) do
    case trimmed(env, name) do
      nil -> false
      "true" -> true
      "false" -> false
      other -> fail!("#{name} must be true or false, got #{inspect(other)}")
    end
  end

  # Lifecycle events

  defp events!(nil), do: []

  defp events!(list) do
    list
    |> String.split(",")
    |> Enum.map(&String.trim/1)
    |> Enum.reject(&(&1 == ""))
    |> Enum.map(fn name ->
      Map.get(@sources, name) ||
        fail!("ANKUSA_CONSOLE_EVENTS: unknown source #{inspect(name)} (nats, kafka, redis)")
    end)
    |> Enum.uniq()
  end

  defp required!(env, source, names) do
    values = Enum.map(names, &trimmed(env, &1))

    if Enum.any?(values, &is_nil/1),
      do:
        fail!("ANKUSA_CONSOLE_EVENTS lists #{source}: #{Enum.join(names, " and ")} are required"),
      else: values
  end

  defp nats!(env) do
    [servers, subject] =
      required!(env, "nats", ["ANKUSA_CONSOLE_NATS_SERVERS", "ANKUSA_CONSOLE_NATS_SUBJECT"])

    %{
      servers:
        servers
        |> host_ports!("ANKUSA_CONSOLE_NATS_SERVERS")
        |> Enum.map(fn {host, port} -> %{host: host, port: port} end),
      subject: subject,
      username: trimmed(env, "ANKUSA_CONSOLE_NATS_USERNAME"),
      password: verbatim(env, "ANKUSA_CONSOLE_NATS_PASSWORD"),
      token: verbatim(env, "ANKUSA_CONSOLE_NATS_TOKEN"),
      tls: boolean!(env, "ANKUSA_CONSOLE_NATS_TLS")
    }
  end

  defp kafka!(env) do
    [brokers, topic] =
      required!(env, "kafka", ["ANKUSA_CONSOLE_KAFKA_BROKERS", "ANKUSA_CONSOLE_KAFKA_TOPIC"])

    %{
      brokers: host_ports!(brokers, "ANKUSA_CONSOLE_KAFKA_BROKERS"),
      topic: topic,
      tls: boolean!(env, "ANKUSA_CONSOLE_KAFKA_TLS"),
      sasl: sasl!(env)
    }
  end

  defp sasl!(env) do
    mechanism = trimmed(env, "ANKUSA_CONSOLE_KAFKA_SASL_MECHANISM")
    username = trimmed(env, "ANKUSA_CONSOLE_KAFKA_SASL_USERNAME")
    password = verbatim(env, "ANKUSA_CONSOLE_KAFKA_SASL_PASSWORD")

    cond do
      is_nil(mechanism) and is_nil(username) and is_nil(password) ->
        nil

      mechanism && not is_map_key(@mechanisms, mechanism) ->
        fail!(
          "ANKUSA_CONSOLE_KAFKA_SASL_MECHANISM must be plain, scram_sha_256 or scram_sha_512, got #{inspect(mechanism)}"
        )

      is_nil(mechanism) or is_nil(username) or is_nil(password) ->
        fail!(
          "ANKUSA_CONSOLE_KAFKA_SASL_MECHANISM, ANKUSA_CONSOLE_KAFKA_SASL_USERNAME and ANKUSA_CONSOLE_KAFKA_SASL_PASSWORD are set together or not at all"
        )

      true ->
        {Map.fetch!(@mechanisms, mechanism), username, password}
    end
  end

  # The URL may carry a password: it is never echoed in a message.
  defp redis!(env) do
    [_url, channel] =
      required!(env, "redis", ["ANKUSA_CONSOLE_REDIS_URL", "ANKUSA_CONSOLE_REDIS_CHANNEL"])

    url = verbatim(env, "ANKUSA_CONSOLE_REDIS_URL")

    case URI.new(url) do
      {:ok, %URI{scheme: scheme, host: host}}
      when scheme in ["redis", "rediss"] and is_binary(host) and host != "" ->
        %{url: url, channel: channel}

      _ ->
        fail!("ANKUSA_CONSOLE_REDIS_URL is not a redis:// or rediss:// URL")
    end
  end

  defp host_ports!(list, name) do
    case list |> String.split(",") |> Enum.map(&String.trim/1) |> Enum.reject(&(&1 == "")) do
      [] -> fail!("#{name}: #{inspect(list)} is not host:port")
      entries -> Enum.map(entries, &host_port!(&1, name))
    end
  end

  defp host_port!(entry, name) do
    with [host, port] <- String.split(entry, ":"),
         true <- Regex.match?(@host_re, host),
         {:ok, port} <- port_number(port) do
      {host, port}
    else
      _ -> fail!("#{name}: #{inspect(entry)} is not host:port")
    end
  end
end
