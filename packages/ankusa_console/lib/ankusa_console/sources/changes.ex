defmodule AnkusaConsole.Sources.Changes do
  @moduledoc """
  A source created, saved or deleted on every node that keeps the fleet's
  API-managed sources.

  A node keeps the sources made through its API in its own store, or in a
  store several nodes share, so every write goes through
  `AnkusaConsole.Fleet.Write.run/4` on the `:sources` targets: once per node
  that keeps its own, once per shared store, under the operator's credential
  and one request id. A write that a node applied announces
  `{:changed, :source, {tenant, name}}`. A fleet whose every node takes its
  sources from its config file has no target: each node answers that the API
  cannot change them.

  A source is written as its JSON spec: the keys a source takes in a node's
  config file. `save/5` replaces the spec on a node that has the source and
  creates it on one that answers `404 source_not_found`: a node shows every
  secret of a source as `"[REDACTED]"`, so a redacted entry cannot be copied
  from one node to another, and a save is how a source some nodes lack gets
  there. A spec that still holds `"[REDACTED]"` is never sent
  (`redacted_paths/1`), because a node would store the marker as the value.
  One secret may be left out instead: a spec whose `verify` keeps its type
  and has no `secret` keeps the one the node has (`keeps_secret?/2`).

  A delete that a node refuses because its queue still holds deliveries of
  the source (`409 source_has_deliveries`, with the counts) is repeated by the
  operator's choice with `deliveries: :dead_letter`. A node without the
  dispatch role cannot dead-letter them and answers `409 role_not_enabled`;
  under that choice it is a failure the console names
  (`dead_letter_unavailable`), not a node the write does not apply to, since
  the source is still there.
  """

  alias AnkusaConsole.{Api, Credential}
  alias AnkusaConsole.Api.Error
  alias AnkusaConsole.Fleet.Write

  @typedoc "A source's spec as a node takes it: JSON-shaped, string keys."
  @type spec :: %{optional(String.t()) => term()}

  @write_opts [:only, :targets, :statuses, :timeout_ms]

  # What of a node's entry is its identity, not its spec.
  @identity_keys ~w(tenant name source_id ingest_path revision)

  @redacted "[REDACTED]"

  # The most a node reads of a source's body (`@max_source_body` in core's
  # admin router).
  @max_bytes 65_536

  @doc "The spec a new source starts from: no verifier, one log sink."
  @spec template() :: spec()
  def template, do: %{"verify" => %{"type" => "none"}, "sinks" => [%{"type" => "log"}]}

  @doc """
  The spec an edit starts from: a node's redacted entry without its identity
  (`tenant`, `name`, `source_id`, `ingest_path`, `revision`) and without the
  keys the node shows as `null`, which mean the node's default.
  """
  @spec spec(map()) :: spec()
  def spec(%{} = entry) do
    entry
    |> Map.drop(@identity_keys)
    |> Map.reject(fn {_key, value} -> is_nil(value) end)
  end

  @doc "A spec as the editor shows it: JSON, two spaces of indent, keys in order."
  @spec encode(term()) :: String.t()
  def encode(value), do: value |> pretty(0) |> IO.iodata_to_binary()

  defp pretty(map, _depth) when map == %{}, do: "{}"

  defp pretty(%{} = map, depth) do
    pad = indent(depth + 1)

    fields =
      map
      |> Enum.sort_by(&elem(&1, 0))
      |> Enum.map(fn {key, value} ->
        [pad, JSON.encode!(to_string(key)), ": ", pretty(value, depth + 1)]
      end)
      |> Enum.intersperse(",\n")

    ["{\n", fields, "\n", indent(depth), "}"]
  end

  defp pretty([], _depth), do: "[]"

  defp pretty(list, depth) when is_list(list) do
    pad = indent(depth + 1)
    items = list |> Enum.map(&[pad, pretty(&1, depth + 1)]) |> Enum.intersperse(",\n")
    ["[\n", items, "\n", indent(depth), "]"]
  end

  defp pretty(value, _depth), do: JSON.encode!(value)

  defp indent(depth), do: String.duplicate("  ", depth)

  @doc """
  The editor's text as a spec: `{:ok, map}`, or the sentence that says what
  is wrong with it, with the line and column of the first character a JSON
  parser could not read.
  """
  @spec parse(String.t()) :: {:ok, spec()} | {:error, String.t()}
  def parse(text) when is_binary(text) do
    cond do
      String.trim(text) == "" ->
        {:error, "Give the spec as a JSON object."}

      byte_size(text) > @max_bytes ->
        {:error, "The spec is larger than 64 KiB, the most a node takes."}

      true ->
        case JSON.decode(text) do
          {:ok, %{} = spec} ->
            {:ok, spec}

          {:ok, _not_an_object} ->
            {:error, "The spec must be a JSON object."}

          {:error, {:unexpected_end, _offset}} ->
            {:error, "Not JSON yet: it ends before the value is complete."}

          {:error, {_reason, offset, _byte}} ->
            {line, column} = position(text, offset)
            {:error, "Not JSON: unexpected character at line #{line}, column #{column}."}
        end
    end
  end

  def parse(_text), do: {:error, "Give the spec as a JSON object."}

  defp position(text, offset) do
    lines = text |> binary_part(0, min(offset, byte_size(text))) |> String.split("\n")
    {length(lines), String.length(List.last(lines)) + 1}
  end

  @doc "A new source's name, as typed: `[A-Za-z0-9_-]{1,64}`."
  @spec name(term()) :: {:ok, String.t()} | {:error, String.t()}
  def name(input) when is_binary(input) do
    name = String.trim(input)

    cond do
      name == "" -> {:error, "Required."}
      Api.identity?(name) -> {:ok, name}
      true -> {:error, "Must be 1 to 64 letters, digits, hyphens or underscores."}
    end
  end

  def name(_input), do: {:error, "Required."}

  @doc """
  The paths of a spec's values a node hid (`verify.secret`,
  `sinks.0.headers.authorization`), in the order the editor shows the keys:
  every string that holds `"[REDACTED]"`, a URL whose password or query values
  a node hid included. None of them may be sent.
  """
  @spec redacted_paths(term()) :: [String.t()]
  def redacted_paths(spec), do: spec |> redacted([]) |> Enum.reverse()

  defp redacted(%{} = map, path) do
    map
    |> Enum.sort_by(&elem(&1, 0))
    |> Enum.reduce([], fn {key, value}, acc -> redacted(value, [to_string(key) | path]) ++ acc end)
  end

  defp redacted(list, path) when is_list(list) do
    list
    |> Enum.with_index()
    |> Enum.reduce([], fn {value, index}, acc ->
      redacted(value, [Integer.to_string(index) | path]) ++ acc
    end)
  end

  defp redacted(value, path) when is_binary(value) do
    if String.contains?(value, @redacted),
      do: [path |> Enum.reverse() |> Enum.join(".")],
      else: []
  end

  defp redacted(_value, _path), do: []

  @doc """
  Whether a save of `spec` keeps the verifier's secret a node holds: the spec
  names the same verifier type as `held` (the spec a node shows, its secret
  `"[REDACTED]"`) and gives no `secret`, which is when a node keeps the one it
  has.
  """
  @spec keeps_secret?(spec(), spec() | nil) :: boolean()
  def keeps_secret?(%{"verify" => %{} = verify}, %{"verify" => %{"secret" => secret} = held})
      when is_binary(secret),
      do: not Map.has_key?(verify, "secret") and verify["type"] == held["type"]

  def keeps_secret?(_spec, _held), do: false

  @doc """
  What a save of `spec` leaves on a node that holds `held`, as a node would
  show it: the kept secret is `"[REDACTED]"` again.
  """
  @spec preview(spec(), spec() | nil) :: spec()
  def preview(spec, held) do
    if keeps_secret?(spec, held),
      do: put_in(spec, ["verify", "secret"], @redacted),
      else: spec
  end

  # ── writes ──────────────────────────────────────────────────────────────────

  @doc """
  Create the source `name` of `tenant` on every `:sources` target
  (`POST /v1/tenants/{tenant}/sources`, the name in the body).

  `{:error, %Api.Error{kind: :invalid}}` without a request for a tenant or a
  name that is not `[A-Za-z0-9_-]{1,64}`, a spec that is not an object, and a
  spec that still holds `"[REDACTED]"` (code `redacted_spec`).

  Options: `:only` (the node ids to retry), and `:targets`, `:statuses` and
  `:timeout_ms` for `Fleet.Write.run/4`.
  """
  @spec create(Credential.t(), String.t(), String.t(), spec(), keyword()) ::
          {:ok, Write.Result.t()} | {:error, Error.t()}
  def create(%Credential{} = credential, tenant, name, spec, opts \\ []) do
    with :ok <- check(tenant, name, spec) do
      body = spec |> Map.delete("name") |> Map.put("name", name)

      {:ok,
       run(credential, tenant, name, opts, [], fn node, cred, request_opts ->
         Api.Admin.create_source(node, cred, tenant, body, request_opts)
       end)}
    end
  end

  @doc """
  Save the source `name` of `tenant` as `spec` on every `:sources` target:
  `PUT /v1/tenants/{tenant}/sources/{name}`, and on a node that answers
  `404 source_not_found` the source is created there with the same spec.
  Refused without a request as `create/5`; options as `create/5`.
  """
  @spec save(Credential.t(), String.t(), String.t(), spec(), keyword()) ::
          {:ok, Write.Result.t()} | {:error, Error.t()}
  def save(%Credential{} = credential, tenant, name, spec, opts \\ []) do
    with :ok <- check(tenant, name, spec) do
      body = Map.delete(spec, "name")

      {:ok,
       run(credential, tenant, name, opts, [], fn node, cred, request_opts ->
         case Api.Admin.update_source(node, cred, tenant, name, body, request_opts) do
           {:error, %Error{kind: :not_found, code: "source_not_found"}} ->
             Api.Admin.create_source(
               node,
               cred,
               tenant,
               Map.put(body, "name", name),
               request_opts
             )

           answer ->
             answer
         end
       end)}
    end
  end

  @doc """
  Delete the source `name` of `tenant` on every `:sources` target. A node that
  has no such source (`404`) is `:unchanged`; a node whose queue holds
  deliveries of it refuses with their counts (`source_has_deliveries`).

  `deliveries: :dead_letter` dead-letters those deliveries first; a node
  without the dispatch role then fails with code `dead_letter_unavailable`.
  Other options as `create/5`.
  """
  @spec delete(Credential.t(), String.t(), String.t(), keyword()) :: Write.Result.t()
  def delete(%Credential{} = credential, tenant, name, opts \\ []) do
    dead_letter? = Keyword.get(opts, :deliveries) == :dead_letter
    deliveries = if dead_letter?, do: [deliveries: :dead_letter], else: []

    run(credential, tenant, name, opts, [absent_is_unchanged: true], fn node,
                                                                        cred,
                                                                        request_opts ->
      case Api.Admin.delete_source(node, cred, tenant, name, deliveries ++ request_opts) do
        {:error, %Error{code: "role_not_enabled"} = error} when dead_letter? ->
          {:error, %{error | code: "dead_letter_unavailable", message: no_dispatch(error)}}

        answer ->
          answer
      end
    end)
  end

  defp check(tenant, name, spec) do
    cond do
      not Api.identity?(tenant) ->
        {:error, Api.invalid_identity("invalid_tenant", "tenant", tenant)}

      not Api.identity?(name) ->
        {:error, Api.invalid_identity("invalid_source", "name", name)}

      not is_map(spec) ->
        {:error, Error.invalid("invalid_source", "The spec must be a JSON object.")}

      (paths = redacted_paths(spec)) != [] ->
        {:error,
         Error.invalid(
           "redacted_spec",
           "Replace each [REDACTED] with the real value before saving: " <>
             Enum.join(paths, ", ") <> "."
         )}

      true ->
        :ok
    end
  end

  defp run(credential, tenant, name, opts, write_opts, request) do
    Write.run(
      :sources,
      credential,
      fn node, cred, request_opts -> explain(request.(node, cred, request_opts), name) end,
      [changed: {:source, {tenant, name}}] ++ write_opts ++ Keyword.take(opts, @write_opts)
    )
  end

  # The sentence of a refusal the client has no words for; a node's own
  # message (`invalid_source`, `retry_exceeds_claim_expiry`) stays as written.
  defp explain({:error, %Error{message: nil} = error}, name),
    do: {:error, %{error | message: refusal(error, name)}}

  defp explain(result, _name), do: result

  defp refusal(%Error{code: "source_exists"} = error, name),
    do: "A source named #{name} already exists on #{who(error)}. Open it to edit."

  defp refusal(%Error{code: "source_has_deliveries"} = error, _name) do
    "#{who(error)} still holds deliveries of this source: #{error.pending || 0} pending, " <>
      "#{error.inflight || 0} in flight. Dead-letter them to delete it now, " <>
      "or wait until they are delivered."
  end

  defp refusal(%Error{kind: :not_found} = error, name), do: "#{who(error)} has no source #{name}."
  defp refusal(%Error{}, _name), do: nil

  defp no_dispatch(error) do
    "#{who(error)} does not run the dispatch role and cannot dead-letter this source's " <>
      "deliveries. Delete it there once its queue holds none."
  end

  defp who(%Error{node_id: nil}), do: "The node"
  defp who(%Error{node_id: id}), do: id
end
