defmodule AnkusaConsole.Routes.Changes do
  @moduledoc """
  A route created, replaced, enabled or disabled, or deleted on every node
  that holds the fleet's routes.

  Routes live in each node's own table unless a shared store holds them, so
  every write goes through `AnkusaConsole.Fleet.Write.run/4` on the `:routes`
  targets: once per node that keeps its own table, once per shared store,
  under the operator's credential and one request id. A write that a node
  applied announces `{:changed, :route, id}`.

  A route is always written with `PUT /admin/routes/{id}` under an id the
  console chose (`new_id/0` when the operator leaves it empty), never `POST`:
  the same `PUT` on every node is the same route everywhere.

  `validate/1` checks what the route editor's form holds before anything is
  sent, by the rules of `RouteInput` in core's OpenAPI document. What only a
  node can judge (the segments of a path pattern, whether a network parses,
  whether an enabled route already captures the path) is the node's to
  refuse, and its `field` and `message` are kept on the error.
  """

  alias AnkusaConsole.{Api, Credential, Fleet, Routes}
  alias AnkusaConsole.Api.Error
  alias AnkusaConsole.Fleet.{Targets, Write}

  @typedoc "A route as a node takes it (`RouteInput`): JSON-shaped, string keys."
  @type definition :: %{optional(String.t()) => term()}

  @typedoc "What the form failed on: a field (`path`, `ip_rules.0`) and its sentence."
  @type errors :: %{optional(String.t()) => String.t()}

  @write_opts [:only, :targets, :statuses, :timeout_ms]

  # The node's own rules (`packages/ankusa/lib/ankusa/routes/route.ex`).
  @source_id ~r/\A[^\s\/[:cntrl:]]{1,256}\z/u
  @method ~r/\A[A-Z]+\z/

  @doc """
  A route id for a route the operator left without one: `r` and 12 lowercase
  base-32 characters, which a node accepts as an id.
  """
  @spec new_id() :: String.t()
  def new_id do
    "r" <>
      binary_part(
        Base.encode32(:crypto.strong_rand_bytes(8), case: :lower, padding: false),
        0,
        12
      )
  end

  @doc """
  The editor's form for a route: every field a string, but `"ip_rules"`, a
  list of `%{"action", "cidr"}`. A new route (`route` is `nil`) takes
  `"tenant"`, `"source_id"` and `"path"` from `prefill`, the tenant
  `default` and the method `POST` otherwise, and is enabled. `validate/1` of
  a route's form gives its definition back.
  """
  @spec params(map() | nil, map()) :: map()
  def params(route \\ nil, prefill \\ %{})

  def params(nil, prefill) do
    %{
      "id" => "",
      "tenant_id" => text(prefill["tenant"]) || "default",
      "source_id" => text(prefill["source_id"]) || "",
      "path" => text(prefill["path"]) || "",
      "methods" => "POST",
      "enabled" => "true",
      "ip_rules" => [],
      "metadata" => ""
    }
  end

  def params(%{} = route, _prefill) do
    %{
      "id" => route["id"] || "",
      "tenant_id" => route["tenant_id"] || "default",
      "source_id" => route["source_id"] || "",
      "path" => route["path"] || "",
      "methods" => Enum.join(route["methods"] || ["POST"], ", "),
      "enabled" => to_string(route["enabled"] != false),
      "ip_rules" => for(rule <- route["ip_rules"] || [], do: Map.take(rule, ~w(action cidr))),
      "metadata" =>
        if(route["metadata"] in [nil, %{}], do: "", else: JSON.encode!(route["metadata"]))
    }
  end

  @doc """
  Check the editor's form and return the route it describes, as a node takes
  it: `tenant_id`, `source_id` (`nil` when blank), `path`, `methods`,
  `enabled`, `ip_rules` and `metadata` always, `id` when the form has one.

  `params` is the form's string-keyed map. A blank tenant is `default`, blank
  methods are `POST`, a blank metadata is `{}`; the methods are separated by
  commas or spaces, and upcased. The IP rules are a list, or the browser's
  map of them by index.
  """
  @spec validate(map()) :: {:ok, definition()} | {:error, errors()}
  def validate(params) when is_map(params) do
    {definition, errors} =
      {%{}, %{}}
      |> check("id", params["id"], &id/1)
      |> check("tenant_id", params["tenant_id"], &tenant/1)
      |> check("source_id", params["source_id"], &source_id/1)
      |> check("path", params["path"], &path/1)
      |> check("methods", params["methods"], &methods/1)
      |> check("enabled", params["enabled"], &enabled/1)
      |> rules(params["ip_rules"])
      |> check("metadata", params["metadata"], &metadata/1)

    if errors == %{}, do: {:ok, definition}, else: {:error, errors}
  end

  defp check({definition, errors}, key, value, fun) do
    case fun.(value) do
      :absent -> {definition, errors}
      {:ok, value} -> {Map.put(definition, key, value), errors}
      {:error, sentence} -> {definition, Map.put(errors, key, sentence)}
    end
  end

  defp id(value) do
    case text(value) do
      nil ->
        :absent

      id ->
        case Routes.route_id(id) do
          {:ok, id} -> {:ok, id}
          {:error, sentence} -> {:error, sentence}
        end
    end
  end

  defp tenant(value) do
    case text(value) do
      nil -> {:ok, "default"}
      tenant -> if Api.identity?(tenant), do: {:ok, tenant}, else: {:error, sentence(:tenant)}
    end
  end

  defp source_id(value) do
    case text(value) do
      nil -> {:ok, nil}
      id -> if Regex.match?(@source_id, id), do: {:ok, id}, else: {:error, sentence(:source_id)}
    end
  end

  defp path(value) when is_binary(value) do
    cond do
      String.trim(value) == "" -> {:error, "Required."}
      not String.starts_with?(value, "/") -> {:error, "Must start with \"/\"."}
      String.contains?(value, ["?", "#"]) -> {:error, "Must not contain \"?\" or \"#\"."}
      Regex.match?(~r/\s/, value) -> {:error, "Must not contain whitespace."}
      true -> {:ok, value}
    end
  end

  defp path(_value), do: {:error, "Required."}

  defp methods(value) do
    list =
      case value do
        list when is_list(list) -> list
        text when is_binary(text) -> String.split(text, [",", " ", "\t", "\n"], trim: true)
        _other -> []
      end

    methods =
      list
      |> Enum.map(&(&1 |> to_string() |> String.trim() |> String.upcase()))
      |> Enum.reject(&(&1 == ""))
      |> Enum.uniq()

    cond do
      methods == [] -> {:ok, ["POST"]}
      Enum.all?(methods, &Regex.match?(@method, &1)) -> {:ok, methods}
      true -> {:error, sentence(:methods)}
    end
  end

  defp enabled(value) when value in [false, "false"], do: {:ok, false}
  defp enabled(_value), do: {:ok, true}

  defp rules({definition, errors}, value) do
    rows =
      case value do
        list when is_list(list) ->
          list

        %{} = by_index ->
          by_index
          |> Enum.sort_by(fn {index, _rule} -> index_of(index) end)
          |> Enum.map(&elem(&1, 1))

        _absent ->
          []
      end

    {rules, errors} =
      rows
      |> Enum.with_index()
      |> Enum.reduce({[], errors}, fn {row, index}, {rules, errors} ->
        row = if is_map(row), do: row, else: %{}
        action = text(row["action"])
        cidr = text(row["cidr"])

        if action in ["allow", "deny"] and cidr do
          {[%{"action" => action, "cidr" => cidr} | rules], errors}
        else
          {rules, Map.put(errors, "ip_rules.#{index}", sentence(:rule))}
        end
      end)

    {Map.put(definition, "ip_rules", Enum.reverse(rules)), errors}
  end

  defp index_of(index) when is_integer(index), do: index

  defp index_of(index) do
    case Integer.parse(to_string(index)) do
      {n, ""} -> n
      _other -> :infinity
    end
  end

  defp metadata(value) do
    case text(value) do
      nil ->
        {:ok, %{}}

      json ->
        case JSON.decode(json) do
          {:ok, %{} = map} -> {:ok, map}
          _other -> {:error, sentence(:metadata)}
        end
    end
  end

  defp sentence(:tenant), do: "Must be 1 to 64 letters, digits, hyphens or underscores."
  defp sentence(:source_id), do: "At most 256 characters, without whitespace or \"/\"."
  defp sentence(:methods), do: "Methods are letters only, separated by commas: POST, PUT."
  defp sentence(:rule), do: "Give a network such as 203.0.113.0/24, or remove this rule."
  defp sentence(:metadata), do: "Must be a JSON object, such as {\"owner\": \"payments\"}."

  defp text(value) when is_binary(value) do
    case String.trim(value) do
      "" -> nil
      text -> text
    end
  end

  defp text(_value), do: nil

  # ── writes ──────────────────────────────────────────────────────────────────

  @doc """
  Create or replace the route `id` with `definition` on every `:routes`
  target (`PUT /admin/routes/{id}`).

  Options: `:only` (the node ids to retry), and `:targets`, `:statuses` and
  `:timeout_ms` for `Fleet.Write.run/4`.
  """
  @spec put(Credential.t(), String.t(), definition(), keyword()) :: Write.Result.t()
  def put(%Credential{} = credential, id, definition, opts \\ []) when is_map(definition) do
    run(credential, id, opts, [], fn node, cred, request_opts ->
      Api.Routes.replace_route(node, cred, id, definition, request_opts)
    end)
  end

  @doc """
  Enable or disable the route `id` on every `:routes` target
  (`PATCH /admin/routes/{id}` with `enabled`). Options as `put/4`.
  """
  @spec set_enabled(Credential.t(), String.t(), boolean(), keyword()) :: Write.Result.t()
  def set_enabled(%Credential{} = credential, id, enabled, opts \\ []) when is_boolean(enabled) do
    run(credential, id, opts, [], fn node, cred, request_opts ->
      Api.Routes.update_route(node, cred, id, %{"enabled" => enabled}, request_opts)
    end)
  end

  @doc """
  Delete the route `id` on every `:routes` target. A node that has no such
  route (`404`) is `:unchanged`. Options as `put/4`.
  """
  @spec delete(Credential.t(), String.t(), keyword()) :: Write.Result.t()
  def delete(%Credential{} = credential, id, opts \\ []) do
    run(credential, id, opts, [absent_is_unchanged: true], fn node, cred, request_opts ->
      Api.Routes.delete_route(node, cred, id, request_opts)
    end)
  end

  defp run(credential, id, opts, write_opts, request) do
    Write.run(
      :routes,
      credential,
      fn node, cred, request_opts -> explain(request.(node, cred, request_opts), id) end,
      [changed: {:route, id}] ++ write_opts ++ Keyword.take(opts, @write_opts)
    )
  end

  @doc """
  Make the other nodes' route `id` the one `node_id` holds: its definition is
  read with the same credential and put on every other `:routes` group.

  An error of that read is returned as it is; a node that has no such route,
  or that holds no routes for this fleet, is `{:error, %Api.Error{kind:
  :not_found}}` with the sentence. Options as `put/4` (`:only` limits the
  write, not the read).
  """
  @spec apply_from(Credential.t(), String.t(), String.t(), keyword()) ::
          {:ok, Write.Result.t()} | {:error, Error.t()}
  def apply_from(%Credential{} = credential, id, node_id, opts \\ []) do
    groups =
      case Keyword.get_lazy(opts, :targets, fn -> Fleet.targets(:routes) end) do
        {:ok, groups} -> groups
        groups when is_list(groups) -> groups
      end

    case Enum.split_with(groups, &(node_id in Targets.node_ids(&1))) do
      {[], _others} ->
        {:error,
         %Error{
           kind: :not_found,
           node_id: node_id,
           message: "#{node_id} does not manage routes in this fleet."
         }}

      {[group | _], others} ->
        source = Enum.find(group.nodes, &(&1.id == node_id))

        case explain(Api.Routes.get_route(source, credential, id), id) do
          {:ok, %{body: %{"id" => _} = route}} ->
            {:ok,
             put(credential, id, Routes.definition(route), Keyword.put(opts, :targets, others))}

          {:ok, %{status: status, body: body}} ->
            {:error, %Error{kind: :unexpected, node_id: node_id, status: status, body: body}}

          {:error, %Error{} = error} ->
            {:error, error}
        end
    end
  end

  # The sentence of a refusal the client has no words for.
  defp explain({:error, %Error{message: nil} = error}, id),
    do: {:error, %{error | message: refusal(error, id)}}

  defp explain(
         {:error, %Error{code: "invalid_route", field: field, message: message} = error},
         _id
       )
       when is_binary(field),
       do: {:error, %{error | message: "#{field}: #{message}"}}

  defp explain(result, _id), do: result

  defp refusal(%Error{code: "duplicate_route", conflicting_id: other}, _id) when is_binary(other),
    do: "The enabled route #{other} already captures this path and one of these methods."

  defp refusal(%Error{code: "duplicate_route"}, _id),
    do: "Another tenant's enabled route already captures this path and one of these methods."

  defp refusal(%Error{code: "too_many_routes", max_routes: max} = error, _id)
       when is_integer(max),
       do: "#{who(error)} holds its maximum of #{max} routes. Delete one first."

  defp refusal(%Error{code: "too_many_routes"} = error, _id),
    do: "#{who(error)} holds its maximum of routes. Delete one first."

  defp refusal(%Error{kind: :not_found} = error, id), do: "#{who(error)} has no route #{id}."
  defp refusal(%Error{}, _id), do: nil

  defp who(%Error{node_id: nil}), do: "The node"
  defp who(%Error{node_id: id}), do: id
end
