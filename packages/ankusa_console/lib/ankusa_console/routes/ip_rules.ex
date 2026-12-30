defmodule AnkusaConsole.Routes.IpRules do
  @moduledoc """
  The fleet's global IP rules, and the dry run, through each node's
  route-management API (`AnkusaConsole.Api.Routes`).

  The global rules are a floor every route inherits: a `default` (`allow` or
  `deny`) and an ordered list of rules, each an `action` and a `cidr`, where
  the first rule that matches a client's address wins. They are kept where a
  node keeps its routes: in its own memory, or in a shared store, so they go
  to the `:routes` targets (`AnkusaConsole.Fleet.targets/1`):

    * `read/2`: one node of each target group, and whether they agree;
    * `put/3`: the list, replaced whole, through `AnkusaConsole.Fleet.Write`
      under the operator's credential and one request id;
    * `dry_run/3`: what every node would do with one request (`method`,
      `path`, `ip`), one row per node, since each node decides by its own
      table and rules.

  `validate/1` and `validate_request/1` check what the forms hold before
  anything is sent; what only a node can know (a range it refuses) is the
  node's to refuse, in its own words.
  """

  alias AnkusaConsole.{Api, Credential, Fleet}
  alias AnkusaConsole.Api.Error
  alias AnkusaConsole.Fleet.{Convergence, Node, Snapshot, Targets, Write}
  alias AnkusaConsole.Fleet.Targets.Group

  @actions ~w(allow deny)
  @write_opts [:only, :targets, :statuses, :timeout_ms]

  @cidr_required "Required: an IPv4 or IPv6 network, like 203.0.113.0/24."
  @cidr_invalid "Not an IPv4 or IPv6 network, like 203.0.113.0/24 or 2001:db8::/32."
  @choose "Choose allow or deny."

  @typedoc "The global rules as a node takes and answers them."
  @type rules :: %{String.t() => String.t() | [%{String.t() => String.t()}]}

  @typedoc ~S|What a form failed on: a key (`"default"`, `"rules.0.cidr"`) and its sentence.|
  @type errors :: %{optional(String.t()) => String.t()}

  @typedoc "What one target group answered."
  @type group_answer :: %{
          group: [String.t()],
          through: String.t(),
          answer: {:ok, rules()} | {:error, Error.t()}
        }

  @typedoc "The global rules on every target group."
  @type reading :: %{
          rules: rules() | nil,
          convergence: Convergence.t(),
          nodes: [group_answer()],
          asked: [String.t()],
          failed: [{String.t(), Error.t()}]
        }

  @typedoc "A request to test: `method`, `path` and `ip`."
  @type request :: %{String.t() => String.t()}

  @typedoc "What every node would do with a request."
  @type dry_run :: %{
          request: request(),
          rows: [%{node_id: String.t(), answer: {:ok, map()} | {:error, Error.t()}}],
          convergence: Convergence.t(),
          asked: [String.t()],
          failed: [{String.t(), Error.t()}]
        }

  @doc """
  The rules as they are compared and written: `default` and each rule's
  `action` and `cidr`, in order. `nil` for anything else.
  """
  @spec definition(term()) :: rules() | nil
  def definition(%{"default" => default, "rules" => rules}) when is_list(rules),
    do: %{"default" => default, "rules" => Enum.map(rules, &Map.take(&1, ~w(action cidr)))}

  def definition(_body), do: nil

  # ── reading ────────────────────────────────────────────────────────────────

  @doc """
  The global rules on every target group of `:routes`: one node of each asked
  `GET /admin/ip-rules`, compared over the groups. `rules` is the first list
  that answered (`nil` when none did); `nodes` keeps each group's answer.

  Options: `:targets` (the groups, in place of the fleet's), `:statuses`.
  """
  @spec read(Credential.t(), keyword()) :: reading()
  def read(%Credential{} = credential, opts \\ []) do
    {statuses, picked} = picked(opts)

    results =
      picked
      |> Enum.map(&elem(&1, 1))
      |> Fleet.read_each(&Api.Routes.get_ip_rules(&1, credential), statuses: statuses)
      |> Map.new()

    nodes =
      for {group, node} <- picked do
        %{
          group: Targets.node_ids(group),
          through: node.id,
          answer: rules_answer(node.id, Map.fetch!(results, node.id))
        }
      end

    %{
      rules: Enum.find_value(nodes, &match_rules/1),
      convergence: Convergence.compare(for(%{group: g, answer: a} <- nodes, do: {g, a})),
      nodes: nodes,
      asked: Enum.map(nodes, & &1.through),
      failed: for(%{through: id, answer: {:error, error}} <- nodes, do: {id, error})
    }
  end

  defp rules_answer(id, {:ok, %{status: status, body: body}}) do
    case definition(body) do
      nil -> {:error, %Error{kind: :unexpected, node_id: id, status: status, body: body}}
      rules -> {:ok, rules}
    end
  end

  defp rules_answer(_id, {:error, %Error{}} = error), do: error

  defp match_rules(%{answer: {:ok, rules}}), do: rules
  defp match_rules(_answer), do: nil

  # ── the form ───────────────────────────────────────────────────────────────

  @doc """
  The form's rules in order: a list, or a map keyed by position (`"0"`,
  `"1"`, … as a form sends them), each as `%{"action" => _, "cidr" => _}`.
  """
  @spec rows(term()) :: [%{String.t() => String.t()}]
  def rows(rules) when is_list(rules), do: Enum.map(rules, &row/1)

  def rows(%{} = rules) do
    rules
    |> Enum.flat_map(fn {key, rule} ->
      case Integer.parse(to_string(key)) do
        {index, ""} -> [{index, row(rule)}]
        _other -> []
      end
    end)
    |> Enum.sort_by(&elem(&1, 0))
    |> Enum.map(&elem(&1, 1))
  end

  def rows(_rules), do: []

  defp row(%{} = rule),
    do: %{"action" => text(rule["action"]) || "", "cidr" => text(rule["cidr"]) || ""}

  defp row(_rule), do: %{"action" => "", "cidr" => ""}

  @doc """
  Check the form: `"default"` (`allow` or `deny`) and `"rules"` (as `rows/1`
  takes them), each an action and a network written as an address with an
  optional prefix length. Returns the rules as a node takes them, or the
  errors by key (`"default"`, `"rules.<i>.action"`, `"rules.<i>.cidr"`).
  """
  @spec validate(map()) :: {:ok, rules()} | {:error, errors()}
  def validate(params) when is_map(params) do
    default = text(params["default"])
    errors = if default in @actions, do: %{}, else: %{"default" => @choose}

    {rules, errors} =
      params["rules"]
      |> rows()
      |> Enum.with_index()
      |> Enum.map_reduce(errors, fn {%{"action" => action, "cidr" => cidr}, i}, errors ->
        errors =
          if action in @actions,
            do: errors,
            else: Map.put(errors, "rules.#{i}.action", @choose)

        errors =
          case cidr_error(cidr) do
            nil -> errors
            message -> Map.put(errors, "rules.#{i}.cidr", message)
          end

        {%{"action" => action, "cidr" => cidr}, errors}
      end)

    if errors == %{},
      do: {:ok, %{"default" => default, "rules" => rules}},
      else: {:error, errors}
  end

  defp cidr_error(""), do: @cidr_required

  defp cidr_error(cidr) do
    {address, prefix} =
      case String.split(cidr, "/", parts: 2) do
        [address] -> {address, nil}
        [address, prefix] -> {address, prefix}
      end

    with {:ok, ip} <- :inet.parse_address(:binary.bin_to_list(address)),
         true <- prefix_ok?(prefix, if(tuple_size(ip) == 4, do: 32, else: 128)) do
      nil
    else
      _invalid -> @cidr_invalid
    end
  end

  defp prefix_ok?(nil, _max), do: true

  defp prefix_ok?(prefix, max) do
    case Integer.parse(prefix) do
      {n, ""} -> n >= 0 and n <= max
      _other -> false
    end
  end

  # ── writing ────────────────────────────────────────────────────────────────

  @doc """
  Replace the global rules with `rules` on every `:routes` target: once per
  node that keeps its own, once per shared store. A write a node applied
  announces `{:changed, :ip_rules, :all}`.

  Options: `:only` (the node ids to retry), and `:targets`, `:statuses` and
  `:timeout_ms` for `Fleet.Write.run/4`.
  """
  @spec put(Credential.t(), rules(), keyword()) :: Write.Result.t()
  def put(%Credential{} = credential, rules, opts \\ []) when is_map(rules) do
    Write.run(
      :routes,
      credential,
      &Api.Routes.put_ip_rules(&1, &2, rules, &3),
      [changed: {:ip_rules, :all}] ++ Keyword.take(opts, @write_opts)
    )
  end

  # ── the dry run ────────────────────────────────────────────────────────────

  @doc """
  Check the dry run's form: `"method"` (capital letters, upcased as typed),
  `"path"` (starting with `/`) and `"ip"` (an IPv4 or IPv6 address), each
  trimmed. Returns the request, or the errors by field.
  """
  @spec validate_request(map()) :: {:ok, request()} | {:error, errors()}
  def validate_request(params) when is_map(params) do
    method = params["method"] |> text() |> then(&(&1 && String.upcase(&1)))
    path = text(params["path"])
    ip = text(params["ip"])

    errors =
      %{}
      |> check(
        "method",
        method,
        &Regex.match?(~r/\A[A-Z]+\z/, &1),
        "An HTTP method is capital letters only."
      )
      |> check("path", path, &String.starts_with?(&1, "/"), "A request path starts with /.")
      |> check(
        "ip",
        ip,
        &match?({:ok, _}, :inet.parse_address(:binary.bin_to_list(&1))),
        "Must be an IPv4 or IPv6 address."
      )

    if errors == %{},
      do: {:ok, %{"method" => method, "path" => path, "ip" => ip}},
      else: {:error, errors}
  end

  defp check(errors, field, nil, _valid?, _message), do: Map.put(errors, field, "Required.")

  defp check(errors, field, value, valid?, message),
    do: if(valid?.(value), do: errors, else: Map.put(errors, field, message))

  @doc """
  What every node that manages routes would do with `request`: each one asked
  `POST /admin/routes/test`, one row per node (the nodes of a shared store
  included: each decides by its own snapshot of it). `convergence` compares
  the answers; `:drifted` is two nodes that would not treat the request
  alike.

  Options: `:targets`, `:statuses`.
  """
  @spec dry_run(Credential.t(), request(), keyword()) :: dry_run()
  def dry_run(%Credential{} = credential, request, opts \\ []) when is_map(request) do
    statuses = Keyword.get_lazy(opts, :statuses, &Fleet.statuses/0)
    nodes = opts |> groups() |> Enum.flat_map(& &1.nodes)

    rows =
      nodes
      |> Fleet.read_each(&Api.Routes.test_route(&1, credential, request), statuses: statuses)
      |> Enum.map(fn {id, result} -> %{node_id: id, answer: test_answer(id, result)} end)

    %{
      request: request,
      rows: rows,
      convergence: Convergence.compare(for(%{node_id: id, answer: a} <- rows, do: {id, a})),
      asked: Enum.map(rows, & &1.node_id),
      failed: for(%{node_id: id, answer: {:error, error}} <- rows, do: {id, error})
    }
  end

  defp test_answer(_id, {:ok, %{body: %{"decision" => _} = body}}),
    do: {:ok, Map.take(body, ~w(decision reason route_id ip_rule))}

  defp test_answer(id, {:ok, %{status: status, body: body}}),
    do: {:error, %Error{kind: :unexpected, node_id: id, status: status, body: body}}

  defp test_answer(_id, {:error, %Error{}} = error), do: error

  # ── shared ─────────────────────────────────────────────────────────────────

  defp text(value) when is_binary(value) do
    case String.trim(value) do
      "" -> nil
      text -> text
    end
  end

  defp text(_value), do: nil

  defp groups(opts) do
    Keyword.get_lazy(opts, :targets, fn ->
      {:ok, groups} = Fleet.targets(:routes)
      groups
    end)
  end

  defp picked(opts) do
    statuses = Keyword.get_lazy(opts, :statuses, &Fleet.statuses/0)
    {statuses, Enum.map(groups(opts), &{&1, pick(&1, statuses)})}
  end

  # The node a group is read through: the first that answers, by its status.
  @spec pick(Group.t(), %{String.t() => Snapshot.status()}) :: Node.t()
  defp pick(%Group{nodes: [first | _] = nodes}, statuses) do
    Enum.find(nodes, first, &(Map.get(statuses, &1.id) not in [:unreachable, :unauthorized]))
  end
end
