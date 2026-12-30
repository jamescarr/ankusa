defmodule AnkusaConsole.Fleet.Convergence do
  @moduledoc """
  Whether the nodes agree on an object, over one answer per target group
  (`AnkusaConsole.Fleet.Targets`):

    * `:drifted` when two groups answered different values;
    * `:unknown` when a group did not answer and the rest agree (or none
      answered);
    * `:shared` when there is one group, of several nodes: one store holds the
      object for all of them;
    * `:in_sync` when every group answered the same value.

  The values are compared after `normalize`, which drops what is each node's
  own (a revision, a timestamp). `values` lists each distinct value with the
  nodes that answered it, so a page can name them; `unanswered` lists the
  nodes of the groups that did not answer.
  """

  alias AnkusaConsole.Fleet.Targets.Group

  @type status :: :in_sync | :drifted | :unknown | :shared

  @type t :: %__MODULE__{
          status: status(),
          values: [%{value: term(), nodes: [String.t()]}],
          unanswered: [String.t()]
        }

  defstruct status: :unknown, values: [], unanswered: []

  @typedoc "Who answered: a target group, a list of node ids, or one node id."
  @type who :: Group.t() | [String.t()] | String.t()

  @doc """
  Compare one answer per group, `{group, {:ok, value} | {:error, reason}}`.
  `values` keeps the order in which each distinct value first answered, its
  nodes sorted.
  """
  @spec compare([{who(), {:ok, term()} | {:error, term()}}], (term() -> term())) :: t()
  def compare(answers, normalize \\ & &1) when is_list(answers) do
    {answered, unanswered} =
      Enum.split_with(answers, fn {_who, answer} -> match?({:ok, _value}, answer) end)

    values =
      answered
      |> Enum.reduce([], fn {who, {:ok, value}}, acc ->
        value = normalize.(value)
        ids = ids(who)

        case Enum.find_index(acc, &(&1.value == value)) do
          nil -> [%{value: value, nodes: ids} | acc]
          i -> List.update_at(acc, i, &%{&1 | nodes: &1.nodes ++ ids})
        end
      end)
      |> Enum.reverse()
      |> Enum.map(&%{&1 | nodes: Enum.sort(&1.nodes)})

    unanswered = unanswered |> Enum.flat_map(fn {who, _error} -> ids(who) end) |> Enum.sort()

    %__MODULE__{
      status: status(values, unanswered, answers),
      values: values,
      unanswered: unanswered
    }
  end

  defp status([_, _ | _], _unanswered, _answers), do: :drifted
  defp status([], _unanswered, _answers), do: :unknown
  defp status(_one, [_ | _], _answers), do: :unknown

  defp status(_one, [], [{who, _answer}]),
    do: if(length(ids(who)) > 1, do: :shared, else: :in_sync)

  defp status(_one, [], _answers), do: :in_sync

  defp ids(%Group{nodes: nodes}), do: Enum.map(nodes, & &1.id)
  defp ids(ids) when is_list(ids), do: ids
  defp ids(id) when is_binary(id), do: [id]
end
