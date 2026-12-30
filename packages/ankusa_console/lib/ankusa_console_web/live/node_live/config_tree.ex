defmodule AnkusaConsoleWeb.NodeLive.ConfigTree do
  @moduledoc """
  A node's `/v1/config` as a tree that folds, and the filter that finds a key
  in it: the Config tab of `AnkusaConsoleWeb.NodeLive`.

  `build/3` turns the decoded body into entries, keeping only what a filter
  matches; `tree/1` renders them as nested `<details>`. A value is shown as
  the node sent it, as JSON: a redacted secret is `"[REDACTED]"`.
  """
  use Phoenix.Component

  alias Phoenix.LiveView.JS

  @limit 2_000

  @typedoc """
  One key of the config. `path` is how the operator names it
  (`rate_limits.overrides`, `admin.auth.tokens[0].id`); `id` is its position
  in the whole tree (`"3-0-1"`), the same whatever the filter.
  """
  @type entry :: %{
          id: String.t(),
          path: String.t(),
          key: String.t(),
          kind: :object | :list | :leaf,
          value: String.t() | nil,
          size: non_neg_integer(),
          children: [entry()]
        }

  @type t :: %{
          entries: [entry()],
          leaves: non_neg_integer(),
          matched: non_neg_integer(),
          truncated: boolean()
        }

  @doc """
  The entries of `config` that `query` matches, at most `limit` (#{@limit})
  of them, depth first.

  An object's keys are sorted. A leaf is a scalar, or an empty object or list
  (`{}`, `[]`). With a query (trimmed; `nil` or empty is none), a leaf is kept
  when its path or its value contains it, ignoring case, and an object or a
  list when it keeps a child. `leaves` counts every leaf of the config,
  `matched` those kept, and `truncated` says some kept entries were left out
  for the limit.
  """
  @spec build(term(), String.t() | nil, pos_integer()) :: t()
  def build(config, query, limit \\ @limit) do
    needle = needle(query)
    {entries, leaves, matched} = children(config, "", "", needle)
    {entries, budget} = take(entries, limit)
    %{entries: entries, leaves: leaves, matched: matched, truncated: budget < 0}
  end

  defp needle(nil), do: nil

  defp needle(query) do
    case query |> String.trim() |> String.downcase() do
      "" -> nil
      needle -> needle
    end
  end

  # The children of a container, with how many leaves it holds and how many
  # of them the needle kept.
  defp children(map, path, id, needle) when is_map(map) and map_size(map) > 0 do
    map
    |> Enum.map(fn {key, value} -> {to_string(key), value} end)
    |> Enum.sort_by(&elem(&1, 0))
    |> Enum.with_index()
    |> Enum.map(fn {{key, value}, i} -> {key, join(path, key), value, i} end)
    |> collect(id, needle)
  end

  defp children([_ | _] = list, path, id, needle) do
    list
    |> Enum.with_index()
    |> Enum.map(fn {value, i} -> {"[#{i}]", "#{path}[#{i}]", value, i} end)
    |> collect(id, needle)
  end

  defp children(_scalar, _path, _id, _needle), do: {[], 0, 0}

  defp collect(items, id, needle) do
    Enum.reduce(items, {[], 0, 0}, fn {key, path, value, i}, {acc, leaves, matched} ->
      child_id = if id == "", do: "#{i}", else: "#{id}-#{i}"
      {entry, child_leaves, child_matched} = entry(key, path, value, child_id, needle)
      acc = if entry, do: [entry | acc], else: acc
      {acc, leaves + child_leaves, matched + child_matched}
    end)
    |> then(fn {acc, leaves, matched} -> {Enum.reverse(acc), leaves, matched} end)
  end

  defp entry(key, path, value, id, needle) do
    case container(value) do
      nil ->
        shown = shown(value)
        kept? = matches?(path, needle) or matches?(shown, needle)
        entry = %{id: id, path: path, key: key, kind: :leaf, value: shown, size: 0, children: []}
        if kept?, do: {entry, 1, 1}, else: {nil, 1, 0}

      kind ->
        {kids, leaves, matched} = children(value, path, id, needle)

        entry =
          if kids != [],
            do: %{
              id: id,
              path: path,
              key: key,
              kind: kind,
              value: nil,
              size: Enum.count(value),
              children: kids
            }

        {entry, leaves, matched}
    end
  end

  defp container(map) when is_map(map) and map_size(map) > 0, do: :object
  defp container([_ | _]), do: :list
  defp container(_leaf), do: nil

  defp matches?(_text, nil), do: true
  defp matches?(text, needle), do: text |> String.downcase() |> String.contains?(needle)

  defp shown(value) when value == %{}, do: "{}"
  defp shown([]), do: "[]"
  defp shown(value), do: JSON.encode!(value)

  defp join("", key), do: key
  defp join(path, key), do: path <> "." <> key

  # At most `budget` entries, depth first; the budget left (below 0 when some
  # were left out).
  defp take(entries, budget) do
    Enum.reduce(entries, {[], budget}, fn
      _entry, {acc, budget} when budget <= 0 ->
        {acc, budget - 1}

      entry, {acc, budget} ->
        {kids, budget} = take(entry.children, budget - 1)
        {[%{entry | children: kids} | acc], budget}
    end)
    |> then(fn {acc, budget} -> {Enum.reverse(acc), budget} end)
  end

  @doc """
  The entries as a tree: an object or a list is a `<details>` that folds,
  open when the tree is `filtered` so every match shows; a leaf is its key and
  its value. Each `li` carries `data-path`.

  A branch the operator opened stays open while the page updates; the tree of
  a filter and the tree without one are told apart by their ids, so clearing
  the filter folds the tree again.
  """
  attr :entries, :list, required: true
  attr :filtered, :boolean, default: false

  def tree(assigns) do
    ~H"""
    <ul class="space-y-0.5">
      <li :for={entry <- @entries} data-path={entry.path}>
        <%= if entry.kind == :leaf do %>
          <div class="flex gap-3 py-0.5 pl-5">
            <span class="shrink-0 font-mono text-base-content/70">{entry.key}</span>
            <span class="min-w-0 font-mono break-all">{entry.value}</span>
          </div>
        <% else %>
          <details
            id={"cfg-#{if @filtered, do: "f", else: "a"}-#{entry.id}"}
            open={@filtered}
            phx-mounted={JS.ignore_attributes("open")}
          >
            <summary class="flex cursor-pointer list-none items-center gap-1 rounded-field py-0.5 hover:bg-base-200 [&::-webkit-details-marker]:hidden">
              <span
                aria-hidden="true"
                class="hero-chevron-right-micro size-4 shrink-0 text-base-content/70 transition-transform duration-150 [details[open]>summary>&]:rotate-90"
              />
              <span class="font-mono">{entry.key}</span>
              <span class="text-sm text-base-content/70">{size(entry)}</span>
            </summary>
            <div class="ml-2 border-l border-base-300 pl-3">
              <.tree entries={entry.children} filtered={@filtered} />
            </div>
          </details>
        <% end %>
      </li>
    </ul>
    """
  end

  defp size(%{kind: :object, size: 1}), do: "1 key"
  defp size(%{kind: :object, size: n}), do: "#{n} keys"
  defp size(%{kind: :list, size: 1}), do: "1 item"
  defp size(%{kind: :list, size: n}), do: "#{n} items"
end
