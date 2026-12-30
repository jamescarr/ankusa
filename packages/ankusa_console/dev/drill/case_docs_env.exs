# DOC-1: the environment table of `docs/console.md` names every variable
# `AnkusaConsole.Config` reads, and no other. The table is the first one whose
# first column is headed `Variable`; each of its rows names its variables in
# backticks in that column, written in full. It reads no node.

fn ->
  page = Path.expand("../../../../docs/console.md", __DIR__)

  table_rows = fn lines ->
    lines
    |> Enum.drop_while(&(not String.match?(&1, ~r/^\|\s*Variable\s*\|/)))
    |> case do
      [] -> nil
      [_header, _separator | rest] -> Enum.take_while(rest, &String.starts_with?(&1, "|"))
    end
  end

  first_cell_names = fn row ->
    [_, cell | _] = String.split(row, "|")
    Regex.scan(~r/`([^`]+)`/, cell, capture: :all_but_first) |> List.flatten()
  end

  with {:read, {:ok, text}} <- {:read, File.read(page)},
       rows when is_list(rows) <- table_rows.(String.split(text, "\n")) do
    documented = Enum.flat_map(rows, first_cell_names)
    in_config = AnkusaConsole.Config.variables()

    twice =
      documented
      |> Enum.frequencies()
      |> Enum.filter(&(elem(&1, 1) > 1))
      |> Enum.map(&elem(&1, 0))

    missing = in_config -- documented
    extra = Enum.uniq(documented) -- in_config

    cond do
      twice != [] ->
        {:error, "docs/console.md lists #{Enum.join(twice, ", ")} twice"}

      missing != [] or extra != [] ->
        lacks = if missing != [], do: ["lacks #{Enum.join(missing, ", ")}"], else: []

        has =
          if extra != [],
            do: ["has #{Enum.join(extra, ", ")}, which AnkusaConsole.Config does not read"],
            else: []

        {:error, "docs/console.md's table " <> Enum.join(lacks ++ has, " and ")}

      true ->
        {:ok,
         documented: length(documented),
         in_config: length(in_config),
         missing: length(missing),
         extra: length(extra)}
    end
  else
    {:read, {:error, reason}} ->
      {:error, "docs/console.md cannot be read: #{:file.format_error(reason)}"}

    nil ->
      {:error, "docs/console.md has no table whose first column is Variable"}
  end
end
