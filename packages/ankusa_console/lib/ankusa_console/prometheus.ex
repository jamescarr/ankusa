defmodule AnkusaConsole.Prometheus do
  @moduledoc """
  The few metric families the console reads from a node's `/metrics`, out of
  the Prometheus text format.

  `parse/2` keeps only the families it is asked for. A line's metric name is
  read first and compared whole (`x_bucket` and `x_count` are not `x`); a line
  of any other family, a `#` line and an empty line are passed over without
  reading their labels, so the cost of a scrape is mostly the families kept.

  Every label name and value kept is a copy (`:binary.copy/1`), never a part
  of the body: a scrape can be megabytes, and a sub-binary of it held in a
  snapshot would keep all of it alive.

  Label values may carry the format's escapes (`\\\\`, `\\"`, `\\n`). A value is
  an integer when it reads as one, else a float; `NaN`, `+Inf` and `-Inf` are
  `:nan`, `:infinity` and `:neg_infinity`. A sample's timestamp is ignored. A
  line that cannot be read is skipped.
  """

  @type labels :: %{String.t() => String.t()}
  @type value :: integer() | float() | :nan | :infinity | :neg_infinity
  @type sample :: {labels(), value()}

  @doc """
  The samples of `families` in `body`, by family, in the order the body has
  them. Every family asked for is a key; one the body lacks is `[]`.
  """
  @spec parse(binary(), [String.t()]) :: %{String.t() => [sample()]}
  def parse(body, families) when is_binary(body) and is_list(families) do
    wanted = Map.new(families, &{&1, []})

    body
    |> lines(wanted)
    |> Map.new(fn {family, samples} -> {family, Enum.reverse(samples)} end)
  end

  defp lines(<<>>, acc), do: acc

  defp lines(body, acc) do
    case :binary.match(body, "\n") do
      {at, 1} ->
        line = binary_part(body, 0, at)
        rest = binary_part(body, at + 1, byte_size(body) - at - 1)
        lines(rest, line(line, acc))

      :nomatch ->
        line(body, acc)
    end
  end

  defp line(line, acc) do
    name = binary_part(line, 0, name_length(line, 0))

    case acc do
      %{^name => samples} ->
        rest = binary_part(line, byte_size(name), byte_size(line) - byte_size(name))

        case sample(rest) do
          {:ok, sample} -> %{acc | name => [sample | samples]}
          :error -> acc
        end

      _other ->
        acc
    end
  end

  defp name_length(line, n) do
    case line do
      <<_::binary-size(^n), c, _::binary>> when c in [?{, ?\s, ?\t, ?\r] -> n
      <<_::binary-size(^n), _c, _::binary>> -> name_length(line, n + 1)
      _end -> n
    end
  end

  defp sample(<<"{", rest::binary>>) do
    with {:ok, labels, rest} <- labels(rest, %{}), do: value(rest, labels)
  end

  defp sample(rest), do: value(rest, %{})

  # `name="value"` pairs up to the closing brace, a comma between them and an
  # optional one after the last.
  defp labels(rest, labels) do
    case skip_space(rest) do
      <<"}", rest::binary>> ->
        {:ok, labels, rest}

      rest ->
        with {:ok, name, rest} <- label_name(rest),
             <<"=\"", rest::binary>> <- skip_space(rest),
             {:ok, value, rest} <- label_value(rest, 0, []) do
          next(skip_space(rest), Map.put(labels, name, value))
        else
          _other -> :error
        end
    end
  end

  defp next(<<",", rest::binary>>, labels), do: labels(rest, labels)
  defp next(<<"}", rest::binary>>, labels), do: {:ok, labels, rest}
  defp next(_rest, _labels), do: :error

  defp label_name(rest) do
    case label_name_length(rest, 0) do
      0 -> :error
      n -> {:ok, :binary.copy(binary_part(rest, 0, n)), skip(rest, n)}
    end
  end

  defp label_name_length(rest, n) do
    case rest do
      <<_::binary-size(^n), c, _::binary>>
      when c in ?a..?z or c in ?A..?Z or c in ?0..?9 or c == ?_ ->
        label_name_length(rest, n + 1)

      _other ->
        n
    end
  end

  # Up to the closing quote: the runs between escapes are kept as parts of
  # the line, and joined into one fresh binary at the end.
  defp label_value(rest, n, parts) do
    case rest do
      <<run::binary-size(^n), "\"", rest::binary>> ->
        {:ok, join([run | parts]), rest}

      <<run::binary-size(^n), "\\", c, rest::binary>> ->
        label_value(rest, 0, [unescape(c), run | parts])

      <<_::binary-size(^n), _c, _::binary>> ->
        label_value(rest, n + 1, parts)

      _unterminated ->
        :error
    end
  end

  defp unescape(?n), do: "\n"
  defp unescape(c), do: <<c>>

  defp join([run]), do: :binary.copy(run)
  defp join(parts), do: parts |> Enum.reverse() |> IO.iodata_to_binary() |> :binary.copy()

  defp value(rest, labels) do
    rest = skip_space(rest)

    case number(binary_part(rest, 0, token_length(rest, 0))) do
      {:ok, value} -> {:ok, {labels, value}}
      :error -> :error
    end
  end

  defp token_length(rest, n) do
    case rest do
      <<_::binary-size(^n), c, _::binary>> when c in [?\s, ?\t, ?\r] -> n
      <<_::binary-size(^n), _c, _::binary>> -> token_length(rest, n + 1)
      _end -> n
    end
  end

  defp number("NaN"), do: {:ok, :nan}
  defp number("+Inf"), do: {:ok, :infinity}
  defp number("Inf"), do: {:ok, :infinity}
  defp number("-Inf"), do: {:ok, :neg_infinity}
  defp number(""), do: :error

  defp number(token) do
    case Integer.parse(token) do
      {integer, ""} ->
        {:ok, integer}

      _other ->
        case Float.parse(token) do
          {float, ""} -> {:ok, float}
          _other -> :error
        end
    end
  end

  defp skip_space(<<c, rest::binary>>) when c in [?\s, ?\t], do: skip_space(rest)
  defp skip_space(rest), do: rest

  defp skip(rest, n), do: binary_part(rest, n, byte_size(rest) - n)
end
