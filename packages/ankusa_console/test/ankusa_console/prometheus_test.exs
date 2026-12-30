defmodule AnkusaConsole.PrometheusTest do
  use ExUnit.Case, async: true

  alias AnkusaConsole.Prometheus

  test "keeps only the families asked for, compared whole, in body order" do
    body = """
    # HELP ankusa_queue_pending Pending rows.
    # TYPE ankusa_queue_pending gauge
    ankusa_queue_pending{instance="default"} 3
    ankusa_queue_pending_total 99
    ankusa_ingest_duration_seconds_bucket{le="0.1"} 4
    ankusa_ingest_duration_seconds_sum 1.5
    ankusa_ingest_duration_seconds_count 4

    ankusa_queue_pending{instance="other"} 4
    """

    assert Prometheus.parse(body, ["ankusa_queue_pending", "ankusa_dlq_rows"]) == %{
             "ankusa_queue_pending" => [
               {%{"instance" => "default"}, 3},
               {%{"instance" => "other"}, 4}
             ],
             "ankusa_dlq_rows" => []
           }

    assert Prometheus.parse(body, ["ankusa_ingest_duration_seconds"]) ==
             %{"ankusa_ingest_duration_seconds" => []}
  end

  test "label values with escapes, several labels, spaces between them, a trailing comma" do
    body = ~S"""
    m{a="x\\y",b="say \"hi\"",c="one\ntwo"} 1
    m{ a="1", b="2", } 2
    m{} 3
    m 4
    m{a="1",a="2"} 5
    """

    assert %{"m" => samples} = Prometheus.parse(body, ["m"])

    assert samples == [
             {%{"a" => "x\\y", "b" => ~s(say "hi"), "c" => "one\ntwo"}, 1},
             {%{"a" => "1", "b" => "2"}, 2},
             {%{}, 3},
             {%{}, 4},
             {%{"a" => "2"}, 5}
           ]
  end

  test "values: integers, floats, exponents, the special values; a timestamp is ignored" do
    body = """
    m{k="int"} 42
    m{k="neg"} -7
    m{k="float"} 1.5
    m{k="exp"} 1.0e+06
    m{k="nan"} NaN
    m{k="inf"} +Inf
    m{k="ninf"} -Inf
    m{k="ts"} 12 1700000000000
    m{k="crlf"} 8\r
    """

    values = for {%{"k" => k}, v} <- Prometheus.parse(body, ["m"])["m"], into: %{}, do: {k, v}

    assert values == %{
             "int" => 42,
             "neg" => -7,
             "float" => 1.5,
             "exp" => 1.0e6,
             "nan" => :nan,
             "inf" => :infinity,
             "ninf" => :neg_infinity,
             "ts" => 12,
             "crlf" => 8
           }
  end

  test "a line it cannot read is skipped and the lines around it are kept" do
    body = """
    m{k="first"} 1
    m{k="unterminated} 2
    m{k=unquoted} 3
    m{="x"} 4
    m{k="a" j="b"} 5
    m{k="novalue"}
    m{k="word"} many
    m{k="last"} 6
    """

    assert Prometheus.parse(body, ["m"]) == %{
             "m" => [{%{"k" => "first"}, 1}, {%{"k" => "last"}, 6}]
           }
  end

  test "an empty body, and a body whose last line has no newline" do
    assert Prometheus.parse("", ["m"]) == %{"m" => []}
    assert Prometheus.parse("m 1\nm 2", ["m"]) == %{"m" => [{%{}, 1}, {%{}, 2}]}
  end

  test "nothing returned refers to the body" do
    long = String.duplicate("t", 200)

    body =
      String.duplicate("filler_metric 1\n", 100) <>
        ~s(m{tenant_id="#{long}",escaped="a\\"#{long}"} 1\n)

    assert %{"m" => [{labels, 1}]} = Prometheus.parse(body, ["m"])
    assert labels["tenant_id"] == long

    for binary <- Map.keys(labels) ++ Map.values(labels) do
      assert :binary.referenced_byte_size(binary) == byte_size(binary)
    end
  end
end
