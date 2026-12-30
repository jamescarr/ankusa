defmodule AnkusaConsoleWeb.DlqLive do
  @moduledoc """
  `/dlq`, dead letters: not built yet (`AnkusaConsoleWeb.Placeholder`).
  """
  use AnkusaConsoleWeb.Placeholder,
    title: "Dead letters",
    sentence: "What failed to deliver, on which node, for which tenant and sink.",
    current: :dlq
end
