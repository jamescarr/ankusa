# ARC-1: a node whose archive is its own disk and has no retention says so,
# through the real edge router and the node's own log.
#
#   * the drill's default node (`:storage` role, `storage.blob_store:
#     LocalFS`, `archive.retention_days` unset): `GET /ready` is `200` with
#     `"status":"ready"`, `"archive":"failing"` and `"reasons":{"archive":
#     "no_retention"}`, and its boot logged the warning once;
#   * the same with `archive: %{retention_days: 30}`: `"archive":"ok"`, no
#     reason, no warning;
#   * a node without the `:storage` role, and one that archives to another
#     blob store (`Ankusa.Test.CountingBlobStore`): no `archive` key, no
#     warning.

alias Bench.TenantDrill, as: Drill

defmodule Bench.TenantDrill.ArchiveLabel.LogCounter do
  @moduledoc false
  # A `:logger` handler counting the boot warning of an archive with no retention.
  @needle "archive.retention_days is not set"

  def log(%{msg: msg}, %{config: %{counter: counter}}) do
    text =
      case msg do
        {:string, chardata} -> IO.chardata_to_string(chardata)
        {:report, report} -> inspect(report)
        {format, args} -> format |> :io_lib.format(args) |> IO.chardata_to_string()
      end

    if String.contains?(text, @needle), do: :counters.add(counter, 1, 1)
    :ok
  end
end

fn ->
  counter = :counters.new(1, [])
  handler = :drill_archive_label

  # The runner logs at `:error` only; the warning comes from `Ankusa.Instance`,
  # so that module alone is let through, to this handler and not the console.
  {:ok, %{level: console_level}} = :logger.get_handler_config(:default)

  :ok =
    :logger.add_handler(handler, Bench.TenantDrill.ArchiveLabel.LogCounter, %{
      config: %{counter: counter},
      level: :all
    })

  :ok = :logger.update_handler_config(:default, :level, :error)
  :ok = :logger.set_module_level(Ankusa.Instance, :warning)

  # Boots a node, reads its `/ready` through the edge router, stops it:
  # `{http_status, body, warnings_its_boot_logged}`.
  probe = fn opts ->
    before = :counters.get(counter, 1)
    config = Drill.edge(opts)
    warned = :counters.get(counter, 1) - before

    conn =
      Ankusa.Edge.Router.call(
        Plug.Test.conn(:get, "/ready"),
        Ankusa.Edge.Router.init(instance: config.instance)
      )

    Drill.stop(config)
    {conn.status, JSON.decode!(conn.resp_body), warned}
  end

  try do
    {http, default, default_warned} = probe.([])
    {retention_http, retained, retained_warned} = probe.(archive: %{retention_days: 30})
    {edge_http, edge_only, edge_warned} = probe.(roles: [:edge, :dispatch])

    {object_http, object_store, object_warned} =
      probe.(storage: %{blob_store: {Ankusa.Test.CountingBlobStore, []}})

    reasons = Map.get(default, "reasons", %{})

    checks = [
      {http == 200 and default["status"] == "ready",
       "the default node answered #{http} #{inspect(default)}, not 200 ready"},
      {default["archive"] == "failing" and reasons["archive"] == "no_retention",
       "the default node's /ready is #{inspect(default)}, not archive failing (no_retention)"},
      {default_warned == 1, "the default node's boot logged the warning #{default_warned} times"},
      {retention_http == 200 and retained["archive"] == "ok" and
         not Map.has_key?(Map.get(retained, "reasons", %{}), "archive"),
       "with archive.retention_days 30 /ready answered #{retention_http} #{inspect(retained)}"},
      {retained_warned == 0,
       "with archive.retention_days 30 the boot warned #{retained_warned} times"},
      {edge_http == 200 and not Map.has_key?(edge_only, "archive") and edge_warned == 0,
       "without the :storage role /ready answered #{edge_http} #{inspect(edge_only)}, " <>
         "#{edge_warned} warnings"},
      {object_http == 200 and not Map.has_key?(object_store, "archive") and object_warned == 0,
       "archiving to another blob store /ready answered #{object_http} #{inspect(object_store)}, " <>
         "#{object_warned} warnings"}
    ]

    case Enum.find(checks, fn {ok?, _why} -> not ok? end) do
      nil ->
        {:ok,
         default: default["archive"],
         reason: reasons["archive"],
         status: default["status"],
         http: http,
         with_retention: retained["archive"],
         no_storage_role: if(Map.has_key?(edge_only, "archive"), do: "present", else: "absent")}

      {false, why} ->
        {:error, why}
    end
  after
    :logger.unset_module_level(Ankusa.Instance)
    :logger.update_handler_config(:default, :level, console_level)
    :logger.remove_handler(handler)
  end
end
