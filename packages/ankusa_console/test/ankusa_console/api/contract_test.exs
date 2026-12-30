defmodule AnkusaConsole.Api.ContractTest do
  # Every operation the console calls, held against core's OpenAPI document:
  # a route renamed or moved in core fails here, and `ci.yml` runs this package
  # whenever `packages/ankusa/priv/openapi/**` changes.
  use ExUnit.Case, async: true

  alias AnkusaConsole.Api.{Admin, Routes}

  @document Path.expand("../../../../ankusa/priv/openapi/admin.v1.yaml", __DIR__)

  # Served by the node, not in the document.
  @undocumented ~w(list_sources create_source get_source update_source delete_source)a

  # The document has one `GET /health` path (`getHealth`, the operator API's)
  # and says the routes listener serves it too, so the routes listener's
  # health is held against that same entry.
  @operation_ids %{get_routes_health: "getHealth"}

  @methods ~w(get put post patch delete)

  setup_all do
    documented =
      for {path, item} <- YamlElixir.read_from_file!(@document)["paths"],
          {method, %{"operationId" => id}} <- item,
          method in @methods,
          into: %{},
          do: {id, {String.to_existing_atom(method), path}}

    %{documented: documented, operations: Admin.operations() ++ Routes.operations()}
  end

  defp operation_id(name) do
    Map.get_lazy(@operation_ids, name, fn ->
      <<first::utf8, rest::binary>> = name |> Atom.to_string() |> Macro.camelize()
      String.downcase(<<first::utf8>>) <> rest
    end)
  end

  test "every documented operation has the document's method and path", ctx do
    mismatches =
      for {name, method, path} <- ctx.operations,
          {:ok, {doc_method, doc_path}} <- [Map.fetch(ctx.documented, operation_id(name))],
          {method, path} != {doc_method, doc_path} do
        "#{name}: console #{method} #{path}, document #{doc_method} #{doc_path}"
      end

    assert mismatches == []
  end

  test "only the five source operations are missing from the document", ctx do
    missing =
      for {name, _method, _path} <- ctx.operations,
          not Map.has_key?(ctx.documented, operation_id(name)),
          do: name

    assert Enum.sort(missing) == Enum.sort(@undocumented)
    assert length(ctx.operations) == 36
  end
end
