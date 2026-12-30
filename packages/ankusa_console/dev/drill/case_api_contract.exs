# API-2: every operation the console calls, held against core's OpenAPI
# document (`packages/ankusa/priv/openapi/admin.v1.yaml`): the same method and
# path under its `operationId`, the camel-case form of the function's name
# (`get_routes_health` is `getHealth`: the document has one `GET /health`,
# which it says the routes listener also serves). Only the five source operations, which
# the node serves outside the document, may be missing from it.

fn ->
  alias AnkusaConsole.Api.{Admin, Routes}

  document = Path.expand("../../../ankusa/priv/openapi/admin.v1.yaml", __DIR__)
  undocumented = ~w(list_sources create_source get_source update_source delete_source)a
  methods = ~w(get put post patch delete)

  documented =
    for {path, item} <- YamlElixir.read_from_file!(document)["paths"],
        {method, %{"operationId" => id}} <- item,
        method in methods,
        into: %{},
        do: {id, {String.to_existing_atom(method), path}}

  operation_id = fn
    :get_routes_health ->
      "getHealth"

    name ->
      <<first::utf8, rest::binary>> = name |> Atom.to_string() |> Macro.camelize()
      String.downcase(<<first::utf8>>) <> rest
  end

  operations = Admin.operations() ++ Routes.operations()

  {found, missing} =
    Enum.split_with(operations, fn {name, _, _} ->
      Map.has_key?(documented, operation_id.(name))
    end)

  mismatches =
    for {name, method, path} <- found,
        {doc_method, doc_path} <- [Map.fetch!(documented, operation_id.(name))],
        {method, path} != {doc_method, doc_path} do
      "#{name}: console #{method} #{path}, document #{doc_method} #{doc_path}"
    end

  missing_names = Enum.map(missing, fn {name, _, _} -> name end)
  not_in_document = missing_names -- undocumented
  documented_sources = undocumented -- missing_names

  cond do
    mismatches != [] ->
      {:error, "the document differs: " <> Enum.join(mismatches, "; ")}

    not_in_document != [] ->
      {:error, "not in the document: #{Enum.join(not_in_document, ", ")}"}

    documented_sources != [] ->
      {:error,
       "now in the document, list them as documented: #{Enum.join(documented_sources, ", ")}"}

    true ->
      {:ok,
       operations: length(operations),
       documented: length(found),
       undocumented: length(missing),
       mismatches: length(mismatches)}
  end
end
