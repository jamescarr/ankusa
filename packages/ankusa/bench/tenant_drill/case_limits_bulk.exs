# CP-2: limits at scale (ADR 0007 §8), through the real routers with token
# authentication. One `PUT /v1/rate-limits` of 1 000 tenants answers
# `{"put":1000,"deleted":0,"unchanged":0}` and writes one `rate_limit.bulk`
# audit row; the same body again is all `unchanged` and writes none. With 1 001
# overrides `GET /v1/rate-limits?limit=1000` is a page of 1 000 and a
# `next_cursor`, and the next page holds the last one and `null`: every tenant
# once, in name order. A single `PUT` of the limit a tenant already has leaves
# its drained bucket drained (its next hook is still `429`) and writes no audit
# row, while a changed one lets it in. A bulk body with one bad limit is `400`
# naming that tenant and changes no tenant of it; 1 001 tenants is `400`; a
# body mixing a delete, a change and an unchanged limit counts each. A token
# without `tenant:*` is `403` on the bulk route. The pages are the same after a
# restart.

alias Bench.TenantDrill, as: Drill
alias Ankusa.Admin.Auth.Token

fn ->
  token = fn id, scopes -> %{id: id, sha256: Token.hash(id), scopes: scopes} end
  bearer = fn id -> [{"authorization", "Bearer " <> id}] end
  every = Ankusa.Principal.scopes()

  config =
    Drill.edge(
      admin: %{
        auth: %{
          mode: :token,
          tokens: [
            token.("operator", every ++ ["tenant:*"]),
            token.("acme", every ++ ["tenant:acme"])
          ]
        }
      }
    )

  admin = fn config, method, path, body, as ->
    Drill.admin(config, method, path, body, bearer.(as))
  end

  op = fn config, method, path, body -> admin.(config, method, path, body, "operator") end

  audit = fn config, action ->
    {200, %{"entries" => entries}, _} =
      op.(config, :get, "/v1/audit?action=#{action}&limit=1000", nil)

    entries
  end

  all_rows = fn config ->
    {200, %{"entries" => entries}, _} = op.(config, :get, "/v1/audit?limit=1000", nil)
    length(entries)
  end

  names = for i <- 1..1000, do: "t" <> String.pad_leading(Integer.to_string(i), 4, "0")
  plan = %{"rate" => 1000, "burst" => 1000, "quota" => %{"period" => "month", "hooks" => 100_000}}
  body = %{"tenants" => Map.new(names, &{&1, plan})}

  {put_status, put_body, _} = op.(config, :put, "/v1/rate-limits", body)
  bulk_rows = audit.(config, "rate_limit.bulk")
  put_rows = audit.(config, "rate_limit.put")
  rows_after_put = all_rows.(config)

  {again_status, again_body, _} = op.(config, :put, "/v1/rate-limits", body)
  rows_after_again = all_rows.(config)

  # One more override, a slow one: 1 001 in all, and a bucket to drain.
  slow = %{"rate" => 0.001, "burst" => 1}
  slow_path = "/v1/tenants/zz-drained/rate-limit"
  {200, _, _} = op.(config, :put, slow_path, slow)

  # The first page, and the one its `next_cursor` points to (none: empty).
  pages = fn config ->
    {first_status, first, _} = op.(config, :get, "/v1/rate-limits?limit=1000", nil)

    second =
      case first["next_cursor"] do
        nil ->
          %{"tenants" => [], "next_cursor" => nil}

        cursor ->
          {200, second, _} = op.(config, :get, "/v1/rate-limits?limit=1000&cursor=#{cursor}", nil)
          second
      end

    {first_status, first, second}
  end

  {pages_status, first, second} = pages.(config)
  listed = for %{"tenant" => t} <- first["tenants"] ++ second["tenants"], do: t
  sources = Enum.uniq(for %{"source" => s} <- first["tenants"] ++ second["tenants"], do: s)

  drained = for _ <- 1..2, do: config |> Drill.post("zz-drained") |> elem(0)
  rows_before_same = all_rows.(config)
  {same_status, _, _} = op.(config, :put, slow_path, slow)
  after_same = config |> Drill.post("zz-drained") |> elem(0)
  rows_after_same = all_rows.(config)
  {200, _, _} = op.(config, :put, slow_path, Map.put(slow, "burst", 2))
  after_change = config |> Drill.post("zz-drained") |> elem(0)

  bad = %{
    "tenants" => %{
      "good-a" => %{"rate" => 1, "burst" => 1},
      "bad-b" => %{"rate" => 0, "burst" => 1},
      "good-c" => %{"rate" => 1, "burst" => 1}
    }
  }

  rows_before_bad = all_rows.(config)
  {invalid, invalid_body, _} = op.(config, :put, "/v1/rate-limits", bad)

  untouched =
    for tenant <- ["good-a", "good-c"] do
      {200, %{"source" => source}, _} = op.(config, :get, "/v1/tenants/#{tenant}/rate-limit", nil)
      source
    end

  rows_after_bad = all_rows.(config)

  too_many = %{"tenants" => Map.new(1..1001, &{"x#{&1}", nil})}
  {too_many_status, too_many_body, _} = op.(config, :put, "/v1/rate-limits", too_many)

  mixed = %{
    "tenants" => %{
      "t0001" => nil,
      "t0002" => Map.put(plan, "burst", 10),
      "t0003" => plan
    }
  }

  {mixed_status, mixed_body, _} = op.(config, :put, "/v1/rate-limits", mixed)
  bulk_rows_after_mixed = audit.(config, "rate_limit.bulk")

  {forbidden, forbidden_body, _} = admin.(config, :put, "/v1/rate-limits", mixed, "acme")

  config = Drill.restart(config)
  {_, first_after, second_after} = pages.(config)
  listed_after = for %{"tenant" => t} <- first_after["tenants"] ++ second_after["tenants"], do: t
  Drill.stop(config)

  expected_names = Enum.sort(names ++ ["zz-drained"])

  checks = [
    {put_status == 200 and put_body == %{"put" => 1000, "deleted" => 0, "unchanged" => 0},
     "the bulk PUT of 1000 tenants answered #{put_status} #{inspect(put_body)}"},
    {length(bulk_rows) == 1 and put_rows == [] and
       hd(bulk_rows)["detail"]["put"] == 1000 and hd(bulk_rows)["actor"] == "operator",
     "after the bulk PUT: #{length(bulk_rows)} rate_limit.bulk and #{length(put_rows)} rate_limit.put rows"},
    {again_status == 200 and again_body == %{"put" => 0, "deleted" => 0, "unchanged" => 1000} and
       rows_after_again == rows_after_put,
     "the same body again answered #{again_status} #{inspect(again_body)}, " <>
       "audit rows #{rows_after_put} -> #{rows_after_again}"},
    {pages_status == 200 and length(first["tenants"]) == 1000 and is_binary(first["next_cursor"]) and
       length(second["tenants"]) == 1 and second["next_cursor"] == nil,
     "the pages held #{length(first["tenants"])} (next #{inspect(first["next_cursor"])}) and " <>
       "#{length(second["tenants"] || [])} (next #{inspect(second["next_cursor"])})"},
    {listed == expected_names and sources == ["override"],
     "the two pages listed #{length(listed)} tenants (sources #{inspect(sources)}), " <>
       "not the 1001 overrides once each in name order"},
    {drained == [201, 429] and same_status == 200 and after_same == 429 and
       rows_after_same == rows_before_same,
     "zz-drained answered #{inspect(drained)}; the same PUT answered #{same_status}, " <>
       "the next hook #{after_same}, audit rows #{rows_before_same} -> #{rows_after_same}"},
    {after_change == 201, "after a changed PUT zz-drained's next hook answered #{after_change}"},
    {invalid == 400 and
       invalid_body == %{
         "error" => "invalid_rate_limit",
         "tenant" => "bad-b",
         "message" => "rate must be a number greater than 0, got 0"
       } and untouched == ["default", "default"] and rows_after_bad == rows_before_bad,
     "a body with one bad limit answered #{invalid} #{inspect(invalid_body)}, " <>
       "its good tenants are #{inspect(untouched)}, audit rows #{rows_before_bad} -> #{rows_after_bad}"},
    {too_many_status == 400 and too_many_body["message"] == "at most 1000 tenants per call",
     "1001 tenants answered #{too_many_status} #{inspect(too_many_body)}"},
    {mixed_status == 200 and mixed_body == %{"put" => 1, "deleted" => 1, "unchanged" => 1} and
       length(bulk_rows_after_mixed) == 2 and
       hd(bulk_rows_after_mixed)["detail"]["tenants"] == %{
         "put" => ["t0002"],
         "deleted" => ["t0001"]
       },
     "a mixed body answered #{mixed_status} #{inspect(mixed_body)} with bulk rows " <>
       "#{inspect(Enum.map(bulk_rows_after_mixed, & &1["detail"]["tenants"]))}"},
    {forbidden == 403 and forbidden_body["scope"] == "tenant:*",
     "acme's token on the bulk route answered #{forbidden} #{inspect(forbidden_body)}"},
    {listed_after == List.delete(expected_names, "t0001"),
     "after a restart the pages listed #{length(listed_after)} tenants"}
  ]

  case Enum.find(checks, fn {ok?, _why} -> not ok? end) do
    nil ->
      {:ok,
       put: put_body["put"],
       audit_rows: length(bulk_rows),
       pages: [length(first["tenants"]), length(second["tenants"])],
       unchanged: :no_row,
       invalid: invalid}

    {false, why} ->
      {:error, why}
  end
end
