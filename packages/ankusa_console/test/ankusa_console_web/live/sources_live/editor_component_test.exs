defmodule AnkusaConsoleWeb.SourcesLive.EditorComponentTest do
  # The Sources page's writes against the test fleet: a source created from
  # the New form, refused by the console or by the nodes, edited from its
  # redacted entry, saved onto a node that lacks it, deleted, and deleted
  # after its deliveries are dead-lettered. Every tenant is made up
  # (`fresh/1`), and every source and route is deleted again.
  use AnkusaConsoleWeb.ConnCase, async: false

  import Phoenix.LiveViewTest
  import AnkusaConsole.FleetCase, only: [admin: 4, admin: 5, routes: 5, fresh: 1, eventually: 2]

  alias AnkusaConsole.Fleet
  alias AnkusaConsole.Sources.Changes

  @plain %{"verify" => %{"type" => "none"}, "sinks" => [%{"type" => "log"}]}

  setup_all do
    AnkusaConsole.FleetCase.ensure_fleet!()
  end

  setup %{conn: conn} do
    eventually(
      fn ->
        Fleet.statuses() == %{"a" => :healthy, "b" => :healthy} and
          Enum.all?(Fleet.snapshots(), &match?(%{facts: %{}}, &1))
      end,
      30_000
    )

    tenant = fresh("srcw")

    on_exit(fn ->
      for node <- [:a, :b] do
        %{body: %{"entries" => entries}} =
          admin(node, :alice, :get, "/v1/tenants/#{tenant}/sources")

        for %{"name" => name} <- entries do
          admin(node, :alice, :delete, "/v1/tenants/#{tenant}/sources/#{name}",
            params: [deliveries: "dead_letter"]
          )
        end
      end
    end)

    %{conn: sign_in(conn), tenant: tenant}
  end

  defp put_source(nodes, tenant, name, spec) do
    for node <- nodes do
      assert admin(node, :alice, :post, "/v1/tenants/#{tenant}/sources",
               json: Map.put(spec, "name", name)
             ).status == 201
    end
  end

  defp put_route(tenant, name) do
    id = fresh("srcw")
    path = "/webhooks/#{tenant}/#{tenant}.#{name}"

    for node <- [:a, :b] do
      assert routes(node, :alice, :put, "/admin/routes/#{id}",
               json: %{tenant_id: tenant, source_id: "#{tenant}.#{name}", path: path}
             ).status == 200
    end

    on_exit(fn ->
      for node <- [:a, :b], do: routes(node, :alice, :delete, "/admin/routes/#{id}", [])
    end)

    path
  end

  defp held_on(tenant, name),
    do: Enum.map([:a, :b], &admin(&1, :alice, :get, "/v1/tenants/#{tenant}/sources/#{name}"))

  defp loaded(view) do
    render_async(view, 10_000)
    view
  end

  defp result(view, status),
    do:
      eventually(
        fn -> has_element?(view, ~s|#source-result[data-status="#{status}"]|) end,
        15_000
      )

  defp submit(view, fields),
    do: view |> form("#source-editor-form", source: fields) |> render_submit()

  test "a new source is reviewed and created on both nodes, and offers its route",
       %{conn: conn, tenant: tenant} do
    {:ok, view, _html} = live(conn, ~p"/sources?#{[tenant: tenant, new: "1"]}")

    assert has_element?(view, "#source-editor-name")
    assert has_element?(view, "#source-editor-spec", ~s|"type": "log"|)

    submit(view, %{name: "one", spec: Changes.encode(@plain)})

    assert has_element?(view, "#source-editor-review h3", "Review source one")
    assert has_element?(view, ~s|#source-editor-diff tr[data-change=added]|)
    assert has_element?(view, "#source-editor-where", "on 2 nodes: a and b")
    assert has_element?(view, "#source-editor-apply", "Create on 2 nodes")

    view |> element("#source-editor-apply") |> render_click()
    assert_patch(view, ~p"/sources?#{[tenant: tenant, source: "one"]}", 15_000)
    result(view, "applied")

    assert Enum.map(held_on(tenant, "one"), & &1.status) == [200, 200]

    path = "/webhooks/#{tenant}/#{tenant}.one"

    route =
      ~p"/routes?#{[new: "1", tenant: tenant, source_id: "#{tenant}.one", path: path]}"

    assert has_element?(view, "#source-created-route", "only through an enabled route")
    assert has_element?(view, ~s|a#source-created-route-link[href="#{route}"]|)

    loaded(view)
    assert has_element?(view, ~s|#source-panel [data-status="convergence:in_sync"]|)
    refute has_element?(view, "#source-route-note")
  end

  test "a bad name and a spec that is not JSON are refused beside their fields",
       %{conn: conn, tenant: tenant} do
    {:ok, view, _html} = live(conn, ~p"/sources?#{[tenant: tenant, new: "1"]}")

    view
    |> form("#source-editor-form", source: %{spec: ~s|{"verify": |})
    |> render_change()

    assert has_element?(view, "#source-editor-form", "Not JSON yet")
    refute has_element?(view, "#source-editor-form", "Required.")

    submit(view, %{name: "not a name", spec: ~s|{"sinks": x}|})
    assert has_element?(view, "#source-editor-form", "Must be 1 to 64 letters")
    assert has_element?(view, "#source-editor-form", "unexpected character at line 1, column 11")
    refute has_element?(view, "#source-editor-review")

    for node <- [:a, :b] do
      assert admin(node, :alice, :get, "/v1/tenants/#{tenant}/sources").body["entries"] == []
    end
  end

  test "an edit holding a hidden value cannot be reviewed; without the secret it keeps it",
       %{conn: conn, tenant: tenant} do
    secret = fresh("secret")

    signed = %{
      "verify" => %{
        "type" => "hmac",
        "secret" => secret,
        "signature_header" => "X-Signature",
        "signed" => "{body}",
        "hash" => "sha256",
        "encoding" => "hex"
      },
      "sinks" => [%{"type" => "log"}]
    }

    put_source([:a, :b], tenant, "signed", signed)

    {:ok, view, _html} =
      live(conn, ~p"/sources?#{[tenant: tenant, source: "signed", edit: "1"]}")

    loaded(view)

    assert has_element?(view, "#source-panel h2", "Edit signed")
    refute has_element?(view, "#source-editor-name")
    assert has_element?(view, "#source-editor-spec", "[REDACTED]")
    assert has_element?(view, "#source-editor-redacted li", "verify.secret")
    assert has_element?(view, "#source-editor-shown", "dedupe")

    shown = Changes.spec(admin(:a, :alice, :get, "/v1/tenants/#{tenant}/sources/signed").body)
    assert has_element?(view, "#source-editor-spec", ~s|"secret": "[REDACTED]"|)

    submit(view, %{spec: Changes.encode(shown)})
    refute has_element?(view, "#source-editor-review")
    assert has_element?(view, ~s|#source-editor-redacted[role="alert"]|)

    edited =
      shown
      |> Map.update!("verify", &Map.delete(&1, "secret"))
      |> Map.put("on_verify_failure", "quarantine")

    submit(view, %{spec: Changes.encode(edited)})
    assert has_element?(view, "#source-editor-secret-kept", "each node keeps the one it has")
    assert has_element?(view, "#source-editor-apply", "Save on 2 nodes")

    view |> element("#source-editor-apply") |> render_click()
    assert_patch(view, ~p"/sources?#{[tenant: tenant, source: "signed"]}", 15_000)
    result(view, "applied")

    for %{body: entry} <- held_on(tenant, "signed") do
      assert entry["on_verify_failure"] == "quarantine"
      assert entry["verify"]["secret"] == "[REDACTED]"
    end

    refute render(view) =~ secret
  end

  test "a save of a source node a alone has creates it on node b",
       %{conn: conn, tenant: tenant} do
    put_source([:a], tenant, "aonly", @plain)

    {:ok, view, _html} = live(conn, ~p"/sources?#{[tenant: tenant, source: "aonly"]}")
    loaded(view)
    assert has_element?(view, "#source-lacking", "Edit and save it to create it there")

    view |> element("#source-edit") |> render_click()
    loaded(view)
    submit(view, %{spec: Changes.encode(@plain)})

    assert has_element?(view, "#source-editor-lacking", "b lacks this source")
    view |> element("#source-editor-apply") |> render_click()
    assert_patch(view, ~p"/sources?#{[tenant: tenant, source: "aonly"]}", 15_000)
    result(view, "applied")

    assert Enum.map(held_on(tenant, "aonly"), & &1.status) == [200, 200]
  end

  test "a spec the nodes refuse shows their sentence under it", %{conn: conn, tenant: tenant} do
    {:ok, view, _html} = live(conn, ~p"/sources?#{[tenant: tenant, new: "1"]}")

    submit(view, %{name: "bad", spec: Changes.encode(Map.put(@plain, "sinks", []))})
    view |> element("#source-editor-apply") |> render_click()
    result(view, "failed")

    assert has_element?(view, "#source-editor-form")
    assert has_element?(view, "#source-editor-refused", "a and b:")
    assert has_element?(view, "#source-editor-refused", "sinks")
    assert has_element?(view, "#source-result", "sinks")
  end

  test "a name that exists says so, with a link to it", %{conn: conn, tenant: tenant} do
    put_source([:a, :b], tenant, "dup", @plain)

    {:ok, view, _html} = live(conn, ~p"/sources?#{[tenant: tenant, new: "1"]}")
    submit(view, %{name: "dup", spec: Changes.encode(@plain)})
    view |> element("#source-editor-apply") |> render_click()
    result(view, "failed")

    assert has_element?(
             view,
             "#source-editor-refused",
             "A source named dup already exists on a. Open it to edit."
           )

    href = ~p"/sources?#{[tenant: tenant, source: "dup"]}"
    assert has_element?(view, ~s|a#source-editor-exists[href="#{href}"]|)
  end

  test "Delete, behind its confirmation, removes the source from both nodes",
       %{conn: conn, tenant: tenant} do
    put_source([:a, :b], tenant, "gone", @plain)

    {:ok, view, _html} = live(conn, ~p"/sources?#{[tenant: tenant, source: "gone"]}")
    loaded(view)

    assert has_element?(view, "dialog#source-delete", "It is removed from a, b.")
    view |> element("dialog#source-delete button.btn-error") |> render_click()
    result(view, "applied")

    assert Enum.map(held_on(tenant, "gone"), & &1.status) == [404, 404]
  end

  test "a source with a held delivery is deleted only once its deliveries are dead-lettered",
       %{conn: conn, tenant: tenant} do
    held = %{
      "verify" => %{"type" => "none"},
      "sinks" => [
        %{"type" => "http", "url" => "https://console-test.invalid/", "allow_unsigned" => true}
      ],
      "retry" => %{"base_ms" => 60_000, "max_ms" => 60_000, "jitter" => false}
    }

    put_source([:a, :b], tenant, "held", held)
    path = put_route(tenant, "held")

    for node <- [:a, :b] do
      eventually(
        fn ->
          Req.post!(AnkusaConsole.FleetCase.node_url(node, :ingest) <> path,
            json: %{n: 1},
            retry: false
          ).status == 201
        end,
        5_000
      )
    end

    for node <- [:a, :b] do
      eventually(
        fn ->
          match?(
            %{status: 409, body: %{"pending" => 1, "inflight" => 0}},
            admin(node, :alice, :delete, "/v1/tenants/#{tenant}/sources/held")
          )
        end,
        15_000
      )
    end

    {:ok, view, _html} = live(conn, ~p"/sources?#{[tenant: tenant, source: "held"]}")
    loaded(view)

    view |> element("dialog#source-delete button.btn-error") |> render_click()
    result(view, "failed")

    assert has_element?(
             view,
             ~s|#source-has-deliveries li[data-node="a"]|,
             "1 pending, 0 in flight"
           )

    assert has_element?(
             view,
             ~s|#source-has-deliveries li[data-node="b"]|,
             "1 pending, 0 in flight"
           )

    assert has_element?(view, "dialog#source-dead-letter-confirm", "On a, b")
    assert Enum.map(held_on(tenant, "held"), & &1.status) == [200, 200]

    view |> element("dialog#source-dead-letter-confirm button.btn-error") |> render_click()
    result(view, "applied")
    refute has_element?(view, "#source-has-deliveries")

    assert Enum.map(held_on(tenant, "held"), & &1.status) == [404, 404]
  end
end
