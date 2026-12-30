defmodule AnkusaConsoleWeb.SourcesLiveTest do
  # The Sources page against the test fleet: its config-file sources `orders`,
  # `dead` and `plain`, and sources a test makes through the nodes' APIs for a
  # tenant of its own, deleted again.
  use AnkusaConsoleWeb.ConnCase, async: false

  import Phoenix.LiveViewTest
  import AnkusaConsole.FleetCase, only: [admin: 5, fresh: 1, eventually: 2]

  alias AnkusaConsole.Fleet

  @secret "sources-live-secret-never-shown"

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

    %{conn: sign_in(conn), tenant: fresh("srcl")}
  end

  defp loaded(view) do
    render_async(view, 10_000)
    view
  end

  defp put_source(nodes, tenant, spec) do
    for node <- nodes do
      assert admin(node, :alice, :post, "/v1/tenants/#{tenant}/sources", json: spec).status ==
               201
    end

    on_exit(fn ->
      for node <- [:a, :b] do
        admin(node, :alice, :delete, "/v1/tenants/#{tenant}/sources/#{spec.name}",
          params: [deliveries: "dead_letter"]
        )
      end
    end)
  end

  defp plain(name), do: %{name: name, verify: %{type: "none"}, sinks: [%{type: "log"}]}

  defp signed(name) do
    %{
      name: name,
      verify: %{
        type: "hmac",
        secret: @secret,
        signature_header: "X-Signature",
        signed: "{body}",
        hash: "sha256",
        encoding: "hex"
      },
      sinks: [%{type: "log"}]
    }
  end

  test "without a tenant: the prompt, and the config file's sources with their nodes",
       %{conn: conn} do
    {:ok, view, _html} = live(conn, ~p"/sources")

    assert has_element?(view, "#sources-no-tenant")
    assert has_element?(view, "#sources-per-node")

    for id <- ~w(dead orders plain) do
      assert has_element?(view, "#config-source-#{id}", "/webhooks/{tenant}/#{id}")
      assert has_element?(view, ~s|#config-source-#{id} a[href="/nodes/a?tab=config"]|)
      assert has_element?(view, ~s|#config-source-#{id} a[href="/nodes/b?tab=config"]|)
    end

    refute has_element?(view, "#source-new")
  end

  test "a tenant's sources: one on both nodes in sync, one on node a drifted, never a config one",
       %{conn: conn, tenant: tenant} do
    put_source([:a, :b], tenant, signed("both"))
    put_source([:a], tenant, plain("aonly"))

    {:ok, view, html} = live(conn, ~p"/sources?#{[tenant: tenant]}")
    assert html =~ ~s|id="sources-loading"|
    loaded(view)

    assert has_element?(view, ~s|#source-row-both [data-status="convergence:in_sync"]|)
    assert has_element?(view, "#source-row-both", "/webhooks/#{tenant}/#{tenant}.both")
    assert has_element?(view, "#source-row-both", "hmac")
    assert has_element?(view, ~s|#source-row-aonly [data-status="convergence:drifted"]|)
    assert has_element?(view, ~s|#source-row-aonly li[data-node="a"]|, "has it")
    assert has_element?(view, ~s|#source-row-aonly li[data-node="b"]|, "lacks it")
    refute has_element?(view, "#sources tr#source-row-orders")
    assert has_element?(view, "#config-source-orders")
    assert has_element?(view, "#source-new")
    refute render(view) =~ @secret
  end

  test "a source's panel: who lacks it, where hooks go, the route links, and no secret",
       %{conn: conn, tenant: tenant} do
    put_source([:a], tenant, signed("aonly"))

    {:ok, view, _html} = live(conn, ~p"/sources?#{[tenant: tenant]}")
    loaded(view)

    view |> element("#source-row-aonly") |> render_click()
    assert_patch(view, ~p"/sources?#{[tenant: tenant, source: "aonly"]}")
    loaded(view)

    assert has_element?(view, "#source-panel h2", "aonly")
    assert has_element?(view, "#source-lacking", "b")
    assert has_element?(view, "#source-node-b", "Lacks this source")
    assert has_element?(view, "#source-panel", "/webhooks/#{tenant}/#{tenant}.aonly")
    assert has_element?(view, "#source-json", "[REDACTED]")
    refute has_element?(view, "#source-json", "ingest_path")
    refute render(view) =~ @secret

    path = "/webhooks/#{tenant}/#{tenant}.aonly"
    assert has_element?(view, "#source-route-note", "only through an enabled route")

    test_href = ~p"/routes?#{[tab: "test", method: "POST", path: path]}"
    assert has_element?(view, ~s|a#source-test-path[href="#{test_href}"]|)

    route_href =
      ~p"/routes?#{[new: "1", tenant: tenant, source_id: "#{tenant}.aonly", path: path]}"

    assert has_element?(view, ~s|a#source-create-route[href="#{route_href}"]|)

    edit = ~p"/sources?#{[tenant: tenant, source: "aonly", edit: "1"]}"
    assert has_element?(view, ~s|#source-panel a#source-edit[href="#{edit}"]|)
  end

  test "two copies of one source show how the nodes differ", %{conn: conn, tenant: tenant} do
    put_source([:a], tenant, plain("diff"))
    put_source([:b], tenant, Map.put(plain("diff"), :on_verify_failure, "quarantine"))

    {:ok, view, _html} = live(conn, ~p"/sources?#{[tenant: tenant, source: "diff"]}")
    loaded(view)

    assert has_element?(view, ~s|#source-panel [data-status="convergence:drifted"]|)
    assert has_element?(view, "#source-diff")
    assert has_element?(view, "#source-json-a")
    assert has_element?(view, "#source-json-b")
    refute has_element?(view, "#source-lacking")
  end

  test "a source no node has is said so; a tenant a node would refuse is refused where typed",
       %{conn: conn, tenant: tenant} do
    {:ok, view, _html} = live(conn, ~p"/sources?#{[tenant: tenant, source: "nope"]}")
    loaded(view)
    assert has_element?(view, "#source-not-found", "nope")
    assert has_element?(view, "#sources-none")

    view |> form("#sources-filter", tenant: "not a tenant") |> render_submit()
    assert has_element?(view, "#sources-tenant-error")
    assert has_element?(view, ~s|#sources-tenant[aria-invalid="true"]|)

    view |> form("#sources-filter", tenant: " #{tenant} ") |> render_submit()
    assert_patch(view, ~p"/sources?#{[tenant: tenant]}")

    {:ok, view, _html} = live(conn, ~p"/sources?#{[tenant: "bad tenant"]}")
    assert has_element?(view, "#sources-tenant-error")
    assert has_element?(view, "#sources-no-tenant")
  end

  test "a source made on the nodes appears once it is announced", %{conn: conn, tenant: tenant} do
    {:ok, view, _html} = live(conn, ~p"/sources?#{[tenant: tenant]}")
    loaded(view)
    assert has_element?(view, "#sources-none")

    put_source([:a, :b], tenant, plain("late"))
    send(view.pid, {:changed, :source, {"another-tenant", "late"}})
    send(view.pid, {:changed, :source, {tenant, "late"}})

    assert eventually(fn -> has_element?(view, "#source-row-late") end, 5_000)
    assert has_element?(view, ~s|#source-row-late [data-status="convergence:in_sync"]|)
  end

  test "a paged list says it changed instead of moving, and Reload reads it",
       %{conn: conn, tenant: tenant} do
    put_source([:a, :b], tenant, plain("a1"))

    {:ok, view, _html} = live(conn, ~p"/sources?#{[tenant: tenant, cursor: "a0"]}")
    loaded(view)
    assert has_element?(view, "#source-row-a1")
    assert has_element?(view, "#sources-first")

    put_source([:a, :b], tenant, plain("a2"))
    send(view.pid, {:changed, :source, {tenant, "a2"}})

    assert eventually(fn -> has_element?(view, ~s|[data-banner="changed"]|) end, 3_000)
    refute has_element?(view, "#source-row-a2")

    view |> element("#sources-changed button", "Reload") |> render_click()
    loaded(view)
    assert has_element?(view, "#source-row-a2")
  end

  test "the editor's panel for a new source and an edit", %{conn: conn, tenant: tenant} do
    put_source([:a, :b], tenant, plain("ed"))

    {:ok, view, _html} = live(conn, ~p"/sources?#{[tenant: tenant]}")
    view |> element("#source-new") |> render_click()
    assert_patch(view, ~p"/sources?#{[tenant: tenant, new: "1"]}")
    assert has_element?(view, "#source-panel h2", "New source")
    assert has_element?(view, "#source-panel #source-editor-name")
    assert has_element?(view, "#source-panel #source-editor-spec", ~s|"type": "none"|)

    {:ok, view, html} = live(conn, ~p"/sources?#{[tenant: tenant, source: "ed", edit: "1"]}")
    refute html =~ "source-editor-form"
    loaded(view)
    assert has_element?(view, "#source-panel h2", "Edit ed")
    refute has_element?(view, "#source-panel #source-editor-name")
    assert has_element?(view, "#source-panel #source-editor-spec", ~s|"type": "log"|)
    refute has_element?(view, "#source-panel #source-editor-spec", "source_id")
  end

  test "a token the fleet no longer accepts ends the session", %{conn: conn, tenant: tenant} do
    {:ok, view, _html} =
      live(sign_in(conn, "a-token-no-node-knows"), ~p"/sources?#{[tenant: tenant]}")

    assert_redirect(view, "/sign-in", 10_000)
  end
end
