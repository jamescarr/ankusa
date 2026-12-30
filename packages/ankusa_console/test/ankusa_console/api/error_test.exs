defmodule AnkusaConsole.Api.ErrorTest do
  use ExUnit.Case, async: true

  alias AnkusaConsole.Api.Error

  defp response(status, body, headers \\ %{}),
    do: Error.from_response("a", status, headers, JSON.encode!(body))

  describe "from_response/4" do
    test "maps each status to its kind" do
      for {status, kind} <- [
            {401, :unauthorized},
            {403, :forbidden},
            {404, :not_found},
            {409, :conflict},
            {400, :invalid},
            {422, :invalid},
            {500, :unavailable},
            {503, :unavailable},
            {302, :unexpected},
            {418, :unexpected}
          ] do
        assert %Error{kind: ^kind, status: ^status, node_id: "a"} = response(status, %{})
      end
    end

    test "lifts the fields a node's error body carries" do
      error =
        response(409, %{
          "error" => "source_has_deliveries",
          "message" => "m",
          "field" => "path",
          "scope" => "tenant:x",
          "role" => "dispatch",
          "tenants" => ["acme", 7],
          "conflicting_id" => "orders",
          "max_routes" => 10,
          "pending" => 2,
          "inflight" => "1"
        })

      assert %Error{
               code: "source_has_deliveries",
               message: "m",
               field: "path",
               scope: "tenant:x",
               role: "dispatch",
               tenants: ["acme"],
               conflicting_id: "orders",
               max_routes: 10,
               pending: 2,
               inflight: nil
             } = error

      assert error.body["pending"] == 2
    end

    test "reads retry-after as whole seconds" do
      headers = %{"retry-after" => ["60"]}

      assert %Error{kind: :unavailable, code: "audit_backlog", retry_after_s: 60} =
               response(503, %{"error" => "audit_backlog"}, headers)

      assert %Error{retry_after_s: nil} =
               response(503, %{}, %{"retry-after" => ["Wed, 21 Oct 2026 07:28:00 GMT"]})
    end

    test "keeps a body that is not JSON as its first 2 048 bytes, and an empty one as nil" do
      raw = String.duplicate("x", 5_000)
      assert %Error{body: body, code: nil} = Error.from_response("a", 502, %{}, raw)
      assert byte_size(body) == 2_048
      assert %Error{body: nil} = Error.from_response("a", 500, %{}, "")
    end
  end

  describe "not_sent?/1" do
    test "is true only when the request cannot have reached the node" do
      for reason <- [
            :econnrefused,
            :nxdomain,
            :ehostunreach,
            :enetunreach,
            :pool_timeout,
            :no_routes_port
          ] do
        assert Error.not_sent?(Error.unreachable("a", reason))
      end

      for reason <- [:timeout, :closed, :econnreset] do
        refute Error.not_sent?(Error.unreachable("a", reason))
      end

      refute Error.not_sent?(response(503, %{"error" => "store_unavailable"}))
    end
  end

  describe "message/1" do
    test "the server's message wins" do
      assert Error.message(response(400, %{"error" => "invalid_rate_limit", "message" => "m"})) ==
               "m"

      assert Error.message(response(409, %{"error" => "policy_conflict", "message" => "srv"})) ==
               "srv"
    end

    test "a sentence per code the console explains" do
      assert Error.message(response(409, %{"error" => "policy_conflict"})) ==
               "Another node changed this tenant at the same moment. Nothing was written; try again."

      assert Error.message(response(409, %{"error" => "policy_unreadable"})) ==
               "a cannot read this tenant's stored record whole. Write through another node, or upgrade it."

      assert Error.message(
               response(503, %{"error" => "audit_backlog"}, %{"retry-after" => ["60"]})
             ) ==
               "a refuses changes until its audit trail has room (retry in 60 s)."

      assert Error.message(response(503, %{"error" => "audit_backlog"})) ==
               "a refuses changes until its audit trail has room."

      assert Error.message(response(409, %{"error" => "source_store_read_only"})) ==
               "Sources come from the config file on a; the API cannot change them."

      assert Error.message(response(409, %{"error" => "role_not_enabled", "role" => "dispatch"})) ==
               "a does not run the dispatch role."
    end

    test "a sentence per kind, then the code, then the status" do
      assert Error.message(
               response(403, %{"error" => "forbidden", "scope" => "rate_limits:write"})
             ) ==
               "This token lacks rate_limits:write."

      assert Error.message(response(401, %{"error" => "unauthenticated"})) ==
               "The fleet did not accept this token."

      assert Error.message(Error.unreachable("b", :timeout)) == "b did not answer."

      assert Error.message(response(404, %{"error" => "rate_limit_not_found"})) ==
               "rate_limit_not_found"

      assert Error.message(Error.from_response("a", 502, %{}, "bad gateway")) == "a answered 502."
      assert Error.message(Error.invalid("invalid_tenant", "no")) == "no"
    end
  end
end
