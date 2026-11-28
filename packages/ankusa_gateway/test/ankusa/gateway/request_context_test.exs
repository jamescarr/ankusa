defmodule Ankusa.Gateway.RequestContextTest do
  @moduledoc "`Ankusa.Gateway.RequestContext`: the plug, its assign and `from_conn/1`."

  use ExUnit.Case, async: true

  alias Ankusa.Gateway.{Principal, RequestContext}

  @uuid_v7 ~r/\A[0-9a-f]{8}-[0-9a-f]{4}-7[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}\z/

  defp run(conn), do: RequestContext.call(conn, RequestContext.init([]))

  test "takes the actor from the principal and the address from the peer" do
    conn =
      Plug.Test.conn(:get, "/v1/objects/docs/a")
      |> Plug.Conn.assign(:principal, Principal.new("alice", ["claims:read"]))
      |> run()

    assert %RequestContext{actor: "alice", remote_ip: "127.0.0.1", request_id: id} =
             conn.assigns.request_context

    assert id =~ @uuid_v7
    assert Plug.Conn.get_resp_header(conn, "x-request-id") == [id]
    assert RequestContext.from_conn(conn).request_id == id
  end

  test "an IPv4-mapped IPv6 peer address is rendered as IPv4" do
    conn =
      Plug.Test.conn(:get, "/")
      |> Map.put(:remote_ip, {0, 0, 0, 0, 0, 0xFFFF, 0x0A00, 0x0001})
      |> run()

    assert conn.assigns.request_context.remote_ip == "10.0.0.1"
  end

  test "a conn with no principal is anonymous" do
    conn = Plug.Test.conn(:get, "/") |> run()

    assert %RequestContext{actor: "anonymous", remote_ip: "127.0.0.1"} =
             conn.assigns.request_context
  end

  test "a plain X-Request-Id is kept, anything else is replaced" do
    kept =
      Plug.Test.conn(:get, "/")
      |> Plug.Conn.put_req_header("x-request-id", "trace-1.2:abc")
      |> run()

    assert kept.assigns.request_context.request_id == "trace-1.2:abc"

    for bad <- [String.duplicate("a", 129), "not a token"] do
      conn =
        Plug.Test.conn(:get, "/")
        |> Plug.Conn.put_req_header("x-request-id", bad)
        |> run()

      assert conn.assigns.request_context.request_id =~ @uuid_v7
    end
  end

  test "from_conn/1 without the plug's assign is a system context" do
    assert %RequestContext{actor: "system", remote_ip: nil, request_id: nil} =
             RequestContext.from_conn(Plug.Test.conn(:get, "/"))
  end
end
