defmodule AnkusaConsole.ConfigFixture do
  @moduledoc """
  A real `/v1/config` body, node `a`'s of the test fleet as the service token
  reads it (`fixtures/config.json`), its `/health` body, and three edited
  copies for what that fleet does not run:

    * `redis_stores/1`: routes and API-managed sources in Redis;
    * `fleet_overrides/1`: limit overrides and suspensions kept in a fleet
      store, a Redis on `redis-1` under the namespace `console:fleet`;
    * `other_host/1`: the same namespace on another Redis host, `redis-2`.

  The drill loads it too (`Code.require_file/1`), so it depends on nothing of
  the test support.
  """

  @path Path.expand("fixtures/config.json", __DIR__)
  @external_resource @path

  @doc "Node a's `/v1/config` body, decoded."
  @spec body() :: map()
  def body, do: @path |> File.read!() |> JSON.decode!()

  @doc "Node a's `/health` body, decoded."
  @spec health() :: map()
  def health do
    %{
      "status" => "ok",
      "version" => "0.8.0",
      "instance" => "default",
      "roles" => ["dispatch", "edge", "storage"]
    }
  end

  @doc "`body` with its routes and API-managed sources in Redis."
  @spec redis_stores(map()) :: map()
  def redis_stores(body) do
    body
    |> put_in(["routes", "store"], %{
      "module" => "Ankusa.Routes.Store.Redis",
      "opts" => %{"url" => "redis://redis-1:6379", "namespace" => "console:routes"}
    })
    |> put_in(["source_store", "module"], "Ankusa.SourceStore.Redis")
    |> update_in(["source_store", "opts"], fn opts ->
      Map.merge(opts, %{"url" => "redis://redis-1:6379", "namespace" => "console:sources"})
    end)
  end

  @doc "`body` with overrides and suspensions in a fleet store on `redis-1`."
  @spec fleet_overrides(map()) :: map()
  def fleet_overrides(body) do
    body
    |> put_in(["rate_limits", "overrides"], "fleet")
    |> put_in(["fleet", "store"], %{
      "module" => "Ankusa.RateLimiter.Store.Redis",
      "opts" => %{"url" => "redis://redis-1:6379", "namespace" => "console:fleet"}
    })
  end

  @doc "`fleet_overrides/1` on another Redis host, under the same namespace."
  @spec other_host(map()) :: map()
  def other_host(body) do
    body
    |> fleet_overrides()
    |> put_in(["fleet", "store", "opts", "url"], "redis://redis-2:6379")
  end
end
