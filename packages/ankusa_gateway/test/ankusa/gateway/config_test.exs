defmodule Ankusa.Gateway.ConfigTest do
  @moduledoc "`Ankusa.Gateway.Config.new/2`: defaults, ranges, unknown keys, and `redact/1`."

  use ExUnit.Case, async: true

  alias Ankusa.Gateway.Authn.Token
  alias Ankusa.Gateway.BlobStore.LocalFS
  alias Ankusa.Gateway.ClaimCheck
  alias Ankusa.Gateway.Config

  @tls_dir Path.expand("../../fixtures/tls", __DIR__)
  # The claim engine every config that serves the claims API (the default)
  # must own.
  @engine [blob_stores: [{LocalFS, root: "/tmp/ankusa-gateway-config-test"}]]
  @no_store "claim_check.blob_stores must name at least one store while " <>
              "gateway.claims.enabled is true"

  test "defaults" do
    config = Config.new(claim_check: @engine)

    assert %Config{
             instance: :default,
             port: 4001,
             ip: "127.0.0.1",
             tls: nil,
             max_concurrent_requests: 1024,
             auth: %{allow_insecure: false, authenticators: []},
             claims: %{enabled: true, policy: "claims", integrity_check: :manifest},
             metrics: %{enabled: false, port: 4004, ip: "127.0.0.1", tls: nil},
             claim_check: %ClaimCheck.Config{
               instance: :default,
               blob_stores: [{LocalFS, root: "/tmp/ankusa-gateway-config-test"}]
             }
           } = config

    assert config.listener == %{
             max_connections: 20_000,
             num_acceptors: nil,
             read_timeout_ms: 10_000,
             body_read_timeout_ms: 15_000,
             request_deadline_ms: 30_000,
             max_requests_per_connection: 1_000,
             max_header_count: 64,
             max_header_length: 16_384,
             http2: false,
             drain_delay_ms: 5_000
           }

    assert config.egress.pools == %{
             pool_size: 32,
             pool_count: 1,
             pool_timeout: 5_000,
             pool_max_idle_ms: 60_000,
             conn_max_idle_ms: 30_000,
             max_pools: 1_024,
             max_pools_per_tenant: 256,
             protocols: [:http1, :http2]
           }

    assert %{"scopes" => %{module: Ankusa.Gateway.Authz.Scopes}} = config.authz.authorizers

    assert config.authz.policies == %{
             "claims" => %{mode: :first, steps: [%{use: "scopes", on_unavailable: :fail}]}
           }
  end

  test "every key's range and type error names the key" do
    for {opts, message} <- [
          {[port: 70_000], "gateway.port must be an integer from 0 to 65535, got 70000"},
          {[port: "4001"], ~s(gateway.port must be an integer from 0 to 65535, got "4001")},
          {[ip: "10"], ~r/gateway\.ip must be an IP address/},
          {[max_concurrent_requests: -1],
           "gateway.max_concurrent_requests must be a non-negative integer, got -1"},
          {[instance: "x"], ~s(gateway.instance must be an atom, got "x")},
          {[auth: %{allow_insecure: "yes"}],
           ~s(gateway.auth.allow_insecure must be true or false, got "yes")},
          {[auth: %{authenticators: :none}],
           "gateway.auth.authenticators must be a list, got :none"},
          {[claims: %{enabled: 1}], "gateway.claims.enabled must be true or false, got 1"},
          {[claims: %{integrity_check: :sha1}],
           "gateway.claims.integrity_check must be :off or :manifest, got :sha1"},
          {[claims: %{policy: "nope"}],
           ~s(gateway.claims.policy must name a policy of gateway.authz.policies, got "nope")},
          {[tls: %{keyfile: "/no/such.pem"}], ~r/gateway\.tls\.certfile is required/},
          {[listener: %{max_connections: 0}],
           "listener.max_connections must be a positive integer, got 0"},
          {[listener: %{num_acceptors: 0}],
           "listener.num_acceptors must be a positive integer, got 0"},
          {[listener: %{drain_delay_ms: -1}],
           "listener.drain_delay_ms must be a non-negative integer, got -1"},
          {[listener: %{http2: "yes"}], ~s(listener.http2 must be true or false, got "yes")},
          {[metrics: %{enabled: 1}], "metrics.enabled must be true or false, got 1"},
          {[metrics: %{port: 70_000}],
           "metrics.port must be an integer from 0 to 65535, got 70000"},
          {[metrics: %{ip: "10"}], ~r/metrics\.ip must be an IP address/},
          {[metrics: %{tls: %{keyfile: "/no/such.pem"}}], ~r/metrics\.tls\.certfile is required/},
          {[egress: %{pools: %{pool_size: 2_000}}],
           "egress.pools.pool_size must be an integer from 1 to 1024, got 2000"},
          {[egress: %{pools: %{max_pools: 0}}],
           "egress.pools.max_pools must be an integer from 1 to 65536, got 0"},
          {[egress: %{pools: %{conn_max_idle_ms: 0}}],
           "egress.pools.conn_max_idle_ms must be a positive integer, got 0"},
          {[egress: %{pools: %{protocols: [:http3]}}],
           "egress.pools.protocols must be a non-empty list of :http1 and :http2, got [:http3]"},
          {[egress: %{pools: %{protocols: []}}],
           "egress.pools.protocols must be a non-empty list of :http1 and :http2, got []"},
          {[claim_check: "s3"],
           ~s(claim_check must be :external, a keyword list or a map, got "s3")},
          {[claim_check: [blob_stores: []]], @no_store},
          {[], @no_store},
          {[claim_check: Keyword.put(@engine, :placement, :random)],
           "claim_check.placement must be :ordered or :hash, got :random"}
        ] do
      assert_raise ArgumentError, message, fn -> Config.new(opts) end
    end
  end

  test "an unknown key is refused naming it" do
    for {opts, key} <- [
          {[nope: 1], "gateway.nope"},
          {[auth: %{mode: :token}], "gateway.auth.mode"},
          {[claims: %{port: 1}], "gateway.claims.port"},
          {[authz: %{rules: []}], "gateway.authz.rules"},
          {[auth: %{authenticators: [%{type: :token, tokens: [tok("a")], extra: 1}]}],
           "gateway.auth.authenticators[0].extra"},
          {[auth: %{authenticators: [%{type: :token, tokens: [Map.put(tok("a"), :x, 1)]}]}],
           "gateway.auth.authenticators[0].tokens[0].x"},
          {[listener: %{tls: nil}], "listener.tls"},
          {[metrics: %{detail: :none}], "metrics.detail"},
          {[egress: %{policy: []}], "egress.policy"},
          {[egress: %{pools: %{size: 1}}], "egress.pools.size"}
        ] do
      assert_raise ArgumentError, "unknown Ankusa.Gateway.Config key: #{key}", fn ->
        Config.new(opts)
      end
    end
  end

  defp tok(id, scopes \\ ["claims:read"]), do: %{id: id, sha256: Token.hash(id), scopes: scopes}

  describe "authenticators" do
    test "are normalized with a default name, and names are unique" do
      config =
        Config.new(
          claim_check: @engine,
          auth: %{
            authenticators: [
              %{type: :token, tokens: [tok("a")]},
              %{type: :token, name: "ci", tokens: [tok("b")]}
            ]
          }
        )

      assert [
               %{type: :token, name: "token-0", module: Ankusa.Gateway.Authn.Token},
               %{type: :token, name: "ci"}
             ] = config.auth.authenticators

      assert_raise ArgumentError, "gateway.auth.authenticators: two entries are named x", fn ->
        Config.new(
          auth: %{
            authenticators: [
              %{type: :token, name: "x", tokens: [tok("a")]},
              %{type: :token, name: "x", tokens: [tok("b")]}
            ]
          }
        )
      end

      assert_raise ArgumentError, ~r/gateway.auth.authenticators\[0\].name must be 1 to 32/, fn ->
        Config.new(
          auth: %{authenticators: [%{type: :token, name: "Bad Name", tokens: [tok("a")]}]}
        )
      end
    end

    test "at most 8, at most one mtls, and a known type" do
      nine = for i <- 1..9, do: %{type: :token, tokens: [tok("t#{i}")]}

      assert_raise ArgumentError, ~r/has 9 entries; at most 8/, fn ->
        Config.new(auth: %{authenticators: nine})
      end

      tls = %{
        certfile: Path.join(@tls_dir, "server.pem"),
        keyfile: Path.join(@tls_dir, "server-key.pem"),
        cacertfile: Path.join(@tls_dir, "ca.pem"),
        verify: :verify_peer
      }

      mtls = %{type: :mtls, subject_map: %{"cn:a" => ["claims:read"]}}

      assert_raise ArgumentError, ~r/has 2 mtls entries; at most one/, fn ->
        Config.new(tls: tls, auth: %{authenticators: [mtls, mtls]})
      end

      assert_raise ArgumentError, ~r/gateway.auth.authenticators\[0\].type must be one of/, fn ->
        Config.new(auth: %{authenticators: [%{type: :basic}]})
      end
    end

    test "token entries: duplicate ids, unknown scopes, a bad hash" do
      assert_raise ArgumentError, "gateway.auth.authenticators[0].tokens: duplicate id a", fn ->
        Config.new(auth: %{authenticators: [%{type: :token, tokens: [tok("a"), tok("a")]}]})
      end

      assert_raise ArgumentError,
                   ~r/tokens\[0\].scopes has unknown scopes \["claims:wrte"\]/,
                   fn ->
                     Config.new(
                       auth: %{
                         authenticators: [%{type: :token, tokens: [tok("a", ["claims:wrte"])]}]
                       }
                     )
                   end

      assert_raise ArgumentError, ~r/tokens\[0\].sha256 must be the 64-character hex/, fn ->
        Config.new(
          auth: %{authenticators: [%{type: :token, tokens: [%{id: "a", sha256: "abc"}]}]}
        )
      end

      # No scope at all is fine: an authorizer other than `scopes` may decide.
      assert %Config{} =
               Config.new(
                 claim_check: @engine,
                 auth: %{authenticators: [%{type: :token, tokens: [tok("a", [])]}]}
               )
    end

    test "jwt: core's rules, and the gateway's own keys" do
      base = %{type: :jwt, issuer: "https://idp/", audience: "gw", keys: []}

      assert_raise ArgumentError, "gateway.auth.authenticators[0] needs jwks_url or keys", fn ->
        Config.new(auth: %{authenticators: [base]})
      end

      assert_raise ArgumentError, "gateway.auth.authenticators[0].audience must be set", fn ->
        Config.new(auth: %{authenticators: [%{base | audience: nil, keys: []}]})
      end

      assert_raise ArgumentError, ~r/jwks_url must be https/, fn ->
        Config.new(auth: %{authenticators: [Map.put(base, :jwks_url, "http://idp.example/jwks")]})
      end

      jwks = Map.put(base, :jwks_url, "https://idp/jwks")

      assert_raise ArgumentError, ~r/subject_prefix must be at most 64 bytes/, fn ->
        Config.new(auth: %{authenticators: [Map.put(jwks, :subject_prefix, "has space")]})
      end

      assert_raise ArgumentError, ~r/header must be a lowercase header name/, fn ->
        Config.new(auth: %{authenticators: [Map.put(jwks, :header, "X-Token")]})
      end

      [%{config: jwt}] =
        Config.new(claim_check: @engine, auth: %{authenticators: [jwks]}).auth.authenticators

      assert %{
               groups_claim: "groups",
               header: "authorization",
               subject_prefix: "",
               scope_claim: "scope",
               refresh_ms: 300_000
             } = jwt
    end

    test "mtls: the subject map's shapes" do
      tls = %{
        certfile: Path.join(@tls_dir, "server.pem"),
        keyfile: Path.join(@tls_dir, "server-key.pem"),
        cacertfile: Path.join(@tls_dir, "ca.pem"),
        verify: :verify_peer
      }

      [%{config: %{subject_map: map}}] =
        Config.new(
          claim_check: @engine,
          tls: tls,
          auth: %{
            authenticators: [
              %{
                type: :mtls,
                subject_map: %{
                  "cn:a" => ["claims:read"],
                  "cn:b" => %{scopes: ["claims:read"], groups: ["ops"]}
                }
              }
            ]
          }
        ).auth.authenticators

      assert map == %{
               "cn:a" => %{scopes: ["claims:read"], groups: []},
               "cn:b" => %{scopes: ["claims:read"], groups: ["ops"]}
             }

      assert_raise ArgumentError,
                   "gateway.auth.authenticators[0].subject_map[cn:a] must be a list of scopes or a map with scopes and groups",
                   fn ->
                     Config.new(
                       tls: tls,
                       auth: %{authenticators: [%{type: :mtls, subject_map: %{"cn:a" => "all"}}]}
                     )
                   end
    end
  end

  describe "authorizers and policies" do
    defmodule Allow do
      @behaviour Ankusa.Gateway.Authorizer
      def init!(opts, _key), do: opts
      def kind(_), do: :inline
      def decide(_, _, _), do: {:ok, :allow, %{}}
    end

    test "scopes is reserved, steps name defined authorizers, modes and on_unavailable are checked" do
      assert_raise ArgumentError,
                   ~r/gateway.authz.authorizers.scopes: the name scopes is reserved/,
                   fn ->
                     Config.new(authz: %{authorizers: %{"scopes" => {Allow, %{}}}})
                   end

      assert_raise ArgumentError,
                   ~r/must name a module implementing Ankusa.Gateway.Authorizer/,
                   fn ->
                     Config.new(authz: %{authorizers: %{"x" => {Enum, %{}}}})
                   end

      assert_raise ArgumentError, ~r/gateway.authz.policies.p.steps\[0\].use names nope/, fn ->
        Config.new(authz: %{policies: %{"p" => %{steps: ["nope"]}}})
      end

      assert_raise ArgumentError,
                   ~r/gateway.authz.policies.p.mode must be :first, :all or :any/,
                   fn ->
                     Config.new(authz: %{policies: %{"p" => %{mode: :most, steps: ["scopes"]}}})
                   end

      assert_raise ArgumentError, ~r/steps must be a non-empty list/, fn ->
        Config.new(authz: %{policies: %{"p" => %{steps: []}}})
      end

      assert_raise ArgumentError, ~r/on_unavailable must be :fail, :abstain or :deny/, fn ->
        Config.new(
          authz: %{policies: %{"p" => %{steps: [%{use: "scopes", on_unavailable: :retry}]}}}
        )
      end

      config =
        Config.new(
          claim_check: @engine,
          authz: %{
            authorizers: %{"allow" => {Allow, %{x: 1}}},
            policies: %{
              "claims" => %{mode: :any, steps: [%{use: "allow", on_unavailable: :deny}, "scopes"]}
            }
          }
        )

      assert config.authz.authorizers["allow"] ==
               %{module: Allow, state: %{x: 1, instance: :default}}

      assert config.authz.policies["claims"] == %{
               mode: :any,
               steps: [
                 %{use: "allow", on_unavailable: :deny},
                 %{use: "scopes", on_unavailable: :fail}
               ]
             }
    end
  end

  test "redact/1 shows token ids and names, hides the hashes and static keys" do
    {_, public} =
      {:ec, "P-256"} |> JOSE.JWK.generate_key() |> JOSE.JWK.to_public() |> JOSE.JWK.to_map()

    config =
      Config.new(
        claim_check: @engine,
        auth: %{
          authenticators: [
            %{type: :token, name: "ci", tokens: [tok("worker")]},
            %{type: :jwt, issuer: "https://idp/", audience: "gw", keys: [public]}
          ]
        }
      )

    shown = Config.redact(config)
    json = JSON.encode!(shown)

    assert [%{"name" => "ci", "type" => "token", "config" => %{"tokens" => [token]}}, jwt] =
             shown["auth"]["authenticators"]

    assert token["id"] == "worker"
    assert token["sha256"] == "[REDACTED]"
    refute json =~ Token.hash("worker")
    assert jwt["config"]["issuer"] == "https://idp/"
    refute json =~ public["x"]
    assert shown["port"] == 4001
    assert shown["claims"]["policy"] == "claims"
    assert shown["claim_check"]["placement"] == "ordered"

    assert [%{"module" => "Ankusa.Gateway.BlobStore.LocalFS"}] =
             shown["claim_check"]["blob_stores"]

    assert Config.redact(%{config | claim_check: :external})["claim_check"] == "external"
  end

  describe "listener, metrics and egress" do
    test "a section given in part keeps the defaults of the rest" do
      config =
        Config.new(
          claim_check: @engine,
          listener: [max_connections: 10, num_acceptors: 2, drain_delay_ms: 0],
          metrics: %{enabled: true, port: 0, ip: "0.0.0.0"},
          egress: [pools: [max_pools: 2, protocols: [:http1]]]
        )

      assert %{max_connections: 10, num_acceptors: 2, drain_delay_ms: 0} = config.listener
      assert config.listener.read_timeout_ms == 10_000

      assert config.metrics == %{enabled: true, port: 0, ip: "0.0.0.0", tls: nil}

      assert %{max_pools: 2, protocols: [:http1], pool_size: 32, max_pools_per_tenant: 256} =
               config.egress.pools
    end
  end

  describe "claim_check" do
    test "the gateway owns an engine named after it, or reads an external one" do
      config = Config.new(instance: :cc_owner, claim_check: Keyword.put(@engine, :instance, :x))
      assert %ClaimCheck.Config{instance: :cc_owner} = config.claim_check

      assert %Config{claim_check: :external} =
               Config.new(instance: :cc_owner, claim_check: :external)

      # An engine struct is taken as its options, and validated again.
      engine = ClaimCheck.Config.new(@engine)
      assert Config.new(claim_check: engine).claim_check == engine
    end

    test "with the claims API off, no store is needed" do
      assert %Config{claim_check: %ClaimCheck.Config{blob_stores: []}} =
               Config.new(claims: %{enabled: false})
    end

    test "a store the engine cannot use names its key" do
      assert_raise ArgumentError, ~r/claim_check\.blob_stores\[0\].*needs root/, fn ->
        Config.new(claim_check: [blob_stores: [{LocalFS, []}]])
      end
    end

    test "put_instance/2 renames the gateway, its authorizers and an owned engine" do
      config = Config.new(claim_check: @engine) |> Config.put_instance(:renamed)

      assert %Config{instance: :renamed, claim_check: %ClaimCheck.Config{instance: :renamed}} =
               config

      assert config.authz.authorizers["scopes"].state.instance == :renamed

      external = Config.new(claim_check: :external) |> Config.put_instance(:renamed)
      assert %Config{instance: :renamed, claim_check: :external} = external
    end
  end

  describe "spaces and objects" do
    @tag :tmp_dir
    test "a space loads with its defaults, and its store opts carry the objects keys", %{
      tmp_dir: dir
    } do
      config =
        Config.new(
          claim_check: @engine,
          spaces: %{"docs" => %{store: {LocalFS, root: dir}, policy: "claims"}},
          objects: %{timeout_ms: 2_000}
        )

      space = config.spaces["docs"]

      assert %{
               name: "docs",
               prefix: "",
               max_object_bytes: 67_108_864,
               read_first_bytes: 1_048_576,
               read_only: false
             } = space

      assert Config.store_opts(config, space) == [
               root: dir,
               op_deadline_ms: 30_000,
               timeout_ms: 2_000,
               retries: 1
             ]
    end

    @tag :tmp_dir
    test "two spaces on one store must not overlap; prefixes obey the key rules", %{tmp_dir: dir} do
      store = {LocalFS, root: dir}
      space = fn prefix -> %{store: store, prefix: prefix, policy: "claims"} end

      assert %{} =
               Config.new(
                 claim_check: @engine,
                 spaces: %{"a" => space.("a/"), "b" => space.("b/")}
               ).spaces

      for {a, b} <- [{"", "a/"}, {"a/", "a/"}, {"a/", "a/b/"}] do
        assert_raise ArgumentError, ~r/share a store and their prefixes overlap/, fn ->
          Config.new(claim_check: @engine, spaces: %{"one" => space.(a), "two" => space.(b)})
        end
      end

      # Two stores apart: overlapping prefixes are fine.
      other = %{store: {LocalFS, root: Path.join(dir, "other")}, prefix: "", policy: "claims"}

      assert %{} =
               Config.new(
                 claim_check: @engine,
                 spaces: %{"one" => space.(""), "two" => other}
               ).spaces

      for {prefix, message} <- [
            {"docs/.ankusa/", ~r/not a valid key prefix/},
            {"docs", ~r/must be empty or end with \//},
            {"a//", ~r/not a valid key prefix/},
            {"../", ~r/not a valid key prefix/}
          ] do
        assert_raise ArgumentError, message, fn ->
          Config.new(claim_check: @engine, spaces: %{"docs" => space.(prefix)})
        end
      end
    end

    @tag :tmp_dir
    test "every error names its key", %{tmp_dir: dir} do
      store = {LocalFS, root: dir}

      for {spaces, objects, message} <- [
            {%{"claims" => %{store: store, policy: "claims"}}, %{}, "gateway.spaces.claims"},
            {%{"Docs" => %{store: store, policy: "claims"}}, %{}, "gateway.spaces: a space name"},
            {%{"docs" => %{store: store, policy: "nope"}}, %{}, "gateway.spaces.docs.policy"},
            {%{"docs" => %{store: store}}, %{}, "gateway.spaces.docs.policy"},
            {%{"docs" => %{store: {LocalFS, []}, policy: "claims"}}, %{}, "needs root"},
            {%{"docs" => %{store: {String, []}, policy: "claims"}}, %{},
             "does not implement the object operations"},
            {%{"docs" => %{store: store, policy: "claims", colour: "red"}}, %{},
             "unknown Ankusa.Gateway.Config key: gateway.spaces.docs.colour"},
            {%{"docs" => %{store: store, policy: "claims", read_first_bytes: 10}}, %{},
             "gateway.spaces.docs.read_first_bytes"},
            {%{"docs" => %{store: store, policy: "claims"}}, %{max_inflight_bytes: 1_000},
             "gateway.objects.max_inflight_bytes (1000) must be at least"},
            {%{}, %{retries: 11}, "gateway.objects.retries"}
          ] do
        error =
          assert_raise ArgumentError, fn ->
            Config.new(claim_check: @engine, spaces: spaces, objects: objects)
          end

        assert error.message =~ message
      end
    end
  end
end
