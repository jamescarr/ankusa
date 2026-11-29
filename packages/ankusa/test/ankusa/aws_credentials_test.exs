defmodule Ankusa.AWS.CredentialsTest do
  @moduledoc """
  `Ankusa.AWS.Credentials`, the chain `Ankusa.Sink.SQS` signs with: options,
  then the environment, then web identity at STS, then IMDSv2, with the
  temporary ones cached. STS and IMDS answer through `Req.Test`.
  """

  # The cache is one table for the node, and `clear/0` empties it.
  use ExUnit.Case, async: false

  alias Ankusa.AWS.Credentials

  @sts_body """
  <AssumeRoleWithWebIdentityResponse><AssumeRoleWithWebIdentityResult><Credentials>
  <AccessKeyId>ASIAWEB</AccessKeyId><SecretAccessKey>websecret</SecretAccessKey>
  <SessionToken>webtoken</SessionToken><Expiration>2099-01-01T00:00:00Z</Expiration>
  </Credentials></AssumeRoleWithWebIdentityResult></AssumeRoleWithWebIdentityResponse>
  """

  setup do
    Credentials.clear()
    on_exit(&Credentials.clear/0)
    test = self()

    # Answers come from `:answers`, a map of `{host, path}` to `{status, body}`
    # the test sets; anything else is a 404, as a host with no such service.
    {:ok, answers} = Agent.start_link(fn -> %{} end)

    Req.Test.stub(__MODULE__, fn conn ->
      send(
        test,
        {:request, conn.method, conn.host, conn.request_path, conn.query_string, conn.req_headers}
      )

      {status, body} = Agent.get(answers, &Map.get(&1, {conn.host, conn.request_path}, {404, ""}))
      Plug.Conn.send_resp(conn, status, body)
    end)

    base = [
      region: "us-east-1",
      sts_endpoint: "http://sts.test",
      imds_endpoint: "http://imds.test",
      req_options: [plug: {Req.Test, __MODULE__}]
    ]

    %{base: base, answers: answers}
  end

  defp answer(%{answers: answers}, host, path, status, body),
    do: Agent.update(answers, &Map.put(&1, {host, path}, {status, body}))

  defp token_file(contents) do
    file = Path.join(System.tmp_dir!(), "ankusa_wit_#{System.unique_integer([:positive])}")
    File.write!(file, contents)
    on_exit(fn -> File.rm(file) end)
    file
  end

  defp web_identity_env(file, role \\ "arn:aws:iam::1:role/r"),
    do: %{"AWS_WEB_IDENTITY_TOKEN_FILE" => file, "AWS_ROLE_ARN" => role}

  defp imds(ctx, expiration) do
    answer(ctx, "imds.test", "/latest/api/token", 200, "imds-session")
    answer(ctx, "imds.test", "/latest/meta-data/iam/security-credentials/", 200, "node-role\n")

    answer(
      ctx,
      "imds.test",
      "/latest/meta-data/iam/security-credentials/node-role",
      200,
      JSON.encode!(%{
        "AccessKeyId" => "ASIAIMDS",
        "SecretAccessKey" => "imdssecret",
        "Token" => "imdstoken",
        "Expiration" => expiration
      })
    )
  end

  test "keys in the options win, with an optional session token", %{base: base} do
    env = %{"AWS_ACCESS_KEY_ID" => "AKIAENV", "AWS_SECRET_ACCESS_KEY" => "envsecret"}
    opts = base ++ [access_key_id: "AKIAOPT", secret_access_key: "optsecret", env: env]

    assert {:ok, %{access_key_id: "AKIAOPT", secret_access_key: "optsecret", session_token: nil}} =
             Credentials.get(opts)

    assert {:ok, %{access_key_id: "AKIAOPT", session_token: "opttoken"}} =
             Credentials.get(opts ++ [session_token: "opttoken"])

    refute_received {:request, _, _, _, _, _}
  end

  test "environment keys are next; an empty variable is an unset one", %{base: base} do
    env = %{"AWS_ACCESS_KEY_ID" => "AKIAENV", "AWS_SECRET_ACCESS_KEY" => "envsecret"}

    assert {:ok, %{access_key_id: "AKIAENV", secret_access_key: "envsecret", session_token: nil}} =
             Credentials.get(base ++ [env: Map.put(env, "AWS_SESSION_TOKEN", "")])

    assert {:ok, %{access_key_id: "AKIAENV", session_token: "envtoken"}} =
             Credentials.get(base ++ [env: Map.put(env, "AWS_SESSION_TOKEN", "envtoken")])

    refute_received {:request, _, _, _, _, _}

    # half a pair is no pair
    assert {:error, :no_credentials} =
             Credentials.get(base ++ [env: %{env | "AWS_SECRET_ACCESS_KEY" => ""}])
  end

  test "web identity is exchanged at STS once, then served from the cache", %{base: base} = ctx do
    answer(ctx, "sts.test", "/", 200, @sts_body)
    env = web_identity_env(token_file("the-jwt\n"))

    # Filled by a short-lived process (as a publish task would): the cache
    # must outlive it.
    assert {:ok, creds} =
             Task.async(fn -> Credentials.get(base ++ [env: env]) end) |> Task.await()

    assert creds == %{
             access_key_id: "ASIAWEB",
             secret_access_key: "websecret",
             session_token: "webtoken"
           }

    assert_receive {:request, "GET", "sts.test", "/", query, _headers}

    assert %{
             "Action" => "AssumeRoleWithWebIdentity",
             "Version" => "2011-06-15",
             "RoleArn" => "arn:aws:iam::1:role/r",
             "RoleSessionName" => "ankusa",
             "WebIdentityToken" => "the-jwt"
           } = URI.decode_query(query)

    assert {:ok, ^creds} = Credentials.get(base ++ [env: env])
    refute_received {:request, _, "sts.test", _, _, _}
  end

  test "AWS_ROLE_SESSION_NAME names the session; each role and token file is its own entry",
       %{base: base} = ctx do
    answer(ctx, "sts.test", "/", 200, @sts_body)
    file = token_file("jwt")

    env = Map.put(web_identity_env(file), "AWS_ROLE_SESSION_NAME", "node-7")
    assert {:ok, _creds} = Credentials.get(base ++ [env: env])
    assert_receive {:request, "GET", "sts.test", "/", query, _headers}
    assert URI.decode_query(query)["RoleSessionName"] == "node-7"

    other = web_identity_env(file, "arn:aws:iam::1:role/other")
    assert {:ok, _creds} = Credentials.get(base ++ [env: other])
    assert_receive {:request, "GET", "sts.test", "/", query, _headers}
    assert URI.decode_query(query)["RoleArn"] == "arn:aws:iam::1:role/other"
  end

  test "a credential inside its last five minutes is fetched again", %{base: base} = ctx do
    soon = DateTime.utc_now() |> DateTime.add(120, :second) |> DateTime.to_iso8601()
    answer(ctx, "sts.test", "/", 200, String.replace(@sts_body, "2099-01-01T00:00:00Z", soon))
    env = web_identity_env(token_file("jwt"))

    assert {:ok, _creds} = Credentials.get(base ++ [env: env])
    assert {:ok, _creds} = Credentials.get(base ++ [env: env])

    assert_received {:request, "GET", "sts.test", "/", _query, _headers}
    assert_received {:request, "GET", "sts.test", "/", _query, _headers}
  end

  test "an STS that refuses, or answers something else, is an error and is not cached",
       %{base: base} = ctx do
    env = web_identity_env(token_file("jwt"))

    answer(ctx, "sts.test", "/", 403, "AccessDenied")
    assert {:error, {:sts, 403, "AccessDenied"}} = Credentials.get(base ++ [env: env])

    answer(ctx, "sts.test", "/", 200, "<Nope/>")
    assert {:error, :sts_unreadable} = Credentials.get(base ++ [env: env])

    answer(ctx, "sts.test", "/", 200, "not xml at all")
    assert {:error, :sts_unreadable} = Credentials.get(base ++ [env: env])

    answer(ctx, "sts.test", "/", 200, @sts_body)
    assert {:ok, %{access_key_id: "ASIAWEB"}} = Credentials.get(base ++ [env: env])
  end

  test "a token file that cannot be read is the file's error", %{base: base} do
    env = web_identity_env(Path.join(System.tmp_dir!(), "ankusa_wit_missing"))
    assert {:error, :enoent} = Credentials.get(base ++ [env: env])
    refute_received {:request, _, "sts.test", _, _, _}
  end

  test "IMDSv2: a session token, the instance role, then its credentials, cached",
       %{base: base} = ctx do
    imds(ctx, "2099-01-01T00:00:00Z")

    assert {:ok, creds} = Credentials.get(base ++ [env: %{}])

    assert creds == %{
             access_key_id: "ASIAIMDS",
             secret_access_key: "imdssecret",
             session_token: "imdstoken"
           }

    assert_receive {:request, "PUT", "imds.test", "/latest/api/token", _query, headers}
    assert Map.new(headers)["x-aws-ec2-metadata-token-ttl-seconds"] == "21600"

    assert_receive {:request, "GET", "imds.test", "/latest/meta-data/iam/security-credentials/",
                    _query, headers}

    assert Map.new(headers)["x-aws-ec2-metadata-token"] == "imds-session"

    assert_receive {:request, "GET", "imds.test",
                    "/latest/meta-data/iam/security-credentials/node-role", _query, headers}

    assert Map.new(headers)["x-aws-ec2-metadata-token"] == "imds-session"

    assert {:ok, ^creds} = Credentials.get(base ++ [env: %{}])
    refute_received {:request, _, "imds.test", _, _, _}
  end

  test "with no source at all it is {:error, :no_credentials}, never a raise", %{base: base} do
    assert {:error, :no_credentials} = Credentials.get(base ++ [env: %{}])

    # IMDS was asked, and its 404 fell through.
    assert_received {:request, "PUT", "imds.test", "/latest/api/token", _query, _headers}
  end

  test "an instance with no role, or credentials that do not parse, is :no_credentials",
       %{base: base} = ctx do
    answer(ctx, "imds.test", "/latest/api/token", 200, "imds-session")
    answer(ctx, "imds.test", "/latest/meta-data/iam/security-credentials/", 200, "")
    assert {:error, :no_credentials} = Credentials.get(base ++ [env: %{}])

    imds(ctx, "not a date")
    assert {:error, :no_credentials} = Credentials.get(base ++ [env: %{}])
  end

  test "clear/0 drops what was cached", %{base: base} = ctx do
    imds(ctx, "2099-01-01T00:00:00Z")
    assert {:ok, _creds} = Credentials.get(base ++ [env: %{}])

    Credentials.clear()
    answer(ctx, "imds.test", "/latest/api/token", 403, "")
    assert {:error, :no_credentials} = Credentials.get(base ++ [env: %{}])
  end
end
