defmodule AnkusaConsole.CredentialTest do
  use ExUnit.Case, async: true

  alias AnkusaConsole.Credential

  test "the fingerprint is the first 8 hex characters of the token's SHA-256" do
    sha = :sha256 |> :crypto.hash("alice-operator-token") |> Base.encode16(case: :lower)

    assert %Credential{kind: :operator, fingerprint: fingerprint} =
             Credential.operator("alice-operator-token")

    assert fingerprint == binary_part(sha, 0, 8)
  end

  test "a service credential without a token has the fingerprint none" do
    assert %Credential{kind: :service, token: nil, fingerprint: "none"} = Credential.service(nil)
  end

  test "inspect/1 never shows the token" do
    for credential <- [Credential.service("svc-secret-token"), Credential.operator("op-secret")] do
      shown = inspect(credential)
      refute shown =~ credential.token
      assert shown =~ credential.fingerprint
    end
  end
end
