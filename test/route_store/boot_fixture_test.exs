Code.require_file("../../scripts/route-store/boot_check.ex", __DIR__)

defmodule RouteStore.BootFixtureTest do
  # integration/m2a/route-store/boot_fixture.exs, run as the route-store suite runs it (a
  # fresh `elixir` VM), with its output checked here from the written files only. No TLS,
  # no socket. The generated certificates and keys are throwaway.
  use ExUnit.Case, async: true

  require Record

  @hrl "public_key/include/public_key.hrl"
  Record.defrecordp(:otp_cert, :OTPCertificate, Record.extract(:OTPCertificate, from_lib: @hrl))

  Record.defrecordp(
    :otp_tbs,
    :OTPTBSCertificate,
    Record.extract(:OTPTBSCertificate, from_lib: @hrl)
  )

  @moduletag :tmp_dir
  @moduletag timeout: 180_000

  @script Path.expand("../../integration/m2a/route-store/boot_fixture.exs", __DIR__)
  @v1_files ~w(bootstrap.json downstream-cert.pem downstream-key.pem fixture-ca.pem manifest.json)
  @v1_roles %{
    "bootstrap" => "bootstrap.json",
    "fixture_ca" => "fixture-ca.pem",
    "downstream_cert" => "downstream-cert.pem",
    "downstream_key" => "downstream-key.pem"
  }

  @ecdsa_with_sha256 {1, 2, 840, 10_045, 4, 3, 2}
  @san {2, 5, 29, 17}
  @ski {2, 5, 29, 14}
  @aki {2, 5, 29, 35}

  defp run(args) do
    elixir = System.find_executable("elixir") || flunk("elixir not on PATH")

    System.cmd(elixir, [@script | args],
      stderr_to_stdout: true,
      env: [{"ERL_AFLAGS", nil}, {"ELIXIR_ERL_OPTIONS", nil}]
    )
  end

  # Runs the fixture and requires the manifest digest to be its only output.
  defp generate(out, extra \\ []) do
    {text, status} = run([out, "local" | extra])
    assert status == 0, text
    assert text == hex(File.read!(Path.join(out, "manifest.json"))) <> "\n"
    out
  end

  defp dir(d, name) do
    path = Path.join(d, name)
    File.mkdir!(path)
    File.chmod!(path, 0o700)
    path
  end

  defp ls(path), do: path |> File.ls!() |> Enum.sort()
  defp hex(b), do: Base.encode16(:crypto.hash(:sha256, b), case: :lower)
  defp manifest(out), do: out |> Path.join("manifest.json") |> File.read!() |> JSON.decode!()

  # The file's single PEM entry.
  defp entry(path) do
    [{type, der, :not_encrypted}] = path |> File.read!() |> :public_key.pem_decode()
    {type, der}
  end

  defp cert(path) do
    {:Certificate, der} = entry(path)
    der
  end

  defp decoded(der) do
    cert = :public_key.pkix_decode_cert(der, :otp)
    tbs = otp_cert(cert, :tbsCertificate)

    {:OTPSubjectPublicKeyInfo, {:PublicKeyAlgorithm, _, curve}, {:ECPoint, point}} =
      otp_tbs(tbs, :subjectPublicKeyInfo)

    %{
      alg: cert |> otp_cert(:signatureAlgorithm) |> elem(1),
      point: point,
      public_key: {{:ECPoint, point}, curve},
      exts: Map.new(otp_tbs(tbs, :extensions), fn {:Extension, oid, _, v} -> {oid, v} end)
    }
  end

  defp key_id(point), do: :crypto.hash(:sha, point)

  defp assert_modes(dir, names) do
    for n <- names do
      assert Bitwise.band(File.stat!(Path.join(dir, n)).mode, 0o777) == 0o600, n
    end
  end

  # The manifest names exactly `roles`, with each file's length and digest.
  defp assert_manifest(out, version, roles) do
    man = manifest(out)
    assert man |> Map.keys() |> Enum.sort() == ~w(files store_root tenant_id version)
    assert man["version"] == version
    assert man["tenant_id"] == "local"
    assert man["store_root"] == "/sbx/store"

    assert man["files"] ==
             Map.new(roles, fn {role, name} ->
               bin = File.read!(Path.join(out, name))
               {role, %{"bytes" => byte_size(bin), "sha256" => hex(bin)}}
             end)
  end

  # A leaf that a strict client can use for https://localhost and https://127.0.0.1,
  # issued by `ca` (by signature, not only by name), with its own private key.
  defp assert_leaf(leaf, {:ECPrivateKey, key_der}, ca) do
    assert {:ok, _} = :public_key.pkix_path_validation(ca, [leaf], [])
    c = decoded(leaf)
    assert c.alg == @ecdsa_with_sha256

    assert Enum.sort(c.exts[@san]) == [dNSName: ~c"localhost", iPAddress: <<127, 0, 0, 1>>]
    assert :public_key.pkix_verify_hostname(leaf, dns_id: ~c"localhost")
    assert :public_key.pkix_verify_hostname(leaf, ip: {127, 0, 0, 1})
    refute :public_key.pkix_verify_hostname(leaf, dns_id: ~c"example.com")

    assert c.exts[@ski] == key_id(c.point)
    assert {:AuthorityKeyIdentifier, issuer, _, _} = c.exts[@aki]
    assert issuer == key_id(decoded(ca).point)
    assert issuer == decoded(ca).exts[@ski]

    key = :public_key.der_decode(:ECPrivateKey, key_der)
    sig = :public_key.sign("m", :sha256, key)
    assert :public_key.verify("m", :sha256, sig, c.public_key)
  end

  test "two arguments: the same five files and a v1 manifest", %{tmp_dir: d} do
    out = generate(dir(d, "boot"))
    assert ls(out) == @v1_files
    assert ls(d) == ["boot"]
    assert_modes(out, @v1_files)
    assert_manifest(out, "telelem.route_store.boot_manifest.v1", @v1_roles)

    doc = out |> Path.join("bootstrap.json") |> File.read!() |> JSON.decode!()
    ca = "/sbx/boot/fixture-ca.pem"

    assert doc["fixture_targets"] == %{
             "a" => %{"host" => "127.0.0.1", "port" => 18443, "ca_file" => ca},
             "b" => %{"host" => "127.0.0.1", "port" => 18444, "ca_file" => ca}
           }
  end

  test "the exported CA issued the gateway leaf; another run's CA did not", %{tmp_dir: d} do
    [a, b] = for n <- ["a", "b"], do: generate(dir(d, n))
    ca = cert(Path.join(a, "fixture-ca.pem"))
    leaf = cert(Path.join(a, "downstream-cert.pem"))

    assert Telelem.Sandbox.VerifiedTarget.ca_cert?(ca)
    refute Telelem.Sandbox.VerifiedTarget.ca_cert?(leaf)
    assert decoded(ca).alg == @ecdsa_with_sha256
    assert_leaf(leaf, entry(Path.join(a, "downstream-key.pem")), ca)

    # The other CA has the same name, so an issuer-name match alone would accept it.
    foreign = cert(Path.join(b, "fixture-ca.pem"))
    assert :public_key.pkix_is_issuer(leaf, foreign)
    assert {:error, {:bad_cert, _}} = :public_key.pkix_path_validation(foreign, [leaf], [])
  end

  test "--peer-dir: a second leaf and key for the lanes, under the CA the targets trust",
       %{tmp_dir: d} do
    peer = dir(d, "peer")
    out = generate(dir(d, "boot"), ["--peer-dir", peer])

    assert ls(out) == @v1_files
    assert_manifest(out, "telelem.route_store.boot_manifest.v1", @v1_roles)
    assert ls(peer) == ~w(ca.pem server.key server.pem)
    assert_modes(peer, ls(peer))

    ca_pem = File.read!(Path.join(out, "fixture-ca.pem"))
    assert File.read!(Path.join(peer, "ca.pem")) == ca_pem

    ca = cert(Path.join(out, "fixture-ca.pem"))
    lane = cert(Path.join(peer, "server.pem"))
    lane_key = entry(Path.join(peer, "server.key"))
    assert_leaf(lane, lane_key, ca)

    # The peer gets neither the gateway's certificate nor its key.
    assert decoded(lane).point != decoded(cert(Path.join(out, "downstream-cert.pem"))).point
    assert lane_key != entry(Path.join(out, "downstream-key.pem"))
  end

  test "--client-token-sha256: the v2 manifest, role and file", %{tmp_dir: d} do
    digest = hex("synthetic token")
    out = generate(dir(d, "boot"), ["--client-token-sha256", digest])

    assert ls(out) == Enum.sort(["client-token.sha256" | @v1_files])
    assert_modes(out, ls(out))
    assert File.read!(Path.join(out, "client-token.sha256")) == digest

    assert_manifest(
      out,
      "telelem.route_store.boot_manifest.v2",
      Map.put(@v1_roles, "client_token_sha256", "client-token.sha256")
    )
  end

  test "--operator-token-sha256: the v3 manifest, both roles and files", %{tmp_dir: d} do
    [client, operator] = for t <- ["client", "operator"], do: hex(t)
    args = ["--client-token-sha256", client, "--operator-token-sha256", operator]
    out = generate(dir(d, "boot"), args)

    assert ls(out) == Enum.sort(["client-token.sha256", "operator-token.sha256" | @v1_files])
    assert_modes(out, ls(out))
    assert File.read!(Path.join(out, "client-token.sha256")) == client
    assert File.read!(Path.join(out, "operator-token.sha256")) == operator

    assert_manifest(
      out,
      "telelem.route_store.boot_manifest.v3",
      Map.merge(@v1_roles, %{
        "client_token_sha256" => "client-token.sha256",
        "operator_token_sha256" => "operator-token.sha256"
      })
    )
  end

  # The fixture writes the container's paths (/sbx/...). Only those, and the manifest
  # entry of the one file that names them, are changed here; BootCheck needs real paths.
  test "BootCheck.inputs_with_auth/1 accepts the v2 output and returns the token's digest",
       %{tmp_dir: d} do
    sb = dir(d, "sbx")
    [boot, store] = for n <- ["boot", "store"], do: dir(sb, n)
    raw = :crypto.hash(:sha256, "synthetic token")
    generate(boot, ["--client-token-sha256", Base.encode16(raw, case: :lower)])

    path = Path.join(boot, "bootstrap.json")
    bin = path |> File.read!() |> String.replace("/sbx/", sb <> "/")
    File.write!(path, bin)

    man =
      manifest(boot)
      |> Map.put("store_root", store)
      |> put_in(["files", "bootstrap"], %{"bytes" => byte_size(bin), "sha256" => hex(bin)})
      |> JSON.encode!()

    File.write!(Path.join(boot, "manifest.json"), man)

    assert {:ok, summary, material, bindings, {:bearer_sha256, ^raw}} =
             RouteStore.BootCheck.inputs_with_auth(
               sandbox_root: sb,
               boot_dir: boot,
               store_dir: store,
               tenant: "local",
               manifest_sha256: hex(man)
             )

    assert summary.deployments == ["a", "b"]
    assert material.cert == cert(Path.join(boot, "downstream-cert.pem"))
    assert material.key == entry(Path.join(boot, "downstream-key.pem"))
    ca = cert(Path.join(boot, "fixture-ca.pem"))
    assert Enum.all?(bindings.fixture_targets, fn {_, t} -> t.cacerts == [ca] end)
  end

  test "bad arguments: exit 2 and nothing written", %{tmp_dir: d} do
    out = dir(d, "boot")
    peer = dir(d, "peer")
    outer = dir(d, "outer")
    inner = dir(outer, "inner")
    # Aliases: a link to `out` itself, and a link above `inner`.
    out_link = Path.join(d, "out-link")
    outer_link = Path.join(d, "outer-link")
    File.ln_s!(out, out_link)
    File.ln_s!(outer, outer_link)

    good = hex("t")
    token = "--client-token-sha256"
    operator = "--operator-token-sha256"
    usage = "bad arguments"
    apart = "--peer-dir must be apart from OUT_DIR"
    not_dir = "OUT_DIR and --peer-dir must be directories"
    not_hex = "--client-token-sha256 is not 64 lowercase hex characters"
    operator_not_hex = "--operator-token-sha256 is not 64 lowercase hex characters"
    needs_other = "--operator-token-sha256 needs a different --client-token-sha256"

    cases = [
      {usage, [out]},
      {usage, [out, "local", "extra"]},
      {usage, [out, "local", "--unknown", "x"]},
      {usage, [out, "local", "--peer-dir"]},
      {usage, [out, "local", "--peer-dir", peer, "--peer-dir", peer]},
      {usage, [out, "local", "--peer-dir", inner, "--peer-dir", peer]},
      {usage, [out, "local", token]},
      {usage, [out, "local", token, good, token, good]},
      {usage, [out, "local", token, hex("other"), token, good]},
      {apart, [out, "local", "--peer-dir", out]},
      {apart, [out, "local", "--peer-dir", d]},
      {apart, [outer, "local", "--peer-dir", inner]},
      {apart, [out, "local", "--peer-dir", out_link]},
      {apart, [out_link, "local", "--peer-dir", out]},
      {apart, [outer, "local", "--peer-dir", Path.join(outer_link, "inner")]},
      {not_dir, [out, "local", "--peer-dir", Path.join(d, "missing")]},
      {not_hex, [out, "local", token, String.duplicate("A", 64)]},
      {not_hex, [out, "local", token, binary_part(good, 0, 63)]},
      {not_hex, [out, "local", token, good <> "\n"]},
      {usage, [out, "local", token, good, operator, hex("o"), operator, hex("o")]},
      {operator_not_hex, [out, "local", token, good, operator, String.duplicate("A", 64)]},
      {needs_other, [out, "local", operator, good]},
      {needs_other, [out, "local", token, good, operator, good]}
    ]

    cases
    |> Task.async_stream(fn {why, args} -> {why, args, run(args)} end, timeout: 170_000)
    |> Enum.each(fn {:ok, {why, args, {text, status}}} ->
      assert status == 2, inspect({args, text})
      assert ["boot_fixture: " <> got, "usage: " <> _, ""] = String.split(text, "\n")
      assert got == why, inspect(args)
    end)

    assert {ls(out), ls(peer), ls(outer), ls(inner)} == {[], [], ["inner"], []}
  end

  # OpenSSL's strict rules, which Python 3.13 turns on by default. Skipped, visibly,
  # where the image has no openssl command.
  if System.find_executable("openssl") == nil, do: @tag(skip: "no openssl command on PATH")

  test "openssl verify -x509_strict accepts both leaves and refuses a foreign CA",
       %{tmp_dir: d} do
    peer = dir(d, "peer")
    out = generate(dir(d, "boot"), ["--peer-dir", peer])
    other = generate(dir(d, "other"))
    openssl = System.find_executable("openssl")

    verify = fn dir, leaf ->
      ca = Path.join(dir, "fixture-ca.pem")
      strict = ~w(-x509_strict -auth_level 2 -purpose sslserver -verify_hostname localhost)
      args = ["verify"] ++ strict ++ ["-no-CApath", "-no-CAstore", "-CAfile", ca, leaf]
      System.cmd(openssl, args, stderr_to_stdout: true)
    end

    for leaf <- [Path.join(out, "downstream-cert.pem"), Path.join(peer, "server.pem")] do
      assert {_, 0} = verify.(out, leaf)
      assert {_, status} = verify.(other, leaf)
      assert status != 0
    end
  end
end
