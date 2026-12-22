# Throwaway boot inputs for the boot-validated cases of integration/m2a/route-store/run.
# Runs inside the runner image (offline):
#
#   elixir boot_fixture.exs OUT_DIR TENANT [--peer-dir DIR] \
#       [--client-token-sha256 HEX64 [--operator-token-sha256 HEX64]]
#
# Writes OUT_DIR/{bootstrap.json,fixture-ca.pem,downstream-cert.pem,downstream-key.pem,
# manifest.json} and prints the manifest's SHA-256 on stdout. Everything is generated
# in memory per run with :public_key test helpers: a fixture CA, a downstream (leaf)
# certificate under it and the leaf's private key. None of it is a secret and none of
# it leaves the run's temp directory. Paths inside the documents are the container
# paths the writer sees (/sbx/boot, /sbx/store).
#
# --peer-dir also writes DIR/{ca.pem,server.pem,server.key} for the upstream lanes: a
# second leaf with its own key, under the same CA. DIR must exist and be apart from
# OUT_DIR, which is a closed directory.
#
# --client-token-sha256 also writes OUT_DIR/client-token.sha256 (the argument, no
# newline) and a v2 manifest with that role. It takes the token's digest, never the token.
#
# --operator-token-sha256, only together with it, also writes
# OUT_DIR/operator-token.sha256 the same way and makes the manifest v3. The two digests
# must differ.
#
# One CA issues both leaves, so a run with these files does not show that downstream and
# upstream trust are separate. The CA's private key is never written.
usage =
  "elixir boot_fixture.exs OUT_DIR TENANT [--peer-dir DIR] " <>
    "[--client-token-sha256 HEX64 [--operator-token-sha256 HEX64]]"

refuse = fn why ->
  IO.puts(:stderr, "boot_fixture: #{why}\nusage: #{usage}")
  System.halt(2)
end

# :keep, so that a repeated option is seen (and refused) instead of the last one winning.
{opts, args, invalid} =
  OptionParser.parse(System.argv(),
    strict: [
      peer_dir: [:string, :keep],
      client_token_sha256: [:string, :keep],
      operator_token_sha256: [:string, :keep]
    ]
  )

if invalid != [] or length(args) != 2 or opts != Enum.uniq_by(opts, &elem(&1, 0)),
  do: refuse.("bad arguments")

[out, tenant] = args
peer_dir = opts[:peer_dir]
token_sha256 = opts[:client_token_sha256]
operator_sha256 = opts[:operator_token_sha256]

if token_sha256 && not Regex.match?(~r/\A[0-9a-f]{64}\z/, token_sha256),
  do: refuse.("--client-token-sha256 is not 64 lowercase hex characters")

if operator_sha256 && not Regex.match?(~r/\A[0-9a-f]{64}\z/, operator_sha256),
  do: refuse.("--operator-token-sha256 is not 64 lowercase hex characters")

if operator_sha256 && token_sha256 in [nil, operator_sha256],
  do: refuse.("--operator-token-sha256 needs a different --client-token-sha256")

if peer_dir do
  if not (File.dir?(out) and File.dir?(peer_dir)),
    do: refuse.("OUT_DIR and --peer-dir must be directories")

  # Compared as the kernel names them (getcwd), so symlinks are resolved.
  [o, p] = for dir <- [out, peer_dir], do: Path.split(File.cd!(dir, &File.cwd!/0))

  if List.starts_with?(o, p) or List.starts_with?(p, o),
    do: refuse.("--peer-dir must be apart from OUT_DIR")
end

# SHA-256 signatures, key identifiers and the loopback names, as in
# Telelem.Wire.Gateway: strict verifiers (Python 3.13 VERIFY_X509_STRICT) need them.
new_key = fn -> :public_key.generate_key({:namedCurve, :secp256r1}) end
key_id = fn key -> :crypto.hash(:sha, elem(key, 4)) end
ski = fn key -> {:Extension, {2, 5, 29, 14}, false, key_id.(key)} end

root_key = new_key.()

root =
  :public_key.pkix_test_root_cert(~c"telelem boot fixture CA",
    digest: :sha256,
    key: root_key,
    extensions: [ski.(root_key)]
  )

ca = root.cert

aki =
  {:Extension, {2, 5, 29, 35}, false,
   {:AuthorityKeyIdentifier, key_id.(root_key), :asn1_NOVALUE, :asn1_NOVALUE}}

san = {:Extension, {2, 5, 29, 17}, false, [dNSName: ~c"localhost", iPAddress: <<127, 0, 0, 1>>]}

# A leaf and its key, issued by `root` itself; the exported CA is checked, not assumed.
issue = fn ->
  key = new_key.()

  conf =
    :public_key.pkix_test_data(%{
      root: root,
      peer: [digest: :sha256, key: key, extensions: [san, aki, ski.(key)]]
    })

  {:ok, _} = :public_key.pkix_path_validation(ca, [conf[:cert]], [])
  {conf[:cert], conf[:key]}
end

{leaf, {key_type, key_der}} = issue.()

pem = fn entries ->
  :public_key.pem_encode(Enum.map(entries, fn {t, d} -> {t, d, :not_encrypted} end))
end

files = %{
  "fixture_ca" => {"fixture-ca.pem", pem.([{:Certificate, ca}])},
  "downstream_cert" => {"downstream-cert.pem", pem.([{:Certificate, leaf}])},
  "downstream_key" => {"downstream-key.pem", pem.([{key_type, key_der}])},
  "bootstrap" =>
    {"bootstrap.json",
     JSON.encode!(%{
       "version" => 2,
       "tenant_id" => tenant,
       "mode" => "sandbox",
       "fixture_targets" => %{
         "a" => %{"host" => "127.0.0.1", "port" => 18443, "ca_file" => "/sbx/boot/fixture-ca.pem"},
         "b" => %{"host" => "127.0.0.1", "port" => 18444, "ca_file" => "/sbx/boot/fixture-ca.pem"}
       },
       "sandbox_store_root" => "/sbx/store",
       "sandbox_signer_ref" => "sandbox:local-fixture"
     })}
}

# The v2 and v3 names below are BootCheck.inputs_with_auth/1's.
client = %{"client_token_sha256" => {"client-token.sha256", token_sha256}}
operator = %{"operator_token_sha256" => {"operator-token.sha256", operator_sha256}}

{version, files} =
  cond do
    operator_sha256 ->
      {"telelem.route_store.boot_manifest.v3", files |> Map.merge(client) |> Map.merge(operator)}

    token_sha256 ->
      {"telelem.route_store.boot_manifest.v2", Map.merge(files, client)}

    true ->
      {"telelem.route_store.boot_manifest.v1", files}
  end

hex = fn b -> Base.encode16(:crypto.hash(:sha256, b), case: :lower) end

write = fn dir, name, bin ->
  path = Path.join(dir, name)
  File.write!(path, bin)
  File.chmod!(path, 0o600)
end

entries =
  Map.new(files, fn {role, {name, bin}} ->
    write.(out, name, bin)
    {role, %{"bytes" => byte_size(bin), "sha256" => hex.(bin)}}
  end)

manifest =
  JSON.encode!(%{
    "version" => version,
    "tenant_id" => tenant,
    "store_root" => "/sbx/store",
    "files" => entries
  })

write.(out, "manifest.json", manifest)

if peer_dir do
  {lane_leaf, lane_key} = issue.()
  write.(peer_dir, "ca.pem", pem.([{:Certificate, ca}]))
  write.(peer_dir, "server.pem", pem.([{:Certificate, lane_leaf}]))
  write.(peer_dir, "server.key", pem.([lane_key]))
end

IO.puts(hex.(manifest))
