defmodule RouteStore.ArtifactEntryTest do
  # The pre-BEAM checks of the compiled-artifact entry (boot_mounts.sh rs_env_exact and
  # rs_artifact, used by scripts/route-store/artifact_entry.sh), run with the image's
  # /bin/sh on synthetic inputs. Ordinary inputs only: a well-formed artifact layout,
  # wrong independently supplied pins and missing or extra entries. No artifact is built
  # or booted, and nothing here runs artifact_entry.sh itself.
  use ExUnit.Case, async: true

  @moduletag :tmp_dir

  @boot_mounts_sh Path.expand("../../scripts/route-store/boot_mounts.sh", __DIR__)
  @artifact_entry_sh Path.expand("../../scripts/route-store/artifact_entry.sh", __DIR__)

  @want_env ~w(ERL_CRASH_DUMP_SECONDS=0 ERL_INETRC=/opt/route-store/inetrc HOME=/nonexistent
               LANG=C.UTF-8 PATH=/usr/local/bin:/usr/bin:/bin PWD=/)

  defp sha256(bin), do: Base.encode16(:crypto.hash(:sha256, bin), case: :lower)

  defp nul_digest(entries),
    do: entries |> Enum.sort() |> Enum.map_join(&(&1 <> <<0>>)) |> sha256()

  test "artifact_entry.sh pins the digest of exactly its documented environment" do
    text = File.read!(@artifact_entry_sh)
    [_, pinned] = Regex.run(~r/^env_sha256=([0-9a-f]{64})$/m, text)
    assert @want_env == Enum.sort(@want_env)
    assert pinned == nul_digest(@want_env)

    for e <- @want_env, do: assert(text =~ "\n#   #{e}\n")
    assert text =~ ~s|rs_env_exact "$env_sha256" \|\| boot_refuse entry_env_unexpected|
  end

  # Run rs_env_exact HEX in a /bin/sh started with exactly `vars` (env -i).
  defp env_exact(vars, hex) do
    {out, 0} =
      System.cmd(
        "/usr/bin/env",
        ["-i"] ++
          vars ++
          [
            "/bin/sh",
            "-c",
            ~S|. "$1"; rs_env_exact "$2"; printf '%s' "$?"|,
            "sh",
            @boot_mounts_sh,
            hex
          ]
      )

    out
  end

  # The entries such a shell actually exports (it may add PWD), split on NUL.
  defp shell_env(vars) do
    {out, 0} = System.cmd("/usr/bin/env", ["-i"] ++ vars ++ ["/bin/sh", "-c", "/usr/bin/env -0"])
    out |> String.split(<<0>>) |> Enum.drop(-1)
  end

  test "rs_env_exact compares NUL-delimited entries: a newline inside a value stays one entry" do
    vars = ["A=1", "B=x\ny=z"]
    entries = shell_env(vars)
    assert "B=x\ny=z" in entries
    assert env_exact(vars, nul_digest(entries)) == "0"

    # The same bytes read as newline-separated lines are a different entry list.
    as_lines = entries |> Enum.join("\n") |> String.split("\n")
    refute as_lines == entries
    assert env_exact(vars, nul_digest(as_lines)) == "1"

    # An extra or a missing variable refuses.
    assert env_exact(vars ++ ["C=1"], nul_digest(entries)) == "1"
    assert env_exact(["A=1"], nul_digest(entries)) == "1"
    assert env_exact(vars, String.duplicate("0", 64)) == "1"
  end

  ## rs_artifact

  @commit String.duplicate("c", 40)

  # A well-formed artifact layout: rt/ files, PROVENANCE and the manifest as
  # scripts/runtime/build writes it. Returns {dir, identity}.
  defp artifact(d) do
    a = Path.join(d, "artifact")

    files = %{
      "rt/lib/a-1/ebin/a.beam" => "beam a",
      "rt/lib/a-1/ebin/a.app" => "{application,a,[]}.\n",
      "rt/releases/0.1.0/telelem.rel" => "{release,x}.\n"
    }

    for {p, bin} <- files do
      File.mkdir_p!(Path.dirname(Path.join(a, p)))
      File.write!(Path.join(a, p), bin)
    end

    prov = "commit #{@commit}\nimage sha256:#{String.duplicate("1", 64)}\n"
    File.write!(Path.join(a, "PROVENANCE"), prov)

    manifest =
      "#{sha256(prov)}  PROVENANCE\n" <>
        (files |> Enum.sort() |> Enum.map_join(fn {p, bin} -> "#{sha256(bin)}  #{p}\n" end))

    File.write!(Path.join(a, "MANIFEST.sha256"), manifest)
    {a, sha256(manifest)}
  end

  defp rs_artifact(dir, sha, commit \\ @commit) do
    {out, 0} =
      System.cmd("/bin/sh", [
        "-c",
        ~S|. "$1"; rs_artifact "$2" "$3" "$4"; printf '%s %s' "$?" "$RS_ARTIFACT_CODE"|,
        "sh",
        @boot_mounts_sh,
        dir,
        sha,
        commit
      ])

    case out do
      "0 " -> :ok
      "1 " <> code -> {:error, code}
    end
  end

  test "rs_artifact: a well-formed artifact passes", %{tmp_dir: d} do
    {a, sha} = artifact(d)
    assert rs_artifact(a, sha) == :ok
  end

  test "rs_artifact: wrong independently supplied pins refuse", %{tmp_dir: d} do
    {a, sha} = artifact(d)
    assert rs_artifact(a, String.duplicate("0", 64)) == {:error, "artifact_identity"}
    assert rs_artifact(a, sha, String.duplicate("d", 40)) == {:error, "artifact_provenance"}
  end

  test "rs_artifact: missing or extra top-level entries refuse", %{tmp_dir: d} do
    assert rs_artifact(Path.join(d, "absent"), String.duplicate("0", 64)) ==
             {:error, "artifact_missing"}

    {a, sha} = artifact(d)
    # The build's work/ (or verifier scratch) beside rt/ is never part of the input.
    File.mkdir_p!(Path.join(a, "work"))
    assert rs_artifact(a, sha) == {:error, "artifact_listing"}
    File.rmdir!(Path.join(a, "work"))
    assert rs_artifact(a, sha) == :ok

    File.rename!(Path.join(a, "PROVENANCE"), Path.join(d, "PROVENANCE.moved"))
    assert rs_artifact(a, sha) == {:error, "artifact_listing"}
  end
end
