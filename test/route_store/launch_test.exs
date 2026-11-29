Code.require_file("../../scripts/route-store/boot_check.ex", __DIR__)

defmodule RouteStore.LaunchTest do
  # Ordinary checks of `scripts/route-store/launch boot-artifact` that need no docker
  # daemon: argv and host-directory refusals (run with a fake `docker` first on PATH
  # that only records that it was called), and static agreement of the launcher's
  # mount set, pre-BEAM list and environment with the pinned in-container side. No
  # container runs, no image is inspected, no artifact is built or checked and no store
  # is opened. The real run is a separately authorized host verification.
  use ExUnit.Case, async: true

  alias RouteStore.BootCheck

  @moduletag :tmp_dir

  @launch Path.expand("../../scripts/route-store/launch", __DIR__)
  @command Path.expand("../../scripts/route-store/boot-artifact", __DIR__)
  @provenance Path.expand("../../scripts/runtime/provenance", __DIR__)
  @artifact_entry_sh Path.expand("../../scripts/route-store/artifact_entry.sh", __DIR__)

  @img "sha256:" <> String.duplicate("a", 64)
  @commit String.duplicate("c", 40)
  @asha String.duplicate("1", 64)
  @bsha String.duplicate("2", 64)

  defp base(store, boot, out) do
    [
      "--store",
      store,
      "--boot",
      boot,
      "--out",
      out,
      "--image-id",
      @img,
      "--commit",
      @commit,
      "--artifact-sha256",
      @asha,
      "--boot-sha256",
      @bsha,
      "--tenant",
      "t1",
      "--route",
      "r1"
    ]
  end

  defp put(args, flag, value) do
    i = Enum.find_index(args, &(&1 == flag))
    List.replace_at(args, i + 1, value)
  end

  defp drop(args, flag) do
    i = Enum.find_index(args, &(&1 == flag))
    List.delete_at(List.delete_at(args, i), i)
  end

  # Run the boot-artifact command with a fake docker first on PATH. Returns
  # {status, output, docker_called?}.
  defp run(d, args, env) do
    fake = Path.join(d, "fakebin")
    File.mkdir_p!(fake)
    marker = Path.join(d, "docker-called")
    File.rm(marker)
    File.write!(Path.join(fake, "docker"), "#!/bin/sh\n: > '#{marker}'\nexit 99\n")
    File.chmod!(Path.join(fake, "docker"), 0o755)

    {out, status} =
      System.cmd(@command, args,
        env:
          Map.merge(%{"PATH" => "#{fake}:/usr/bin:/bin", "TELELEM_IMAGE" => nil}, Map.new(env)),
        stderr_to_stdout: true
      )

    {status, out, File.exists?(marker)}
  end

  defp refused(d, args, text, env \\ []) do
    {status, out, called} = run(d, args, env)
    assert status == 2, out
    assert out =~ ~r/\Aroute-store: [^\n]*\n\z/, out
    assert out =~ text, out
    refute called, "docker was called for: " <> out
  end

  test "boot-artifact refuses a malformed argv before any docker call", %{tmp_dir: d} do
    a = base("/nonexistent/s", "/nonexistent/b", "/nonexistent/o")

    for {args, text} <- [
          {[], "boot-artifact needs"},
          {drop(a, "--out"), "boot-artifact needs"},
          {drop(a, "--boot-sha256"), "boot-artifact needs"},
          {drop(a, "--commit"), "boot-artifact needs"},
          {a ++ ["--tenant", "t2"], "--tenant given twice"},
          {a ++ ["--harness-control"], "boot-artifact takes only"},
          {a ++ ["--dir", "/x"], "boot-artifact takes only"},
          {a ++ ["--manifest-sha256", @asha], "separate pins"},
          {a ++ ["--route"], "--route needs a non-empty value"},
          {put(a, "--out", ""), "--out needs a non-empty value"},
          {put(a, "--image-id", "telelem-mix:latest"), "full local image ID"},
          {put(a, "--image-id", "sha256:" <> String.duplicate("A", 64)), "full local image ID"},
          {put(a, "--commit", String.duplicate("c", 39)), "--commit must be 40"},
          {put(a, "--artifact-sha256", String.duplicate("1", 63)), "--artifact-sha256 must be"},
          {put(a, "--boot-sha256", String.duplicate("G", 64)), "--boot-sha256 must be"},
          {put(a, "--boot-sha256", @asha), "must differ"},
          {put(a, "--tenant", "-t"), "not starting with '-'"},
          {put(a, "--route", "r/1"), "not starting with '-'"},
          {put(a, "--route", String.duplicate("r", 65)), "not starting with '-'"},
          {a ++ ["--container-name", "x", "--container-name", "y"],
           "--container-name given twice"}
        ] do
      refused(d, args, text)
    end

    refused(d, a, "TELELEM_IMAGE is not used by boot-artifact", [{"TELELEM_IMAGE", "x"}])
  end

  # Host directories outside the checkout (the launcher refuses any overlap with it).
  defp host_dirs(d) do
    root =
      Path.join(System.tmp_dir!(), "telelem-launch-test-#{System.unique_integer([:positive])}")

    on_exit(fn -> File.rm_rf!(root) end)

    for n <- ~w(store boot out), do: File.mkdir_p!(Path.join(root, n))

    for p <- [root | Enum.map(~w(store boot out), &Path.join(root, &1))],
        do: File.chmod!(p, 0o700)

    _ = d
    {Path.join(root, "store"), Path.join(root, "boot"), Path.join(root, "out")}
  end

  test "boot-artifact refuses OUT that overlaps the store, the boot dir or the checkout",
       %{tmp_dir: d} do
    {store, boot, out} = host_dirs(d)
    a = base(store, boot, out)

    refused(d, put(a, "--out", store), "--out must not overlap --store or --boot")
    refused(d, put(a, "--out", Path.join(boot, "..")), "--out is not canonical")
    File.mkdir_p!(Path.join(store, "o"))
    File.chmod!(Path.join(store, "o"), 0o700)
    refused(d, put(a, "--out", Path.join(store, "o")), "--out must not overlap --store or --boot")
    # The checkout itself (refused as group-writable or as overlapping the checkout).
    refused(
      d,
      put(a, "--out", Path.expand("../..", __DIR__)),
      ~r/--out (is group- or other-writable|must not overlap)/
    )

    refused(d, put(a, "--out", Path.join(out, "absent")), "--out is not an existing directory")
    File.chmod!(out, 0o770)
    refused(d, a, "--out is group- or other-writable")
  end

  ## opt-in supervised start: launcher argv only (the supervisor's own checks are
  ## integration/m2a/route-store-supervise/selftest, a host-run no-daemon suite)

  test "boot-artifact refuses a malformed --startup-deadline-ms before any docker call",
       %{tmp_dir: d} do
    a = base("/nonexistent/s", "/nonexistent/b", "/nonexistent/o")
    int = "--startup-deadline-ms must be an integer 1..3600000"

    for {args, text} <- [
          {a ++ ["--startup-deadline-ms", "0"], int},
          {a ++ ["--startup-deadline-ms", "3600001"], int},
          {a ++ ["--startup-deadline-ms", "1.5"], int},
          {a ++ ["--startup-deadline-ms", "05"], int},
          {a ++ ["--startup-deadline-ms", "-5"], int},
          {a ++ ["--startup-deadline-ms", ""], "--startup-deadline-ms needs a non-empty value"},
          {a ++ ["--startup-deadline-ms", "9", "--startup-deadline-ms", "9"],
           "--startup-deadline-ms given twice"},
          # No caller-supplied cidfile: each supervised run makes its own.
          {a ++ ["--startup-deadline-ms", "9", "--cidfile", "/x/cid"], "boot-artifact takes only"}
        ] do
      refused(d, args, text)
    end
  end

  test "the internal preflight takes no deadline and keeps every refusal" do
    args = ["boot-artifact-preflight" | base("/nonexistent/s", "/n/b", "/n/o")]
    deadline = ["--startup-deadline-ms", "9"]

    {out, status} =
      System.cmd(@launch, args ++ deadline,
        env: %{"TELELEM_IMAGE" => nil},
        stderr_to_stdout: true
      )

    assert status == 2

    assert out ==
             "route-store: --startup-deadline-ms is not an option of the internal preflight\n"

    {out, status} =
      System.cmd(@launch, args, env: %{"TELELEM_IMAGE" => "x"}, stderr_to_stdout: true)

    assert status == 2 and out =~ "TELELEM_IMAGE is not used by boot-artifact"
  end

  test "supervised: argv checks, then exec of the supervisor with the preflight argv" do
    text = File.read!(@launch)

    assert text =~
             ~s|    exec python3 -I "$HERE/supervise" --t0-cs "$t0" --startup-ms "$sdl" -- \\\n      "$HERE/launch" boot-artifact-preflight "${fwd[@]}"\n|

    # Every boot-artifact flag but the deadline is forwarded verbatim.
    assert text =~ ~s|    [[ $v == sdl ]] \|\| fwd+=("$1" "$2")\n|
  end

  ## static agreement with the pinned in-container side

  defp artifact_block do
    text = File.read!(@launch)

    [block] =
      Regex.run(~r/^if \[\[ \$mode == boot-artifact \]\]; then\n  # blob_at.*?^fi$/ms, text)

    block
  end

  test "boot-artifact mounts exactly BootCheck's :artifact set, nonrecursive and private" do
    block = artifact_block()

    binds =
      Regex.scan(~r/^  add_bind "[^"\n]+" (\/[^ \n]+)( ro)?$/m, block)
      |> Map.new(fn
        [_, target, " ro"] -> {target, false}
        [_, target] -> {target, true}
      end)

    assert binds == BootCheck.app_mounts(:artifact)
    assert length(Regex.scan(~r/^  add_bind /m, block)) == map_size(binds)

    launch = File.read!(@launch)

    assert launch =~
             ~s|bmounts+=(--mount "$opt,bind-recursive=disabled,bind-propagation=private")|

    # One argv: exec'd unsupervised, or handed (NUL-separated) to the supervisor by the
    # internal preflight; the supervisor's only change is `--cidfile PATH` after `run`.
    [run] = Regex.run(~r/^  drun=\(run .*?artifact_entry\.sh [^\n]*\)\n/ms, block)
    assert block =~ ~s|\n  exec docker "${drun[@]}"\nfi|

    assert block =~
             ~s|"$out" "$tenant" "$route" "$commit" "$asha" "$bsha" -- "${drun[@]}"\n    exit 0\n|

    refute run =~ "--cidfile"

    for flag <- ~w(--rm --init=false --read-only --no-healthcheck --sig-proxy=true),
        do: assert(run =~ flag, flag)

    for pair <- [
          "--pull never",
          "--log-driver none",
          "--network none",
          "--cap-drop ALL",
          "--security-opt no-new-privileges",
          "--workdir /",
          "--entrypoint /usr/bin/env"
        ],
        do: assert(run =~ pair, pair)

    # docker's own options: everything before the image (the -i after it is env's).
    [opts, _] = String.split(run, ~s|"$IMAGE"|, parts: 2)
    refute opts =~ "--tmpfs"
    refute opts =~ ~r/(^|\s)-v\s/

    refute opts =~
             ~r/(^|\s)(-e|--env|--env-file|--init|-i|-t|--interactive|--tty|--privileged|--cap-add|--volume|--volumes-from|--ipc|--pid|--network=host)\s/

    assert run =~
             ~s|/bin/sh /opt/route-store/artifact_entry.sh "$tenant" "$route" "$bsha" "$asha" "$commit"|
  end

  test "boot-artifact passes exactly artifact_entry.sh's pinned environment" do
    [_, run] = Regex.run(~r/"\$IMAGE" -i\n(.*?)\/bin\/sh /s, artifact_block())
    vars = String.split(run)

    # The shell adds PWD=/ (--workdir /); artifact_entry.sh pins the digest of the result.
    entries = Enum.sort(["PWD=/" | vars])
    digest = entries |> Enum.map_join(&(&1 <> <<0>>)) |> then(&:crypto.hash(:sha256, &1))
    [_, pinned] = Regex.run(~r/^env_sha256=([0-9a-f]{64})$/m, File.read!(@artifact_entry_sh))
    assert Base.encode16(digest, case: :lower) == pinned
  end

  test "boot-artifact's pre-BEAM list is scripts/runtime/provenance's, in order" do
    list = fn text, name ->
      [_, body] = Regex.run(~r/^#{name}=\(([^)]*)\)/m, text)
      String.split(body)
    end

    launch = list.(File.read!(@launch), "PREBEAM")
    assert launch == list.(File.read!(@provenance), "PREBEAM")
    assert length(launch) == 4
    assert List.last(launch) == "scripts/with-route-store-lock"
  end
end
