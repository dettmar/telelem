defmodule RouteStore.UpSandboxTest do
  # `scripts/telelem up --sandbox` with a fake `docker` first on PATH. Everything else is
  # real: a throwaway git checkout holds copies of this checkout's scripts/ and lib/, so the
  # real identity, provenance, provision and boot-artifact scripts run on a synthetic
  # artifact, and the fake runs the real boot_fixture.exs in place of its container. No
  # container, image, gateway, store or lock exists here: the fake writes the record and
  # answers with the exit status of a busy store.
  use ExUnit.Case, async: true

  @moduletag timeout: 180_000

  @root Path.expand("../..", __DIR__)
  @fixture "integration/m2a/route-store/boot_fixture.exs"
  @image "sha256:" <> String.duplicate("a", 64)
  @env [
    {"TELELEM_IMAGE", nil},
    {"ERL_AFLAGS", nil},
    {"ELIXIR_ERL_OPTIONS", nil},
    {"GIT_DIR", nil},
    {"GIT_WORK_TREE", nil},
    {"GIT_INDEX_FILE", nil},
    {"GIT_CONFIG_GLOBAL", "/dev/null"},
    {"GIT_CONFIG_NOSYSTEM", "1"}
  ]

  # Records every call's arguments and environment, then plays the container. The test's
  # directory comes in $UP_TEST_TOP.
  @docker ~S"""
  #!/bin/bash
  top=$UP_TEST_TOP
  n=$(find "$top/calls" -mindepth 1 -maxdepth 1 | wc -l)
  call=$top/calls/$(printf '%03d' "$n")
  mkdir "$call"
  printf '%s\0' "$@" >"$call/argv"
  cat /proc/$$/environ >"$call/env"

  if [[ "${1-} ${2-}" == "image inspect" ]]; then
    [[ ! -e $top/no-image ]] || exit 1
    if [[ ${4-} == '{{.Id}}' ]]; then printf '%s\n' "$5"; else cat "$top/volumes" 2>/dev/null || echo null; fi
    exit 0
  fi
  [[ ${1-} == run ]] || exit 99

  kind= store= boot= peer= fixture=
  for a in "$@"; do
    source=${a#type=bind,source=}
    source=${source%%,target=*}
    case $a in
      *:/sbx/store) store=${a%:/sbx/store} ;;
      type=bind,*,target=/out/boot) boot=$source ;;
      type=bind,*,target=/out/peer) peer=$source ;;
      type=bind,*,target=/opt/boot_fixture.exs,readonly) fixture=$source ;;
      provision | /opt/boot_fixture.exs | /opt/route-store/artifact_entry.sh) kind=$a ;;
    esac
  done

  case $kind in
    provision)
      [[ ! -e $top/fail-provision && ! -e $store/route.rec ]] || exit 3
      echo "synthetic record" >"$store/route.rec"
      echo '{"event":"provisioned"}' ;;
    /opt/boot_fixture.exs)
      command=()
      for a in "$@"; do
        [[ $a == elixir || ${#command[@]} != 0 ]] || continue
        case $a in
          /opt/boot_fixture.exs) a=$fixture ;;
          /out/boot) a=$boot ;;
          /out/peer) a=$peer ;;
        esac
        command+=("$a")
      done
      exec "${command[@]}" ;;
    *)
      [[ ! -e $top/busy ]] || exit 75
      echo '{"event":"ready"}' ;;
  esac
  """

  # The synthetic artifact is read-only, as identity requires, so it needs a chmod to go.
  setup_all do
    unique = "#{System.pid()}-#{System.unique_integer([:positive])}"
    # The space is deliberate: every path below has one.
    base = Path.join(System.tmp_dir!(), "telelem up-test-#{unique}")
    File.mkdir!(base)
    File.chmod!(base, 0o700)

    on_exit(fn ->
      System.cmd("chmod", ["-R", "u+w", base])
      File.rm_rf!(base)
    end)

    checkout = Path.join(base, "checkout")
    File.mkdir_p!(Path.join(checkout, Path.dirname(@fixture)))
    copied = for name <- ~w(scripts lib mix.exs mix.lock), do: Path.join(@root, name)
    cmd!("cp", ["-a"] ++ copied ++ [checkout])
    File.cp!(Path.join(@root, @fixture), Path.join(checkout, @fixture))

    git = ["-C", checkout, "-c", "user.name=test", "-c", "user.email=test@invalid"]
    cmd!("git", git ++ ["init", "-q"])
    cmd!("git", git ++ ["add", "-A"])
    cmd!("git", git ++ ["commit", "-q", "-m", "synthetic"])
    commit = String.trim(cmd!("git", git ++ ["rev-parse", "HEAD"]))

    out = Path.join(base, "out")
    File.mkdir_p!(Path.join(out, "rt"))
    provenance = cmd!(Path.join(checkout, "scripts/runtime/provenance"), [commit, @image])
    file = "synthetic\n"
    manifest = "#{hex(provenance)}  PROVENANCE\n#{hex(file)}  rt/file\n"

    for {name, bytes} <- [
          {"PROVENANCE", provenance},
          {"rt/file", file},
          {"MANIFEST.sha256", manifest}
        ] do
      File.write!(Path.join(out, name), bytes)
      File.chmod!(Path.join(out, name), 0o444)
    end

    File.chmod!(Path.join(out, "rt"), 0o555)
    File.chmod!(out, 0o700)
    {:ok, base: base, checkout: checkout, out: out, artifact: hex(manifest)}
  end

  setup %{base: base} do
    top = Path.join(base, "t#{System.unique_integer([:positive])}")
    for name <- ["", "bin", "calls"], do: File.mkdir!(Path.join(top, name))
    File.chmod!(top, 0o700)
    docker = Path.join(top, "bin/docker")
    File.write!(docker, @docker)
    File.chmod!(docker, 0o755)
    {:ok, top: top, dir: Path.join(top, "sandbox")}
  end

  defp cmd!(command, args) do
    {out, status} = System.cmd(command, args, env: @env)
    assert status == 0, "#{command} exited #{status}"
    out
  end

  defp hex(bytes), do: Base.encode16(:crypto.hash(:sha256, bytes), case: :lower)

  defp args(t, dir) do
    ["up", "--sandbox", "--dir", dir, "--out", t.out, "--artifact-sha256", t.artifact]
  end

  # Returns {exit status, stdout and stderr}.
  defp up(t, args, env \\ [], script \\ "scripts/telelem") do
    path = Path.join(t.top, "bin") <> ":" <> System.get_env("PATH")
    env = Map.new(@env ++ [{"PATH", path}, {"UP_TEST_TOP", t.top} | env])

    {out, status} =
      System.cmd(Path.join(t.checkout, script), args, env: env, stderr_to_stdout: true)

    {status, out}
  end

  # Every docker call so far, in order.
  defp calls(t) do
    for name <- t.top |> Path.join("calls") |> File.ls!() |> Enum.sort() do
      call = Path.join([t.top, "calls", name])
      argv = call |> Path.join("argv") |> File.read!() |> String.split(<<0>>) |> Enum.drop(-1)
      %{argv: argv, env: File.read!(Path.join(call, "env"))}
    end
  end

  defp containers(t), do: Enum.filter(calls(t), &(hd(&1.argv) == "run"))
  defp kinds(t), do: Enum.map(containers(t), &kind/1)

  defp kind(%{argv: argv}) do
    cond do
      "provision" in argv -> :provision
      "/opt/boot_fixture.exs" in argv -> :inputs
      "/opt/route-store/artifact_entry.sh" in argv -> :gateway
    end
  end

  # Names, types, modes, inodes, sizes and change times: any write or chmod shows.
  defp snapshot(path) do
    format = "%P|%y|%m|%i|%s|%C@\\n"
    "find" |> cmd!([path, "-printf", format]) |> String.split("\n") |> Enum.sort()
  end

  defp kept(dir), do: for(name <- ~w(store keys complete), do: snapshot(Path.join(dir, name)))
  defp runs(dir), do: dir |> Path.join("runs/*") |> Path.wildcard() |> Enum.sort()
  defp keys(dir), do: for(k <- ~w(client operator), do: File.read!("#{dir}/keys/#{k}-token"))

  test "two runs provision once, keep the keys, never show them and renew the boot inputs", t do
    assert {0, first} = up(t, args(t, t.dir))
    assert kinds(t) == [:provision, :inputs, :gateway]
    before = kept(t.dir)
    [client, operator] = keys = keys(t.dir)

    assert {0, second} = up(t, args(t, t.dir))
    assert kinds(t) == [:provision, :inputs, :gateway, :inputs, :gateway]
    assert kept(t.dir) == before
    assert keys(t.dir) == keys

    # Two different keys, long enough for the gateway, readable by their owner only.
    assert client != operator

    for {key, name} <- Enum.zip(keys, ~w(client operator)) do
      assert key =~ ~r/\A[A-Za-z0-9_-]{43}\z/
      path = "#{t.dir}/keys/#{name}-token"
      assert Bitwise.band(File.stat!(path).mode, 0o777) == 0o600
      assert first =~ path and second =~ path

      # A boolean each, so that a failure does not print the key either.
      shown = for text <- [first, second], do: String.contains?(text, key)
      passed = for c <- calls(t), do: String.contains?(Enum.join([c.env | c.argv], "\n"), key)
      assert Enum.any?(shown ++ passed) == false
    end

    # The card's revision 1.
    [%{argv: provision} | _] = containers(t)

    revision = ~w(--tenant local --route chat --deployments a,b --preferred a
                  --fallback-on-refusal true --deadline-ms 5000 --max-attempts 2)

    assert Enum.drop_while(provision, &(&1 != "--tenant")) == revision

    # Each gateway got its own run's inputs, for these keys' digests.
    [one, two] = runs(t.dir)
    gateways = Enum.filter(containers(t), &(kind(&1) == :gateway))
    mounted = Enum.map(gateways, &boot_of/1)
    assert Enum.sort(mounted) == ["#{one}/boot", "#{two}/boot"]

    for {gateway, boot} <- Enum.zip(gateways, mounted), run = Path.dirname(boot) do
      manifest = File.read!("#{run}/boot/manifest.json")
      assert JSON.decode!(manifest)["version"] == "telelem.route_store.boot_manifest.v3"
      assert hex(manifest) in gateway.argv
      assert File.read!("#{run}/boot/client-token.sha256") == hex(client)
      assert File.read!("#{run}/boot/operator-token.sha256") == hex(operator)
      assert File.read!("#{run}/launch") =~ "boot_sha256 #{hex(manifest)}\n"
    end

    for name <- ~w(boot/fixture-ca.pem boot/downstream-cert.pem boot/downstream-key.pem
                   peer/ca.pem peer/server.pem peer/server.key) do
      assert File.read!("#{one}/#{name}") != File.read!("#{two}/#{name}"), name
    end

    # Loopback only, in every container.
    for %{argv: argv} <- containers(t) do
      assert for({"--network", n} <- Enum.zip(argv, tl(argv)), do: n) == ["none"]
      refute Enum.any?(argv, &(&1 =~ ~r/\A(-p|-P|--publish|--expose|--net=|--network=)/))
    end
  end

  # The host directory that a gateway container has at /sbx/boot.
  defp boot_of(%{argv: argv}) do
    [mount] = Enum.filter(argv, &(&1 =~ ",target=/sbx/boot,readonly,"))
    [_, source] = Regex.run(~r/\Atype=bind,source=([^,]+),/, mount)
    source
  end

  test "provision gets the store and, read-only, only the sources it compiles", t do
    assert {0, _} = up(t, args(t, t.dir))
    [%{argv: argv} | _] = containers(t)
    refute Enum.any?(argv, &(&1 =~ ~r/\A(--mount|--volume|--entrypoint|-i|--privileged)/))

    sources = ~w(ops/boundary ops/plan_digest ops/file_store route/revision sandbox/path_policy)

    want =
      for(s <- sources, do: "lib/telelem/#{s}.ex:/opt/telelem/src/#{Path.basename(s)}.ex:ro") ++
        ~w(scripts/route-store:/opt/route-store:ro
           scripts/with-route-store-lock:/opt/lock/with-route-store-lock:ro)

    binds = for {"-v", bind} <- Enum.zip(argv, tl(argv)), do: bind
    want = for bind <- want, do: "#{t.checkout}/#{bind}"
    assert Enum.sort(binds) == Enum.sort(["#{t.dir}/store:/sbx/store" | want])

    for flag <- ~w(--read-only --cap-drop=ALL --security-opt=no-new-privileges) do
      assert Enum.join(argv, "\0") =~ String.replace(flag, "=", "\0")
    end
  end

  # What `up` cannot reach: it refuses such paths itself, and always passes the right digest.
  test "boot-artifact refuses a wrong image, boot directory or digest before any container", t do
    assert {0, _} = up(t, args(t, t.dir))
    [run] = runs(t.dir)
    started = length(containers(t))
    [commit | _] = Regex.run(~r/[0-9a-f]{40}/, File.read!("#{t.out}/PROVENANCE"))

    start = fn over ->
      boot = Map.get(over, :boot, "#{run}/boot")
      digest = Map.get_lazy(over, :digest, fn -> hex(File.read!("#{boot}/manifest.json")) end)

      args =
        ["--store", "#{t.dir}/store", "--boot", boot, "--out", t.out, "--image-id", @image] ++
          ["--commit", commit, "--artifact-sha256", t.artifact, "--boot-sha256", digest] ++
          ~w(--tenant local --route chat)

      up(t, args, [], "scripts/route-store/boot-artifact")
    end

    refused = fn over, text ->
      assert {2, out} = start.(over)
      assert out =~ text
      assert length(containers(t)) == started
    end

    refused.(%{digest: String.duplicate("0", 64)}, "is not the supplied --boot-sha256")

    inside = "#{t.dir}/store/boot"
    comma = "#{t.top}/boot,x"
    for copy <- [inside, comma], do: cmd!("cp", ["-a", "#{run}/boot", copy])
    refused.(%{boot: inside}, "--boot must not overlap --store")
    refused.(%{boot: comma}, "mount source contains a comma")

    File.touch!("#{t.top}/no-image")
    refused.(%{}, "is not present locally under that exact ID")
    File.rm!("#{t.top}/no-image")
    File.write!("#{t.top}/volumes", ~s({"/data":{}}\n))
    refused.(%{}, "declares VOLUME paths")

    # Control: the same command starts with an image that declares none.
    File.write!("#{t.top}/volumes", "{}\n")
    assert {0, _} = start.(%{})
    assert length(containers(t)) == started + 1
  end

  test "--deadline-ms sets the first run's deadline, and is refused where a route exists", t do
    assert {0, _} = up(t, args(t, t.dir) ++ ["--deadline-ms", "3900000"])
    [%{argv: provision} | _] = containers(t)
    assert ["--deadline-ms", "3900000" | _] = Enum.drop_while(provision, &(&1 != "--deadline-ms"))
    before = [runs(t.dir) | kept(t.dir)]
    started = length(calls(t))

    assert {2, out} = up(t, args(t, t.dir) ++ ["--deadline-ms", "3900000"])
    assert out =~ "first run only"

    for bad <- ~w|0 3900001 99999999999999999999 05 -1 +5 1.5 5s 0x10 a[$(id)]| ++ [" 5", "5\n"] do
      dir = Path.join(t.top, "other")
      {status, out} = up(t, args(t, dir) ++ ["--deadline-ms", bad])
      assert {bad, status} == {bad, 2}
      assert out =~ "must be a whole number from 1 to 3900000"
      refute File.exists?(dir)
    end

    assert [runs(t.dir) | kept(t.dir)] == before
    assert length(calls(t)) == started

    # Without it, a later run starts as before.
    assert {0, _} = up(t, args(t, t.dir))
  end

  test "--retry-failures is passed on by the first run only, with a warning, and is off otherwise",
       t do
    assert {0, out} = up(t, args(t, t.dir) ++ ["--retry-failures"])
    assert out =~ "carried out and paid for twice"
    [%{argv: provision} | _] = containers(t)
    assert Enum.take(provision, -4) == ~w(--max-attempts 2 --retry-failures true)
    before = [runs(t.dir) | kept(t.dir)]
    started = length(calls(t))

    # The route has it, or not, for good.
    assert {2, out} = up(t, args(t, t.dir) ++ ["--retry-failures"])
    assert out =~ "first run only"
    assert {2, out} = up(t, args(t, t.dir) ++ ["--retry-failures", "true"])
    assert out =~ "unknown argument"
    assert {2, out} = up(t, args(t, t.dir) ++ ["--retry-failures", "--retry-failures"])
    assert out =~ "given twice"
    assert [runs(t.dir) | kept(t.dir)] == before
    assert length(calls(t)) == started

    assert {0, _} = up(t, args(t, t.dir))
  end

  test "a busy store is exit 75 and changes nothing of the first run", t do
    assert {0, _} = up(t, args(t, t.dir))
    [run] = runs(t.dir)
    before = [snapshot(run) | kept(t.dir)]

    File.touch!(Path.join(t.top, "busy"))
    assert {75, _} = up(t, args(t, t.dir))
    assert [snapshot(run) | kept(t.dir)] == before
    assert kinds(t) == [:provision, :inputs, :gateway, :inputs, :gateway]
  end

  test "an unfinished directory is refused untouched", t do
    assert {0, _} = up(t, args(t, t.dir))
    started = length(containers(t))

    damage = [
      &File.rm!("#{&1}/complete"),
      &File.write!("#{&1}/complete", "something else\n"),
      &File.rm!("#{&1}/store/route.rec"),
      &to_symlink("#{&1}/complete", "#{&1}.moved"),
      &to_symlink("#{&1}/store/route.rec", "#{&1}.moved"),
      &File.rm!("#{&1}/keys/operator-token"),
      &File.write!("#{&1}/keys/client-token", "short"),
      &File.chmod!("#{&1}/keys/client-token", 0o644),
      &File.chmod!("#{&1}/keys", 0o755),
      &File.rm_rf!("#{&1}/runs"),
      fn dir -> for name <- File.ls!(dir), do: File.rm_rf!("#{dir}/#{name}") end
    ]

    for {break, i} <- Enum.with_index(damage) do
      dir = Path.join(t.top, "damaged#{i}")
      cmd!("cp", ["-a", t.dir, dir])
      break.(dir)
      before = snapshot(dir)
      {status, out} = up(t, args(t, dir))
      assert {i, status} == {i, 2}
      assert out =~ "not a finished sandbox directory"
      assert {i, snapshot(dir)} == {i, before}
    end

    assert length(containers(t)) == started
  end

  # The same content, reached through a symlink.
  defp to_symlink(path, target) do
    File.rename!(path, target)
    File.ln_s!(target, path)
  end

  test "a parent that others can use is refused before anything is created", t do
    for mode <- [0o777, 0o770, 0o755, 0o710] do
      File.chmod!(t.top, mode)
      assert {2, out} = up(t, args(t, t.dir))
      assert out =~ "the parent of --dir must be yours and closed to others"
      refute File.exists?(t.dir)
    end

    assert calls(t) == []
  end

  test "a failed provision keeps its exit status and leaves a refused directory", t do
    File.touch!(Path.join(t.top, "fail-provision"))
    assert {3, out} = up(t, args(t, t.dir))
    assert out =~ "choose a new --dir"
    assert kinds(t) == [:provision]
    before = snapshot(t.dir)

    File.rm!(Path.join(t.top, "fail-provision"))
    assert {2, _} = up(t, args(t, t.dir))
    assert snapshot(t.dir) == before
    assert kinds(t) == [:provision]
  end

  test "--memory and --cpus limit the gateway's container, for this run only", t do
    # The value after a flag of docker's, before the image; nil without the flag.
    after_flag = fn argv, flag ->
      case Enum.drop_while(argv, &(&1 != flag)) do
        [_, value | _] -> value
        [] -> nil
      end
    end

    limits = fn ->
      %{argv: argv} = t |> containers() |> List.last()
      for flag <- ~w(--memory --memory-swap --cpus), do: after_flag.(argv, flag)
    end

    assert {0, _} = up(t, args(t, t.dir) ++ ["--memory", "512m", "--cpus", "0.5"])
    assert limits.() == ["512m", "512m", "0.5"]

    # Without them: what this host has available, with no swap either, and all its CPUs.
    assert {0, _} = up(t, args(t, t.dir))
    assert [memory, memory, nil] = limits.()
    assert {kib, "k"} = Integer.parse(memory)
    [_, total] = Regex.run(~r/^MemTotal: +(\d+) kB$/m, File.read!("/proc/meminfo"))
    assert kib in 1..String.to_integer(total)
  end

  test "--max-streams is the entry's sixth argument, for this run only; without it there is none",
       t do
    entry = fn ->
      %{argv: argv} = t |> containers() |> List.last()
      [_ | args] = Enum.drop_while(argv, &(&1 != "/opt/route-store/artifact_entry.sh"))
      args
    end

    assert {0, _} = up(t, args(t, t.dir) ++ ["--max-streams", "40"])
    assert ["local", "chat", _boot, _artifact, _commit, "40"] = entry.()
    assert {0, _} = up(t, args(t, t.dir))
    assert ["local", "chat", _boot, _artifact, _commit] = entry.()
  end

  test "bad arguments are refused before any docker call and create nothing", t do
    good = args(t, t.dir)
    inside = Path.join(t.checkout, "sandbox")

    for {args, text} <- [
          {[], "the commands are: start, try, stop, up"},
          {["down" | tl(good)], "the commands are: start, try, stop, up"},
          {good -- ["--sandbox"], "--sandbox is required"},
          {good ++ ["--sandbox"], "--sandbox given twice"},
          {good ++ ["--dir", "/x"], "--dir given twice"},
          {good ++ ["--dir"], "--dir needs a value"},
          {good ++ ["--publish"], "unknown argument"},
          {good ++ ["--memory", "512"], "--memory must be whole MiB or GiB"},
          {good ++ ["--memory", "0g"], "--memory must be whole MiB or GiB"},
          {good ++ ["--memory", "1g", "--memory", "2g"], "--memory given twice"},
          {good ++ ["--cpus", "0"], "--cpus must be a number above 0"},
          {good ++ ["--cpus", "a[$(id)]"], "--cpus must be a number above 0"},
          {good ++ ["--max-streams", "0"], "--max-streams must be a whole number"},
          {good ++ ["--max-streams", "100000"], "--max-streams must be a whole number"},
          {good ++ ["--max-streams", "a[$(id)]"], "--max-streams must be a whole number"},
          {good ++ ["--max-streams", "8", "--max-streams", "9"], "--max-streams given twice"},
          {Enum.take(good, 6), "are required"},
          {List.replace_at(good, 7, "abc"), "must be 64 lowercase hex"},
          {args(t, "relative"), "must be absolute paths"},
          {args(t, t.dir <> ",x"), "must not contain a comma"},
          {args(t, t.dir <> ":x"), "must not contain a comma"},
          {args(t, inside), "--dir must be apart from"},
          {args(t, Path.join(t.out, "sandbox")), "--dir must be apart from"},
          {args(t, "/etc/telelem/sandbox"), "--dir must be apart from /etc/telelem"},
          {List.replace_at(good, 5, "/run/secrets/out"), "--out must be apart from /run/secrets"},
          {args(t, t.top <> "/absent/sandbox"), "the parent of --dir"},
          {args(t, t.top <> "/bin/../sandbox"), "the parent of --dir"}
        ] do
      {status, out} = up(t, args)
      assert {text, status} == {text, 2}
      assert out =~ text
    end

    assert {2, out} = up(t, good, [{"TELELEM_IMAGE", "x"}])
    assert out =~ "TELELEM_IMAGE is not used"

    assert calls(t) == []
    assert Enum.sort(File.ls!(t.top)) == ["bin", "calls"]
    refute File.exists?(inside)
  end

  test "another artifact or a changed checkout is refused before anything is created", t do
    wrong = List.replace_at(args(t, t.dir), 7, String.duplicate("0", 64))
    assert {2, out} = up(t, wrong)
    assert out =~ "the artifact was refused"

    # A change that git itself was told to overlook.
    file = "lib/telelem/route/revision.ex"
    changed = Path.join(t.checkout, file)
    source = File.read!(changed)
    cmd!("git", ["-C", t.checkout, "update-index", "--assume-unchanged", file])

    try do
      File.write!(changed, source <> "\n")
      assert {2, out} = up(t, args(t, t.dir))
      assert out =~ "is not as in the artifact's commit"
    after
      File.write!(changed, source)
    end

    assert containers(t) == []
    refute File.exists?(t.dir)
  end
end
