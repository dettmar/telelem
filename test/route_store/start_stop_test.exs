defmodule RouteStore.StartStopTest do
  # `scripts/telelem start`, `try` and `stop` with a fake `docker` first on PATH. Everything else is
  # real: a throwaway git checkout holds copies of this checkout's scripts/ and lib/, so the
  # real build, identity, provenance, `up`, provision and boot-artifact scripts run. The fake
  # makes one file in place of the compiled artifact, and plays the gateway: it says "ready"
  # and, after SIGTERM, "stopped". For `try` it plays both clients too. No container, image, listener or store lock exists here.
  use ExUnit.Case, async: true

  @moduletag timeout: 180_000

  @root Path.expand("../..", __DIR__)
  @fixture "integration/m2a/route-store/boot_fixture.exs"
  @image "sha256:" <> String.duplicate("a", 64)
  @id String.duplicate("c", 64)
  @env [
    {"TELELEM_IMAGE", nil},
    {"DOCKER_HOST", nil},
    {"DOCKER_CONTEXT", nil},
    {"ERL_AFLAGS", nil},
    {"ELIXIR_ERL_OPTIONS", nil},
    {"GIT_DIR", nil},
    {"GIT_WORK_TREE", nil},
    {"GIT_INDEX_FILE", nil},
    {"GIT_CONFIG_GLOBAL", "/dev/null"},
    {"GIT_CONFIG_NOSYSTEM", "1"}
  ]

  # Files in $UP_TEST_TOP choose what it does; each call's arguments and environment go there.
  @docker ~S"""
  #!/bin/bash
  top=$UP_TEST_TOP
  n=$(find "$top/calls" -mindepth 1 -maxdepth 1 | wc -l)
  call=$top/calls/$(printf '%03d' "$n")
  mkdir "$call"
  printf '%s\0' "$@" >"$call/argv"
  cat /proc/$$/environ >"$call/env"

  case "${1-} ${2-}" in
    "context inspect") cat "$top/context" 2>/dev/null || echo unix:///var/run/docker.sock; exit ;;
    "version --format")
      [[ ! -e $top/down ]] || { cat "$top/down" >&2; exit 1; }
      echo 1.0; exit ;;
    "image inspect")
      [[ ! -e $top/no-image ]] || exit 1
      if [[ ${4-} == '{{.Id}}' ]]; then echo IMAGE; else echo null; fi
      exit ;;
    "container inspect") echo "ID IMAGE"; exit ;;
    "ps --all") cat "$top/holder" 2>/dev/null; exit 0 ;;
  esac
  [[ ${1-} == run ]] || exit 99

  kind= store= boot= peer= fixture= build=
  for a in "$@"; do
    source=${a#type=bind,source=}
    source=${source%%,target=*}
    case $a in
      *:/sbx/store) store=${a%:/sbx/store} ;;
      type=bind,*,target=/build,*) build=$source ;;
      type=bind,*,target=/out/boot) boot=$source ;;
      type=bind,*,target=/out/peer) peer=$source ;;
      type=bind,*,target=/opt/boot_fixture.exs,readonly) fixture=$source ;;
      provision | /tools/build.sh | /opt/boot_fixture.exs | /opt/route-store/artifact_entry.sh) kind=$a ;;
      telelem_wire.peer | curl) kind=$a ;;
    esac
  done

  case $kind in
    /tools/build.sh)
      [[ ! -e $top/fail-build ]] || { echo "synthetic build failure" >&2; exit 3; }
      mkdir "$build/rt"
      echo "synthetic artifact $n" >"$build/rt/file" ;;
    telelem_wire.peer)
      cat "$top/client-stderr" >&2 2>/dev/null
      cat "$top/peer"
      [[ ! -e $top/peer-status ]] || exit "$(<"$top/peer-status")"
      [[ $(<"$top/peer") == *'"ok":true'* ]] ;;
    curl)
      cat >"$call/stdin"
      cat "$top/receipt"
      cat "$top/client-stderr" >&2 2>/dev/null
      [[ ! -e $top/curl-status ]] || exit "$(<"$top/curl-status")"
      [[ ! -e $top/receipt-next ]] || mv "$top/receipt-next" "$top/receipt" ;;
    provision)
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
      [[ ! -e $top/refuse ]] || { cat "$top/refuse"; exit "$(<"$top/status")"; }
      trap '[[ -e $top/unclean ]] || echo "{\"event\":\"stopped\",\"store\":\"closed\"}"; exit 0' TERM
      touch "$top/gateway"
      while [[ -e $top/hold ]]; do sleep 0.05; done
      echo '{"event":"ready","listener_port":40123}'
      while :; do sleep 0.05; done ;;
  esac
  """

  setup_all do
    unique = "#{System.pid()}-#{System.unique_integer([:positive])}"
    # The space is deliberate: every path below has one.
    base = Path.join(System.tmp_dir!(), "telelem start-test-#{unique}")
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
    git!(checkout, ["init", "-q"])
    git!(checkout, ["add", "-A"])
    git!(checkout, ["commit", "-q", "-m", "synthetic"])
    # The build takes the tarballs that scripts/setup fetched, and checks each one.
    File.mkdir_p!(Path.join(checkout, ".cache/hex"))

    cmd!("cp", [
      "-a",
      Path.join(@root, ".cache/hex/packages"),
      Path.join(checkout, ".cache/hex/packages")
    ])

    {:ok, base: base, checkout: checkout}
  end

  setup %{base: base} do
    top = Path.join(base, "t#{System.unique_integer([:positive])}")
    for name <- ["", "bin", "calls", "home"], do: File.mkdir!(Path.join(top, name))
    docker = Path.join(top, "bin/docker")
    File.write!(docker, @docker |> String.replace("IMAGE", @image) |> String.replace("ID", @id))
    File.chmod!(docker, 0o755)

    on_exit(fn ->
      for pid <- pids(top), do: System.cmd("kill", ["-KILL", pid], stderr_to_stdout: true)
    end)

    {:ok, top: top}
  end

  defp cmd!(command, args) do
    {out, status} = System.cmd(command, args, env: @env)
    assert status == 0, "#{command} exited #{status}"
    out
  end

  defp git!(checkout, args),
    do:
      cmd!(
        "git",
        ["-C", checkout, "-c", "user.name=test", "-c", "user.email=test@invalid"] ++ args
      )

  defp hex(bytes), do: Base.encode16(:crypto.hash(:sha256, bytes), case: :lower)
  defp touch(t, name, text \\ ""), do: File.write!(Path.join(t.top, name), text)
  defp clear(t, name), do: File.rm!(Path.join(t.top, name))

  defp env(t, more \\ []) do
    path = Path.join(t.top, "bin") <> ":" <> System.get_env("PATH")
    home = Path.join(t.top, "home")
    Map.new(@env ++ [{"PATH", path}, {"HOME", home}, {"UP_TEST_TOP", t.top} | more])
  end

  # With --json: {exit status, the one JSON object on standard output}.
  defp telelem(t, args, more \\ []) do
    script = ~s(exec "$0" "$@" 2>"$UP_TEST_TOP/stderr")
    args = ["-c", script, Path.join(t.checkout, "scripts/telelem")] ++ args ++ ["--json"]
    {out, status} = System.cmd("bash", args, env: env(t, more))
    assert [line, ""] = String.split(out, "\n")
    answer = JSON.decode!(line)
    assert %{"schema" => "telelem-cli/1", "command" => command, "ok" => ok} = answer
    assert command == hd(args -- ["-c", script, Path.join(t.checkout, "scripts/telelem")])
    assert ok == (status == 0)

    # Only ever one of these, which are safe to follow.
    assert answer["next_command"] in [
             nil | Enum.map(~w(start try stop), &"scripts/telelem #{&1}")
           ]

    unless ok do
      assert answer["message"] != "" and answer["fix"] != "" and answer["step"] != ""
      refute File.read!(Path.join(t.top, "stderr")) =~ "Traceback"
    end

    {status, answer}
  end

  defp calls(t) do
    for name <- t.top |> Path.join("calls") |> File.ls!() |> Enum.sort() do
      call = Path.join([t.top, "calls", name])
      argv = call |> Path.join("argv") |> File.read!() |> String.split(<<0>>) |> Enum.drop(-1)
      %{argv: argv, env: File.read!(Path.join(call, "env"))}
    end
  end

  defp containers(t), do: Enum.filter(calls(t), &(hd(&1.argv) == "run"))

  defp kinds(t) do
    for %{argv: argv} <- containers(t) do
      cond do
        "/tools/build.sh" in argv -> :build
        "provision" in argv -> :provision
        "/opt/boot_fixture.exs" in argv -> :inputs
        "/opt/route-store/artifact_entry.sh" in argv -> :gateway
        "telelem_wire.peer" in argv -> :request
        "curl" in argv -> :receipt
      end
    end
  end

  defp state(top), do: top |> Path.join("home/.local/state/telelem/checkout-*") |> Path.wildcard()
  defp record(top), do: for(s <- state(top), do: JSON.decode!(File.read!("#{s}/run.json")))

  # Every process of this test, on record or not: they all inherit its environment.
  defp pids(top) do
    for env <- Path.wildcard("/proc/[0-9]*/environ"),
        {:ok, text} <- [File.read(env)],
        "UP_TEST_TOP=#{top}" in String.split(text, <<0>>),
        do: env |> Path.dirname() |> Path.basename()
  end

  defp artifacts(t),
    do: t.top |> state() |> hd() |> Path.join("artifacts") |> File.ls!() |> Enum.sort()

  defp until(done, left \\ 600) do
    cond do
      done.() -> :ok
      left == 0 -> flunk("it did not happen in time")
      true -> Process.sleep(50) && until(done, left - 1)
    end
  end

  test "start builds once and runs `up` with the build's identity; again it says so; stop is in order",
       t do
    assert {0, first} = telelem(t, ~w(start --memory 512m), [{"OPENAI_API_KEY", "not-passed-on"}])
    assert kinds(t) == [:build, :provision, :inputs, :gateway]
    assert %{"already_running" => false, "port" => 40123, "container_id" => @id} = first
    assert first["next_command"] == "scripts/telelem try"

    # The identity is the manifest's digest, and the folder is named for what was built.
    [folder] = artifacts(t)
    [state] = state(t.top)
    commit = String.trim(git!(t.checkout, ["rev-parse", "HEAD"]))
    identity = hex(File.read!("#{state}/artifacts/#{folder}/MANIFEST.sha256"))
    assert folder == "#{commit}-#{String.duplicate("a", 64)}-#{identity}"
    assert %{"commit" => ^commit, "artifact_sha256" => ^identity, "image_id" => @image} = first

    # Exactly the calls of `up`: its own digests, limits and closed network.
    %{argv: gateway} = List.last(containers(t))
    assert [_, "local", "chat", boot, ^identity, ^commit] = Enum.take(gateway, -6)
    assert boot == hex(File.read!("#{first["run_dir"]}/boot/manifest.json"))
    assert ["--memory", "512m" | _] = Enum.drop_while(gateway, &(&1 != "--memory"))

    for %{argv: argv, env: env} <- containers(t) do
      assert for({"--network", n} <- Enum.zip(argv, tl(argv)), do: n) == ["none"]
      refute Enum.any?(argv, &(&1 =~ ~r/\A(-p|-P|--publish|--expose|--net=|--network=)/))
      refute env =~ "OPENAI_API_KEY"
    end

    # Files that exist, closed to others. A boolean, so that a failure does not print the key.
    for file <- ~w(ca_file client_key_file log), do: assert(File.regular?(first[file]))
    assert Bitwise.band(File.stat!(state).mode, 0o777) == 0o700
    assert Bitwise.band(File.stat!(first["log"]).mode, 0o777) == 0o600
    key = File.read!(first["client_key_file"])

    shown =
      JSON.encode!(first) <> File.read!("#{t.top}/stderr") <> File.read!("#{state}/run.json")

    assert String.contains?(shown, key) == false

    assert {0, again} = telelem(t, ["start"])
    assert again == %{first | "already_running" => true}

    assert {2, %{"code" => "other_options_running", "next_command" => "scripts/telelem stop"}} =
             telelem(t, ~w(start --memory 1g))

    assert {2, %{"code" => "other_options_running"}} = telelem(t, ~w(start --rebuild))
    assert length(containers(t)) == 4

    assert {0, %{"already_stopped" => false}} = telelem(t, ["stop"])
    assert File.read!(first["log"]) =~ ~s("stopped")
    assert {0, %{"already_stopped" => true}} = telelem(t, ["stop"])

    # The same artifact, route and keys; new boot inputs.
    assert {0, second} = telelem(t, ["start"])
    assert kinds(t) == [:build, :provision, :inputs, :gateway, :inputs, :gateway]
    assert second["artifact_sha256"] == identity
    assert second["client_key_file"] == first["client_key_file"]
    assert second["run_dir"] != first["run_dir"]
    assert {0, _} = telelem(t, ["stop"])
  end

  test "a changed artifact is refused, also with a manifest that matches, and never rebuilt unasked",
       t do
    assert {0, first} = telelem(t, ["start"])
    assert {0, _} = telelem(t, ["stop"])
    [folder] = artifacts(t)
    out = Path.join([hd(state(t.top)), "artifacts", folder])
    original = for name <- ~w(rt/file MANIFEST.sha256), do: {name, File.read!("#{out}/#{name}")}

    write = fn name, bytes ->
      File.chmod!("#{out}/#{name}", 0o644)
      File.write!("#{out}/#{name}", bytes)
      File.chmod!("#{out}/#{name}", 0o444)
    end

    refused = fn ->
      assert {2, %{"code" => "artifact_changed", "next_command" => nil} = answer} =
               telelem(t, ["start"])

      assert answer["fix"] =~ "start --rebuild"
      assert kinds(t) == [:build, :provision, :inputs, :gateway]
      assert artifacts(t) == [folder]
      answer["message"]
    end

    write.("rt/file", "changed\n")
    assert refused.() =~ "differ from MANIFEST.sha256"

    manifest =
      String.replace(
        original |> List.last() |> elem(1),
        ~r/^[0-9a-f]+  rt\/file$/m,
        "#{hex("changed\n")}  rt/file"
      )

    write.("MANIFEST.sha256", manifest)
    assert refused.() =~ "is not the supplied"

    for {name, bytes} <- original, do: write.(name, bytes)
    assert {0, %{"artifact_sha256" => same}} = telelem(t, ["start"])
    assert same == first["artifact_sha256"]
    assert {0, _} = telelem(t, ["stop"])

    # Asked for: a new one under its own identity, and the old one is kept aside.
    assert {0, %{"artifact_sha256" => new}} = telelem(t, ~w(start --rebuild))
    assert new != same
    assert Enum.count(kinds(t), &(&1 == :build)) == 2
    assert [now, "replaced-" <> rest] = artifacts(t)
    assert String.ends_with?(now, new) and String.ends_with?(rest, folder)
    assert {0, _} = telelem(t, ["stop"])
    assert {0, %{"artifact_sha256" => ^new}} = telelem(t, ["start"])
  end

  test "an unfit machine, checkout or argument is refused before any container, and creates nothing",
       t do
    refused = fn args, code, text ->
      assert {2, %{"code" => ^code} = answer} = telelem(t, args)
      assert answer["message"] <> answer["fix"] =~ text
      assert containers(t) == []
      assert File.ls!(Path.join(t.top, "home")) == []
    end

    for args <-
          [
            ~w(--memory 512),
            ~w(--memory),
            ~w(--cpus 0),
            ~w(--max-streams 0),
            ~w(--deadline-ms 3900001)
          ] ++
            [~w(--memory 1g --memory 1g), ~w(--dir /x), ~w(--sandbox), ["a-key-by-mistake"]] do
      refused.(["start" | args], "usage", "--help")
      refute File.read!(Path.join(t.top, "stderr")) =~ "mistake"
    end

    refused.(~w(stop --rebuild), "usage", "unknown argument")
    refused.(~w(try --memory 1g), "usage", "unknown argument")
    assert calls(t) == []

    for host <- ~w(tcp://192.0.2.1:2376 ssh://host) do
      touch(t, "context", host <> "\n")
      refused.(["start"], "docker_not_local", "on this machine")
    end

    clear(t, "context")
    touch(t, "down", "Cannot connect to the Docker daemon\n")
    refused.(["start"], "docker_not_running", "Start Docker")
    touch(t, "down", "permission denied while trying to connect\n")
    refused.(["start"], "docker_no_permission", "Allow this user")
    clear(t, "down")
    touch(t, "no-image")
    refused.(["start"], "not_prepared", "scripts/setup")
    clear(t, "no-image")

    # A change that git itself was told to overlook, and a missing file.
    checkout = Path.join(t.top, "checkout")
    cmd!("cp", ["-a", t.checkout, checkout])
    t = %{t | checkout: checkout}
    file = "lib/telelem/route/revision.ex"
    git!(checkout, ["update-index", "--assume-unchanged", file])
    File.write!(Path.join(checkout, file), "\n", [:append])
    File.rm!(Path.join(checkout, "scripts/setup"))
    assert {2, %{"code" => "checkout_changed", "message" => message}} = telelem(t, ["start"])
    assert message == "Not as in the last commit: #{file}, scripts/setup."
    assert containers(t) == []
  end

  test "a failed build is never used; neither is a sandbox whose first run was cut off", t do
    touch(t, "fail-build")
    assert {2, %{"code" => "build_failed", "step" => "build"} = answer} = telelem(t, ["start"])
    assert answer["message"] =~ "synthetic build failure"
    assert File.read!(answer["log"]) =~ "synthetic build failure"
    assert ["building-" <> _] = artifacts(t)
    clear(t, "fail-build")

    # As `up` leaves it when it is killed while it provisions.
    cut = Path.join(hd(state(t.top)), "sandbox-1")
    for name <- ~w(store keys runs), do: File.mkdir_p!(Path.join(cut, name))
    File.chmod!(cut, 0o700)
    assert {0, answer} = telelem(t, ~w(start --deadline-ms 60000))
    assert answer["sandbox_dir"] == Path.join(hd(state(t.top)), "sandbox-2")
    assert File.ls!(Path.join(cut, "store")) == []
    assert kinds(t) == [:build, :build, :provision, :inputs, :gateway]
    assert {0, _} = telelem(t, ["stop"])

    # The route exists now, and the finished sandbox is used again.
    assert {2, %{"code" => "first_start_only"}} = telelem(t, ~w(start --deadline-ms 60000))
    assert {0, %{"sandbox_dir" => same}} = telelem(t, ["start"])
    assert same == answer["sandbox_dir"]
  end

  test "a start that `up` or the gateway refuses keeps the exit status and says what to do", t do
    touch(t, "refuse")
    touch(t, "status", "75")
    assert {75, %{"code" => "store_busy"}} = telelem(t, ["start"])

    touch(
      t,
      "refuse",
      ~s({"event":"error","op":"runtime","reason":"memory_too_small","needs_mib":252}\n)
    )

    touch(t, "status", "6")

    assert {6, %{"code" => "memory_too_small", "fix" => fix}} =
             telelem(t, ~w(start --memory 200m))

    assert fix =~ "--memory 252m"

    touch(t, "refuse", ~s({"event":"error","op":"boot","reason":"file_mode"}\n))
    touch(t, "status", "5")

    assert {5, %{"code" => "not_ready", "message" => message, "log" => log}} =
             telelem(t, ["start"])

    assert message =~ "file_mode"
    assert File.read!(log) =~ "file_mode"

    # Exit 0 is not readiness.
    touch(t, "refuse")
    touch(t, "status", "0")
    assert {1, %{"code" => "not_ready"}} = telelem(t, ["start"])

    assert {1, %{"code" => "not_running", "next_command" => "scripts/telelem start"}} =
             telelem(t, ["stop"])
  end

  test "a gateway that does not get ready in time is told to stop", t do
    checkout = Path.join(t.top, "checkout")
    cmd!("cp", ["-a", t.checkout, checkout])
    script = Path.join(checkout, "scripts/telelem-start")
    source = File.read!(script)
    assert source =~ "READY_S, STOP_S = 180, 30"

    File.write!(
      script,
      String.replace(source, "READY_S, STOP_S = 180, 30", "READY_S, STOP_S = 15, 30")
    )

    git!(checkout, ["commit", "-q", "-a", "-m", "a shorter wait"])

    touch(t, "hold")

    assert {1, %{"code" => "not_ready", "message" => message}} =
             telelem(%{t | checkout: checkout}, ["start"])

    assert message =~ "after 15 s" and message =~ "has ended"
    assert File.exists?(Path.join(t.top, "gateway"))
    assert [%{"log" => log}] = record(t.top)
    assert File.read!(log) =~ ~s("stopped")
  end

  test "a start that is cut off: SIGTERM stops its gateway, and after SIGKILL the next start waits for it",
       t do
    background = fn ->
      port =
        Port.open({:spawn_executable, System.find_executable("bash")}, [
          :binary,
          :exit_status,
          args: [
            "-c",
            ~s(exec "$0" start --json 2>"$UP_TEST_TOP/stderr"),
            Path.join(t.checkout, "scripts/telelem")
          ],
          env: for({k, v} <- env(t), do: {to_charlist(k), if(v, do: to_charlist(v), else: false)})
        ])

      until(fn -> File.exists?(Path.join(t.top, "gateway")) end)
      {port, "#{port |> Port.info() |> Keyword.fetch!(:os_pid)}"}
    end

    touch(t, "hold")
    {port, pid} = background.()
    cmd!("kill", ["-TERM", pid])
    assert_receive {^port, {:data, line}}, 30_000

    assert %{"ok" => false, "code" => "interrupted", "next_command" => "scripts/telelem start"} =
             JSON.decode!(line)

    assert_receive {^port, {:exit_status, 1}}, 30_000
    assert {0, %{"already_stopped" => true}} = telelem(t, ["stop"])

    clear(t, "gateway")
    {port, pid} = background.()
    [run] = record(t.top)
    cmd!("kill", ["-KILL", pid])
    assert_receive {^port, {:exit_status, 137}}, 30_000
    started = length(containers(t))

    # The gateway gets ready only once the next start waits for it.
    release =
      Task.async(fn ->
        until(fn -> File.read!(Path.join(t.top, "stderr")) =~ "waiting for its gateway" end)
        clear(t, "hold")
      end)

    assert {0, %{"already_running" => false}} = telelem(t, ["start"])
    Task.await(release)
    assert record(t.top) == [run]
    assert length(containers(t)) == started
    assert {0, %{"already_stopped" => false}} = telelem(t, ["stop"])
  end

  test "a gateway of another commit, a lost one and one that does not stop in order", t do
    checkout = Path.join(t.top, "checkout")
    cmd!("cp", ["-a", t.checkout, checkout])
    t = %{t | checkout: checkout}
    assert {0, _} = telelem(t, ["start"])
    git!(checkout, ["commit", "-q", "--allow-empty", "-m", "next"])

    assert {2, %{"code" => "other_commit_running", "next_command" => "scripts/telelem stop"}} =
             telelem(t, ["start"])

    # It ends without "stopped": not a success, whoever holds the store.
    touch(t, "unclean")
    assert {1, %{"code" => "stop_unconfirmed", "message" => message}} = telelem(t, ["stop"])
    assert message =~ "Its container is gone"

    # The process is gone and its container is not, as when the docker client was killed.
    touch(t, "holder", @id <> "\n")
    started = length(containers(t))

    for {command, status, code} <- [{"stop", 1, "stop_unconfirmed"}, {"start", 75, "store_busy"}] do
      assert {^status, %{"code" => ^code, "fix" => fix, "next_command" => nil}} =
               telelem(t, [command])

      assert fix =~ "A person must decide" and fix =~ @id
    end

    assert length(containers(t)) == started
    refute Enum.any?(calls(t), &(hd(&1.argv) in ~w(stop kill rm)))

    # With nothing left of it, it can be started again. Nothing on record could name another process.
    clear(t, "holder")
    clear(t, "unclean")
    assert {1, %{"code" => "not_running"}} = telelem(t, ["stop"])
    refute Map.has_key?(hd(record(t.top)), "pid")
    assert {0, %{"already_running" => false}} = telelem(t, ["start"])
    for pid <- pids(t.top), do: cmd!("kill", ["-KILL", pid])
    assert {1, %{"code" => "not_running"}} = telelem(t, ["stop"])
  end

  # Runs Python with the script's names in `m`, to change one thing in it.
  defp python(t, code, args) do
    load = ~S"""
    import fcntl, os, sys, time
    m = {"__name__": "m", "__file__": sys.argv[1]}
    exec(compile(open(sys.argv[1]).read(), sys.argv[1], "exec"), m)
    """

    args = ["-I", "-B", "-c", load <> code, Path.join(t.checkout, "scripts/telelem-start") | args]
    System.cmd("python3", args, env: env(t), stderr_to_stdout: true)
  end

  defp unusable(t) do
    for command <- ~w(start stop) do
      assert {2, %{"code" => "state_unusable", "next_command" => nil} = answer} =
               telelem(t, [command])

      answer["message"]
    end
  end

  test "a run.json that start did not write is refused, and stop never signals by number", t do
    assert {0, _} = telelem(t, ["start"])

    code = ~S"""
    def by_number(*_): raise SystemExit("signalled by number")
    os.kill = by_number
    sys.exit(m["main"](["stop", "--json"]))
    """

    assert {out, 0} = python(t, code, [])
    assert out =~ ~s("already_stopped": false)
    [state] = state(t.top)
    [good] = record(t.top)

    for bad <- ["{", "[]", JSON.encode!(Map.delete(good, "log"))] do
      File.write!("#{state}/run.json", bad)
      unusable(t)
    end

    File.write!("#{state}/run.json", JSON.encode!(good))
    assert {0, %{"already_stopped" => true}} = telelem(t, ["stop"])
  end

  test "a symlink in the state folder is refused, and nothing is written through it", t do
    assert {0, _} = telelem(t, ["stop"])
    [state] = state(t.top)
    file = Path.join(t.top, "outside-file")
    folder = Path.join(t.top, "outside-folder")
    # It would pass as a run.json.
    keys = ~w(checkout commit image_id artifact_sha256 sandbox_dir options log messages)
    record = JSON.encode!(Map.new(keys, &{&1, file}))
    File.write!(file, record)
    File.mkdir!(folder)
    File.chmod!(folder, 0o700)
    kept = fn -> assert File.read!(file) == record and File.ls!(folder) == [] end

    for {name, target} <- [{"run.json", file}, {"logs", folder}, {"artifacts", folder}] do
      link = Path.join(state, name)
      File.rm_rf!(link)
      File.ln_s!(target, link)
      for message <- unusable(t), do: assert(message =~ link)
      kept.()
      File.rm!(link)
    end

    link = Path.join(state, "sandbox-1")
    File.ln_s!(folder, link)
    assert {2, %{"code" => "state_unusable", "message" => message}} = telelem(t, ["start"])
    assert message =~ link
    kept.()
    File.rm!(link)

    # One that comes while this start waits for another one to end.
    code = ~S"""
    flock, logs = fcntl.flock, sys.argv[2]
    def late(*a):
        os.path.isdir(logs) and os.rmdir(logs)
        os.symlink(sys.argv[3], logs)
        return flock(*a)
    fcntl.flock = late
    sys.exit(m["main"](["start", "--json"]))
    """

    assert {out, 2} = python(t, code, [Path.join(state, "logs"), folder])
    assert out =~ ~s("code": "state_unusable")
    kept.()
    File.rm!(Path.join(state, "logs"))
    assert containers(t) == []

    # What a killed start left behind is replaced, not written through.
    File.ln_s!(file, Path.join(state, "run.json.new"))
    assert {0, _} = telelem(t, ["start"])
    assert {0, _} = telelem(t, ["stop"])
    kept.()

    base = Path.dirname(state)
    File.rename!(base, Path.join(t.top, "moved"))
    File.ln_s!(Path.join(t.top, "moved"), base)
    unusable(t)
  end

  test "however a start is cut off, its gateway is stopped or known to the next command", t do
    # In the new process, just before it takes the lock that makes it known.
    at_lock = ~S"""
    real, me = fcntl.lockf, os.getpid()
    def cut(*a):
        os.kill(me, int(sys.argv[2]))
        time.sleep(0.5)
        return real(*a)
    fcntl.lockf = cut
    sys.exit(m["main"](["start", "--json"]))
    """

    assert {out, 1} = python(t, at_lock, ["15"])
    assert out =~ ~s("code": "interrupted")
    until(fn -> pids(t.top) == [] end, 100)
    assert kinds(t) == [:build]

    # Once run.json is there, and nothing else yet.
    at_record = ~S"""
    real = m["Path"].replace
    m["Path"].replace = lambda *a: (real(*a), os.kill(os.getpid(), 9))
    m["main"](["start", "--json"])
    """

    assert {_, 137} = python(t, at_record, [])
    assert pids(t.top) == []
    assert {1, %{"code" => "not_running"}} = telelem(t, ["stop"])

    # The next command waits until the new process is known. So there is one gateway, and it can be stopped.
    for {command, field} <- [{"start", "already_running"}, {"stop", "already_stopped"}] do
      before = Enum.count(kinds(t), &(&1 == :gateway))
      assert {_, 137} = python(t, at_lock, ["9"])

      case telelem(t, [command]) do
        {0, %{^field => false}} -> :ok
        # Told to stop before its handler was there: then no word of an orderly stop.
        {1, %{"code" => "stop_unconfirmed"}} when command == "stop" -> :ok
      end

      if command == "start" do
        assert Enum.count(kinds(t), &(&1 == :gateway)) == before + 1
        assert {0, %{"already_stopped" => false}} = telelem(t, ["stop"])
      end

      until(fn -> pids(t.top) == [] end, 100)
    end
  end

  test "`up` is started as it is, with no shell before it that reads the caller's BASH_ENV", t do
    touch(t, "bash-env", ~S"""
    { tr '\0' ' ' <"/proc/$$/cmdline"; echo; } >>"$UP_TEST_TOP/shells"
    """)

    assert {0, _} = telelem(t, ["start"], [{"BASH_ENV", Path.join(t.top, "bash-env")}])
    shells = File.read!(Path.join(t.top, "shells"))
    assert shells =~ "scripts/runtime/build"
    refute shells =~ "scripts/telelem up"
    assert {0, _} = telelem(t, ["stop"])
  end

  # What telelem_wire.peer and the gateway say about one request that lane `lane` answered.
  defp answers(t, lane, report \\ %{}, receipt \\ %{}) do
    sdk = %{
      "status" => [200],
      "content" => "Hello from lane #{lane}.",
      "exception" => nil,
      "x_telelem_rid" => ["rid-1"]
    }

    checks = %{"one_rid" => true, "lane_#{lane}_text" => true}
    report = Map.merge(%{"ok" => true, "checks" => checks, "lane" => lane, "sdk" => sdk}, report)

    events =
      for {kind, to} <- [{"ingress", nil}, {"dispatch", lane}, {"terminal", lane}],
          do: %{"kind" => kind, "deployment_id" => to}

    receipt =
      %{"request_id" => "rid-1", "completeness" => "complete", "observed_outcome" => "done"}
      |> Map.merge(%{"events" => events})
      |> Map.merge(receipt)

    touch(t, "peer", JSON.encode!(report) <> "\n")
    touch(t, "receipt", JSON.encode!(receipt))
  end

  defp client_packages(t) do
    venv = Path.join(t.checkout, "fixtures/wire/.venv")
    File.mkdir_p!("#{venv}/bin")
    File.mkdir_p!("#{venv}/lib/python3.13/site-packages/openai")
    File.write!("#{venv}/bin/python", "")
  end

  test "try sends one request and shows the scripted answer and its receipt, also from the other lane",
       t do
    assert {2, %{"code" => "not_running", "next_command" => "scripts/telelem start"}} =
             telelem(t, ["try"])

    assert {0, first} = telelem(t, ["start"])
    File.rm_rf!(Path.join(t.checkout, "fixtures/wire/.venv"))
    assert {2, %{"code" => "not_prepared", "fix" => fix}} = telelem(t, ["try"])
    assert fix =~ "uv sync --locked"
    started = length(containers(t))
    client_packages(t)

    # The receipt is read again until it is complete.
    answers(t, "a")
    File.rename!("#{t.top}/receipt", "#{t.top}/receipt-next")
    touch(t, "receipt", ~s({"completeness":"incomplete"}))
    assert {0, answer} = telelem(t, ["try"])
    assert %{"answer" => "Hello from lane a.", "deployment" => "a"} = answer
    assert answer["answer_from"] == "scripted test upstream, no model"
    assert %{"request_id" => "rid-1", "receipt" => %{"completeness" => "complete"}} = answer
    assert Enum.drop(kinds(t), started) == [:request, :receipt, :receipt]

    # Closed clients in the gateway's network, and the key only in a file and on standard input.
    key = File.read!(first["client_key_file"])

    for %{argv: argv, env: env} <- Enum.drop(containers(t), started) do
      assert for({"--network", n} <- Enum.zip(argv, tl(argv)), do: n) == ["container:#{@id}"]

      for flag <- ~w(--rm --read-only --cap-drop no-new-privileges --user),
          do: assert(flag in argv)

      for "type=bind," <> mount <- argv, do: assert(String.ends_with?(mount, ",readonly"))
      options = Enum.take_while(argv, &(&1 != "--entrypoint"))
      refute Enum.any?(options, &(&1 =~ ~r/\A(-p|-P|-v|--publish|--expose|--net=|--network=)/))
      assert String.contains?(Enum.join(argv, " ") <> env, key) == false
    end

    for stdin <- Path.wildcard("#{t.top}/calls/*/stdin"),
        do: assert(File.read!(stdin) == "Authorization: Bearer #{key}\n" == true)

    shown = JSON.encode!(answer) <> File.read!("#{t.top}/stderr")
    assert String.contains?(shown, key) == false

    # After a route change, and as a person sees it.
    answers(t, "b")
    {text, 0} = System.cmd(Path.join(t.checkout, "scripts/telelem"), ["try"], env: env(t))
    assert text =~ ~r/^Answer: +Hello from lane b\. +\(scripted test upstream, no model\)$/m

    assert text =~
             ~r/^Receipt: +done, complete; one permission to send, for deployment b; request rid-1$/m

    assert {0, %{"already_stopped" => false}} = telelem(t, ["stop"])
    assert {2, %{"code" => "not_running"}} = telelem(t, ["try"])
  end

  test "try is a failure without a whole answer, or if the receipt does not say the same", t do
    client_packages(t)
    assert {0, %{"client_key_file" => key_file}} = telelem(t, ["start"])

    # The client's report has no whole key, but could have a part of it, and its error output anything.
    part = String.slice(File.read!(key_file), 0, 12)
    touch(t, "client-stderr", "error: #{File.read!(key_file)}\n")

    hidden = fn shown ->
      assert String.contains?(shown <> File.read!("#{t.top}/stderr"), part) == false
    end

    sdk = %{
      "status" => [502],
      "content" => "Hello #{part}",
      "x_telelem_rid" => ["rid-1"],
      "exception" => %{"type" => "openai.InternalServerError", "message" => "not valid: #{part}"}
    }

    checks = %{"one_rid" => true, "status_200" => false, "no_stderr" => true}
    failed = %{"observed_outcome" => "failed"}
    answers(t, "a", %{"ok" => false, "checks" => checks, "sdk" => sdk}, failed)
    assert {1, %{"code" => "answer_incomplete", "message" => message}} = telelem(t, ["try"])

    assert message =~ "status_200" and message =~ "[502]" and message =~ "InternalServerError"
    assert message =~ "failed, complete; permission to send for a; request rid-1"
    refute message =~ "no_stderr" or message =~ "sent to"
    hidden.(message)

    # Without a request ID there is no receipt to read.
    before = length(containers(t))
    sdk = %{sdk | "x_telelem_rid" => []}
    answers(t, "a", %{"ok" => false, "checks" => %{"one_rid" => false}, "sdk" => sdk})
    assert {1, %{"code" => "answer_incomplete"}} = telelem(t, ["try"])
    assert length(containers(t)) == before + 1

    permission = &%{"kind" => "dispatch", "deployment_id" => &1}

    for wrong <- [
          failed,
          %{"request_id" => "rid-2"},
          %{"events" => [permission.("b")]},
          %{"events" => [permission.("a"), permission.("a")]}
        ] do
      answers(t, "a", %{}, wrong)
      assert {1, %{"code" => "receipt_mismatch"}} = telelem(t, ["try"])
    end

    answers(t, "a", %{}, %{"completeness" => "incomplete"})
    at_once = ~S|m["RECEIPT_S"] = 0; sys.exit(m["main"](["try", "--json"]))|
    assert {out, 1} = python(t, at_once, [])
    assert out =~ "receipt_mismatch" and out =~ "done, incomplete"

    touch(t, "receipt", "not JSON")
    assert {out, 1} = python(t, at_once, [])
    assert out =~ "receipt_mismatch" and out =~ "could not be read"

    # JSON that looks right is not enough: both clients must have ended right too.
    answers(t, "a")
    touch(t, "curl-status", "18")
    assert {out, 1} = python(t, at_once, [])
    assert out =~ "receipt_mismatch" and out =~ "could not be read"
    hidden.(out)
    clear(t, "curl-status")
    assert {0, answer} = telelem(t, ["try"])
    hidden.(JSON.encode!(answer))

    failed_client = fn status ->
      touch(t, "peer-status", status)
      before = length(containers(t))
      assert {1, %{"code" => "client_failed"} = answer} = telelem(t, ["try"])
      assert answer["message"] =~ "exit #{status}"
      assert length(containers(t)) == before + 1
      hidden.(JSON.encode!(answer))
    end

    for status <- ~w(137 1), do: failed_client.(status)
    answers(t, "a", %{"ok" => false})
    failed_client.("0")

    for text <- ["", "[]"] do
      touch(t, "peer", text)
      failed_client.("1")
    end
  end

  test "--help with --json is one JSON object too", t do
    for command <- ~w(start try stop) do
      assert {0, %{"usage" => "usage: telelem start" <> _}} = telelem(t, [command, "--help"])
    end

    assert calls(t) == []
  end
end
