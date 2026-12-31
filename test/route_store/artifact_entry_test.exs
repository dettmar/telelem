defmodule RouteStore.ArtifactEntryTest do
  # The pre-BEAM checks of the compiled-artifact entry (boot_mounts.sh rs_env_exact,
  # rs_artifact, rs_vm_sizes, rs_stdout_sink and rs_stderr_sink, used by
  # scripts/route-store/artifact_entry.sh), run with the image's /bin/sh on synthetic
  # inputs. Ordinary inputs only: a well-formed artifact layout, wrong independently
  # supplied pins and missing or extra entries. No artifact is built or booted, and nothing
  # here runs artifact_entry.sh itself.
  use ExUnit.Case, async: true

  alias Telelem.Serve.Sizing
  alias Telelem.Test.Serve.Box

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

  ## rs_stderr_sink (step 5, the last before the final exec)

  test "artifact_entry.sh: the stderr sink is after every other refusal, right before the exec" do
    text = File.read!(@artifact_entry_sh)
    sink = "rs_stderr_sink /dev/null || boot_refuse entry_stderr_unexpected\n"
    exec = "exec /opt/lock/with-route-store-lock /sbx/store -- \\\n"

    [before, rest] = String.split(text, sink)
    # Every other refusal comes before it; only the final exec follows.
    assert before =~ ~s|rs_artifact "$A" "$artifact_sha" "$commit" \|\| boot_refuse|
    refute rest =~ "boot_refuse"
    refute rest =~ "usage_bad"
    assert String.starts_with?(rest, exec)

    # The final exec itself is unchanged: no redirection, the same erl argv.
    assert rest ==
             exec <>
               """
                 /usr/local/lib/erlang/bin/erl +sbwt none +sbwtdcpu none +sbwtdio none \\
                 +S "$RS_VM_SCHEDULERS" +P "$RS_VM_PROCESSES" \\
                 -mode embedded -boot_var TELELEM "$A/rt" -noinput \\
                 -boot "$R/telelem" -config "$R/sys.config" \\
                 -s Elixir.RouteStore.Foreground main "$tenant" "$route" "$boot_sha" "$artifact_sha" "$commit" ${max_streams:+"$max_streams"}
               """

    # No other place in the script touches fd 2 permanently.
    assert length(String.split(text, "exec 2>")) == 1
  end

  # Run here, the script stops at its first check after the arguments: the mounts, exit 5.
  test "artifact_entry.sh: five arguments, or a sixth that is a number of streams" do
    [a, b, c] = for {x, n} <- [{"a", 64}, {"b", 64}, {"c", 40}], do: String.duplicate(x, n)
    good = ["local", "chat", a, b, c]

    run = fn args ->
      System.cmd("/bin/sh", [@artifact_entry_sh | args], stderr_to_stdout: true)
    end

    for more <- [[], ["1"], ["99999"]], do: assert({_, 5} = run.(good ++ more))

    for bad <- ["", "0", "01", "-1", "1.5", "100000", "8 9", "1\n"] do
      assert {bad, run.(good ++ [bad])} ==
               {bad, {"route-store: artifact_entry.sh: bad max_streams\n", 2}}
    end

    for args <- [Enum.take(good, 4), good ++ ["1", "1"]] do
      assert {"route-store: artifact_entry.sh: usage: " <> _, 2} = run.(args)
    end
  end

  test "artifact_entry.sh: the soft limit of open files becomes the hard one, at most 65536" do
    text = File.read!(@artifact_entry_sh)
    [raise_files] = Regex.run(~r/^files=\$\(ulimit -H -n\).*?\|\| :\n$/ms, text)
    # After every check of the artifact, and before the sinks.
    assert [_, rest] = String.split(text, raise_files)
    assert rest =~ "rs_stdout_sink"

    for {soft, hard, want} <- [{64, 512, "512"}, {512, 512, "512"}, {64, nil, nil}] do
      limit = if hard, do: "ulimit -H -n #{hard}; ", else: ""
      script = "ulimit -S -n #{soft}; #{limit}#{raise_files}ulimit -S -n; ulimit -H -n"
      assert {out, 0} = System.cmd("/bin/sh", ["-eu", "-c", script], stderr_to_stdout: true)
      [now, most] = String.split(out)

      # Without a limit of its own: this container's, whatever that is.
      want =
        want || if(most == "unlimited", do: 65_536, else: min(String.to_integer(most), 65_536))

      assert now == to_string(want)
    end
  end

  ## rs_vm_sizes

  @mib 1_048_576

  # {schedulers, processes} or :unknown for a made-up box. `max` and `quota` are the contents of
  # the cgroup's two files, nil for a file that is not there.
  defp vm_sizes(d, box) do
    box = Map.merge(%{cpus: "32", total: "134217728", max: nil, quota: nil, streams: ""}, box)
    dir = Path.join(d, "box-#{System.unique_integer([:positive])}")
    File.mkdir_p!(dir)
    meminfo = Path.join(dir, "meminfo")
    File.write!(meminfo, "MemTotal:       #{box.total} kB\nMemFree:        1 kB\n")

    for {name, text} <- [{"memory.max", box.max}, {"cpu.max", box.quota}],
        text != nil,
        do: File.write!(Path.join(dir, name), text <> "\n")

    vm_sizes!([box.cpus, meminfo, dir, box.streams])
  end

  defp vm_sizes!(args) do
    script =
      ~S(. "$1"; shift; rs_vm_sizes "$@" || exit 1; echo "$RS_VM_SCHEDULERS $RS_VM_PROCESSES")

    case System.cmd("/bin/sh", ["-euc", script, "sh", @boot_mounts_sh | args]) do
      {out, 0} -> out |> String.split() |> Enum.map(&String.to_integer/1) |> List.to_tuple()
      {"", 1} -> :unknown
    end
  end

  test "rs_vm_sizes: the threads follow the CPUs and the quota, the processes the memory",
       %{tmp_dir: d} do
    mib = &to_string(&1 * @mib)

    for {box, want} <- [
          {%{}, {32, 1_048_576}},
          {%{max: "max", quota: "max 100000"}, {32, 1_048_576}},
          {%{max: mib.(512), quota: "200000 100000"}, {2, 32_768}},
          # As Erlang counts it: whole CPUs, and at least one.
          {%{max: mib.(256), quota: "290000 100000"}, {2, 16_384}},
          {%{max: mib.(1), quota: "50000 100000"}, {1, 16_384}},
          # A CPU set that is smaller than the quota, and a machine smaller than the limit.
          {%{cpus: "4", quota: "800000 100000"}, {4, 1_048_576}},
          {%{total: "1048576", max: mib.(8_192)}, {32, 65_536}},
          # Just above a power of two.
          {%{max: mib.(1_025)}, {32, 131_072}},
          # An operator's own number of streams takes more, never less.
          {%{max: mib.(512), streams: "1000"}, {32, 65_536}},
          {%{max: mib.(512), streams: "1"}, {32, 32_768}},
          {%{max: mib.(512), streams: "99999"}, {32, 1_048_576}},
          {%{cpus: "4096"}, {1_024, 1_048_576}},
          # What cannot be read gives larger tables, not a guess.
          {%{max: "", quota: ""}, {32, 1_048_576}},
          {%{max: "x", quota: "x y"}, {32, 1_048_576}},
          {%{cpus: ""}, :unknown},
          {%{cpus: "0"}, :unknown},
          {%{total: "x"}, :unknown}
        ],
        do: assert({box, vm_sizes(d, box)} == {box, want})

    assert vm_sizes!(["2", Path.join(d, "absent"), d, ""]) == :unknown
  end

  # A stream has 11 processes, and with its idle and kept connections fewer than 20.
  test "rs_vm_sizes: whatever the box, at least 40 processes for each slot", %{tmp_dir: d} do
    for mib <- [256, 300, 512, 1_000, 4_096, 65_536, 262_144], streams <- [nil, 1, 500, 19_000] do
      box = Box.box(memory: mib * @mib)
      {:ok, limits} = Sizing.derive(box, streams)
      made = %{max: to_string(mib * @mib), total: "536870912", streams: to_string(streams)}
      {_, processes} = vm_sizes(d, made)
      assert processes >= 40 * limits.slots, inspect({mib, streams, limits.slots})
    end
  end

  test "a VM that is started with them has exactly these, and uses as many threads as without" do
    # This box, whatever it is, and as in the container none of the caller's settings.
    {cpus, 0} =
      System.cmd("nproc", [], env: [{"OMP_NUM_THREADS", nil}, {"OMP_THREAD_LIMIT", nil}])

    cpus = String.trim(cpus)
    {s, p} = vm_sizes!([cpus, "/proc/meminfo", "/sys/fs/cgroup", ""])
    assert s <= String.to_integer(cpus)
    assert [_, online, _, dirty_online, _] = running([])
    assert running(~w(+S #{s} +P #{p})) == [s, online, s, dirty_online, p]
    # Not this box's own numbers, so that they cannot be Erlang's.
    assert [1, 1, 1, 1, 16_384] == running(~w(+S 1 +P 16384))
  end

  # What a VM with these flags reports of itself.
  defp running(flags) do
    keys =
      ~w(schedulers schedulers_online dirty_cpu_schedulers dirty_cpu_schedulers_online process_limit)

    code =
      "[io:format(\"~w \", [erlang:system_info(K)]) || K <- [#{Enum.join(keys, ",")}]], halt()."

    # `erl` also takes flags from these, which can be set for the tests themselves.
    env = for v <- ~w(ERL_AFLAGS ERL_FLAGS ERL_ZFLAGS ELIXIR_ERL_OPTIONS), do: {v, nil}
    otp = {"ERL_OTP#{System.otp_release()}_FLAGS", nil}
    {out, 0} = System.cmd("erl", flags ++ ["-noinput", "-eval", code], env: [otp | env])
    out |> String.split() |> Enum.map(&String.to_integer/1)
  end

  # The entry's own refusal function, taken from artifact_entry.sh.
  defp entry_boot_refuse do
    [line] = Regex.run(~r/^boot_refuse\(\) \{ [^\n]* \}$/m, File.read!(@artifact_entry_sh))
    assert line == ~S|boot_refuse() { echo "route-store: boot refused: $1" >&2; exit 5; }|
    line
  end

  # Run, with the image's /bin/sh: fd 2 -> ERR; source boot_mounts.sh; with seam:
  # :open_only, replace only rs_null_dev (the stat check) by `return 0`, so the real
  # rs_stderr_sink goes straight to its real open of TARGET. Then, as artifact_entry.sh
  # does, `rs_stderr_sink TARGET || boot_refuse entry_stderr_unexpected` (the entry's
  # boot_refuse). On success: write a marker to fd 2 and exec a shell whose stat child
  # reports the device and node of its inherited fd 2 and of /dev/null. The shell's
  # descriptor set (/proc/self/fd of an ls child) is recorded before and after the
  # sink. Returns {status, stdout, the bytes that reached ERR, fds before, fds after}.
  defp sink(d, target, seam \\ :none) do
    err = Path.join(d, "err")
    fds = Path.join(d, "fds")
    File.write!(err, "")

    script =
      ~S"""
      exec 2>"$1"
      . "$2"
      if [ "$4" = open_only ]; then rs_null_dev() { return 0; }; fi
      """ <>
        entry_boot_refuse() <>
        ~S"""

        /bin/ls /proc/self/fd >"$5.before"
        if rs_stderr_sink "$3"; then
          /bin/ls /proc/self/fd >"$5.after"
          echo after-sink >&2
          exec /bin/sh -c 'echo exec-child >&2
          /usr/bin/stat -L -c "%t:%T %d:%i" /proc/self/fd/2 /dev/null'
        fi
        /bin/ls /proc/self/fd >"$5.after"
        boot_refuse entry_stderr_unexpected
        """

    {out, status} =
      System.cmd("/bin/sh", [
        "-c",
        script,
        "sh",
        err,
        @boot_mounts_sh,
        target,
        Atom.to_string(seam),
        fds
      ])

    {status, out, File.read!(err), File.read!(fds <> ".before"), File.read!(fds <> ".after")}
  end

  ## rs_stdout_sink (step 5, right before the stderr sink)

  test "artifact_entry.sh: the stdout sink runs right before the stderr sink" do
    text = File.read!(@artifact_entry_sh)

    assert text =~ """
           rs_stdout_sink /dev/null || boot_refuse entry_stdout_unexpected
           rs_stderr_sink /dev/null || boot_refuse entry_stderr_unexpected
           """

    # No other place in the script touches fd 1 or fd 3 permanently.
    refute text =~ ~r/exec [13]?>/
  end

  # As sink/3, for rs_stdout_sink; prelude runs before it. System.cmd's stdout is a pipe,
  # as the container's is. On success the shell and an exec'd child write to fd 1 and to
  # fd 3; only fd 3 may arrive. Returns {status, stdout, stderr, fds before, after}.
  defp stdout_sink(d, target, seam, prelude \\ "") do
    err = Path.join(d, "err")
    fds = Path.join(d, "fds")
    File.write!(err, "")

    script =
      ~S"""
      exec 2>"$1"
      . "$2"
      if [ "$4" = open_only ]; then rs_null_dev() { return 0; }; fi
      """ <>
        entry_boot_refuse() <>
        "\n" <>
        prelude <>
        ~S"""

        /bin/ls /proc/self/fd >"$5.before"
        if rs_stdout_sink "$3"; then
          /bin/ls /proc/self/fd >"$5.after"
          echo shell-1
          echo shell-3 >&3
          # stat first, echo second: dash applies a redirection to its own fd 1 while the
          # command runs, so `stat ... >&3` would see fd 3 there.
          exec /bin/sh -c 'echo child-1
          fd1=$(/usr/bin/stat -L -c "%t:%T" "/proc/$$/fd/1")
          echo "$fd1" >&3
          echo child-3 >&3'
        fi
        /bin/ls /proc/self/fd >"$5.after"
        boot_refuse entry_stdout_unexpected
        """

    args = ["sh", err, @boot_mounts_sh, target, Atom.to_string(seam), fds]
    {out, status} = System.cmd("/bin/sh", ["-c", script | args])
    {status, out, File.read!(err), File.read!(fds <> ".before"), File.read!(fds <> ".after")}
  end

  test "rs_stdout_sink: fd 1 is the null device for all that follows; only fd 3 arrives", %{
    tmp_dir: d
  } do
    for seam <- [:none, :open_only] do
      assert {0, out, "", before, later} = stdout_sink(d, "/dev/null", seam)
      assert out == "shell-3\n1:3\nchild-3\n"
      # One descriptor more, fd 3 (`ls` opens the directory on the next free one).
      assert String.split(later) -- String.split(before) == ["4"]
      refute "9" in String.split(later)
    end
  end

  @stdout_refusal "route-store: boot refused: entry_stdout_unexpected\n"

  test "rs_stdout_sink: any failure is one fixed stderr line, nothing on stdout", %{tmp_dir: d} do
    file = Path.join(d, "file")
    File.write!(file, "keep")
    missing = Path.join(d, "missing")
    no_dir = Path.join([d, "no-dir", "null"])

    cases =
      for(t <- ["/dev/zero", file, d, missing], do: {t, :none}) ++
        for(t <- [no_dir, d], do: {t, :open_only})

    for {t, seam} <- cases do
      assert {5, "", @stdout_refusal, before, before} = stdout_sink(d, t, seam), t
    end

    assert File.read!(file) == "keep"
    refute File.exists?(missing)

    # A stdout that is no pipe (a file, the null device) or is not open at all.
    other = Path.join(d, "stdout-file")

    for prelude <- ["exec 1>'#{other}'\n", "exec 1>/dev/null\n", "exec 1>&-\n"] do
      assert {5, "", @stdout_refusal, _, _} = stdout_sink(d, "/dev/null", :none, prelude)
    end

    assert File.read!(other) == ""
  end

  @refusal "route-store: boot refused: entry_stderr_unexpected\n"

  test "rs_stderr_sink: /dev/null becomes fd 2 of the shell and of what it execs", %{tmp_dir: d} do
    for seam <- [:none, :open_only] do
      assert {0, out, "", before, before} = sink(d, "/dev/null", seam)
      # The exec'd process's fd 2 is the null device, the same node as /dev/null.
      assert [same, same] = String.split(out, "\n", trim: true)
      assert same =~ ~r/\A1:3 \d+:\d+\z/
      # No extra descriptor (no held copy of the original stderr) is left behind.
      refute "9" in String.split(before)
    end
  end

  test "rs_stderr_sink: anything but the null device refuses with one fixed line", %{
    tmp_dir: d
  } do
    file = Path.join(d, "file")
    File.write!(file, "keep")
    link = Path.join(d, "null-link")
    File.ln_s!("/dev/null", link)
    missing = Path.join(d, "missing")

    for t <- ["/dev/zero", file, d, link, missing] do
      assert {5, "", @refusal, before, before} = sink(d, t), t
    end

    assert File.read!(file) == "keep"
    refute File.exists?(missing)
  end

  test "rs_stderr_sink: an open that fails after a passing check refuses with one fixed line",
       %{tmp_dir: d} do
    no_dir = Path.join([d, "no-dir", "null"])

    # Control: these targets make dash itself print a raw diagnostic for a failed
    # `command exec 2>TARGET`, to whatever fd 2 is at that moment.
    for t <- [no_dir, d] do
      {out, 0} =
        System.cmd("/bin/sh", ["-c", ~S{command exec 2>"$1" || :}, "sh", t],
          stderr_to_stdout: true
        )

      assert out =~ "cannot create", t
    end

    # The real rs_stderr_sink, its check passed by the seam, reaches that failing open:
    # only the entry's one fixed line on the original stderr, nothing on stdout, exit 5,
    # the shell's descriptors as before (fd 2 restored, the held copy closed).
    for t <- [no_dir, d] do
      assert {5, "", @refusal, before, before} = sink(d, t, :open_only), t
      refute "9" in String.split(before)
    end

    refute File.exists?(Path.dirname(no_dir))
  end

  test "boot_mounts.sh: rs_stderr_sink checks through rs_null_dev, with fd 2 held aside" do
    text = File.read!(@boot_mounts_sh)
    [body] = Regex.run(~r/^rs_stderr_sink\(\) \{\n.*?^\}\n/ms, text)

    assert body == """
           rs_stderr_sink() {
             command exec 9>&2 2>&- || return 1
             if rs_null_dev "$1" && command exec 2>"$1"; then
               command exec 9>&-
               return 0
             fi
             command exec 2>&9 9>&-
             return 1
           }
           """

    [null_dev] = Regex.run(~r/^rs_null_dev\(\) \{\n.*?^\}\n/ms, text)
    refute null_dev =~ "/dev/null"
    assert null_dev =~ ~s|/usr/bin/stat -c '%t:%T' -- "$1" 2>&- 9>&-)|
  end
end
