defmodule Runtime.VerifyOutputTest do
  # The VM output comparison of scripts/runtime/verify, run offline on synthetic
  # captures. A byte-identical copy of verify runs from a temporary tools directory
  # beside a stand-in `identity` (always ok) and with a stand-in `docker` first on PATH
  # that writes chosen bytes to stdout/stderr and exits with a chosen status per run.
  # No container runs, no image is inspected, no artifact is built and no identity or
  # provenance is checked: this exercises only the comparison, the exit checks and the
  # printed diagnostics. The real run is a separately authorized host verification.
  use ExUnit.Case, async: true

  @moduletag :tmp_dir

  @verify Path.expand("../../scripts/runtime/verify", __DIR__)

  @identity_stub """
  #!/bin/bash
  echo "rt-identity: ok (test stand-in)"
  """

  # docker run ... IMAGE env ... CMD...: the static-check container (/bin/sh -c) gets
  # the three probe files in its /probe mount; a boot is named by its -boot/-config
  # arguments and replays $FAKE_RUNS/NAME.{stdout,stderr,rc}.
  @docker_stub ~S"""
  #!/bin/bash
  set -eu
  [[ $1 == run ]] || exit 99
  probe= boot= config= sh=0 prev=
  for a in "$@"; do
    case $prev in
      --mount) [[ $a == *target=/probe,* ]] && { probe=${a#*source=}; probe=${probe%%,*}; } ;;
      -boot) boot=$a ;;
      -config) config=$a ;;
    esac
    [[ $a == /bin/sh ]] && sh=1
    prev=$a
  done
  if ((sh)); then
    : >"$probe/telelem_rt_probe.beam"; : >"$probe/telelem_untreated.boot"; : >"$probe/telelem_verify.boot"
    exit 0
  fi
  case $boot:$config in
    /probe/telelem_verify:*) n=treated ;;
    /probe/telelem_untreated:*) n=untreated ;;
    /rt/releases/0.1.0/telelem:/ctl/control.config) n=config_control ;;
    /rt/releases/0.1.0/telelem:*) n=smoke_non_qualifying ;;
    *) exit 98 ;;
  esac
  cat "$FAKE_RUNS/$n.stdout"
  cat "$FAKE_RUNS/$n.stderr" >&2
  exit "$(cat "$FAKE_RUNS/$n.rc")"
  """

  defp expected(name) do
    [_, body] = Regex.run(~r/^#{name}='([^']*)'$/m, File.read!(@verify))
    body <> "\n"
  end

  defp clean do
    %{
      {"treated", :stdout} => expected("TREATED"),
      {"treated", :stderr} => "",
      {"treated", :rc} => 0,
      {"untreated", :stdout} => expected("UNTREATED"),
      {"untreated", :stderr} => "",
      {"untreated", :rc} => 0,
      {"config_control", :stdout} => "",
      {"config_control", :stderr} => "",
      {"config_control", :rc} => 5,
      {"smoke_non_qualifying", :stdout} => "",
      {"smoke_non_qualifying", :stderr} => "",
      {"smoke_non_qualifying", :rc} => 0
    }
  end

  # Runs the copied verify on `runs` in a fresh layout under d. Returns {status, output}.
  defp verify(d, runs) do
    root = d |> Path.join("case-#{System.unique_integer([:positive])}")
    tools = Path.join(root, "tools")
    bin = Path.join(root, "bin")
    fake = Path.join(root, "runs")
    out = Path.join(root, "out")

    for p <- [tools, bin, fake, Path.join(out, "rt")], do: File.mkdir_p!(p)
    File.cp!(@verify, Path.join(tools, "verify"))
    File.write!(Path.join(tools, "identity"), @identity_stub)
    File.write!(Path.join(bin, "docker"), @docker_stub)

    for f <- [Path.join(tools, "verify"), Path.join(tools, "identity"), Path.join(bin, "docker")],
        do: File.chmod!(f, 0o755)

    File.write!(Path.join(out, "MANIFEST.sha256"), "")
    File.write!(Path.join(out, "PROVENANCE"), "")

    for {{name, stream}, v} <- runs do
      File.write!(Path.join(fake, "#{name}.#{stream}"), if(stream == :rc, do: "#{v}", else: v))
    end

    {canon, 0} = System.cmd("realpath", ["-e", "--", out])
    canon = String.trim_trailing(canon, "\n")

    System.cmd(
      Path.join(tools, "verify"),
      [
        "--image-id",
        "sha256:" <> String.duplicate("a", 64),
        "--commit",
        String.duplicate("c", 40),
        "--manifest-sha256",
        String.duplicate("1", 64),
        "--out",
        canon
      ],
      env: [{"PATH", bin <> ":/usr/bin:/bin"}, {"FAKE_RUNS", fake}],
      stderr_to_stdout: true
    )
    |> then(fn {o, s} -> {s, o} end)
  end

  defp failure_line(output) do
    [_, names] = Regex.run(~r/^rt-verify: FAIL (.*) \(evidence in [^\n]*\)$/m, output)
    String.split(names)
  end

  @marker "SYNTHETIC_TEST_MARKER_7f3a"

  defp no_replay(output) do
    refute output =~ @marker
    refute output =~ <<0>>
    refute output =~ "BOOT_STARTED"
    refute output =~ "DIAGNOSTICS_"
  end

  test "clean exact transcript passes with fixed diagnostics only", %{tmp_dir: d} do
    {status, out} = verify(d, clean())
    assert status == 0, out
    t = byte_size(expected("TREATED"))
    u = byte_size(expected("UNTREATED"))
    assert out =~ "\nrt-verify: treated exit 0, stdout #{t} bytes, stderr 0 bytes\n"
    assert out =~ "\nrt-verify: untreated exit 0, stdout #{u} bytes, stderr 0 bytes\n"
    assert out =~ "\nrt-verify: config_control exit 5, stdout 0 bytes, stderr 0 bytes\n"

    for n <- ~w(treated untreated config_control),
        do:
          assert(out =~ "\nrt-verify: ok #{n} exit, stdout and stderr are exactly as expected\n")

    assert out =~
             "NON-QUALIFYING observation: bare artifact boot exit 0 (not part of the verdict)"

    assert out =~ ~r/^rt-verify: VERIFY_PASS: .*\(evidence in [^\n]*\)\n\z/m
    no_replay(out)
  end

  test "a synthetic marker on any compared stream fails by name and is not replayed",
       %{tmp_dir: d} do
    for name <- ~w(treated untreated config_control), stream <- [:stdout, :stderr] do
      runs = Map.update!(clean(), {name, stream}, &(&1 <> @marker <> "\n"))
      {status, out} = verify(d, runs)
      assert status == 1, out
      assert failure_line(out) == ["#{name}_#{stream}_mismatch"], out
      refute out =~ "ok #{name} exit"
      no_replay(out)
    end
  end

  test "an extra LF on any compared stream fails", %{tmp_dir: d} do
    for name <- ~w(treated untreated config_control), stream <- [:stdout, :stderr] do
      {status, out} = verify(d, Map.update!(clean(), {name, stream}, &(&1 <> "\n")))
      assert status == 1, out
      assert failure_line(out) == ["#{name}_#{stream}_mismatch"], out
      no_replay(out)
    end
  end

  test "a missing final LF fails", %{tmp_dir: d} do
    for name <- ~w(treated untreated) do
      runs = Map.update!(clean(), {name, :stdout}, &String.trim_trailing(&1, "\n"))
      {1, out} = verify(d, runs)
      assert failure_line(out) == ["#{name}_stdout_mismatch"], out
    end
  end

  test "a NUL byte on any compared stream fails and is not replayed", %{tmp_dir: d} do
    for name <- ~w(treated untreated config_control), stream <- [:stdout, :stderr] do
      {status, out} = verify(d, Map.update!(clean(), {name, stream}, &(&1 <> <<0>>)))
      assert status == 1, out
      assert failure_line(out) == ["#{name}_#{stream}_mismatch"], out
      no_replay(out)
    end

    # A NUL inside the expected text, not only at the end.
    runs =
      Map.update!(clean(), {"treated", :stdout}, &String.replace(&1, "\n", "\0\n", global: false))

    {1, out} = verify(d, runs)
    assert failure_line(out) == ["treated_stdout_mismatch"], out
    no_replay(out)
  end

  test "exit statuses are still checked", %{tmp_dir: d} do
    {1, out} = verify(d, %{clean() | {"treated", :rc} => 3})
    assert failure_line(out) == ["treated_exit_3_not_0"], out
    {1, out} = verify(d, %{clean() | {"config_control", :rc} => 0})
    assert failure_line(out) == ["config_control_exit_0_not_5"], out
  end

  test "the smoke run is status-only and neither compared nor replayed", %{tmp_dir: d} do
    runs = %{
      clean()
      | {"smoke_non_qualifying", :stdout} => @marker <> "\n\0\n",
        {"smoke_non_qualifying", :stderr} => @marker <> <<0>>,
        {"smoke_non_qualifying", :rc} => 7
    }

    {status, out} = verify(d, runs)
    assert status == 0, out

    assert out =~
             "NON-QUALIFYING observation: bare artifact boot exit 7 (not part of the verdict)"

    refute out =~ "smoke_non_qualifying exit"
    no_replay(out)
  end
end
