for f <- ~w(store_lock boot_check foreground),
    do: Code.require_file("../../scripts/route-store/#{f}.ex", __DIR__)

defmodule RouteStore.StderrSinkTest do
  # RouteStore.Foreground.stderr_sink/2 (step 7) on real file system objects and real
  # open descriptors of this Linux kernel: the null device passes by its stat (char
  # device 1:3, same node as /dev/null), anything else refuses with the one fixed code.
  # Child BEAMs show the production path (/proc/self/fd/2) on a VM whose actual fd 2 is
  # /dev/null, a regular file or another character device. Synthetic inputs only: no
  # artifact, container, socket, listener or key material.
  use ExUnit.Case, async: true

  alias RouteStore.Foreground, as: F

  @moduletag :tmp_dir

  @null "/dev/null"
  @refused {:error, :stderr_unexpected}

  test "the null device itself passes; another character device, by stat, does not" do
    assert F.stderr_sink(@null, @null) == :ok
    # /dev/zero is a character device too (1:5): the device number decides, not the type.
    assert F.stderr_sink("/dev/zero", @null) == @refused
    assert F.stderr_sink("/dev/zero", "/dev/zero") == @refused
  end

  test "a regular file, a directory or a missing path refuses; nothing is created", %{
    tmp_dir: d
  } do
    file = Path.join(d, "stderr")
    File.write!(file, "")
    missing = Path.join(d, "missing")

    for p <- [file, d, missing, "/proc/self/fd/999999"] do
      assert F.stderr_sink(p, @null) == @refused, p
    end

    assert File.read!(file) == ""
    refute File.exists?(missing)
  end

  test "the reference is lstat'ed: a symlink named as /dev/null refuses", %{tmp_dir: d} do
    link = Path.join(d, "null")
    File.ln_s!(@null, link)
    assert F.stderr_sink(@null, link) == @refused
    # The descriptor side is followed (that is how /proc/self/fd/N works).
    assert F.stderr_sink(link, @null) == :ok
  end

  test "result is exactly :ok or the fixed refusal; no path or value in it", %{tmp_dir: d} do
    for p <- [Path.join(d, "x"), d, "/dev/zero"] do
      r = F.stderr_sink(p, @null)
      assert r == @refused
      refute inspect(r) =~ d
    end
  end

  # The /proc/self/fd entries of this VM whose open file is `path` (a test oracle only:
  # the check under test never compares names).
  defp fds_naming(path) do
    for n <- File.ls!("/proc/self/fd"),
        File.read_link("/proc/self/fd/" <> n) == {:ok, path},
        do: "/proc/self/fd/" <> n
  end

  test "this VM's own open descriptors: stat follows /proc/self/fd/N to the open file", %{
    tmp_dir: d
  } do
    {:ok, null} = :file.open(@null, [:write, :raw])
    file = Path.join(d, "open-file")
    {:ok, reg} = :file.open(file, [:write, :raw])

    try do
      assert [_ | _] = null_fds = fds_naming(@null)
      for fd <- null_fds, do: assert(F.stderr_sink(fd, @null) == :ok, fd)

      assert [fd] = fds_naming(file)
      assert F.stderr_sink(fd, @null) == @refused

      # The file deleted while open: the descriptor still names a regular file.
      File.rm!(file)
      assert F.stderr_sink(fd, @null) == @refused
    after
      :file.close(null)
      :file.close(reg)
    end
  end

  ## child BEAMs: the production path /proc/self/fd/2 on a VM's real fd 2 ---------------

  @root Path.expand("../..", __DIR__)

  # Run a fresh non-distributed elixir VM with its fd 2 opened on `target` (sh
  # redirection, then exec: the VM inherits that descriptor as fd 2). It loads the same
  # sources and prints stderr_sink/2's result on the production paths.
  defp child_result(target) do
    elixir = System.find_executable("elixir")
    # This VM's code paths inside the checkout (its _build), nothing else.
    pa = for p <- :code.get_path(), List.starts_with?(p, ~c"#{@root}/"), do: ["-pa", "#{p}"]

    code = ~S"""
    for f <- ~w(store_lock boot_check foreground),
        do: Code.require_file("scripts/route-store/#{f}.ex")

    IO.write(inspect(RouteStore.Foreground.stderr_sink("/proc/self/fd/2", "/dev/null")))
    """

    {out, 0} =
      System.cmd(
        "/bin/sh",
        ["-c", ~S|t=$1; shift; exec "$@" 2>"$t"|, "sh", target, elixir] ++
          List.flatten(pa) ++ ["-e", code],
        cd: @root,
        env: [{"ERL_AFLAGS", nil}, {"ELIXIR_ERL_OPTIONS", nil}]
      )

    out
  end

  @tag timeout: 180_000
  test "child VMs: fd 2 on /dev/null passes; on a file or /dev/zero refuses", %{tmp_dir: d} do
    file = Path.join(d, "child-stderr")

    results =
      [@null, file, "/dev/zero"]
      |> Task.async_stream(&{&1, child_result(&1)}, timeout: 170_000, ordered: true)
      |> Enum.map(fn {:ok, r} -> r end)

    assert results == [
             {@null, ":ok"},
             {file, "{:error, :stderr_unexpected}"},
             {"/dev/zero", "{:error, :stderr_unexpected}"}
           ]
  end
end
