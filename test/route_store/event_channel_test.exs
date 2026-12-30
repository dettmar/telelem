for f <- ~w(store_lock boot_check foreground),
    do: Code.require_file("../../scripts/route-store/#{f}.ex", __DIR__)

defmodule RouteStore.EventChannelTest do
  # RouteStore.Foreground's event channel (open_events/1, write/2) and stdout sink
  # (stdout_sink/3) on real pipes of this Linux kernel. Child VMs get their descriptors as
  # artifact_entry.sh hands them over: the original stdout, a pipe, as fd 3. Each child is
  # bounded by `timeout -s KILL`.
  #
  # Shown: exact delivery, suppression of everything else the VM prints, a reader that does
  # not read, a reader that is gone, that nothing follows a failed event, and the "at_limit"
  # events (start_at_limit/4) with the last event after them (last_event/4). Not shown: the
  # artifact container or VM, docker's own pipe, and main/1 and its halt.
  use ExUnit.Case, async: true

  alias RouteStore.Foreground, as: F

  @moduletag :tmp_dir
  @moduletag timeout: 180_000

  @root Path.expand("../..", __DIR__)
  @null "/dev/null"
  @refused {:error, :stdout_unexpected}

  # Every child starts with this: the entry's modules, its channel, and a noise function
  # that prints in every ordinary way, a crash report on fd 1 and on fd 2 included. It
  # returns only after all of that was written.
  @prelude ~S"""
  for f <- ~w(store_lock boot_check foreground),
      do: Code.require_file("scripts/route-store/#{f}.ex")

  alias RouteStore.Foreground, as: F

  # The default logger handler writes a crash report to fd 1; this one also to fd 2.
  :ok = :logger.add_handler(:on_stderr, :logger_std_h, %{config: %{type: :standard_error}})

  # And this one tells this process that a report is being handled.
  defmodule Seen do
    def log(%{level: :error}, %{config: %{to: pid}}), do: send(pid, :reported)
    def log(_event, _config), do: :ok
  end

  :ok = :logger.add_handler(:seen, Seen, %{config: %{to: self()}})

  noise = fn ->
    IO.puts("NOISE-io")
    IO.puts(:stderr, "NOISE-stderr")
    :io.put_chars(:user, "NOISE-user\n")
    :erlang.display(:"NOISE-display")

    # The emulator sends a crash report to the logger proxy and does not wait for it. The
    # proxy handles one report at a time: when the second is seen, all handlers have the
    # first. filesync then returns once a handler has written what it has.
    for _ <- 1..2 do
      {pid, ref} = spawn_monitor(fn -> raise "NOISE-crash" end)
      receive do: ({:DOWN, ^ref, :process, ^pid, _} -> :ok)
      receive do: (:reported -> :ok)
    end

    :ok = :logger_std_h.filesync(:default)
    :ok = :logger_std_h.filesync(:on_stderr)
  end

  # An event whose line, newline included, is exactly `size` bytes.
  sized = fn size, tag ->
    pad = size - byte_size(JSON.encode!(%{event: tag})) - 1
    %{event: tag <> String.duplicate("x", pad)}
  end

  events = F.open_events("/proc/self/fd/3")
  """

  # Runs `sh -c script sh ARGS... timeout elixir ... -e code`; script execs "$@" itself.
  defp child(script, args, code) do
    # This VM's code paths inside the checkout (its _build), nothing else.
    pa = for p <- :code.get_path(), List.starts_with?(p, ~c"#{@root}/"), do: ["-pa", "#{p}"]
    timeout = System.find_executable("timeout") || flunk("timeout not on PATH")
    elixir = System.find_executable("elixir") || flunk("elixir not on PATH")

    command =
      [timeout, "-s", "KILL", "150", elixir] ++ List.flatten(pa) ++ ["-e", @prelude <> code]

    System.cmd("/bin/sh", ["-c", script, "sh"] ++ args ++ command,
      cd: @root,
      env: [{"ERL_AFLAGS", nil}, {"ELIXIR_ERL_OPTIONS", nil}]
    )
  end

  @sunk ~S|exec "$@" 3>&1 1>/dev/null 2>/dev/null|

  ## delivery and suppression -------------------------------------------------------------

  test "only the events reach the original stdout, each exactly once and in order" do
    code = ~S"""
    :ok = F.stdout_sink("/proc/self/fd/1", "/dev/null", events)
    noise.()
    :ok = F.write(events, [{:stdout, %{event: "ready"}}, {:stderr, "NOISE-line"}])
    noise.()
    :ok = F.write(events, [{:stdout, %{event: "stopped"}}])
    noise.()
    System.halt(0)
    """

    assert child(@sunk, [], code) == {~s({"event":"ready"}\n{"event":"stopped"}\n), 0}
  end

  # The same noise on fds that are not sunk: fd 1 on the pipe, fd 2 on a file. So in the test
  # above, either fd left on the pipe would add to the two events, a crash report included.
  test "control: with fd 1 left on the pipe the same output arrives, and the sink refuses", %{
    tmp_dir: d
  } do
    code = ~S"""
    {:error, :stdout_unexpected} = F.stdout_sink("/proc/self/fd/1", "/dev/null", events)
    noise.()
    System.halt(0)
    """

    file = Path.join(d, "stderr")
    assert {out, 0} = child(~S|err=$1; shift; exec "$@" 3>&1 2>"$err"|, [file], code)
    err = File.read!(file)
    for n <- ~w(io user display crash), do: assert(out =~ "NOISE-" <> n, n)
    for n <- ~w(stderr crash), do: assert(err =~ "NOISE-" <> n, n)
  end

  ## nothing follows a failed event -------------------------------------------------------

  test "a line of exactly PIPE_BUF arrives; one byte more, or no JSON, ends the channel" do
    code = ~S"""
    4096 = F.max_line()
    :ok = F.write(events, [{:stdout, sized.(4096, "a")}])
    :error = F.write(events, [{:stdout, sized.(4097, "b")}, {:stdout, %{event: "same-call"}}])
    :error = F.write(events, [{:stdout, %{event: "later-call"}}])

    other = F.open_events("/proc/self/fd/3")
    :error = F.write(other, [{:stdout, %{event: {:not, :json}}}])
    :error = F.write(other, [{:stdout, %{event: "later-call"}}])
    System.halt(0)
    """

    assert {out, 0} = child(@sunk, [], code)
    assert byte_size(out) == 4096
    assert out =~ ~r/\A\{"event":"ax+"\}\n\z/
  end

  # For the next two tests: the pipe on fd 3 and this VM's descriptors on it.
  @pipe_fds ~S"""
  {:ok, pipe} = File.read_link("/proc/self/fd/3")

  pipe_fds = fn ->
    for n <- File.ls!("/proc/self/fd"),
        File.read_link("/proc/self/fd/" <> n) == {:ok, pipe},
        do: String.to_integer(n)
  end
  """

  ## backpressure: a live reader that does not read ----------------------------------------

  # The child is the FIFO's only reader (fd 4) and reads only when told to. After it ended,
  # whatever is still in the FIFO goes to a file.
  @unread ~S"""
  fifo=$1 rest=$2; shift 2
  /usr/bin/mkfifo "$fifo" || exit 9
  exec 4<>"$fifo"
  "$@" 3>"$fifo"
  status=$?
  exec 5<"$fifo" 4>&-
  /bin/cat <&5 >"$rest"
  exit "$status"
  """

  test "a full pipe holds the write back; it reports :ok only once its line is in", %{
    tmp_dir: d
  } do
    code = ~S"""
    me = self()
    event = sized.(4096, "held-")

    # Full: page-sized writes by dd until the kernel refuses the next one (EAGAIN).
    {said, 1} =
      System.cmd(
        "dd",
        ["if=/dev/zero", "of=#{pipe}", "bs=4096", "oflag=nonblock", "conv=nocreat,notrunc"],
        env: [{"LC_ALL", "C"}],
        stderr_to_stdout: true
      )

    true = said =~ "Resource temporarily unavailable"
    [_, pages] = Regex.run(~r/^(\d+)\+0 records out$/m, said)
    full = String.to_integer(pages) * 4096
    true = full > 0

    # One process opens the channel and writes one line. The handle is a raw file, which
    # only its owner can use: a write to its descriptor is this process inside F.write/2.
    spawn_link(fn ->
      before = pipe_fds.()
      events = F.open_events("/proc/self/fd/3")
      [fd] = pipe_fds.() -- before
      {:file_descriptor, :prim_file, %{owner: owner}} = events
      true = owner == self()
      send(me, {:opened, fd})
      send(me, {:written, F.write(events, [{:stdout, event}])})
    end)

    fd = receive do: ({:opened, fd} -> fd)

    # The Linux numbers of write and writev.
    writes =
      case List.to_string(:erlang.system_info(:system_architecture)) do
        "x86_64" <> _ -> ["1", "20"]
        "aarch64" <> _ -> ["64", "66"]
      end

    # Pending: the kernel shows a thread of this VM asleep in a write to that descriptor
    # (proc(5), /proc/PID/task/TID/syscall: number, then arguments; "running" if not asleep).
    arg = "0x" <> String.downcase(Integer.to_string(fd, 16))

    pending = fn ->
      Enum.any?(File.ls!("/proc/self/task"), fn tid ->
        with {:ok, call} <- File.read("/proc/self/task/#{tid}/syscall"),
             [nr, ^arg | _] <- String.split(call) do
          nr in writes
        else
          _ -> false
        end
      end)
    end

    wait = fn wait, n ->
      cond do
        pending.() -> :ok
        n > 0 -> Process.sleep(20) && wait.(wait, n - 1)
      end
    end

    :ok = wait.(wait, 2_000)

    :not_returned =
      receive do
        {:written, result} -> result
      after
        0 -> :not_returned
      end

    IO.puts("pending")

    {:ok, reader} = :file.open("/proc/self/fd/4", [:raw, :binary, :read])

    read = fn read, left, acc ->
      if left == 0 do
        acc
      else
        {:ok, bytes} = :file.read(reader, left)
        read.(read, left - byte_size(bytes), acc <> bytes)
      end
    end

    # Room for exactly the held line, which then completes.
    first = read.(read, 4096, "")
    :ok = receive do: ({:written, result} -> result)
    rest = read.(read, full, "")

    # dd's zeros, then the line, whole.
    true = first <> rest == :binary.copy(<<0>>, full) <> JSON.encode!(event) <> "\n"
    IO.puts("delivered")
    System.halt(0)
    """

    rest = Path.join(d, "rest")
    got = child(@unread, [Path.join(d, "fifo"), rest], @pipe_fds <> code)
    assert got == {"pending\ndelivered\n", 0}
    # The line was read above, exactly once.
    assert File.read!(rest) == ""
  end

  ## after "ready": at_limit, and the last event --------------------------------------------

  # `taken` returns once an at_limit event has what was refused, and so is being written.
  @counts ~S"""
  alias Telelem.Serve.AtLimit
  counts = AtLimit.new()
  refuse = fn limit, n -> for _ <- 1..n, do: AtLimit.count(counts, limit) end
  taken = fn taken -> if :atomics.get(counts, 1) > 0, do: Process.sleep(5) && taken.(taken) end
  stopped = [{:stdout, %{event: "stopped", reason: "sigterm", store: "closed"}}]
  """
  @stopped ~s({"reason":"sigterm","store":"closed","event":"stopped"})

  test "at_limit: one soon after the first refusal, and no other within a minute, not at a stop either" do
    code = ~S"""
    at_limit = F.start_at_limit("/proc/self/fd/3", counts, 60_000, 10)
    refuse.(:memory, 1)
    taken.(taken)
    refuse.(:slots, 3)
    # Many looks later.
    Process.sleep(300)
    3 = :atomics.get(counts, 3)
    :ok = F.last_event(at_limit, "/proc/self/fd/3", stopped, 10_000)
    System.halt(0)
    """

    assert {out, 0} = child(@sunk, [], @counts <> code)
    assert [first, @stopped] = String.split(out, "\n", trim: true)
    refused = %{"memory" => 1, "large_bodies" => 0, "slots" => 0}

    assert JSON.decode!(first) ==
             %{"event" => "at_limit", "refused" => refused, "refused_total" => refused}
  end

  test "at_limit: during a long flood never more often than allowed, and nothing without refusals" do
    code = ~S"""
    at_limit = F.start_at_limit("/proc/self/fd/3", counts, 200, 5)
    Process.sleep(300)
    start = System.monotonic_time(:millisecond)

    flood = fn flood, n ->
      if System.monotonic_time(:millisecond) - start < 1_500 do
        refuse.(:memory, 100)
        Process.sleep(1)
        flood.(flood, n + 100)
      else
        n
      end
    end

    n = flood.(flood, 0)
    took = System.monotonic_time(:millisecond) - start
    last = [{:stdout, %{event: "stopped", n: n, took: took}}]
    :ok = F.last_event(at_limit, "/proc/self/fd/3", last, 10_000)
    System.halt(0)
    """

    assert {out, 0} = child(@sunk, [], @counts <> code)
    lines = for line <- String.split(out, "\n", trim: true), do: JSON.decode!(line)
    # By the event, not by its place: an at_limit that is being written may follow the last one.
    {events, last} = Enum.split_with(lines, &(&1["event"] == "at_limit"))
    assert [%{"event" => "stopped", "n" => n, "took" => took}] = last
    # The first at once, then one each 200 ms.
    assert length(events) in 2..(div(took, 200) + 2)
    assert Enum.all?(events, &(&1["refused"]["memory"] > 0))
    sum = events |> Enum.map(& &1["refused"]["memory"]) |> Enum.sum()
    assert List.last(events)["refused_total"]["memory"] == sum
    assert sum <= n
  end

  # Over hours these events can fill a pipe that nobody reads. An at_limit then waits for room;
  # the last event has its own chance, for as long as the runner's stop budget allows.
  test "a pipe with room for the last event but not for the at_limit that waits: it is written, exit 0",
       %{tmp_dir: d} do
    assert {{"ok\n", 0}, @stopped <> "\n"} = nearly_full(d, 64, "10_000")
  end

  test "a full pipe: the runner gives the last event up in time, and the VM ends with exit 1",
       %{tmp_dir: d} do
    assert {{"error\n", 1}, ""} = nearly_full(d, 0, "F.last_event_ms()")
  end

  # The child fills the pipe but for `free` bytes, has an at_limit wait for room, and then
  # writes the last event. Its output and exit status, and the events left in the pipe.
  defp nearly_full(d, free, wait_ms) do
    code = """
    free = #{free}
    wait_ms = #{wait_ms}
    """

    code =
      code <>
        ~S"""
        dd = fn args ->
          args = ["if=/dev/zero", "of=#{pipe}", "oflag=nonblock", "conv=nocreat,notrunc" | args]
          System.cmd("dd", args, env: [{"LC_ALL", "C"}], stderr_to_stdout: true)
        end

        {said, 1} = dd.(["bs=4096"])
        [_, pages] = Regex.run(~r/^(\d+)\+0 records out$/m, said)
        full = String.to_integer(pages) * 4096

        # Again from empty, with a last page that has room.
        if free > 0 do
          {:ok, reader} = :file.open("/proc/self/fd/4", [:raw, :binary, :read])
          empty = fn empty, n ->
            if n > 0 do
              {:ok, bytes} = :file.read(reader, n)
              empty.(empty, n - byte_size(bytes))
            end
          end

          empty.(empty, full)
          {_, 0} = dd.(["bs=4096", "count=#{div(full, 4096) - 1}"])
          {_, 0} = dd.(["bs=#{4096 - free}", "count=1"])
        end

        at_limit = F.start_at_limit("/proc/self/fd/3", counts, 1, 1)
        refuse.(:memory, 1)
        taken.(taken)
        Process.sleep(200)
        {us, written} = :timer.tc(fn -> F.last_event(at_limit, "/proc/self/fd/3", stopped, wait_ms) end)
        # Late only by what a busy machine adds.
        true = us < (wait_ms + 2_000) * 1_000
        IO.puts(written)
        System.halt(F.exit_status(0, written))
        """

    rest = Path.join(d, "rest")
    got = child(@unread, [Path.join(d, "fifo"), rest], @pipe_fds <> @counts <> code)
    {got, rest |> File.read!() |> String.trim_leading(<<0>>)}
  end

  ## a reader that is gone -----------------------------------------------------------------

  # The pipe's only reader closes it. The exit status is the writer's (the child's).
  @gone ~S"""
  out=$1 status=$2; shift 2
  { "$@" 3>&1 >"$out"; echo "$?" >"$status"; } | { exec <&-; }
  read -r writer <"$status" && exit "$writer"
  exit 9
  """

  test "a broken pipe: ready is not published, everything is torn down, the channel is closed", %{
    tmp_dir: d
  } do
    code = ~S"""
    # Broken, by the kernel's answer to another handle. Bytes sent before that stay unread.
    {:ok, probe} = :file.open("/proc/self/fd/3", [:raw, :binary, :append])

    broken = fn broken, sent ->
      case :file.write(probe, "x") do
        {:error, :epipe} -> sent
        :ok when sent < 400 -> Process.sleep(50) && broken.(broken, sent + 1)
      end
    end

    sent = broken.(broken, 0)
    :ok = :file.close(probe)
    [_channel] = pipe_fds.() -- [3]
    me = self()

    io = %{
      pending_down: fn _ref, _pid -> false end,
      alive: fn _pid -> true end,
      comp_lost: fn _comp -> false end,
      pending_stop: fn -> nil end,
      comp_stop: fn _comp -> send(me, :comp_stopped) && :ok end,
      store_stop: fn ^me -> send(me, :store_stopped) && :ok end,
      write: &F.write(events, &1)
    }

    comp = struct(RouteStore.Foreground.Composition, monitors: %{})
    ctx = %{ready: %{event: "ready"}, pid: me, ref: make_ref(), comp: comp}

    {:exit, 1, [{:stdout, %{event: "error", reason: "internal"}}, _] = out} = F.publish(ctx, io)
    receive do: (:comp_stopped -> :ok)
    receive do: (:store_stopped -> :ok)

    # The channel's descriptor is closed: only fd 3 itself is left on the pipe.
    [3] = pipe_fds.()

    # With a reader again, an open handle would deliver. The terminal event still fails, the
    # status stands, and nothing but this test's own bytes is in the pipe.
    {:ok, reader} = :file.open("/proc/self/fd/3", [:raw, :binary, :read])
    :error = io.write.(out)
    1 = F.exit_status(1, :error)
    {:ok, probe} = :file.open("/proc/self/fd/3", [:raw, :binary, :append])
    :ok = :file.write(probe, "end")
    want = String.duplicate("x", sent) <> "end"
    {:ok, ^want} = :file.read(reader, byte_size(want))
    IO.puts("torn down")
    System.halt(0)
    """

    out = Path.join(d, "out")
    assert child(@gone, [out, Path.join(d, "status")], @pipe_fds <> code) == {"", 0}
    assert File.read!(out) == "torn down\n"
  end

  ## what is accepted as the channel --------------------------------------------------------

  test "open_events: only a pipe, by the open file itself; nothing is written to others", %{
    tmp_dir: d
  } do
    file = Path.join(d, "file")
    File.write!(file, "keep")

    for path <- [file, d, @null, "/dev/zero", "/proc/self/fd/999999"] do
      assert F.open_events(path) == nil, path
    end

    assert File.read!(file) == "keep"
    assert F.write(nil, [{:stdout, %{event: "ready"}}]) == :error
  end

  test "stdout_sink: fd 1 on the null device and an open channel, else one fixed refusal", %{
    tmp_dir: d
  } do
    file = Path.join(d, "file")
    File.write!(file, "")
    assert F.stdout_sink(@null, @null, :open_channel) == :ok
    assert F.stdout_sink(@null, @null, nil) == @refused

    for fd1 <- ["/dev/zero", file, Path.join(d, "missing")] do
      assert F.stdout_sink(fd1, @null, :open_channel) == @refused, fd1
    end
  end

  # Static: main/1 and real_io/4 run only in the artifact VM.
  test "the channel is opened by the runner, for at_limit and for the last event; nothing else writes to stdout" do
    src = File.read!(Path.join(@root, "scripts/route-store/foreground.ex"))
    code = Regex.replace(~r/^\s*#.*\n/m, src, "")

    assert code =~ ~s|@events_path "/proc/self/fd/3"|
    assert length(String.split(code, "open_events(@events_path)")) == 2
    # The other two, only after "ready" was published.
    assert length(String.split(code, "@events_path")) == 5

    assert code =~
             ":published -> loop(ctx, io, start_at_limit(@events_path, ctx.comp.http.at_limit))"

    assert code =~ "status |> exit_status(last_event(at_limit, @events_path, out)) |> halt()"
    assert code =~ "@at_limit_every_ms 60_000\n"
    assert length(String.split(code, ":file.open(")) == 2
    assert code =~ ":file.open(path, [:raw, :binary, :append])"
    assert length(String.split(code, ":file.write(")) == 2
    refute code =~ "Port."
    refute code =~ "delayed_write"
    # The one IO call is the fixed stderr line.
    assert Regex.scan(~r/\bIO\.\w+\([^,)]*/, code) == [["IO.puts(:stderr"]]
  end
end
