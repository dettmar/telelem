defmodule Telelem.Serve.SizingTest do
  @moduledoc """
  `Telelem.Serve.Sizing`: what it reads, from made-up files, and what follows from that.

      scripts/mix test test/telelem/serve/sizing_test.exs --seed 0
  """
  use ExUnit.Case, async: true
  use ExUnitProperties

  alias Telelem.Receipts.Producer
  alias Telelem.Serve.Sizing
  alias Telelem.Test.Serve.Box
  alias Telelem.Wire.BodyBudget

  @kib 1_024
  @mib 1_048_576
  @gib 1_024 * @mib

  # ── the limits ──────────────────────────────────────────────────────────

  test "the table in the documentation of what common boxes get" do
    for {mib, files, slots, set_by, large_mib, max_body} <- [
          {256, 65_536, 10, :memory, 1, 2_066_932},
          {512, 65_536, 139, :memory, 26, 16 * @mib},
          {1_024, 65_536, 397, :memory, 74, 16 * @mib},
          {2_048, 65_536, 913, :memory, 171, 16 * @mib},
          {4_096, 65_536, 1_944, :memory, 364, 16 * @mib},
          {6_144, 65_536, 2_976, :memory, 558, 16 * @mib},
          {65_536, 65_536, 20_124, :open_files, 6_167, 16 * @mib},
          # Docker's usual soft limit, if nobody raises it.
          {6_144, 1_024, 274, :open_files, 558, 16 * @mib}
        ] do
      assert {:ok, s} = Sizing.derive(Box.box(memory: mib * @mib, open_files: files))
      assert {mib, s.slots, s.slots_set_by} == {mib, slots, set_by}
      assert {mib, div(s.large, @mib), s.max_body} == {mib, large_mib, max_body}
    end
  end

  property "whatever the box: everything fits into it, and one slot more would not" do
    check all(
            memory <- integer((100 * @mib)..(256 * @gib)),
            private <- integer(0..(400 * @mib)),
            others <- integer(0..@gib),
            files <- integer(1..65_536)
          ) do
      box = Box.box(memory: memory, private: private, others: others, open_files: files)

      case Sizing.derive(box) do
        {:ok, s} ->
          assert s.base == max(private + 32 * @mib, 200 * @mib)
          assert s.base + s.requests <= memory * 0.85
          assert s.slots * s.stream <= s.requests
          assert Sizing.files(s.slots) <= files

          # Exactly as many as fit, and the event says which of the two it was.
          more = s.slots + 1
          memory? = more * s.stream > s.requests
          assert memory? or Sizing.files(more) > files
          if s.slots_set_by == :memory, do: assert(memory?), else: assert(not memory?)

          assert s.slots >= Sizing.min_slots()
          assert rem(s.connections, Sizing.groups()) == 0
          assert s.connections in (2 * s.slots + 64)..(2 * s.slots + 67)

          # The largest body fits, on its own and beside half of the other requests.
          assert s.max_body > BodyBudget.free_bytes() and s.max_body <= s.large
          assert 2 * BodyBudget.body_cost(s.max_body) <= s.requests
          assert s.stream + BodyBudget.body_cost(s.max_body) <= s.requests

          # Every component accepts what it gets.
          limits = %{max_pending: s.pending, max_retained: s.retained, max_event_bytes: 512}
          assert Producer.within_ceilings?(limits)
          assert s.kept in 16..16_384

        {:error, :memory_too_small, needed} ->
          # A limit that would do, of which others use the same as now.
          assert needed > memory + others
          enough = Box.box(memory: needed - others, private: private)
          assert {:ok, %{slots: 8}} = Sizing.derive(enough)
          less = %{enough | memory: enough.memory - 2}
          assert {:error, :memory_too_small, _} = Sizing.derive(less)

        {:error, :open_files_too_few, needed} ->
          assert needed > files
          assert {:ok, %{slots: 8}} = Sizing.derive(%{box | open_files: needed})
          assert {:error, _, _} = Sizing.derive(%{box | open_files: needed - 1})
      end
    end
  end

  test "an operator's own number of streams: lower and higher, with the same memory for all" do
    box = Box.box(memory: @gib)
    {:ok, own} = Sizing.derive(box)
    assert {own.slots, own.slots_set_by} == {397, :memory}
    assert Sizing.derive(box, nil) == {:ok, own}

    for {n, stream_kib, connections, kept, pending} <- [
          {1, 1_728, 68, 16, 1_024},
          {40, 1_728, 144, 16, 1_024},
          {397, 1_728, 860, 99, 1_024},
          {398, 1_724, 860, 99, 1_024},
          {1_000, 686, 2_064, 250, 2_000},
          {20_000, 34, 40_064, 5_000, 40_000}
        ] do
      {:ok, s} = Sizing.derive(box, n)
      assert {n, s.slots, s.slots_set_by} == {n, n, :max_streams}
      assert {n, div(s.stream, @kib)} == {n, stream_kib}
      assert {n, s.connections, s.kept, s.pending} == {n, connections, kept, pending}
      # What all requests may have together does not change, nor what bodies may have of it.
      assert n * s.stream <= s.requests

      for key <- [:requests, :base, :large, :max_body],
          do: assert({n, key, Map.fetch!(s, key)} == {n, key, Map.fetch!(own, key)})

      assert %{slots: ^n, slots_set_by: :max_streams} = Sizing.to_map(s)
    end
  end

  test "an operator's own number does not get around a box that is too small" do
    small = Box.box(memory: 200 * @mib)
    assert {:error, :memory_too_small, _} = refusal = Sizing.derive(small)
    for n <- [1, 8, 1_000], do: assert(Sizing.derive(small, n) == refusal)

    # Exactly the files that this number needs.
    for n <- [1, 8, 274, 1_000] do
      files = Sizing.files(n)
      assert {:ok, %{slots: ^n}} = Sizing.derive(Box.box(open_files: files), n)

      assert Sizing.derive(Box.box(open_files: files - 1), n) ==
               {:error, :open_files_too_few, files}
    end

    for bad <- [0, -1, 1.0, "8"],
        do: assert_raise(FunctionClauseError, fn -> Sizing.derive(Box.box(), bad) end)
  end

  test "the number of CPUs is reported and limits nothing" do
    [one, many] =
      for cpus <- [1, 64] do
        {:ok, s} = Sizing.derive(Box.box(memory: 6 * @gib, cpus: cpus))
        s
      end

    assert one == %{many | cpus: 1}
    assert Sizing.to_map(many).cpus == 64
  end

  test "a body's cost: none up to 16 KiB, then 4.5 for each byte, and back" do
    for {bytes, cost} <- [{0, 0}, {1, 0}, {16_384, 0}, {16_385, 5}, {16_386, 9}],
        do: assert({bytes, BodyBudget.body_cost(bytes)} == {bytes, cost})

    for cost <- [0, 1, 4, 5, 9, 1_000_003] do
      n = BodyBudget.largest_body(cost)
      assert BodyBudget.body_cost(n) <= cost and BodyBudget.body_cost(n + 1) > cost
    end
  end

  test "to_map: what the ready event says, in JSON, with no field left out by mistake" do
    {:ok, s} = Sizing.derive(Box.box())

    assert s |> Sizing.to_map() |> JSON.encode!() |> JSON.decode!() == %{
             "limit_kib" => 524_288,
             "others_kib" => 0,
             "memory_kib" => 524_288,
             "memory_from" => "cgroup",
             "in_use_kib" => 0,
             "base_kib" => 204_800,
             "requests_kib" => 240_844,
             "stream_kib" => 1_728,
             "cpus" => 1,
             "open_files" => 65_536,
             "slots" => 139,
             "slots_set_by" => "memory",
             "connections" => 344,
             "kept_upstream" => 34,
             "large_bodies_kib" => 26_776,
             "max_body_bytes" => 16_777_216
           }

    {:ok, s} = Sizing.derive(Box.box(memory_from: :machine))
    assert %{limit_kib: nil, others_kib: 0, memory_kib: 524_288} = Sizing.to_map(s)
  end

  test "a little used by others shows as such, apart from the limit, and can cost a slot" do
    # As in a real container of 512 MiB: 8 KiB. Then the last of the 139 slots' spare memory.
    for {others, slots} <- [{0, 139}, {8, 139}, {764, 139}, {772, 138}, {4_096, 137}] do
      box = Box.box(memory: (524_288 - others) * @kib, others: others * @kib)
      {:ok, s} = Sizing.derive(box)
      map = Sizing.to_map(s)
      assert {others, map.slots} == {others, slots}
      assert {map.limit_kib, map.others_kib} == {524_288, others}
      assert map.memory_kib == 524_288 - others
    end
  end

  property "the slots follow from what the ready event says, to the KiB" do
    check all(
            memory <- integer((400 * @kib)..(64 * @mib)),
            private <- integer(0..(300 * @kib)),
            others <- integer(0..@mib)
          ) do
      box = [memory: memory * @kib, private: private * @kib, others: others * @kib]

      with {:ok, %{slots_set_by: :memory} = s} <- Sizing.derive(Box.box(box)) do
        map = Sizing.to_map(s)
        # The same as in integration/sdk/run, from the reported figures alone.
        requests = div(map.memory_kib * @kib * 85, 100) - map.base_kib * @kib
        assert map.slots == div(requests, map.stream_kib * @kib)
        assert map.requests_kib == div(requests, @kib)
        assert map.limit_kib == map.memory_kib + map.others_kib
      end
    end
  end

  # ── the box ─────────────────────────────────────────────────────────────

  @base %{
    "/proc/meminfo" =>
      "MemTotal:       16000000 kB\nMemFree:         1000000 kB\nMemAvailable:    8000000 kB\n",
    "/proc/self/status" => "Name:\tbeam.smp\nVmRSS:\t  200000 kB\nRssAnon:\t  140000 kB\n",
    "/proc/self/cgroup" => "0::/\n",
    "/proc/self/limits" =>
      "Limit                     Soft Limit           Hard Limit           Units     \n" <>
        "Max processes             1000                 1000                 processes \n" <>
        "Max open files            1024                 524288               files     \n"
  }

  # Reads made-up files; one that is an error tuple gives that error.
  defp read(files) do
    files = Map.merge(@base, Map.new(files))

    Sizing.read(fn path ->
      case Map.get(files, path, {:error, :enoent}) do
        text when is_binary(text) -> {:ok, text}
        error -> error
      end
    end)
  end

  defp memory(files) do
    {:ok, box} = read(files)
    {box.memory, box.memory_from}
  end

  # Mebibytes, for the made-up cgroups below. This process has 150: 125 private and 25 shared.
  @own 150
  @rollup "Pss:  160000 kB\nPss_Anon:  #{125 * @kib} kB\nPss_Shmem:  #{25 * @kib} kB\n"
  @machine {8_000_000 * @kib + @own * @mib, :machine}

  # The files of a cgroup in version 2. `used` is all that is charged to it, cache included.
  defp v2(dir, over) do
    c = Map.merge(%{max: nil, high: nil, used: @own, alone: false, below: 0}, Map.new(over))
    bytes = fn n -> if n, do: "#{n * @mib}\n", else: "max\n" end
    # This VM can itself be PID 1.
    pids = if c.alone, do: "#{System.pid()}\n", else: "#{System.pid()}\n88#{System.pid()}\n"

    %{
      (dir <> "memory.max") => bytes.(c.max),
      (dir <> "memory.high") => bytes.(c.high),
      (dir <> "memory.current") => bytes.(c.used),
      (dir <> "memory.stat") => stat(c, "", "file_dirty", "file_writeback"),
      (dir <> "cgroup.procs") => pids,
      (dir <> "cgroup.stat") => "nr_descendants #{c.below}\nnr_dying_descendants 3\n"
    }
  end

  # The same in version 1, whose own figures leave out the cgroups below.
  defp v1(dir, over) do
    c = Map.merge(%{max: nil, used: @own}, Map.new(over))
    limit = if c.max, do: c.max * @mib, else: 9_223_372_036_854_771_712
    wrong = "inactive_file 1\nactive_file 1\ndirty 1\nwriteback 1\nshmem 1\n"
    text = wrong <> "hierarchical_memory_limit #{limit}\n"

    %{
      (dir <> "memory.usage_in_bytes") => "#{c.used * @mib}\n",
      (dir <> "memory.stat") => text <> stat(c, "total_", "dirty", "writeback")
    }
  end

  defp stat(c, prefix, dirty, writeback) do
    names = [
      inactive: "inactive_file",
      active: "active_file",
      dirty: dirty,
      writeback: writeback,
      shared: "shmem"
    ]

    Enum.map_join(names, fn {k, name} -> "#{prefix}#{name} #{Map.get(c, k, 0) * @mib}\n" end)
  end

  # What this process can have, in MiB, and how much of it others use, for these files.
  defp mib(files) do
    files = Enum.reduce(files, %{"/proc/self/smaps_rollup" => @rollup}, &Map.merge(&2, &1))
    {:ok, box} = read(files)
    assert {0, 0} = {rem(box.memory, @mib), rem(box.others, @mib)}
    {div(box.memory, @mib), box.memory_from, div(box.others, @mib)}
  end

  @top "/sys/fs/cgroup/"

  test "without a cgroup limit: what the machine has available and what this process has" do
    assert {:ok, box} = read(%{"/proc/self/smaps_rollup" => @rollup})
    assert {box.memory, box.memory_from} == @machine
    assert {box.in_use, box.others} == {@own * @mib, 0}
    assert box.open_files == 1_024
    assert box.cpus == :erlang.system_info(:schedulers_online)

    own = %{"/proc/self/smaps_rollup" => @rollup}
    assert memory(Map.merge(own, v2(@top, []))) == @machine
    assert memory(Map.merge(own, %{"/proc/self/cgroup" => {:error, :enoent}})) == @machine

    # Without smaps_rollup, or an old one without the parts, its private memory.
    for old <- [%{}, %{"/proc/self/smaps_rollup" => "Pss:  160000 kB\n"}],
        do: assert(memory(old) == {8_140_000 * @kib, :machine})
  end

  test "a cgroup that others use: only what they leave, in both versions" do
    path = %{"/proc/self/cgroup" => "4:memory:/\n"}

    # The case of the review: 512 MiB, of which others use 300.
    shared = [max: 512, used: 300 + @own]
    assert mib([v2(@top, shared)]) == {212, :cgroup, 300}
    assert mib([path, v1("/sys/fs/cgroup/memory/", shared)]) == {212, :cgroup, 300}

    # That is too small. The refusal says which limit would do, with the 300 in it.
    files = Map.merge(v2(@top, shared), %{"/proc/self/smaps_rollup" => @rollup})
    {:ok, box} = read(files)
    assert {:error, :memory_too_small, needed} = Sizing.derive(box)
    assert_in_delta needed / @mib, 300 + 251.2, 0.1
    {:ok, box} = files |> Map.put(@top <> "memory.max", "#{needed}\n") |> read()
    assert {:ok, %{slots: 8}} = Sizing.derive(box)

    # With twice the limit: 85 % of 724 MiB less 200, and not of 1,024.
    {:ok, box} = read(Map.merge(files, v2(@top, max: 1_024, used: 300 + @own)))
    assert {:ok, %{slots: 246, others: others}} = Sizing.derive(box)
    assert others == 300 * @mib

    # Others can have more than all of it (memory.high does not stop them).
    assert mib([v2(@top, high: 200, used: 300 + @own)]) == {-100, :cgroup, 300}
  end

  test "file cache that can be dropped is free, in both versions; dirty cache and tmpfs are not" do
    path = %{"/proc/self/cgroup" => "4:memory:/\n"}

    for {used, stat, others} <- [
          {500, [inactive: 200, active: 150], 0},
          {500, [inactive: 200], 150},
          {500, [inactive: 200, active: 150, dirty: 40, writeback: 10], 50},
          # Files in a tmpfs count as shared memory, which is in neither of the two.
          {500, [inactive: 200, shared: 175], 150},
          # The figures are not of one moment.
          {100, [inactive: 150], 0},
          {@own, [dirty: 40], 0}
        ] do
      over = [max: 1_024, used: used] ++ stat
      want = {1_024 - others, :cgroup, others}
      assert {stat, mib([v2(@top, over)])} == {stat, want}
      assert {stat, mib([path, v1("/sys/fs/cgroup/memory/", over)])} == {stat, want}
    end
  end

  test "a lower MemAvailable of the machine wins over the room in the cgroup" do
    low = %{"/proc/meminfo" => "MemTotal: 16000000 kB\nMemAvailable:    #{400 * @kib} kB\n"}
    # What this process has is not in MemAvailable, and must not be subtracted again.
    assert mib([low, v2(@top, max: 512)]) == {512, :cgroup, 0}
    assert mib([low, v2(@top, max: 600)]) == {550, :machine, 0}
    assert mib([low, v2(@top, max: 600, used: @own + 100)]) == {500, :cgroup, 100}
    # A limit far above what is free, as an operator can give.
    assert mib([low, v2(@top, max: 65_536)]) == {550, :machine, 0}
    v1 = v1("/sys/fs/cgroup/memory/", max: 600)
    assert mib([low, %{"/proc/self/cgroup" => "4:memory:/\n"}, v1]) == {550, :machine, 0}
  end

  test "alone in its cgroup: all that is charged there is its own, but files in a tmpfs" do
    kernel = 12
    used = @own + kernel
    # Not alone, nobody knows whose the kernel's memory is.
    assert mib([v2(@top, max: 512, used: used)]) == {512 - kernel, :cgroup, kernel}
    assert mib([v2(@top, max: 512, used: used, alone: true)]) == {512, :cgroup, 0}
    # Processes in a cgroup below do not show in cgroup.procs.
    below = [max: 512, used: used, alone: true, below: 1]
    assert mib([v2(@top, below)]) == {512 - kernel, :cgroup, kernel}

    # The VM's own helper, which a real cgroup always has, is no other. Anything else is, also
    # a child, since PID 1 is given those of others.
    me = System.pid()

    for {name, parent, others} <- [
          {"erl_child_setup", me, 0},
          {"erl_child_setup", "1#{me}", kernel},
          {"something", me, kernel},
          {nil, nil, kernel}
        ] do
      files = %{(@top <> "cgroup.procs") => "#{me}\n99#{me}\n"}
      status = if name, do: "Name:\t#{name}\nPid:\t99#{me}\nPPid:\t#{parent}\n"
      files = if status, do: Map.put(files, "/proc/99#{me}/status", status), else: files
      seen = mib([v2(@top, max: 512, used: used, alone: true), files])
      assert {name, parent, seen} == {name, parent, {512 - others, :cgroup, others}}
    end

    # 25 of the shared memory are this process's, the other 40 are not.
    tmpfs = [max: 512, used: used + 40, shared: 65, alone: true]
    assert mib([v2(@top, tmpfs)]) == {472, :cgroup, 40}

    # Its own memory is subtracted once, in `base`: all of the 512 are there to share.
    for {private, base} <- [{125, 200}, {300, 332}] do
      rollup = "Pss_Anon:  #{private * @kib} kB\nPss_Shmem:  #{25 * @kib} kB\n"
      files = v2(@top, max: 512, used: private + 37, alone: true)
      {:ok, box} = read(Map.put(files, "/proc/self/smaps_rollup", rollup))
      assert {box.in_use, box.others} == {(private + 37) * @mib, 0}
      {:ok, s} = Sizing.derive(box)
      assert s.base == base * @mib
      assert s.requests == div(512 * @mib * 85, 100) - base * @mib
    end
  end

  test "every cgroup above that can be seen: the one that leaves the least" do
    path = %{"/proc/self/cgroup" => "0::/a/b.scope\n"}
    a = @top <> "a/"
    b = a <> "b.scope/"
    own = v2(b, max: 900, alone: true)

    for {above, want} <- [
          {[], {900, :cgroup, 0}},
          {[v2(b, max: 900, high: 800, alone: true)], {800, :cgroup, 0}},
          {[v2(a, max: 700)], {700, :cgroup, 0}},
          # A higher limit that others have used more of.
          {[v2(a, max: 2_000, used: @own + 1_500)], {500, :cgroup, 1_500}},
          {[v2(a, max: 2_000, used: @own + 1_500, inactive: 900)], {900, :cgroup, 0}},
          {[v2(a, max: 1_000, used: @own + 200), v2(@top, high: 1_000, used: @own + 700)],
           {300, :cgroup, 700}}
        ],
        do: assert(mib([path, own | above]) == want)

    # Alone below, so what the kernel has for it is its own above, too.
    alone = v2(b, used: @own + 12, alone: true)
    assert mib([path, alone, v2(a, max: 700, used: @own + 12)]) == {700, :cgroup, 0}

    # The path of the host's own tree, or one outside this container's: the mount remains.
    for elsewhere <- ["0::/docker/abc\n", "0::/../abc\n"] do
      files = [%{"/proc/self/cgroup" => elsewhere}, v2(@top, max: 1_024, used: @own + 24)]
      assert mib(files) == {1_000, :cgroup, 24}
    end
  end

  test "version 1: the same for the memory controller, whose limit holds those above" do
    path = %{
      "/proc/self/cgroup" => "5:cpu,cpuacct:/x\n4:memory:/docker/abc\n1:name=systemd:/x\n"
    }

    top = "/sys/fs/cgroup/memory/"
    below = v1(top <> "docker/abc/", max: 300)
    assert mib([path, v1(top, max: 700)]) == {700, :cgroup, 0}
    assert mib([path, below, v1(top, max: 700)]) == {300, :cgroup, 0}

    assert mib([path, below, v1(top <> "docker/", max: 700, used: @own + 500)]) ==
             {200, :cgroup, 500}

    rollup = %{"/proc/self/smaps_rollup" => @rollup}
    assert memory(path |> Map.merge(rollup) |> Map.merge(v1(top, []))) == @machine
  end

  test "what cannot be read or understood is an error, never a guess" do
    for files <- [
          %{"/proc/meminfo" => {:error, :enoent}},
          %{"/proc/meminfo" => "MemTotal:       16000000 kB\n"},
          %{"/proc/self/status" => "Name:\tbeam.smp\n"},
          %{"/proc/self/cgroup" => {:error, :eacces}},
          %{"/sys/fs/cgroup/memory.max" => {:error, :eacces}},
          %{"/sys/fs/cgroup/memory.max" => "512m\n"},
          %{"/sys/fs/cgroup/memory.high" => ""},
          # A limit, but not what is used of it.
          %{"/sys/fs/cgroup/memory.max" => "536870912\n"},
          Map.delete(v2(@top, max: 512), @top <> "memory.current"),
          Map.delete(v2(@top, max: 512), @top <> "memory.stat"),
          Map.put(v2(@top, max: 512), @top <> "memory.stat", "active_file 0\n"),
          Map.put(v2(@top, max: 512), @top <> "memory.current", {:error, :eacces})
        ],
        do: assert({files, read(files)} == {files, {:error, :memory_unknown}})

    # Without a limit nobody needs to know what is used.
    unlimited = Map.delete(v2(@top, []), @top <> "memory.current")
    assert {_, :machine} = memory(unlimited)
  end

  test "open files: the soft limit, or the VM's own limit of ports" do
    limits = fn soft ->
      line = "Max open files            #{soft}   524288   files\n"
      {:ok, box} = read([{"/proc/self/limits", line}])
      box.open_files
    end

    ports = :erlang.system_info(:port_limit)
    assert limits.(512) == 512
    assert limits.("unlimited") == ports
    assert limits.(ports * 2) == ports

    for text <- [{:error, :enoent}, "Max processes  1  1  processes\n"],
        do: assert(read([{"/proc/self/limits", text}]) == {:error, :open_files_unknown})
  end

  test "this machine can be read" do
    assert {:ok, %{memory: memory, open_files: files}} = Sizing.read()
    assert memory > 0 and files > 0
  end
end
