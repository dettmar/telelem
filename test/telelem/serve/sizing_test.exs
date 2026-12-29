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
          {512, 65_536, 144, :memory, 26, 16 * @mib},
          {1_024, 65_536, 412, :memory, 74, 16 * @mib},
          {2_048, 65_536, 948, :memory, 171, 16 * @mib},
          {6_144, 65_536, 3_090, :memory, 558, 16 * @mib},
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
            in_use <- integer(0..(400 * @mib)),
            files <- integer(1..65_536)
          ) do
      box = Box.box(memory: memory, in_use: in_use, open_files: files)

      case Sizing.derive(box) do
        {:ok, s} ->
          assert s.base >= in_use + 32 * @mib and s.base >= 200 * @mib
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
          assert needed > memory
          enough = Box.box(memory: needed, in_use: in_use)
          assert {:ok, %{slots: 8}} = Sizing.derive(enough)
          assert {:error, :memory_too_small, _} = Sizing.derive(%{enough | memory: needed - 2})

        {:error, :open_files_too_few, needed} ->
          assert needed > files
          assert {:ok, %{slots: 8}} = Sizing.derive(%{box | open_files: needed})
          assert {:error, _, _} = Sizing.derive(%{box | open_files: needed - 1})
      end
    end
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
             "memory_mib" => 512,
             "memory_from" => "cgroup",
             "base_mib" => 200,
             "requests_mib" => 235,
             "stream_kib" => 1_664,
             "cpus" => 1,
             "open_files" => 65_536,
             "slots" => 144,
             "slots_set_by" => "memory",
             "connections" => 352,
             "kept_upstream" => 36,
             "large_bodies_mib" => 26,
             "max_body_bytes" => 16_777_216
           }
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

  test "without a cgroup limit: what the machine has available" do
    assert {:ok, box} = read([])
    assert {box.memory, box.memory_from} == {8_000_000 * @kib, :machine}
    assert box.in_use == 140_000 * @kib
    assert box.open_files == 1_024
    assert box.cpus == :erlang.system_info(:schedulers_online)

    unlimited = {8_000_000 * @kib, :machine}
    assert memory([{"/sys/fs/cgroup/memory.max", "max\n"}]) == unlimited
    # A limit above what the machine has is none.
    assert memory([{"/sys/fs/cgroup/memory.max", "#{20 * @gib}\n"}]) == unlimited
    assert memory([{"/proc/self/cgroup", {:error, :enoent}}]) == unlimited
  end

  test "version 2: the lowest limit of its own cgroup and of every one above it" do
    own = "/sys/fs/cgroup/a/b.scope/"
    path = {"/proc/self/cgroup", "0::/a/b.scope\n"}

    assert memory([{"/sys/fs/cgroup/memory.max", "#{512 * @mib}\n"}]) == {512 * @mib, :cgroup}

    for {files, mib} <- [
          {%{(own <> "memory.max") => 900}, 900},
          {%{(own <> "memory.max") => 900, (own <> "memory.high") => 800}, 800},
          {%{(own <> "memory.max") => 900, "/sys/fs/cgroup/a/memory.max" => 700}, 700},
          {%{(own <> "memory.max") => 900, "/sys/fs/cgroup/memory.high" => 600}, 600}
        ] do
      files = for {file, mib} <- files, do: {file, "#{mib * @mib}\n"}
      assert memory([path | files]) == {mib * @mib, :cgroup}
    end

    # The path of the host's own tree, or one outside this container's: the mount remains.
    for elsewhere <- ["0::/docker/abc\n", "0::/../abc\n"] do
      files = [{"/proc/self/cgroup", elsewhere}, {"/sys/fs/cgroup/memory.max", "#{@gib}\n"}]
      assert memory(files) == {@gib, :cgroup}
    end
  end

  test "version 1: the hierarchical limit of the memory controller" do
    stat = &"cache 0\nhierarchical_memory_limit #{&1}\ntotal_cache 0\n"
    path = {"/proc/self/cgroup", "5:cpu,cpuacct:/x\n4:memory:/docker/abc\n1:name=systemd:/x\n"}

    assert memory([path, {"/sys/fs/cgroup/memory/memory.stat", stat.(700 * @mib)}]) ==
             {700 * @mib, :cgroup}

    below = {"/sys/fs/cgroup/memory/docker/abc/memory.stat", stat.(300 * @mib)}
    above = {"/sys/fs/cgroup/memory/memory.stat", stat.(700 * @mib)}
    assert memory([path, below, above]) == {300 * @mib, :cgroup}

    none = {"/sys/fs/cgroup/memory/memory.stat", stat.(9_223_372_036_854_771_712)}
    assert memory([path, none]) == {8_000_000 * @kib, :machine}
  end

  test "what cannot be read or understood is an error, never a guess" do
    for files <- [
          %{"/proc/meminfo" => {:error, :enoent}},
          %{"/proc/meminfo" => "MemTotal:       16000000 kB\n"},
          %{"/proc/self/status" => "Name:\tbeam.smp\n"},
          %{"/proc/self/cgroup" => {:error, :eacces}},
          %{"/sys/fs/cgroup/memory.max" => {:error, :eacces}},
          %{"/sys/fs/cgroup/memory.max" => "512m\n"},
          %{"/sys/fs/cgroup/memory.high" => ""}
        ],
        do: assert({files, read(files)} == {files, {:error, :memory_unknown}})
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
