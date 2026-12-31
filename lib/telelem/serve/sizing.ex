defmodule Telelem.Serve.Sizing do
  @moduledoc """
  The gateway's limits, worked out once at the start from the machine or container it runs
  in (D-080, D-081, D-082). Nothing here is a fixed cap: a larger box gives higher limits.

      read() -> {:ok, box} | {:error, code}       # what the box has
      derive(box, max_streams \\\\ nil) -> {:ok, %Sizing{}} | {:error, code, needed}   # pure
      to_map(sizing)                              # for the "ready" event

  ## What is read

    * **Memory:** the most that this process can have, with what it has already. That is the
      lowest of these, so a limit is never taken for free memory:
        * for each cgroup with a limit that it can see itself in, its own and every one above:
          the limit less what others use there;
        * what the machine has available (`MemAvailable`) and what this process has already.
    * **In use:** what this process has already, before anything is served.
    * **Used by others** in a cgroup: all that is charged to it, less the file cache that the
      kernel can drop at once, less what this process has. The limits are `memory.max` and
      `memory.high` (version 2) or `hierarchical_memory_limit` (version 1).
    * **Open files:** the soft limit, or the VM's limit of ports if that is lower.
    * **CPUs:** the schedulers that are online, which Erlang sets from the CPU set and quota.
      They limit nothing here (D-081): too little CPU makes streams slower and ends none.

  What cannot be read is an error, never a guess.

  **This process's own memory** counts once, in `base`, and must not count as used by others
  too. If it is alone in a cgroup of version 2, as in its container, but for the helper process
  that the VM always has, all that is charged there is its own, the kernel's memory for it
  included; only files in a tmpfs are not.
  Otherwise its own is what `smaps_rollup` says is its own: private memory, and the JIT's code,
  which is shared memory that `RssAnon` leaves out. Its share of the kernel's memory, about
  4 MiB, then counts as used by others, which gives a few slots less and never more.

  Cache that is dirty or being written cannot be dropped at once and counts as used. So does
  the kernel's own reclaimable memory.

  **What this does not know:** a limit that cannot be seen from inside the container, on a
  group around it, and what others will use later. It is read once.

  ## What follows

      usable      = 85 % of memory
      base        = private memory in use + 32 MiB, at least 200 MiB
      requests    = usable - base                   shared by all requests (`BodyBudget`)
      slots       = the lower of requests / stream
                    and what the open files allow
      connections = 2 x slots + 64                  in four equal groups
      kept        = slots / 4, at least 16          upstream connections between requests
      large       = requests / 2 / 4.5              body bytes above 1 MiB, all together
      max_body    = the lower of 16 MiB and large
      pending     = 2 x slots, at least 1,024       receipt events that wait
      retained    = 16 x slots, at least 32,768     receipt events that are kept

  Files: `64 + connections + 4 + slots + kept` have to fit, exactly. The 64 are the VM's own
  (about 20) and connections that an attempt is still closing, the 4 are clients that wait
  for their handshake. Processes need no check: the VM may have 64 for each MiB of the box, or
  for each of an operator's streams if that is more (`boot_mounts.sh`, `rs_vm_sizes`), or
  1,048,576, more than 40 for each slot that 65,536 files allow.

  Below `min_slots/0` slots the gateway does not start.

  ## An operator's own number of streams

  `max_streams` (`telelem up --max-streams`) takes the place of the slots worked out above,
  lower or higher, and all that follows from the slots follows from it. Nothing sets it by
  default (D-081). What it does not change:

    * **The memory for all requests.** With more slots than have room at `stream_bytes/0`
      each, a stream is charged less, `requests / max_streams`, so that all of them together
      still get no more than `requests`. What they really use is then no longer covered: if
      many clients read slowly or stop reading at once, the kernel can end the gateway.
    * **The least box.** One without room for `min_slots/0` streams is refused as before.
    * **The open files.** Too few for that number is a refusal, not a lower number.

  ## Where the figures come from

  Measured in December 2026 in the container's own cgroup, five or six starts for each figure,
  with the TLS and send buffer settings that ship (`Telelem.Wire.Limits`).

    * **`stream_bytes/0`, 1,728 KiB.** The costliest client that was measured is a slow one, not
      one that has stopped: it reads 120 KB/s of the 240 KB/s that its upstream offers, in
      events of 60 KB, near the largest that are accepted (64 KiB). With 113 such streams in
      512 MiB and 743 in 2 GiB, one more stream took 1,542 KiB, kernel socket buffers included.
      That is the slope between the two sizes, over six rounds, and its 99 % interval ends at
      1,578. Two things that this load did not have come on top: an idle client connection, up
      to 76 KiB, of which there can be one for each slot, and the receipt events that are kept,
      about 19 KiB for each slot. Together 1,673, rounded up to the next 64.

      The others need less, worked out in the same way:

        * all clients stopped at once, with an idle connection for each slot: 1,274 with events
          of 60 KB and 1,215 with 16 KB, both with up to 1,583 streams in 4 GiB, and 1,060 with
          4 KB, with up to 743 in 2 GiB;
        * slow clients with events of 4 KB, at 50 KB/s: 1,365. At 400 KB/s, in 512 MiB only,
          all memory above that of the idle gateway was 1,415 for each stream on average;
        * clients that read 10 tokens a second: 450, of which the stream itself is 336 on
          average. The rest of the 1,728 is room for slow and stopped ones.

      For this, slow clients were measured up to 2 GiB only, and not with events of 16 KB.
      Whether one more stream costs more in a larger container was checked only with stopped
      ones and events of 60 KB, up to 4 GiB: it was not shown to. All this is what streams cost
      in these loads. Full gateways were measured separately, below.
    * **The body.** Each of those requests had a body of about 19 KB, which is therefore in
      the figure. A larger one costs 4.5 bytes for each byte above 16 KiB
      (`Telelem.Wire.BodyBudget.body_cost/1`): 4.17 was measured with bodies of 1 to 297 KB,
      up to 4.42 at the end of the interval, and 4.0 to 4.3 with 1 to 16 MiB.
    * **`base`.** 141 to 160 MiB were in use without a request, 4 s after each of 16 starts,
      with 25 of the JIT and 4 of the kernel in it. When the limits are read it is at least
      10 to 15 more, what the start itself left. So the 32 are added to the private memory alone.
      In the 84 starts for the figure above, with a gateway that needs less memory, 101 to 124
      were in use without a request. `base` was not lowered for that.

  **The 15 % that are left** are for what these figures do not have: hours of streaming, whose
  effect on the VM's memory is not known, memory that the VM returns late, and several of the
  costliest loads together.

  **Full loads with the limits that follow from 1,728 KiB** passed for memory and refusals, on
  commit 7174166, with five starts for each size:

  | Memory (MiB) | 256 | 258 | 512 | 1,024 | 2,048 | 4,096 |
  | --- | --- | --- | --- | --- | --- | --- |
  | Slots | 10 | 11 | 139 | 397 | 913 | 1,944 |

  The highest memory was about 83 % of the limit, and each request without room got its 503.
  There were nine loads, one after the other, among them clients that stop reading and clients
  that read slowly. Not all ran in every size: 258 MiB had only those two, and 4 GiB those two
  and requests of 19 KB. This was one machine, over loopback, with a scripted upstream. It says
  nothing about speed.
  """

  alias Telelem.Wire.BodyBudget

  @mib 1_048_576
  @stream 1_728 * 1_024
  @usable_percent 85
  @base_extra 32 * @mib
  @base_min 200 * @mib
  @min_slots 8
  @groups 4
  @own_files 64
  @max_body 16 * @mib

  @proc_cgroup "/proc/self/cgroup"
  @v2 "/sys/fs/cgroup"
  @v1 "/sys/fs/cgroup/memory"
  # Version 1 has no word for "no limit", only a number near the largest one.
  @no_limit 2 ** 62

  @enforce_keys [
    :memory,
    :memory_from,
    :others,
    :in_use,
    :base,
    :cpus,
    :open_files,
    :requests,
    :stream,
    :slots,
    :slots_set_by,
    :connections,
    :kept,
    :large,
    :max_body,
    :pending,
    :retained
  ]
  defstruct @enforce_keys

  @type t :: %__MODULE__{
          memory: pos_integer(),
          memory_from: :cgroup | :machine,
          others: non_neg_integer(),
          in_use: non_neg_integer(),
          base: pos_integer(),
          cpus: pos_integer(),
          open_files: pos_integer(),
          requests: pos_integer(),
          stream: pos_integer(),
          slots: pos_integer(),
          slots_set_by: :memory | :open_files | :max_streams,
          connections: pos_integer(),
          kept: pos_integer(),
          large: pos_integer(),
          max_body: pos_integer(),
          pending: pos_integer(),
          retained: pos_integer()
        }

  @typedoc """
  What the box has: bytes, and counts. `memory` includes `in_use`, all that this process has,
  of which `private` is without shared and the kernel's memory. It is not above 0 if others
  use the whole limit. `memory` and `others` together are the limit, if `memory_from` is
  `:cgroup`; else `others` is 0.
  """
  @type box :: %{
          memory: integer(),
          memory_from: :cgroup | :machine,
          others: non_neg_integer(),
          in_use: non_neg_integer(),
          private: non_neg_integer(),
          cpus: pos_integer(),
          open_files: pos_integer()
        }

  @doc "The memory that one request takes, without a body above 16 KiB."
  def stream_bytes, do: @stream

  @doc "With fewer slots than this the gateway does not start."
  def min_slots, do: @min_slots

  @doc "The groups (acceptors) that the client connections are divided into."
  def groups, do: @groups

  @doc "The reasons for which `read/1` and `derive/1` give no limits."
  def codes, do: [:memory_unknown, :open_files_unknown, :memory_too_small, :open_files_too_few]

  # ── the box ─────────────────────────────────────────────────────────────

  @doc "Reads the box. `read` is `File.read/1`, or a stand-in for tests."
  @spec read((Path.t() -> {:ok, binary()} | {:error, term()})) ::
          {:ok, box()} | {:error, :memory_unknown | :open_files_unknown}
  def read(read \\ &File.read/1) do
    # This process's own memory first: what it takes meanwhile then counts as used by others,
    # and never the other way round.
    with {:ok, process} <- process(read),
         {:ok, cgroups} <- cgroups(read),
         {:ok, meminfo} <- memory_file(read, "/proc/meminfo"),
         {:ok, available} <- kib(meminfo, "MemAvailable"),
         {:ok, files} <- open_files(read) do
      own = own(cgroups, process)
      machine = %{memory: available + own, memory_from: :machine, others: 0}

      limited =
        for %{limit: limit, used: used} <- cgroups, limit != nil do
          others = max(used - own, 0)
          %{memory: limit - others, memory_from: :cgroup, others: others}
        end

      {:ok,
       Map.merge(Enum.min_by(limited ++ [machine], & &1.memory), %{
         in_use: own,
         private: process.private,
         cpus: :erlang.system_info(:schedulers_online),
         open_files: min(files, :erlang.system_info(:port_limit))
       })}
    end
  end

  # What is surely this process's own, and how much of that is shared memory (the JIT's code,
  # mapped twice, which `Pss` counts once). Without `smaps_rollup`, or an older one without
  # these lines, only the private memory is known.
  defp process(read) do
    with {:ok, text} <- read.("/proc/self/smaps_rollup"),
         {:ok, anon} <- kib(text, "Pss_Anon"),
         {:ok, shared} <- kib(text, "Pss_Shmem") do
      {:ok, %{memory: anon + shared, private: anon, shared: shared}}
    else
      _ ->
        with {:ok, status} <- memory_file(read, "/proc/self/status"),
             {:ok, anon} <- kib(status, "RssAnon"),
             do: {:ok, %{memory: anon, private: anon, shared: 0}}
    end
  end

  # In a cgroup of its own, all but shared memory that is not this process's, such as files
  # in a tmpfs.
  defp own(cgroups, process) do
    case Enum.find(cgroups, & &1.alone) do
      nil -> process.memory
      cgroup -> max(cgroup.used - max(cgroup.shared - process.shared, 0), 0)
    end
  end

  defp memory_file(read, path) do
    with {:error, _} <- read.(path), do: {:error, :memory_unknown}
  end

  # A line "NAME:   123 kB", in bytes.
  defp kib(text, name) do
    case Regex.run(~r/^#{name}:\s+(\d+) kB$/m, text) do
      [_, n] -> {:ok, String.to_integer(n) * 1_024}
      nil -> {:error, :memory_unknown}
    end
  end

  # Every cgroup that says what it uses, from this process's own up to the top of what is
  # mounted here, its own first. No cgroup is [].
  # A limit that is there but unreadable, or that says something else than a number or "max",
  # is an error, and so is a limit without a readable usage: the box may be smaller than it
  # looks.
  defp cgroups(read) do
    case read.(@proc_cgroup) do
      {:ok, text} -> text |> String.split("\n") |> Enum.flat_map(&dirs/1) |> cgroups(read)
      {:error, :enoent} -> {:ok, []}
      {:error, _} -> {:error, :memory_unknown}
    end
  end

  defp cgroups(dirs, read) do
    Enum.reduce_while(dirs, {:ok, []}, fn dir, {:ok, cgroups} ->
      case cgroup(dir, read) do
        {:ok, cgroup} -> {:cont, {:ok, cgroups ++ [cgroup]}}
        :none -> {:cont, {:ok, cgroups}}
        :error -> {:halt, {:error, :memory_unknown}}
      end
    end)
  end

  # "0::/a/b" is version 2, "4:memory:/a/b" is the memory controller of version 1.
  defp dirs(line) do
    case String.split(line, ":", parts: 3) do
      ["0", "", path] ->
        for dir <- dirs(@v2, path), do: {:v2, dir}

      [_, controllers, path] ->
        if "memory" in String.split(controllers, ","),
          do: for(dir <- dirs(@v1, path), do: {:v1, dir}),
          else: []

      _ ->
        []
    end
  end

  # Every directory from `path` up to the mount itself. In a container the path can be the
  # host's, which is not there: those are skipped, and the mount is the container's own.
  defp dirs(mount, path) do
    names = String.split(path, "/", trim: true)
    names = if ".." in names, do: [], else: names
    [mount <> "/" | names] |> Enum.scan(&(&2 <> &1 <> "/")) |> Enum.reverse()
  end

  defp cgroup({version, dir}, read) do
    with {:ok, limit} <- limit(version, dir, read) do
      case usage(version, dir, read) do
        {:ok, used, shared} ->
          {:ok, %{limit: limit, used: used, shared: shared, alone: alone?(version, dir, read)}}

        :error ->
          if limit == nil, do: :none, else: :error
      end
    end
  end

  defp limit(:v2, dir, read) do
    # nil, for no limit, is more than any number.
    with {:ok, max} <- max_or_number(read.(dir <> "memory.max")),
         {:ok, high} <- max_or_number(read.(dir <> "memory.high")),
         do: {:ok, min(max, high)}
  end

  defp limit(:v1, dir, read) do
    case read.(dir <> "memory.stat") do
      {:ok, text} ->
        with {:ok, n} <- stat(text, "hierarchical_memory_limit"),
             do: {:ok, if(n < @no_limit, do: n)}

      {:error, :enoent} ->
        {:ok, nil}

      {:error, _} ->
        :error
    end
  end

  defp max_or_number({:ok, "max\n"}), do: {:ok, nil}
  defp max_or_number({:ok, text}), do: number(Regex.run(~r/\A(\d+)\n\z/, text))
  defp max_or_number({:error, :enoent}), do: {:ok, nil}
  defp max_or_number({:error, _}), do: :error

  # What is charged to a cgroup and those below it, less the file cache that can be dropped
  # at once, and the shared memory in it (tmpfs too, which cannot be dropped).
  defp usage(version, dir, read) do
    {usage, prefix, dirty, writeback} =
      case version do
        :v2 -> {"memory.current", "", "file_dirty", "file_writeback"}
        :v1 -> {"memory.usage_in_bytes", "total_", "dirty", "writeback"}
      end

    with {:ok, text} <- read.(dir <> "memory.stat"),
         {:ok, inactive} <- stat(text, prefix <> "inactive_file"),
         {:ok, active} <- stat(text, prefix <> "active_file"),
         {:ok, dirty} <- stat(text, prefix <> dirty),
         {:ok, writeback} <- stat(text, prefix <> writeback),
         {:ok, shared} <- stat(text, prefix <> "shmem"),
         {:ok, usage} <- read.(dir <> usage),
         {:ok, charged} <- number(Regex.run(~r/\A(\d+)\n\z/, usage)) do
      cache = max(inactive + active - dirty - writeback, 0)
      {:ok, max(charged - cache, 0), shared}
    else
      _ -> :error
    end
  end

  # Whether this process, with the VM's helper, is the only one in this cgroup and those
  # below it. Version 1 does not say whether there are any below.
  defp alone?(:v1, _dir, _read), do: false

  defp alone?(:v2, dir, read) do
    with {:ok, pids} <- read.(dir <> "cgroup.procs"),
         {:ok, below} <- read.(dir <> "cgroup.stat"),
         {:ok, 0} <- stat(below, "nr_descendants") do
      {me, others} = pids |> String.split() |> Enum.split_with(&(&1 == System.pid()))
      me != [] and Enum.all?(others, &helper?(&1, read))
    else
      _ -> false
    end
  end

  # The VM starts `erl_child_setup` by itself, always, to start other programs with. Being a
  # child is not enough: as PID 1 this process is given the children of others that ended.
  defp helper?(pid, read) do
    case read.("/proc/#{pid}/status") do
      {:ok, status} ->
        status =~ ~r/^Name:\terl_child_setup$/m and status =~ ~r/^PPid:\t#{System.pid()}$/m

      _ ->
        false
    end
  end

  defp stat(text, name), do: number(Regex.run(~r/^#{name} (\d+)$/m, text))

  defp number([_, n]), do: {:ok, String.to_integer(n)}
  defp number(nil), do: :error

  defp open_files(read) do
    with {:ok, text} <- read.("/proc/self/limits"),
         [_, soft] <- Regex.run(~r/^Max open files\s+(\d+|unlimited)\s/m, text) do
      {:ok, if(soft == "unlimited", do: :infinity, else: String.to_integer(soft))}
    else
      _ -> {:error, :open_files_unknown}
    end
  end

  # ── the limits ──────────────────────────────────────────────────────────

  @doc """
  The limits for this box. For one that is too small: which resource, and how much of it
  would do (bytes of memory, with what others use in the cgroup whose limit it is, or open
  files). `max_streams` is an operator's own number of slots, or `nil`.
  """
  @spec derive(box(), pos_integer() | nil) ::
          {:ok, t()} | {:error, :memory_too_small | :open_files_too_few, pos_integer()}
  def derive(%{memory: memory, in_use: in_use, open_files: files} = box, max_streams \\ nil)
      when max_streams == nil or (is_integer(max_streams) and max_streams > 0) do
    base = max(box.private + @base_extra, @base_min)
    requests = div(memory * @usable_percent, 100) - base
    by_memory = Integer.floor_div(requests, @stream)
    by_files = by_files(files)
    least = max_streams || @min_slots

    cond do
      by_memory < @min_slots ->
        # As a limit it must hold what others use, too.
        enough = div((base + @min_slots * @stream) * 100, @usable_percent) + 1
        {:error, :memory_too_small, enough + box.others}

      by_files < least ->
        {:error, :open_files_too_few, files(least)}

      true ->
        slots = max_streams || min(by_memory, by_files)
        large = BodyBudget.largest_body(div(requests, 2))

        {:ok,
         %__MODULE__{
           memory: memory,
           memory_from: box.memory_from,
           others: box.others,
           in_use: in_use,
           base: base,
           cpus: box.cpus,
           open_files: files,
           requests: requests,
           # Less only with more streams than have room at the full charge.
           stream: min(@stream, max(div(requests, slots), 1)),
           slots: slots,
           slots_set_by: set_by(max_streams, by_memory, by_files),
           connections: connections(slots),
           kept: kept(slots),
           large: large,
           max_body: min(@max_body, large),
           pending: max(1_024, 2 * slots),
           retained: max(32_768, 16 * slots)
         }}
    end
  end

  defp set_by(nil, by_memory, by_files) when by_memory <= by_files, do: :memory
  defp set_by(nil, _by_memory, _by_files), do: :open_files
  defp set_by(_max_streams, _by_memory, _by_files), do: :max_streams

  # The most slots whose files fit: files/1 is at least 131.25 + 3.25 for each slot, so the
  # estimate is never too low, and at most a few too high.
  defp by_files(files) do
    estimate = max(div((files - 131) * 4, 13), 0)
    Enum.find(estimate..0//-1, 0, &(files(&1) <= files))
  end

  @doc "The open files that this many slots can need."
  def files(slots), do: @own_files + connections(slots) + @groups + slots + kept(slots)

  # Divisible by the number of groups.
  defp connections(slots), do: @groups * ceil((2 * slots + 64) / @groups)
  defp kept(slots), do: max(16, div(slots, 4))

  @doc """
  The limits and what set them, for the `ready` event. `limit_kib` is the limit of the cgroup
  that leaves the least, `others_kib` what others use of it, and `memory_kib` the rest; without
  such a limit it is `nil`, and `memory_kib` is what the machine leaves.

  All that is read comes in whole KiB, so `limit_kib` to `base_kib` are exact, and the slots
  can be worked out again from them. `requests_kib` and `large_bodies_kib` are rounded down.
  """
  @spec to_map(t()) :: map()
  def to_map(%__MODULE__{} = s) do
    %{
      limit_kib: if(s.memory_from == :cgroup, do: to_kib(s.memory + s.others)),
      others_kib: to_kib(s.others),
      memory_kib: to_kib(s.memory),
      memory_from: s.memory_from,
      in_use_kib: to_kib(s.in_use),
      base_kib: to_kib(s.base),
      requests_kib: to_kib(s.requests),
      stream_kib: to_kib(s.stream),
      cpus: s.cpus,
      open_files: s.open_files,
      slots: s.slots,
      slots_set_by: s.slots_set_by,
      connections: s.connections,
      kept_upstream: s.kept,
      large_bodies_kib: to_kib(s.large),
      max_body_bytes: s.max_body
    }
  end

  defp to_kib(bytes), do: div(bytes, 1_024)
end
