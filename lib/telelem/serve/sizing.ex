defmodule Telelem.Serve.Sizing do
  @moduledoc """
  The gateway's limits, worked out once at the start from the machine or container it runs
  in (D-080, D-081, D-082). Nothing here is a fixed cap: a larger box gives higher limits.

      read() -> {:ok, box} | {:error, code}       # what the box has
      derive(box) -> {:ok, %Sizing{}} | {:error, code, needed}   # pure
      to_map(sizing)                              # for the "ready" event

  ## What is read

    * **Memory:** the lowest limit of the cgroups that this process can see itself in
      (version 2: `memory.max` and `memory.high`; version 1: `hierarchical_memory_limit`).
      Without one, or if it is above what the machine has, the memory that the machine has
      available now. A limit that the container cannot see, for example of a group around
      it, is not known here.
    * **In use:** this process's own memory (`RssAnon`) before anything is served.
    * **Open files:** the soft limit, or the VM's limit of ports if that is lower.
    * **CPUs:** the schedulers that are online, which Erlang sets from the CPU set and quota.
      They limit nothing here (D-081): too little CPU makes streams slower and ends none.

  What cannot be read is an error, never a guess.

  ## What follows

      usable      = 85 % of memory
      base        = in use + 32 MiB, at least 200 MiB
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
  for their handshake. Processes need no check: the VM may have 1,048,576, more than 40 for
  each slot that 65,536 files allow.

  Below `min_slots/0` slots the gateway does not start.

  ## Where the figures come from

  Measured on 29 December 2026 in the container's own cgroup: 128 streams, five starts for
  each figure, with the TLS and send buffer settings that ship (`Telelem.Wire.Limits`).

    * **`stream_bytes/0`, 1,664 KiB.** The worst case that was measured is a client that has
      stopped reading, with events of 16 KB: 1,415 KiB for each stream on average, kernel
      socket buffers included, and up to 1,550 at the end of the 99 % interval. With events
      of 4 KB it is 1,159. An idle client connection takes up to 76 KiB, and there can be
      one for each slot. Together 1,626, rounded up to the next 64. A stream whose client
      reads takes about 0.65 MiB, so this is what makes a stopped one safe.
    * **The body.** Each of those requests had a body of about 18 KB, which is therefore in
      the figure. A larger one costs 4.5 bytes for each byte above 16 KiB
      (`Telelem.Wire.BodyBudget.body_cost/1`): 4.17 was measured with bodies of 1 to 297 KB,
      up to 4.42 at the end of the interval, and 4.0 to 4.3 with 1 to 16 MiB.
    * **`base`.** 132 to 144 MiB were in use without a request.

  **The 15 % that are left** are for what was not measured: events larger than 16 KB, long
  routes, a stopped client together with a large body, a second attempt while the first
  connection is still closing, and memory that the VM returns late. A long route has the same
  buffers and the same 30 s for a write to a stopped client, so it gets the same figure; what
  hours of streaming do to the VM's memory is not known.
  """

  alias Telelem.Wire.BodyBudget

  @mib 1_048_576
  @stream 1_664 * 1_024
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

  @enforce_keys [
    :memory,
    :memory_from,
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
          base: pos_integer(),
          cpus: pos_integer(),
          open_files: pos_integer(),
          requests: pos_integer(),
          stream: pos_integer(),
          slots: pos_integer(),
          slots_set_by: :memory | :open_files,
          connections: pos_integer(),
          kept: pos_integer(),
          large: pos_integer(),
          max_body: pos_integer(),
          pending: pos_integer(),
          retained: pos_integer()
        }

  @typedoc "What the box has: bytes, and counts."
  @type box :: %{
          memory: pos_integer(),
          memory_from: :cgroup | :machine,
          in_use: non_neg_integer(),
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
    with {:ok, meminfo} <- memory_file(read, "/proc/meminfo"),
         {:ok, total} <- kib(meminfo, "MemTotal"),
         {:ok, available} <- kib(meminfo, "MemAvailable"),
         {:ok, status} <- memory_file(read, "/proc/self/status"),
         {:ok, in_use} <- kib(status, "RssAnon"),
         {:ok, limits} <- cgroup_limits(read),
         {:ok, files} <- open_files(read) do
      limit = Enum.min(limits, fn -> total end)
      {memory, from} = if limit < total, do: {limit, :cgroup}, else: {available, :machine}

      {:ok,
       %{
         memory: memory,
         memory_from: from,
         in_use: in_use,
         cpus: :erlang.system_info(:schedulers_online),
         open_files: min(files, :erlang.system_info(:port_limit))
       }}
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

  # Every limit from this process's own cgroup up to the top of what is mounted here. No
  # cgroup and no limit are both []. A limit file that is there but unreadable, or that says
  # something else than a number or "max", is an error: the box may be smaller than it looks.
  defp cgroup_limits(read) do
    case read.(@proc_cgroup) do
      {:ok, text} -> text |> String.split("\n") |> Enum.flat_map(&limit_files/1) |> all(read)
      {:error, :enoent} -> {:ok, []}
      {:error, _} -> {:error, :memory_unknown}
    end
  end

  # "0::/a/b" is version 2, "4:memory:/a/b" is the memory controller of version 1.
  defp limit_files(line) do
    case String.split(line, ":", parts: 3) do
      ["0", "", path] ->
        for dir <- dirs(@v2, path), name <- ["memory.max", "memory.high"], do: {:v2, dir <> name}

      [_, controllers, path] ->
        if "memory" in String.split(controllers, ","),
          do: for(dir <- dirs(@v1, path), do: {:v1, dir <> "memory.stat"}),
          else: []

      _ ->
        []
    end
  end

  # The mount itself and every directory below it down to `path`. In a container the path can
  # be the host's, which is not there: those are skipped, and the mount is the container's own.
  defp dirs(mount, path) do
    names = String.split(path, "/", trim: true)
    names = if ".." in names, do: [], else: names
    Enum.scan([mount <> "/" | names], &(&2 <> &1 <> "/"))
  end

  defp all(files, read) do
    Enum.reduce_while(files, {:ok, []}, fn {version, path}, {:ok, limits} ->
      case limit(version, read.(path)) do
        {:ok, n} -> {:cont, {:ok, [n | limits]}}
        :none -> {:cont, {:ok, limits}}
        :error -> {:halt, {:error, :memory_unknown}}
      end
    end)
  end

  defp limit(_version, {:error, reason}), do: if(reason == :enoent, do: :none, else: :error)
  defp limit(:v2, {:ok, "max\n"}), do: :none
  defp limit(:v2, {:ok, text}), do: number(Regex.run(~r/\A(\d+)\n\z/, text))

  defp limit(:v1, {:ok, text}),
    do: number(Regex.run(~r/^hierarchical_memory_limit (\d+)$/m, text))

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
  would do (bytes of memory, or open files).
  """
  @spec derive(box()) ::
          {:ok, t()} | {:error, :memory_too_small | :open_files_too_few, pos_integer()}
  def derive(%{memory: memory, in_use: in_use, open_files: files} = box) do
    base = max(in_use + @base_extra, @base_min)
    requests = div(memory * @usable_percent, 100) - base
    by_memory = Integer.floor_div(requests, @stream)
    by_files = by_files(files)

    cond do
      by_memory < @min_slots ->
        {:error, :memory_too_small, div((base + @min_slots * @stream) * 100, @usable_percent) + 1}

      by_files < @min_slots ->
        {:error, :open_files_too_few, files(@min_slots)}

      true ->
        slots = min(by_memory, by_files)
        large = BodyBudget.largest_body(div(requests, 2))

        {:ok,
         %__MODULE__{
           memory: memory,
           memory_from: box.memory_from,
           base: base,
           cpus: box.cpus,
           open_files: files,
           requests: requests,
           stream: @stream,
           slots: slots,
           slots_set_by: if(by_memory <= by_files, do: :memory, else: :open_files),
           connections: connections(slots),
           kept: kept(slots),
           large: large,
           max_body: min(@max_body, large),
           pending: max(1_024, 2 * slots),
           retained: max(32_768, 16 * slots)
         }}
    end
  end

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

  @doc "The limits and what set them, for the `ready` event. Sizes are rounded down."
  @spec to_map(t()) :: map()
  def to_map(%__MODULE__{} = s) do
    %{
      memory_mib: div(s.memory, @mib),
      memory_from: s.memory_from,
      base_mib: div(s.base, @mib),
      requests_mib: div(s.requests, @mib),
      stream_kib: div(s.stream, 1_024),
      cpus: s.cpus,
      open_files: s.open_files,
      slots: s.slots,
      slots_set_by: s.slots_set_by,
      connections: s.connections,
      kept_upstream: s.kept,
      large_bodies_mib: div(s.large, @mib),
      max_body_bytes: s.max_body
    }
  end
end
