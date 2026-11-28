# BEAM-side check that this OS process holds the route-store lock (M2a, TEL-015).
# Shared by the script-mode writer (main.exs, compiled by entry.sh in every mode) and
# the compiled runtime artifact's foreground entry (RouteStore.Foreground;
# scripts/runtime/build compiles the commit's blob of this file into the artifact).
# test/route_store/store_lock_test.exs loads this file directly.
#
# scripts/with-route-store-lock exec'd into this OS process with the locked descriptor.
# `held/2` verifies, from the kernel's view, that this process still has that
# descriptor, that it is the store directory's inode and that an exclusive flock is
# attached to it. It returns the lock's identity, so a caller can require the same
# lock again later (`same?/2`). It never raises and carries no paths or file contents
# in its result.

defmodule RouteStore.StoreLock do
  @moduledoc false

  import Bitwise

  @fd_var "TELELEM_ROUTE_STORE_LOCK_FD"
  @dir_var "TELELEM_ROUTE_STORE_LOCK_DIR"

  @type lock :: %{fd: non_neg_integer(), dev: non_neg_integer(), ino: non_neg_integer()}

  @doc """
  `{:ok, lock}` if this OS process holds the store lock on `dir` (see header);
  `:error` otherwise. `env` is the process environment (`System.get_env/0`).
  """
  @spec held(String.t(), map()) :: {:ok, lock()} | :error
  def held(dir, env \\ System.get_env()) do
    with true <- is_binary(dir) and is_map(env),
         {:ok, fd_s} <- Map.fetch(env, @fd_var),
         {fd, ""} when fd >= 0 <- Integer.parse(fd_s),
         {:ok, ^dir} <- Map.fetch(env, @dir_var),
         {:ok, held} <- File.stat("/proc/self/fd/#{fd}", time: :posix),
         {:ok, now} <- File.lstat(dir, time: :posix),
         true <- held.type == :directory and now.type == :directory,
         true <- {held.major_device, held.inode} == {now.major_device, now.inode},
         {:ok, info} <- File.read("/proc/self/fdinfo/#{fd}"),
         true <- flock_attached?(info, now.major_device, now.inode) do
      {:ok, %{fd: fd, dev: now.major_device, ino: now.inode}}
    else
      _ -> :error
    end
  rescue
    _ -> :error
  catch
    _, _ -> :error
  end

  @doc "The same descriptor on the same directory identity."
  @spec same?(lock(), lock()) :: boolean()
  def same?(%{fd: f, dev: d, ino: i}, %{fd: f, dev: d, ino: i}), do: true
  def same?(_, _), do: false

  @doc false
  # fdinfo text has a `lock:` line with an exclusive (WRITE) advisory FLOCK on the
  # directory with this raw st_dev and inode.
  def flock_attached?(info, dev, ino) when is_binary(info) do
    key = lock_key(dev, ino)

    info
    |> String.split("\n")
    |> Enum.any?(fn line ->
      case Regex.run(~r/^lock:\s+\d+:\s+FLOCK\s+ADVISORY\s+WRITE\s+\S+\s+(\S+)\s/, line) do
        [_, ^key] -> true
        _ -> false
      end
    end)
  end

  def flock_attached?(_, _, _), do: false

  @doc false
  # /proc/locks and fdinfo print "%02x:%02x:%lu" of MAJOR(st_dev), MINOR(st_dev),
  # inode, using the kernel's dev_t; File.Stat.major_device is the raw st_dev.
  def lock_key(dev, ino) do
    major = bor(band(bsr(dev, 8), 0xFFF), band(bsr(dev, 32), bnot(0xFFF)))
    minor = bor(band(dev, 0xFF), band(bsr(dev, 12), bnot(0xFF)))
    hex2(major) <> ":" <> hex2(minor) <> ":" <> Integer.to_string(ino)
  end

  defp hex2(n), do: n |> Integer.to_string(16) |> String.downcase() |> String.pad_leading(2, "0")
end
