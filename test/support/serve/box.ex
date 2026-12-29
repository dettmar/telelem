defmodule Telelem.Test.Serve.Box do
  @moduledoc """
  The limits that `Telelem.Serve.Sizing` gives for a made-up box, so that a test does not
  depend on the machine it runs on.
  """
  alias Telelem.Serve.Sizing

  @mib 1_048_576

  @doc """
  A box with room for `slots` streams, limited by its open files, and 6 GiB of memory. So a
  test that counts slots or uses large bodies does not meet the memory's limit first.
  """
  def limits(slots \\ 128) do
    {:ok, %Sizing{slots: ^slots} = limits} =
      Sizing.derive(box(open_files: Sizing.files(slots), memory: 6_144 * @mib))

    limits
  end

  @doc "A box with many open files and the memory for exactly `slots` streams."
  def small(slots) do
    # In 85 % of its memory there is room for the least base, for them, and for half of one more.
    memory = div((200 * @mib + slots * Sizing.stream_bytes()) * 100, 85) + div(@mib, 2)

    {:ok, %Sizing{slots: ^slots, slots_set_by: :memory} = limits} =
      Sizing.derive(box(memory: memory))

    limits
  end

  @doc "What `Sizing.read/1` would give, with `over` in place of some of it."
  def box(over \\ []) do
    memory = %{memory: 512 * @mib, memory_from: :cgroup, others: 0, in_use: 0, private: 0}
    memory |> Map.merge(%{cpus: 1, open_files: 65_536}) |> Map.merge(Map.new(over))
  end
end
