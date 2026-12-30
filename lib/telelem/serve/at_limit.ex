defmodule Telelem.Serve.AtLimit do
  @moduledoc """
  How many requests were refused because the gateway is full, and by which limit.

      new() -> counts
      count(counts, limit) -> :ok       # by the refused request's own process
      take(counts) -> nil | %{refused: %{limit => n}, refused_total: %{limit => n}}

  A request that finds no memory is refused before its body is read. It has no request ID and
  no receipt, so this is the only trace of it. The limits (`limits/0`) are those of
  `Telelem.Serve.Sizing`:

    * `:memory`: the memory for all requests together;
    * `:large_bodies`: the part of it that all bodies above 1 MiB may have;
    * `:slots`: the number of attempts at once.

  **The cost of a refusal** is one atomic addition. The counts are six integers, however many
  requests are refused: nothing is kept for each one, no process is asked, and nothing is
  written to the receipts store.

  `take/1` gives what was counted since the last `take/1`, and everything since `new/0`, or
  `nil` if nothing was counted since. Each refusal is in exactly one `refused`, whoever takes
  it and however many are counted meanwhile. `RouteStore.Foreground` makes the `at_limit`
  events from it. They are counters and say nothing about the gateway's lifecycle: one that is
  already waiting for a slow reader may come after `stopped`, the last lifecycle event.
  """

  # Cell i counts what was not taken yet, cell i + 3 what was.
  @limits [:memory, :large_bodies, :slots]
  @index @limits |> Enum.with_index(1) |> Map.new()
  @n length(@limits)

  @opaque t :: :atomics.atomics_ref()
  @type limit :: :memory | :large_bodies | :slots
  @type refused :: %{limit() => non_neg_integer()}

  @doc "The limits that can refuse a request."
  def limits, do: @limits

  @spec new() :: t()
  def new, do: :atomics.new(2 * @n, signed: false)

  @doc "Whether this is what `new/0` gives."
  def counts?(ref) do
    is_reference(ref) and :atomics.info(ref).size == 2 * @n
  rescue
    ArgumentError -> false
  end

  @doc "Counts one refusal. `nil` counts nothing, for a gateway without counts, as in tests."
  @spec count(t() | nil, limit()) :: :ok
  def count(nil, limit) when is_map_key(@index, limit), do: :ok
  def count(ref, limit), do: :atomics.add(ref, Map.fetch!(@index, limit), 1)

  @spec take(t()) :: nil | %{refused: refused(), refused_total: refused()}
  def take(ref) do
    taken =
      for {limit, i} <- @index do
        n = :atomics.exchange(ref, i, 0)
        {limit, n, :atomics.add_get(ref, i + @n, n)}
      end

    if Enum.any?(taken, fn {_, n, _} -> n > 0 end) do
      %{
        refused: Map.new(taken, fn {limit, n, _} -> {limit, n} end),
        refused_total: Map.new(taken, fn {limit, _, total} -> {limit, total} end)
      }
    end
  end
end
