defmodule Telelem.Instance.Directory do
  @moduledoc """
  Per-instance ETS table owned by the instance supervisor (TEL-002).

  Each instance gets its own unnamed table. There are no global names and no
  application env. The table outlives restarts of the admission authority, so
  it holds:

    * the current authority pid and its incarnation (the stable address that
      `{:telelem_instance_authority, table}` timer destinations resolve to)
    * the last committed `Telelem.Admission.Ledger`, so a restarted authority
      fences the previous incarnation instead of forgetting encumbered spend
    * observation subscribers and the instance metadata

  ## The ledger's rows

  The ledger is in a second table with the same owner, one row per grant, so that a
  transition writes what it changed and never the whole ledger
  (`Telelem.Admission.Ledger.to_rows/3`). It is separate because `subscribers/1` scans the
  first table and must not slow down with the number of grants.

  `put_ledger/4` makes a transition visible in one atomic insert. The rows it no longer
  needs are deleted after that. If the authority is killed in between, readers ignore them
  and the next authority deletes them (`recover_ledger/1`). Only the current authority
  writes.

  Both tables are deleted when their owner, the instance supervisor, exits.
  """

  alias Telelem.Admission.Ledger

  @type t :: :ets.tid()

  @spec new(map()) :: t()
  def new(meta) do
    table = :ets.new(:telelem_instance, [:set, :public, read_concurrency: true])
    rows = :ets.new(:telelem_instance_ledger, [:set, :public])
    :ets.insert(table, [{:meta, meta}, {:ledger_table, rows}])
    table
  end

  @spec meta(t()) :: map()
  def meta(table), do: :ets.lookup_element(table, :meta, 2)

  @spec put_authority(t(), pid(), pos_integer()) :: true
  def put_authority(table, pid, incarnation),
    do: :ets.insert(table, {:authority, pid, incarnation})

  @doc "Current authority `{pid, incarnation}`, or `nil` while it restarts or after the instance stopped."
  @spec authority(t()) :: {pid(), pos_integer()} | nil
  def authority(table) do
    case :ets.lookup(table, :authority) do
      [{:authority, pid, inc}] -> if Process.alive?(pid), do: {pid, inc}, else: nil
      [] -> nil
    end
  rescue
    ArgumentError -> nil
  end

  @doc """
  Commits `new`, which follows the committed ledger `old` by a change of the grants `moved`
  (see `Telelem.Admission.Ledger.to_rows/3`). Only for the current authority.
  """
  @spec put_ledger(t(), Ledger.t(), Ledger.t(), [Ledger.grant_id()]) :: :ok
  def put_ledger(table, old, new, moved) do
    rows = ledger_table(table)
    {totals, changed, removed} = Ledger.to_rows(old, new, moved)
    # The reference is new in every commit: it tells a reader that the rows changed.
    true = :ets.insert(rows, [{:totals, make_ref(), totals} | changed])
    Enum.each(removed, &:ets.delete(rows, &1))
  end

  @doc """
  The last committed ledger, put together from all its rows, or `nil` before the first
  commit. Any process may call it, but it copies everything: for recovery and tests, not
  for serving. It reads again if a commit came in between.
  """
  @spec ledger(t()) :: Ledger.t() | nil
  def ledger(table) do
    with {ledger, _left_over} <- table |> ledger_table() |> read_ledger(), do: ledger
  end

  @doc "`ledger/1` for a starting authority: also deletes rows that a killed one left over."
  @spec recover_ledger(t()) :: Ledger.t() | nil
  def recover_ledger(table) do
    rows = ledger_table(table)

    with {ledger, left_over} <- read_ledger(rows) do
      Enum.each(left_over, &:ets.delete(rows, &1))
      ledger
    end
  end

  defp read_ledger(rows) do
    case :ets.lookup(rows, :totals) do
      [] ->
        nil

      [{:totals, commit, totals}] ->
        grants = :ets.select(rows, [{{:_, :_}, [], [:"$_"]}])

        if :ets.lookup_element(rows, :totals, 2) == commit,
          do: Ledger.from_rows(totals, grants),
          else: read_ledger(rows)
    end
  end

  defp ledger_table(table), do: :ets.lookup_element(table, :ledger_table, 2)

  @spec subscribe(t(), pid()) :: true
  def subscribe(table, pid), do: :ets.insert(table, {{:subscriber, pid}, true})

  @spec subscribers(t()) :: [pid()]
  def subscribers(table), do: :ets.select(table, [{{{:subscriber, :"$1"}, :_}, [], [:"$1"]}])

  @doc "Resolve a clock/timer destination at delivery time."
  @spec resolve(pid() | {:telelem_instance_authority, t()}) :: pid() | nil
  def resolve(pid) when is_pid(pid), do: pid

  def resolve({:telelem_instance_authority, table}) do
    case authority(table) do
      {pid, _} -> pid
      nil -> nil
    end
  end
end
