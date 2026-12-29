defmodule Telelem.Admission.BoundedLedgerTest do
  @moduledoc """
  `keep_closed`: a ledger that keeps only its newest finished grants forgets which old
  grant holds a unit, never how many units are held.

    * Property: over random schedules, a bounded ledger makes the same decisions and has
      the same counters as one that keeps every grant.
    * Its size does not depend on how many grants it has issued.
    * What each call returns for a removed grant.
    * The same through a real authority that is killed.

  `Telelem.AdmissionModelTest` compares a bounded authority with the reference model.

      scripts/mix test test/telelem/admission/bounded_ledger_test.exs
  """
  use ExUnit.Case, async: true
  use ExUnitProperties

  alias Telelem.Admission.{Authority, Ledger}
  alias Telelem.Instance
  alias Telelem.Instance.Directory

  @t 1_000
  @counters [
    :incarnation,
    :active,
    :available_slots,
    :reserved_units,
    :encumbered_units,
    :spent_units,
    :available_units
  ]

  # -- property ----------------------------------------------------------------

  property "a bounded ledger decides and counts like one that keeps every grant" do
    check all slots <- integer(1..4),
              units <- integer(5..400),
              keep <- member_of([1, 2, 5, 64]),
              cmds <- schedule_gen(),
              max_runs: 200 do
      iid = Ledger.new_instance_id()
      limits = %{slots: slots, units: units}
      start = {Ledger.new(limits, iid), Ledger.new(limits, iid, keep), []}

      cmds
      |> Enum.with_index()
      |> Enum.reduce(start, fn {cmd, op}, {full, bounded, gids} ->
        {full, bounded, gids} = both(cmd, op, full, bounded, gids)
        same!(full, bounded, keep)
        {full, bounded, gids}
      end)
    end
  end

  # Whole attempts mixed with single commands, so that many grants finish. A grant is
  # named by its age: 0 is the newest.
  defp schedule_gen do
    frequency([{3, attempt_gen()}, {2, map(command_gen(), &[&1])}])
    |> list_of(max_length: 120)
    |> map(&Enum.concat/1)
  end

  defp attempt_gen do
    gen all units <- integer(1..3),
            actual <- integer(0..4),
            tail <-
              member_of([
                [{:cancel, 0}],
                [{:authorize, 0}, {:cancel, 0}],
                [{:authorize, 0}, {:owner_down, 0}],
                [{:authorize, 0}, {:settle, 0, actual}],
                [{:authorize, 0}, {:owner_down, 0}, {:reconcile, 0, actual}],
                [{:authorize, 0}, :next_incarnation, {:owner_down, 0}]
              ]) do
      [{:reserve, units} | tail]
    end
  end

  defp command_gen do
    age = frequency([{4, integer(0..4)}, {1, integer(0..150)}])

    frequency([
      {3, tuple({constant(:reserve), integer(1..3)})},
      {2, tuple({constant(:authorize), age})},
      {2, tuple({constant(:cancel), age})},
      {1, tuple({constant(:expire), age})},
      {2, tuple({constant(:settle), age, integer(0..4)})},
      {2, tuple({constant(:reconcile), age, integer(0..4)})},
      {2, tuple({constant(:owner_down), age})},
      {1, constant(:next_incarnation)}
    ])
  end

  # Applies one command to both ledgers and compares the results. Both issue the same ids.
  defp both({:reserve, units}, op, full, bounded, gids) do
    {r, id, full} = Ledger.reserve(full, op, :owner, units)
    assert {^r, ^id, bounded} = Ledger.reserve(bounded, op, :owner, units)
    {full, bounded, if(r == :ok, do: [id | gids], else: gids)}
  end

  defp both(:next_incarnation, _op, full, bounded, gids) do
    {full, fence} = Ledger.next_incarnation(full)
    assert {bounded, ^fence} = Ledger.next_incarnation(bounded)
    {full, bounded, gids}
  end

  defp both(cmd, _op, full, bounded, gids) do
    [name, age | args] = Tuple.to_list(cmd)

    case Enum.at(gids, age) do
      nil ->
        {full, bounded, gids}

      gid ->
        if Ledger.grant(bounded, gid) do
          {r, x, full} = apply(Ledger, name, [full, gid | args])
          assert {^r, ^x, bounded} = apply(Ledger, name, [bounded, gid | args])
          {full, bounded, gids}
        else
          # Removed. Only finished grants are, and nothing changes. The full ledger is not
          # asked: it could still settle this grant.
          refute Ledger.live?(Ledger.grant(full, gid))
          old? = elem(gid, 1) != bounded.incarnation
          any_incarnation? = name in [:reconcile, :owner_down]
          want = if old? and not any_incarnation?, do: :stale_incarnation, else: :unknown_grant
          assert apply(Ledger, name, [bounded, gid | args]) == {:error, want, bounded}
          {full, bounded, gids}
        end
    end
  end

  defp same!(full, bounded, keep) do
    a = Ledger.snapshot(full)
    b = Ledger.snapshot(bounded)
    assert Map.take(a, @counters) == Map.take(b, @counters)
    assert Ledger.consistent?(full) and Ledger.consistent?(bounded)

    # Every grant is kept unchanged or is in the totals, and the size is bounded.
    {kept, removed} = Map.split(a.grants, Map.keys(b.grants))
    assert kept == b.grants
    assert b.folded == totals(Map.values(removed))
    assert map_size(b.grants) == b.active + min(map_size(a.grants) - a.active, keep)
    assert map_size(b.grants) <= b.limits.slots + keep
  end

  defp totals(grants) do
    in_state = fn state -> Enum.filter(grants, &(&1.state == state)) end

    %{
      released: length(in_state.(:released)),
      unresolved: length(in_state.(:unresolved)),
      settled: length(in_state.(:settled)),
      unresolved_units: in_state.(:unresolved) |> Enum.map(& &1.units) |> Enum.sum(),
      settled_units: in_state.(:settled) |> Enum.map(& &1.actual) |> Enum.sum()
    }
  end

  # -- size --------------------------------------------------------------------

  test "the size after 100,000 grants is the size after 1,000, and every unit is still held" do
    total = 100_000
    early = Enum.reduce(1..1_000, ledger(1, total, 64), &dispatched/2)
    late = Enum.reduce(1_001..total, early, &dispatched/2)

    for l <- [early, late] do
      assert {64, 64, 64} == {map_size(l.grants), map_size(l.ops), :queue.len(l.closed)}
      assert Ledger.consistent?(l)
    end

    # In words. Not exactly equal: the shape of a map depends on its keys' hashes.
    assert_in_delta :erts_debug.flat_size(late) / :erts_debug.flat_size(early), 1.0, 0.05

    folded = total - 64
    assert %{unresolved: ^folded, unresolved_units: ^folded} = late.folded
    assert %{encumbered_units: ^total, available_units: 0} = Ledger.snapshot(late)
    assert {:error, :insufficient_units, ^late} = Ledger.reserve(late, :next, :owner, 1)
  end

  test "with unlimited units only the slots refuse, and every unit is still counted" do
    iid = Ledger.new_instance_id()
    l = Ledger.new(%{slots: 1, units: :infinity}, iid, 64)
    l = Enum.reduce(1..1_000, l, &dispatched/2)
    assert %{encumbered_units: 1_000, available_units: :infinity} = Ledger.snapshot(l)
    assert Ledger.consistent?(l) and map_size(l.grants) == 64

    assert {:ok, _, l} = Ledger.reserve(l, :huge, :owner, 1_000_000_000_000)
    assert {:error, :no_slot, ^l} = Ledger.reserve(l, :next, :owner, 1)
    assert {:error, :invalid_units, _} = Ledger.reserve(l, :none, :owner, :infinity)
  end

  # -- a removed grant ---------------------------------------------------------

  test "a removed grant: unknown, or stale from an earlier incarnation; its op id is new again" do
    l = Enum.reduce([:a, :b], ledger(1, 10, 1), &dispatched/2)
    a = {l.instance_id, 0, 1}
    b = {l.instance_id, 0, 2}
    assert Ledger.grant(l, a) == nil and Ledger.grant(l, b).state == :unresolved
    assert %{unresolved: 1, unresolved_units: 1} = l.folded

    current = [&Ledger.authorize/2, &Ledger.cancel/2, &Ledger.expire/2, &Ledger.settle(&1, &2, 1)]
    for f <- current, do: assert(f.(l, a) == {:error, :unknown_grant, l})
    assert Ledger.reconcile(l, a, 1) == {:error, :unknown_grant, l}

    # The kept one is still closed to its op id; the removed one's is accepted as new.
    assert {:error, {:op_closed, :unresolved}, ^l} = Ledger.reserve(l, :b, :owner, 1)
    assert {:ok, new, again} = Ledger.reserve(l, :a, :owner, 1)
    assert new == {l.instance_id, 0, 3}
    assert %{reserved_units: 1, encumbered_units: 2, available_units: 7} = Ledger.snapshot(again)

    {l, %{released: [], held: []}} = Ledger.next_incarnation(l)
    for f <- current, do: assert(f.(l, a) == {:error, :stale_incarnation, l})
    assert Ledger.reconcile(l, a, 1) == {:error, :unknown_grant, l}
    assert %{encumbered_units: 2, available_units: 8} = Ledger.snapshot(l)
  end

  test "keep_closed is :infinity by default and otherwise a whole number of at least 1" do
    iid = Ledger.new_instance_id()
    limits = %{slots: 1, units: 10}
    assert Ledger.new(limits, iid) == Ledger.new(limits, iid, :infinity)
    l = Enum.reduce(1..5, Ledger.new(limits, iid), &dispatched/2)
    assert map_size(l.grants) == 5 and Enum.all?(Map.values(l.folded), &(&1 == 0))

    for bad <- [0, -1, 1.0, nil, "1"] do
      assert_raise FunctionClauseError, fn -> Ledger.new(limits, iid, bad) end

      assert {:error, {{%ArgumentError{message: message}, _}, _}} =
               start_supervised({Instance, opts(limits, bad)})

      assert message =~ ":keep_closed"
    end
  end

  # -- through the authority ---------------------------------------------------

  test "a killed authority: units and totals survive, and no old grant can dispatch" do
    inst = Instance.handle(start_supervised!({Instance, opts(%{slots: 3, units: 10}, 1)}))
    :ok = Instance.subscribe(inst)
    tag = inst.tag
    first = Instance.authority(inst)
    [o1, o2, o3] = for _ <- 1..3, do: owner()

    # Two finished with one unit each. The bound of 1 removes the first.
    [removed, kept] =
      for op <- [:removed, :kept] do
        {:ok, g} = Authority.reserve(first, op, o1, 1)
        {:ok, ^g} = Authority.authorize(first, g)
        {:ok, ^g} = Authority.cancel(first, g)
        g
      end

    {:ok, sent} = Authority.reserve(first, :sent, o2, 2)
    {:ok, ^sent} = Authority.authorize(first, sent)
    {:ok, reserved} = Authority.reserve(first, :reserved, o3, 3)

    before = Authority.snapshot(first)
    assert Enum.sort(Map.keys(before.grants)) == Enum.sort([kept, sent, reserved])
    assert %{encumbered_units: 4, reserved_units: 3, available_units: 3} = before
    assert %{unresolved: 1, unresolved_units: 1} = before.folded

    kill!(first)
    fence = %{released: [reserved], held: [sent]}
    assert_receive {:telelem_admission, ^tag, {:fenced, 2, ^fence}}, @t
    assert_receive {:telelem_admission, ^tag, {:authority_up, second, 2}}, @t

    # The release of the reserved grant finished it, which removed `kept`.
    snap = Authority.snapshot(second)
    assert Enum.sort(Map.keys(snap.grants)) == Enum.sort([sent, reserved])
    assert %{active: 1, encumbered_units: 4, reserved_units: 0, available_units: 6} = snap
    assert %{unresolved: 2, unresolved_units: 2, released: 0} = snap.folded

    old = [removed, kept, sent, reserved]
    for g <- old, do: assert(Authority.authorize(second, g) == {:error, :stale_incarnation})
    assert Authority.reconcile(second, removed, 0) == {:error, :unknown_grant}

    assert Map.delete(Authority.snapshot(second), :stale_rejections) ==
             Map.delete(snap, :stale_rejections)

    # The held grant ends with its owner, under its own bound; its units stay.
    kill!(o2)
    assert_receive {:telelem_admission, ^tag, {:owner_down, ^o2, [{^sent, {:ok, ^sent}}]}}, @t
    snap = Authority.snapshot(second)
    assert Map.keys(snap.grants) == [sent]
    assert %{active: 0, encumbered_units: 4, spent_units: 0, available_units: 6} = snap
    assert %{unresolved: 2, unresolved_units: 2, released: 1} = snap.folded
    assert Ledger.consistent?(Directory.ledger(inst.table))

    # Exactly the rest of the budget is left.
    assert Authority.reserve(second, :all, o3, 7) == {:error, :insufficient_units}
    assert {:ok, _} = Authority.reserve(second, :rest, o3, 6)
  end

  # -- helpers -----------------------------------------------------------------

  defp ledger(slots, units, keep),
    do: Ledger.new(%{slots: slots, units: units}, Ledger.new_instance_id(), keep)

  # One served attempt as the gateway leaves it: dispatched, then its owner exits.
  defp dispatched(op, l) do
    {:ok, gid, l} = Ledger.reserve(l, op, :owner, 1)
    {:ok, ^gid, l} = Ledger.authorize(l, gid)
    {:ok, ^gid, l} = Ledger.owner_down(l, gid)
    l
  end

  defp opts(limits, keep) do
    [
      id: :bounded,
      limits: limits,
      keep_closed: keep,
      authority_spool: :none_sandbox_rehearsal
    ]
  end

  defp owner do
    pid = spawn(fn -> receive do: (:never -> :ok) end)
    on_exit(fn -> Process.exit(pid, :kill) end)
    pid
  end

  defp kill!(pid) do
    ref = Process.monitor(pid)
    Process.exit(pid, :kill)
    assert_receive {:DOWN, ^ref, :process, ^pid, :killed}, @t
  end
end
