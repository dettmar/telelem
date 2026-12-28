defmodule Telelem.InstanceTest do
  @moduledoc """
  TEL-002: two gateway subtrees in one BEAM under ExUnit.

  A grant's owner is a plain process of the test, as an attempt is in serving: the
  authority monitors it, and no instance starts or stops it.

  Ordering comes from monitors, admission observations and the manual clock's
  return value. Bounded timeouts only detect failure; there are no sleeps.

      scripts/mix test test/telelem/instance_test.exs
  """
  use ExUnit.Case, async: true

  # Shared runners can take more than the 100 ms default to restart an authority.
  @t 1_000

  alias Telelem.Instance
  alias Telelem.Instance.ManualClock

  @moduletag :tmp_dir
  @scope %{route: "chat", tenant: "acme"}

  defp start_instance!(id, label, limits, dir, clock) do
    sup =
      start_supervised!(
        {Instance,
         id: id,
         scope: @scope,
         limits: limits,
         spool_dir: Path.join(dir, label),
         clock: {ManualClock, clock},
         reserve_ttl: 50}
      )

    inst = Instance.handle(sup)
    :ok = Instance.subscribe(inst)
    inst
  end

  defp owner do
    pid = spawn(fn -> receive do: (:never -> :ok) end)
    on_exit(fn -> Process.exit(pid, :kill) end)
    pid
  end

  defp lines(path), do: path |> File.read!() |> String.split("\n", trim: true)

  test "killing A's authority fences A while B serves; stopping A leaves B as it was", %{
    tmp_dir: dir
  } do
    ca = start_supervised!({ManualClock, id: :clock_a})
    cb = start_supervised!({ManualClock, id: :clock_b})

    a = start_instance!(:gw_a, "A", %{slots: 2, units: 10}, dir, ca)
    b = start_instance!(:gw_b, "B", %{slots: 3, units: 20}, dir, cb)
    tag_a = a.tag

    # Same human scope, separate everything else.
    assert Instance.meta(a).scope == Instance.meta(b).scope
    assert Instance.meta(a).spool_dir != Instance.meta(b).spool_dir
    assert Instance.authority(a) != Instance.authority(b)
    assert Instance.snapshot(a).limits == %{slots: 2, units: 10}
    assert Instance.snapshot(b).limits == %{slots: 3, units: 20}
    assert Instance.instance_id(a) != Instance.instance_id(b)
    assert byte_size(Instance.instance_id(a)) == 16

    # B serves a dispatched request.
    ob = owner()
    assert {:ok, gb} = Instance.reserve(b, "op-1", ob, 4)
    assert {:ok, ^gb} = Instance.authorize(b, gb)

    # A: the same op id (separate ledger), dispatched, plus a reserved grant.
    # The authority armed TTL timers for both on A's clock.
    [oa1, oa2] = [owner(), owner()]
    assert {:ok, ga1} = Instance.reserve(a, "op-1", oa1, 3)
    assert {:ok, ^ga1} = Instance.authorize(a, ga1)
    assert {:ok, ga2} = Instance.reserve(a, "op-2", oa2, 2)

    assert [{50, {:telelem_reservation_ttl, ^ga1}}, {50, {:telelem_reservation_ttl, ^ga2}}] =
             ManualClock.pending(ca)

    assert [] == ManualClock.advance(ca, 30)
    assert ManualClock.pending(cb) == [{50, {:telelem_reservation_ttl, gb}}]

    assert %{incarnation: 1, active: 2, reserved_units: 2, encumbered_units: 3} =
             Instance.snapshot(a)

    b_auth = Instance.authority(b)
    b_snap = Instance.snapshot(b)
    assert %{incarnation: 1, active: 1, encumbered_units: 4, spent_units: 0} = b_snap

    # Kill A's authority. Monitor the old pid first.
    old_auth = Instance.authority(a)
    Process.monitor(old_auth)
    Process.exit(old_auth, :kill)
    assert_receive {:DOWN, _, :process, ^old_auth, :killed}, @t

    # The fence retires the never-dispatched grant and holds the dispatched one.
    assert_receive {:telelem_admission, ^tag_a, {:fenced, 2, %{released: [^ga2], held: [^ga1]}}},
                   @t

    assert_receive {:telelem_admission, ^tag_a, {:authority_up, new_auth, 2}}, @t
    assert new_auth != old_auth and Instance.authority(a) == new_auth

    assert Supervisor.which_children(a.sup) == [
             {:authority, new_auth, :worker, [Telelem.Admission.Authority]}
           ]

    # The successor re-monitors the held grant's owner and sees it die exactly once.
    Process.exit(oa1, :kill)
    assert_receive {:telelem_admission, ^tag_a, {:owner_down, ^oa1, [{^ga1, {:ok, ^ga1}}]}}, @t

    snap_a = Instance.snapshot(a)
    assert %{incarnation: 2, active: 0, reserved_units: 0, spent_units: 0} = snap_a
    # The dispatched spend may be billed: the owner's death does not refund it.
    assert snap_a.encumbered_units == 3
    assert snap_a.grants[ga1].state == :unresolved
    assert snap_a.grants[ga2].state == :released

    # B was untouched: same authority, owner and balances.
    assert Instance.authority(b) == b_auth
    assert Process.alive?(ob)
    assert Instance.snapshot(b) == b_snap

    # A new hold in A's incarnation 2.
    oa3 = owner()
    assert {:ok, ga3} = Instance.reserve(a, "op-3", oa3, 2)
    assert Instance.incarnation(a) == 2
    assert {iid, 2, _} = ga3
    assert iid == Instance.instance_id(a) and iid != Instance.instance_id(b)

    # Late timers armed by incarnation 1 reach incarnation 2 (the manual clock
    # resolves the destination at fire time) and are fenced.
    assert [
             {{:telelem_reservation_ttl, ^ga1}, ^new_auth},
             {{:telelem_reservation_ttl, ^ga2}, ^new_auth}
           ] = ManualClock.advance(ca, 20)

    assert_receive {:telelem_admission, ^tag_a, {:timer, ^ga1, {:error, :stale_incarnation}}}, @t
    assert_receive {:telelem_admission, ^tag_a, {:timer, ^ga2, {:error, :stale_incarnation}}}, @t

    # Stale callbacks of incarnation 1's owners are rejected as well.
    assert {:error, :stale_incarnation} = Instance.settle(a, ga1, 0)
    assert {:error, :stale_incarnation} = Instance.cancel(a, ga2)
    assert {:error, :stale_incarnation} = Instance.authorize(a, ga2)

    snap_a = Instance.snapshot(a)

    assert %{active: 1, reserved_units: 2, encumbered_units: 3, stale_rejections: 5} = snap_a
    assert snap_a.grants[ga3].state == :reserved
    assert Process.alive?(oa3)

    # Fenced unresolved spend is resolved only by reconciliation.
    assert {:ok, ^ga1} = Instance.reconcile(a, ga1, 3)
    assert {:duplicate, ^ga1} = Instance.reconcile(a, ga1, 3)
    assert %{encumbered_units: 0, spent_units: 3, active: 1} = Instance.snapshot(a)

    # Stop A while B has work in flight. A's owner is not A's to stop.
    Process.monitor(new_auth)
    :ok = stop_supervised(:gw_a)
    assert_receive {:DOWN, _, :process, ^new_auth, :shutdown}, @t
    assert Process.alive?(oa3)
    assert {:error, :instance_unavailable} = Instance.authorize(a, ga3)

    # B still serves: the work in flight settles, and new work is admitted and settled.
    assert Process.alive?(ob)
    assert {:ok, ^gb} = Instance.settle(b, gb, 4)
    assert {:ok, gb2} = Instance.reserve(b, "op-2", owner(), 5)
    assert {:ok, ^gb2} = Instance.authorize(b, gb2)
    assert {:ok, ^gb2} = Instance.settle(b, gb2, 5)

    assert %{incarnation: 1, active: 0, encumbered_units: 0, spent_units: 9, authority: ^b_auth} =
             Instance.snapshot(b)

    # Spools are per instance.
    assert [_, _] = lines(Path.join([dir, "A", "authority.log"]))
    assert [_] = lines(Path.join([dir, "B", "authority.log"]))
    assert [a_receipt] = lines(Path.join([dir, "A", "receipts.log"]))
    assert a_receipt =~ "grant=#{inspect(ga1)}" and a_receipt =~ "actual=3"
    assert [_, _] = lines(Path.join([dir, "B", "receipts.log"]))
  end

  test "limits are per instance, reservation is all-or-none, duplicates are safe", %{
    tmp_dir: dir
  } do
    ca = start_supervised!({ManualClock, id: :clock_a})
    cb = start_supervised!({ManualClock, id: :clock_b})
    a = start_instance!(:gw_a, "A", %{slots: 1, units: 5}, dir, ca)
    b = start_instance!(:gw_b, "B", %{slots: 2, units: 8}, dir, cb)

    assert {:ok, _ga} = Instance.reserve(a, "op-x", owner(), 3)
    before = Instance.snapshot(a)

    # A has one slot: refusal holds nothing.
    assert {:error, :no_slot} = Instance.reserve(a, "op-y", owner(), 1)
    assert Instance.snapshot(a) == before

    # B, with the same scope and op ids, uses its own limits.
    assert {:ok, gx} = Instance.reserve(b, "op-x", owner(), 3)
    assert {:ok, _gy} = Instance.reserve(b, "op-y", owner(), 1)
    b_before = Instance.snapshot(b)
    assert %{active: 2, reserved_units: 4, available_units: 4} = b_before

    # Out of slots and units at once: refused, nothing held.
    assert {:error, :no_slot} = Instance.reserve(b, "op-z", owner(), 5)
    assert Instance.snapshot(b) == b_before

    # A second owner reusing an op id conflicts and holds nothing.
    assert {:error, :op_conflict} = Instance.reserve(b, "op-x", owner(), 3)
    assert Instance.snapshot(b) == b_before

    # Duplicate dispatch and settle are idempotent; conflicting late settle is rejected.
    assert {:ok, ^gx} = Instance.authorize(b, gx)
    assert {:duplicate, ^gx} = Instance.authorize(b, gx)
    assert {:ok, ^gx} = Instance.settle(b, gx, 3)
    assert {:duplicate, ^gx} = Instance.settle(b, gx, 3)
    assert {:error, :settle_conflict} = Instance.settle(b, gx, 2)
    assert {:duplicate, ^gx} = Instance.cancel(b, gx)

    assert %{active: 1, reserved_units: 1, encumbered_units: 0, spent_units: 3} =
             Instance.snapshot(b)

    # Units are all-or-none too: 8 - 3 spent - 1 held = 4 available.
    assert {:error, :insufficient_units} = Instance.reserve(b, "op-z", owner(), 5)

    assert %{active: 1, reserved_units: 1} = Instance.snapshot(b)
    assert Instance.snapshot(a) == before
  end
end
