defmodule Telelem.InstanceVolatileSpoolTest do
  @moduledoc """
  Spool-free sandbox rehearsal authority (`authority_spool: :none_sandbox_rehearsal`).

    * V1: with the opt-in, no process of the instance makes a `File`, `:file` or
      `:prim_file` call across init, reserve, authorize, settle, cancel, owner
      death, TTL expiry, an authority restart and stop. A default instance driven
      the same way, traced the same way, does make them (control).
    * V2: coverage marks the missing spool and reports prior instances and prior
      exposure as `:unknown`, in every incarnation and after a parent restart.
    * V3: grant accounting and fencing match a default instance step for step.
    * V4: the option is exclusive with `:spool_dir` and accepts one value only.
    * V5: default meta and coverage keys are unchanged.
    * V6: with the opt-in, settle and reconcile build no receipt line: an
      `op_id` whose `Inspect` implementation reports each call
      (`Telelem.Test.InspectProbe`) is never inspected. A default instance
      inspects it for both and writes the same receipt lines as before (control).

  Tracing uses an isolated `:trace` session (OTP 27+), so it does not affect
  other tests. No sleeps: ordering comes from monitors, admission observations
  and the manual clock.

      scripts/mix test test/telelem/instance_volatile_spool_test.exs
  """
  use ExUnit.Case, async: true

  alias Telelem.Instance
  alias Telelem.Instance.ManualClock

  @moduletag :tmp_dir
  @t 1_000

  defmodule NoTransport do
    @moduledoc false
    @behaviour Telelem.Instance.Transport
    def checkout(_, _), do: {:error, :not_used}
    def dispatch(_, _), do: {:error, :not_used}
    def close(_), do: :ok
  end

  defp opts(id, clock, spool, extra \\ []) do
    [
      id: id,
      scope: %{route: "chat", tenant: "acme"},
      limits: %{slots: 2, units: 10},
      transport: {NoTransport, nil},
      clock: {ManualClock, clock},
      reserve_ttl: 50
    ] ++ spool ++ extra
  end

  @volatile [authority_spool: :none_sandbox_rehearsal]

  defp up!(sup) do
    inst = Instance.handle(sup)
    :ok = Instance.subscribe(inst)
    inst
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

  # Drives every authority path that wrote the M1 spool or that runs a ledger
  # transition. Returns a list of {step, comparable snapshot} for V3.
  defp drive!(inst, clock) do
    tag = inst.tag
    o1 = owner()
    o2 = owner()
    o3 = owner()

    {:ok, g1} = Instance.reserve(inst, "op-1", o1, 4)
    {:duplicate, ^g1} = Instance.reserve(inst, "op-1", o1, 4)
    {:ok, ^g1} = Instance.authorize(inst, g1)
    {:ok, ^g1} = Instance.settle(inst, g1, 3)
    s1 = view(inst)

    # All-or-none: 7 units fit, a further 1 does not.
    {:ok, g2} = Instance.reserve(inst, "op-2", o2, 7)
    {:error, _} = Instance.reserve(inst, "op-x", o3, 1)
    {:ok, ^g2} = Instance.cancel(inst, g2)

    # TTL expiry of a reserved grant.
    {:ok, g3} = Instance.reserve(inst, "op-3", o3, 2)
    ManualClock.advance(clock, 50)
    assert_receive {:telelem_admission, ^tag, {:timer, ^g3, {:ok, ^g3}}}, @t
    s2 = view(inst)

    # Dispatched work across an authority restart: held, then unresolved on
    # owner death, then reconciled. A reserved grant is retired at the fence.
    {:ok, g4} = Instance.reserve(inst, "op-4", o1, 3)
    {:ok, ^g4} = Instance.authorize(inst, g4)
    {:ok, g5} = Instance.reserve(inst, "op-5", o2, 1)
    old = Instance.authority(inst)
    kill!(old)
    assert_receive {:telelem_admission, ^tag, {:fenced, 2, %{released: [^g5], held: [^g4]}}}, @t
    assert_receive {:telelem_admission, ^tag, {:authority_up, _, 2}}, @t
    assert {:error, :stale_incarnation} = Instance.cancel(inst, g5)
    s3 = view(inst)

    kill!(o1)
    assert_receive {:telelem_admission, ^tag, {:owner_down, ^o1, [{^g4, {:ok, ^g4}}]}}, @t
    s4 = view(inst)
    {:ok, ^g4} = Instance.reconcile(inst, g4, 2)
    s5 = view(inst)

    [settled: s1, expired: s2, fenced: s3, unresolved: s4, reconciled: s5]
  end

  # Snapshot without instance-specific identities; grants keyed by op id.
  defp view(inst) do
    snap = Instance.snapshot(inst)

    grants =
      Map.new(snap.grants, fn {{_iid, inc, seq}, g} ->
        {g.op_id, {inc, seq, g.state, g.units, g.actual}}
      end)

    snap
    |> Map.drop([:instance_id, :authority, :coverage, :grants])
    |> Map.put(:grants, grants)
  end

  # Starts the instance from this (traced, set_on_spawn) process, drives it and
  # stops it; returns the file-module calls made by any process other than self().
  defp traced_run(spool, clock_id) do
    clock = start_supervised!({ManualClock, id: clock_id})
    me = self()
    session = :trace.session_create(:volatile_spool_test, me, [])

    try do
      for m <- [File, :file, :prim_file],
          do: :trace.function(session, {m, :_, :_}, true, [:local])

      1 = :trace.process(session, me, true, [:call, :set_on_spawn])

      {:ok, sup} = Instance.start_link(opts(:gw, clock, spool))
      inst = up!(sup)
      views = drive!(inst, clock)
      coverage = Instance.snapshot(inst).coverage
      :ok = Supervisor.stop(sup)

      1 = :trace.process(session, me, false, [:call, :set_on_spawn])
      ref = :trace.delivered(session, :all)
      assert_receive {:trace_delivered, :all, ^ref}, @t
      {collect(me, []), views, coverage}
    after
      :trace.session_destroy(session)
    end
  end

  defp collect(me, acc) do
    receive do
      {:trace, pid, :call, {m, f, args}} when pid != me ->
        collect(me, [{pid, m, f, length(args)} | acc])

      {:trace, ^me, :call, _} ->
        collect(me, acc)
    after
      0 -> Enum.reverse(acc)
    end
  end

  test "V1/V3: a rehearsal instance makes no file call; default makes them; accounting matches",
       %{tmp_dir: dir} do
    spool_dir = Path.join(dir, "m1")

    {m1_calls, m1_views, m1_cov} = traced_run([spool_dir: spool_dir], :clock_m1)
    {v_calls, v_views, v_cov} = traced_run(@volatile, :clock_v)

    # Control: the same trace sees the M1 spool writes.
    assert Enum.any?(m1_calls, &match?({_, :file, :write_file, _}, &1))
    assert Enum.any?(m1_calls, &match?({_, :file, :make_dir, _}, &1))
    assert ["authority.log", "receipts.log"] = File.ls!(spool_dir) |> Enum.sort()
    assert %{prior_exposure: :no_prior_instance_in_spool} = m1_cov

    # Opt-in: no process of the instance touched a file module.
    assert v_calls == []
    assert File.ls!(dir) == ["m1"]

    assert %{spool: :none_sandbox_rehearsal, prior_exposure: :unknown} = v_cov

    # Same ledger observations at every step (grant ids differ only by instance).
    assert v_views == m1_views

    assert %{spent_units: 5, encumbered_units: 0, active: 0, incarnation: 2} =
             v_views[:reconciled]
  end

  test "V2: coverage is unknown in every incarnation and after a parent restart" do
    clock = start_supervised!({ManualClock, id: :clock})

    child = Supervisor.child_spec({Instance, opts(:gw, clock, @volatile, max_restarts: 1)}, [])

    parent =
      start_supervised!(%{
        id: :parent,
        type: :supervisor,
        start: {Supervisor, :start_link, [[child], [strategy: :one_for_one, max_restarts: 5]]}
      })

    [{:gw, sup1, _, _}] = Supervisor.which_children(parent)
    inst1 = up!(sup1)
    tag1 = inst1.tag
    iid1 = Base.encode16(Instance.instance_id(inst1), case: :lower)

    expected = fn iid ->
      %{
        instance_id: iid,
        ledger: :volatile,
        covers: :this_instance_life,
        spool: :none_sandbox_rehearsal,
        settlement_log: :not_recorded,
        prior_instances: :unknown,
        prior_exposure: :unknown
      }
    end

    # First life: no spool, so "no prior instance" cannot be claimed.
    assert Instance.snapshot(inst1).coverage == expected.(iid1)
    assert %{spool_dir: nil, authority_spool: :none_sandbox_rehearsal} = Instance.meta(inst1)

    smon = Process.monitor(sup1)
    kill!(Instance.authority(inst1))
    assert_receive {:telelem_admission, ^tag1, {:authority_up, _, 2}}, @t
    assert Instance.snapshot(inst1).coverage == expected.(iid1)

    kill!(Instance.authority(inst1))
    assert_receive {:DOWN, ^smon, :process, ^sup1, :shutdown}, @t

    sup2 = restarted_child!(parent, :gw, sup1)
    inst2 = up!(sup2)
    iid2 = Base.encode16(Instance.instance_id(inst2), case: :lower)
    assert iid2 != iid1
    assert Instance.snapshot(inst2).coverage == expected.(iid2)
  end

  test "V4: :authority_spool is exclusive with :spool_dir and has one accepted value",
       %{tmp_dir: dir} do
    clock = start_supervised!({ManualClock, id: :clock})

    for {spool, msg} <- [
          {[spool_dir: dir, authority_spool: :none_sandbox_rehearsal], ~r/exclusive/},
          {[authority_spool: :none], ~r/must be :none_sandbox_rehearsal/},
          {[authority_spool: true], ~r/must be :none_sandbox_rehearsal/},
          {[authority_spool: nil], ~r/must be :none_sandbox_rehearsal/}
        ] do
      assert {:error, {{%ArgumentError{message: m}, _}, _}} =
               start_supervised({Instance, opts(:gw, clock, spool)})

      assert m =~ msg
    end

    # Neither option: the same missing-key failure as before.
    assert {:error, {{%KeyError{key: :spool_dir}, _}, _}} =
             start_supervised({Instance, opts(:gw, clock, [])})

    assert File.ls!(dir) == []
  end

  test "V5: default meta and coverage keep their M1 shape", %{tmp_dir: dir} do
    clock = start_supervised!({ManualClock, id: :clock})
    spool_dir = Path.join(dir, "d")
    inst = up!(start_supervised!({Instance, opts(:gw, clock, spool_dir: spool_dir)}))

    meta = Instance.meta(inst)

    assert Map.keys(meta) |> Enum.sort() ==
             Enum.sort([
               :id,
               :instance_id,
               :tag,
               :scope,
               :limits,
               :spool_dir,
               :transport,
               :clock,
               :reserve_ttl
             ])

    assert meta.spool_dir == spool_dir

    assert Instance.snapshot(inst).coverage == %{
             instance_id: Base.encode16(Instance.instance_id(inst), case: :lower),
             ledger: :volatile,
             covers: :this_instance_life,
             prior_instances: 0,
             prior_exposure: :no_prior_instance_in_spool
           }

    assert [_] =
             File.read!(Path.join(spool_dir, "authority.log")) |> String.split("\n", trim: true)
  end

  # Settles one grant directly and reconciles another after owner death, with
  # `InspectProbe` op ids. The authority replies after building any receipt
  # line, and its probe message precedes that reply, so `assert_received` /
  # `refute_received` right after each call needs no wait.
  defp settle_and_reconcile_probes!(inst, expect_inspect?) do
    tag = inst.tag
    me = self()
    o1 = owner()
    o2 = owner()

    probe_check = fn label ->
      if expect_inspect?,
        do: assert_received({:telelem_inspect_probe, ^label}),
        else: refute_received({:telelem_inspect_probe, _})
    end

    {:ok, g1} = Instance.reserve(inst, %Telelem.Test.InspectProbe{to: me, label: :settle}, o1, 4)
    {:ok, ^g1} = Instance.authorize(inst, g1)
    refute_received {:telelem_inspect_probe, _}
    {:ok, ^g1} = Instance.settle(inst, g1, 3)
    probe_check.(:settle)

    {:ok, g2} =
      Instance.reserve(inst, %Telelem.Test.InspectProbe{to: me, label: :reconcile}, o2, 2)

    {:ok, ^g2} = Instance.authorize(inst, g2)
    kill!(o2)
    assert_receive {:telelem_admission, ^tag, {:owner_down, ^o2, [{^g2, {:ok, ^g2}}]}}, @t
    refute_received {:telelem_inspect_probe, _}
    {:ok, ^g2} = Instance.reconcile(inst, g2, 1)
    probe_check.(:reconcile)

    refute_received {:telelem_inspect_probe, _}
    {g1, g2}
  end

  test "V6: rehearsal settle/reconcile build no receipt (op_id never inspected); M1 does",
       %{tmp_dir: dir} do
    clock = start_supervised!({ManualClock, id: :clock})
    spool_dir = Path.join(dir, "m1")

    # Control (default M1): both receipts format op_id via Inspect, byte for byte as before.
    m1 = up!(start_supervised!({Instance, opts(:m1, clock, spool_dir: spool_dir)}, id: :m1))
    {g1, g2} = settle_and_reconcile_probes!(m1, true)

    assert File.read!(Path.join(spool_dir, "receipts.log")) ==
             "grant=#{inspect(g1)} op=#InspectProbe<settle> units=4 actual=3\n" <>
               "grant=#{inspect(g2)} op=#InspectProbe<reconcile> units=2 actual=1\n"

    # Rehearsal: same transitions, no Inspect call on op_id, no file.
    v = up!(start_supervised!({Instance, opts(:v, clock, @volatile)}, id: :v))
    _ = settle_and_reconcile_probes!(v, false)

    assert %{spent_units: 4, encumbered_units: 0, active: 0} = Instance.snapshot(v)
    assert File.ls!(dir) == ["m1"]
  end

  defp restarted_child!(parent, id, old, n \\ 1_000) do
    case List.keyfind(Supervisor.which_children(parent), id, 0) do
      {^id, pid, _, _} when is_pid(pid) and pid != old -> pid
      _ when n > 0 -> restarted_child!(parent, id, old, n - 1)
      other -> flunk("parent did not restart #{inspect(id)}: #{inspect(other)}")
    end
  end
end
