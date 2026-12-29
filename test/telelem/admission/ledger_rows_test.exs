defmodule Telelem.Admission.LedgerRowsTest do
  @moduledoc """
  The committed ledger is stored as one row per grant, and a step writes only its own.

    * Property: over random schedules, the rows always give back exactly the ledger, also if
      the rows to delete are never deleted, as after a kill.
    * A killed authority's successor ignores and deletes such rows. The kill itself is
      simulated: the test puts the deleted rows back.
    * With 4,000 held grants, a step hands ETS as many words as with 128. This counts work;
      it measures no time.
    * A reader in another process never sees half a step.

  `Telelem.AdmissionModelTest` compares a real, killed authority with the reference model.

      scripts/mix test test/telelem/admission/ledger_rows_test.exs
  """
  use ExUnit.Case, async: true
  use ExUnitProperties

  alias Telelem.Admission.{Authority, Ledger}
  alias Telelem.Instance
  alias Telelem.Instance.Directory

  @t 1_000

  # -- property ----------------------------------------------------------------

  property "the rows give back the ledger, with or without the deletions" do
    check all slots <- integer(1..6),
              units <- integer(5..200),
              keep <- member_of([:infinity, 1, 2, 5]),
              cmds <- list_of(command_gen(), max_length: 150),
              max_runs: 300 do
      new = Ledger.new(%{slots: slots, units: units}, Ledger.new_instance_id(), keep)

      cmds
      |> Enum.with_index()
      |> Enum.reduce({new, %{}, %{}}, fn {cmd, op}, {old, clean, dirty} ->
        case step(cmd, op, old) do
          {:ok, l, moved} ->
            {totals, rows, removed} = Ledger.to_rows(old, l, moved)
            assert {%{}, %{}, true} = {totals.grants, totals.ops, :queue.is_empty(totals.closed)}
            clean = clean |> Map.merge(Map.new(rows)) |> Map.drop(removed)
            dirty = Map.merge(dirty, Map.new(rows))

            assert {from_clean, []} = Ledger.from_rows(totals, Map.to_list(clean))
            assert plain(from_clean) == plain(l)
            assert map_size(clean) == map_size(l.grants) + :queue.len(l.closed)

            assert {from_dirty, left_over} = Ledger.from_rows(totals, Map.to_list(dirty))
            assert plain(from_dirty) == plain(l)
            assert Map.drop(dirty, left_over) == clean
            {l, clean, dirty}

          :unchanged ->
            {old, clean, dirty}
        end
      end)
    end
  end

  # A grant is named by its age: 0 is the newest.
  defp command_gen do
    age = integer(0..6)

    frequency([
      {6, tuple({constant(:reserve), integer(1..3)})},
      {4, tuple({constant(:authorize), age})},
      {2, tuple({constant(:cancel), age})},
      {1, tuple({constant(:expire), age})},
      {2, tuple({constant(:settle), age, integer(0..4)})},
      {2, tuple({constant(:reconcile), age, integer(0..4)})},
      {2, tuple({constant(:owner_down), age})},
      {1, constant(:next_incarnation)}
    ])
  end

  defp step({:reserve, units}, op, l), do: moved(Ledger.reserve(l, op, :owner, units))

  defp step(:next_incarnation, _op, l) do
    {l, fence} = Ledger.next_incarnation(l)
    {:ok, l, fence.released}
  end

  defp step(cmd, _op, l) do
    [name, age | args] = Tuple.to_list(cmd)

    case l.grants |> Map.keys() |> Enum.sort(:desc) |> Enum.at(age) do
      nil -> :unchanged
      gid -> moved(apply(Ledger, name, [l, gid | args]))
    end
  end

  defp moved({:ok, gid, l}), do: {:ok, l, [gid]}
  defp moved({_, _, _}), do: :unchanged

  # Two equal queues can differ in shape.
  defp plain(l), do: %{l | closed: :queue.to_list(l.closed)}

  # -- kill --------------------------------------------------------------------

  test "rows a killed authority did not delete: no unit returns, and the successor deletes them" do
    inst = start!(%{slots: 3, units: 20}, 1)
    :ok = Instance.subscribe(inst)
    tag = inst.tag
    first = Instance.authority(inst)
    [o1, o2] = for _ <- 1..2, do: owner()

    [a, b] = for op <- [:a, :b], do: dispatch!(first, op, o1, 2)
    {:ok, reserved} = Authority.reserve(first, :reserved, o2, 3)
    {:ok, ^a} = Authority.cancel(first, a)
    before = rows(inst)

    # b finishes, which removes a. A kill before the deletion leaves the rows of a.
    {:ok, ^b} = Authority.cancel(first, b)
    committed = Directory.ledger(inst.table)
    deleted = before -- rows(inst)
    deleted = for {key, _} = row <- deleted, :ets.lookup(table(inst), key) == [], do: row

    assert [{^a, %{state: :unresolved}}, {{:finished, 1}, ^a}] =
             Enum.sort_by(deleted, &tuple_size(elem(&1, 0)), :desc)

    true = :ets.insert(table(inst), deleted)
    assert plain(Directory.ledger(inst.table)) == plain(committed)

    kill!(first)
    fence = %{released: [reserved], held: []}
    assert_receive {:telelem_admission, ^tag, {:fenced, 2, ^fence}}, @t
    assert_receive {:telelem_admission, ^tag, {:authority_up, second, 2}}, @t

    snap = Authority.snapshot(second)
    assert Map.keys(snap.grants) == [reserved]
    assert %{active: 0, encumbered_units: 4, reserved_units: 0, available_units: 16} = snap
    assert %{unresolved: 2, unresolved_units: 4, released: 0} = snap.folded
    assert Authority.reconcile(second, a, 0) == {:error, :unknown_grant}
    assert Ledger.consistent?(Directory.ledger(inst.table))
    assert [_, _] = rows(inst)
  end

  test "an authority killed after each step of a request: the same grants and units" do
    steps = [
      &Authority.reserve(&1, :op, &2, 4),
      fn auth, _ -> Authority.authorize(auth, only(auth)) end,
      fn auth, _ -> Authority.cancel(auth, only(auth)) end,
      fn auth, _ -> Authority.settle(auth, only(auth), 3) end
    ]

    want = [
      %{active: 0, encumbered_units: 0, spent_units: 0, available_units: 10},
      %{active: 1, encumbered_units: 4, spent_units: 0, available_units: 6},
      %{active: 0, encumbered_units: 4, spent_units: 0, available_units: 6},
      %{active: 0, encumbered_units: 0, spent_units: 3, available_units: 7}
    ]

    for {want, done} <- Enum.with_index(want, 1), keep <- [:infinity, 1] do
      inst = start!(%{slots: 2, units: 10}, keep)
      :ok = Instance.subscribe(inst)
      tag = inst.tag
      auth = Instance.authority(inst)
      pid = owner()
      for f <- Enum.take(steps, done), do: assert({:ok, _} = f.(auth, pid))

      kill!(auth)
      assert_receive {:telelem_admission, ^tag, {:authority_up, next, 2}}, @t
      snap = Authority.snapshot(next)
      assert Map.take(snap, Map.keys(want)) == want
      assert map_size(snap.grants) == 1
    end
  end

  # -- work per step -------------------------------------------------------------

  test "a step gives ETS as many words with 4,000 held grants as with 128" do
    [few, many] = for held <- [128, 4_000], do: words_per_step(held)
    assert few == many
  end

  # Every ETS call of the authority during one request, as `{function, words}`: what it
  # passes plus what it gets back.
  defp words_per_step(held) do
    inst = start!(%{slots: held + 1, units: 100_000}, 64)
    auth = Instance.authority(inst)
    ledger = table(inst)
    holder = owner()
    for op <- 1..held, do: dispatch!(auth, op, holder, 1)
    # Fill the finished grants, so that the measured request also removes one.
    for op <- 1..70, do: {:ok, _} = Authority.cancel(auth, dispatch!(auth, -op, holder, 1))

    session = :trace.session_create(:ledger_rows, self(), [])
    on_exit(fn -> :trace.session_destroy(session) end)
    true = :trace.function(session, {:ets, :_, :_}, [{:_, [], [{:return_trace}]}], [:global]) > 0
    1 = :trace.process(session, auth, true, [:call])

    last = owner()
    :ok = Instance.subscribe(inst)
    tag = inst.tag

    {:ok, gid} = Authority.reserve(auth, 0, last, 1)
    reserve = words!(session, auth, ledger)
    {:ok, ^gid} = Authority.authorize(auth, gid)
    authorize = words!(session, auth, ledger)
    kill!(last)
    assert_receive {:telelem_admission, ^tag, {:owner_down, ^last, [{^gid, {:ok, ^gid}}]}}, @t
    [reserve: reserve, authorize: authorize, owner_down: words!(session, auth, ledger)]
  end

  # The words of one step, which must write the ledger and never scan it: a scan costs
  # time however little it returns.
  defp words!(session, auth, ledger) do
    calls = traced(session, auth)
    on_ledger = for {:call, f, [^ledger | _]} <- calls, do: f
    assert [:insert | deletes] = on_ledger
    assert Enum.all?(deletes, &(&1 == :delete))
    calls |> Enum.map(fn {_, _, term} -> :erts_debug.flat_size(term) end) |> Enum.sum()
  end

  defp traced(session, pid) do
    ref = :trace.delivered(session, pid)
    collect(pid, ref, [])
  end

  defp collect(pid, ref, acc) do
    receive do
      {:trace, ^pid, :call, {:ets, f, args}} -> collect(pid, ref, [{:call, f, args} | acc])
      {:trace, ^pid, :return_from, {:ets, f, _}, r} -> collect(pid, ref, [{:return, f, r} | acc])
      {:trace_delivered, ^pid, ^ref} -> Enum.reverse(acc)
    after
      @t -> flunk("no end of the trace")
    end
  end

  # -- readers -------------------------------------------------------------------

  test "another process reads a whole ledger while the authority works" do
    inst = start!(%{slots: 301, units: 100_000}, 5)
    auth = Instance.authority(inst)
    pid = owner()
    for op <- 1..300, do: dispatch!(auth, op, pid, 1)

    reader = Task.async(fn -> read(inst.table, 0) end)
    for op <- 301..2_300, do: {:ok, _} = Authority.cancel(auth, dispatch!(auth, op, pid, 1))
    send(reader.pid, :stop)

    assert Task.await(reader) > 0
    assert Ledger.consistent?(Directory.ledger(inst.table))
  end

  defp read(table, n) do
    assert Ledger.consistent?(Directory.ledger(table))

    receive do
      :stop -> n + 1
    after
      0 -> read(table, n + 1)
    end
  end

  # -- helpers -------------------------------------------------------------------

  defp start!(limits, keep) do
    opts = [
      id: make_ref(),
      limits: limits,
      keep_closed: keep,
      authority_spool: :none_sandbox_rehearsal
    ]

    Instance.handle(start_supervised!({Instance, opts}))
  end

  defp table(inst), do: :ets.lookup_element(inst.table, :ledger_table, 2)
  defp rows(inst), do: :ets.select(table(inst), [{{:_, :_}, [], [:"$_"]}])

  defp only(auth) do
    [gid] = Map.keys(Authority.snapshot(auth).grants)
    gid
  end

  defp dispatch!(auth, op, owner, units) do
    {:ok, gid} = Authority.reserve(auth, op, owner, units)
    {:ok, ^gid} = Authority.authorize(auth, gid)
    gid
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
