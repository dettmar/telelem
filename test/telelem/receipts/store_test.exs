defmodule Telelem.Receipts.StoreTest do
  @moduledoc """
  M2a §2 evidence store: one atomic fixed-key publication per accepted
  record, hard pending bound, sequenced sole-writer evidence, producer and
  store death, retention, invalid data, and authenticated tenant reads.

  Determinism: a suspended store (`:sys.suspend/1`) cannot sweep, so the
  pending table size (`:ets.info/2`) is exactly the number of published,
  unswept records. Synchronous `Store.stats/1`/`lookup/3` sweep first.
  Process deaths use `Process.exit(pid, :kill)` at explicit, acknowledged
  points and wait for `:DOWN`.

  Rerun: scripts/mix test test/telelem/receipts --seed 0 --warnings-as-errors
  """
  use ExUnit.Case, async: true
  use ExUnitProperties

  alias Telelem.Receipts.{Producer, Receipt, Store, Writer}

  @marker "SYNTHETIC-MARKER-c41d"
  @principal %{
    tenant_id: "local",
    subject_id: "operator",
    mode: :sandbox,
    permissions: MapSet.new([:receipt_read])
  }

  defp ev(request, kind, overrides \\ []) do
    Map.merge(
      %{
        tenant_id: "local",
        request_id: request,
        route_rev: 1,
        attempt: if(kind == :ingress, do: 0, else: 1),
        deployment_id: if(kind == :ingress, do: :none, else: "a"),
        at_ms: 0,
        kind: kind,
        outcome: if(kind == :terminal, do: :done, else: :none),
        exposure: :none
      },
      Map.new(overrides)
    )
  end

  defp start(opts \\ []) do
    store = start_supervised!({Store, Keyword.merge([mode: :sandbox], opts)})
    {store, Store.producer(store)}
  end

  defp open(p, request, tenant \\ "local") do
    {:ok, w} = Writer.open(p, tenant, request)
    w
  end

  # Record and assert the result; returns the advanced writer.
  defp rec(w, result, kind, overrides \\ []) do
    {tenant, request} = w.key
    assert {^result, w} = Writer.record(w, ev(request, kind, [tenant_id: tenant] ++ overrides))
    w
  end

  defp ok(w, kind, overrides \\ []), do: rec(w, :ok, kind, overrides)

  defp pending(p), do: :ets.info(p.table, :size)

  defp lookup(store, request), do: Store.lookup(store, @principal, request)

  # Fill every free pending slot with ingresses of fresh requests.
  defp fill(p, prefix) do
    for i <- 1..p.max_pending, pending(p) < p.max_pending do
      ok(open(p, "#{prefix}#{i}"), :ingress)
    end
  end

  # A coordinator process that runs `steps` (fun(writer) -> writer) one at a
  # time on `:step`, acknowledging each with `{:stepped, n, result}`.
  defp coordinator(p, request) do
    test = self()

    pid =
      spawn(fn ->
        {:ok, w} = Writer.open(p, "local", request)
        send(test, {:opened, self(), w})
        loop(w, test, 1)
      end)

    ref = Process.monitor(pid)
    assert_receive {:opened, ^pid, w}
    {pid, ref, w}
  end

  defp loop(w, test, n) do
    receive do
      {:record, input} ->
        {result, w} = Writer.record(w, input)
        send(test, {:stepped, n, result})
        loop(w, test, n + 1)
    end
  end

  defp step(pid, input) do
    send(pid, {:record, input})
    assert_receive {:stepped, _, result}
    result
  end

  # A whole request: four events.
  defp short(p, request) do
    open(p, request)
    |> ok(:ingress)
    |> ok(:dispatch, exposure: :possible)
    |> ok(:commit)
    |> ok(:terminal)
  end

  # Sweeps, and checks what "Retention" in the store's docs promises, for the property on it.
  # It also checks the place of killed writers' requests. That is best effort, but sure here:
  # nothing is published during a sweep, so none misses a record.
  # `open` is `{id, events}` of each open request, `sweeps` the same with `:end | :kill` of
  # those that finished before each sweep, the latest sweep first.
  defp check_retention(store, max, open, sweeps) do
    events = Enum.sum_by(open, &elem(&1, 1)) + Enum.sum_by(List.flatten(sweeps), &elem(&1, 1))
    assert %{retained: retained, overflow: 0} = Store.stats(store)
    assert retained == min(events, max)

    left = fn id ->
      case lookup(store, id) do
        {:ok, %{events: found} = r} -> {length(found), r.completeness}
        {:error, :not_found} -> {0, :incomplete}
      end
    end

    for {id, n} <- open, do: assert(left.(id) == {n, :incomplete})

    Enum.reduce(sweeps, false, fn finished, later_lost? ->
      lost =
        for {id, n, how} <- finished do
          {found, completeness} = left.(id)
          assert completeness == if(how == :end and found == n, do: :complete, else: :incomplete)
          if later_lost?, do: assert(found == 0)
          found < n
        end

      later_lost? or Enum.any?(lost)
    end)
  end

  defp req({_, _, %Writer{key: {_, request}}}), do: request

  defp kill({pid, ref, _}) do
    Process.exit(pid, :kill)
    assert_receive {:DOWN, ^ref, :process, ^pid, :killed}
  end

  describe "atomic publication and pending bound" do
    test "admission is one insert; full pending overflows immediately and recovers" do
      {store, p} = start()
      :ok = :sys.suspend(store)

      results =
        for i <- 1..300 do
          {result, _} = Writer.record(open(p, "r#{i}"), ev("r#{i}", :ingress))
          result
        end

      assert Enum.take(results, 256) |> Enum.all?(&(&1 == :ok))
      assert Enum.drop(results, 256) |> Enum.all?(&(&1 == {:dropped, :overflow}))
      assert pending(p) == 256
      assert %{overflow: 44, loss?: true} = Producer.stats(p)

      :ok = :sys.resume(store)
      assert %{pending: 0, retained: 256, overflow: 44} = Store.stats(store)

      # Admission reopens once swept.
      ok(open(p, "late"), :ingress)
      assert %{pending: 0, retained: 257} = Store.stats(store)
      assert {:error, :not_found} = lookup(store, "r300")
    end

    test "holds exactly under concurrent writers" do
      {store, p} = start()
      :ok = :sys.suspend(store)

      results =
        for t <- 1..32 do
          Task.async(fn ->
            for i <- 1..100 do
              {:ok, w} = Writer.open(p, "local", "t#{t}_#{i}")
              {result, _} = Writer.record(w, ev("t#{t}_#{i}", :ingress))
              result
            end
          end)
        end
        |> Task.await_many(5_000)
        |> List.flatten()

      assert Enum.count(results, &(&1 == :ok)) == 256
      assert Enum.count(results, &(&1 == {:dropped, :overflow})) == 3_200 - 256
      assert pending(p) == 256

      :ok = :sys.resume(store)
      assert %{pending: 0, retained: 256, overflow: 2_944} = Store.stats(store)
    end

    test "failed admission and dead producers strand no slot" do
      {store, p} = start(max_pending: 8)
      :ok = :sys.suspend(store)

      # Eight coordinators publish one record each and die after publication;
      # four more die right after a failed (overflowing) attempt.
      published = for i <- 1..8, do: coordinator(p, "pub#{i}")
      for {pid, _, _} = c <- published, do: assert(step(pid, ev(req(c), :ingress)) == :ok)

      refused = for i <- 1..4, do: coordinator(p, "ref#{i}")

      for {pid, _, _} = c <- refused,
          do: assert(step(pid, ev(req(c), :ingress)) == {:dropped, :overflow})

      Enum.each(published ++ refused, &kill/1)
      assert pending(p) == 8

      :ok = :sys.resume(store)
      assert %{pending: 0, retained: 8, overflow: 4} = Store.stats(store)

      # Full capacity is available again: exactly eight more fit.
      :ok = :sys.suspend(store)
      assert length(fill(p, "again")) == 8
      assert {{:dropped, :overflow}, _} = Writer.record(open(p, "ninth"), ev("ninth", :ingress))
      :ok = :sys.resume(store)
      assert %{pending: 0, retained: 16} = Store.stats(store)
    end

    test "periodic sweep moves pending records without a read" do
      {store, p} = start(sweep_ms: 60_000)
      ok(open(p, "s1"), :ingress)
      assert pending(p) == 1
      send(store, :sweep)
      assert %{retained: 1} = :sys.get_state(store)
      assert pending(p) == 0
    end

    test "a sweep takes the first and the last slot, and only slots" do
      {store, p} = start(max_pending: 300, sweep_ms: 60_000)
      {:ok, e} = Telelem.Receipts.Event.new(ev("s", :ingress))

      # Slots 0 and 301 do not exist: nothing publishes there, and nothing is taken from there.
      for slot <- [300, 0, 1, 301, 150],
          do: true = :ets.insert_new(p.table, {slot, slot, {"local", "s"}, self(), 1, 0, e})

      assert %{pending: 2, retained: 3, rejected: 0} = Store.stats(store)
      assert [0, 301] = p.table |> :ets.tab2list() |> Enum.map(&elem(&1, 0)) |> Enum.sort()
    end

    # Counted in reductions, the VM's own measure of work, and not in time.
    test "the work of a sweep does not grow with the number of slots" do
      [small, large] =
        for max <- [1_024, 65_536] do
          opts = [mode: :sandbox, max_pending: max, sweep_ms: 60_000]
          store = start_supervised!({Store, opts}, id: max)
          p = Store.producer(store)

          work = fn n ->
            ok(open(p, "w#{n}"), :ingress)
            {:reductions, before} = Process.info(store, :reductions)
            assert %{pending: 0, retained: ^n} = Store.stats(store)
            {:reductions, now} = Process.info(store, :reductions)
            now - before
          end

          1..20 |> Enum.map(work) |> Enum.min()
        end

      assert large < 2 * small
      # To try every slot once would be more than this.
      assert large < 65_536
    end

    test "the pending table holds whole records, not messages" do
      # Awake: its first sweep is a minute away.
      {store, p} = start(sweep_ms: 60_000)
      :ok = :sys.suspend(store)
      ok(open(p, "m"), :ingress)
      assert {:message_queue_len, 0} = Process.info(store, :message_queue_len)
      assert pending(p) == 1
      :ok = :sys.resume(store)
    end
  end

  describe "sleep" do
    # A sweep that finds nothing puts the store to sleep. The long interval keeps its own
    # timers out of the test.
    defp asleep(opts \\ []) do
      {store, p} = start([sweep_ms: 60_000] ++ opts)
      send(store, :sweep)
      _ = :sys.get_state(store)
      assert Producer.asleep?(p)
      {store, p}
    end

    defp messages(store) do
      {:messages, messages} = Process.info(store, :messages)
      messages
    end

    test "an idle store only sweeps once a second; a record wakes it, is swept without a read, and it sleeps again" do
      {store, p} = start(sweep_ms: 1)
      session = :trace.session_create(:receipts_sleep, self(), [])
      1 = :trace.process(session, store, true, [:receive])
      assert quiet?(store, 1_000)
      assert Producer.asleep?(p)

      ok(open(p, "s1"), :ingress)
      # Awake for the sweep that takes the record and for the one that finds nothing.
      for m <- [:wake, :sweep, :sweep],
          do: assert_receive({:trace, ^store, :receive, ^m}, 1_000)

      assert quiet?(store, 0)
      # The slow sweep, which finds nothing and leaves it asleep.
      assert_receive {:trace, ^store, :receive, :sweep}, 2_000
      assert quiet?(store, 0)
      :trace.session_destroy(session)

      assert %{retained: 1} = :sys.get_state(store)
      assert pending(p) == 0 and Producer.asleep?(p)
    end

    # Regression (review of 0e8658b): the store had no timer at all here, so one producer
    # killed between its insert and its wake stopped all evidence until the next read.
    test "a killed producer's record in the last slot is swept without a read or a wake" do
      {store, p} = start(max_pending: 1, sweep_ms: 1)
      session = :trace.session_create(:receipts_full, self(), [])
      1 = :trace.process(session, store, true, [:receive])
      assert quiet?(store, 1_000)
      assert Producer.asleep?(p)

      # What the killed producer leaves: its row in the only slot, and no message.
      {:ok, e} = Telelem.Receipts.Event.new(ev("dead", :ingress))
      true = :ets.insert_new(p.table, {1, 1, {"local", "dead"}, self(), 1, 0, e})
      assert {{:dropped, :overflow}, _} = Writer.record(open(p, "full"), ev("full", :ingress))
      assert Producer.asleep?(p) and pending(p) == 1

      # The store's own timer, with nothing else sent to it: the slow sweep, then the short
      # interval until nothing is pending.
      for _ <- 1..2, do: assert_receive({:trace, ^store, :receive, :sweep}, 2_000)
      assert quiet?(store, 0)
      :trace.session_destroy(session)
      assert %{retained: 1} = :sys.get_state(store)
      assert pending(p) == 0

      # Publication works again. The overflow stays declared.
      ok(open(p, "next"), :ingress)
      assert {:ok, %{gaps: [:no_terminal]}} = lookup(store, "dead")
      assert {:ok, %{gaps: [:no_terminal]}} = lookup(store, "next")
      assert {:error, :not_found} = lookup(store, "full")
      assert %{overflow: 1, loss?: true} = Store.stats(store)
    end

    test "a record published between the last look at the table and the sleep keeps the store awake" do
      {store, p} = start(sweep_ms: 60_000)
      # The store saw an empty table. Then this record, whose producer sees no sleep to end:
      ok(open(p, "s1"), :ingress)
      assert messages(store) == []
      # The store's next step, exactly as its sweep makes it.
      refute Producer.sleep(p)
      refute Producer.asleep?(p)
      # Control: with nothing pending the same step does put it to sleep.
      Store.stats(store)
      assert Producer.sleep(p) and Producer.asleep?(p)
    end

    test "a wake that finds the slow timer already fired adds no second timer" do
      {store, p} = asleep()
      # As if it had fired: no timer, and its :sweep behind the wake in the mailbox.
      %{timer: slow} = :sys.get_state(store)
      true = is_integer(Process.cancel_timer(slow))
      :ok = :sys.suspend(store)
      ok(open(p, "s1"), :ingress)
      :ok = :sys.resume(store)
      assert %{timer: ^slow} = :sys.get_state(store)
      refute Producer.asleep?(p)

      send(store, :sweep)
      assert %{timer: timer, retained: 1} = :sys.get_state(store)
      assert timer != slow and is_integer(Process.read_timer(timer))
    end

    test "a read of a sleeping store sees every record published before it" do
      {store, p} = asleep()
      _ = open(p, "s1") |> ok(:ingress) |> ok(:terminal)
      assert {:ok, %{completeness: :complete, events: [_, _]}} = lookup(store, "s1")
      refute Producer.asleep?(p)
    end

    test "a producer killed before its wake strands nothing: a read sees the record, the next one wakes the store" do
      {:ok, e} = Telelem.Receipts.Event.new(ev("dead", :ingress))
      # What such a producer leaves: its row, and no message.
      leave = fn p -> :ets.insert_new(p.table, {1, 1, {"local", "dead"}, self(), 1, 0, e}) end

      {store, p} = asleep()
      true = leave.(p)
      assert Producer.asleep?(p) and messages(store) == []
      assert {:ok, %{gaps: [:no_terminal]}} = lookup(store, "dead")
      :ok = stop_supervised(Store)

      {store, p} = asleep()
      true = leave.(p)
      ok(open(p, "next"), :ingress)
      _ = :sys.get_state(store)
      refute Producer.asleep?(p)
      send(store, :sweep)
      assert %{retained: 2} = :sys.get_state(store)
      assert pending(p) == 0
    end

    test "a hanging store gets at most one bare :wake per pending slot" do
      {store, p} = asleep(max_pending: 8)
      %{timer: slow} = :sys.get_state(store)
      :ok = :sys.suspend(store)

      results =
        for i <- 1..20 do
          {result, _} = Writer.record(open(p, "r#{i}"), ev("r#{i}", :ingress))
          result
        end

      assert Enum.count(results, &(&1 == :ok)) == 8
      assert messages(store) == List.duplicate(:wake, 8)

      :ok = :sys.resume(store)
      assert %{pending: 0, retained: 8, overflow: 12} = Store.stats(store)
      refute Producer.asleep?(p)
      # One timer, whatever the number of wakes.
      %{timer: timer} = :sys.get_state(store)
      assert Process.read_timer(slow) == false and is_integer(Process.read_timer(timer))
      # Awake, it gets no more of them.
      :ok = :sys.suspend(store)
      ok(open(p, "late"), :ingress)
      assert messages(store) == []
      :ok = :sys.resume(store)
    end

    # Whether the traced store (sweep_ms: 1) receives no :sweep or :wake for 200 ms, after at
    # most `n` of them. Cancelling a timer of another scheduler gives it a reply from OTP,
    # `{ref, result}`, which is not counted.
    defp quiet?(store, n) do
      receive do
        {:trace, ^store, :receive, m} when m in [:sweep, :wake] ->
          n > 0 and quiet?(store, n - 1)
      after
        200 -> true
      end
    end
  end

  describe "coordinator death" do
    test "dies before publishing a terminal: no terminal, never complete" do
      {store, p} = start()
      c = {pid, _, _} = coordinator(p, "c1")
      assert step(pid, ev("c1", :ingress)) == :ok
      assert step(pid, ev("c1", :dispatch, exposure: :possible)) == :ok
      kill(c)

      assert {:ok, r} = lookup(store, "c1")
      assert r.completeness == :incomplete
      assert r.gaps == [:no_terminal]
      assert r.observed_outcome == :not_observed
      assert r.exposure == :unknown
      assert r.usage == :unknown
      assert %{pending: 0} = Store.stats(store)
    end

    test "dies right after atomic publication, before the sweep: the record is kept" do
      {store, p} = start()
      :ok = :sys.suspend(store)
      c = {pid, _, _} = coordinator(p, "c2")
      assert step(pid, ev("c2", :ingress)) == :ok
      assert step(pid, ev("c2", :terminal)) == :ok
      kill(c)
      assert pending(p) == 2

      :ok = :sys.resume(store)

      assert {:ok, %Receipt{completeness: :complete, gaps: [], observed_outcome: :done}} =
               lookup(store, "c2")
    end

    test "dies after a failed publication: the gap stays, no later terminal exists" do
      {store, p} = start(max_pending: 4)
      c = {pid, _, _} = coordinator(p, "c3")
      assert step(pid, ev("c3", :ingress)) == :ok
      Store.stats(store)

      :ok = :sys.suspend(store)
      fill(p, "f")
      assert step(pid, ev("c3", :dispatch)) == {:dropped, :overflow}
      # Marked before record/2 returned, while the store could not run.
      assert Producer.lost?(p, {"local", "c3"})
      kill(c)
      :ok = :sys.resume(store)

      assert {:ok, %{completeness: :incomplete, gaps: [:no_terminal, :loss]}} =
               lookup(store, "c3")
    end

    test "no second process can complete a dead coordinator's evidence" do
      {store, p} = start()
      c = {pid, _, w} = coordinator(p, "c4")
      assert step(pid, ev("c4", :ingress)) == :ok
      kill(c)

      # The dead coordinator's writer cannot be used by another process.
      assert {{:rejected, :not_owner}, ^w} = Writer.record(w, ev("c4", :terminal))

      # A new writer for the same request id is a conflicting second writer.
      w2 = open(p, "c4")
      _ = w2 |> ok(:ingress) |> ok(:terminal)

      assert {:ok, r} = lookup(store, "c4")
      assert r.completeness == :incomplete
      assert :writer_conflict in r.gaps
      assert :duplicate_sequence in r.gaps
      assert r.observed_outcome == :done
      assert r.exposure == :unknown
    end
  end

  describe "sequenced evidence" do
    test "full lifecycle with no loss is complete, in sequence order" do
      {store, p} = start()

      open(p, "r1")
      |> ok(:ingress, at_ms: 1)
      |> ok(:connect_refused, at_ms: 2)
      |> ok(:dispatch, attempt: 2, deployment_id: "b", at_ms: 3, exposure: :possible)
      |> ok(:commit, attempt: 2, deployment_id: "b", at_ms: 4, exposure: :possible)
      |> ok(:terminal, attempt: 2, deployment_id: "b", at_ms: 5, exposure: :possible)

      assert {:ok, r} = lookup(store, "r1")

      assert %Receipt{
               completeness: :complete,
               gaps: [],
               observed_outcome: :done,
               exposure: :possible,
               usage: :unknown
             } = r

      assert Enum.map(r.events, & &1.at_ms) == [1, 2, 3, 4, 5]
      # Sequence metadata is not an event field.
      assert Enum.all?(r.events, &(Map.keys(Map.from_struct(&1)) |> length() == 9))
      assert %{loss?: false} = Store.stats(store)
    end

    test "overflow before a subsequent terminal makes the terminal incomplete" do
      {store, p} = start(max_pending: 4)
      w = open(p, "r1") |> ok(:ingress)
      Store.stats(store)

      :ok = :sys.suspend(store)
      fill(p, "f")
      w = rec(w, {:dropped, :overflow}, :dispatch, exposure: :possible)
      assert Producer.lost?(p, {"local", "r1"})
      :ok = :sys.resume(store)
      Store.stats(store)

      _ = ok(w, :terminal)

      assert {:ok, r} = lookup(store, "r1")
      assert r.completeness == :incomplete
      assert r.gaps == [:missing_sequence, :reported_drop, :loss]
      assert r.observed_outcome == :done
      assert r.exposure == :unknown
      assert Enum.map(r.events, & &1.kind) == [:ingress, :terminal]
    end

    test "a rejected event consumes its sequence number and marks only its receipt" do
      {store, p} = start()
      _ = open(p, "ok") |> ok(:ingress) |> ok(:terminal)

      _ =
        open(p, "bad")
        |> ok(:ingress)
        |> rec({:rejected, {:invalid, :exposure}}, :commit, exposure: :maybe)
        |> rec({:rejected, {:invalid, :request}}, :commit, request_id: "other")
        |> ok(:terminal)

      assert {:ok, %{completeness: :complete}} = lookup(store, "ok")

      assert {:ok, %{gaps: [:missing_sequence, :reported_drop, :loss], exposure: :unknown}} =
               lookup(store, "bad")

      assert {:error, :not_found} = lookup(store, "other")
      assert %{rejected: 2} = Store.stats(store)
    end

    test "a stale writer copy produces a duplicate sequence" do
      {store, p} = start()
      w1 = open(p, "r1") |> ok(:ingress)
      _w2 = ok(w1, :dispatch)
      _ = ok(w1, :terminal)

      assert {:ok, %{gaps: [:duplicate_sequence], observed_outcome: :done}} = lookup(store, "r1")
    end

    test "records after the terminal are exposed and make evidence incomplete" do
      {store, p} = start()
      _ = open(p, "r1") |> ok(:ingress) |> ok(:terminal, outcome: :failed) |> ok(:dispatch)

      assert {:ok, r} = lookup(store, "r1")
      assert r.gaps == [:after_terminal]
      assert r.observed_outcome == :failed
      assert Enum.map(r.events, & &1.kind) == [:ingress, :terminal, :dispatch]
    end

    test "a recorded terminal stays the observed outcome; a second one is a gap" do
      {store, p} = start()

      _ =
        open(p, "r1")
        |> ok(:ingress)
        |> ok(:terminal, outcome: :incomplete)
        |> ok(:terminal, outcome: :done)

      assert {:ok, %{gaps: [:duplicate_terminal, :after_terminal], observed_outcome: :incomplete}} =
               lookup(store, "r1")
    end

    test "never infers success from an absent terminal or a missing ingress" do
      {store, p} = start()
      _ = open(p, "r1") |> ok(:ingress) |> ok(:dispatch, exposure: :possible)
      _ = open(p, "r2") |> ok(:dispatch) |> ok(:terminal)

      assert {:ok, %{gaps: [:no_terminal], observed_outcome: :not_observed, exposure: :unknown}} =
               lookup(store, "r1")

      assert {:ok, %{gaps: [:no_ingress], completeness: :incomplete}} = lookup(store, "r2")
    end

    test "a non-owner process cannot record" do
      {store, p} = start()
      w = open(p, "r1") |> ok(:ingress)

      assert {{:rejected, :not_owner}, ^w} =
               Task.async(fn -> Writer.record(w, ev("r1", :terminal)) end) |> Task.await()

      assert {:ok, %{gaps: [:no_terminal], events: [_]}} = lookup(store, "r1")
    end

    test "a read from another process sees records published before it" do
      {store, p} = start()
      :ok = :sys.suspend(store)
      _ = open(p, "r1") |> ok(:ingress) |> ok(:terminal)
      reader = Task.async(fn -> lookup(store, "r1") end)
      :ok = :sys.resume(store)
      assert {:ok, %{completeness: :complete, events: [_, _]}} = Task.await(reader)
    end
  end

  describe "binding descriptor" do
    test "is an unnamed protected no-heir table of the store holding the exact handle, mode and limits" do
      {store, p} = start(max_pending: 7, max_retained: 9, max_event_bytes: 300, loss_slots: 5)
      d = p.descriptor

      assert :ets.info(d, :owner) == store and :ets.info(p.table, :owner) == store
      assert :ets.info(d, :protection) == :protected
      assert :ets.info(d, :named_table) == false and :ets.info(d, :heir) == :none
      limits = %{max_pending: 7, max_retained: 9, max_event_bytes: 300, loss_slots: 5}
      assert :ets.tab2list(d) == [{:binding, p, :sandbox, limits}]
      assert Store.producer(store) === p

      assert {:ok, %{mode: :sandbox, limits: ^limits}} = Producer.binding(p, store)
      assert %{limits: %{max_retained: 9}} = Store.stats(store)

      # Only the store writes it.
      assert_raise ArgumentError, fn -> :ets.insert(d, {:binding, p, :serving, limits}) end
      assert_raise ArgumentError, fn -> :ets.delete(d) end
      assert {:ok, %{mode: :sandbox}} = Producer.binding(p, store)
    end

    test "duplicate options: handle, descriptor, stats and retention all use the first value" do
      {store, p} =
        start(
          max_pending: 7,
          max_retained: 2,
          max_event_bytes: 300,
          loss_slots: 5,
          max_pending: 8,
          max_retained: 9,
          max_event_bytes: 301,
          loss_slots: 6
        )

      limits = %{max_pending: 7, max_retained: 2, max_event_bytes: 300, loss_slots: 5}
      assert :ets.tab2list(p.descriptor) == [{:binding, p, :sandbox, limits}]
      assert {:ok, %{limits: ^limits}} = Producer.binding(p, store)
      assert %{limits: ^limits} = Store.stats(store)

      # Retention enforces the same max_retained the descriptor states.
      _ = open(p, "r") |> ok(:ingress) |> ok(:dispatch) |> ok(:terminal)
      assert %{retained: 2, evicted: 1} = Store.stats(store)
    end

    test "reports the actual mode and default limits" do
      store = start_supervised!({Store, mode: :serving})
      p = Store.producer(store)

      assert {:ok,
              %{
                mode: :serving,
                limits: %{
                  max_pending: 256,
                  max_retained: 1_024,
                  max_event_bytes: 512,
                  loss_slots: 1_024
                }
              }} = Producer.binding(p, store)
    end

    test "accepts only the exact handle of the pinned store; malformed input fails closed" do
      {a, pa} = start()
      b = start_supervised!({Store, mode: :sandbox}, id: :b)
      pb = Store.producer(b)

      assert {:ok, _} = Producer.binding(pb, b)
      assert :error = Producer.binding(pb, a)
      assert :error = Producer.binding(pa, b)
      assert :error = Producer.binding(pa, self())

      for bad <- [
            %{pa | max_pending: 1},
            %{pa | max_event_bytes: 1},
            %{pa | loss_slots: 1},
            %{pa | ref: pb.ref},
            %{pa | table: pb.table},
            %{pa | descriptor: pb.descriptor},
            %{pa | table: pa.descriptor, descriptor: pa.table},
            %{pa | descriptor: :ets.new(:forged, [:set, :protected])},
            %{pa | table: :nope},
            %{pa | descriptor: make_ref()},
            Map.put(pa, :extra, 1),
            Map.from_struct(pa),
            nil
          ] do
        assert :error = Producer.binding(bad, a), inspect(bad, limit: 4)
      end

      assert :error = Producer.binding(pa, :not_a_pid)
      assert :error = Producer.binding(pa, nil)
    end

    test "a forged descriptor owned by another process does not bind to the store" do
      {store, p} = start()
      d = :ets.new(:forged, [:set, :protected])
      t = :ets.new(:forged_pending, [:set, :public])
      forged = %{p | table: t, descriptor: d}
      limits = %{max_pending: 256, max_retained: 1_024, max_event_bytes: 512, loss_slots: 1_024}
      true = :ets.insert(d, {:binding, forged, :sandbox, limits})

      assert :error = Producer.binding(forged, store)
    end

    test "a stopped store's handle fails closed, also against a replacement" do
      {store, p} = start()
      :ok = stop_supervised(Store)
      refute Process.alive?(store)
      assert :error = Producer.binding(p, store)

      {store2, p2} = start()
      assert :error = Producer.binding(p, store2)
      assert :error = Producer.binding(p2, store)
      assert {:ok, _} = Producer.binding(p2, store2)
    end

    test "never messages or inspects the store: answers while it is suspended" do
      {store, p} = start()
      test = self()
      # Load every module the check uses first, so the traced run does not
      # talk to the code server (interactive-mode lazy loading).
      assert {:ok, _} = Producer.binding(p, store)

      checker =
        spawn_link(fn ->
          receive do: (:go -> send(test, {:bound, Producer.binding(p, store)}))
          receive do: (:control -> send(test, {:control, Process.info(store, :status)}))
        end)

      session = :trace.session_create(:receipts_binding, self(), [])
      1 = :trace.process(session, checker, true, [:send, :call])
      assert :trace.function(session, {:erlang, :process_info, :_}, true, []) >= 1

      :ok = :sys.suspend(store)

      try do
        send(checker, :go)
        assert_receive {:bound, {:ok, %{mode: :sandbox}}}, 1_000
        # Positive control: the trace session does see a process_info call.
        send(checker, :control)
        assert_receive {:control, {:status, _}}, 1_000
      after
        :sys.resume(store)
      end

      ref = :trace.delivered(session, checker)
      assert_receive {:trace_delivered, ^checker, ^ref}, 1_000
      :trace.session_destroy(session)
      seen = drain(checker, [])

      # Before the control: exactly one send (the result to the test).
      {before, [_ | _] = control} =
        Enum.split_while(seen, &(not match?({:call, {:erlang, :process_info, _}}, &1)))

      assert [{:send, {:bound, _}, ^test}] = before
      assert [{:call, {:erlang, :process_info, [^store, :status]}} | _] = control
    end
  end

  defp drain(pid, acc) do
    receive do
      {:trace, ^pid, :send, msg, to} -> drain(pid, [{:send, msg, to} | acc])
      {:trace, ^pid, :call, mfa} -> drain(pid, [{:call, mfa} | acc])
    after
      0 -> Enum.reverse(acc)
    end
  end

  describe "store death" do
    test "publication to a dead store is explicit loss, never a crash or a wait" do
      {store, p} = start()
      w = open(p, "d1") |> ok(:ingress)
      :ok = stop_supervised(Store)
      refute Process.alive?(store)

      w = rec(w, {:dropped, :store_down}, :dispatch)
      w = rec(w, {:dropped, :store_down}, :terminal)
      assert w.next_seq == 4 and w.dropped == 2

      assert %{store_down: 2, overflow: 0, loss?: true} = Producer.stats(p)
      assert Producer.lost?(p, {"local", "d1"})
    end

    test "evidence is not durable: a store's records die with it" do
      {_store, p} = start()
      _ = open(p, "d1") |> ok(:ingress) |> ok(:terminal)
      :ok = stop_supervised(Store)

      {store2, _p2} = start()
      assert {:error, :not_found} = lookup(store2, "d1")
      assert {{:dropped, :store_down}, _} = Writer.record(open(p, "d2"), ev("d2", :ingress))
    end
  end

  describe "retention limit" do
    test "defaults keep 1,024 records and count each eviction" do
      {store, p} = start()

      for batch <- Enum.chunk_every(1..1_100, 200) do
        for i <- batch, do: ok(open(p, "e#{i}"), :ingress)
        Store.stats(store)
      end

      # Ordinary retention is counted but is not loss.
      assert %{retained: 1_024, receipts: 1_024, evicted: 76, overflow: 0, loss?: false} =
               Store.stats(store)

      assert {:error, :not_found} = lookup(store, "e76")
      assert {:ok, %Receipt{}} = lookup(store, "e77")
    end

    # Regression (cold review of ca5427c): eviction used to set shared,
    # never-cleared hashed loss slots, so with default limits sustained
    # lossless traffic eventually left no new receipt complete.
    test "sustained lossless traffic at default limits keeps fresh receipts complete" do
      {store, p} = start()
      lifecycle = [ingress: [], dispatch: [exposure: :possible], commit: [], terminal: []]

      for n <- 1..6_000 do
        Enum.reduce(lifecycle, open(p, "s#{n}"), fn {kind, o}, w -> ok(w, kind, o) end)
        # Sweep each request so pending never overflows; isolates retention.
        Store.stats(store)

        if rem(n, 1_000) == 0 do
          # 1,024 retained / 4 records: the newest 256 are fully retained.
          for i <- (n - 255)..n do
            assert {:ok, %Receipt{completeness: :complete, gaps: [], exposure: :possible}} =
                     lookup(store, "s#{i}")
          end

          assert {:error, :not_found} = lookup(store, "s#{n - 256}")
        end
      end

      assert %{
               retained: 1_024,
               receipts: 256,
               evicted: 22_976,
               overflow: 0,
               store_down: 0,
               rejected: 0,
               loss?: false
             } = Store.stats(store)
    end

    # A slow stream publishes its ingress and dispatch, then many requests of four events
    # pass before it ends, more than the store can hold.
    test "a slow request's receipt outlasts any number of others, and ages from its end" do
      ceilings = [max_pending: 1_024, max_retained: 32_768]

      for {id, opts, max, others} <- [
            {:ceilings, ceilings, 32_768, 10_000},
            {:defaults, [], 1_024, 1_000}
          ] do
        store = start_supervised!({Store, [mode: :sandbox] ++ opts}, id: id)
        p = Store.producer(store)
        slow = open(p, "slow") |> ok(:ingress) |> ok(:dispatch, exposure: :possible)

        for n <- 1..others do
          short(p, "q#{n}")
          # Sweep each request so pending never overflows; isolates retention.
          assert %{retained: retained} = Store.stats(store)
          assert retained <= max
        end

        _ = slow |> ok(:commit) |> ok(:terminal)

        assert {:ok, %Receipt{completeness: :complete, gaps: [], observed_outcome: :done}} =
                 lookup(store, "slow")

        evicted = 4 * others + 4 - max
        assert %{retained: ^max, evicted: ^evicted, loss?: false} = Store.stats(store)

        # As old as its end: the next request evicts others, not this one.
        short(p, "next")
        assert {:ok, %Receipt{completeness: :complete}} = lookup(store, "slow")
        assert {:ok, %Receipt{completeness: :complete}} = lookup(store, "q#{others}")
      end
    end

    test "finished receipts go in the order in which they finished, not in which they began" do
      {store, p} = start(max_retained: 6)
      first = open(p, "began-first") |> ok(:ingress)
      _ = open(p, "ended-first") |> ok(:ingress) |> ok(:dispatch) |> ok(:terminal)
      Store.stats(store)
      _ = first |> ok(:dispatch) |> ok(:terminal)
      Store.stats(store)
      _ = open(p, "new") |> ok(:ingress) |> ok(:dispatch) |> ok(:terminal)

      assert %{retained: 6, evicted: 3} = Store.stats(store)
      assert {:error, :not_found} = lookup(store, "ended-first")
      assert {:ok, %{completeness: :complete}} = lookup(store, "began-first")
      assert {:ok, %{completeness: :complete}} = lookup(store, "new")
    end

    # In the tests on dead coordinators no sweep misses a record. If one does, their place is
    # best effort: see "a missed record brings a forgotten request back".
    test "best effort: a dead coordinator's request goes after those that finished before" do
      # Only reads sweep.
      {store, p} = start(max_retained: 6, sweep_ms: 60_000)
      {pid, _, _} = c = coordinator(p, "died")
      assert :ok = step(pid, ev("died", :ingress))
      assert :ok = step(pid, ev("died", :dispatch))
      short(p, "q1")
      Store.stats(store)
      kill(c)

      # "q1" finished before the death, so it goes first.
      _ = open(p, "q2") |> ok(:ingress)
      assert %{retained: 6, evicted: 1} = Store.stats(store)
      assert {:ok, %{gaps: [:no_terminal], completeness: :incomplete}} = lookup(store, "died")

      # "q3" finished after it: the rest of "q1" goes, then "died", then no more.
      _ = open(p, "q3") |> ok(:ingress) |> ok(:dispatch) |> ok(:commit)
      Store.stats(store)
      _ = open(p, "q4") |> ok(:ingress) |> ok(:terminal)
      assert %{retained: 6, evicted: 6} = Store.stats(store)
      assert {:error, :not_found} = lookup(store, "q1")
      assert {:error, :not_found} = lookup(store, "died")
      assert {:ok, %{completeness: :complete}} = lookup(store, "q4")
      # Their writer lives, so these are open.
      for id <- ["q2", "q3"], do: assert({:ok, %{gaps: [:no_terminal]}} = lookup(store, id))
    end

    # Regression (review of 851da25): deaths were only looked for when something had to go, so
    # they counted as later than the end of the long request.
    test "best effort: a long request outlasts all coordinators that died before it ended" do
      for long <- ["a-long", "z-long"], unswept <- [0, 10] do
        # Only reads sweep.
        opts = [mode: :sandbox, max_retained: 64, sweep_ms: 60_000]
        store = start_supervised!({Store, opts}, id: {long, unswept})
        p = Store.producer(store)
        w = open(p, long) |> ok(:ingress) |> ok(:dispatch, exposure: :possible)

        for n <- 1..31 do
          {pid, _, _} = c = coordinator(p, "m#{n}")
          assert :ok = step(pid, ev("m#{n}", :ingress))
          assert :ok = step(pid, ev("m#{n}", :dispatch))
          kill(c)
          if n <= 31 - unswept, do: assert(%{evicted: 0} = Store.stats(store))
        end

        _ = w |> ok(:commit) |> ok(:terminal)
        assert %{retained: 64, evicted: 2, overflow: 0} = Store.stats(store)
        assert {:ok, %Receipt{completeness: :complete, gaps: []}} = lookup(store, long)

        # All of them go before it does.
        for n <- 1..15, do: short(p, "q#{n}")
        assert %{retained: 64, receipts: 16} = Store.stats(store)
        assert {:ok, %Receipt{completeness: :complete, gaps: []}} = lookup(store, long)
      end
    end

    # Regression (review of 1316275): a death was placed after the highest stamp swept while
    # its writer lived, which can be higher than that of a terminal published later.
    test "best effort: in one sweep a dead request goes before a terminal with a lower stamp" do
      {store, p} = start(max_retained: 3, sweep_ms: 60_000)
      w = open(p, "held") |> ok(:ingress) |> ok(:dispatch)
      Store.stats(store)

      # What Producer.publish/3 does, in two steps.
      stamp = :atomics.add_get(p.ref, 2, 1)
      {pid, _, _} = c = coordinator(p, "died")
      assert :ok = step(pid, ev("died", :ingress))
      assert %{retained: 3, evicted: 0} = Store.stats(store)
      kill(c)
      {:ok, e} = Telelem.Receipts.Event.new(ev("held", :terminal))
      true = :ets.insert_new(p.table, {1, stamp, w.key, w.owner, w.next_seq, 0, e})

      assert %{retained: 3, evicted: 1} = Store.stats(store)
      assert {:error, :not_found} = lookup(store, "died")
      assert {:ok, %Receipt{completeness: :complete, gaps: []}} = lookup(store, "held")
    end

    # Review of a8e8004. A sweep first lists the slots that have a record, so it can miss one
    # published meanwhile. Here that is a row put in after the sweep, although its writer has
    # died, or has published its terminal: to the store it is the same.
    test "a missed record brings a forgotten request back, and the guarantees still hold" do
      for {id, taken, missed, gaps} <- [
            {"died", [ingress: 1, dispatch: 2], {:terminal, 3}, [:missing_sequence, :no_ingress]},
            {"ended", [ingress: 1, dispatch: 2, terminal: 4], {:commit, 3},
             [:missing_sequence, :no_ingress, :no_terminal]}
          ] do
        # Only reads sweep.
        opts = [mode: :sandbox, max_retained: 5, sweep_ms: 60_000]
        store = start_supervised!({Store, opts}, id: id)
        p = Store.producer(store)
        _ = open(p, "long") |> ok(:ingress) |> ok(:dispatch) |> ok(:commit)
        {later, _, _} = c = coordinator(p, "later")
        for kind <- [:ingress, :dispatch], do: assert(:ok = step(later, ev("later", kind)))

        {owner, _, _} = writer = coordinator(p, id)
        if id == "died", do: kill(writer)

        put = fn {kind, seq} ->
          {:ok, e} = Telelem.Receipts.Event.new(ev(id, kind))
          row = {100 + seq, :atomics.add_get(p.ref, 2, 1), {"local", id}, owner, seq, 0, e}
          true = :ets.insert_new(p.table, row)
        end

        Enum.each(taken, put)
        assert %{retained: 5} = Store.stats(store)
        assert {:error, :not_found} = lookup(store, id)

        # It finished before "later", but comes back in the sweep that sees "later" finished.
        put.(missed)
        if id == "died", do: kill(c), else: assert(:ok = step(later, ev("later", :terminal)))
        assert %{retained: 5} = Store.stats(store)
        assert {:ok, %{completeness: :incomplete, gaps: ^gaps, events: [_]}} = lookup(store, id)
        assert {:ok, %{completeness: :incomplete, gaps: later_gaps}} = lookup(store, "later")
        assert :evicted in later_gaps
        assert {:ok, %{gaps: [:no_terminal], events: [_, _, _]}} = lookup(store, "long")
      end
    end

    # Three lanes, each with one open request at a time. Ids are in no useful order.
    property "if no sweep misses a record, finished requests go in the order of the sweeps" do
      op =
        StreamData.tuple({StreamData.integer(1..3), StreamData.member_of([:event, :end, :kill])})

      ops = StreamData.list_of(StreamData.one_of([op, StreamData.constant(:sweep)]), length: 80)

      # Three open requests have at most 9 events.
      check all(ops <- ops, max <- StreamData.integer(9..24), max_runs: 200) do
        # Only reads sweep.
        {:ok, store} = Store.start_link(mode: :sandbox, max_retained: max, sweep_ms: 60_000)
        p = Store.producer(store)

        fresh = fn n ->
          id = "r#{:erlang.phash2(n)}"
          {pid, _, _} = c = coordinator(p, id)
          assert :ok = step(pid, ev(id, :ingress))
          {c, id, 1}
        end

        lanes = Map.new(1..3, &{&1, fresh.(&1)})
        open = fn lanes -> for {_, {_, id, events}} <- lanes, do: {id, events} end

        {lanes, sweeps, _} =
          Enum.reduce(ops ++ [:sweep], {lanes, [[]], 4}, fn
            :sweep, {lanes, sweeps, n} ->
              check_retention(store, max, open.(lanes), sweeps)
              {lanes, [[] | sweeps], n}

            {lane, action}, {lanes, [now | before] = sweeps, n} ->
              {{pid, _, _} = c, id, events} = lanes[lane]

              cond do
                action == :event and events < 3 ->
                  assert :ok = step(pid, ev(id, :dispatch))
                  {%{lanes | lane => {c, id, events + 1}}, sweeps, n}

                action == :event ->
                  {lanes, sweeps, n}

                true ->
                  if action == :end, do: assert(:ok = step(pid, ev(id, :terminal)))
                  kill(c)
                  events = if action == :end, do: events + 1, else: events
                  now = [{id, events, action} | now]
                  {%{lanes | lane => fresh.(n)}, [now | before], n + 1}
              end
          end)

        assert [[] | _] = sweeps
        for {_, {c, _, _}} <- lanes, do: kill(c)
        GenServer.stop(store)
      end
    end

    # Each has one record, which is swept before the next begins: none can be missed.
    test "any number of dead coordinators leaves room for finished receipts" do
      {store, p} = start(max_retained: 64)

      for n <- 1..200 do
        {pid, _, _} = c = coordinator(p, "dead#{n}")
        assert :ok = step(pid, ev("dead#{n}", :ingress))
        kill(c)
        Store.stats(store)
      end

      for n <- 1..16, do: short(p, "live#{n}")
      assert %{retained: 64, receipts: 16} = Store.stats(store)

      for n <- 1..16 do
        assert {:ok, %Receipt{completeness: :complete}} = lookup(store, "live#{n}")
      end
    end

    test "the limit holds when every request is open: the one that began first loses first" do
      {store, p} = start(max_retained: 4)
      writers = for n <- 1..3, do: open(p, "o#{n}") |> ok(:ingress) |> ok(:dispatch)

      assert %{retained: 4, receipts: 2, evicted: 2} = Store.stats(store)
      assert {:error, :not_found} = lookup(store, "o1")

      # With one finished, the open ones are left alone.
      [_, two, three] = writers
      _ = ok(two, :terminal)
      _ = ok(three, :commit)
      assert %{retained: 4, evicted: 4} = Store.stats(store)
      assert {:ok, %{gaps: [:missing_sequence, :no_ingress, :evicted]}} = lookup(store, "o2")
      assert {:ok, %{gaps: [:no_terminal]}} = lookup(store, "o3")
    end

    test "a row with another node's pid as its writer cannot stop eviction" do
      {store, p} = start(max_retained: 1)
      # NEW_PID_EXT of a node that was never connected.
      name = "nobody@nowhere"
      ext = <<131, 88, 119, byte_size(name), name::binary, 1::32, 0::32, 1::32>>
      remote = :erlang.binary_to_term(ext)
      {:ok, e} = Telelem.Receipts.Event.new(ev("forged", :ingress))
      true = :ets.insert_new(p.table, {1, 0, {"local", "forged"}, remote, 1, 0, e})
      assert %{retained: 1} = Store.stats(store)

      _ = open(p, "r1") |> ok(:ingress)
      assert %{retained: 1, evicted: 1} = Store.stats(store)
      assert {:error, :not_found} = lookup(store, "forged")
      assert {:ok, %{gaps: [:no_terminal]}} = lookup(store, "r1")
    end

    test "eviction marks only its own receipt, even when every loss slot collides" do
      # One shared loss slot: any hashed mark would hit every receipt.
      {store, p} = start(max_retained: 4, loss_slots: 1)
      _ = open(p, "old") |> ok(:ingress) |> ok(:terminal)
      Store.stats(store)
      _ = open(p, "new") |> ok(:ingress) |> ok(:dispatch) |> ok(:terminal)

      assert %{evicted: 1, loss?: false} = Store.stats(store)
      assert {:ok, %{gaps: [:missing_sequence, :no_ingress, :evicted]}} = lookup(store, "old")
      assert {:ok, %{completeness: :complete, gaps: []}} = lookup(store, "new")
    end

    test "eviction frees the evicted rows: the store's tables hold what stats count" do
      {store, p} = start(max_retained: 4)
      %{records: records, by_key: by_key, queue: queue} = :sys.get_state(store)
      sizes = fn -> for t <- [records, by_key, queue], do: :ets.info(t, :size) end

      for {n, retained, receipts} <- [{1, 3, 1}, {2, 4, 2}, {3, 4, 2}, {4, 4, 2}, {5, 4, 2}] do
        _ = open(p, "t#{n}") |> ok(:ingress) |> ok(:dispatch) |> ok(:terminal)
        assert %{retained: ^retained, receipts: ^receipts} = Store.stats(store)
        assert sizes.() == [retained, receipts, receipts]
      end

      # A request keeps its one place in the queue when it finishes.
      w = open(p, "t6") |> ok(:ingress)
      assert %{retained: 4, receipts: 2} = Store.stats(store)
      assert sizes.() == [4, 2, 2]
      _ = ok(w, :terminal)
      assert %{retained: 4, receipts: 2} = Store.stats(store)
      assert sizes.() == [4, 2, 2]

      # They end with the store: no heir keeps evidence.
      :ok = stop_supervised(Store)
      assert sizes.() == List.duplicate(:undefined, 3)
    end

    test "actual overflow still marks a colliding receipt (shared-slot limitation)" do
      {store, p} = start(max_pending: 1, loss_slots: 1)
      w = open(p, "victim") |> ok(:ingress)
      Store.stats(store)
      :ok = :sys.suspend(store)
      fill(p, "f")

      assert {{:dropped, :overflow}, _} =
               Writer.record(open(p, "dropped"), ev("dropped", :ingress))

      :ok = :sys.resume(store)
      Store.stats(store)
      _ = ok(w, :terminal)

      assert %{overflow: 1, loss?: true} = Store.stats(store)
      # Conservative false positive: never more complete, possibly less.
      assert {:ok, %{completeness: :incomplete, gaps: [:loss]}} = lookup(store, "victim")
    end

    test "partial eviction, then a late record from the same live writer" do
      {store, p} = start(max_retained: 4)
      # Publication order: part.ingress, other.ingress, other.dispatch,
      # part.dispatch, other.commit. Both are open, so the fifth evicts part's
      # ingress. Once other has finished, only other's records go.
      w = open(p, "part") |> ok(:ingress)
      Store.stats(store)
      o = open(p, "other") |> ok(:ingress) |> ok(:dispatch)
      Store.stats(store)
      w = ok(w, :dispatch)
      Store.stats(store)
      o = ok(o, :commit)

      assert %{evicted: 1} = Store.stats(store)

      assert {:ok, %{gaps: [:missing_sequence, :no_ingress, :no_terminal, :evicted]}} =
               lookup(store, "part")

      _ = ok(o, :terminal)
      _ = ok(w, :terminal)

      assert {:ok, r} = lookup(store, "part")
      assert r.gaps == [:missing_sequence, :no_ingress, :evicted]
      assert r.completeness == :incomplete
      assert r.observed_outcome == :done
      assert r.exposure == :unknown
      assert Enum.map(r.events, & &1.kind) == [:dispatch, :terminal]
      refute Producer.lost?(p, {"local", "part"})
    end

    test "full eviction is not found; a late record from the same live writer is not complete" do
      {store, p} = start(max_retained: 4)
      w = open(p, "full") |> ok(:ingress) |> ok(:dispatch)
      Store.stats(store)
      # Both are open, so the records of the one that began first go.
      o = open(p, "other") |> ok(:ingress) |> ok(:dispatch) |> ok(:commit) |> ok(:authority_down)

      assert %{evicted: 2, retained: 4, loss?: false} = Store.stats(store)
      assert {:error, :not_found} = lookup(store, "full")

      _ = ok(o, :terminal)
      _ = ok(w, :terminal)

      assert {:ok, r} = lookup(store, "full")
      assert r.gaps == [:missing_sequence, :no_ingress]
      assert r.completeness == :incomplete
      assert r.observed_outcome == :done
      assert r.exposure == :unknown
      assert [%{kind: :terminal}] = r.events
      # Other finished first, so its oldest records went: entry-local, no loss.
      assert {:ok, %{gaps: [:missing_sequence, :no_ingress, :evicted]}} = lookup(store, "other")
      assert %{loss?: false} = Store.stats(store)
    end

    test "evicting part of a receipt makes it incomplete and keeps its terminal" do
      {store, p} = start(max_retained: 4)
      _ = open(p, "old") |> ok(:ingress) |> ok(:terminal, outcome: :failed)
      Store.stats(store)
      _ = open(p, "new") |> ok(:ingress) |> ok(:dispatch) |> ok(:terminal)

      assert %{retained: 4, evicted: 1} = Store.stats(store)
      assert {:ok, old} = lookup(store, "old")
      assert old.gaps == [:missing_sequence, :no_ingress, :evicted]
      assert old.completeness == :incomplete
      assert old.observed_outcome == :failed
      assert old.exposure == :unknown
      assert [%{kind: :terminal}] = old.events
      assert {:ok, %Receipt{completeness: :complete}} = lookup(store, "new")
    end
  end

  describe "invalid data" do
    test "is never retained, is counted, and leaves no marker in state or replies" do
      {store, p} = start(max_event_bytes: 64)
      w = open(p, "m1")

      inputs = [
        Map.put(ev("m1", :ingress), :body, @marker),
        %{ev("m1", :ingress) | deployment_id: "Bearer " <> @marker},
        # valid shape, but the canonical encoding exceeds 64 bytes
        ev("m1", :ingress, at_ms: 1_000_000_000_000_000_000),
        [authorization: @marker],
        @marker
      ]

      w =
        Enum.reduce(inputs, w, fn input, w ->
          assert {{:rejected, {:invalid, _}}, w} = Writer.record(w, input)
          w
        end)

      assert {:error, {:invalid, :request_id}} = Writer.open(p, "local", @marker <> "/x")
      assert {:error, {:invalid, :tenant_id}} = Writer.open(p, @marker <> "/x", "r")

      stats = Store.stats(store)
      assert %{retained: 0, receipts: 0, rejected: 5, pending: 0, loss?: true} = stats

      for probe <- [stats, w, :sys.get_state(store), :sys.get_status(store)],
          do: refute(inspect(probe, limit: :infinity, printable_limit: :infinity) =~ @marker)

      assert {:error, :not_found} = lookup(store, "m1")
    end

    test "malformed rows written straight to the public table are discarded" do
      {store, p} = start()
      :ok = :sys.suspend(store)
      {:ok, e} = Telelem.Receipts.Event.new(ev("forged", :terminal))
      true = :ets.insert_new(p.table, {1, 1, {"local", "forged"}, self(), 0, 0, e})
      true = :ets.insert_new(p.table, {2, 2, {"local", "other"}, self(), 1, 0, e})
      :ok = :sys.resume(store)

      assert %{retained: 0, rejected: 2} = Store.stats(store)
      assert {:error, :not_found} = lookup(store, "forged")
    end
  end

  describe "authenticated tenant reads" do
    test "only the authenticated tenant's request is readable" do
      {store, p} = start()
      _ = open(p, "r1") |> ok(:ingress)
      _ = open(p, "r1", "other") |> ok(:ingress, at_ms: 99)
      _ = open(p, "r2", "other") |> ok(:ingress)

      assert {:ok, %{tenant_id: "local", events: [%{tenant_id: "local", at_ms: 0}]}} =
               lookup(store, "r1")

      # Another tenant's request is indistinguishable from a missing one.
      assert lookup(store, "r2") == {:error, :not_found}
      assert lookup(store, "never") == {:error, :not_found}

      assert Store.lookup(store, %{@principal | tenant_id: "third"}, "r1") ==
               {:error, :not_found}

      assert Store.lookup(store, @principal, %{tenant_id: "other", request_id: "r2"}) ==
               {:error, :not_found}
    end

    test "requires receipt_read, matching mode and a well-formed principal" do
      {store, p} = start()
      _ = open(p, "r1") |> ok(:ingress) |> ok(:terminal)

      assert {:ok, _} = Store.lookup(store, %{@principal | permissions: [:receipt_read]}, "r1")

      for perms <- [MapSet.new(), MapSet.new([:route_read, :dispatch]), [:route_read], nil] do
        assert Store.lookup(store, %{@principal | permissions: perms}, "r1") ==
                 {:error, {:denied, :missing_permission}}
      end

      # Denial does not depend on whether the request exists.
      assert Store.lookup(store, %{@principal | permissions: MapSet.new()}, "never") ==
               {:error, {:denied, :missing_permission}}

      assert Store.lookup(store, %{@principal | mode: :serving}, "r1") ==
               {:error, {:denied, :mode_mismatch}}

      for bad <- [
            %{},
            nil,
            "local",
            Map.delete(@principal, :subject_id),
            %{@principal | tenant_id: "a/b"},
            %{@principal | tenant_id: :local},
            %{@principal | mode: :admin},
            Map.to_list(@principal)
          ],
          do: assert(Store.lookup(store, bad, "r1") == {:error, {:denied, :unauthenticated}})
    end

    test "a serving store serves serving principals only" do
      {store, p} = start(mode: :serving)
      _ = open(p, "r1") |> ok(:ingress) |> ok(:terminal)
      serving = %{@principal | mode: :serving}

      assert {:ok, %{completeness: :complete}} = Store.lookup(store, serving, "r1")
      assert {:error, {:denied, :mode_mismatch}} = Store.lookup(store, @principal, "r1")
    end

    test "the store refuses to start without an explicit mode" do
      Process.flag(:trap_exit, true)
      assert {:error, {%ArgumentError{}, _}} = Store.start_link([])
      assert {:error, {%ArgumentError{}, _}} = Store.start_link(mode: :admin)
    end
  end
end
