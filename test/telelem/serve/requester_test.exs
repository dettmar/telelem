defmodule Telelem.Serve.RequesterTest.Writer do
  @moduledoc false
  # A checked-in barrier writer. Every call is announced to the test as
  # `{:writer, pid, call, ref}` (`{:header, request_id}` or
  # `{:chunk, bytes}`). With `gate: true` it then blocks until the test
  # answers `{:writer_reply, ref, reply}`; `reply` picks the result: `:ok`,
  # `{:error, r}`, `:raise`, `:exit`, `:throw` or `:bad_shape`.
  @behaviour Telelem.Serve.Requester.Writer

  @impl true
  def header(st, request_id), do: call(st, {:header, request_id})

  @impl true
  def chunk(st, bytes), do: call(st, {:chunk, bytes})

  defp call(%{test: test, gate: gate} = st, call) do
    ref = make_ref()
    send(test, {:writer, self(), call, ref})

    reply =
      if gate do
        receive do: ({:writer_reply, ^ref, r} -> r)
      else
        :ok
      end

    case reply do
      :ok -> {:ok, %{st | n: st.n + 1}}
      {:error, _} = e -> e
      :raise -> raise "writer boom"
      :exit -> exit(:writer_exit)
      :throw -> throw(:writer_throw)
      :bad_shape -> :ok
    end
  end
end

defmodule Telelem.Serve.RequesterTest.HeaderOneWriter do
  @moduledoc false
  # The writer shape before `header/2`: refused, never called.
  def header(_st), do: raise("never called")
  def chunk(_st, _bytes), do: raise("never called")
end

defmodule Telelem.Serve.RequesterTest do
  @moduledoc """
  W2d `Telelem.Serve.Requester`, listener-free and offline.

    * End to end through the real `Telelem.Serve.Primary` on a real
      `Telelem.Serve.Tree` (as in `PrimaryTest`): the real pinned authority
      denies the reservation, so the GO'd owner ends before any dial;
      startup failures (ingress, launch expiry) return Primary's typed error
      verbatim with no write and no second cancel.
    * The protocol (`serve/3`) against a real `Telelem.Handoff`
      (`admission_authority` = the real `Telelem.Admission.Authority`,
      `terminal_ack: true`, `attempts: [:primary]`) with a cooperative
      no-socket attempt run by a test actor, which is also the credit owner.

  Barriers only: the checked-in gate writer blocks in a writer call until
  the test answers; `:sys.suspend/1` on the coordinator; and
  `:erlang.suspend_process/1` on the requester. Calls to
  `Handoff.submit_cancel/2` and `Handoff.terminal_written/2` from the
  requester are counted with an isolated `:trace` session. Clock waits only
  for an absolute `D` to pass. One case takes Handoff's own 5 s
  `terminal_written/2` call timeout.

  Handoff sends the outcome message *before* it replies to
  `terminal_written/2`, and runs its `:on_event` callback in between, so the
  reply can be lost after `{:done, _}` was sent. One case drives exactly
  that with Handoff's public `:on_event` option (blocked on the outcome
  event, then the coordinator is killed): the reply is `{:error,
  :unconfirmed}` and the queued `{:done, _}` still decides `:complete`.
  Messages the coordinator never sends in that state (a terminal while it
  has none, or with another `D`) are placed in the requester's mailbox by
  the test, keyed by the real coordinator pid.

  Not covered: which of Handoff's two late branches answers a marker write
  that returned after `D` (its timer's `{:error, :ended}` or its own
  `{:error, :deadline}`; the outcome is the same, so either is accepted);
  the re-wait after a clamped stream wait (a bound more than `2^32 - 1` ms
  away is only shown not to crash or return early); a writer call already
  started when `D` passes cannot be interrupted, so the bounds here are
  clock checks, not wall-clock limits. No real socket, Plug, framing or
  peer receipt is exercised.

      scripts/mix test test/telelem/serve/requester_test.exs --seed 0
  """
  use ExUnit.Case, async: true

  alias Telelem.Admission.Authority
  alias Telelem.{Handoff, Instance}
  alias Telelem.Ops.{Context, MemoryStore}
  alias Telelem.Receipts.Store
  alias Telelem.Route.Revision
  alias Telelem.Sandbox.{Bootstrap, Principal, VerifiedTarget}
  alias Telelem.Serve.{Ingress, Primary, Requester, Tree}
  alias Telelem.Serve.Primary.Handle
  alias Telelem.Serve.RequesterTest.{HeaderOneWriter, Writer}
  alias Telelem.Test.Serve.SwitchLog
  alias Telelem.Wire.Limits

  @moduletag :tmp_dir
  @t 2_000
  @units 4
  @instance_units 2
  @auth "AUTH-MARKER-5e21"
  @body ~s({"marker":"BODY-MARKER-a07d"})
  @tenant "local"
  @marker "data: [DONE]\n\n"
  # The request id of every `start!/3` handle; `header/2` must get exactly it.
  @rid "rq-test"
  @empty %{active: 0, specs: 0, supervisors: 0, workers: 0}

  setup %{tmp_dir: dir} do
    isup =
      start_supervised!({
        Instance,
        id: :serve_requester_gw,
        limits: %{slots: 2, units: @instance_units},
        spool_dir: Path.join(dir, "spool"),
        reserve_ttl: nil
      })

    inst = Instance.handle(isup)
    auth = Instance.authority(inst)
    root = start_supervised!({Tree, []}, id: :tree, restart: :temporary)
    {:ok, pins} = Tree.resolve(root)
    store = start_supervised!({Store, mode: :sandbox}, id: :receipts)
    routes = start_supervised!(MemoryStore, id: :routes)
    :ok = MemoryStore.seed(routes, @tenant, rev1())
    on_exit(fn -> for p <- [auth, pins.coordinators, pins.guards], do: resume(p) end)
    {bindings, target} = bindings!(dir)

    %{
      inst: inst,
      auth: auth,
      root: root,
      pins: pins,
      store: store,
      routes: routes,
      bindings: bindings,
      target: target
    }
  end

  # ── through the real Primary ────────────────────────────────────────────

  test "real Primary, pre-dial denial: one start, no write, no cancel; unrelated mail (Plug sentinel, witness, foreign handoff) and the closed report stay queued",
       ctx do
    {:ok, cfg} = Primary.config(cfg_opts(ctx))
    test = self()
    rd = reader(@body)
    r = owner!()
    seed!(r)
    tr = trace!(r, [{Primary, :start, 4}])

    go(r, fn -> Requester.run(cfg, @auth, rd, writer(test), controller: r, observer: r) end)
    assert_receive {:result, ^r, res}, @t

    assert {:no_write, {:outcome, {:failed, :admission_refused}}, ev, pv} = res
    safe!(res)
    h = pv.handoff
    assert %{header: :not_called, chunks: 0, credit: 0, terminal: :none} = ev
    assert %{report: :not_sent, cancel: :not_submitted, elected: false} = ev
    assert ev.outcome == {:failed, :admission_refused}
    assert pv.outcome == {:failed, :admission_refused} and pv.elected == nil
    assert is_binary(ev.request_id) and is_integer(ev.deadline_ms)
    for x <- [@auth, @body, ctx.target.host], do: refute(contains?(res, x))

    assert_received {:authenticate, @auth}
    refute_received {:authenticate, _}
    refute_received {:writer, _, _, _}
    assert calls(tr, r) == [{Primary, :start, 4}]

    # The owner ends before any dial; its controller and observer reports
    # went to the explicitly routed owner process and are left there.
    # Handoff replies to the owner's `cleaned/3` and stops in one step, so
    # `h`'s :DOWN can precede the owner's `{:ended, _, _}`; each report from
    # another sender is awaited by itself. The real witness report (a ref and
    # the owner pid) is told apart from the seeded one.
    hm = Process.monitor(h)
    assert_receive {:DOWN, ^hm, :process, ^h, _}, @t

    real_witness =
      &match?({:telelem_owner_witness, w, :owner_down, o} when is_reference(w) and is_pid(o), &1)

    await_mailbox!(r, real_witness)
    await_mailbox!(r, &match?({:telelem_handoff, ^h, {:closed, _}}, &1))
    await_mailbox!(r, &match?({:telelem_wire, _, :primary, {:ended, _, _}}, &1))
    mb = mailbox(r)
    assert Enum.take(mb, 3) == seeded()
    assert Enum.count(mb, real_witness) == 1
    assert Enum.any?(mb, &match?({:telelem_handoff, ^h, {:closed, _}}, &1))
    assert Enum.any?(mb, &match?({:telelem_wire, _, :primary, {:ended, _, _}}, &1))
    refute Enum.any?(mb, &match?({:telelem_wire, _, _, {:connect_failed, _, _}}, &1))
    refute Enum.any?(mb, &match?({:telelem_handoff, ^h, {:failed, _}}, &1))
  end

  test "Primary startup failure is returned verbatim with no write: ingress error starts nothing; launch expiry keeps Primary's one cancel and adds none",
       ctx do
    test = self()

    {:ok, bad_ingress} =
      Ingress.config(
        ingress_opts(ctx,
          authenticate: fn input ->
            send(test, {:authenticate, input})
            :error
          end
        )
      )

    {:ok, cfg} = Primary.config(Keyword.put(cfg_opts(ctx), :ingress, bad_ingress))
    rd = reader(@body)
    r = owner!()
    go(r, fn -> Requester.run(cfg, @auth, rd, writer(test)) end)
    assert_receive {:result, ^r, res}, @t

    assert res ==
             {:no_write, {:start, {:ingress, :unauthenticated}}, %{},
              %{start: {:ingress, :unauthenticated}}}

    refute_received {:read_body, _, _}
    assert DynamicSupervisor.count_children(ctx.pins.coordinators) == @empty

    # Launch expiry: the guards branch is held, OwnerGuard's activation limit passes.
    {:ok, cfg} = Primary.config(Keyword.put(cfg_opts(ctx), :activation_ms, 50))
    :ok = :sys.suspend(ctx.pins.guards)
    r = owner!()
    tr = trace!(r, [{Handoff, :submit_cancel, 2}, {Handoff, :terminal_written, 2}])
    go(r, fn -> Requester.run(cfg, @auth, rd, writer(test)) end)
    assert_receive {:result, ^r, res}, @t

    # Primary's typed error is handed back verbatim, privately; the log-safe
    # part keeps only closed categories and the request id (no pid).
    # The launcher and the witness both act at the limit; either may finish first.
    assert {:no_write, {:start, {:launch, why}}, sev, %{start: start}} = res
    assert why in [:expired, :witness_down]
    assert {:launch, ^why, failure} = start
    # Sent only on the witness's normal end, so a witness crash cannot pass as this.
    await_mailbox!(r, &match?({:telelem_owner_witness, _, :activation_never_released}, &1))
    assert %{activation: :confirmed, go: :not_sent, cancel: :submitted, handoff: h} = failure
    assert map_size(failure) == 5
    assert is_pid(h)
    rid = failure.request_id
    assert sev == %{request_id: rid, activation: :confirmed, go: :not_sent, cancel: :submitted}
    safe!(res)
    reason = Primary.cancel_reason()
    assert calls(tr, r, :args) == [{Handoff, :submit_cancel, [h, reason]}]
    refute_received {:writer, _, _, _}

    # Primary's cancel ends the request; its messages stay in the owner's mailbox.
    hm = Process.monitor(h)
    assert_receive {:DOWN, ^hm, :process, ^h, _}, @t
    mb = mailbox(r)
    assert Enum.any?(mb, &match?({:telelem_handoff, ^h, {:failed, ^reason}}, &1))
    assert Enum.any?(mb, &match?({:telelem_handoff, ^h, {:closed, _}}, &1))
    :ok = :sys.resume(ctx.pins.guards)
  end

  test "real Primary, an owner that gets its GO but runs only after the activation limit: it ends by itself, and so does the request",
       ctx do
    {:ok, cfg} = Primary.config(cfg_opts(ctx, activation_ms: 500))
    guards = ctx.pins.guards
    r = owner!()
    # The requester is stopped while the guard starts the owner, so that the owner can be too.
    :ok = :sys.suspend(guards)
    go(r, fn -> Requester.run(cfg, @auth, reader(@body), writer(self())) end)
    await_mailbox!(guards, &match?({:"$gen_call", _, {:start_child, _}}, &1))
    true = :erlang.suspend_process(r)
    :ok = :sys.resume(guards)
    await_mailbox!(r, &match?({:telelem_owner_guard, _, :watching, _, _}, &1))
    [owner] = for {_, _, :watching, _, o} <- mailbox(r), do: o
    true = :erlang.suspend_process(owner)
    om = Process.monitor(owner)
    true = :erlang.resume_process(r)
    await_mailbox!(owner, &match?({:telelem_owner_go, _, _}, &1))
    # Later than its limit, which was set before now.
    wait_until!(now() + 500)
    true = :erlang.resume_process(owner)
    assert_receive {:DOWN, ^om, :process, ^owner, {:shutdown, :expired}}, @t

    assert_receive {:result, ^r, {:no_write, why, ev, _} = res}, @t
    safe!(res)
    assert why == {:outcome, {:failed, :no_winner}}
    assert %{sends: 0, exposure: :none, upstream: :not_observed, cancel: :not_submitted} = ev
  end

  test "no current authority: a closed start reason, no evidence, nothing written", ctx do
    {:ok, cfg} = Primary.config(Keyword.put(cfg_opts(ctx), :authority, ctx.inst))
    :ok = stop_supervised(:serve_requester_gw)
    test = self()
    rd = reader(@body)
    r = owner!()
    go(r, fn -> Requester.run(cfg, @auth, rd, writer(test)) end)
    assert_receive {:result, ^r, res}, @t

    assert res ==
             {:no_write, {:start, :authority_unavailable}, %{}, %{start: :authority_unavailable}}

    refute_received {:writer, _, _, _}
    assert DynamicSupervisor.count_children(ctx.pins.coordinators) == @empty
  end

  test "invalid writer or options: nothing prepared, started or sent", ctx do
    {:ok, cfg} = Primary.config(cfg_opts(ctx))
    rd = reader(@body)
    me = self()

    for {w, o, why} <- [
          {{NoSuchWriter, %{}}, [], :writer},
          {:nope, [], :writer},
          {{Enum, %{}}, [], :writer},
          {{HeaderOneWriter, %{}}, [], :writer},
          {writer(me), [observe_ms: -1], :opts},
          {writer(me), [stream_grace_ms: 60_001], :opts},
          {writer(me), [controller: :name], :opts},
          {writer(me), [x: 1], :opts},
          {writer(me), :nope, :opts}
        ] do
      assert Requester.run(cfg, @auth, rd, w, o) == {:no_write, {:invalid, why}}
    end

    assert Requester.serve(:nope, writer(me)) == {:no_write, {:invalid, :handle}}
    refute_received {:authenticate, _}
    assert DynamicSupervisor.count_children(ctx.pins.coordinators) == @empty
  end

  # ── against a real Handoff with a cooperative attempt ───────────────────

  test "full local success: election writes nothing; header once; exact credit to the owner only after a write, held back below one portion; marker once with no credit; one :ok report; done; closed left queued",
       ctx do
    c = start!(ctx, 5_000)
    tr = trace!(c.req, [{Handoff, :submit_cancel, 2}, {Handoff, :terminal_written, 2}])
    seed!(c.req)
    serve!(c, writer(self(), true))

    # Election is informational: consumed, nothing written.
    elect!(c)
    await_consumed!(c.req, &match?({:telelem_handoff, _, {:elected, _}}, &1))
    refute_received {:writer, _, _, _}

    h = c.h
    assert att!(c, fn -> Handoff.transfer(h, "c1") end) == :ok
    ref = assert_writer!({:header, @rid})
    sync!(c)
    refute_received {:att, {:telelem_wire_credit, _, _}}
    reply(ref, :ok)
    ref = assert_writer!({:chunk, "c1"})
    sync!(c)
    refute_received {:att, {:telelem_wire_credit, _, _}}
    reply(ref, :ok)

    # Two bytes are less than a portion: once the next write is asked for, the
    # requester is done with them and has sent nothing.
    full = full_chunk("chunk-2")
    assert att!(c, fn -> Handoff.transfer(h, full) end) == :ok
    ref = assert_writer!({:chunk, full})
    sync!(c)
    refute_received {:att, {:telelem_wire_credit, _, _}}
    reply(ref, :ok)
    credit = 2 + byte_size(full)
    assert_receive {:att, {:telelem_wire_credit, ^h, ^credit}}, @t

    finish(c, :term)
    reply(assert_writer!({:chunk, @marker}), :ok)
    assert_receive {:result, _, res}, @t
    assert_receive {:finish, :ok}, @t

    assert {:complete, ev, pv} = res
    safe!(res)
    assert %{header: :ok, chunks: 2, terminal: :written, written_late: false} = ev
    assert ev.credit == credit
    assert %{report: {:sent, :ok}, outcome: :done, cancel: :not_submitted, elected: true} = ev
    assert %{elected: :primary, outcome: {:done, :term}, report: {:sent, :ok}, handoff: ^h} = pv
    assert pv.writer.n == 4
    sync!(c)
    refute_received {:att, {:telelem_wire_credit, _, _}}
    refute_received {:writer, _, _, _}
    assert calls(tr, c.req, :args) == [{Handoff, :terminal_written, [h, :ok]}]

    # Closed is never awaited: it (and the seeded mail) is left queued.
    clean!(c)
    mb = await_mailbox!(c.req, &match?({:telelem_handoff, ^h, {:closed, _}}, &1))
    assert Enum.take(mb, 3) == seeded()
  end

  test "credit comes back in portions: every byte written, none before its write, less than a portion held back",
       ctx do
    portion = Limits.credit_portion()
    c = start!(ctx, 20_000)
    serve!(c, writer(self(), true))
    elect!(c)
    h = c.h
    sizes = [1, portion - 2, 1, 1, portion, portion - 1, 2, 3 * portion, 5, portion - 5]

    owed =
      for {size, i} <- Enum.with_index(sizes), reduce: 0 do
        owed ->
          # Another letter each time: no chunk can pass for another one.
          chunk = String.duplicate(<<?a + i>>, size)
          assert att!(c, fn -> Handoff.transfer(h, chunk) end) == :ok
          if i == 0, do: reply(assert_writer!({:header, @rid}), :ok)
          ref = assert_writer!({:chunk, chunk})
          # The requester waits for this write, so it is done with the ones before.
          sync!(c)
          refute_received {:att, {:telelem_wire_credit, _, _}}
          reply(ref, :ok)
          owed = owed + size

          if owed >= portion do
            assert_receive {:att, {:telelem_wire_credit, ^h, ^owed}}, @t
            0
          else
            owed
          end
      end

    assert owed == 0
    finish(c, :term)
    reply(assert_writer!({:chunk, @marker}), :ok)
    assert_receive {:result, _, {:complete, ev, _}}, @t
    assert ev.credit == Enum.sum(sizes) and ev.chunks == length(sizes)
    sync!(c)
    refute_received {:att, {:telelem_wire_credit, _, _}}
  end

  test "data write failure: no credit for it, exactly one cancel and no terminal report; earlier credit kept",
       ctx do
    c = start!(ctx, 5_000)
    tr = trace!(c.req, [{Handoff, :submit_cancel, 2}, {Handoff, :terminal_written, 2}])
    serve!(c, writer(self(), true))
    elect!(c)
    h = c.h

    # Both are a whole portion, so a credit for the second one would show. They differ,
    # so writing the first one again would show too.
    [abc, de] = [full_chunk("abc"), full_chunk("de")]
    credit = byte_size(abc)
    assert att!(c, fn -> Handoff.transfer(h, abc) end) == :ok
    reply(assert_writer!({:header, @rid}), :ok)
    reply(assert_writer!({:chunk, abc}), :ok)
    assert_receive {:att, {:telelem_wire_credit, ^h, ^credit}}, @t
    assert att!(c, fn -> Handoff.transfer(h, de) end) == :ok
    reply(assert_writer!({:chunk, de}), {:error, :closed})

    assert_receive {:result, _, {:aborted, {:data, :failed}, ev, pv} = res}, @t
    safe!(res)
    assert pv.writer.n == 2
    assert %{header: :ok, chunks: 1, credit: ^credit, cancel: :submitted} = ev
    assert ev.report == :not_sent
    assert calls(tr, c.req, :args) == [{Handoff, :submit_cancel, [h, :write_failed]}]
    assert_receive {:att, {:telelem_handoff, ^h, {:cancel, :write_failed}}}, @t
    sync!(c)
    refute_received {:att, {:telelem_wire_credit, _, _}}
    refute_received {:writer, _, _, _}
  end

  test "ambiguous header (raise, exit, throw, unknown shape, error): abort, no data write, no credit, one cancel",
       ctx do
    for {how, why, reason} <- [
          {:raise, :unconfirmed, :header_unconfirmed},
          {:exit, :unconfirmed, :header_unconfirmed},
          {:throw, :unconfirmed, :header_unconfirmed},
          {:bad_shape, :unconfirmed, :header_unconfirmed},
          {{:error, :closed}, :failed, :header_failed}
        ] do
      c = start!(ctx, 5_000)
      tr = trace!(c.req, [{Handoff, :submit_cancel, 2}, {Handoff, :terminal_written, 2}])
      serve!(c, writer(self(), true))
      elect!(c)
      h = c.h
      assert att!(c, fn -> Handoff.transfer(h, "c1") end) == :ok
      reply(assert_writer!({:header, @rid}), how)

      assert_receive {:result, _, {:aborted, {:header, ^why}, ev, _} = res}, @t
      safe!(res)
      assert %{header: ^why, chunks: 0, credit: 0, cancel: :submitted} = ev
      assert calls(tr, c.req, :args) == [{Handoff, :submit_cancel, [h, reason]}]
      refute_received {:writer, _, _, _}
      sync!(c)
      refute_received {:att, {:telelem_wire_credit, _, _}}
      :trace.session_destroy(tr)
    end
  end

  test "D crossed while the header write blocks: the separate check before the data write refuses it; one cancel, no credit",
       ctx do
    c = start!(ctx, 400)
    tr = trace!(c.req, [{Handoff, :submit_cancel, 2}])
    serve!(c, writer(self(), true))
    elect!(c)
    h = c.h
    assert att!(c, fn -> Handoff.transfer(h, "c1") end) == :ok
    ref = assert_writer!({:header, @rid})
    wait_until!(c.d)
    reply(ref, :ok)

    assert_receive {:result, _, {:aborted, {:data, :deadline}, ev, _} = res}, @t
    safe!(res)
    assert %{header: :ok, chunks: 0, credit: 0, cancel: :submitted} = ev
    assert calls(tr, c.req, :args) == [{Handoff, :submit_cancel, [h, :deadline]}]
    refute_received {:writer, _, _, _}
    sync!(c)
    refute_received {:att, {:telelem_wire_credit, _, _}}
  end

  test "data observed at or after D: the check before the header refuses it; nothing written, one cancel",
       ctx do
    c = start!(ctx, 400)
    tr = trace!(c.req, [{Handoff, :submit_cancel, 2}])
    serve!(c, writer(self(), true))
    elect!(c)
    h = c.h
    :erlang.suspend_process(c.req)
    assert att!(c, fn -> Handoff.transfer(h, "c1") end) == :ok
    wait_until!(c.d)
    true = :erlang.resume_process(c.req)

    assert_receive {:result, _, {:no_write, {:data, :deadline}, ev, _} = res}, @t
    safe!(res)
    assert %{header: :not_called, cancel: :submitted, credit: 0} = ev
    assert calls(tr, c.req, :args) == [{Handoff, :submit_cancel, [h, :deadline]}]
    refute_received {:writer, _, _, _}
  end

  test "late terminal write: the marker write returns after D; the actual :ok is reported once anyway; Handoff's deadline outcome stands (reply :ended or :deadline); no cancel",
       ctx do
    c = start!(ctx, 600)
    tr = trace!(c.req, [{Handoff, :submit_cancel, 2}, {Handoff, :terminal_written, 2}])
    serve!(c, writer(self(), true))
    elect!(c)
    h = c.h
    full = full_chunk("c1")
    credit = byte_size(full)
    assert att!(c, fn -> Handoff.transfer(h, full) end) == :ok
    reply(assert_writer!({:header, @rid}), :ok)
    reply(assert_writer!({:chunk, full}), :ok)
    assert_receive {:att, {:telelem_wire_credit, ^h, ^credit}}, @t
    finish(c, :term)
    ref = assert_writer!({:chunk, @marker})
    assert_receive {:finish, :ok}, @t
    wait_until!(c.d)
    reply(ref, :ok)

    assert_receive {:result, _, {:aborted, why, ev, pv} = res}, @t
    safe!(res)
    assert why == {:outcome, {:incomplete, {:terminal_unconfirmed, :deadline}}}
    assert %{terminal: :written, written_late: true, cancel: :not_submitted} = ev
    assert ev.credit == credit
    # Not ordered here: Handoff's D timer (:ended) or its own late check
    # (:deadline) answers the report; the outcome is the same.
    assert ev.report in [{:sent, {:error, :ended}}, {:sent, {:error, :deadline}}]
    assert pv.report == ev.report
    assert pv.outcome == {:incomplete, {:terminal_unconfirmed, :deadline}}
    assert calls(tr, c.req, :args) == [{Handoff, :terminal_written, [h, :ok]}]
    sync!(c)
    refute_received {:att, {:telelem_wire_credit, _, _}}
  end

  test "timely accepted done observed after D (reply and done read late): complete, no cancel",
       ctx do
    c = start!(ctx, 800)
    tr = trace!(c.req, [{Handoff, :submit_cancel, 2}, {Handoff, :terminal_written, 2}])
    serve!(c, writer(self(), true))
    elect!(c)
    h = c.h
    finish(c, :term)
    reply(assert_writer!({:header, @rid}), :ok)
    ref = assert_writer!({:chunk, @marker})
    assert_receive {:finish, :ok}, @t

    # The coordinator is held so the ack call queues; then the requester is
    # held while the coordinator decides (before D).
    :ok = :sys.suspend(h)
    reply(ref, :ok)
    await_mailbox!(h, &match?({:"$gen_call", _, {:terminal_written, :ok}}, &1))
    :erlang.suspend_process(c.req)
    :ok = :sys.resume(h)
    assert %{outcome: {:done, :term}} = Handoff.status(h)
    assert now() < c.d
    wait_until!(c.d)
    true = :erlang.resume_process(c.req)

    assert_receive {:result, _, {:complete, ev, pv} = res}, @t
    safe!(res)
    assert %{terminal: :written, written_late: false, outcome: :done} = ev
    assert pv.outcome == {:done, :term}
    assert %{report: {:sent, :ok}, cancel: :not_submitted, credit: 0} = ev
    assert calls(tr, c.req, :args) == [{Handoff, :terminal_written, [h, :ok]}]
    sync!(c)
    refute_received {:att, {:telelem_wire_credit, _, _}}
  end

  test "ack lost before any outcome: Handoff's 5 s call fences the held coordinator; unconfirmed, not complete; no cancel or second report",
       ctx do
    c = start!(ctx, 20_000)
    tr = trace!(c.req, [{Handoff, :submit_cancel, 2}, {Handoff, :terminal_written, 2}])
    serve!(c, writer(self(), true), observe_ms: 500)
    elect!(c)
    h = c.h
    hm = Process.monitor(h)
    finish(c, :term)
    reply(assert_writer!({:header, @rid}), :ok)
    ref = assert_writer!({:chunk, @marker})
    assert_receive {:finish, :ok}, @t
    :ok = :sys.suspend(h)
    reply(ref, :ok)

    assert_receive {:DOWN, ^hm, :process, ^h, :killed}, 7_000
    assert_receive {:result, _, {:aborted, :handoff_down, ev, _} = res}, @t
    safe!(res)
    assert %{terminal: :written, report: {:sent, {:error, :unconfirmed}}} = ev
    assert %{outcome: :not_observed, cancel: :not_submitted} = ev
    assert calls(tr, c.req, :args) == [{Handoff, :terminal_written, [h, :ok]}]
  end

  test "terminal write failure and finish-first terminal observed after D: one error report each, no cancel",
       ctx do
    # Write failure.
    c = start!(ctx, 5_000)
    tr = trace!(c.req, [{Handoff, :submit_cancel, 2}, {Handoff, :terminal_written, 2}])
    serve!(c, writer(self(), true))
    elect!(c)
    h = c.h
    finish(c, :term)
    reply(assert_writer!({:header, @rid}), :ok)
    reply(assert_writer!({:chunk, @marker}), {:error, :closed})
    assert_receive {:result, _, {:aborted, {:terminal, :failed}, ev, _} = res}, @t
    safe!(res)
    assert ev.outcome == {:incomplete, {:downstream_write, :write_failed}}
    assert %{terminal: :failed, report: {:sent, :ok}, cancel: :not_submitted} = ev
    assert calls(tr, c.req, :args) == [{Handoff, :terminal_written, [h, {:error, :write_failed}]}]
    :trace.session_destroy(tr)

    # Finish first, observed at or after D: nothing written.
    c = start!(ctx, 500)
    tr = trace!(c.req, [{Handoff, :submit_cancel, 2}, {Handoff, :terminal_written, 2}])
    serve!(c, writer(self(), true))
    elect!(c)
    h = c.h
    :erlang.suspend_process(c.req)
    finish(c, :term)
    assert_receive {:finish, :ok}, @t
    wait_until!(c.d)
    true = :erlang.resume_process(c.req)

    assert_receive {:result, _, {:no_write, {:terminal, :deadline}, ev, _} = res}, @t
    safe!(res)
    assert ev.outcome == {:incomplete, {:terminal_unconfirmed, :deadline}}
    assert %{header: :not_called, terminal: :deadline, cancel: :not_submitted} = ev
    assert elem(ev.report, 0) == :sent
    assert calls(tr, c.req, :args) == [{Handoff, :terminal_written, [h, {:error, :deadline}]}]
    refute_received {:writer, _, _, _}
  end

  test "an attempt that closed before commit: its owner's report, sent after the outcome, is taken once and projected; nothing else is",
       ctx do
    secret = "UPSTREAM-MARKER-77ab"

    for row <- [
          {{:ended, {:upstream_status, 429}, %{}}, {:status, 429}},
          {{:ended, {:upstream_status, 401}, %{}}, {:status, 401}},
          {{:ended, {:upstream_status, :other}, %{}}, :other},
          {{:ended, {:upstream_status, secret}, %{}}, :other},
          {{:ended, :deadline, %{}}, :deadline},
          {{:ended, {:stopped, :after_connect, :deadline}, %{}}, :deadline},
          {{:ended, :upstream_timeout, %{}}, :timeout},
          {{:ended, {:upstream_status, 429}, %{retry_after: 0}}, {:status, 429}, 0},
          {{:ended, {:upstream_status, 503}, %{retry_after: 3600}}, {:status, 503}, 3600},
          {{:ended, {:upstream_status, 429}, %{retry_after: 3601}}, {:status, 429}},
          {{:ended, {:upstream_status, 429}, %{retry_after: -1}}, {:status, 429}},
          {{:ended, {:upstream_status, 429}, %{retry_after: secret}}, {:status, 429}},
          {{:ended, {:upstream_status, :other}, %{retry_after: 5}}, :other},
          {{:ended, :deadline, %{retry_after: 5}}, :deadline},
          {{:connect_failed, :ambiguous, :timeout}, :other},
          {{:ended, {:error, secret}, %{}}, :other}
        ] do
      {event, want, seconds} =
        if tuple_size(row) == 3, do: row, else: Tuple.insert_at(row, 2, nil)

      c = start!(ctx, 5_000)
      tr = trace!(c.req, [{Handoff, :submit_cancel, 2}, {Handoff, :terminal_written, 2}])
      seed!(c.req)
      serve!(c, writer(self()), observe_ms: 60_000)
      lose!(c)
      h = c.h
      hm = Process.monitor(h)
      assert_receive {:DOWN, ^hm, :process, ^h, _}, @t

      # The outcome is taken, and the same report from another process is not.
      await_consumed!(c.req, &match?({:telelem_handoff, ^h, {:failed, _}}, &1))
      foreign = {:telelem_wire, self(), :primary, {:ended, {:upstream_status, 500}, %{}}}
      send(c.req, foreign)
      refute_received {:result, _, _}
      report = {:telelem_wire, c.att, :primary, event}
      req = c.req
      att!(c, fn -> for(_ <- 1..2, do: send(req, report)) end)

      assert_receive {:result, _, {:no_write, why, ev, pv} = res}, @t
      safe!(res)
      assert why == {:outcome, {:failed, :no_winner}}
      assert %{upstream: ^want, retry_after: ^seconds} = ev
      assert %{header: :not_called, cancel: :not_submitted} = ev
      refute contains?({why, ev, pv.outcome}, secret)
      refute_received {:writer, _, _, _}
      assert calls(tr, c.req, :args) == []

      mb = mailbox(c.req)
      assert Enum.take(mb, 3) == seeded()
      assert foreign in mb
      assert Enum.count(mb, &(&1 == report)) == 1
      :trace.session_destroy(tr)
    end
  end

  test "an owner that dies before it attached ends the request: before or while the requester waits, and nothing was sent",
       ctx do
    for early? <- [true, false] do
      c = start!(ctx, 60_000, handoff: [coordinator_grant: {:one_primary, 1}])
      seed!(c.req)
      am = Process.monitor(c.att)

      if early? do
        Process.exit(c.att, :kill)
        assert_receive {:DOWN, ^am, :process, _, _}, @t
        serve!(c, writer(self()))
      else
        serve!(c, writer(self()))
        await_monitor!(c.req, c.att)
        Process.exit(c.att, :kill)
      end

      assert_receive {:result, _, {:no_write, why, ev, _} = res}, @t
      safe!(res)
      assert why == {:outcome, {:failed, :no_winner}}
      assert %{sends: 0, exposure: :none, upstream: :not_observed, cancel: :not_submitted} = ev
      refute_received {:writer, _, _, _}
      assert Enum.take(mailbox(c.req), 3) == seeded()
      assert Process.info(c.req, :monitors) == {:monitors, []}
    end
  end

  test "an attached owner's death is the coordinator's to report: what the requester sends about it changes nothing",
       ctx do
    c = start!(ctx, 60_000, handoff: [coordinator_grant: {:one_primary, 1}])
    serve!(c, writer(self()))
    assert {:ok, _} = att!(c, fn -> Handoff.attach(c.h, :primary, deadline: c.d) end)
    assert att!(c, fn -> Handoff.begin_dispatch(c.h, :primary, deadline: c.d) end) == :ok
    # The requester sees it first; the coordinator still has the attempt as its own.
    assert Handoff.submit_unattached(c.h, :primary) == :submitted
    assert %{outcome: nil, attempts: %{primary: %{cleanup: nil}}} = Handoff.status(c.h)
    Process.exit(c.att, :kill)
    assert_receive {:result, _, {:no_write, {:outcome, {:failed, :no_winner}}, ev, _}}, @t
    assert %{sends: 1, exposure: :possible} = ev
  end

  test "after the deadline only the owner's own report makes it one: not a guard's stop, not a killed owner",
       ctx do
    for {event, want} <- [
          {{:ended, :deadline, %{}}, :deadline},
          {{:ended, :guard_stop, %{}}, :other},
          {:killed, :not_observed}
        ] do
      c = start!(ctx, 200)
      serve!(c, writer(self()), stream_grace_ms: 60_000, observe_ms: 60_000)
      lose!(c)
      wait_until!(c.d)
      {req, report} = {c.req, {:telelem_wire, c.att, :primary, event}}

      if event == :killed,
        do: Process.exit(c.att, :kill),
        else: att!(c, fn -> send(req, report) end)

      assert_receive {:result, _, {:no_write, {:outcome, {:failed, :no_winner}}, ev, _}}, @t
      assert ev.upstream == want
    end
  end

  @tag :capture_log
  test "exposure is none only for an outcome with no permission before it; a lost coordinator proves nothing",
       ctx do
    permit = fn c ->
      assert att!(c, fn -> Handoff.begin_dispatch(c.h, :primary, deadline: c.d) end) == :ok
    end

    for {name, steps, want} <- [
          {:closed_before, [:close], :none},
          {:closed_after, [permit, :close], :possible},
          {:crashed_before, [:crash], :possible},
          {:killed_before, [:kill], :possible},
          {:killed_after, [permit, :kill], :possible}
        ] do
      c = start!(ctx, 5_000, handoff: [coordinator_grant: {:one_primary, 1}])
      serve!(c, writer(self()), observe_ms: 0)
      assert {:ok, _} = att!(c, fn -> Handoff.attach(c.h, :primary, deadline: c.d) end)

      for step <- steps do
        case step do
          :close -> assert att!(c, fn -> Handoff.cleaned(c.h, :primary, :none) end) == :ok
          :crash -> GenServer.stop(c.h, :boom)
          :kill -> Process.exit(c.h, :kill)
          f -> f.(c)
        end
      end

      assert_receive {:result, _, {:no_write, _, ev, _}}, @t
      assert {name, ev.exposure} == {name, want}
      # The authority frees its slot (and unit, if never dispatched) when it
      # handles this death; the next case reserves from the same authority.
      Process.exit(c.att, :kill)
      await_no_live_grant!(ctx.auth)
    end
  end

  # The coordinator can open the backup after the primary may have sent (`retry_on`).
  test "a backup that is never launched proves nothing about a primary that was permitted", ctx do
    for {steps, backup_too?, want} <- [
          {[:attach], false, {{:fallback, :not_prepared}, :none}},
          {[:attach, :begin_dispatch], false, {{:fallback, :not_prepared}, :possible}},
          # The request has already ended when the fallback is handled.
          {[:attach, :begin_dispatch], true, {{:outcome, {:failed, :no_winner}}, :possible}}
        ] do
      c =
        start!(ctx, 5_000,
          handoff: [
            attempts: [:primary, :backup],
            coordinator_grant: {:refusal_backup, 1},
            retry_on: [:attempt_failed]
          ]
        )

      run = fn att, id, steps ->
        for step <- steps do
          reply = att!(%{att: att}, fn -> apply(Handoff, step, [c.h, id, [deadline: c.d]]) end)
          assert reply == :ok or match?({:ok, _}, reply)
        end

        assert att!(%{att: att}, fn -> Handoff.failed(c.h, id, :attempt_failed) end) == :ok
      end

      b = actor()
      run.(c.att, :primary, steps)
      if backup_too?, do: run.(b, :backup, steps)

      # The handle has no backup, so that its launch fails.
      serve!(c, writer(self()))
      assert_receive {:result, req, {:no_write, why, ev, _}}, @t
      assert {why, ev.exposure} == want

      # Both permissions were taken: the process may serve another request.
      refute Enum.any?(mailbox(req), &match?({_, _, {:permitted, _}}, &1))

      for pid <- [c.att, b], do: Process.exit(pid, :kill)
      reconcile_all!(ctx.auth)
    end
  end

  test "the primary was refused by its upstream and the backup has no permission: the primary owner's report is taken, whatever ended the request",
       ctx do
    refusal = {:ended, {:upstream_status, 503}, %{retry_after: 9}}

    for {ending, want} <- [
          {:launch, {:fallback, :not_prepared}},
          {:closed, {:outcome, {:failed, :no_winner}}},
          {:cancel, {:outcome, {:failed, :deadline}}}
        ] do
      c =
        start!(ctx, 5_000,
          handoff: [
            attempts: [:primary, :backup],
            coordinator_grant: {:refusal_backup, 1},
            retry_on: [:upstream_refused]
          ]
        )

      assert {:ok, _} = att!(c, fn -> Handoff.attach(c.h, :primary, deadline: c.d) end)
      assert att!(c, fn -> Handoff.begin_dispatch(c.h, :primary, deadline: c.d) end) == :ok
      assert att!(c, fn -> Handoff.failed(c.h, :primary, :upstream_refused) end) == :ok

      # The request can have ended before the fallback is handled.
      b = actor()

      if ending == :closed do
        attached = att!(%{att: b}, fn -> Handoff.attach(c.h, :backup, deadline: c.d) end)
        assert {:ok, _} = attached
        assert att!(%{att: b}, fn -> Handoff.cleaned(c.h, :backup, :none) end) == :ok
      end

      w = writer(self())

      go(c.req, fn ->
        if ending == :cancel, do: :ok = Handoff.cancel(c.h, :deadline)
        Requester.serve(c.handle, w)
      end)

      {req, report} = {c.req, {:telelem_wire, c.att, :primary, refusal}}
      att!(c, fn -> send(req, report) end)
      assert_receive {:result, _, {:no_write, why, ev, _} = res}, @t
      safe!(res)
      assert why == want
      assert %{sends: 1, exposure: :possible, upstream: {:status, 503}, retry_after: 9} = ev

      for pid <- [c.att, b], do: Process.exit(pid, :kill)
      reconcile_all!(ctx.auth)
    end
  end

  test "the primary never got as far as a permission, and neither did the backup: the primary's report counts unless its connect was refused",
       ctx do
    for {step, report, want} <- [
          {&Handoff.failed(&1, :primary, :attempt_failed),
           {:connect_failed, :ambiguous, :timeout}, :other},
          {&Handoff.refused(&1, :primary), {:connect_failed, :refused, :econnrefused},
           :not_observed}
        ] do
      c =
        start!(ctx, 5_000,
          handoff: [
            attempts: [:primary, :backup],
            coordinator_grant: {:refusal_backup, 1},
            retry_on: [:attempt_failed]
          ]
        )

      assert {:ok, _} = att!(c, fn -> Handoff.attach(c.h, :primary, deadline: c.d) end)
      assert att!(c, fn -> step.(c.h) end) == :ok
      {req, message} = {c.req, {:telelem_wire, c.att, :primary, report}}
      att!(c, fn -> send(req, message) end)

      serve!(c, writer(self()))
      assert_receive {:result, _, {:no_write, why, ev, _} = res}, @t
      safe!(res)
      assert why == {:fallback, :not_prepared}
      assert %{sends: 0, exposure: :none, upstream: ^want, retry_after: nil} = ev

      Process.exit(c.att, :kill)
      reconcile_all!(ctx.auth)
    end
  end

  # The killed authority is reported by its supervisor; keep it out of the output.
  @tag :capture_log
  test "no report from the owner: its death ends the wait, else observe_ms or D + grace does; other outcomes do not wait",
       ctx do
    c = start!(ctx, 5_000)
    serve!(c, writer(self()), observe_ms: 60_000)
    lose!(c)
    refute_receive {:result, _, _}, 50
    Process.exit(c.att, :kill)
    assert_receive {:result, _, {:no_write, {:outcome, {:failed, :no_winner}}, ev, _}}, @t
    assert ev.upstream == :not_observed

    for {d_ms, opts} <- [
          {5_000, [observe_ms: 50]},
          {300, [observe_ms: 60_000, stream_grace_ms: 0]}
        ] do
      c = start!(ctx, d_ms)
      serve!(c, writer(self()), opts)
      lose!(c)
      assert_receive {:result, _, {:no_write, {:outcome, {:failed, :no_winner}}, ev, _}}, @t
      assert ev.upstream == :not_observed
      assert Process.alive?(c.att)
    end

    # Another outcome is final as it is, however long a report could be awaited.
    c = start!(ctx, 60_000)
    serve!(c, writer(self()), observe_ms: 60_000)
    Process.exit(ctx.auth, :kill)
    assert_receive {:result, _, {:no_write, {:outcome, {:failed, :authority_down}}, ev, _}}, @t
    assert ev.upstream == :not_observed
  end

  test "a complete stream waits for its owner's exit, at most 100 ms, and is complete either way",
       ctx do
    complete = fn c, res ->
      assert {:complete, %{terminal: :written, outcome: :done, cancel: :not_submitted}, _} = res
      safe!(res)
      # Nothing of the wait is left behind.
      assert {:monitors, []} = Process.info(c.req, :monitors)
      att = c.att
      refute Enum.any?(mailbox(c.req), &match?({:DOWN, _, :process, ^att, _}, &1))
    end

    # It was gone before the wait.
    c = start!(ctx, 5_000)
    serve!(c, writer(self(), true))
    elect!(c)
    finish(c, :term)
    reply(assert_writer!({:header, @rid}), :ok)
    marker = assert_writer!({:chunk, @marker})
    assert_receive {:finish, :ok}, @t
    ref = Process.monitor(c.att)
    Process.exit(c.att, :kill)
    assert_receive {:DOWN, ^ref, :process, _, _}, @t
    reply(marker, :ok)
    assert_receive {:result, _, res}, @t
    complete.(c, res)

    # It never exits: the bound ends the wait, and the owner is left alone.
    c = start!(ctx, 5_000)
    started = now()
    serve!(c, writer(self()))
    elect!(c)
    finish(c, :term)
    assert_receive {:result, _, res}, @t
    assert now() - started >= 100
    assert Process.alive?(c.att)
    complete.(c, res)

    # It exits right after its finish, as the real owner does: the result comes after that.
    c = start!(ctx, 5_000)
    serve!(c, writer(self()))
    elect!(c)
    {h, d} = {c.h, c.d}
    end_it = fn -> Handoff.finish(h, :term, @marker, deadline: d) && exit(:shutdown) end
    send(c.att, {:call, end_it})
    assert_receive {:result, _, res}, @t
    refute Process.alive?(c.att)
    complete.(c, res)
  end

  test "stream wait expires at D + grace: one cancel, no write; coordinator death before an outcome: no cancel",
       ctx do
    c = start!(ctx, 200)
    tr = trace!(c.req, [{Handoff, :submit_cancel, 2}])
    serve!(c, writer(self(), true), stream_grace_ms: 100)
    elect!(c)
    h = c.h
    assert_receive {:result, _, {:no_write, :receive_timeout, ev, _} = res}, @t
    assert now() >= c.d + 100
    safe!(res)
    assert %{cancel: :submitted, elected: true} = ev
    assert calls(tr, c.req, :args) == [{Handoff, :submit_cancel, [h, :receive_timeout]}]
    assert_receive {:att, {:telelem_handoff, ^h, {:cancel, :receive_timeout}}}, @t
    :trace.session_destroy(tr)

    c = start!(ctx, 5_000)
    tr = trace!(c.req, [{Handoff, :submit_cancel, 2}, {Handoff, :terminal_written, 2}])
    serve!(c, writer(self(), true))
    elect!(c)
    Process.exit(c.h, :kill)
    assert_receive {:result, _, {:no_write, :handoff_down, ev, _} = res}, @t
    safe!(res)
    assert %{cancel: :not_submitted, outcome: :not_observed} = ev
    assert calls(tr, c.req, :args) == []
  end

  test "markers in the writer state, the upstream terminal and an outcome reason are handed back privately and never in the log-safe parts",
       ctx do
    wm = "WRITER-MARKER-3c9f"
    om = "OUTCOME-MARKER-81d2"
    rm = "REASON-MARKER-6b40"

    # Complete: an arbitrary writer state and an arbitrary upstream terminal.
    c = start!(ctx, 5_000)
    serve!(c, writer(self(), true, %{secret: wm}))
    elect!(c)
    finish(c, {:usage, om})
    reply(assert_writer!({:header, @rid}), :ok)
    reply(assert_writer!({:chunk, @marker}), :ok)
    assert_receive {:result, _, {:complete, ev, pv} = res}, @t
    assert_receive {:finish, :ok}, @t
    safe!(res)
    for x <- [wm, om], do: refute(contains?(ev, x))
    assert ev.outcome == :done
    assert pv.writer.secret == wm and pv.writer.n == 2
    assert pv.outcome == {:done, {:usage, om}}

    # Aborted: the committed winner exits with an arbitrary reason.
    c = start!(ctx, 5_000)
    serve!(c, writer(self(), true, %{secret: wm}))
    elect!(c)
    h = c.h
    full = full_chunk("c1")
    credit = byte_size(full)
    assert att!(c, fn -> Handoff.transfer(h, full) end) == :ok
    reply(assert_writer!({:header, @rid}), :ok)
    reply(assert_writer!({:chunk, full}), :ok)
    assert_receive {:att, {:telelem_wire_credit, ^h, ^credit}}, @t
    Process.exit(c.att, {:shutdown, rm})
    assert_receive {:result, _, {:aborted, why, ev, pv} = res}, @t
    safe!(res)
    assert why == {:outcome, {:incomplete, :winner_down}}
    assert ev.outcome == {:incomplete, :winner_down}
    for x <- [wm, rm], do: refute(contains?({why, ev}, x))
    assert pv.outcome == {:incomplete, {:winner_down, {:shutdown, rm}}}
    assert pv.writer.secret == wm
  end

  # The ticket names no real table: only what is reported counts here.
  test "with a switch's ticket: the first output, then exactly one verdict, for every way to end",
       ctx do
    ended = fn c, code ->
      lose!(c)
      send(c.req, {:telelem_wire, c.att, :primary, {:ended, {:upstream_status, code}, %{}}})
    end

    complete = fn c ->
      finish(c, :term)
      reply(assert_writer!({:header, @rid}), :ok)
      reply(assert_writer!({:chunk, @marker}), :ok)
      clean!(c)
      Process.exit(c.att, :kill)
    end

    # The client goes away once the attempt is elected, or at the marker.
    gone = fn c ->
      assert att!(c, fn -> Handoff.transfer(c.h, "c1") end) == :ok
      reply(assert_writer!({:header, @rid}), {:error, :closed})
    end

    gone_last = fn c ->
      finish(c, :term)
      reply(assert_writer!({:header, @rid}), :ok)
      reply(assert_writer!({:chunk, @marker}), {:error, :closed})
    end

    # The attempt closes after its first bytes were written.
    cut = fn c ->
      assert att!(c, fn -> Handoff.transfer(c.h, "c1") end) == :ok
      reply(assert_writer!({:header, @rid}), :ok)
      reply(assert_writer!({:chunk, "c1"}), :ok)
      clean!(c)
    end

    # As `cut`, but the requester sees it only once D is over.
    cut_late = fn c ->
      assert att!(c, fn -> Handoff.transfer(c.h, "c1") end) == :ok
      reply(assert_writer!({:header, @rid}), :ok)
      ref = assert_writer!({:chunk, "c1"})
      clean!(c)
      wait_until!(c.d)
      reply(ref, :ok)
    end

    kill = fn c -> Process.exit(c.h, :kill) end
    log = SwitchLog.start(table = make_ref())
    nothing = fn _ -> :ok end

    for {name, d_ms, handle_d, steps, want} <- [
          {:complete, 5_000, 0, [&elect!/1, complete], [:output, :complete]},
          {:status_500, 5_000, 0, [&ended.(&1, 500)], [:failed]},
          {:status_400, 5_000, 0, [&ended.(&1, 400)], [:none]},
          {:cut, 5_000, 0, [&elect!/1, cut], [:output, :failed]},
          {:cut_late, 500, 0, [&elect!/1, cut_late], [:output, :none]},
          {:client_gone, 5_000, 0, [&elect!/1, gone], [:output, :none]},
          {:client_gone_last, 5_000, 0, [&elect!/1, gone_last], [:output, :none]},
          {:mismatch, 5_000, 1_000, [&elect!/1, &finish(&1, :term)], [:output, :none]},
          {:coordinator_killed, 5_000, 0, [&elect!/1, kill], [:output, :none]},
          {:expired, 100, 0, [nothing], [:none]}
        ] do
      c = start!(ctx, d_ms, handle_d: handle_d)
      c = put_in(c.handle.ticket, {table, 1, :ticket})
      serve!(c, writer(self(), true))
      for step <- steps, do: step.(c)
      assert_receive {:result, _, _}, @t
      assert {name, SwitchLog.reports(log)} == {name, want}
      Process.exit(c.att, :kill)
      await_no_live_grant!(ctx.auth)
    end
  end

  test "terminal mismatch (another D, or an empty marker): one error report, no write and no cancel",
       ctx do
    # The real coordinator's terminal carries its D; the handle states another.
    c = start!(ctx, 5_000, handle_d: 1_000)
    tr = trace!(c.req, [{Handoff, :submit_cancel, 2}, {Handoff, :terminal_written, 2}])
    serve!(c, writer(self(), true))
    elect!(c)
    h = c.h
    finish(c, :term)
    assert_receive {:result, _, {:no_write, {:terminal, :mismatch}, ev, pv} = res}, @t
    assert_receive {:finish, :ok}, @t
    safe!(res)
    assert %{header: :not_called, terminal: :mismatch, cancel: :not_submitted} = ev

    assert %{
             report: {:sent, :ok},
             outcome: {:incomplete, {:downstream_write, :terminal_mismatch}}
           } = ev

    assert pv.outcome == {:incomplete, {:downstream_write, :terminal_mismatch}}

    assert calls(tr, c.req, :args) == [
             {Handoff, :terminal_written, [h, {:error, :terminal_mismatch}]}
           ]

    refute_received {:writer, _, _, _}
    :trace.session_destroy(tr)

    # An empty marker keyed by the real coordinator, which has no terminal:
    # the one error report is refused and no outcome follows.
    c = start!(ctx, 5_000)
    tr = trace!(c.req, [{Handoff, :submit_cancel, 2}, {Handoff, :terminal_written, 2}])
    serve!(c, writer(self(), true), observe_ms: 100)
    elect!(c)
    h = c.h
    send(c.req, {:telelem_handoff, h, {:terminal, "", c.d}})
    assert_receive {:result, _, {:no_write, {:terminal, :mismatch}, ev, _} = res}, @t
    safe!(res)
    assert %{terminal: :mismatch, report: {:sent, {:error, :no_terminal}}} = ev
    assert %{outcome: :not_observed, cancel: :not_submitted} = ev

    assert calls(tr, c.req, :args) == [
             {Handoff, :terminal_written, [h, {:error, :terminal_mismatch}]}
           ]

    refute_received {:writer, _, _, _}
  end

  test "no outcome within observe_ms after the report: outcome_not_observed, not complete; no cancel",
       ctx do
    c = start!(ctx, 5_000)
    tr = trace!(c.req, [{Handoff, :submit_cancel, 2}, {Handoff, :terminal_written, 2}])
    serve!(c, writer(self(), true), observe_ms: 200)
    elect!(c)
    h = c.h

    # A valid terminal for exactly D, keyed by the real coordinator, which has
    # no terminal: it answers {:error, :no_terminal} and sends no outcome.
    send(c.req, {:telelem_handoff, h, {:terminal, @marker, c.d}})
    reply(assert_writer!({:header, @rid}), :ok)
    ref = assert_writer!({:chunk, @marker})
    t0 = now()
    reply(ref, :ok)

    assert_receive {:result, _, {:aborted, :outcome_not_observed, ev, pv} = res}, @t
    assert now() - t0 >= 200
    safe!(res)
    assert %{terminal: :written, written_late: false, outcome: :not_observed} = ev
    assert %{report: {:sent, {:error, :no_terminal}}, cancel: :not_submitted} = ev
    assert pv.report == {:sent, {:error, :no_terminal}}
    assert calls(tr, c.req, :args) == [{Handoff, :terminal_written, [h, :ok]}]
    assert Process.alive?(h)
    refute Enum.any?(mailbox(c.req), &match?({:telelem_handoff, ^h, {_, _}}, &1))
  end

  test "reply lost after the outcome was sent: done is queued before the coordinator dies; the reply is unconfirmed and done still completes",
       ctx do
    test = self()

    # Handoff sends the outcome, then calls on_event, then replies. Held in
    # on_event for the outcome, the coordinator has sent {:done, _} only.
    on_event = fn
      {:outcome, {:done, _}} ->
        send(test, {:on_event_outcome, self()})
        receive do: (:never -> :ok)

      _ ->
        :ok
    end

    c = start!(ctx, 5_000, handoff: [on_event: on_event])
    tr = trace!(c.req, [{Handoff, :submit_cancel, 2}, {Handoff, :terminal_written, 2}])
    serve!(c, writer(self(), true))
    elect!(c)
    h = c.h
    finish(c, :term)
    reply(assert_writer!({:header, @rid}), :ok)
    reply(assert_writer!({:chunk, @marker}), :ok)
    assert_receive {:on_event_outcome, ^h}, @t
    assert Enum.any?(mailbox(c.req), &match?({:telelem_handoff, ^h, {:done, :term}}, &1))
    refute_received {:result, _, _}
    Process.exit(h, :kill)

    assert_receive {:result, _, {:complete, ev, pv} = res}, @t
    safe!(res)
    assert %{terminal: :written, outcome: :done, report: {:sent, {:error, :unconfirmed}}} = ev
    assert %{cancel: :not_submitted} = ev
    assert pv.report == {:sent, {:error, :unconfirmed}} and pv.outcome == {:done, :term}
    assert calls(tr, c.req, :args) == [{Handoff, :terminal_written, [h, :ok]}]
  end

  test "D at Handoff's farthest accepted bound with the largest grace: the stream wait is representable and does not end early; one further step is refused before any effect" do
    test = self()
    h = idle()
    max = Handoff.max_deadline_ahead_ms()

    mk = fn d ->
      %Handle{
        request_id: "rq-far",
        handoff: h,
        guard: idle(),
        owner: idle(),
        witness: idle(),
        ref: make_ref(),
        deadline_ms: d
      }
    end

    # D + grace - now exceeds 2^32 - 1 ms: one unclamped wait would raise.
    d = now() + max
    assert d + 60_000 - now() > 4_294_967_295
    req = owner!()
    handle = mk.(d)
    go(req, fn -> Requester.serve(handle, writer(test), stream_grace_ms: 60_000) end)
    refute_receive {:result, ^req, _}, 300
    assert Process.alive?(req)
    assert {:current_function, {Requester, :stream, 1}} = Process.info(req, :current_function)

    Process.exit(h, :kill)
    assert_receive {:result, ^req, {:no_write, :handoff_down, ev, pv} = res}, @t
    safe!(res)
    assert %{deadline_ms: ^d, cancel: :not_submitted, report: :not_sent} = ev
    assert pv.handoff == h
    refute_received {:writer, _, _, _}

    # Past Handoff's range: refused before monitoring or writing anything.
    far = mk.(now() + max + 10_000)

    assert Requester.serve(far, writer(test), stream_grace_ms: 60_000) ==
             {:no_write, {:invalid, :handle}}

    assert {:monitors, []} = Process.info(self(), :monitors)
  end

  # ── helpers: real Handoff + cooperative attempt ─────────────────────────

  # A real coordinator whose requester is a fresh owner process and whose
  # only attempt (:primary) is a test actor, also the credit owner.
  # `opts`: `handoff:` extra Handoff options; `handle_d:` an offset added to
  # D in the handle only (the coordinator keeps D).
  defp start!(ctx, d_ms, opts \\ []) do
    req = owner!()
    att = actor()
    d = now() + d_ms

    {:ok, h} =
      Handoff.start(
        [
          requester: req,
          attempts: [:primary],
          admission_authority: ctx.auth,
          terminal_deadline: d,
          terminal_ack: true
        ]
        |> Keyword.merge(Keyword.get(opts, :handoff, []))
      )

    on_exit(fn -> Process.exit(h, :kill) end)

    handle = %Handle{
      request_id: @rid,
      handoff: h,
      guard: idle(),
      owner: att,
      witness: idle(),
      ref: make_ref(),
      deadline_ms: d + Keyword.get(opts, :handle_d, 0)
    }

    %{h: h, req: req, att: att, d: d, handle: handle}
  end

  defp serve!(c, w, opts \\ []), do: go(c.req, fn -> Requester.serve(c.handle, w, opts) end)

  defp elect!(c) do
    h = c.h
    assert {:ok, _} = att!(c, fn -> Handoff.attach(h, :primary) end)
    assert att!(c, fn -> Handoff.begin_dispatch(h, :primary) end) == :ok
    assert att!(c, fn -> Handoff.ready(h, :primary) end) == :release
  end

  # The attempt dispatches and closes with no winner.
  defp lose!(c) do
    h = c.h
    assert {:ok, _} = att!(c, fn -> Handoff.attach(h, :primary) end)
    assert att!(c, fn -> Handoff.begin_dispatch(h, :primary) end) == :ok
    assert att!(c, fn -> Handoff.cleaned(h, :primary, :possible) end) == :ok
  end

  defp finish(c, term) do
    h = c.h
    d = c.d
    test = self()

    send(
      c.att,
      {:call, fn -> send(test, {:finish, Handoff.finish(h, term, @marker, deadline: d)}) end}
    )
  end

  defp clean!(c) do
    h = c.h

    assert att!(c, fn -> Handoff.cleaned(h, :primary, :possible) end) in [
             :ok,
             {:error, :handoff_down}
           ]
  end

  # A chunk that is credited as soon as it is written: `text`, filled up to a portion.
  defp full_chunk(text), do: String.pad_trailing(text, Limits.credit_portion(), ".")

  # A round trip through the attempt actor: everything it was sent before
  # (credit included) has been forwarded to the test.
  defp sync!(c), do: att!(c, fn -> :ok end)

  defp att!(c, f) do
    send(c.att, {:call, f, self()})
    assert_receive {:res, att, r} when att == c.att, @t
    r
  end

  defp actor do
    test = self()

    pid =
      spawn(fn ->
        Stream.repeatedly(fn ->
          receive do
            {:call, f, from} -> send(from, {:res, self(), f.()})
            {:call, f} -> f.()
            msg -> send(test, {:att, msg})
          end
        end)
        |> Stream.run()
      end)

    on_exit(fn -> Process.exit(pid, :kill) end)
    pid
  end

  # The downstream owner: runs one function on {:go, f}, reports, then
  # stays alive (the coordinator monitors it) without reading its mailbox.
  defp owner! do
    test = self()

    pid =
      spawn(fn ->
        receive do: ({:go, f} -> send(test, {:result, self(), f.()}))
        receive do: (:never -> :ok)
      end)

    on_exit(fn -> Process.exit(pid, :kill) end)
    pid
  end

  defp go(r, f), do: send(r, {:go, f})

  defp seeded do
    [
      {:plug_conn, :sent},
      {:telelem_owner_witness, :seeded_ref, :owner_down, :seeded},
      {:telelem_handoff, :c.pid(0, 1, 0), {:data, "foreign"}}
    ]
  end

  defp seed!(r), do: for(m <- seeded(), do: send(r, m))

  defp writer(test, gate \\ false, extra \\ %{}),
    do: {Writer, Map.merge(extra, %{test: test, gate: gate, n: 0})}

  # The writer runs in the owner process and blocks on exactly this ref.
  defp assert_writer!(call) do
    assert_receive {:writer, pid, ^call, ref}, @t
    {pid, ref}
  end

  defp reply({pid, ref}, r), do: send(pid, {:writer_reply, ref, r})

  # ── helpers: tracing ────────────────────────────────────────────────────

  defp trace!(pid, mfas) do
    session = :trace.session_create(:serve_requester, self(), [])
    on_exit(fn -> :trace.session_destroy(session) end)
    for mfa <- mfas, do: :trace.function(session, mfa, true, [])
    1 = :trace.process(session, pid, true, [:call])
    session
  end

  defp calls(session, pid, mode \\ :mfa) do
    # Every traced call precedes the owner's result message, which was
    # already received; a sync on the session makes the tracer queue whole.
    ref = :trace.delivered(session, pid)
    assert_receive {:trace_delivered, ^pid, ^ref}, @t
    drain_calls(pid, mode, [])
  end

  defp drain_calls(pid, mode, acc) do
    receive do
      {:trace, ^pid, :call, {m, f, args}} ->
        c = if mode == :args, do: {m, f, args}, else: {m, f, length(args)}
        drain_calls(pid, mode, [c | acc])
    after
      0 -> Enum.reverse(acc)
    end
  end

  # ── helpers: Primary setup (as in PrimaryTest) ──────────────────────────

  defp cfg_opts(ctx, extra \\ []) do
    {:ok, ingress} = Ingress.config(ingress_opts(ctx))

    Keyword.merge(
      [
        ingress: ingress,
        authority: ctx.auth,
        store: ctx.store,
        tree: ctx.root,
        units: @units,
        limits: Limits.new(),
        coordinator_ms: 5_000,
        grace_ms: 5_000,
        activation_ms: 5_000
      ],
      extra
    )
  end

  defp ingress_opts(ctx, extra \\ []) do
    me = self()

    Keyword.merge(
      [
        authenticate: fn input ->
          send(me, {:authenticate, input})
          Principal.new(@tenant, "caller", :sandbox, [:dispatch])
        end,
        context: %Context{mode: :sandbox, store: {MemoryStore, ctx.routes}, revisions: Revision},
        bindings: ctx.bindings,
        route_id: "chat",
        max_attempts: 1,
        deadline_ceiling_ms: 60_000,
        max_body_bytes: 4096,
        clock: {Telelem.Instance.SystemClock, nil}
      ],
      extra
    )
  end

  defp reader(body) do
    me = self()

    fn max, remaining ->
      send(me, {:read_body, max, remaining})
      {:ok, body}
    end
  end

  defp rev1 do
    Revision.new!(
      route_id: "chat",
      rev: 1,
      deployments: ["a", "b"],
      preferred: "a",
      fallback_on_refusal: false,
      deadline_ms: 30_000,
      max_attempts: 1
    )
  end

  defp bindings!(dir) do
    %{cert: der} = :public_key.pkix_test_root_cert(~c"telelem requester test CA", [])
    pem = :public_key.pem_encode([{:Certificate, der, :not_encrypted}])
    fx = Path.join(dir, "fx")
    sb = Path.join(dir, "sbx")
    store_dir = Path.join(sb, "store")
    File.mkdir_p!(fx)
    File.mkdir_p!(store_dir)
    File.chmod!(store_dir, 0o700)

    doc = %{
      "version" => 2,
      "tenant_id" => @tenant,
      "mode" => "sandbox",
      "fixture_targets" => %{
        "a" => %{"host" => "127.0.0.1", "port" => 1, "ca_pem" => pem},
        "b" => %{"host" => "127.0.0.1", "port" => 2, "ca_pem" => pem}
      },
      "sandbox_store_root" => store_dir,
      "sandbox_signer_ref" => "sandbox:local-fixture"
    }

    {:ok, b} = Bootstrap.from_map(doc, fixture_root: fx, sandbox_root: sb)
    {:ok, p} = Principal.new(@tenant, "caller", :sandbox, [:dispatch])
    {:ok, %VerifiedTarget{} = t} = Telelem.Sandbox.resolve(p, b, "a")
    {b, t}
  end

  # ── helpers: generic ────────────────────────────────────────────────────

  defp await_monitor!(pid, on, until \\ nil) do
    until = until || now() + @t
    {:monitors, ms} = Process.info(pid, :monitors)

    cond do
      {:process, on} in ms -> :ok
      now() >= until -> flunk("#{inspect(pid)} does not monitor #{inspect(on)}")
      true -> await_monitor!(pid, on, until)
    end
  end

  defp await_mailbox!(pid, pred, until \\ nil) do
    until = until || now() + @t
    mb = mailbox(pid)

    cond do
      Enum.any?(mb, pred) -> mb
      now() >= until -> flunk("no matching message in #{inspect(pid)}: #{inspect(mb)}")
      true -> await_mailbox!(pid, pred, until)
    end
  end

  defp await_consumed!(pid, pred, until \\ nil) do
    until = until || now() + @t

    cond do
      not Enum.any?(mailbox(pid), pred) -> :ok
      now() >= until -> flunk("message never consumed by #{inspect(pid)}")
      true -> await_consumed!(pid, pred, until)
    end
  end

  defp await_no_live_grant!(auth, until \\ nil) do
    until = until || now() + @t
    snap = Authority.snapshot(auth)

    cond do
      snap.active == 0 -> :ok
      now() >= until -> flunk("grant never freed: #{inspect(snap.grants)}")
      true -> await_no_live_grant!(auth, until)
    end
  end

  # Also gives back the units of attempts that may have sent.
  defp reconcile_all!(auth) do
    await_no_live_grant!(auth)

    for {gid, %{state: :unresolved}} <- Authority.snapshot(auth).grants,
        do: assert({:ok, ^gid} = Authority.reconcile(auth, gid, 0))
  end

  defp wait_until!(t) do
    left = t - now()

    if left >= 0 do
      receive do
      after
        left + 1 -> wait_until!(t)
      end
    end
  end

  defp mailbox(pid), do: elem(Process.info(pid, :messages), 1)

  # The log-safe parts of a disposition hold only atoms, integers and the
  # request id: no pid, ref, function or other binary.
  defp safe!({:complete, ev, _private}), do: log_safe!(ev, ev.request_id)
  defp safe!({_, why, ev, _private}), do: log_safe!({why, ev}, Map.get(ev, :request_id))

  defp log_safe!(t, _rid) when is_atom(t) or is_integer(t), do: :ok
  defp log_safe!(t, rid) when is_binary(t) and t == rid, do: :ok
  defp log_safe!(t, rid) when is_tuple(t), do: log_safe!(Tuple.to_list(t), rid)
  defp log_safe!(t, rid) when is_list(t), do: Enum.each(t, &log_safe!(&1, rid))
  defp log_safe!(%{} = m, rid), do: log_safe!(Map.to_list(m), rid)
  defp log_safe!(t, _rid), do: flunk("not log-safe: #{inspect(t)}")

  defp resume(p) do
    if Process.alive?(p), do: :sys.resume(p)
  catch
    :exit, _ -> :ok
  end

  defp contains?(term, needle) when term === needle, do: true
  defp contains?(b, n) when is_binary(b) and is_binary(n), do: String.contains?(b, n)
  defp contains?(t, n) when is_tuple(t), do: t |> Tuple.to_list() |> contains?(n)
  defp contains?([h | t], n), do: contains?(h, n) or contains?(t, n)
  defp contains?(%{} = m, n), do: m |> Map.to_list() |> contains?(n)
  defp contains?(_, _), do: false

  defp idle do
    pid = spawn(fn -> receive do: (:never -> :ok) end)
    on_exit(fn -> Process.exit(pid, :kill) end)
    pid
  end

  defp now, do: System.monotonic_time(:millisecond)
end
