defmodule Telelem.Serve.FallbackTest.Upstream do
  @moduledoc false
  # A complete valid stream of the given events for every request, reported to
  # the test with the port it arrived on. At `:hold` it stops sending, for good;
  # at `:gate` until the test sends it `:go`. `[:no_headers]` never answers.
  import Plug.Conn

  def init(opts), do: opts

  def call(conn, %{test: test, events: events}) do
    {:ok, body, conn} = read_body(conn)
    send(test, {:upstream_request, get_sock_data(conn).port, body})

    if events == [:no_headers] do
      receive do: (:never -> :ok)
    end

    conn = conn |> put_resp_content_type("text/event-stream") |> send_chunked(200)

    Enum.reduce_while(events, conn, fn
      :hold, conn ->
        receive do: (:never -> {:halt, conn})

      :gate, conn ->
        send(test, {:upstream_gate, self()})
        receive do: (:go -> {:cont, conn})

      ev, conn ->
        case chunk(conn, ev) do
          {:ok, conn} -> {:cont, conn}
          {:error, _} -> {:halt, conn}
        end
    end)
  end
end

defmodule Telelem.Serve.FallbackTest.Writer do
  @moduledoc false
  @behaviour Telelem.Serve.Requester.Writer

  @impl true
  def header(%{test: test, client: client} = s, rid) do
    send(test, {:header, rid})
    if client == :gone, do: {:error, :closed}, else: {:ok, s}
  end

  @impl true
  def chunk(%{test: test} = s, bytes) do
    send(test, {:chunk, bytes})
    {:ok, s}
  end
end

defmodule Telelem.Serve.FallbackTest do
  @moduledoc """
  The proved-refusal backup through the serving pieces: `Ingress`
  (`max_attempts: 2`), `Primary`, the coordinator, `OwnerGuard`, the gated
  `Wire.Upstream` and `Requester`, on a real `Serve.Tree`, a real
  `Admission.Authority` with **one slot** and a real receipts store.

  A refusing deployment is a loopback port that is bound and never listens
  (the kernel refuses the connect). A serving one is Bandit over TLS on
  loopback in this VM, streaming more bytes than one credit window, so it
  completes only if the backup's owner gets the credit.

  Every test runs twice: without a holder of upstream connections, and with one, as in
  the ordinary composition. The rules here are the same with both.
  `route_store/upstream_reuse_test.exs` is about requests on a kept connection.

  Requests run in their own process, the requester. Barriers are messages,
  mailbox reads, `:sys.suspend/1` on the guards branch (in A3 on the authority,
  with `:erlang.suspend_process/1` on the attempt's owner) and monitors; no
  sleeps. `OwnerGuard.start/2` and `Handoff.submit_cancel/2` calls are counted
  with an isolated `:trace` session on the requester.

  Not covered: `Serve.HTTP`, a listener and the ordinary composition (all
  three are in `first_request_test.exs`), the real SDK, and an actual client
  socket closing (the writer's failure stands for it).

      scripts/mix test test/telelem/serve/fallback_test.exs --seed 0
  """
  use ExUnit.Case, async: true, parameterize: [%{reuse: false}, %{reuse: true}]

  alias Telelem.Admission.Authority
  alias Telelem.{Handoff, Instance}
  alias Telelem.Ops.{Context, MemoryStore}
  alias Telelem.Receipts.{Receipt, Store}
  alias Telelem.Route.Revision
  alias Telelem.Sandbox.{Bootstrap, Principal}
  alias Telelem.Serve.FallbackTest.{Upstream, Writer}
  alias Telelem.Serve.{Ingress, Primary, Requester, Tree}
  alias Telelem.Test.Serve.SwitchLog
  alias Telelem.Wire.{Holder, Limits, OwnerGuard}

  @moduletag :tmp_dir
  @t 2_000
  @io 10_000
  @units 4
  @window 1_024
  @tenant "local"
  @auth "AUTH-MARKER-91be"
  @body ~s({"marker":"BODY-MARKER-c8f2","stream":true})
  @marker "data: [DONE]\n\n"
  @san {:Extension, {2, 5, 29, 17}, false, [dNSName: ~c"localhost", iPAddress: <<127, 0, 0, 1>>]}
  @reader %{
    tenant_id: @tenant,
    subject_id: "operator",
    mode: :sandbox,
    permissions: [:receipt_read]
  }

  setup %{tmp_dir: dir, reuse: reuse} do
    # One slot, one attempt's units: a backup needs the primary's grant gone.
    isup =
      start_supervised!({
        Instance,
        id: :serve_fallback_gw,
        limits: %{slots: 1, units: @units},
        spool_dir: Path.join(dir, "spool"),
        reserve_ttl: nil
      })

    inst = Instance.handle(isup)
    auth = Instance.authority(inst)
    root = start_supervised!({Tree, []}, id: :tree, restart: :temporary)
    {:ok, pins} = Tree.resolve(root)
    on_exit(fn -> resume(pins.guards) end)

    %{
      dir: dir,
      inst: inst,
      auth: auth,
      root: root,
      pins: pins,
      holder: if(reuse, do: start_supervised!(holder_spec())),
      store: start_supervised!({Store, mode: :sandbox}, id: :receipts),
      routes: start_supervised!(MemoryStore, id: :routes),
      pki: pki()
    }
  end

  test "both attempts get the same holder and the request's tenant, or none", ctx do
    c = opened!(ctx, [])
    payload = c.handle.backup.guard_opts[:upstream]
    want = if ctx.reuse, do: [holder: Holder.current(ctx.holder), tenant: @tenant]
    assert payload[:reuse] == want
    # The primary's payload was sent to its owner, which is gone; its launch succeeded, so
    # it was valid. `upstream_reuse_test.exs` shows its effect.
    send(c.r, :serve)
    assert_receive {:result, _, {:no_write, {:outcome, {:failed, :no_winner}}, _, _}}, @io
    refusal_reported!(c)
  end

  # Each target decides for itself. `upstream_reuse_test.exs` shows the effect.
  test "a backup that does not allow reuse gets no holder", ctx do
    c = opened!(ctx, new: "b")
    assert c.handle.backup.guard_opts[:upstream][:reuse] == nil
    send(c.r, :serve)
    assert_receive {:result, _, {:no_write, {:outcome, {:failed, :no_winner}}, _, _}}, @io
    refusal_reported!(c)
  end

  # ── the backup serves ───────────────────────────────────────────────────

  # Both role assignments: the backup is the plan's, not a fixed lane.
  for {preferred, other} <- [{"a", "b"}, {"b", "a"}] do
    @preferred preferred
    @other other
    test "R1, preferred #{preferred}: refused, then #{other} serves the whole stream on its own credit",
         ctx do
      events = for(i <- 1..20, do: event(i)) ++ [stop()]
      total = events |> Enum.map(&byte_size/1) |> Enum.sum()
      # Without credit to the backup's owner it stops within what it starts with.
      assert total > 4 * @window
      assert total > @window + Limits.credit_portion() + 1_024

      port = serving_port!(ctx, events ++ [@marker])
      cfg = cfg!(ctx, %{@preferred => refusing_port(), @other => port}, preferred: @preferred)
      r = requester!()
      tr = trace!(r)
      go(r, run(cfg))
      assert_receive {:result, ^r, {:complete, ev, pv}}, @io

      assert %{credit: ^total, elected: true, cancel: :not_submitted} = ev
      assert %{elected: :backup, outcome: {:done, _}} = pv
      # One request, only at the backup, with the one prepared body.
      assert_received {:upstream_request, ^port, @body}
      refute_received {:upstream_request, _, _}
      assert written_events(ev) == events ++ [@marker]

      # The deployment in the evidence is the one that was dialed.
      assert [
               {:ingress, 0, :none, :none, :none},
               {:connect_refused, 1, @preferred, :none, :none},
               {:dispatch, 2, @other, :none, :possible},
               {:commit, 2, @other, :none, :possible},
               {:terminal, 0, :none, :done, :possible}
             ] = events!(ctx, ev.request_id)

      assert [{OwnerGuard, :start}, {OwnerGuard, :start}] = calls(tr, r)
    end
  end

  test "a client gone before the first byte is noticed at that first write; one cancel", ctx do
    port = serving_port!(ctx, [event(1), stop(), @marker])
    cfg = cfg!(ctx, %{"a" => refusing_port(), "b" => port})
    r = requester!()
    tr = trace!(r)
    go(r, run(cfg, :gone))
    assert_receive {:result, ^r, {:aborted, {:header, :failed}, ev, _}}, @io
    assert %{chunks: 0, credit: 0, cancel: :submitted} = ev
    assert written() == []
    calls = calls(tr, r)
    assert calls == [{OwnerGuard, :start}, {OwnerGuard, :start}, {Handoff, :submit_cancel}]
  end

  # The ungated path has the same check in `wire_upstream_test.exs`.
  test "the gated upstream socket is opened with nodelay", ctx do
    port = serving_port!(ctx, [event(1), :gate, stop(), @marker])
    r = requester!()
    go(r, run(cfg!(ctx, %{"a" => port})))
    assert_receive {:upstream_gate, upstream}, @io

    # The gateway's end of the connection, held open at the gate.
    assert [sock] =
             for(
               p <- Port.list(),
               Port.info(p, :name) == {:name, ~c"tcp_inet"},
               match?({:ok, {_, ^port}}, :inet.peername(p)),
               do: p
             )

    assert :inet.getopts(sock, [:nodelay]) == {:ok, [nodelay: true]}
    send(upstream, :go)
    assert_receive {:result, ^r, {:complete, _, _}}, @io
  end

  # ── no backup, or none that serves ──────────────────────────────────────

  test "R2: both refused: one failed outcome, two refusals, nothing written, no third launch",
       ctx do
    cfg = cfg!(ctx, %{"a" => refusing_port(), "b" => refusing_port()})
    r = requester!()
    tr = trace!(r)
    go(r, run(cfg))

    assert_receive {:result, ^r, {:no_write, {:outcome, {:failed, :no_winner}}, ev, _}}, @io
    assert ev.cancel == :not_submitted and ev.exposure == :none

    assert [
             {:ingress, 0, :none, :none, :none},
             {:connect_refused, 1, "a", :none, :none},
             {:connect_refused, 2, "b", :none, :none},
             {:terminal, 0, :none, :failed, :none}
           ] = events!(ctx, ev.request_id)

    assert [{OwnerGuard, :start}, {OwnerGuard, :start}] = calls(tr, r)
    assert Enum.all?(Authority.snapshot(ctx.auth).grants, fn {_, g} -> g.state != :dispatched end)
  end

  test "the backup lane not bound: one attempt, its refusal ends the request", ctx do
    cfg = cfg!(ctx, %{"a" => refusing_port()})
    r = requester!()
    tr = trace!(r)
    go(r, run(cfg))
    assert_receive {:result, ^r, {:no_write, {:outcome, {:failed, :no_winner}}, ev, _}}, @io
    assert [:ingress, :connect_refused, :terminal] = kinds!(ctx, ev.request_id)
    assert [{OwnerGuard, :start}] = calls(tr, r)
  end

  test "ingress configured for one attempt refuses the route", ctx do
    cfg = cfg!(ctx, %{"a" => refusing_port(), "b" => refusing_port()}, max_attempts: 1)
    r = requester!()
    go(r, run(cfg))
    assert_receive {:result, ^r, res}, @t
    assert {:no_write, {:start, {:ingress, :unsupported_attempt_policy}}, %{}, _} = res
    assert %{receipts: 0} = Store.stats(ctx.store)
  end

  # ── endings around the launch ───────────────────────────────────────────

  # The killed authority is reported by its supervisor; keep it out of the output.
  @tag :capture_log
  test "{:fallback, :backup} followed at once by authority loss: the loss is the outcome, nothing is launched",
       ctx do
    c = opened!(ctx, [])
    shown = inspect(c.handle)
    for x <- [@auth, "BODY-MARKER", "127.0.0.1"], do: refute(shown =~ x)
    assert %{deployment_id: "b"} = c.handle.backup

    # Control: the prepared backup really retains the body and its target. The
    # coordinator and both branches hold neither.
    for x <- [@body, "127.0.0.1"], do: assert(contains?(c.handle.backup.guard_opts, x))

    for p <- [c.handle.handoff, ctx.pins.coordinators, ctx.pins.guards],
        x <- [@auth, @body, "127.0.0.1"],
        do: refute(contains?(:sys.get_state(p), x))

    # Both are in the requester's mailbox before it looks at either.
    kill_authority!(ctx, c)
    send(c.r, :serve)

    assert_receive {:result, r, {:no_write, {:outcome, {:failed, :authority_down}}, ev, _}}, @t
    assert r == c.r and ev.cancel == :not_submitted and ev.exposure == :none
    refusal_reported!(c)
    # Only the primary's launch; no cancel.
    assert [{OwnerGuard, :start}] = calls(c.tr, c.r)

    assert [:ingress, :connect_refused, :authority_down, :terminal] =
             kinds!(ctx, ev.request_id)
  end

  @tag :capture_log
  test "authority loss while the requester is blocked in the launch: back by the launch's bound, with the loss as the outcome",
       ctx do
    act = 500
    c = opened!(ctx, activation_ms: act)
    :ok = :sys.suspend(ctx.pins.guards)
    t0 = now()
    send(c.r, :serve)
    await_mail!(ctx.pins.guards, &match?({:"$gen_call", _, {:start_child, _}}, &1))
    kill_authority!(ctx, c)

    assert_receive {:result, r, {:no_write, {:outcome, {:failed, :authority_down}}, ev, _}},
                   act + @t

    assert r == c.r and ev.cancel == :not_submitted
    refusal_reported!(c)
    # The launch itself was entered, and nothing waited beyond its limit but
    # scheduling.
    assert now() - t0 < act + @t
    assert [{OwnerGuard, :start}, {OwnerGuard, :start}] = calls(c.tr, c.r)
    :ok = :sys.resume(ctx.pins.guards)
    assert DynamicSupervisor.which_children(ctx.pins.guards) == []
  end

  test "a launch that fails by itself: one cancel, a closed reason, no dispatch", ctx do
    c = opened!(ctx, activation_ms: 500)
    :ok = :sys.suspend(ctx.pins.guards)
    send(c.r, :serve)

    assert_receive {:result, r, {:no_write, {:fallback, why}, ev, _} = res}, @t
    assert r == c.r and ev.cancel == :submitted and ev.exposure == :none
    refusal_reported!(c)
    # The backup's body, target and the auth input end with the requester's call.
    for x <- [@auth, @body, "127.0.0.1"], do: refute(contains?(res, x))
    # The launcher and the witness both act at the limit.
    assert why in [:expired, :witness_down]

    assert [{OwnerGuard, :start}, {OwnerGuard, :start}, {Handoff, :submit_cancel}] =
             calls(c.tr, c.r)

    h = c.handle.handoff
    hmon = c.hmon
    assert_receive {:DOWN, ^hmon, :process, ^h, _}, @t
    assert [:ingress, :connect_refused, :terminal] = kinds!(ctx, ev.request_id)

    # The start still queued at the held branch does no work.
    :ok = :sys.resume(ctx.pins.guards)
    assert DynamicSupervisor.which_children(ctx.pins.guards) == []
  end

  test "the requester dying inside the launch ends the request at once, not at the launch's limit",
       ctx do
    # A limit far beyond every wait here.
    c = opened!(ctx, activation_ms: 30_000)
    :ok = :sys.suspend(ctx.pins.guards)
    send(c.r, :serve)
    await_mail!(ctx.pins.guards, &match?({:"$gen_call", _, {:start_child, _}}, &1))

    Process.exit(c.r, :kill)
    h = c.handle.handoff
    hmon = c.hmon
    assert_receive {:DOWN, ^hmon, :process, ^h, _}, @t

    assert [:ingress, :connect_refused, :terminal] = kinds!(ctx, c.handle.request_id)
    :ok = :sys.resume(ctx.pins.guards)
  end

  test "a backup that dies with its GO, before it attached, ends the request at once: one launch, nothing sent",
       ctx do
    c = opened!(ctx, [])
    guards = ctx.pins.guards
    # The requester is stopped while the guard starts the owner, so that the owner can be too.
    :ok = :sys.suspend(guards)
    send(c.r, :serve)
    await_mail!(guards, &match?({:"$gen_call", _, {:start_child, _}}, &1))
    true = :erlang.suspend_process(c.r)
    :ok = :sys.resume(guards)
    await_mail!(c.r, &match?({:telelem_owner_guard, _, :watching, _, _}, &1))
    {:messages, ms} = Process.info(c.r, :messages)
    [owner] = for {:telelem_owner_guard, _, :watching, _, o} <- ms, do: o
    true = :erlang.suspend_process(owner)
    true = :erlang.resume_process(c.r)
    await_mail!(owner, &match?({:telelem_owner_go, _, _}, &1))
    Process.exit(owner, :kill)

    assert_receive {:result, r, {:no_write, why, ev, _}}, @t
    assert r == c.r and why == {:outcome, {:failed, :no_winner}}
    assert %{sends: 0, exposure: :none, cancel: :not_submitted} = ev
    assert [:ingress, :connect_refused, :terminal] = kinds!(ctx, c.handle.request_id)
    refusal_reported!(c)
    # The primary's launch and the backup's.
    assert calls(c.tr, c.r) == [{OwnerGuard, :start}, {OwnerGuard, :start}]
  end

  test "a fallback for a handle with no prepared backup launches nothing", ctx do
    c = opened!(ctx, [], &%{&1 | backup: nil})
    send(c.r, :serve)
    assert_receive {:result, r, {:no_write, {:fallback, :not_prepared}, ev, _}}, @t
    assert r == c.r and ev.cancel == :submitted and ev.exposure == :none
    refusal_reported!(c)
    assert [{OwnerGuard, :start}, {Handoff, :submit_cancel}] = calls(c.tr, c.r)
  end

  test "a launch that does not say whether its GO was sent is no proof that nothing was", ctx do
    c = opened!(ctx, [], &put_in(&1.backup.guard_opts, :not_options))
    send(c.r, :serve)
    assert_receive {:result, r, {:no_write, {:fallback, :unconfirmed}, ev, _}}, @t
    assert r == c.r and ev.cancel == :submitted and ev.exposure == :possible
    refusal_reported!(c)
  end

  # ── authority successor ─────────────────────────────────────────────────

  @tag :capture_log
  test "authority loss after commit: incomplete, no backup; the successor keeps the units, so the next request is refused",
       ctx do
    a = serving_port!(ctx, [event(1), :hold])
    cfg = cfg!(ctx, %{"a" => a, "b" => refusing_port()}, authority: ctx.inst)
    :ok = Instance.subscribe(ctx.inst)
    r = requester!()
    tr = trace!(r)
    go(r, run(cfg))
    assert_receive {:chunk, _}, @io
    Process.exit(ctx.auth, :kill)

    assert_receive {:result, ^r, {:aborted, {:outcome, {:incomplete, :authority_down}}, ev, _}},
                   @t

    assert %{chunks: 1, terminal: :none} = ev
    assert [{OwnerGuard, :start}] = calls(tr, r)

    assert [
             {:ingress, 0, :none, :none, :none},
             {:dispatch, 1, "a", :none, :possible},
             {:commit, 1, "a", :none, :possible},
             {:authority_down, 0, :none, :none, :possible},
             {:terminal, 0, :none, :incomplete, :possible}
           ] = events!(ctx, ev.request_id)

    # The slot is free once the attempt's owner is gone; its units are not.
    assert_receive {:telelem_admission, _, {:authority_up, second, 2}}, @t
    assert_receive {:telelem_admission, _, {:owner_down, _, [{gid, {:ok, gid}}]}}, @io
    r = requester!()
    go(r, run(cfg))

    assert_receive {:result, ^r, {:no_write, {:outcome, {:failed, :admission_refused}}, _, _}},
                   @io

    snap = Authority.snapshot(second)
    assert %{active: 0, encumbered_units: @units, spent_units: 0, available_units: 0} = snap
    assert [{^gid, %{state: :unresolved}}] = Map.to_list(snap.grants)

    # One request ever reached the deployment.
    assert_received {:upstream_request, ^a, _}
    refute_received {:upstream_request, _, _}
  end

  @tag :capture_log
  test "a successor serves the next request, under its own grant, from a released hold", ctx do
    a = serving_port!(ctx, [event(1), stop(), @marker])
    cfg = cfg!(ctx, %{"a" => a}, authority: ctx.inst)
    :ok = Instance.subscribe(ctx.inst)
    # The one slot and all units, never dispatched.
    {:ok, held} = Authority.reserve(ctx.auth, "held", self(), @units)
    Process.exit(ctx.auth, :kill)
    assert_receive {:telelem_admission, _, {:authority_up, second, 2}}, @t

    r = requester!()
    go(r, run(cfg))
    assert_receive {:result, ^r, {:complete, _, _}}, @io
    assert Authority.authorize(second, held) == {:error, :stale_incarnation}
    grants = Authority.snapshot(second).grants
    assert grants[held].state == :released
    assert [{{_, 2, _}, %{state: state}}] = Map.to_list(Map.delete(grants, held))
    assert state in [:dispatched, :unresolved]
  end

  @tag :capture_log
  test "A1, authority killed before response headers: failed, nothing written, no backup; the successor refunds nothing",
       ctx do
    a = serving_port!(ctx, [:no_headers])
    b = serving_port!(ctx, [event(1), stop(), @marker])
    cfg = cfg!(ctx, %{"a" => a, "b" => b}, authority: ctx.inst)
    :ok = Instance.subscribe(ctx.inst)
    r = requester!()
    tr = trace!(r)
    go(r, run(cfg))

    # The deployment has the whole request and is held before its first header.
    assert_receive {:upstream_request, ^a, @body}, @io
    {gid, owner} = dispatched!(ctx.auth)
    second = successor!(ctx, gid)

    assert_receive {:result, ^r, {:no_write, {:outcome, {:failed, :authority_down}}, ev, pv}}, @t

    assert %{elected: false, header: :not_called, terminal: :none, cancel: :not_submitted} = ev
    refute_received {:header, _}
    assert written() == []

    # With the coordinator gone, nothing can launch or record any more.
    h = pv.handoff
    hmon = Process.monitor(h)
    assert_receive {:DOWN, ^hmon, :process, ^h, _}, @io
    assert [{OwnerGuard, :start}] = calls(tr, r)

    assert [
             {:ingress, 0, :none, :none, :none},
             {:dispatch, 1, "a", :none, :possible},
             {:authority_down, 0, :none, :none, :possible},
             {:terminal, 0, :none, :failed, :possible}
           ] = events!(ctx, ev.request_id)

    unresolved!(second, gid, owner)
  end

  @tag :capture_log
  test "A3, authority killed after a completed stream: still done, the receipt is not revised; the successor refunds nothing",
       ctx do
    a = serving_port!(ctx, [event(1), :gate, stop(), @marker])
    b = serving_port!(ctx, [event(1), stop(), @marker])
    cfg = cfg!(ctx, %{"a" => a, "b" => b}, authority: ctx.inst)
    :ok = Instance.subscribe(ctx.inst)
    r = requester!()
    tr = trace!(r)
    go(r, run(cfg))
    assert_receive {:upstream_gate, upstream}, @io
    assert_received {:upstream_request, ^a, @body}
    {gid, owner} = dispatched!(ctx.auth)

    # Stop the owner while it waits for the terminal decision. The stream still
    # completes, but the coordinator, the receipt's one writer, stays to see the
    # authority die (at most its 5 s cleanup limit; past that this test fails).
    :ok = :sys.suspend(ctx.auth)
    send(upstream, :go)
    await_mail!(ctx.auth, &match?({:telelem_terminal_authorize, _, _}, &1), @io)
    true = :erlang.suspend_process(owner)
    :ok = :sys.resume(ctx.auth)

    # The client's whole stream, its end and the receipt all precede the kill.
    assert_receive {:result, ^r, {:complete, ev, pv}}, @io
    assert %{terminal: :written, outcome: :done, cancel: :not_submitted} = ev
    assert written_events(ev) == [event(1), stop(), @marker]
    before = receipt!(ctx, ev.request_id)
    assert %{observed_outcome: :done, exposure: :possible} = before

    assert [
             {:ingress, 0, :none, :none, :none},
             {:dispatch, 1, "a", :none, :possible},
             {:commit, 1, "a", :none, :possible},
             {:terminal, 0, :none, :done, :possible}
           ] = events!(ctx, ev.request_id)

    h = pv.handoff
    hmon = Process.monitor(h)
    assert %{outcome: {:done, _}, authority: :up} = Handoff.status(h)
    second = successor!(ctx, gid)
    await_lost!(h, now() + @t)
    assert receipt!(ctx, ev.request_id) == before

    # Nor on the coordinator's way out; after it there is no writer left.
    true = :erlang.resume_process(owner)
    assert_receive {:DOWN, ^hmon, :process, ^h, :normal}, @io
    assert receipt!(ctx, ev.request_id) == before
    assert [{OwnerGuard, :start}] = calls(tr, r)

    unresolved!(second, gid, owner)
  end

  # The one grant, dispatched under the first authority, and its owner.
  defp dispatched!(auth) do
    assert %{incarnation: 1, grants: grants} = Authority.snapshot(auth)
    assert [{gid, %{state: :dispatched, owner: owner}}] = Map.to_list(grants)
    {gid, owner}
  end

  # Kills the pinned authority; its successor holds the dispatched grant.
  defp successor!(%{auth: first} = ctx, gid) do
    mon = Process.monitor(first)
    Process.exit(first, :kill)
    assert_receive {:DOWN, ^mon, :process, ^first, :killed}, @t
    assert_receive {:telelem_admission, _, {:fenced, 2, %{released: [], held: [^gid]}}}, @t
    assert_receive {:telelem_admission, _, {:authority_up, second, 2}}, @t
    assert second != first and Instance.authority(ctx.inst) == second
    second
  end

  # Once its owner is gone the grant frees the slot, not the units, and it is
  # refused.
  defp unresolved!(auth, gid, owner) do
    assert_receive {:telelem_admission, _, {:owner_down, ^owner, [{^gid, {:ok, ^gid}}]}}, @io
    assert Authority.authorize(auth, gid) == {:error, :stale_incarnation}
    snap = Authority.snapshot(auth)
    assert %{active: 0, encumbered_units: @units, spent_units: 0, available_units: 0} = snap
    assert [{^gid, %{state: :unresolved}}] = Map.to_list(snap.grants)
  end

  # Bounded re-read of the live coordinator's status; no sleep.
  defp await_lost!(h, until) do
    assert %{outcome: {:done, _}, authority: authority} = Handoff.status(h)

    cond do
      authority == :lost -> :ok
      now() >= until -> flunk("the coordinator did not see the authority die")
      true -> await_lost!(h, until)
    end
  end

  # ── requests ────────────────────────────────────────────────────────────

  defp run(cfg, client \\ :here) do
    w = {Writer, %{test: self(), client: client}}
    fn -> Requester.run(cfg, @auth, &body/2, w) end
  end

  defp body(_max, _remaining), do: {:ok, @body}

  # A started request whose primary was refused: `{:fallback, :backup}` is in
  # the requester's mailbox and the requester waits for :serve.
  defp opened!(ctx, extra, change \\ & &1) do
    cfg = cfg!(ctx, %{"a" => refusing_port(), "b" => refusing_port()}, extra)
    test = self()
    r = requester!()
    tr = trace!(r)
    log = SwitchLog.start(table = make_ref())

    go(r, fn ->
      {:ok, handle} = Primary.start(cfg, @auth, &body/2)
      send(test, {:handle, handle})
      receive do: (:serve -> :ok)
      # The ticket names no real table: only what is reported counts here.
      handle = %{change.(handle) | ticket: {table, 1, :ticket}}
      Requester.serve(handle, {Writer, %{test: test, client: :here}})
    end)

    assert_receive {:handle, handle}, @t
    h = handle.handoff
    await_mail!(r, &match?({:telelem_handoff, ^h, {:fallback, :backup}}, &1), @io)
    %{r: r, tr: tr, log: log, handle: handle, hmon: Process.monitor(h)}
  end

  # A proved refusal is the one verdict, whatever happens then.
  defp refusal_reported!(c), do: assert(SwitchLog.reports(c.log) == [:failed])

  defp kill_authority!(ctx, c) do
    h = c.handle.handoff
    hmon = c.hmon
    Process.exit(ctx.auth, :kill)
    # The coordinator told the requester its outcome before it ended.
    assert_receive {:DOWN, ^hmon, :process, ^h, _}, @t
  end

  # Runs one function on {:go, f}, reports, then stays alive.
  defp requester! do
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

  defp written(acc \\ []) do
    receive do
      {:chunk, bytes} -> written([bytes | acc])
    after
      0 -> Enum.reverse(acc)
    end
  end

  # What a completed answer wrote, event by event. One write may carry several, but
  # only whole ones, and the marker goes alone, last. `chunks` counts the others.
  defp written_events(ev) do
    writes = written()
    assert {data, [@marker]} = Enum.split(writes, -1)
    assert ev.chunks == length(data) and ev.chunks > 0
    assert ev.credit == data |> Enum.map(&byte_size/1) |> Enum.sum()

    Enum.flat_map(writes, fn w ->
      {events, [""]} = w |> String.split("\n\n") |> Enum.split(-1)
      Enum.map(events, &(&1 <> "\n\n"))
    end)
  end

  # ── tracing (the requester's own calls) ─────────────────────────────────

  defp trace!(pid) do
    session = :trace.session_create(:serve_fallback, self(), [])
    on_exit(fn -> :trace.session_destroy(session) end)

    for mfa <- [{OwnerGuard, :start, 2}, {Handoff, :submit_cancel, 2}] do
      {:module, _} = Code.ensure_loaded(elem(mfa, 0))
      1 = :trace.function(session, mfa, true, [])
    end

    1 = :trace.process(session, pid, true, [:call])
    session
  end

  defp calls(session, pid) do
    ref = :trace.delivered(session, pid)
    assert_receive {:trace_delivered, ^pid, ^ref}, @t
    drain_calls(pid, [])
  end

  defp drain_calls(pid, acc) do
    receive do
      {:trace, ^pid, :call, {m, f, _args}} -> drain_calls(pid, [{m, f} | acc])
    after
      0 -> Enum.reverse(acc)
    end
  end

  # ── setup: configuration and deployments ────────────────────────────────

  defp cfg!(ctx, ports, opts \\ []) do
    rev =
      Revision.new!(
        route_id: "chat",
        rev: 1,
        deployments: ["a", "b"],
        preferred: Keyword.get(opts, :preferred, "a"),
        fallback_on_refusal: true,
        deadline_ms: 30_000,
        max_attempts: 2
      )

    :ok = MemoryStore.seed(ctx.routes, @tenant, rev)

    {:ok, ingress} =
      Ingress.config(
        authenticate: fn _ -> Principal.new(@tenant, "caller", :sandbox, [:dispatch]) end,
        context: %Context{mode: :sandbox, store: {MemoryStore, ctx.routes}, revisions: Revision},
        bindings: bindings!(ctx, ports, opts[:new]),
        route_id: "chat",
        max_attempts: Keyword.get(opts, :max_attempts, 2),
        deadline_ceiling_ms: 60_000,
        max_body_bytes: 4_096,
        clock: {Telelem.Instance.SystemClock, nil}
      )

    limits = Limits.new(window: @window, max_event: 512, high_water: 2_048, hard_cap: 65_536)

    {:ok, cfg} =
      Primary.config(
        ingress: ingress,
        authority: Keyword.get(opts, :authority, ctx.auth),
        store: ctx.store,
        holder: ctx.holder,
        tree: ctx.root,
        units: @units,
        limits: limits,
        coordinator_ms: 5_000,
        grace_ms: 5_000,
        activation_ms: Keyword.get(opts, :activation_ms, 5_000)
      )

    cfg
  end

  defp holder_spec,
    do: %{id: :holder, start: {Holder, :start_supervisor, []}, type: :supervisor}

  # `new`: the one target that does not allow reuse, or nil.
  defp bindings!(ctx, ports, new) do
    fx = Path.join(ctx.dir, "fx")
    sb = Path.join(ctx.dir, "sbx")
    store_dir = Path.join(sb, "store")
    File.mkdir_p!(fx)
    File.mkdir_p!(store_dir)
    File.chmod!(store_dir, 0o700)

    doc = %{
      "version" => 2,
      "tenant_id" => @tenant,
      "mode" => "sandbox",
      "fixture_targets" =>
        Map.new(ports, fn {id, port} ->
          {id, %{"host" => "127.0.0.1", "port" => port, "ca_pem" => ctx.pki.ca_pem}}
        end),
      "sandbox_store_root" => store_dir,
      "sandbox_signer_ref" => "sandbox:local-fixture"
    }

    {:ok, b} = Bootstrap.from_map(doc, fixture_root: fx, sandbox_root: sb)
    if new, do: put_in(b.fixture_targets[new].connections, :new), else: b
  end

  # Bound and never listening: the kernel refuses every connect, and nothing
  # else can take the port. The on_exit closure keeps the socket referenced.
  defp refusing_port do
    {:ok, s} = :socket.open(:inet, :stream, :tcp)
    :ok = :socket.bind(s, %{family: :inet, addr: {127, 0, 0, 1}, port: 0})
    {:ok, %{port: port}} = :socket.sockname(s)
    on_exit(fn -> :socket.close(s) end)
    port
  end

  defp serving_port!(ctx, events) do
    server = ctx.pki.server

    bandit =
      start_supervised!(
        {Bandit,
         plug: {Upstream, %{test: self(), events: events}},
         scheme: :https,
         ip: {127, 0, 0, 1},
         port: 0,
         startup_log: false,
         http_options: [compress: false, log_exceptions_with_status_codes: []],
         thousand_island_options: [
           shutdown_timeout: 200,
           transport_options: [cert: server[:cert], key: server[:key], cacerts: server[:cacerts]]
         ]}
      )

    {:ok, {_, port}} = ThousandIsland.listener_info(bandit)
    port
  end

  defp pki do
    opts = [digest: :sha256, key: {:namedCurve, :secp256r1}]

    %{server_config: server, client_config: client} =
      :public_key.pkix_test_data(%{
        server_chain: %{root: opts, peer: [{:extensions, [@san]} | opts]},
        client_chain: %{root: opts, peer: opts}
      })

    [root] = for c <- client[:cacerts], :public_key.pkix_is_issuer(server[:cert], c), do: c
    %{server: server, ca_pem: :public_key.pem_encode([{:Certificate, root, :not_encrypted}])}
  end

  defp event(i), do: sse(%{"content" => "#{i}:" <> String.duplicate("x", 300)}, nil)
  defp stop, do: sse(%{}, "stop")

  defp sse(delta, finish) do
    choice = %{"index" => 0, "delta" => delta}
    choice = if finish, do: Map.put(choice, "finish_reason", finish), else: choice
    "data: " <> JSON.encode!(%{"choices" => [choice]}) <> "\n\n"
  end

  # ── evidence and generic helpers ────────────────────────────────────────

  defp receipt!(ctx, id) do
    assert {:ok, %Receipt{completeness: :complete} = r} = Store.lookup(ctx.store, @reader, id)
    r
  end

  defp events!(ctx, id) do
    r = receipt!(ctx, id)
    for e <- r.events, do: {e.kind, e.attempt, e.deployment_id, e.outcome, e.exposure}
  end

  defp kinds!(ctx, id), do: ctx |> events!(id) |> Enum.map(&elem(&1, 0))

  # Bounded re-read of a live process's mailbox; no sleep.
  defp await_mail!(pid, pred, wait \\ @t), do: poll_mail!(pid, pred, now() + wait)

  defp poll_mail!(pid, pred, until) do
    {:messages, msgs} = Process.info(pid, :messages)

    cond do
      Enum.any?(msgs, pred) -> :ok
      now() >= until -> flunk("no matching message in #{inspect(pid)}")
      true -> poll_mail!(pid, pred, until)
    end
  end

  defp resume(p) do
    if Process.alive?(p), do: :sys.resume(p)
  catch
    :exit, _ -> :ok
  end

  # Deep search of a term, struct fields included.
  defp contains?(b, n) when is_binary(b), do: String.contains?(b, n)
  defp contains?(t, n) when is_tuple(t), do: t |> Tuple.to_list() |> contains?(n)
  defp contains?([h | t], n), do: contains?(h, n) or contains?(t, n)
  defp contains?(%{} = m, n), do: m |> Map.to_list() |> contains?(n)
  defp contains?(_, _), do: false

  defp now, do: System.monotonic_time(:millisecond)
end
