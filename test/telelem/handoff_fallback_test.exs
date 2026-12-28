defmodule Telelem.HandoffFallbackTest do
  @moduledoc """
  The proved pre-send refusal of `Telelem.Handoff` (`refused/2`), its
  `connect_refused` evidence, and the one backup it can open
  (`coordinator_grant: {:refusal_backup, units}`). Then the same backup after another
  failure of the primary (`failed/3` with `retry_on`): what it records, and each condition
  that keeps it closed. `route_store/refusal_retry_test.exs` has the serving path.

  Listener-free except for the one case named below. One `Telelem.Instance`,
  its real `Telelem.Admission.Authority` (one slot, units for exactly one
  attempt) and one real `Telelem.Receipts.Store`. The test process
  is the requester and receives the coordinator's trace. Attempts are
  scripted fakes with no socket: a fake "sends" (`{:fake_http, fake}`) only on
  `begin_dispatch/3 == :ok`.

  The last cases run the real gated `Telelem.Wire.Upstream` through
  `Telelem.Wire.OwnerGuard`: its connect is refused by the kernel (a loopback
  port that is bound and never listens), or accepted by a local listener that
  closes before TLS (the one listener here; an ambiguous failure).

  Not covered: ingress, a launcher on the serving path, any SDK, a completed
  TLS handshake.

      scripts/mix test test/telelem/handoff_fallback_test.exs --seed 0
  """
  use ExUnit.Case, async: true

  alias Telelem.Admission.Authority
  alias Telelem.{Handoff, Instance}
  alias Telelem.Receipts.{Receipt, Store}
  alias Telelem.Route.{Plan, Revision}
  alias Telelem.Sandbox.VerifiedTarget
  alias Telelem.Serve.Ingress.Prepared
  alias Telelem.Wire.{Limits, OwnerGuard}

  @moduletag :tmp_dir
  @t 1_000
  @dial 5_000
  @window 300
  @units 4
  @tag_h :telelem_handoff
  @trace :telelem_handoff_trace
  @marker "data: [DONE]\n\n"
  @reader %{
    tenant_id: "local",
    subject_id: "operator",
    mode: :sandbox,
    permissions: [:receipt_read]
  }

  setup %{tmp_dir: dir} = tags do
    # One slot: a backup fits only if the primary's grant freed it before the
    # backup reserves. Units for one attempt too, unless the test's tag says two.
    sup =
      start_supervised!({
        Instance,
        id: :handoff_fallback_gw,
        limits: %{slots: 1, units: @units * Map.get(tags, :sends, 1)},
        spool_dir: Path.join(dir, "spool"),
        reserve_ttl: nil
      })

    inst = Instance.handle(sup)
    :ok = Instance.subscribe(inst)
    auth = Instance.authority(inst)

    on_exit(fn ->
      try do
        if Process.alive?(auth), do: :sys.resume(auth)
      catch
        :exit, _ -> :ok
      end
    end)

    %{inst: inst, auth: auth, store: start_supervised!({Store, mode: :sandbox})}
  end

  # ── options and metadata ────────────────────────────────────────────────

  test "refusal backup is exact: its two attempts and a backup deployment in the metadata",
       ctx do
    base = h_opts(ctx, "opts", [])

    for {grant, ids} <- [
          {{:refusal_backup, @units}, [:primary]},
          {{:refusal_backup, @units}, [:backup, :primary]},
          {{:refusal_backup, @units}, [:primary, :backup, :third]},
          {{:refusal_backup, 0}, [:primary, :backup]},
          {{:one_primary, @units}, [:primary, :backup]}
        ] do
      opts = Keyword.merge(base, coordinator_grant: grant, attempts: ids)
      assert {:error, {:bad_option, :coordinator_grant}} = Handoff.start(opts), inspect(ids)
    end

    good = base[:receipts][:meta]

    for meta <- [
          Map.delete(good, :backup_deployment_id),
          %{good | backup_deployment_id: "a"},
          %{good | backup_deployment_id: :none},
          %{good | backup_deployment_id: nil},
          %{good | backup_deployment_id: "not an id"}
        ] do
      opts = Keyword.put(base, :receipts, Keyword.put(base[:receipts], :meta, meta))
      assert {:error, {:bad_option, :receipts}} = Handoff.start(opts), inspect(meta)
    end

    # One attempt with a backup deployment is a mismatch too.
    one = Keyword.merge(base, coordinator_grant: {:one_primary, @units}, attempts: [:primary])
    assert {:error, {:bad_option, :receipts}} = Handoff.start(one)

    assert %{receipts: 0, rejected: 0} = Store.stats(ctx.store)
    assert Authority.snapshot(ctx.auth).grants == %{}
  end

  test "receipt_meta/1 names the backup only for a plan and revision that both allow it" do
    rev = fn opts ->
      Revision.new!(
        [route_id: "chat", rev: 1, deployments: ["a", "b"], preferred: "a", deadline_ms: 5_000] ++
          opts
      )
    end

    two = rev.(fallback_on_refusal: true, max_attempts: 2)
    one = rev.(fallback_on_refusal: false, max_attempts: 1)

    prepared = fn r, backup, attempts ->
      %Prepared{
        gateway_id: "gw-1",
        tenant_id: "local",
        subject_id: "operator",
        mode: :sandbox,
        route_id: "chat",
        revision: r,
        plan: %Plan{
          rev: 1,
          digest: r.digest,
          primary: "a",
          backup: backup,
          absolute_deadline_ms: 5_000,
          max_attempts: attempts
        },
        target: nil,
        max_attempts: attempts,
        accepted_at_ms: 0,
        deadline_ms: 5_000,
        body: "{}"
      }
    end

    assert {:ok, %{deployment_id: "a", backup_deployment_id: "b"}} =
             Handoff.receipt_meta(prepared.(two, "b", 2))

    # The backup lane was not eligible: one attempt, no backup named.
    assert {:ok, meta} = Handoff.receipt_meta(prepared.(two, :none, 1))
    refute Map.has_key?(meta, :backup_deployment_id)

    for bad <- [
          prepared.(one, "b", 2),
          prepared.(two, "b", 1),
          prepared.(two, "a", 2),
          prepared.(two, "c", 2)
        ] do
      assert {:error, :invalid_prepared} = Handoff.receipt_meta(bad)
    end
  end

  # ── accepted refusal ────────────────────────────────────────────────────

  test "R1: primary refused, its grant released first, one backup completes in the same one slot",
       ctx do
    trace_receive!(ctx.auth)
    r = start_h!(ctx, "r1")
    %{h: h} = r
    [p, b] = [fake(r, :primary), fake(r, :backup)]

    assert {:ok, _} = step!(p, :attach)
    # Not opened: refused before any registration or reservation.
    assert {:error, :not_permitted} = step!(b, :attach)
    assert %{grant: :reserved, attempts: %{backup: %{pid: nil}}} = Handoff.status(h)

    assert :ok = step!(p, :refused)
    assert_receive {@tag_h, ^h, {:fallback, :backup}}, @t

    # The evidence is there as soon as the requester can know.
    assert [{:ingress, 0, :none, _, :none}, {:connect_refused, 1, "a", :none, :none}] =
             events!(ctx, "r1")

    assert {:ok, _} = step!(b, :attach)

    assert [{gid1, %{owner: ^p, state: :released}}, {gid2, %{owner: ^b, state: :reserved}}] =
             grants(ctx.auth)

    assert :ok = step!(b, :begin_dispatch)
    assert_receive {:fake_http, ^b}, @t
    assert :release = step!(b, :ready)
    assert_receive {@tag_h, ^h, {:elected, :backup}}, @t
    assert :ok = step!(b, {:transfer, "chunk"})
    assert_receive {@tag_h, ^h, {:data, "chunk"}}, @t
    assert :ok = step!(b, {:finish, :t, @marker})
    assert_receive {@tag_h, ^h, {:terminal, @marker, _}}, @t
    assert :ok = Handoff.terminal_written(h, :ok)
    assert_receive {@tag_h, ^h, {:done, :t}}, @t

    assert [
             {:ingress, 0, :none, :none, :none},
             {:connect_refused, 1, "a", :none, :none},
             {:dispatch, 2, "b", :none, :possible},
             {:commit, 2, "b", :none, :possible},
             {:terminal, 0, :none, :done, :possible}
           ] = events!(ctx, "r1")

    assert %{completeness: :complete, exposure: :possible} = lookup!(ctx, "r1")

    assert :ok = step!(b, {:cleanup, :possible})
    report = closed!(r)
    assert %{primary: %{cleanup: :ack, charge: :none}} = report.attempts
    assert %{winner: :backup, possible_charges: [:backup]} = report

    # The primary was never authorized; its cancel precedes the backup's
    # reservation; one authorize in total.
    assert [
             {:reserve, _, ^p, @units},
             {:cancel, ^gid1},
             {:reserve, _, ^b, @units},
             {:authorize, ^gid2}
           ] = authority_requests!(ctx.auth, h)

    refute_received {:fake_http, _}
    refute_received {@tag_h, ^h, {:fallback, _}}
  end

  test "R2: both refused: two connect_refused, failed, no exposure, no third attempt", ctx do
    trace_receive!(ctx.auth)
    r = start_h!(ctx, "r2")
    %{h: h} = r
    [p, b] = [fake(r, :primary), fake(r, :backup)]

    assert {:ok, _} = step!(p, :attach)
    assert :ok = step!(p, :refused)
    assert_receive {@tag_h, ^h, {:fallback, :backup}}, @t
    assert {:ok, _} = step!(b, :attach)
    assert :ok = step!(b, :refused)

    assert_receive {@tag_h, ^h, {:failed, :no_winner}}, @t
    assert %{possible_charges: []} = closed!(r)
    assert both_refused() == events!(ctx, "r2")
    assert %{completeness: :complete, exposure: :none} = lookup!(ctx, "r2")

    refute Enum.any?(authority_requests!(ctx.auth, h), &match?({:authorize, _}, &1))
    refute_received {@tag_h, ^h, {:fallback, _}}
    refute_received {:fake_http, _}
  end

  test "one attempt: a proved refusal is recorded, and nothing falls back", ctx do
    r = start_h!(ctx, "one", one_primary: true)
    %{h: h} = r
    p = fake(r, :primary)
    assert {:ok, _} = step!(p, :attach)
    assert :ok = step!(p, :refused)
    assert_receive {@tag_h, ^h, {:failed, :no_winner}}, @t
    _ = closed!(r)

    assert [
             {:ingress, 0, :none, :none, :none},
             {:connect_refused, 1, "a", :none, :none},
             {:terminal, 0, :none, :failed, :none}
           ] = events!(ctx, "one")

    refute_received {@tag_h, ^h, {:fallback, _}}
  end

  # ── not a proved refusal ────────────────────────────────────────────────

  test "an ambiguous end of the primary never opens the backup and records no refusal", ctx do
    for {id, how, charge} <- [{"amb-ack", :cleanup, :none}, {"amb-crash", :kill, :possible}] do
      r = start_h!(ctx, id)
      %{h: h} = r
      p = fake(r, :primary)
      assert {:ok, _} = step!(p, :attach)

      if how == :cleanup,
        do: assert(:ok = step!(p, {:cleanup, :none})),
        else: Process.exit(p, :kill)

      assert_receive {@tag_h, ^h, {:failed, _}}, @t
      report = closed!(r)
      assert %{primary: %{charge: ^charge}} = report.attempts
      assert %{backup: %{cleanup: :never_registered, charge: :none}} = report.attempts
      refute_received {@tag_h, ^h, {:fallback, _}}

      assert [{:ingress, _, _, _, _}, {:terminal, 0, :none, :failed, :none}] = events!(ctx, id)
      # Its owner is still alive in the first case: end it, freeing the slot.
      Process.exit(p, :kill)
      await_free!(ctx.auth)
    end
  end

  test "a refusal claimed after the send permission proves nothing: exposure stays, no backup",
       ctx do
    r = start_h!(ctx, "late-claim")
    %{h: h} = r
    p = fake(r, :primary)
    assert {:ok, _} = step!(p, :attach)
    assert :ok = step!(p, :begin_dispatch)
    assert :ok = step!(p, :refused)

    assert_receive {@tag_h, ^h, {:failed, :no_winner}}, @t
    assert %{possible_charges: [:primary]} = closed!(r)
    refute_received {@tag_h, ^h, {:fallback, _}}

    assert [
             {:ingress, 0, :none, :none, :none},
             {:dispatch, 1, "a", :none, :possible},
             {:terminal, 0, :none, :failed, :possible}
           ] = events!(ctx, "late-claim")

    # Not refunded.
    assert [{_, %{owner: ^p, state: :dispatched}}] = grants(ctx.auth)
    assert %{encumbered_units: @units} = Authority.snapshot(ctx.auth)
  end

  test "only the registered attempt can report, and only once", ctx do
    r = start_h!(ctx, "callers")
    %{h: h} = r
    [p, b] = [fake(r, :primary), fake(r, :backup)]

    assert {:error, :not_attached} = step!(p, :refused)
    assert {:ok, _} = step!(p, :attach)
    assert {:error, :not_attached} = Handoff.refused(h, :primary)
    assert {:error, :unknown_attempt} = Handoff.refused(h, :other)
    assert {:error, :not_attached} = step!(b, :refused)
    assert %{grant: :reserved, outcome: nil} = Handoff.status(h)
    refute_received {@tag_h, ^h, _}

    assert :ok = step!(p, :refused)
    assert_receive {@tag_h, ^h, {:fallback, :backup}}, @t
    assert {:error, :duplicate} = step!(p, :refused)
    assert {:error, :duplicate} = step!(p, {:cleanup, :possible})
    assert {:cancel, :closed} = step!(p, :attach)
    refute_received {@tag_h, ^h, _}
    assert [:ingress, :connect_refused] = kinds!(ctx, "callers")
  end

  test "without coordinator_grant, refused/2 is only the cleanup" do
    {:ok, h} = Handoff.start(requester: self(), attempts: [:primary, :backup])
    on_exit(fn -> Process.exit(h, :kill) end)
    p = fake(%{h: h, d: nil}, :primary)
    assert {:ok, _} = step!(p, :legacy_attach)
    assert :ok = step!(p, :refused)

    assert %{outcome: nil, attempts: %{primary: %{cleanup: :ack, charge: :none}}} =
             Handoff.status(h)

    refute_received {@tag_h, ^h, _}
  end

  # ── races ───────────────────────────────────────────────────────────────

  test "cancel before the refusal: only the cleanup; the terminal stays last", ctx do
    r = start_h!(ctx, "cancel-first")
    %{h: h} = r
    p = fake(r, :primary)
    assert {:ok, _} = step!(p, :attach)
    assert :ok = Handoff.cancel(h, :client_gone)
    assert_receive {@tag_h, ^h, {:failed, :client_gone}}, @t
    assert :ok = step!(p, :refused)
    _ = closed!(r)

    refute_received {@tag_h, ^h, {:fallback, _}}
    assert [:ingress, :terminal] = kinds!(ctx, "cancel-first")
    assert %{completeness: :complete, exposure: :none} = lookup!(ctx, "cancel-first")
  end

  test "cancel after the refusal: the opened backup can no longer attach", ctx do
    r = start_h!(ctx, "cancel-second")
    %{h: h} = r
    [p, b] = [fake(r, :primary), fake(r, :backup)]
    assert {:ok, _} = step!(p, :attach)
    assert :ok = step!(p, :refused)
    assert_receive {@tag_h, ^h, {:fallback, :backup}}, @t
    assert :ok = Handoff.cancel(h, :client_gone)
    assert_receive {@tag_h, ^h, {:failed, :client_gone}}, @t
    assert %{backup: %{cleanup: :never_registered}} = closed!(r).attempts

    assert {:error, :handoff_down} = step!(b, :attach)
    assert [:ingress, :connect_refused, :terminal] = kinds!(ctx, "cancel-second")
    await_free!(ctx.auth)
  end

  test "a refusal handled at or after the deadline is recorded but opens nothing", ctx do
    r = start_h!(ctx, "late-refusal", deadline: now() + @window)
    %{h: h} = r
    p = fake(r, :primary)
    assert {:ok, _} = step!(p, :attach)

    # Queued before the coordinator's own deadline timer, handled after it.
    :ok = :sys.suspend(h)
    ref = step_async(p, :refused)
    refusal? = &match?({:"$gen_call", {^p, _}, {:refused, :primary}}, &1)
    timer? = &match?({:terminal_deadline, _}, &1)
    await_mailbox!(h, &Enum.any?(&1, refusal?))
    msgs = await_mailbox!(h, &Enum.any?(&1, timer?), @window + @t)

    assert Enum.find_index(msgs, refusal?) < Enum.find_index(msgs, timer?),
           "setup took longer than the #{@window} ms window"

    :ok = :sys.resume(h)

    assert :ok = await_step!(p, ref)
    assert_receive {@tag_h, ^h, {:failed, :dispatch_deadline}}, @t
    _ = closed!(r)
    refute_received {@tag_h, ^h, {:fallback, _}}
    assert [:ingress, :connect_refused, :terminal] = kinds!(ctx, "late-refusal")
  end

  test "the deadline between the attempts ends the request; the backup never attached", ctx do
    r = start_h!(ctx, "deadline-between", deadline: now() + @window)
    %{h: h} = r
    p = fake(r, :primary)
    assert {:ok, _} = step!(p, :attach)
    assert :ok = step!(p, :refused)
    assert_receive {@tag_h, ^h, {:fallback, :backup}}, @t
    assert_receive {@tag_h, ^h, {:failed, :dispatch_deadline}}, @window + @t
    assert %{backup: %{cleanup: :never_registered, charge: :none}} = closed!(r).attempts

    assert [_, _, {:terminal, 0, :none, :failed, :none}] = events!(ctx, "deadline-between")
  end

  # The killed authority is reported by its supervisor; keep it out of the output.
  @tag :capture_log
  test "authority loss between the attempts ends the request; the successor holds nothing",
       ctx do
    r = start_h!(ctx, "auth-between")
    %{h: h} = r
    [p, b] = [fake(r, :primary), fake(r, :backup)]
    assert {:ok, _} = step!(p, :attach)
    assert :ok = step!(p, :refused)
    assert_receive {@tag_h, ^h, {:fallback, :backup}}, @t
    await_free!(ctx.auth)

    Process.exit(ctx.auth, :kill)
    assert_receive {@tag_h, ^h, {:failed, {:authority_down, :killed}}}, @t
    _ = closed!(r)
    assert_receive {:telelem_admission, _, {:fenced, 2, %{released: [], held: []}}}, @t

    assert {:error, :handoff_down} = step!(b, :attach)

    assert [
             {:ingress, 0, :none, :none, :none},
             {:connect_refused, 1, "a", :none, :none},
             {:authority_down, 0, :none, :none, :none},
             {:terminal, 0, :none, :failed, :none}
           ] = events!(ctx, "auth-between")

    refute_received {:fake_http, _}
  end

  test "the freed slot taken by other work: the backup is refused admission, nothing is sent",
       ctx do
    r = start_h!(ctx, "slot-taken")
    %{h: h} = r
    [p, b] = [fake(r, :primary), fake(r, :backup)]
    assert {:ok, _} = step!(p, :attach)
    assert :ok = step!(p, :refused)
    assert_receive {@tag_h, ^h, {:fallback, :backup}}, @t
    await_free!(ctx.auth)
    assert {:ok, _} = Authority.reserve(ctx.auth, :other_work, idle(), @units)

    assert {:cancel, :admission_refused} = step!(b, :attach)
    assert_receive {@tag_h, ^h, {:failed, :admission_refused}}, @t
    assert :ok = step!(b, {:cleanup, :none})
    _ = closed!(r)
    assert [:ingress, :connect_refused, :terminal] = kinds!(ctx, "slot-taken")
    assert %{exposure: :none} = lookup!(ctx, "slot-taken")
    refute_received {:fake_http, _}
  end

  test "the register timer closes only the unopened backup, not the pending reservation",
       ctx do
    r = start_h!(ctx, "register", register_timeout: @window)
    %{h: h} = r
    p = fake(r, :primary)

    :ok = :sys.suspend(ctx.auth)
    ref = step_async(p, :attach)

    assert_receive {@trace, ^h, {:attempt_closed, :backup, :never_registered, :none}},
                   @window + @t

    assert %{grant: :reserving, outcome: nil} = Handoff.status(h)
    :ok = :sys.resume(ctx.auth)
    assert {:ok, _} = await_step!(p, ref)

    # Fails closed: the refusal is recorded, but there is no backup left.
    assert :ok = step!(p, :refused)
    assert_receive {@tag_h, ^h, {:failed, :no_winner}}, @t
    _ = closed!(r)
    refute_received {@tag_h, ^h, {:fallback, _}}
    assert [:ingress, :connect_refused, :terminal] = kinds!(ctx, "register")
  end

  # ── retry after another failure (`failed/3`) ────────────────────────────

  test "retry_on takes only the two classes, and only with a backup", ctx do
    base = h_opts(ctx, "retry-opts", [])

    for bad <- [nil, :upstream_refused, [:connect_refused], [:upstream_refused, :other]] do
      assert {:error, {:bad_option, :retry_on}} = Handoff.start([retry_on: bad] ++ base),
             inspect(bad)
    end

    one = h_opts(ctx, "retry-opts", one_primary: true, retry_on: [:upstream_refused])
    assert {:error, {:bad_option, :retry_on}} = Handoff.start(one)
  end

  @tag sends: 2
  test "R3: refused by the upstream, then the backup completes: two sends, one per deployment",
       ctx do
    trace_receive!(ctx.auth)
    r = start_h!(ctx, "r3", retry_on: [:upstream_refused])
    %{h: h} = r
    p = sent!(r, :primary)
    assert :ok = step!(p, {:failed, :upstream_refused})
    assert_receive {@tag_h, ^h, {:fallback, :backup}}, @t

    # The evidence is there as soon as the requester can know.
    assert [_, _, {:upstream_refused, 1, "a", :none, :possible}] = events!(ctx, "r3")

    b = sent!(r, :backup)
    # The primary's slot is free, its units are not.
    assert [{gid1, %{owner: ^p, state: :unresolved}}, {gid2, %{owner: ^b, state: :dispatched}}] =
             grants(ctx.auth)

    snap = Authority.snapshot(ctx.auth)
    assert {snap.active, snap.encumbered_units} == {1, 2 * @units}

    assert :release = step!(b, :ready)
    assert :ok = step!(b, {:transfer, "chunk"})
    assert :ok = step!(b, {:finish, :t, @marker})
    assert :ok = Handoff.terminal_written(h, :ok)
    assert_receive {@tag_h, ^h, {:done, :t}}, @t

    assert [
             {:ingress, 0, :none, :none, :none},
             {:dispatch, 1, "a", :none, :possible},
             {:upstream_refused, 1, "a", :none, :possible},
             {:dispatch, 2, "b", :none, :possible},
             {:commit, 2, "b", :none, :possible},
             {:terminal, 0, :none, :done, :possible}
           ] = events!(ctx, "r3")

    assert %{completeness: :complete, exposure: :possible} = lookup!(ctx, "r3")

    assert :ok = step!(b, {:cleanup, :possible})
    assert %{winner: :backup, possible_charges: [:primary, :backup]} = closed!(r)

    # The slot is freed before the backup asks for one.
    assert [
             {:reserve, _, ^p, @units},
             {:authorize, ^gid1},
             {:cancel, ^gid1},
             {:reserve, _, ^b, @units},
             {:authorize, ^gid2}
           ] = authority_requests!(ctx.auth, h)

    # One permission each, which the requester can count.
    assert_received {@tag_h, ^h, {:permitted, :primary}}
    assert_received {@tag_h, ^h, {:permitted, :backup}}
    refute_received {@tag_h, ^h, {:permitted, _}}
    refute_received {:fake_http, _}
    refute_received {@tag_h, ^h, {:fallback, _}}
  end

  @tag sends: 3
  test "R4: the backup fails too: the end, although units for a third send are left", ctx do
    r = start_h!(ctx, "r4", retry_on: [:upstream_refused, :attempt_failed])
    %{h: h} = r
    p = sent!(r, :primary)
    assert :ok = step!(p, {:failed, :attempt_failed})
    assert_receive {@tag_h, ^h, {:fallback, :backup}}, @t
    b = sent!(r, :backup)
    assert :ok = step!(b, {:failed, :upstream_refused})
    assert_receive {@tag_h, ^h, {:failed, :no_winner}}, @t
    assert %{possible_charges: [:primary, :backup]} = closed!(r)
    refute_received {@tag_h, ^h, {:fallback, _}}

    # Only what opened the backup is recorded.
    assert [
             {:ingress, 0, :none, :none, :none},
             {:dispatch, 1, "a", :none, :possible},
             {:attempt_failed, 1, "a", :none, :possible},
             {:dispatch, 2, "b", :none, :possible},
             {:terminal, 0, :none, :failed, :possible}
           ] = events!(ctx, "r4")
  end

  test "a failure before the send permission: nothing was sent, and the unit comes back", ctx do
    r = start_h!(ctx, "unsent", retry_on: [:attempt_failed])
    %{h: h} = r
    p = fake(r, :primary)
    assert {:ok, _} = step!(p, :attach)
    assert :ok = step!(p, {:failed, :attempt_failed})
    assert_receive {@tag_h, ^h, {:fallback, :backup}}, @t

    # There are units for one attempt only.
    b = sent!(r, :backup)
    assert :ok = step!(b, {:cleanup, :possible})
    assert_receive {@tag_h, ^h, {:failed, :no_winner}}, @t
    assert %{possible_charges: [:backup]} = closed!(r)

    assert [
             {:ingress, 0, :none, :none, :none},
             {:attempt_failed, 1, "a", :none, :none},
             {:dispatch, 2, "b", :none, :possible},
             {:terminal, 0, :none, :failed, :possible}
           ] = events!(ctx, "unsent")
  end

  # Each case fails one condition of the coordinator's step. Everything else would
  # allow the backup, also the units. The answer is that of a cleanup.
  @both [:upstream_refused, :attempt_failed]
  for {id, _, _, _, _} = retry_case <- [
        {"off", nil, :upstream_refused, :sent, :no_winner},
        {"class-1", [:upstream_refused], :attempt_failed, :sent, :no_winner},
        {"class-2", [:attempt_failed], :upstream_refused, :sent, :no_winner},
        {"not-sent", @both, :upstream_refused, :attached, :no_winner},
        {"elected", @both, :attempt_failed, :elected, :winner_closed},
        {"cancelled", @both, :attempt_failed, :cancelled, :client_gone},
        {"no-backup", @both, :attempt_failed, :backup_closed, :no_winner},
        {"asked", @both, :attempt_failed, :asked, :no_winner},
        {"late", @both, :attempt_failed, :late, :no_winner}
      ] do
    @tag sends: 2, retry_case: retry_case
    test "a failure that opens no backup: #{id}", ctx do
      {id, retry_on, class, before, reason} = ctx.retry_case

      opts =
        case before do
          :late -> [deadline: now() + @window]
          :backup_closed -> [register_timeout: @window]
          _ -> []
        end

      r = start_h!(ctx, id, opts ++ if(retry_on, do: [retry_on: retry_on], else: []))
      %{h: h} = r
      p = fake(r, :primary)
      assert {:ok, _} = step!(p, :attach)

      if before not in [:attached, :asked],
        do: assert(:ok = step!(p, :begin_dispatch))

      case before do
        :elected ->
          assert :release = step!(p, :ready)

        :cancelled ->
          assert :ok = Handoff.cancel(h, :client_gone)

        :backup_closed ->
          assert_receive {@trace, ^h, {:attempt_closed, :backup, :never_registered, :none}},
                         @window + @t

        _ ->
          :ok
      end

      case before do
        :asked -> fail_while_asking!(ctx.auth, h, p, class)
        :late -> fail_late!(h, p, class)
        _ -> assert :ok = step!(p, {:failed, class})
      end

      assert_receive {@tag_h, ^h, {:failed, ^reason}}, @t
      _ = closed!(r)
      refute_received {@tag_h, ^h, {:fallback, _}}

      dispatch = if before in [:attached, :asked], do: [], else: [:dispatch]
      assert kinds!(ctx, id) == [:ingress] ++ dispatch ++ [:terminal]
    end
  end

  @tag sends: 2
  test "an observer callback that holds the primary's close past the deadline: no backup", ctx do
    test = self()

    # Runs in the coordinator, inside the step that would open the backup.
    hold = fn
      {:attempt_closed, :primary, _} ->
        send(test, {:closing, now()})
        receive do: (:go_on -> :ok)

      _ ->
        :ok
    end

    d = now() + @window
    r = start_h!(ctx, "held-close", deadline: d, retry_on: [:upstream_refused], on_event: hold)
    %{h: h} = r
    p = sent!(r, :primary)
    ref = step_async(p, {:failed, :upstream_refused})
    assert_receive {:closing, at}, @t
    assert at < d, "setup took longer than the #{@window} ms window"

    await_mailbox!(
      h,
      &Enum.any?(&1, fn m -> match?({:terminal_deadline, _}, m) end),
      @window + @t
    )

    send(h, :go_on)

    assert :ok = await_step!(p, ref)
    assert_receive {@tag_h, ^h, {:failed, :no_winner}}, @t
    _ = closed!(r)
    refute_received {@tag_h, ^h, {:fallback, _}}
    assert [:ingress, :dispatch, :terminal] = kinds!(ctx, "held-close")
  end

  @tag sends: 3
  test "only the registered attempt can report a failure, and only once", ctx do
    r = start_h!(ctx, "retry-callers", retry_on: [:attempt_failed])
    %{h: h} = r
    b = fake(r, :backup)
    p = sent!(r, :primary)

    assert {:error, :not_attached} = Handoff.failed(h, :primary, :attempt_failed)
    assert {:error, :unknown_attempt} = Handoff.failed(h, :other, :attempt_failed)
    assert {:error, :not_attached} = step!(b, {:failed, :attempt_failed})
    assert %{grant: :authorized, outcome: nil} = Handoff.status(h)
    refute_received {@tag_h, ^h, {:fallback, _}}

    assert :ok = step!(p, {:failed, :attempt_failed})
    assert_receive {@tag_h, ^h, {:fallback, :backup}}, @t

    for again <- [{:failed, :attempt_failed}, :refused, {:cleanup, :possible}],
        do: assert({:error, :duplicate} = step!(p, again))

    assert {:cancel, :closed} = step!(p, :begin_dispatch)
    refute_received {@tag_h, ^h, {:fallback, _}}
    assert [:ingress, :dispatch, :attempt_failed] = kinds!(ctx, "retry-callers")
  end

  @tag sends: 2
  test "between the attempts: the deadline or a taken slot ends it, with the first send's exposure",
       ctx do
    for {id, opts, reason} <- [
          {"retry-slot", [], :admission_refused},
          {"retry-deadline", [deadline: now() + @window], :dispatch_deadline}
        ] do
      r = start_h!(ctx, id, [retry_on: [:upstream_refused]] ++ opts)
      %{h: h} = r
      p = sent!(r, :primary)
      assert :ok = step!(p, {:failed, :upstream_refused})
      assert_receive {@tag_h, ^h, {:fallback, :backup}}, @t

      if reason == :admission_refused do
        other = idle()
        assert {:ok, _} = Authority.reserve(ctx.auth, :other_work, other, @units)
        b = fake(r, :backup)
        assert {:cancel, :admission_refused} = step!(b, :attach)
        assert :ok = step!(b, {:cleanup, :none})
        Process.exit(other, :kill)
      end

      assert_receive {@tag_h, ^h, {:failed, ^reason}}, @window + @t
      assert %{possible_charges: [:primary]} = closed!(r)
      refute_received {:fake_http, _}

      assert [_, _, {:upstream_refused, 1, "a", _, _}, {:terminal, 0, :none, :failed, :possible}] =
               events!(ctx, id)

      Process.exit(p, :kill)
      settle_all!(ctx.auth)
    end
  end

  # ── the real gated attempt ──────────────────────────────────────────────

  test "real dials refused by the kernel: classified, recorded and failed over once", ctx do
    r = start_h!(ctx, "dial", deadline: now() + 30_000)
    %{h: h} = r
    der = ca()
    launch!(r, :primary, target("a", refusing_port(), der))

    assert_receive {:telelem_wire, _, :primary, {:connect_failed, :refused, :econnrefused}},
                   @dial

    assert_receive {@tag_h, ^h, {:fallback, :backup}}, @t
    launch!(r, :backup, target("b", refusing_port(), der))

    assert_receive {:telelem_wire, _, :backup, {:connect_failed, :refused, :econnrefused}},
                   @dial

    assert_receive {@tag_h, ^h, {:failed, :no_winner}}, @t
    assert %{possible_charges: []} = closed!(r)
    assert both_refused() == events!(ctx, "dial")
    await_free!(ctx.auth)
  end

  test "a real dial that connects and is closed before TLS is ambiguous: no refusal, no backup",
       ctx do
    {:ok, l} = :gen_tcp.listen(0, [:binary, ip: {127, 0, 0, 1}, active: false])
    {:ok, port} = :inet.port(l)
    r = start_h!(ctx, "ambiguous-dial", deadline: now() + 30_000)
    %{h: h} = r

    launch!(r, :primary, target("a", port, ca()))
    {:ok, c} = :gen_tcp.accept(l, @dial)
    :ok = :gen_tcp.close(c)

    assert_receive {:telelem_wire, _, :primary, {:connect_failed, :ambiguous, _}}, @dial
    assert_receive {@tag_h, ^h, {:failed, :no_winner}}, @t
    _ = closed!(r)
    refute_received {@tag_h, ^h, {:fallback, _}}
    assert [:ingress, :terminal] = kinds!(ctx, "ambiguous-dial")
    :ok = :gen_tcp.close(l)
  end

  # ── setup helpers ───────────────────────────────────────────────────────

  defp h_opts(ctx, request_id, opts) do
    meta = %{
      tenant_id: "local",
      request_id: request_id,
      route_rev: 1,
      deployment_id: "a",
      mode: :sandbox
    }

    two_meta = Map.put(meta, :backup_deployment_id, "b")

    {mode, ids, meta} =
      if opts[:one_primary],
        do: {:one_primary, [:primary], meta},
        else: {:refusal_backup, [:primary, :backup], two_meta}

    [
      requester: self(),
      attempts: ids,
      admission_authority: ctx.auth,
      terminal_deadline: Keyword.get(opts, :deadline, now() + 60_000),
      coordinator_grant: {mode, @units},
      terminal_ack: true,
      receipts: [
        store: ctx.store,
        producer: Store.producer(ctx.store),
        store_mode: :sandbox,
        meta: meta
      ],
      trace: self(),
      cleanup_timeout: 60_000,
      register_timeout: Keyword.get(opts, :register_timeout, 60_000)
    ] ++ Keyword.take(opts, [:retry_on, :on_event])
  end

  defp start_h!(ctx, request_id, opts \\ []) do
    hopts = h_opts(ctx, request_id, opts)
    {:ok, h} = Handoff.start(hopts)
    on_exit(fn -> Process.exit(h, :kill) end)
    %{h: h, hmon: Process.monitor(h), d: hopts[:terminal_deadline]}
  end

  # Every attempt closed and the coordinator gone; returns its report.
  defp closed!(%{h: h, hmon: hmon}) do
    assert_receive {@tag_h, ^h, {:closed, report}}, @t
    assert_receive {:DOWN, ^hmon, :process, ^h, :normal}, @t
    report
  end

  # ── fake attempt (no socket) ────────────────────────────────────────────

  defp fake(r, id) do
    test = self()
    pid = spawn(fn -> fake_loop(%{test: test, h: r.h, d: r.d, id: id}) end)
    on_exit(fn -> Process.exit(pid, :kill) end)
    pid
  end

  defp fake_loop(s) do
    receive do
      {:step, ref, step} -> send(s.test, {:fake, self(), ref, fake_step(step, s)})
      # Handoff cancels: these fakes act only on their next call's reply.
      _ -> :ok
    end

    fake_loop(s)
  end

  defp fake_step(:attach, s), do: Handoff.attach_grant(s.h, s.id, deadline: s.d)
  defp fake_step(:legacy_attach, s), do: Handoff.attach(s.h, s.id)
  defp fake_step(:refused, s), do: Handoff.refused(s.h, s.id)
  defp fake_step({:failed, class}, s), do: Handoff.failed(s.h, s.id, class)
  defp fake_step(:ready, s), do: Handoff.ready(s.h, s.id)
  defp fake_step({:transfer, chunk}, s), do: Handoff.transfer(s.h, chunk)
  defp fake_step({:finish, t, m}, s), do: Handoff.finish(s.h, t, m, deadline: s.d)
  defp fake_step({:cleanup, charge}, s), do: Handoff.cleaned(s.h, s.id, charge)

  defp fake_step(:begin_dispatch, s) do
    result = Handoff.begin_dispatch(s.h, s.id, deadline: s.d)
    if result == :ok, do: send(s.test, {:fake_http, self()})
    result
  end

  defp step_async(fake, step) do
    ref = make_ref()
    send(fake, {:step, ref, step})
    ref
  end

  defp await_step!(fake, ref) do
    assert_receive {:fake, ^fake, ^ref, reply}, @t
    reply
  end

  defp step!(fake, step), do: await_step!(fake, step_async(fake, step))

  # A new fake attempt that was permitted and has sent.
  defp sent!(r, id) do
    pid = fake(r, id)
    assert {:ok, _} = step!(pid, :attach)
    assert :ok = step!(pid, :begin_dispatch)
    assert_receive {:fake_http, ^pid}, @t
    pid
  end

  # The report arrives while the authorize has no reply yet. The attempt itself is
  # blocked in that call, so the test sends it in the attempt's name.
  defp fail_while_asking!(auth, h, p, class) do
    :ok = :sys.suspend(auth)
    ref = step_async(p, :begin_dispatch)
    await_mailbox!(auth, &Enum.any?(&1, fn m -> match?({_, {^h, _}, {:authorize, _}}, m) end))
    send(h, {:"$gen_call", {p, make_ref()}, {:failed, :primary, class}})
    assert {:cancel, :closed} = await_step!(p, ref)
    :ok = :sys.resume(auth)
  end

  # Queued before the deadline, handled after it.
  defp fail_late!(h, p, class) do
    :ok = :sys.suspend(h)
    ref = step_async(p, {:failed, class})

    await_mailbox!(
      h,
      &Enum.any?(&1, fn m -> match?({:terminal_deadline, _}, m) end),
      @window + @t
    )

    :ok = :sys.resume(h)
    assert :ok = await_step!(p, ref)
  end

  # Ends every case's work, so that the next one finds all units and the slot.
  defp settle_all!(auth, until \\ now() + @t) do
    snap = Authority.snapshot(auth)
    for {gid, %{state: :unresolved}} <- snap.grants, do: Authority.reconcile(auth, gid, 0)

    cond do
      snap.available_units == snap.limits.units and snap.active == 0 -> :ok
      now() >= until -> flunk("grants are still held: #{inspect(snap)}")
      true -> settle_all!(auth, until)
    end
  end

  # ── real gated attempt ──────────────────────────────────────────────────

  defp launch!(r, id, target) do
    gsup = start_supervised!({DynamicSupervisor, strategy: :one_for_one}, id: {:guards, id})

    assert {:ok, %{owner: _}} =
             OwnerGuard.start(gsup,
               upstream: [
                 handoff: r.h,
                 id: id,
                 controller: self(),
                 body: "{}",
                 limits: Limits.new(),
                 gate: [target: target, deadline: r.d]
               ],
               requester: self(),
               observer: idle(),
               grace_ms: 10_000,
               activation_ms: 5_000
             )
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

  defp ca do
    %{cert: der} = :public_key.pkix_test_root_cert(~c"telelem fallback test CA", [])
    der
  end

  defp target(id, port, der) do
    {:ok, t} = VerifiedTarget.build(id, "127.0.0.1", port, [der])
    t
  end

  # ── evidence ────────────────────────────────────────────────────────────

  defp both_refused do
    [
      {:ingress, 0, :none, :none, :none},
      {:connect_refused, 1, "a", :none, :none},
      {:connect_refused, 2, "b", :none, :none},
      {:terminal, 0, :none, :failed, :none}
    ]
  end

  defp lookup!(ctx, request_id) do
    assert {:ok, %Receipt{} = receipt} = Store.lookup(ctx.store, @reader, request_id)
    receipt
  end

  defp events!(ctx, id) do
    for e <- lookup!(ctx, id).events,
        do: {e.kind, e.attempt, e.deployment_id, e.outcome, e.exposure}
  end

  defp kinds!(ctx, id), do: Enum.map(lookup!(ctx, id).events, & &1.kind)

  # In reservation order.
  defp grants(auth), do: auth |> Authority.snapshot() |> Map.fetch!(:grants) |> Enum.sort()

  # Re-read the ledger until nothing holds the slot, bounded; no sleep.
  defp await_free!(auth, until \\ nil) do
    until = until || now() + @t
    snap = Authority.snapshot(auth)

    cond do
      snap.active == 0 and snap.available_units == @units -> :ok
      now() >= until -> flunk("the slot is still held: #{inspect(snap)}")
      true -> await_free!(auth, until)
    end
  end

  defp trace_receive!(auth), do: 1 = :erlang.trace(auth, true, [:receive, {:tracer, self()}])

  # The ledger requests the traced authority received from coordinator `h`.
  defp authority_requests!(auth, h) do
    1 = :erlang.trace(auth, false, [:receive])
    ref = :erlang.trace_delivered(auth)
    assert_receive {:trace_delivered, ^auth, ^ref}, @t
    for {:"$gen_call", {^h, _}, req} <- traced([]), do: req
  end

  defp traced(acc) do
    receive do
      {:trace, _, :receive, msg} -> traced([msg | acc])
    after
      0 -> Enum.reverse(acc)
    end
  end

  defp await_mailbox!(pid, pred, wait \\ @t), do: poll_mailbox!(pid, pred, now() + wait)

  defp poll_mailbox!(pid, pred, until) do
    {:messages, msgs} = Process.info(pid, :messages)

    cond do
      pred.(msgs) -> msgs
      now() >= until -> flunk("mailbox of #{inspect(pid)}: #{inspect(msgs)}")
      true -> poll_mailbox!(pid, pred, until)
    end
  end

  defp idle do
    pid = spawn(fn -> receive do: (:never -> :ok) end)
    on_exit(fn -> Process.exit(pid, :kill) end)
    pid
  end

  defp now, do: System.monotonic_time(:millisecond)
end
