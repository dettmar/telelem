defmodule Telelem.WireUpstreamGateTest do
  @moduledoc """
  The opt-in gated `Telelem.Wire.Upstream` (`gate: [target:, deadline:]`).
  Gated attempts run only as guarded owners: every gated attempt here is
  launched through `Telelem.Wire.OwnerGuard.start/2` under a real
  `DynamicSupervisor`; ordinary `Upstream.start_link/1` and `init/1` refuse a
  gated payload without spawning or attaching.

  Listener-free: no socket is opened by any test here. The target is a
  `VerifiedTarget` for `127.0.0.1` port 1 with a throwaway test CA; every
  case ends before the attempt dials (a dial would surface as a
  `{:connect_failed, _, _}` message, which each case refutes).

  What this covers: ordinary startup refusing gated work; the closed option
  interface (`Upstream.validate_guarded!/1`, the launcher's check) including a
  duplicate `:gate`, the gated numeric limit ranges and Handoff's shared
  deadline bound, the grant-specific attach (`Handoff.attach_grant/3`: a typed
  `:grant_required` refusal from a coordinator without `coordinator_grant`,
  `[:primary]` included, with nothing changed), legacy defaults and ordinary
  attach, the pure timeout clamps and the
  controller's sanitized vocabulary, and pre-dial denial by a real
  `Telelem.Handoff` in `coordinator_grant` mode with its real pinned
  `Telelem.Admission.Authority` (ledger and receive trace are the evidence),
  including an attach handled at or after the deadline before registration
  (`attach_grant/3`: `{:error, :dispatch_deadline}`, never acknowledged;
  `attach/3`: `{:cancel, :dispatch_deadline}` as before; the deadline
  outcome stands). A fast refusal is monitored while its coordinator is held,
  so its `:DOWN` reason is the process's own exit, never `:noproc`.
  Ordering uses `:sys.suspend/1` on the authority or coordinator and
  `:erlang.suspend_process/1` on the attempt, asserted from actual mailboxes
  (re-read until the expected message is there, bounded). No sleeps.

  What it does not cover: TLS/socket behaviour, the post-TLS and pre-request
  checks and the streaming stop checkpoints before each transfer and before
  finish (they need a handshake), any SDK, hard expiry, blocked teardown or
  slot quiescence.

      scripts/mix test test/telelem/wire_upstream_gate_test.exs --seed 0
  """
  use ExUnit.Case, async: true

  alias Telelem.Admission.{Authority, Ledger}
  alias Telelem.{Handoff, Instance}
  alias Telelem.Instance.Directory
  alias Telelem.Sandbox.VerifiedTarget
  alias Telelem.Wire.{Limits, OwnerGuard, Upstream}

  @moduletag :tmp_dir
  @t 1_000
  @window 300
  @limit 10
  @units 4

  setup %{tmp_dir: dir} do
    sup =
      start_supervised!({
        Instance,
        id: :wire_upstream_gate_gw,
        limits: %{slots: 2, units: @limit},
        spool_dir: Path.join(dir, "spool"),
        transport: {:unused_no_workers, nil},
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

    gsup = start_supervised!({DynamicSupervisor, strategy: :one_for_one}, id: :gate_guard_sup)
    %{cert: der} = :public_key.pkix_test_root_cert(~c"telelem gate test CA", [])
    {:ok, target} = VerifiedTarget.build("a", "127.0.0.1", 1, [der])
    %{inst: inst, auth: auth, tag: inst.tag, target: target, der: der, gsup: gsup}
  end

  # ── supported launch only ───────────────────────────────────────────────

  test "ordinary startup never spawns gated work: start_link/1, child_spec/1 and init/1 refuse every gated payload",
       ctx do
    r = start_h!(ctx)
    d = r.d

    good = [
      handoff: r.h,
      id: :primary,
      controller: self(),
      body: "{}",
      limits: Limits.new(),
      gate: [target: ctx.target, deadline: d]
    ]

    # Valid, invalid and terminal-deadline variants: one fixed refusal.
    variants = [
      good,
      good ++ [terminal_deadline: d],
      Keyword.put(good, :body, 1),
      Keyword.put(good, :gate, target: :x, deadline: d),
      [gate: [target: ctx.target, deadline: d]]
    ]

    {:links, links} = Process.info(self(), :links)
    {:ok, tracer} = spawn_tracer()

    for opts <- variants do
      e = assert_raise ArgumentError, fn -> Upstream.start_link(opts) end

      assert e.message ==
               "Upstream gate: a gated attempt starts only through Telelem.Wire.OwnerGuard"
    end

    # The child spec's start is the same refusal.
    {m, f, a} = Upstream.child_spec(good).start
    assert_raise ArgumentError, fn -> apply(m, f, a) end

    # Nothing was spawned by this process.
    assert {:links, ^links} = Process.info(self(), :links)
    refute_spawned!(tracer)

    # The (public) process entry exits before any call.
    {pid, mon} = spawn_monitor(Upstream, :init, [good])
    assert_receive {:DOWN, ^mon, :process, ^pid, {:shutdown, :guarded_only}}, @t

    assert %{grant: :idle, attempts: %{primary: %{pid: nil}}} = Handoff.status(r.h)
    assert Authority.snapshot(ctx.auth).grants == %{}
    refute_received {:telelem_wire, _, _, _}
  end

  # ── interface ───────────────────────────────────────────────────────────

  test "the gate interface is closed and validated by the launcher's check; nothing is spawned",
       ctx do
    d = now() + 60_000
    h = idle()
    t = ctx.target
    {:ok, v6} = VerifiedTarget.build("a", "::1", 1, [ctx.der])
    l = Limits.new()

    good = [
      handoff: h,
      id: :primary,
      controller: self(),
      body: "{}",
      limits: l,
      gate: [target: t, deadline: d]
    ]

    bad = [
      lane:
        Keyword.put(good, :lane, %{name: "a", host: "127.0.0.1", port: 1, cacerts: [ctx.der]}),
      recorder: Keyword.put(good, :recorder, self()),
      rid: Keyword.put(good, :rid, "r1"),
      path: Keyword.put(good, :path, "/v1/other"),
      unknown: Keyword.put(good, :transport_opts, verify: :verify_none),
      duplicate: good ++ [body: "{}"],
      leading_nil_gate: [{:gate, nil} | good],
      trailing_nil_gate: good ++ [gate: nil],
      two_gates: good ++ [gate: [target: t, deadline: d]],
      two_nil_gates_only: [handoff: h, id: :primary, gate: nil, gate: nil],
      missing_body: Keyword.delete(good, :body),
      missing_controller: Keyword.delete(good, :controller),
      gate_map: Keyword.put(good, :gate, %{target: t, deadline: d}),
      gate_extra: Keyword.put(good, :gate, target: t, deadline: d, cacertfile: "/x"),
      gate_no_target: Keyword.put(good, :gate, deadline: d),
      gate_float_deadline: Keyword.put(good, :gate, target: t, deadline: d * 1.0),
      plain_map_target: Keyword.put(good, :gate, target: Map.from_struct(t), deadline: d),
      tampered_port: Keyword.put(good, :gate, target: %{t | port: 0}, deadline: d),
      tampered_host: Keyword.put(good, :gate, target: %{t | host: "127.0.0.2"}, deadline: d),
      tampered_digest: Keyword.put(good, :gate, target: %{t | ca_sha256: ["00"]}, deadline: d),
      ipv6: Keyword.put(good, :gate, target: v6, deadline: d),
      other_deadline: Keyword.put(good, :terminal_deadline, d + 1),
      # Beyond Handoff's shared bound (2^32 - 1 - grace ms ahead), with 60 s
      # of margin so the test's own runtime cannot bring it back in range.
      distant_deadline:
        Keyword.put(good, :gate,
          target: t,
          deadline: now() + Handoff.max_deadline_ahead_ms() + 60_000
        ),
      overflow_deadline: Keyword.put(good, :gate, target: t, deadline: now() + 4_294_967_295),
      huge_deadline: Keyword.put(good, :gate, target: t, deadline: now() + 1_000_000_000_000_000),
      handoff_not_pid: Keyword.put(good, :handoff, :name),
      controller_not_pid: Keyword.put(good, :controller, nil),
      limits_map: Keyword.put(good, :limits, Map.from_struct(l)),
      limits_inconsistent: Keyword.put(good, :limits, %{l | high_water: l.hard_cap}),
      zero_connect_timeout: Keyword.put(good, :limits, %{l | connect_timeout_ms: 0}),
      body_too_large:
        good |> Keyword.put(:limits, %{l | max_request_body: 2}) |> Keyword.put(:body, "{ }"),
      body_not_binary: Keyword.put(good, :body, ~c"{}")
    ]

    {:links, links} = Process.info(self(), :links)

    assert %{handoff: ^h, deadline: ^d} = Upstream.validate_guarded!(good)

    for {name, opts} <- bad do
      e = assert_raise ArgumentError, fn -> Upstream.validate_guarded!(opts) end
      assert String.starts_with?(e.message, "Upstream gate: "), "#{name}: #{e.message}"
      # Field named, value never copied.
      for secret <- [t.host, hd(t.ca_sha256), "/x", "/v1/other", "r1"],
          do: refute(String.contains?(e.message, secret), "#{name}: #{e.message}")
    end

    assert {:links, ^links} = Process.info(self(), :links)
    assert Authority.snapshot(ctx.auth).grants == %{}
  end

  test "a duplicate :gate is refused before mode selection, with the gate's message", ctx do
    d = now() + 60_000
    gate = [target: ctx.target, deadline: d]

    # Each would otherwise select legacy (first gate: nil) or one of two gates.
    for opts <- [
          [gate: nil, gate: gate],
          [gate: nil, gate: nil],
          [gate: gate, gate: nil],
          [gate: gate, gate: gate],
          [gate: nil, terminal_deadline: :soon, gate: nil]
        ],
        check <- [&Upstream.start_link/1, &Upstream.validate_guarded!/1] do
      e = assert_raise ArgumentError, fn -> check.(opts) end
      assert e.message == "Upstream gate: :gate must be given at most once", inspect(opts)
    end
  end

  test "every numeric limit of a gated attempt is range-checked before spawn; defaults pass",
       ctx do
    d = now() + 60_000
    h = idle()
    l = Limits.new()
    ranges = Upstream.gate_limit_ranges()

    # Every numeric field of Limits is covered, and every default is in range.
    numeric = for {k, v} <- Map.from_struct(l), is_integer(v), do: k
    assert Enum.sort(numeric) == Enum.sort(Keyword.keys(ranges))
    for {k, max} <- ranges, do: assert(Map.fetch!(l, k) in 1..max, "default #{k}")

    # The legacy defaults themselves are unchanged.
    assert Map.from_struct(l) == %{
             window: 65_536,
             max_event: 65_536,
             high_water: 131_072,
             hard_cap: 262_144,
             overflow: :abort,
             cleanup_timeout_ms: 500,
             cleanup_deadline_ms: 1_000,
             connect_timeout_ms: 2_000,
             register_timeout_ms: 2_000,
             response_timeout_ms: 30_000,
             send_timeout_ms: 30_000,
             first_output_ms: 600_000,
             silence_ms: 300_000,
             max_request_body: 1_048_576,
             upstream_recbuf: 16_384,
             upstream_read_buffer: 16_384,
             downstream_sndbuf: 65_536
           }

    good = [
      handoff: h,
      id: :primary,
      controller: self(),
      body: "{}",
      limits: l,
      gate: [target: ctx.target, deadline: d]
    ]

    {:links, links} = Process.info(self(), :links)

    for {k, max} <- ranges, v <- [0, -1, max + 1, 1.0 * Map.fetch!(l, k), :x, nil, "1"] do
      opts = Keyword.put(good, :limits, Map.put(l, k, v))
      e = assert_raise ArgumentError, fn -> Upstream.validate_guarded!(opts) end
      assert e.message == "Upstream gate: :limits #{k} must be an integer in 1..#{max}"
    end

    for long <- [true, false], do: Upstream.validate_guarded!(good ++ [long: long])

    for long <- [nil, 1, "true"] do
      e = assert_raise ArgumentError, fn -> Upstream.validate_guarded!(good ++ [long: long]) end
      assert e.message == "Upstream gate: :long must be a boolean"
    end

    # A missing field is refused too (as nil).
    e =
      assert_raise ArgumentError, fn ->
        Upstream.validate_guarded!(Keyword.put(good, :limits, Map.delete(l, :window)))
      end

    assert e.message =~ ":limits window must be an integer"

    assert {:links, ^links} = Process.info(self(), :links)
  end

  test "upper-bound limits are accepted and the attempt still stops at the grant check", ctx do
    {:ok, h} = Handoff.start(requester: idle(), attempts: [:primary])
    on_exit(fn -> Process.exit(h, :kill) end)
    ranges = Map.new(Upstream.gate_limit_ranges())

    l =
      Limits.new(
        connect_timeout_ms: ranges.connect_timeout_ms,
        response_timeout_ms: ranges.response_timeout_ms,
        hard_cap: ranges.hard_cap,
        max_request_body: ranges.max_request_body
      )

    {:ok, target} = VerifiedTarget.build("a", "127.0.0.1", 1, [ctx.der])
    r = %{h: h, d: now() + 60_000}
    up = up!(%{ctx | target: target}, r, limits: l)

    assert_receive {:telelem_wire, ^up, :primary,
                    {:ended, {:attach, :error, :grant_required}, _}},
                   @t

    refute_received {:telelem_wire, ^up, _, {:connect_failed, _, _}}
  end

  test "a gate deadline at the shared bound launches; attach_grant's wait does not overflow; a past one is valid but cannot launch",
       ctx do
    {:ok, h} = Handoff.start(requester: idle(), attempts: [:primary])
    on_exit(fn -> Process.exit(h, :kill) end)

    # The test's `now` is not later than the launcher's check, so `d` is at
    # most the bound ahead there and inside the owner.
    d = now() + Handoff.max_deadline_ahead_ms()
    # Held, so the owner waits in its attach and its guard is still up when
    # monitored: the :DOWN reason below is the guard's exit, never :noproc.
    :ok = :sys.suspend(h)
    %{owner: up, guard: g} = launch!(ctx, %{h: h, d: d})
    gm = Process.monitor(g)
    :ok = :sys.resume(h)

    assert_receive {:telelem_wire, ^up, :primary,
                    {:ended, {:attach, :error, :grant_required}, _}},
                   @t

    refute_received {:telelem_wire, ^up, _, {:connect_failed, _, _}}
    # That launch's guard is gone before the next one is attempted.
    assert_receive {:DOWN, ^gm, :process, ^g, :normal}, @t

    # A past deadline passes validation; its activation limit is already
    # reached, so the supported launch spawns nothing.
    past = %{h: h, d: now() - 1}
    assert %{deadline: _} = Upstream.validate_guarded!(payload(ctx, past))
    assert OwnerGuard.start(ctx.gsup, guard_opts(ctx, past, [])) == {:error, :expired}
    assert DynamicSupervisor.which_children(ctx.gsup) == []
  end

  test "legacy deadlines are not range-checked: a distant legacy :terminal_deadline still spawns",
       ctx do
    {:ok, h} = Handoff.start(requester: idle(), attempts: [:other])
    on_exit(fn -> Process.exit(h, :kill) end)
    lane = %{name: "a", host: "127.0.0.1", port: 1, cacerts: [ctx.der]}
    # Held until the attempt is monitored (see hold_monitor/2).
    :ok = :sys.suspend(h)

    {:ok, up} =
      Upstream.start_link(
        handoff: h,
        id: :primary,
        controller: self(),
        lane: lane,
        body: "{}",
        limits: Limits.new(),
        terminal_deadline: now() + 1_000_000_000_000_000
      )

    mon = hold_monitor(h, up)
    # Attach refused (unknown id): legacy ends silently, before any dial.
    assert_receive {:DOWN, ^mon, :process, _, :normal}, @t
    refute_received {:telelem_wire, ^up, _, _}
  end

  test "legacy limits are not range-checked: a legacy attempt still spawns with them", ctx do
    {:ok, h} = Handoff.start(requester: idle(), attempts: [:other])
    on_exit(fn -> Process.exit(h, :kill) end)
    lane = %{name: "a", host: "127.0.0.1", port: 1, cacerts: [ctx.der]}
    :ok = :sys.suspend(h)

    {:ok, up} =
      Upstream.start_link(
        handoff: h,
        id: :primary,
        controller: self(),
        lane: lane,
        body: "{}",
        limits: %{Limits.new() | connect_timeout_ms: 0, upstream_recbuf: 1.5}
      )

    mon = hold_monitor(h, up)
    # Attach refused (unknown id): legacy ends silently, before any dial.
    assert_receive {:DOWN, ^mon, :process, _, :normal}, @t
    refute_received {:telelem_wire, ^up, _, _}
  end

  # ── grant-specific attach ───────────────────────────────────────────────

  test "attach_grant/3 on a coordinator without coordinator_grant: typed refusal, nothing changed" do
    req = idle()

    {:ok, h} =
      Handoff.start(requester: req, attempts: [:primary], trace: self(), register_timeout: 60_000)

    on_exit(fn -> Process.exit(h, :kill) end)
    d = now() + 60_000
    before = Handoff.status(h)

    assert Handoff.attach_grant(h, :primary, deadline: d) == {:error, :grant_required}
    # Mode first: also for an unknown id.
    assert Handoff.attach_grant(h, :other, deadline: d) == {:error, :grant_required}

    assert Handoff.status(h) == before
    assert %{phase: :open, outcome: nil, attempts: %{primary: %{pid: nil}}} = before
    refute_received {:telelem_handoff_trace, ^h, _}
    refute_received {:DOWN, _, :process, ^h, _}

    # The deadline is required in the caller, before any call.
    assert_raise ArgumentError, fn -> Handoff.attach_grant(h, :primary, []) end
    assert_raise ArgumentError, fn -> Handoff.attach_grant(h, :primary, deadline: :soon) end

    # Ordinary attach is unchanged for legacy callers.
    assert {:ok, mref} = Handoff.attach(h, :primary)
    assert is_reference(mref)
    assert_receive {:telelem_handoff_trace, ^h, {:attached, :primary}}, @t
    me = self()
    assert %{attempts: %{primary: %{pid: ^me}}} = Handoff.status(h)
  end

  test "a gated attempt on a legacy [:primary] coordinator ends with a typed refusal before any dial",
       ctx do
    req = idle()

    {:ok, h} =
      Handoff.start(requester: req, attempts: [:primary], trace: self(), register_timeout: 60_000)

    on_exit(fn -> Process.exit(h, :kill) end)
    d = now() + 60_000
    up = up!(ctx, %{h: h, d: d, req: req})

    assert_receive {:telelem_wire, ^up, :primary,
                    {:ended, {:attach, :error, :grant_required}, stats}},
                   @t

    # Not registered, so never acknowledged and never dispatched.
    assert %{claim: :none, cleaned_ack: :not_sent, unsent_pending: 0} = stats
    refute_received {:telelem_wire, ^up, _, {:connect_failed, _, _}}

    assert %{
             phase: :open,
             outcome: nil,
             attempts: %{primary: %{pid: nil, dispatched: false, cleanup: nil}}
           } = Handoff.status(h)

    # The status reply follows any trace h sent before it: there was none.
    refute_received {:telelem_handoff_trace, ^h, _}
  end

  test "attach_grant/3 on a coordinator_grant coordinator reserves for the caller only", ctx do
    r = start_h!(ctx)
    %{h: h, d: d} = r

    # Same checks as attach/3 with deadline: a wrong deadline changes nothing.
    assert Handoff.attach_grant(h, :primary, deadline: d + 1) == {:error, :deadline_required}
    assert %{grant: :idle, attempts: %{primary: %{pid: nil}}} = Handoff.status(h)
    assert Authority.snapshot(ctx.auth).grants == %{}

    me = self()
    assert {:ok, _} = Handoff.attach_grant(h, :primary, deadline: d)
    assert %{grant: :reserved, attempts: %{primary: %{pid: ^me}}} = Handoff.status(h)
    {_gid, g} = only_grant!(ctx.auth)
    assert %{owner: ^me, state: :reserved, units: @units} = g
  end

  test "legacy defaults are unchanged: no gate, or gate: nil", ctx do
    # The legacy validation and its message.
    for gate <- [[], [gate: nil]] do
      e =
        assert_raise ArgumentError, fn ->
          Upstream.start_link(gate ++ [terminal_deadline: :soon])
        end

      assert e.message == "Upstream :terminal_deadline must be an integer or nil, got: :soon"
    end

    # A legacy attempt whose attach is refused tells the controller nothing.
    {:ok, h} = Handoff.start(requester: idle(), attempts: [:other])
    on_exit(fn -> Process.exit(h, :kill) end)

    lane = %{name: "a", host: "127.0.0.1", port: 1, cacerts: [ctx.der]}
    :ok = :sys.suspend(h)

    {:ok, up} =
      Upstream.start_link(
        handoff: h,
        id: :primary,
        controller: self(),
        lane: lane,
        body: "{}",
        limits: Limits.new()
      )

    mon = hold_monitor(h, up)
    assert_receive {:DOWN, ^mon, :process, _, :normal}, @t
    refute_received {:telelem_wire, ^up, _, _}
  end

  test "a gated attempt whose attach is refused reports one sanitized end and never acknowledges",
       ctx do
    # A coordinator_grant coordinator (attempts: [:primary]) and an id it
    # does not know: refused by the grant-specific attach, nothing reserved.
    %{h: h, d: d} = start_h!(ctx)

    # terminal_deadline equal to the gate's is accepted.
    up = up!(ctx, %{h: h, d: d}, id: :other, terminal_deadline: d)

    assert_receive {:telelem_wire, ^up, :other,
                    {:ended, {:attach, :error, :unknown_attempt}, stats}},
                   @t

    assert %{claim: :none, cleaned_ack: :not_sent, unsent_pending: 0} = stats
    refute_received {:telelem_wire, ^up, _, {:connect_failed, _, _}}
    assert %{grant: :idle, attempts: %{primary: %{pid: nil}}} = Handoff.status(h)
    assert Authority.snapshot(ctx.auth).grants == %{}
  end

  # ── timing and vocabulary (pure) ────────────────────────────────────────

  test "supported clamps: connect gets half the time left, waits get at most the time left" do
    assert Upstream.connect_clamp(2_000, 10_000, 0) == 2_000
    assert Upstream.connect_clamp(2_000, 1_000, 0) == 500
    assert Upstream.connect_clamp(2_000, 1_001, 0) == 500
    # Below 1 ms the attempt does not dial.
    assert Upstream.connect_clamp(2_000, 1, 0) == 0
    assert Upstream.connect_clamp(2_000, 5, 5) == 0
    assert Upstream.connect_clamp(2_000, 0, 5) == 0

    # Credit wait (legacy :infinity) and upstream wait.
    assert Upstream.wait_clamp(:infinity, 700, 200) == 500
    assert Upstream.wait_clamp(30_000, 700, 200) == 500
    assert Upstream.wait_clamp(100, 700, 200) == 100
    assert Upstream.wait_clamp(:infinity, 0, 5) == 0
    assert Upstream.wait_clamp(100, 0, 5) == 0
  end

  test "the cipher list is Mint's own for these versions, kept per version list and FIPS mode",
       ctx do
    mint = &Mint.Core.Transport.SSL.get_ciphers_for_versions/1
    both = VerifiedTarget.tls_opts(ctx.target)[:versions]

    for versions <- [both, [:"tlsv1.2"], both, [:"tlsv1.2"]] do
      assert [_ | _] = list = Upstream.ciphers(versions)
      assert list == mint.(versions)
      key = {Upstream, :ciphers, versions, :crypto.info_fips()}
      assert :persistent_term.get(key) == list
    end

    assert Upstream.ciphers(both) != Upstream.ciphers([:"tlsv1.2"])
  end

  test "Retry-After: one whole number of seconds up to an hour, else nothing" do
    for {value, want} <- [{"0", 0}, {"7", 7}, {"0060", 60}, {"3600", 3600}] do
      headers = [{"x-retry-after", "9"}, {"retry-after", value}, {"retry-after-ms", "9"}]
      assert Upstream.retry_after(headers) == want
    end

    for value <- [
          "",
          " 5",
          "5 ",
          "-1",
          "+5",
          "5.0",
          "1e3",
          "0x10",
          "5s",
          "5, 5",
          "\u0665",
          <<0xFF>>,
          "3601",
          "00060",
          String.duplicate("9", 10_000),
          "Wed, 21 Oct 2026 07:28:00 GMT",
          # What would add a header or a body if it were copied.
          "5\n",
          "5\r\n",
          "5\r\nx-injected: 1",
          "5\nx-injected: 1",
          "\r\n5",
          "5\r\n\r\n{}",
          "5\0"
        ] do
      assert Upstream.retry_after([{"retry-after", value}]) == nil, inspect(value)
    end

    assert Upstream.retry_after([]) == nil
    assert Upstream.retry_after([{"retry-after", "5"}, {"retry-after", "5"}]) == nil
    assert Upstream.retry_after([{"retry-after", "5"}, {"retry-after", "x"}]) == nil
  end

  test "controller reasons keep only fixed atoms and status codes" do
    secret = "sk-test-SECRET-marker"

    cases = [
      {{:upstream_status, 500, secret}, {:upstream_status, 500}},
      {{:upstream_status, 999, secret}, {:upstream_status, :other}},
      {{:upstream_error_event, secret}, :upstream_error_event},
      {{:upstream_broken, {:tls_alert, {:x, ~c"#{secret}"}}, %{done_held: true}},
       :upstream_broken},
      {{:dispatch_error, {:closed, secret}}, :dispatch_error},
      {{:handoff_down, {:shutdown, secret}}, :handoff_down},
      {{:upstream_timeout, 30_000}, :upstream_timeout},
      {{:cancelled, {:requester_down, {:killed, secret}}}, {:cancelled, :requester_down}},
      {{:cancelled, {:client_gone, secret}}, {:cancelled, :other}},
      {{:cancelled, secret}, {:cancelled, :other}},
      {{:cancelled, :arbitrary_atom}, {:cancelled, :other}},
      {{:cancelled_before_dispatch, :dispatch_deadline},
       {:cancelled_before_dispatch, :dispatch_deadline}},
      {{:dispatch_refused, :unconfirmed}, {:dispatch_refused, :unconfirmed}},
      {{:finish_refused, :cancelled}, {:finish_refused, :cancelled}},
      {{:lost, {:lost_to, secret}}, {:lost, :lost_to}},
      {{:transfer_refused, :timeout}, {:transfer_refused, :timeout}},
      {{:protocol_violation, {:unsupported_framing, {:http_version, secret}}},
       {:protocol_violation, :unsupported_framing}},
      {{:protocol_violation, {:bad_sentinel, 12}}, {:protocol_violation, :bad_sentinel}},
      {{:protocol_violation, {:unparsed_after_done, 12}},
       {:protocol_violation, :unparsed_after_done}},
      {{:protocol_violation, secret}, {:protocol_violation, :other}},
      {{:overflow, {:hard_cap, 300_000}}, {:overflow, :hard_cap}},
      {{:overflow, secret}, {:overflow, :other}},
      {{:unsupported_finish_reason, secret}, :unsupported_finish_reason},
      {{:done_without_finish_reason, :no_finish}, :done_without_finish_reason},
      {{:attach, :cancel, {:requester_down, secret}}, {:attach, :cancel, :requester_down}},
      {{:attach, :error, :unconfirmed}, {:attach, :error, :unconfirmed}},
      {{:attach, :error, :grant_required}, {:attach, :error, :grant_required}},
      {{:attach, :other, :x}, :other},
      {{:stopped, :after_attach, {:cancelled, secret}},
       {:stopped, :after_attach, {:cancelled, :other}}},
      {{:stopped, :before_request, :deadline}, {:stopped, :before_request, :deadline}},
      {{:stopped, :elsewhere, :deadline}, :other},
      # OwnerGuard's scoped cooperative stop (guarded owners only).
      {{:stopped, :after_attach, :guard_stop}, {:stopped, :after_attach, :guard_stop}},
      {:guard_stop, :guard_stop},
      {:finished, :finished},
      {:deadline, :deadline},
      {secret, :other},
      {{secret}, :other},
      {{}, :other}
    ]

    for {internal, public} <- cases do
      assert Upstream.public_reason(internal) == public, inspect(internal)
    end
  end

  # ── pre-dial denial by a real coordinator (coordinator_grant) ───────────

  test "deadline while reserving: attach is cancelled, acknowledged :none, nothing dialed; the late reservation is released by the attempt's exit",
       ctx do
    trace_receive!(ctx.auth)
    r = start_h!(ctx, deadline: now() + @window)
    %{h: h, d: d} = r

    :ok = :sys.suspend(ctx.auth)
    up = up!(ctx, r)
    await_reserve!(ctx.auth, h, up)
    assert now() < d, "setup took longer than the #{@window} ms window"

    assert_receive {:telelem_wire, ^up, :primary,
                    {:ended, {:attach, :cancel, :dispatch_deadline}, stats}},
                   max(d - now(), 0) + @t

    assert %{claim: :none, cleaned_ack: :ok} = stats
    assert_receive {:req, {:telelem_handoff, ^h, {:failed, :dispatch_deadline}}}, @t
    assert_receive {:req, {:telelem_handoff, ^h, {:closed, report}}}, @t
    assert %{possible_charges: []} = report

    :ok = :sys.resume(ctx.auth)
    owner_gone!(ctx, up)
    {gid, _} = only_grant!(ctx.auth)
    assert_ledger!(ctx, gid, :released, available: @limit)
    assert [{:reserve, _, ^up, @units}] = authority_requests!(ctx.auth, h)
    refute_received {:telelem_wire, _, _, {:connect_failed, _, _}}
  end

  test "requester cancel while reserving: the controller sees only fixed atoms", ctx do
    trace_receive!(ctx.auth)
    r = start_h!(ctx)
    %{h: h} = r
    secret = "sk-test-SECRET-marker"

    :ok = :sys.suspend(ctx.auth)
    up = up!(ctx, r)
    await_reserve!(ctx.auth, h, up)

    ref = req_do(r, fn -> Handoff.cancel(h, {:client_gone, secret}) end)
    assert_receive {:req_did, ^ref, :ok}, @t

    assert_receive {:telelem_wire, ^up, :primary, {:ended, reason, stats}}, @t
    assert reason == {:attach, :cancel, :other}
    assert %{claim: :none, cleaned_ack: :ok} = stats
    refute contains?({reason, stats}, secret)

    :ok = :sys.resume(ctx.auth)
    owner_gone!(ctx, up)
    {gid, _} = only_grant!(ctx.auth)
    assert_ledger!(ctx, gid, :released, available: @limit)
    assert [{:reserve, _, ^up, @units}] = authority_requests!(ctx.auth, h)
    refute_received {:telelem_wire, _, _, {:connect_failed, _, _}}
  end

  test "cancel delivered after the reservation, before the dial: the post-attach check stops it",
       ctx do
    trace_receive!(ctx.auth)
    r = start_h!(ctx)
    %{h: h} = r
    %{owner: up} = reserved_suspended!(ctx, r)

    # Reserved for exactly this pid while it has not dialed.
    {gid, g} = only_grant!(ctx.auth)
    assert %{owner: ^up, state: :reserved, units: @units} = g

    ref = req_do(r, fn -> Handoff.cancel(h, :client_gone) end)
    assert_receive {:req_did, ^ref, :ok}, @t

    await_mailbox!(
      up,
      &Enum.any?(&1, fn m -> match?({:telelem_handoff, ^h, {:cancel, _}}, m) end)
    )

    true = :erlang.resume_process(up)

    assert_receive {:telelem_wire, ^up, :primary,
                    {:ended, {:stopped, :after_attach, {:cancelled, :other}}, stats}},
                   @t

    assert %{claim: :none, cleaned_ack: :ok} = stats
    assert_receive {:req, {:telelem_handoff, ^h, {:closed, %{possible_charges: []}}}}, @t

    owner_gone!(ctx, up)
    assert_ledger!(ctx, gid, :released, available: @limit)
    assert [{:reserve, _, ^up, @units}] = authority_requests!(ctx.auth, h)
    refute_received {:telelem_wire, _, _, {:connect_failed, _, _}}
  end

  test "coordinator lost after the reservation, before the dial: the post-attach check stops it",
       ctx do
    trace_receive!(ctx.auth)
    r = start_h!(ctx)
    %{h: h} = r
    %{owner: up} = reserved_suspended!(ctx, r)
    {gid, _} = only_grant!(ctx.auth)

    Process.exit(h, :kill)

    await_mailbox!(
      up,
      &Enum.any?(&1, fn m -> match?({:DOWN, _, :process, ^h, :killed}, m) end)
    )

    true = :erlang.resume_process(up)

    assert_receive {:telelem_wire, ^up, :primary,
                    {:ended, {:stopped, :after_attach, :handoff_down}, stats}},
                   @t

    # The acknowledgement could not reach a dead coordinator.
    assert %{claim: :none, cleaned_ack: :error} = stats

    owner_gone!(ctx, up)
    assert_ledger!(ctx, gid, :released, available: @limit)
    assert [{:reserve, _, ^up, @units}] = authority_requests!(ctx.auth, h)
    refute_received {:telelem_wire, _, _, {:connect_failed, _, _}}
  end

  test "deadline passed after the reservation, before the dial: the attempt's own clock check stops it",
       ctx do
    trace_receive!(ctx.auth)
    r = start_h!(ctx, deadline: now() + @window)
    %{h: h, d: d} = r
    %{owner: up, guard: g} = reserved_suspended!(ctx, r)
    # Hold the guard too, so its deadline trigger's scoped stop cannot reach
    # the owner first: the owner's own clock check is what is exercised.
    true = :erlang.suspend_process(g)
    assert now() < d, "setup took longer than the #{@window} ms window"
    {gid, _} = only_grant!(ctx.auth)

    # Hold the coordinator so its deadline cannot cancel the attempt first;
    # its own deadline timer in its mailbox is the barrier that d passed.
    :ok = :sys.suspend(h)

    await_mailbox!(
      h,
      &Enum.any?(&1, fn m -> match?({:terminal_deadline, _}, m) end),
      d + @t
    )

    assert now() >= d
    true = :erlang.resume_process(up)

    # The attempt decided on its own clock (no cancel was sent yet) and
    # acknowledges :none.
    await_mailbox!(
      h,
      &Enum.any?(&1, fn m -> match?({:"$gen_call", {^up, _}, {:cleaned, :primary, :none}}, m) end)
    )

    refute Enum.any?(mailbox(up), &match?({:telelem_handoff, ^h, _}, &1))
    refute Enum.any?(mailbox(up), &match?({:telelem_owner_stop, _}, &1))
    :ok = :sys.resume(h)
    true = :erlang.resume_process(g)

    assert_receive {:telelem_wire, ^up, :primary,
                    {:ended, {:stopped, :after_attach, :deadline}, stats}},
                   @t

    assert %{claim: :none} = stats
    assert_receive {:req, {:telelem_handoff, ^h, {:failed, :dispatch_deadline}}}, @t

    owner_gone!(ctx, up)
    assert_ledger!(ctx, gid, :released, available: @limit)
    assert [{:reserve, _, ^up, @units}] = authority_requests!(ctx.auth, h)
    refute_received {:telelem_wire, _, _, {:connect_failed, _, _}}
  end

  # ── deadline before registration ────────────────────────────────────────

  test "deadline reached before the coordinator registers the owner: a typed refusal, never acknowledged; the deadline outcome stands",
       ctx do
    trace_receive!(ctx.auth)
    r = start_h!(ctx, deadline: now() + @window)
    %{h: h, d: d} = r

    # The owner's attach is queued ahead of the coordinator's own deadline
    # timer and handled at or after d: refused before registration.
    :ok = :sys.suspend(h)
    up = up!(ctx, r)
    attach_queued_before_timer!(h, up, d)
    :ok = :sys.resume(h)

    assert_receive {:telelem_wire, ^up, :primary,
                    {:ended, {:attach, :error, :dispatch_deadline}, stats}},
                   @t

    # Not registered, so never acknowledged (an acknowledgement could close
    # the id and turn the deadline into :no_winner) and never dispatched.
    assert %{claim: :none, cleaned_ack: :not_sent} = stats
    assert_receive {:req, {:telelem_handoff, ^h, {:failed, :dispatch_deadline}}}, @t
    assert_receive {:req, {:telelem_handoff, ^h, {:closed, report}}}, @t

    assert %{
             outcome: {:failed, :dispatch_deadline},
             possible_charges: [],
             attempts: %{primary: %{cleanup: :never_registered, charge: :none}}
           } = report

    # Nothing was reserved for it.
    assert authority_requests!(ctx.auth, h) == []
    assert Authority.snapshot(ctx.auth).grants == %{}
    refute_received {:telelem_wire, _, _, {:connect_failed, _, _}}
  end

  test "attach/3 keeps {:cancel, :dispatch_deadline} for the same refusal; the outcome is recorded before that reply",
       ctx do
    r = start_h!(ctx, deadline: now() + @window)
    %{h: h, d: d, req: req} = r
    :ok = :sys.suspend(h)

    # The requester process makes the plain attach, so the coordinator's
    # outcome message and its reply reach the same mailbox, in send order.
    ref =
      req_do(r, fn ->
        res = Handoff.attach(h, :primary, deadline: d)
        {res, elem(Process.info(self(), :messages), 1)}
      end)

    attach_queued_before_timer!(h, req, d)
    :ok = :sys.resume(h)

    assert_receive {:req_did, ^ref, {{:cancel, :dispatch_deadline}, queued}}, @t
    assert {:telelem_handoff, h, {:failed, :dispatch_deadline}} in queued
    assert_receive {:req, {:telelem_handoff, ^h, {:closed, report}}}, @t

    assert %{
             outcome: {:failed, :dispatch_deadline},
             attempts: %{primary: %{cleanup: :never_registered, charge: :none}}
           } = report

    assert Authority.snapshot(ctx.auth).grants == %{}
  end

  # ── helpers ─────────────────────────────────────────────────────────────

  # `h` is held (`:sys.suspend/1`) with `caller`'s attach queued ahead of its
  # own deadline timer; returns once the timer is queued too, so d has passed
  # and the resumed coordinator handles that attach first, at or after d.
  defp attach_queued_before_timer!(h, caller, d) do
    # attach/3 with deadline, or attach_grant/3.
    attach? = fn
      {:"$gen_call", {^caller, _}, {:attach, :primary, ^d}} -> true
      {:"$gen_call", {^caller, _}, {:attach, :primary, ^d, :grant}} -> true
      _ -> false
    end

    timer? = &match?({:terminal_deadline, _}, &1)
    await_mailbox!(h, &Enum.any?(&1, attach?))
    msgs = await_mailbox!(h, &Enum.any?(&1, timer?), d + @t)

    assert Enum.find_index(msgs, attach?) < Enum.find_index(msgs, timer?),
           "setup took longer than the #{@window} ms window"

    assert now() >= d
  end

  # Monitors an attempt whose coordinator `h` the caller holds suspended, so
  # the attempt is still waiting in its attach and the :DOWN reason is its own
  # exit (never :noproc from a monitor taken after a fast refusal); then
  # resumes `h`.
  defp hold_monitor(h, pid) do
    mon = Process.monitor(pid)
    :ok = :sys.resume(h)
    mon
  end

  defp start_h!(ctx, opts \\ []) do
    req = requester()
    d = Keyword.get(opts, :deadline, now() + 60_000)

    {:ok, h} =
      Handoff.start(
        requester: req,
        attempts: [:primary],
        admission_authority: ctx.auth,
        terminal_deadline: d,
        coordinator_grant: {:one_primary, @units},
        cleanup_timeout: 60_000,
        register_timeout: 60_000
      )

    on_exit(fn -> Process.exit(h, :kill) end)
    %{h: h, req: req, d: d}
  end

  # The gated payload; `extra` replaces or adds upstream options.
  defp payload(ctx, r, extra \\ []) do
    Keyword.merge(
      [
        handoff: r.h,
        id: :primary,
        controller: self(),
        body: "{}",
        limits: Limits.new(),
        gate: [target: ctx.target, deadline: r.d]
      ],
      extra
    )
  end

  # The supported launch: a long grace keeps the guard's fence out of these
  # cases; reports go to an idle observer.
  defp guard_opts(ctx, r, extra) do
    [
      upstream: payload(ctx, r, extra),
      requester: Map.get(r, :req) || idle(),
      observer: idle(),
      grace_ms: 10_000,
      activation_ms: 5_000
    ]
  end

  defp launch!(ctx, r, extra \\ []) do
    assert {:ok, %{owner: o} = handle} = OwnerGuard.start(ctx.gsup, guard_opts(ctx, r, extra))
    assert is_pid(o)
    handle
  end

  defp up!(ctx, r, extra \\ []), do: launch!(ctx, r, extra).owner

  # The owner is blocked in attach_grant/3 and the reservation is queued at
  # the suspended authority; the owner is then suspended, the authority
  # resumed, and the attach reply (:ok, reserved) sits unread in its mailbox.
  defp reserved_suspended!(ctx, %{h: h} = r) do
    :ok = :sys.suspend(ctx.auth)
    %{owner: up} = handle = launch!(ctx, r)
    await_reserve!(ctx.auth, h, up)
    true = :erlang.suspend_process(up)
    :ok = :sys.resume(ctx.auth)
    await_mailbox!(up, &Enum.any?(&1, fn m -> match?({_, :ok}, m) end))
    assert %{grant: :reserved} = Handoff.status(h)
    handle
  end

  # Spawns made by the test process, observed by tracing it.
  defp spawn_tracer do
    1 = :erlang.trace(self(), true, [:procs, {:tracer, self()}])
    {:ok, self()}
  end

  defp refute_spawned!(me) do
    1 = :erlang.trace(me, false, [:procs])
    ref = :erlang.trace_delivered(me)
    assert_receive {:trace_delivered, ^me, ^ref}, @t
    refute_received {:trace, ^me, :spawn, _, _}
    refute_received {:trace, ^me, :link, _}
    flush_traces()
  end

  defp flush_traces do
    receive do
      {:trace, _, _, _} -> flush_traces()
      {:trace, _, _, _, _} -> flush_traces()
    after
      0 -> :ok
    end
  end

  defp await_reserve!(auth, h, up) do
    await_mailbox!(
      auth,
      &match?([{:"$gen_call", {^h, _}, {:reserve, _, ^up, @units}}], &1)
    )
  end

  defp owner_gone!(%{tag: tag}, up) do
    assert_receive {:telelem_admission, ^tag, {:owner_down, ^up, [{_gid, {:ok, _}}]}}, @t
  end

  defp only_grant!(auth) do
    assert [{gid, g}] = Map.to_list(Authority.snapshot(auth).grants)
    {gid, g}
  end

  defp assert_ledger!(ctx, gid, state, counts) do
    snap = Authority.snapshot(ctx.auth)
    assert snap.grants[gid].state == state

    assert %{
             active: Keyword.get(counts, :active, 0),
             reserved_units: Keyword.get(counts, :reserved, 0),
             encumbered_units: Keyword.get(counts, :encumbered, 0),
             spent_units: 0,
             available_units: Keyword.fetch!(counts, :available)
           } ==
             Map.take(snap, [
               :active,
               :reserved_units,
               :encumbered_units,
               :spent_units,
               :available_units
             ])

    assert Ledger.consistent?(Directory.ledger(ctx.inst.table))
  end

  defp trace_receive!(auth), do: 1 = :erlang.trace(auth, true, [:receive, {:tracer, self()}])

  # Requests the traced authority received from coordinator `h`; anything
  # else it received is one of the test's own snapshots.
  defp authority_requests!(auth, h) do
    1 = :erlang.trace(auth, false, [:receive])
    ref = :erlang.trace_delivered(auth)
    assert_receive {:trace_delivered, ^auth, ^ref}, @t
    me = self()
    msgs = traced([])

    for {:"$gen_call", {from, _}, req} <- msgs,
        from != h,
        do: assert({from, req} == {me, :snapshot})

    for {:"$gen_call", {^h, _}, req} <- msgs, do: req
  end

  defp traced(acc) do
    receive do
      {:trace, _, :receive, msg} -> traced([msg | acc])
    after
      0 -> Enum.reverse(acc)
    end
  end

  defp await_mailbox!(pid, pred, until \\ nil) do
    until = until || now() + @t
    msgs = mailbox(pid)

    cond do
      pred.(msgs) -> msgs
      now() >= until -> flunk("mailbox of #{inspect(pid)}: #{inspect(msgs)}")
      true -> await_mailbox!(pid, pred, until)
    end
  end

  defp mailbox(pid), do: elem(Process.info(pid, :messages), 1)

  defp requester do
    test = self()
    pid = spawn(fn -> req_loop(test) end)
    on_exit(fn -> Process.exit(pid, :kill) end)
    pid
  end

  defp req_loop(test) do
    receive do
      {:do, ref, fun} -> send(test, {:req_did, ref, fun.()})
      msg -> send(test, {:req, msg})
    end

    req_loop(test)
  end

  defp req_do(%{req: req}, fun) do
    ref = make_ref()
    send(req, {:do, ref, fun})
    ref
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
