for f <- ~w(store_lock boot_check foreground),
    do: Code.require_file("../../scripts/route-store/#{f}.ex", __DIR__)

defmodule RouteStore.ForegroundTest do
  # The compiled foreground entry's ordering, over fake io (pure fixtures). These are not
  # real-VM evidence: they show the order of checks, that no FileStore call happens
  # before the gates, and that no false "ready" is produced. The real path runs only in
  # the artifact VM (scripts/route-store/artifact_entry.sh).
  use ExUnit.Case, async: true

  alias RouteStore.Foreground, as: F
  alias RouteStore.Foreground.{Admission, Composition, Signals}
  alias Telelem.Route.Revision
  alias Telelem.Sandbox.Bindings
  alias Telelem.Serve.{Listener, Sizing}
  alias Telelem.Test.Serve.Box

  @b String.duplicate("b", 64)
  @a String.duplicate("a", 64)
  @c String.duplicate("c", 40)
  @opts %{
    tenant: "local",
    route: "chat",
    boot_sha256: @b,
    artifact_sha256: @a,
    commit: @c,
    max_streams: nil
  }
  @lock %{fd: 9, dev: 2049, ino: 42}
  @summary %{manifest_sha256: @b, tenant_id: "local"}
  # Synthetic stand-in for BootCheck.inputs_with_auth/1's material: not a key, only
  # a marker that must reach the bind step and nothing else.
  @marker "SYNTHETIC-KEY-MARKER-7f3a"
  @material %{cert: "synthetic-cert-der", key: {:PrivateKeyInfo, "pkcs8:" <> @marker}}
  @internal [
    {:stdout, %{event: "error", op: "foreground", reason: "internal"}},
    {:stderr, "internal error"}
  ]

  # Stand-in for the step-7 Bindings: only its identity matters here (the composition
  # that consumes it is faked; test/route_store/composition_test.exs runs the real one).
  @bindings %Bindings{
    tenant_id: "local",
    mode: :sandbox,
    fixture_targets: %{},
    sandbox_store_root: "/sbx/store",
    sandbox_signer_ref: "sandbox:synthetic"
  }

  # A v2 manifest's authentication choice: 32 bytes that are also a findable marker.
  @digest "SYNTHETIC-DIGEST-MARKER-32-BYTES"
  @bearer {:bearer_sha256, @digest}
  # A v3 manifest's: the same client digest, and the operator's.
  @operator_digest "SYNTHETIC-OPERATOR-MARKER-32-BYT"
  @bearer_v3 {:bearer_sha256, @digest, @operator_digest}

  # A fake composition: no process behind it; monitors as given.
  defp comp(mons \\ %{}) do
    %Composition{
      instance: self(),
      receipts: self(),
      holder: self(),
      switch: self(),
      bodies: self(),
      tree: :fake_pins,
      http: :fake_http,
      monitors: mons
    }
  end

  defp revision do
    Revision.new!(%{
      route_id: "chat",
      rev: 3,
      deployments: ["a", "b"],
      preferred: "a",
      fallback_on_refusal: true,
      deadline_ms: 5000,
      max_attempts: 2
    })
  end

  # Each callback records its name, then returns the fixed or next scripted value, or
  # calls a function given as the value (for example the real mailbox helpers).
  @arity %{
    pending_down: 2,
    alive: 1,
    bind: 1,
    rehearsal_bind: 3,
    store_stop: 1,
    compose: 1,
    comp_stop: 1,
    comp_lost: 1,
    write: 1
  }

  defp io(over \\ %{}) do
    me = self()

    base = %{
      args: {:ok, @opts},
      argv_ok: true,
      gate: :ok,
      bind: :ok,
      # Only v2/1 (below) selects these two; a v1 call of either shows up in calls/0.
      rehearsal_bind: :never,
      loopback_only: :never,
      artifact_ok: :ok,
      trusted_dir: :ok,
      lock: {:ok, @lock},
      boot: {:ok, @summary, @material, @bindings, :deny_all},
      limits: {:ok, Box.limits()},
      pending_stop: nil,
      store_start: {:ok, me},
      store_fetch: {:ok, %{revision: revision(), last_plan_digest: nil}},
      store_stop: :ok,
      compose: {:ok, comp()},
      comp_stop: :ok,
      comp_lost: false,
      write: :ok,
      open_serving: :ok,
      close_serving: :ok,
      os_pid: "1",
      pending_down: &F.pending_down?/2,
      alive: true
    }

    vals = Map.merge(base, over)
    for k <- Map.keys(vals), do: Process.delete({:n, k})

    calls =
      Map.new(vals, fn {k, v} ->
        f =
          case Map.get(@arity, k, 0) do
            0 ->
              fn ->
                send(me, {:call, k})
                next(k, v, [])
              end

            1 ->
              fn a ->
                send(me, {:call, k})
                next(k, v, [a])
              end

            2 ->
              fn a, b ->
                send(me, {:call, k})
                next(k, v, [a, b])
              end

            3 ->
              fn a, b, c ->
                send(me, {:call, k})
                next(k, v, [a, b, c])
              end
          end

        {k, f}
      end)

    Map.put(calls, :monitor, fn pid ->
      send(me, {:call, :monitor})
      Process.monitor(pid)
    end)
  end

  # {:seq, [v1, v2, ...]}: successive calls return successive values (last repeats).
  defp next(k, {:seq, vs}, _args) do
    n = Process.get({:n, k}, 0)
    Process.put({:n, k}, n + 1)
    Enum.at(vs, n, List.last(vs))
  end

  defp next(_k, f, args) when is_function(f), do: apply(f, args)
  defp next(_k, v, _args), do: v

  defp calls do
    receive do
      {:call, k} -> [k | calls()]
    after
      0 -> []
    end
  end

  @full [
    :args,
    :argv_ok,
    :gate,
    :artifact_ok,
    :trusted_dir,
    :lock,
    :boot,
    :limits,
    :pending_stop,
    :lock,
    :gate,
    :pending_stop,
    :store_start,
    :monitor,
    :store_fetch,
    :os_pid,
    :compose,
    :pending_down,
    :alive,
    :comp_lost,
    :pending_stop,
    :gate,
    :bind
  ]

  # The same for a v2 manifest: the network check right after the boot inputs, and the
  # rehearsal bind step instead of the no-bind one. Nothing else differs.
  @v2_full List.insert_at(@full -- [:bind], 7, :loopback_only) ++ [:rehearsal_bind]

  # The final readiness decision, in order (also the pre-bind lifecycle check).
  @publish [:pending_down, :alive, :comp_lost, :pending_stop]

  # Every close once the composition started: the composition first, then the store.
  @teardown [:comp_stop, :store_stop]

  # The same with a bound listener: its admission ends before anything is stopped.
  @v2_teardown [:close_serving | @teardown]

  # @full up to the fetch and the composition, before the pre-bind step.
  @fetched Enum.take(@full, 17)

  test "positive: the full order, then the readiness decision publishes a non-serving ready" do
    io = io()
    assert {:opened, %{ready: r, pid: pid, ref: ref} = ctx} = F.sequence(io)
    assert is_reference(ref) and pid == self()
    assert calls() == @full
    assert F.ready_decision(ctx, io) == {:publish, r}
    assert calls() == @publish

    assert %{
             event: "ready",
             mode: "boot_artifact",
             listener: "none",
             serving: "not_authorized",
             runtime: "gate_pass",
             artifact_sha256: @a,
             commit: @c,
             tenant_id: "local",
             boot: @summary,
             record: %{route_id: "chat", rev: 3, last_plan_digest: nil}
           } = r

    # The limits that everything was started with, and what set them.
    assert r.limits == Sizing.to_map(Box.limits())
    assert %{slots: 128, slots_set_by: :open_files, connections: 320} = r.limits
  end

  # io overrides for a valid v2 boot directory on a loopback-only network, whose bind
  # step returns a listener handle over no real process (port 4433).
  defp v2(over) do
    Map.merge(
      %{
        boot: {:ok, @summary, @material, @bindings, @bearer},
        loopback_only: :ok,
        rehearsal_bind: {:ok, listener()}
      },
      over
    )
  end

  defp listener(pids \\ List.duplicate(self(), 4), mons \\ %{}) do
    [server, owner, holder, fence] = pids

    %Listener{
      server: server,
      socket_owner: owner,
      holder: holder,
      fence: fence,
      port: 4433,
      monitors: mons
    }
  end

  # Prefix of @full up to and including the step that refused.
  defp upto(n), do: Enum.take(@full, n)

  defp refused(over), do: {F.sequence(io(over)), calls()}

  test "refusals before the store: exit status, output and no FileStore call" do
    cases = [
      {%{args: :error}, 2, upto(1)},
      {%{argv_ok: false}, 6, upto(2)},
      {%{gate: {:refuse, [:hook_not_running]}}, 6, upto(3)},
      {%{artifact_ok: {:refuse, [:artifact_files_mismatch]}}, 6, upto(4)},
      {%{trusted_dir: :error}, 2, upto(5)},
      {%{lock: :error}, 4, upto(6)},
      {%{boot: {:error, :mount_unexpected}}, 5, upto(7)},
      {%{boot: {:error, :env_unexpected}}, 5, upto(7)},
      {%{boot: {:error, :stderr_unexpected}}, 5, upto(7)},
      {%{limits: {:error, :memory_unknown}}, 6, upto(8)},
      {%{limits: {:error, :memory_too_small, 1}}, 6, upto(8)},
      {%{limits: {:error, :open_files_too_few, 1}}, 6, upto(8)},
      {%{lock: {:seq, [{:ok, @lock}, :error]}}, 4, upto(10)},
      {%{lock: {:seq, [{:ok, @lock}, {:ok, %{@lock | fd: 10}}]}}, 4, upto(10)},
      {%{lock: {:seq, [{:ok, @lock}, {:ok, %{@lock | ino: 43}}]}}, 4, upto(10)},
      {%{gate: {:seq, [:ok, {:refuse, [:diagnostics_refused]}]}}, 6, upto(11)}
    ]

    for {over, status, want_calls} <- cases do
      {got, seen} = refused(over)
      assert {:exit, ^status, out} = got, inspect(over)
      assert seen == want_calls, inspect(over)
      refute :store_start in seen
      refute Enum.any?(out, &match?({:stdout, %{event: "ready"}}, &1))
    end
  end

  test "refusal events carry only fixed codes" do
    {{:exit, 6, out}, _} = refused(%{gate: {:refuse, [:apps_mismatch, :hook_not_running]}})

    assert out == [
             {:stdout,
              %{
                event: "error",
                op: "runtime",
                reason: "apps_mismatch",
                codes: ["apps_mismatch", "hook_not_running"]
              }},
             {:stderr, "runtime refused: apps_mismatch hook_not_running"}
           ]

    {{:exit, 5, out}, _} = refused(%{boot: {:error, :manifest_digest_mismatch}})

    assert out == [
             {:stdout, %{event: "error", op: "boot", reason: "manifest_digest_mismatch"}},
             {:stderr, "boot refused: manifest_digest_mismatch"}
           ]

    # A refused stderr sink: the fixed event on stdout only, nothing for that stderr.
    {{:exit, 5, out}, _} = refused(%{boot: {:error, :stderr_unexpected}})
    assert out == [{:stdout, %{event: "error", op: "boot", reason: "stderr_unexpected"}}]
    {{:exit, 5, out}, _} = refused(%{boot: {:error, :stdout_unexpected}})
    assert out == [{:stdout, %{event: "error", op: "boot", reason: "stdout_unexpected"}}]
  end

  test "a box that is too small: the refusal says how much is enough, for both versions" do
    small = Box.box(memory: 200 * 1_048_576)
    few = Box.box(open_files: 64)

    for {box, code, needs, n} <- [
          {small, "memory_too_small", :needs_mib, 252},
          {few, "open_files_too_few", :needs_open_files, 172}
        ],
        version <- [& &1, &v2/1] do
      {{:exit, 6, out}, _} = refused(version.(%{limits: Sizing.derive(box)}))

      assert out == [
               {:stdout,
                %{event: "error", op: "runtime", reason: code, codes: [code]}
                |> Map.put(needs, n)},
               {:stderr, "runtime refused: #{code} (#{needs}: #{n})"}
             ]
    end

    # That much is.
    assert {:ok, _} = Sizing.derive(Box.box(memory: 252 * 1_048_576))
    assert {:ok, _} = Sizing.derive(Box.box(open_files: 172))
  end

  ## step 7's order: the output sinks last, immediately before the key material --------

  defp step(name, result) do
    me = self()

    fn ->
      send(me, {:step, name})
      result
    end
  end

  defp steps do
    receive do
      {:step, s} -> [s | steps()]
    after
      0 -> []
    end
  end

  defp boot_steps(pre, stderr, inputs, stdout \\ :ok) do
    %{
      pre: step(:pre, pre),
      stderr: step(:stderr, stderr),
      stdout: step(:stdout, stdout),
      inputs: step(:inputs, inputs)
    }
  end

  test "boot_checks: env/resolver/mounts, then both output sinks, then the inputs, once each" do
    ok = {:ok, @summary, @material, @bindings, :deny_all}
    assert F.boot_checks(boot_steps(:ok, :ok, ok)) == ok
    assert steps() == [:pre, :stderr, :stdout, :inputs]
  end

  test "boot_checks: only exactly :ok from the stdout sink reaches the inputs" do
    for other <- [{:error, :stdout_unexpected}, nil, true, {:ok, :x}, :error] do
      assert F.boot_checks(boot_steps(:ok, :ok, :never, other)) == other
      assert steps() == [:pre, :stderr, :stdout]
    end
  end

  test "boot_checks: a refused stderr sink never reaches the inputs (no material read)" do
    assert F.boot_checks(boot_steps(:ok, {:error, :stderr_unexpected}, :never)) ==
             {:error, :stderr_unexpected}

    assert steps() == [:pre, :stderr]
  end

  test "boot_checks: an earlier refusal skips the stderr sink and the inputs" do
    for code <- [:env_unexpected, :resolver_unexpected, :mountinfo_unreadable, :mount_unexpected] do
      assert F.boot_checks(boot_steps({:error, code}, :ok, :never)) == {:error, code}
      assert steps() == [:pre]
    end
  end

  test "boot_checks: only exactly :ok from the stderr sink continues" do
    for other <- [nil, true, {:ok, :x}, :error, {:error, :made_up}] do
      assert F.boot_checks(boot_steps(:ok, other, :never)) == other
      assert steps() == [:pre, :stderr]
    end
  end

  test "the production step 7 wires both sinks between the mounts and the inputs" do
    src = File.read!(Path.expand("../../scripts/route-store/foreground.ex", __DIR__))

    [prod] =
      Regex.run(~r/^  defp real_boot_checks\(opts, events\) do\n.*?^  end\n/ms, src)

    assert src =~ ~s|      boot: fn -> real_boot_checks(opts, events) end,\n      write: write,\n|
    assert prod =~ ~s|    boot_checks(%{\n|
    assert prod =~ ~s|pre: &pre_boot_checks/0,|
    assert prod =~ ~s|stderr: fn -> stderr_sink(@stderr_fd, @null_dev) end,|
    assert prod =~ ~s|stdout: fn -> stdout_sink(@stdout_fd, @null_dev, events) end,|
    assert prod =~ ~s|BootCheck.inputs_with_auth(|
    assert src =~ ~s|@stdout_fd "/proc/self/fd/1"|
    assert src =~ ~s|@stderr_fd "/proc/self/fd/2"|
    assert src =~ ~s|@null_dev "/dev/null"|
    # The inputs are read nowhere else in this file.
    assert length(String.split(src, "BootCheck.inputs_with_auth(")) == 2
  end

  test "unknown or malformed refusals are internal, never passed through" do
    for over <- [
          %{gate: {:refuse, [:made_up]}},
          %{gate: {:refuse, []}},
          %{gate: {:refuse, [:hook_not_running | :apps_mismatch]}},
          %{gate: :maybe},
          %{artifact_ok: {:refuse, ["artifact_files_mismatch"]}},
          %{boot: {:error, :made_up}},
          %{boot: {:error, "mount_unexpected"}},
          %{limits: {:error, :made_up}},
          %{limits: {:ok, Map.from_struct(Box.limits())}},
          %{limits: nil},
          %{store_start: :ignore}
        ] do
      {got, seen} = refused(over)
      assert {:exit, 1, [{:stdout, %{reason: "internal"}}, _]} = got, inspect(over)
      assert :store_fetch not in seen
    end
  end

  test "stop before the store opens: stopped not_opened, no FileStore call" do
    {got, seen} = refused(%{pending_stop: {:seq, [:sigterm]}})

    assert got ==
             {:exit, 0, [{:stdout, %{event: "stopped", reason: "sigterm", store: "not_opened"}}]}

    assert seen == upto(9)

    {got, seen} = refused(%{pending_stop: {:seq, [nil, :sigterm]}})
    assert {:exit, 0, [{:stdout, %{store: "not_opened"}}]} = got
    assert seen == upto(12)
    refute :store_start in seen
  end

  # Open the store through the fake sequence, then return {ctx, io} for a decision.
  defp opened(over) do
    io = io(over)
    {:opened, ctx} = F.sequence(io)
    _ = calls()
    {ctx, io}
  end

  test "queued stop at publication: no ready, stopped/closed only after the store closed" do
    {ctx, io} = opened(%{pending_stop: &F.pending_stop/0})
    send(self(), {:stop, :sigterm})

    assert F.ready_decision(ctx, io) ==
             {:exit, 0, [{:stdout, %{event: "stopped", reason: "sigterm", store: "closed"}}]}

    assert calls() == @publish ++ @teardown
    refute_received {:stop, _}

    # Either close fails: no "stopped" and no "ready", internal exit; both still run once.
    for over <- [%{store_stop: :error}, %{comp_stop: :error}, %{comp_stop: :timeout}] do
      {ctx, io} = opened(Map.put(over, :pending_stop, &F.pending_stop/0))
      send(self(), {:stop, :sigterm})
      assert {:exit, 1, out} = F.ready_decision(ctx, io)
      refute Enum.any?(out, &match?({:stdout, %{event: e}} when e in ["stopped", "ready"], &1))
      assert calls() == @publish ++ @teardown, inspect(over)
    end
  end

  test "pending exact DOWN at publication: store_down, no ready, no close attempt" do
    {ctx, io} = opened(%{pending_stop: &F.pending_stop/0})
    send(self(), {:DOWN, ctx.ref, :process, ctx.pid, :killed})

    assert F.ready_decision(ctx, io) ==
             {:exit, 1, [{:stdout, %{event: "store_down", reason: "exited"}}]}

    # The composition is stopped; the store is gone, so it is not closed.
    assert calls() == [:pending_down, :comp_stop]
    refute_received {:DOWN, _, _, _, _}

    # A failed composition stop does not change store_down.
    {ctx, io} = opened(%{pending_stop: &F.pending_stop/0, comp_stop: :error})
    send(self(), {:DOWN, ctx.ref, :process, ctx.pid, :killed})
    assert {:exit, 1, [{:stdout, %{event: "store_down"}}]} = F.ready_decision(ctx, io)
    assert calls() == [:pending_down, :comp_stop]

    # A DOWN and a stop both pending: the store is gone, so it cannot be closed and
    # "stopped" is never claimed; the stop stays queued (the VM halts).
    {ctx, io} = opened(%{pending_stop: &F.pending_stop/0})
    send(self(), {:stop, :sigterm})
    send(self(), {:DOWN, ctx.ref, :process, ctx.pid, :normal})
    assert {:exit, 1, [{:stdout, %{event: "store_down"}}]} = F.ready_decision(ctx, io)
    assert calls() == [:pending_down, :comp_stop]
    assert_received {:stop, :sigterm}
  end

  test "store not alive, its DOWN not delivered yet: store_down, no ready" do
    {ctx, io} = opened(%{pending_stop: &F.pending_stop/0, alive: {:seq, [true, false]}})
    send(self(), {:stop, :sigterm})
    assert {:exit, 1, [{:stdout, %{event: "store_down"}}]} = F.ready_decision(ctx, io)
    assert calls() == [:pending_down, :alive, :comp_stop]
  end

  ## the "ready" write -------------------------------------------------------------------

  test "publish: the decision, then the one write; published only if it was written" do
    {ctx, io} = opened(%{})
    assert F.publish(ctx, io) == :published
    assert calls() == @publish ++ [:write]

    # Not written: the teardown, then internal, whatever the closes returned.
    for failed <- [:error, nil], over <- [%{}, %{comp_stop: :error}, %{store_stop: :error}] do
      {ctx, io} = opened(Map.put(over, :write, failed))
      assert F.publish(ctx, io) == {:exit, 1, @internal}
      assert calls() == @publish ++ [:write | @teardown]
    end

    # Decided otherwise: nothing is written as "ready".
    {ctx, io} = opened(%{pending_stop: &F.pending_stop/0})
    send(self(), {:stop, :sigterm})
    assert {:exit, 0, [{:stdout, %{event: "stopped"}}]} = F.publish(ctx, io)
    assert calls() == @publish ++ @teardown
  end

  test "exit 0 needs its written event; other statuses keep theirs" do
    assert F.exit_status(0, :ok) == 0
    assert F.exit_status(0, :error) == 1
    for s <- 1..6, w <- [:ok, :error], do: assert(F.exit_status(s, w) == s)
  end

  # 64-byte IDs and 16 targets are the most that Sandbox.Id and Sandbox.Bindings accept.
  test "the longest events fit in one atomic line" do
    id = fn n -> String.pad_leading("#{n}", 64, "x") end
    [a, b | _] = targets = Enum.map(1..16, id)

    summary = %{
      manifest_sha256: @b,
      tenant_id: id.(0),
      deployments: targets,
      fixture_ca_sha256: @b,
      downstream_cert_sha256: @b
    }

    revision =
      Revision.new!(%{
        route_id: id.(0),
        rev: 9_007_199_254_740_991,
        deployments: [a, b],
        preferred: a,
        fallback_on_refusal: false,
        deadline_ms: 5000,
        max_attempts: 2
      })

    over = %{
      args: {:ok, %{@opts | tenant: id.(0), route: id.(0)}},
      boot: {:ok, summary, @material, @bindings, :deny_all},
      store_fetch: {:ok, %{revision: revision, last_plan_digest: @b}}
    }

    {:opened, %{ready: ready}} = F.sequence(io(over))

    # The same for v2, with the longest port.
    over = %{over | boot: {:ok, summary, @material, @bindings, @bearer}}
    over = Map.put(over, :rehearsal_bind, {:ok, %{listener() | port: 65_535}})
    {:opened, %{ready: %{listener_port: 65_535} = bound}} = F.sequence(io(v2(over)))
    codes = Enum.map(F.runtime_codes(), &Atom.to_string/1)
    refusal = %{event: "error", op: "runtime", reason: hd(codes), codes: codes}

    for event <- [ready, bound, refusal] do
      assert byte_size(JSON.encode!(event)) + 1 <= F.max_line()
    end
  end

  test "unrelated monitor events neither block nor change the decision and stay queued" do
    {ctx, io} = opened(%{pending_stop: &F.pending_stop/0})
    other = make_ref()
    stranger = spawn(fn -> :ok end)
    # Another monitor's DOWN, a DOWN with this ref but another pid, and this pid's DOWN
    # under another ref: none is the exact monitored store's DOWN.
    send(self(), {:DOWN, other, :process, ctx.pid, :normal})
    send(self(), {:DOWN, ctx.ref, :process, stranger, :normal})
    send(self(), {:DOWN, other, :process, stranger, :killed})
    send(self(), :unrelated)

    assert F.ready_decision(ctx, io) == {:publish, ctx.ready}
    assert calls() == @publish
    assert_received {:DOWN, ^other, :process, _, :normal}
    assert_received {:DOWN, _, :process, ^stranger, :normal}
    assert_received {:DOWN, ^other, :process, ^stranger, :killed}
    assert_received :unrelated
  end

  test "pending helpers take only their own message and never wait" do
    ref = make_ref()
    pid = self()
    refute F.pending_down?(ref, pid)
    assert F.pending_stop() == nil
    send(self(), :noise)
    send(self(), {:stop, :sigterm})
    send(self(), {:DOWN, ref, :process, pid, :x})
    assert F.pending_down?(ref, pid)
    refute F.pending_down?(ref, pid)
    assert F.pending_stop() == :sigterm
    assert F.pending_stop() == nil
    assert_received :noise
  end

  test "store refusals" do
    {got, seen} = refused(%{store_start: {:error, :not_provisioned}})
    assert {:exit, 3, [{:stdout, %{op: "start", reason: "not_provisioned"}}, _]} = got
    assert List.last(seen) == :store_start

    {got, _} = refused(%{store_start: {:error, {:dir, :changed}}})
    assert {:exit, 3, [{:stdout, %{reason: "dir_changed"}}, _]} = got

    {got, _} = refused(%{store_start: {:error, {:invalid, "x"}}})
    assert {:exit, 3, [{:stdout, %{reason: "store_refused"}}, _]} = got

    # Fetch fails after the store opened: it is stopped first, no ready.
    {got, seen} = refused(%{store_fetch: :not_found})
    assert {:exit, 3, [{:stdout, %{reason: "fetch_failed"}}, _]} = got
    assert Enum.take(seen, -2) == [:store_fetch, :store_stop]
    # No pre-bind step after a failed fetch: no lifecycle check, no G3, no bind.
    assert seen == Enum.take(@fetched, 15) ++ [:store_stop]
    assert Enum.count(seen, &(&1 == :gate)) == 2

    {got, _} = refused(%{store_fetch: :not_found, store_stop: :error})
    assert {:exit, 1, _} = got
  end

  ## pre-bind (step 13): lifecycle after the fetch, then G3 and the no-bind step --------

  # io whose monitor also keeps the store's monitor ref in the process dictionary, so
  # fakes running inside sequence/1 can send that exact store's DOWN.
  defp io_ref(over) do
    me = self()

    Map.put(io(over), :monitor, fn pid ->
      send(me, {:call, :monitor})
      ref = Process.monitor(pid)
      Process.put(:store_ref, ref)
      ref
    end)
  end

  defp exact_down, do: send(self(), {:DOWN, Process.get(:store_ref), :process, self(), :killed})

  # A gate (its own counter) whose nth call runs side, then returns :ok like the others.
  defp gate_at(n, side) do
    key = {:gates, make_ref()}

    fn ->
      k = Process.get(key, 0) + 1
      Process.put(key, k)
      if k == n, do: side.()
      :ok
    end
  end

  test "pre-bind: G3 then bind run once, adjacent, after the lifecycle check" do
    {:opened, _} = F.sequence(io())
    seen = calls()
    assert seen == @fetched ++ @publish ++ [:gate, :bind]
    assert Enum.count(seen, &(&1 == :gate)) == 3
    assert Enum.count(seen, &(&1 == :bind)) == 1
    # No io call (and so no mailbox read) between G3 and the bind step.
    assert Enum.take(seen, -2) == [:gate, :bind]
  end

  test "pre-bind: a known exact DOWN or dead pid is store_down, no close, no G3, no bind" do
    for over <- [%{pending_down: {:seq, [true]}}, %{alive: {:seq, [false]}}] do
      {got, seen} = refused(over)
      assert got == {:exit, 1, [{:stdout, %{event: "store_down", reason: "exited"}}]}

      assert seen -- @fetched ==
               if(over[:alive],
                 do: [:pending_down, :alive, :comp_stop],
                 else: [:pending_down, :comp_stop]
               )

      refute :store_stop in seen
      refute :bind in seen
      assert Enum.count(seen, &(&1 == :gate)) == 2
    end

    # The exact DOWN really queued in the mailbox, by the fetch: consumed, no close.
    io =
      io_ref(%{
        store_fetch: fn ->
          exact_down()
          {:ok, %{revision: revision(), last_plan_digest: nil}}
        end
      })

    assert {:exit, 1, [{:stdout, %{event: "store_down"}}]} = F.sequence(io)
    assert calls() -- @fetched == [:pending_down, :comp_stop]
    refute_received {:DOWN, _, _, _, _}
  end

  test "pre-bind: a known stop closes; stopped/closed only after the close; no G3, no bind" do
    {got, seen} = refused(%{pending_stop: {:seq, [nil, nil, :sigterm]}})
    assert got == {:exit, 0, [{:stdout, %{event: "stopped", reason: "sigterm", store: "closed"}}]}
    assert seen == @fetched ++ @publish ++ @teardown

    for over <- [%{store_stop: :error}, %{comp_stop: :error}] do
      {got, seen} = refused(Map.put(over, :pending_stop, {:seq, [nil, nil, :sigterm]}))
      assert {:exit, 1, [{:stdout, %{event: "error", reason: "internal"}}, _]} = got
      assert seen == @fetched ++ @publish ++ @teardown
    end

    # A real queued stop, sent during the fetch.
    fetch = fn ->
      send(self(), {:stop, :sigterm})
      {:ok, %{revision: revision(), last_plan_digest: nil}}
    end

    {got, seen} = refused(%{pending_stop: &F.pending_stop/0, store_fetch: fetch})
    assert {:exit, 0, [{:stdout, %{event: "stopped", store: "closed"}}]} = got
    assert seen == @fetched ++ @publish ++ @teardown
    refute_received {:stop, _}
  end

  test "pre-bind: G3 refusal is exit 6 only after a successful close, never a bind" do
    gate = {:seq, [:ok, :ok, {:refuse, [:logger_handlers_present, :diagnostics_refused]}]}
    {got, seen} = refused(%{gate: gate})

    assert got ==
             {:exit, 6,
              [
                {:stdout,
                 %{
                   event: "error",
                   op: "runtime",
                   reason: "logger_handlers_present",
                   codes: ["logger_handlers_present", "diagnostics_refused"]
                 }},
                {:stderr, "runtime refused: logger_handlers_present diagnostics_refused"}
              ]}

    assert seen == @fetched ++ @publish ++ [:gate | @teardown]

    # Either close fails: internal only, the refusal is not reported.
    for over <- [%{store_stop: :error}, %{comp_stop: :error}] do
      {got, seen} = refused(Map.put(over, :gate, gate))

      assert {:exit, 1, [{:stdout, %{event: "error", op: "foreground", reason: "internal"}}, _]} =
               got

      assert seen == @fetched ++ @publish ++ [:gate | @teardown]
    end
  end

  test "pre-bind: a malformed G3 or v1 bind result closes, then internal; never ready" do
    gates =
      for r <- [
            {:refuse, [:made_up]},
            {:refuse, []},
            {:refuse, [:diagnostics_refused | :apps_mismatch]},
            {:refuse, [:apps_mismatch, :diagnostics_refused | :x]},
            :maybe,
            true,
            {:ok, :x}
          ],
          do: %{gate: {:seq, [:ok, :ok, r]}}

    # A v1 step can report no listener, not even a well-formed one.
    binds =
      for r <- [:error, true, nil, {:ok, :bound}, {:error, :eaddrinuse}, {:ok, listener()}],
          do: %{bind: r}

    for over <- gates ++ binds, close <- [:ok, :error] do
      {got, seen} = refused(Map.put(over, :store_stop, close))

      assert {:exit, 1, [{:stdout, %{op: "foreground", reason: "internal"}}, _]} = got,
             inspect(over)

      tail =
        if Map.has_key?(over, :bind),
          do: [:gate, :bind | @teardown],
          else: [:gate | @teardown]

      assert seen == @fetched ++ @publish ++ tail, inspect(over)
    end
  end

  test "pre-bind: an improper G3 code list is classified without raising: close, then internal" do
    gate = {:seq, [:ok, :ok, {:refuse, [:diagnostics_refused | :apps_mismatch]}]}

    internal = [
      {:stdout, %{event: "error", op: "foreground", reason: "internal"}},
      {:stderr, "internal error"}
    ]

    for close <- [:ok, :error] do
      {got, seen} = refused(%{gate: gate, store_stop: close})
      assert got == {:exit, 1, internal}
      assert seen == @fetched ++ @publish ++ [:gate | @teardown]
    end
  end

  test "a stop or store exit during G3 or the bind step is caught at the final decision" do
    stop = fn -> send(self(), {:stop, :sigterm}) end

    for {over, want} <- [
          {%{gate: gate_at(3, stop)}, :stopped},
          {%{
             bind: fn _material ->
               stop.()
               :ok
             end
           }, :stopped},
          {%{gate: gate_at(3, &exact_down/0)}, :down},
          {%{
             bind: fn _material ->
               exact_down()
               :ok
             end
           }, :down},
          {%{alive: {:seq, [true, false]}}, :dead}
        ] do
      io = io_ref(Map.put(over, :pending_stop, &F.pending_stop/0))
      assert {:opened, ctx} = F.sequence(io)
      assert calls() == @fetched ++ @publish ++ [:gate, :bind]

      case want do
        :stopped ->
          assert F.ready_decision(ctx, io) ==
                   {:exit, 0,
                    [{:stdout, %{event: "stopped", reason: "sigterm", store: "closed"}}]}

          assert calls() == @publish ++ @teardown

        :down ->
          assert {:exit, 1, [{:stdout, %{event: "store_down"}}]} = F.ready_decision(ctx, io)
          assert calls() == [:pending_down, :comp_stop]

        :dead ->
          assert {:exit, 1, [{:stdout, %{event: "store_down"}}]} = F.ready_decision(ctx, io)
          assert calls() == [:pending_down, :alive, :comp_stop]
      end

      refute_received {:stop, _}
      refute_received {:DOWN, _, _, _, _}
    end
  end

  ## composition (step 13): after the fetch, before the lifecycle check and G3 ------------

  # A compose step that reports its spec, then returns result.
  defp compose_reporting(result) do
    me = self()

    fn spec ->
      send(me, {:compose_spec, spec})
      result
    end
  end

  # A comp_stop that reports the composition it was given, then returns result.
  defp comp_stop_reporting(result) do
    me = self()

    fn c ->
      send(me, {:comp_stop_arg, c})
      result
    end
  end

  test "composition: once, after the fetch, with the exact store pid and the step-7 bindings" do
    store = store_pid()
    c = comp()
    io = io(%{store_start: {:ok, store}, compose: compose_reporting({:ok, c})})
    assert {:opened, ctx} = F.sequence(io)
    assert calls() == @full
    assert_received {:compose_spec, spec}
    refute_received {:compose_spec, _}

    # Exactly these keys; the bindings are the very term step 7 returned; no material.
    assert spec == %{
             store: store,
             tenant: "local",
             route: "chat",
             bindings: @bindings,
             auth: :deny_all,
             limits: Box.limits()
           }

    assert spec.bindings === @bindings
    refute leaks?(spec)

    # The ctx keeps the composition as returned; the ready event is unchanged by it.
    assert ctx.comp === c
    assert {:publish, ready} = F.ready_decision(ctx, io)
    assert %{listener: "none", serving: "not_authorized"} = ready
    refute Map.has_key?(ready, :comp)
  end

  ## manifest version (step 7): v2 alone selects a digest and the rehearsal bind step -----

  # A rehearsal bind step that reports its three arguments, then returns result.
  defp rehearsal_reporting(result) do
    me = self()

    fn material, http, connections ->
      send(me, {:rehearsal, material, http, connections})
      result
    end
  end

  test "v2: digest only to the composition; material and HTTP options to the bind step" do
    v1 = io()
    assert {:opened, v1_ctx} = F.sequence(v1)
    assert {:publish, v1_ready} = F.ready_decision(v1_ctx, v1)
    _ = calls()

    c = %{comp() | http: :the_composition_http}
    l = listener()

    bind = rehearsal_reporting({:ok, l})
    io = io(v2(%{compose: compose_reporting({:ok, c}), rehearsal_bind: bind}))
    assert {:opened, ctx} = F.sequence(io)
    # The rehearsal step runs once, directly after G3; the no-bind step never does.
    assert calls() == @v2_full
    assert Enum.take(@v2_full, -2) == [:gate, :rehearsal_bind]
    assert_received {:compose_spec, %{auth: @bearer} = spec}
    refute leaks?(spec)

    assert_received {:rehearsal, m, :the_composition_http, 320}
    assert m === @material
    refute_received {:rehearsal, _, _, _}

    assert ctx |> Map.keys() |> Enum.sort() == [:comp, :listener, :pid, :ready, :ref]
    assert ctx.listener === l
    refute leaks?(ctx)

    # "ready" is v1's but for the listener's facts and what it is for.
    assert {:publish, ready} = F.ready_decision(ctx, io)

    assert ready ==
             Map.merge(v1_ready, %{
               listener: "bound",
               listener_port: 4433,
               serving: "synthetic_rehearsal"
             })

    refute Map.has_key?(v1_ready, :listener_port)
    refute JSON.encode!(ready) =~ "authorized"
    assert :binary.match(:erlang.term_to_binary({ctx, ready}), @digest) == :nomatch
  end

  test "v3: the same order and ready event as v2; both digests only to the composition" do
    v2 = io(v2(%{}))
    assert {:opened, v2_ctx} = F.sequence(v2)
    _ = calls()

    boot = {:ok, @summary, @material, @bindings, @bearer_v3}
    io = io(v2(%{boot: boot, compose: compose_reporting({:ok, comp()})}))
    assert {:opened, ctx} = F.sequence(io)
    assert calls() == @v2_full
    assert_received {:compose_spec, %{auth: @bearer_v3}}
    assert ctx.ready == v2_ctx.ready

    shown = :erlang.term_to_binary(ctx)
    for d <- [@digest, @operator_digest], do: assert(:binary.match(shown, d) == :nomatch)

    # The network check is v3's too.
    refusal = {:refuse, [:network_not_loopback]}
    assert {{:exit, 6, _}, seen} = refused(v2(%{boot: boot, loopback_only: refusal}))
    refute :store_start in seen
  end

  test "v3: a choice with equal, short or non-binary digests is internal, before the store" do
    for {c, o} <- [
          {@digest, @digest},
          {@digest, "short"},
          {"short", @operator_digest},
          {@digest, nil}
        ] do
      boot = {:ok, @summary, @material, @bindings, {:bearer_sha256, c, o}}
      assert {{:exit, 1, @internal}, seen} = refused(v2(%{boot: boot}))
      refute :store_start in seen
    end
  end

  test "v2: anything but a bound listener tears down, internal; never ready" do
    results = [:ok, :error, nil, {:ok, :bound}, {:ok, @material}, {:error, @material}]

    for r <- results, close <- [:ok, :error] do
      {got, seen} = refused(v2(%{rehearsal_bind: r, store_stop: close}))
      assert got == {:exit, 1, @internal}, inspect({r, close})
      assert seen == @v2_full ++ @teardown
      refute leaks?(got)
    end
  end

  test "v2: a network that is not loopback-only is exit 6 before the store, nothing bound" do
    refusal = {:refuse, [:network_not_loopback]}
    {got, seen} = refused(v2(%{loopback_only: refusal}))

    assert got ==
             {:exit, 6,
              [
                {:stdout,
                 %{
                   event: "error",
                   op: "runtime",
                   reason: "network_not_loopback",
                   codes: ["network_not_loopback"]
                 }},
                {:stderr, "runtime refused: network_not_loopback"}
              ]}

    assert seen == Enum.take(@v2_full, 8)
    refute :store_start in seen

    # Any other result than :ok does not continue either.
    for other <- [:never, nil, true, {:refuse, []}] do
      assert {{:exit, 1, @internal}, seen} = refused(v2(%{loopback_only: other}))
      assert seen == Enum.take(@v2_full, 8)
    end
  end

  test "v2: no refusal, stop or loss before the bind step reaches it" do
    cases = [
      %{pending_stop: {:seq, [:sigterm]}},
      %{lock: {:seq, [{:ok, @lock}, :error]}},
      %{gate: {:seq, [:ok, {:refuse, [:diagnostics_refused]}]}},
      %{store_start: {:error, :not_provisioned}},
      %{store_fetch: :not_found},
      %{compose: :error},
      %{pending_down: {:seq, [true]}},
      %{alive: {:seq, [false]}},
      %{comp_lost: {:seq, [true]}},
      %{pending_stop: {:seq, [nil, nil, :sigterm]}},
      %{gate: {:seq, [:ok, :ok, {:refuse, [:diagnostics_refused]}]}},
      %{gate: {:seq, [:ok, :ok, :maybe]}}
    ]

    for over <- cases do
      {got, seen} = refused(v2(over))
      assert {:exit, _, out} = got, inspect(over)
      refute :rehearsal_bind in seen, inspect(over)
      refute :bind in seen, inspect(over)
      refute leaks?(out)
    end
  end

  # /proc/net/dev as the kernel prints it, for these interface names.
  defp net_dev(names) do
    "Inter-|   Receive                            |  Transmit\n" <>
      " face |bytes    packets errs drop fifo frame|bytes    packets errs drop fifo colls\n" <>
      Enum.map_join(names, &(String.pad_leading(&1, 6) <> ":       0       0    0    0\n"))
  end

  defp loopback_only(flags),
    do: F.loopback_only({:ok, net_dev(Map.keys(flags))}, &{:ok, Map.fetch!(flags, &1)})

  test "loopback_only: lo up and nothing else up; anything else or unreadable is refused" do
    refusal = {:refuse, [:network_not_loopback]}

    assert loopback_only(%{"lo" => "0x9\n"}) == :ok
    # Down fallback tunnel devices, as some kernels add to every new namespace.
    assert loopback_only(%{"lo" => "0x9\n", "tunl0" => "0x80\n", "sit0" => "0x80\n"}) == :ok

    for flags <- [
          %{},
          %{"lo" => "0x8\n"},
          %{"lo" => "0x1\n"},
          # A bridged or host-network container.
          %{"lo" => "0x9\n", "eth0" => "0x1003\n"},
          %{"lo" => "0x9\n", "lo2" => "0x9\n"},
          %{"eth0" => "0x1003\n"},
          %{"lo" => "0x9"},
          %{"lo" => "9\n"},
          %{"lo" => "0x\n"},
          %{"lo" => "0x-9\n"},
          %{"lo" => "0x9\n", "tunl0" => ""}
        ] do
      assert loopback_only(flags) == refusal, inspect(flags)
    end

    lo = {:ok, net_dev(["lo"])}
    assert F.loopback_only(lo, fn "lo" -> {:error, :enoent} end) == refusal
    assert F.loopback_only({:error, :enoent}, fn _ -> {:ok, "0x9\n"} end) == refusal
    assert F.loopback_only({:ok, ""}, fn _ -> {:ok, "0x9\n"} end) == refusal
    assert :network_not_loopback in F.runtime_codes()
  end

  test "loopback_only: names are exact bytes; only the kernel's ASCII padding is removed" do
    refusal = {:refuse, [:network_not_loopback]}
    # The kernel allows these bytes in a name; Unicode calls the first character a space.
    odd = <<0x2003::utf8>> <> "lo"

    # Neither stands in for `lo` nor hides behind it, in either order.
    assert loopback_only(%{odd => "0x9\n"}) == refusal
    flags = %{"lo" => "0x9\n", odd => "0x1003\n"}

    for names <- [["lo", odd], [odd, "lo"]] do
      assert F.loopback_only({:ok, net_dev(names)}, &{:ok, Map.fetch!(flags, &1)}) == refusal
    end

    # Down, it is any other down interface, looked up under its exact name. A byte that is
    # not UTF-8 is kept too.
    for name <- [odd, "lo" <> <<0x2003::utf8>>, "x" <> <<0xFF>>] do
      dev = "h\nh\n    lo: 0\n" <> name <> ": 0\n"
      flags = %{"lo" => "0x9\n", name => "0x80\n"}
      assert F.loopback_only({:ok, dev}, &{:ok, Map.fetch!(flags, &1)}) == :ok
    end

    # A repeated name, a row without ":", an empty name or a cut-off last row.
    for rows <- ["lo: 0\nlo: 0\n", "lo: 0\neth0\n", "lo: 0\n  : 0\n", "lo: 0\n\n", "lo: 0"] do
      assert F.loopback_only({:ok, "h\nh\n" <> rows}, fn _ -> {:ok, "0x9\n"} end) == refusal
    end
  end

  ## admission (v2): requests are served only between the "ready" write and the stop -----

  # The status of one request through the listener's plug: 503 if it is not admitted. The
  # options are none of Telelem.Serve.HTTP's, which answers with the fixed 500 if reached.
  defp request(cell) do
    conn = Plug.Test.conn(:post, "/v1/chat/completions", "")
    Admission.call(conn, {cell, :not_http_options}).status
  end

  test "admission: closed until opened, ended for good; HTTP is reached only while open" do
    cell = Admission.new()
    assert request(cell) == 503
    assert Admission.open(cell) == :ok
    assert request(cell) == 500
    Admission.close(cell)
    assert request(cell) == 503
    assert Admission.open(cell) == :error
    assert request(cell) == 503

    # A stop that comes first wins.
    cell = Admission.new()
    Admission.close(cell)
    assert Admission.open(cell) == :error
    assert request(cell) == 503
  end

  test "SIGTERM ends the admission before it requests the stop" do
    cell = Admission.new()
    :ok = Admission.open(cell)
    state = {self(), cell}
    assert Signals.init({state, :old}) == {:ok, state}
    assert request(cell) == 500
    assert Signals.handle_event(:sigterm, state) == {:ok, state}
    assert request(cell) == 503
    assert_received {:stop, :sigterm}

    # The order: sending to an unregistered name raises, and the admission had ended.
    cell = Admission.new()
    :ok = Admission.open(cell)
    nobody = :telelem_no_such_runner
    assert_raise ArgumentError, fn -> Signals.handle_event(:sigterm, {nobody, cell}) end
    assert request(cell) == 503
  end

  test "publish: v2 checks everything again after the written ready, then opens; v1 neither" do
    {ctx, io} = opened(v2(%{}))
    assert F.publish(ctx, io) == :published
    assert calls() == @publish ++ [:write | @publish] ++ [:open_serving]

    {ctx, io} = opened(%{})
    assert F.publish(ctx, io) == :published
    assert calls() == @publish ++ [:write]
  end

  test "publish: a ready that was not written tears down, internal, with nothing opened" do
    for failed <- [:error, nil] do
      {ctx, io} = opened_with_listener(%{write: failed})
      assert F.publish(ctx, io) == {:exit, 1, @internal}
      assert calls() == @publish ++ [:write | @v2_teardown]
    end
  end

  # A "ready" write during which `event` happens, as it can while the pipe is full.
  defp write_during(event) do
    fn [{:stdout, %{event: "ready"}}] ->
      event.()
      :ok
    end
  end

  test "publish: a SIGTERM during the ready write is a stop; the admission never opens" do
    cell = Admission.new()
    me = self()
    sigterm = fn -> {:ok, _} = Signals.handle_event(:sigterm, {me, cell}) end

    {ctx, io} =
      opened_with_listener(%{
        pending_stop: &F.pending_stop/0,
        write: write_during(sigterm),
        open_serving: fn -> Admission.open(cell) end
      })

    assert {:exit, 0, [{:stdout, %{event: "stopped", store: "closed"}}]} = F.publish(ctx, io)
    assert calls() == @publish ++ [:write | @publish] ++ @v2_teardown
    assert request(cell) == 503
  end

  test "publish: a SIGTERM after the second check still keeps the admission closed" do
    cell = Admission.new()
    me = self()

    # The mailbox is read first, then the signal arrives: this check cannot see the stop.
    pending_stop = fn ->
      seen = F.pending_stop()
      if Process.delete(:written), do: Signals.handle_event(:sigterm, {me, cell})
      seen
    end

    {ctx, io} =
      opened_with_listener(%{
        pending_stop: pending_stop,
        write: write_during(fn -> Process.put(:written, true) end),
        open_serving: fn -> Admission.open(cell) end
      })

    assert F.publish(ctx, io) == :published
    assert calls() == @publish ++ [:write | @publish] ++ [:open_serving]
    assert request(cell) == 503
    assert {:exit, 0, [{:stdout, %{event: "stopped", store: "closed"}}]} = F.await(ctx, io)
  end

  test "publish: a loss during the ready write is caught before the admission opens" do
    # The store: alive at the pre-bind and the final check, dead at the one after the write.
    {ctx, io} = opened_with_listener(%{alive: {:seq, [true, true, false]}})
    assert {:exit, 1, [{:stdout, %{event: "store_down"}}]} = F.publish(ctx, io)

    assert calls() == @publish ++ [:write, :pending_down, :alive, :close_serving, :comp_stop]

    # A component, likewise.
    {ctx, io} = opened_with_listener(%{comp_lost: {:seq, [false, false, true]}})
    assert F.publish(ctx, io) == {:exit, 1, @internal}

    assert calls() == @publish ++ [:write, :pending_down, :alive, :comp_lost] ++ @v2_teardown

    # The process that owns the socket, killed during the write; its supervisor lives on.
    {ctx, io} = opened_with_listener()
    %{server: server, socket_owner: owner} = ctx.listener

    write =
      write_during(fn ->
        ref = Process.monitor(owner)
        Process.exit(owner, :kill)
        assert_receive {:DOWN, ^ref, :process, ^owner, :killed}
        assert Process.alive?(server)
      end)

    assert F.publish(ctx, %{io | write: write}) == {:exit, 1, @internal}
    assert calls() == @publish ++ [:pending_down, :alive, :comp_lost] ++ @v2_teardown
  end

  test "publish: a stop during the bind suppresses ready and never opens the admission" do
    {ctx, io} = opened_with_listener(%{pending_stop: &F.pending_stop/0})
    send(self(), {:stop, :sigterm})
    assert {:exit, 0, [{:stdout, %{event: "stopped", store: "closed"}}]} = F.publish(ctx, io)
    assert calls() == @publish ++ @v2_teardown
  end

  test "auth: no choice, or an unknown or malformed one, is internal before the store" do
    ok = {:ok, @summary, @material, @bindings}

    for auth <- [
          :allow_all,
          nil,
          @digest,
          {:bearer_sha256, binary_part(@digest, 0, 31)},
          {:bearer_sha256, @digest <> "x"},
          {:bearer_sha256, Base.encode16(@digest, case: :lower)},
          {:bearer_sha256, nil},
          {:bearer, @digest}
        ] do
      {got, seen} = refused(%{boot: Tuple.insert_at(ok, 4, auth)})
      assert got == {:exit, 1, @internal}, inspect(auth)
      assert seen == upto(7)
    end

    assert {{:exit, 1, @internal}, seen} = refused(%{boot: ok})
    assert seen == upto(7)
  end

  test "auth: a digest that the composition refuses closes the store, then internal" do
    {got, seen} = refused(v2(%{compose: :error}))
    assert got == {:exit, 1, @internal}
    # @fetched and the network check.
    assert seen == Enum.take(@v2_full, 18) ++ [:store_stop]
  end

  # Static: real_io/4 runs only in the artifact VM.
  test "production wiring: v1 is the constant no_bind; v2 is one listener under the same gate" do
    src = File.read!(Path.expand("../../scripts/route-store/foreground.ex", __DIR__))
    head = "  defp real_io(args, events, write, admission) do\n"
    [_, rest] = String.split(src, head)
    [real_io, _] = String.split(rest, "\n  end\n", parts: 2)

    assert real_io =~ "\n      bind: &no_bind/1,\n"
    assert src =~ "\n  defp no_bind(_material), do: :ok\n"

    # One gate function: G1, G2, G3 (io.gate) and the check in the listen callback.
    assert real_io =~ "\n    gate = fn -> RuntimeGate.run(rel) end\n"
    assert real_io =~ "\n      gate: gate,\n"

    assert real_io =~ "\n      rehearsal_bind: &rehearsal_bind(&1, &2, &3, admission, gate),\n"
    # The operator's number of streams, if there is one, goes there and nowhere else.
    assert real_io =~ "\n      limits: fn -> limits_of_this_box(opts.max_streams) end,\n"

    assert real_io =~ "\n      open_serving: fn -> Admission.open(admission) end,\n"
    assert real_io =~ "\n      close_serving: fn -> Admission.close(admission) end,\n"

    assert real_io =~
             "loopback_only: fn -> loopback_only(File.read(@net_dev), &interface_flags/1) end,"

    assert src =~ ~s|@net_dev "/proc/self/net/dev"|
    assert src =~ ~s|@net_class "/sys/class/net"|

    # The code (not the comments) runs the gate and starts a listener in one place each.
    code = Regex.replace(~r/^\s*#.*\n/m, src, "")
    assert length(String.split(code, "RuntimeGate.run(")) == 2
    assert length(String.split(code, "Listener.start(")) == 2
    assert code =~ "Listener.start(material, plug, @rehearsal_port, connections, gate)"
    assert code =~ "plug = {&Admission.call/2, {admission, http}}"
    # One cell for the plug, the runner and the signal handler.
    assert length(String.split(code, "Admission.new()")) == 2
    assert code =~ "install_signals(self(), admission)"
  end

  test "composition: a failed start closes the store, then internal; no G3, no bind" do
    for result <- [:error, {:ok, :not_a_composition}, {:error, @material}, nil],
        close <- [:ok, :error] do
      {got, seen} = refused(%{compose: result, store_stop: close})
      assert got == {:exit, 1, @internal}, inspect({result, close})
      # The composition stopped whatever it started itself: no comp_stop here.
      assert seen == @fetched ++ [:store_stop], inspect(result)
      assert Enum.count(seen, &(&1 == :gate)) == 2
      refute :bind in seen
      refute leaks?(got)
    end
  end

  test "composition: a fetch failure never composes" do
    {_got, seen} = refused(%{store_fetch: :not_found})
    refute :compose in seen
  end

  test "pre-bind: a lost component tears down (composition, then store), internal, no G3" do
    for comp_close <- [:ok, :error], close <- [:ok, :error] do
      {got, seen} =
        refused(%{comp_lost: {:seq, [true]}, comp_stop: comp_close, store_stop: close})

      assert got == {:exit, 1, @internal}
      assert seen == @fetched ++ [:pending_down, :alive, :comp_lost] ++ @teardown
      refute :bind in seen
      assert Enum.count(seen, &(&1 == :gate)) == 2
      # Nothing is started again: no second composition, no second store.
      assert Enum.count(seen, &(&1 == :compose)) == 1
      assert Enum.count(seen, &(&1 == :store_start)) == 1
    end
  end

  test "final decision: a component lost during G3 or bind is caught; no ready" do
    {ctx, io} = opened(%{comp_lost: {:seq, [false, true]}})
    assert F.ready_decision(ctx, io) == {:exit, 1, @internal}
    assert calls() == [:pending_down, :alive, :comp_lost] ++ @teardown
  end

  test "every composition stop is given exactly the started composition, once" do
    c = comp()

    for over <- [
          %{pending_stop: {:seq, [nil, nil, :sigterm]}},
          %{comp_lost: {:seq, [true]}},
          %{gate: {:seq, [:ok, :ok, {:refuse, [:diagnostics_refused]}]}},
          %{bind: :error},
          %{pending_down: {:seq, [true]}}
        ],
        r <- [:ok, :error] do
      {_got, seen} =
        refused(Map.merge(over, %{compose: {:ok, c}, comp_stop: comp_stop_reporting(r)}))

      assert_received {:comp_stop_arg, got_c}
      assert got_c === c
      refute_received {:comp_stop_arg, _}
      assert Enum.count(seen, &(&1 == :comp_stop)) == 1, inspect(over)
    end
  end

  ## after "ready": await/2, the foreground loop's one decision ---------------------------

  # An opened ctx whose composition monitors a real, spawned pid.
  defp opened_with_component(over) do
    pid = store_pid()
    mref = Process.monitor(pid)
    {ctx, io} = opened(Map.put(over, :compose, {:ok, comp(%{mref => pid})}))
    {:publish, _} = F.ready_decision(ctx, io)
    _ = calls()
    {ctx, io, pid, mref}
  end

  test "await: a stop tears down (composition, then store), stopped only if both :ok" do
    for {comp_close, close, want} <- [
          {:ok, :ok, :stopped},
          {:error, :ok, :internal},
          {:ok, :error, :internal},
          {:timeout, :timeout, :internal}
        ] do
      {ctx, io, _pid, _mref} = opened_with_component(%{comp_stop: comp_close, store_stop: close})
      send(self(), {:stop, :sigterm})
      got = F.await(ctx, io)
      assert calls() == @teardown

      case want do
        :stopped ->
          assert got ==
                   {:exit, 0,
                    [{:stdout, %{event: "stopped", reason: "sigterm", store: "closed"}}]}

        :internal ->
          assert got == {:exit, 1, @internal}
      end
    end
  end

  test "await: the store's own DOWN stops the composition, then store_down (no close)" do
    for comp_close <- [:ok, :error] do
      {ctx, io, _pid, _mref} = opened_with_component(%{comp_stop: comp_close})
      send(self(), {:DOWN, ctx.ref, :process, ctx.pid, :killed})
      assert F.await(ctx, io) == {:exit, 1, [{:stdout, %{event: "store_down", reason: "exited"}}]}
      assert calls() == [:comp_stop]
    end
  end

  test "await: an exact component DOWN tears down, internal; nothing is restarted" do
    for comp_close <- [:ok, :error], close <- [:ok, :error] do
      {ctx, io, pid, mref} = opened_with_component(%{comp_stop: comp_close, store_stop: close})
      Process.exit(pid, :kill)
      assert F.await(ctx, io) == {:exit, 1, @internal}
      assert calls() == @teardown
      refute_received {:DOWN, ^mref, _, _, _}
    end
  end

  test "await: foreign DOWNs (other ref, or this ref with another pid) are never acted on" do
    {ctx, io, pid, mref} = opened_with_component(%{})
    stranger = spawn(fn -> :ok end)
    other = make_ref()
    send(self(), {:DOWN, other, :process, pid, :normal})
    send(self(), {:DOWN, mref, :process, stranger, :normal})
    send(self(), {:DOWN, other, :process, ctx.pid, :normal})
    send(self(), :unrelated)
    send(self(), {:stop, :sigterm})

    assert {:exit, 0, [{:stdout, %{event: "stopped", store: "closed"}}]} = F.await(ctx, io)
    assert calls() == @teardown
    assert_received {:DOWN, ^other, :process, ^pid, :normal}
    assert_received {:DOWN, ^mref, :process, ^stranger, :normal}
    assert_received {:DOWN, ^other, :process, _, :normal}
    assert_received :unrelated
  end

  ## the listener of a v2 rehearsal -----------------------------------------------------

  # An opened v2 ctx whose bind step returned a handle over plain processes (no socket;
  # the fence here halts nothing, test/telelem/serve/runner_fence_test.exs has the real
  # one). As with Thousand Island, the server is the supervisor of the socket's owner; it
  # stays up without that child. close_serving reports whether the server was still alive
  # when it ran, comp_stop whether the server, the owner and the holder were gone.
  defp opened_with_listener(over \\ %{}) do
    me = self()

    child = %{
      id: :listener,
      start: {Agent, :start_link, [fn -> nil end]},
      restart: :temporary
    }

    {:ok, server} = Supervisor.start_link([child], strategy: :one_for_one)
    Process.unlink(server)
    [{:listener, owner, _, _}] = Supervisor.which_children(server)
    [holder, fence] = for _ <- 1..2, do: elem(Agent.start(fn -> nil end), 1)
    pids = [server, owner, holder, fence]
    on_exit(fn -> Enum.each(pids, &Process.exit(&1, :kill)) end)
    l = listener(pids, Map.new(pids, &{Process.monitor(&1), &1}))

    comp_stop = fn _comp ->
      send(me, {:listener_gone, not Enum.any?([server, owner, holder], &Process.alive?/1)})
      :ok
    end

    close_serving = fn ->
      send(me, {:listener_up, Process.alive?(server)})
      :ok
    end

    base = %{rehearsal_bind: {:ok, l}, comp_stop: comp_stop, close_serving: close_serving}
    {ctx, io} = opened(v2(Map.merge(base, over)))
    assert ctx.listener === l
    {ctx, io}
  end

  test "listener: ready says bound; a stop ends the listener, then composition, then store" do
    {ctx, io} = opened_with_listener()
    assert {:publish, ready} = F.ready_decision(ctx, io)
    assert %{listener: "bound", listener_port: 4433, serving: "synthetic_rehearsal"} = ready
    _ = calls()

    send(self(), {:stop, :sigterm})
    assert {:exit, 0, [{:stdout, %{event: "stopped", store: "closed"}}]} = F.await(ctx, io)
    assert calls() == @v2_teardown
    # The admission ended before the listener's stop, and that before the composition's.
    assert_received {:listener_up, true}
    assert_received {:listener_gone, true}
    # The stop leaves the runner-loss fence to the halt that follows.
    assert Process.alive?(ctx.listener.fence)
  end

  test "listener: the loss of any part, before or after ready, tears down once, internal" do
    # :socket_owner alone: its supervisor is still alive when the decision is made.
    for decide <- [&F.ready_decision/2, &F.await/2],
        part <- [:server, :socket_owner, :holder, :fence] do
      {ctx, io} = opened_with_listener()
      pid = Map.fetch!(ctx.listener, part)
      # The socket's owner ends with its supervisor.
      ends = if part == :server, do: [pid, ctx.listener.socket_owner], else: [pid]
      refs = for p <- ends, do: {Process.monitor(p), p}
      # The kill goes to pid only, so it can overtake the monitor request still on its way
      # to the owner, whose :DOWN then says :noproc. A reply proves the request arrived.
      for p <- ends, do: :sys.get_state(p)
      Process.exit(pid, :kill)
      for {ref, p} <- refs, do: assert_receive({:DOWN, ^ref, :process, ^p, :killed})
      if part == :socket_owner, do: assert(Process.alive?(ctx.listener.server))
      _ = calls()

      assert decide.(ctx, io) == {:exit, 1, @internal}
      assert Enum.take(calls(), -3) == @v2_teardown
      assert_received {:listener_gone, true}
    end
  end

  test "listener: a failed listener stop never reports stopped" do
    {ctx, io} = opened_with_listener()
    # Dead before the stop reaches it; without its monitor, only the stop can tell.
    holder = ctx.listener.holder
    ref = Process.monitor(holder)
    Process.exit(holder, :kill)
    assert_receive {:DOWN, ^ref, :process, ^holder, :killed}
    ctx = %{ctx | listener: %{ctx.listener | monitors: %{}}}
    _ = calls()
    send(self(), {:stop, :sigterm})
    assert F.await(ctx, io) == {:exit, 1, @internal}
    assert calls() == @v2_teardown
  end

  test "listener: a lost store stops the listener, then the composition; no close" do
    {ctx, io} = opened_with_listener()
    _ = calls()
    send(self(), {:DOWN, ctx.ref, :process, ctx.pid, :killed})
    assert F.await(ctx, io) == {:exit, 1, [{:stdout, %{event: "store_down", reason: "exited"}}]}
    assert calls() == [:close_serving, :comp_stop]
    assert_received {:listener_gone, true}
  end

  ## material handoff (step 7 -> bind step 13c only; v2's is tested above) ---------------

  # A bind step that reports the term it was given, then returns result.
  defp bind_reporting(result) do
    me = self()

    fn m ->
      send(me, {:bind_material, m})
      result
    end
  end

  defp leaks?(term), do: inspect(term, limit: :infinity, printable_limit: :infinity) =~ @marker

  test "material: given once to the bind step after G3 :ok; not in ctx, ready or output" do
    io = io(%{bind: bind_reporting(:ok)})
    assert {:opened, ctx} = F.sequence(io)
    assert calls() == @full
    assert_received {:bind_material, m}
    assert m === @material
    refute_received {:bind_material, _}

    assert ctx |> Map.keys() |> Enum.sort() == [:comp, :pid, :ready, :ref]
    refute leaks?(ctx)
    assert {:publish, ready} = F.ready_decision(ctx, io)
    refute leaks?(ready)
    refute JSON.encode!(ready) =~ @marker
    # The ready shape is unchanged: the same keys, boot is the summary.
    assert ready.boot == @summary

    assert ready |> Map.keys() |> Enum.sort() ==
             ~w(artifact_sha256 boot commit event limits listener mode os_pid record runtime serving tenant_id)a
  end

  test "material: a summary-only or malformed boot result is internal, before the store" do
    for boot <- [
          {:ok, @summary},
          {:ok, @material},
          {:ok, @summary, @material},
          {:ok, @summary, @material, :x},
          {:ok, @summary, @material, Map.from_struct(@bindings), :deny_all},
          {:ok, @summary, @material, @bindings, :x},
          {:ok, @summary, @material, @bindings, :deny_all, :x}
        ] do
      {got, seen} = refused(%{boot: boot, bind: bind_reporting(:ok)})
      assert got == {:exit, 1, @internal}, inspect(boot)
      assert seen == upto(7)
      refute_received {:bind_material, _}
    end
  end

  test "material: never passed on a refusal or skip before the bind step" do
    cases = [
      %{boot: {:error, :downstream_key_mismatch}},
      %{boot: {:error, :stderr_unexpected}},
      %{pending_stop: {:seq, [:sigterm]}},
      %{lock: {:seq, [{:ok, @lock}, :error]}},
      %{gate: {:seq, [:ok, {:refuse, [:diagnostics_refused]}]}},
      %{pending_stop: {:seq, [nil, :sigterm]}},
      %{store_start: {:error, :not_provisioned}},
      %{store_fetch: :not_found},
      %{pending_down: {:seq, [true]}},
      %{alive: {:seq, [false]}},
      %{pending_stop: {:seq, [nil, nil, :sigterm]}},
      %{gate: {:seq, [:ok, :ok, {:refuse, [:diagnostics_refused]}]}},
      %{gate: {:seq, [:ok, :ok, {:refuse, []}]}},
      %{gate: {:seq, [:ok, :ok, {:ok, :x}]}},
      %{compose: :error},
      %{comp_lost: {:seq, [true]}}
    ]

    for over <- cases, close <- [:ok, :error] do
      {got, seen} = refused(Map.merge(over, %{bind: bind_reporting(:ok), store_stop: close}))
      assert {:exit, _, out} = got, inspect(over)
      refute :bind in seen, inspect(over)
      refute_received {:bind_material, _}
      refute leaks?(out), inspect(over)
    end
  end

  test "material: a secret-bearing bind result closes, then fixed internal output only" do
    results = [
      @material,
      {:error, @material},
      {:ok, @material},
      {:error, {:tls_alert, elem(@material.key, 1)}},
      [@material.key],
      elem(@material.key, 1)
    ]

    for r <- results, close <- [:ok, :error] do
      {got, seen} = refused(%{bind: bind_reporting(r), store_stop: close})
      assert got == {:exit, 1, @internal}
      assert seen == @fetched ++ @publish ++ [:gate, :bind | @teardown]
      assert_received {:bind_material, m}
      assert m === @material
      refute leaks?(got)
    end
  end

  ## every close targets exactly the opened, monitored pid ------------------------------

  # A store pid other than the test process (so the close's argument is not the caller
  # by accident) and a close that reports the pid it was given, then returns result.
  defp store_pid do
    pid = spawn(fn -> receive do: (:never -> :ok) end)
    on_exit(fn -> Process.exit(pid, :kill) end)
    pid
  end

  defp stop_reporting(result) do
    me = self()

    fn pid ->
      send(me, {:stop_pid, pid})
      result
    end
  end

  test "every close is given exactly the pid FileStore.start/1 returned, once" do
    refusal = [:diagnostics_refused]

    closes = [
      {%{store_fetch: :not_found}, 3},
      {%{pending_stop: {:seq, [nil, nil, :sigterm]}}, 0},
      {%{gate: {:seq, [:ok, :ok, {:refuse, refusal}]}}, 6},
      {%{gate: {:seq, [:ok, :ok, :maybe]}}, 1},
      {%{bind: :error}, 1},
      {%{compose: :error}, 1},
      {%{comp_lost: {:seq, [true]}}, 1}
    ]

    for {over, status} <- closes, close <- [:ok, :error, :timeout] do
      store = store_pid()

      {got, seen} =
        refused(Map.merge(over, %{store_start: {:ok, store}, store_stop: stop_reporting(close)}))

      # The decision the close was made for survives only an :ok close.
      want = if close == :ok, do: status, else: 1
      assert {:exit, ^want, out} = got, inspect({over, close})
      assert_received {:stop_pid, ^store}
      refute_received {:stop_pid, _}
      assert Enum.count(seen, &(&1 == :store_stop)) == 1
      refute Enum.any?(out, &match?({:stdout, %{event: "ready"}}, &1))
      if close != :ok, do: assert(out == @internal, inspect({over, close}))
    end

    # The final decision (step 14c), with a real queued stop.
    for close <- [:ok, :error, :timeout] do
      store = store_pid()

      {ctx, io} =
        opened(%{
          store_start: {:ok, store},
          pending_stop: &F.pending_stop/0,
          store_stop: stop_reporting(close)
        })

      assert ctx.pid == store
      send(self(), {:stop, :sigterm})
      got = F.ready_decision(ctx, io)
      assert_received {:stop_pid, ^store}
      refute_received {:stop_pid, _}

      if close == :ok,
        do: assert({:exit, 0, [{:stdout, %{event: "stopped", store: "closed"}}]} = got),
        else: assert(got == {:exit, 1, @internal})
    end
  end

  test "the longest stop, the last event included, stays under the 10 s that docker gives it" do
    # The listener and its holder, the composition with its two optional parts, the store.
    listener = 1_000 + 250
    composition = 3 * Composition.stop_timeout_ms() + 2 * 250
    all = listener + composition + F.store_stop_timeout_ms() + F.last_event_ms()
    assert all == 9_950
  end

  test "store_stop/1: a fixed 5000 ms bound; a non-pid or a dead pid is :error" do
    assert F.store_stop_timeout_ms() == 5_000
    assert F.store_stop(:telelem_route_store) == :error
    assert F.store_stop(nil) == :error

    {dead, ref} = spawn_monitor(fn -> :ok end)
    assert_receive {:DOWN, ^ref, :process, ^dead, :normal}
    assert F.store_stop(dead) == :error
    # The failed stop leaves nothing behind in the caller's mailbox.
    refute_received _
  end

  test "parse_args: exactly five atoms with closed formats, and a sixth only as a number of streams" do
    good = [:local, :chat, String.to_atom(@b), String.to_atom(@a), String.to_atom(@c)]
    assert F.parse_args(good) == {:ok, @opts}

    for {n, atom} <- [{1, :"1"}, {40, :"40"}, {99_999, :"99999"}],
        do: assert(F.parse_args(good ++ [atom]) == {:ok, %{@opts | max_streams: n}})

    for bad <- [:"0", :"01", :"-1", :"+1", :"1.0", :"100000", :"1\n", :"", "1", 1, nil],
        do: assert(F.parse_args(good ++ [bad]) == :error, inspect(bad))

    for bad <- [
          [],
          Enum.take(good, 4),
          good ++ [:x],
          good ++ [:"1", :"1"],
          List.replace_at(good, 0, :"bad id"),
          List.replace_at(good, 1, String.to_atom(String.duplicate("r", 65))),
          List.replace_at(good, 2, String.to_atom(String.duplicate("B", 64))),
          List.replace_at(good, 3, String.to_atom(String.duplicate("a", 63))),
          List.replace_at(good, 4, String.to_atom(String.duplicate("c", 41))),
          List.replace_at(good, 0, "local"),
          :not_a_list
        ] do
      assert F.parse_args(bad) == :error, inspect(bad)
    end
  end

  test "expected_argv: erl's observed prefix, the artifact boot and the -s arguments" do
    vm = %{schedulers: 2, processes: 32_768}
    argv = F.expected_argv(@opts, vm)
    bin = "/usr/local/lib/erlang/erts-16.4.0.7/bin"

    assert Enum.take(argv, 12) ==
             ["#{bin}/beam.smp"] ++
               ~w(-sbwt none -sbwtdcpu none -sbwtdio none -S 2 -P 32768) ++ ["--"]

    # The two numbers are what the VM has, not what its argv says.
    assert F.vm_sizes(&%{schedulers: 2, process_limit: 32_768}[&1]) == vm

    assert F.vm_sizes(&:erlang.system_info/1) == %{
             schedulers: :erlang.system_info(:schedulers),
             processes: :erlang.system_info(:process_limit)
           }

    assert Enum.take(argv, -2) == ["--", ""]

    # With an operator's number of streams: the same, and that directly after the commit.
    assert F.expected_argv(%{@opts | max_streams: 40}, vm) == List.insert_at(argv, -3, "40")

    tail = Enum.drop(argv, 22) |> Enum.drop(-2)

    assert tail == [
             "-mode",
             "embedded",
             "-boot_var",
             "TELELEM",
             "/opt/artifact/rt",
             "-noshell",
             "-noinput",
             "-boot",
             "/opt/artifact/rt/releases/0.1.0/telelem",
             "-config",
             "/opt/artifact/rt/releases/0.1.0/sys.config",
             "-s",
             "Elixir.RouteStore.Foreground",
             "main",
             "local",
             "chat",
             @b,
             @a,
             @c
           ]

    assert Enum.slice(argv, 12..21) ==
             [
               "-root",
               "/usr/local/lib/erlang",
               "-bindir",
               bin,
               "-progname",
               "erl",
               "--",
               "-home",
               "/nonexistent",
               "--"
             ]
  end

  test "rel_apps: only the telelem 0.1.0 release with {name, vsn} entries" do
    apps = [{:kernel, ~c"10.6.3.4"}, {:telelem_runtime, ~c"0.1.0"}]

    assert F.rel_apps({:ok, [{:release, {~c"telelem", ~c"0.1.0"}, {:erts, ~c"16.4.0.7"}, apps}]}) ==
             apps

    for bad <- [
          {:error, :enoent},
          {:ok, []},
          {:ok, [{:release, {~c"other", ~c"0.1.0"}, {:erts, ~c"1"}, apps}]},
          {:ok,
           [{:release, {~c"telelem", ~c"0.1.0"}, {:erts, ~c"1"}, [{:kernel, ~c"1", :load}]}]},
          {:ok, [{:release, {~c"telelem", ~c"0.1.0"}, {:erts, ~c"1"}, apps}, :extra]}
        ] do
      assert F.rel_apps(bad) == :invalid
    end
  end

  test "manifest_entries: closed sha256sum lines, PROVENANCE and rt/ paths only" do
    h = String.duplicate("f", 64)
    good = "#{h}  PROVENANCE\n#{h}  rt/lib/a-1/ebin/a.beam\n"
    assert F.manifest_entries(good) == %{"PROVENANCE" => h, "rt/lib/a-1/ebin/a.beam" => h}

    for bad <- [
          "",
          String.trim_trailing(good),
          good <> "\n",
          good <> "#{h}  rt/x\n#{h}  rt/x\n",
          "#{h} PROVENANCE\n",
          "#{h}  other\n",
          "#{h}  rt/../x\n",
          "#{h}  rt//x\n",
          "\\#{h}  rt/a\\nb\n",
          "#{String.upcase(h)}  PROVENANCE\n",
          :nope
        ] do
      assert F.manifest_entries(bad) == :invalid, inspect(bad)
    end
  end
end
