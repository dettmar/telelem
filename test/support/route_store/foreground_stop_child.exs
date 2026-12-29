# Test-only child script for test/route_store/foreground_stop_test.exs. Not a launcher
# and not the artifact entry. The test runs it as a separate OS process:
#
#   timeout -s KILL 60 elixir -pa <telelem test ebin> foreground_stop_child.exs TMP
#
# This is a plain, non-distributed Elixir VM. It loads the commit's
# scripts/route-store/{store_lock,boot_check,foreground}.ex, as the ordinary tests do,
# and then, in this order:
#
#   1. checks that it is listener-free: not distributed, no `socket` sockets, no
#      inet driver ports (`isolated ok`);
#   2. healthy: provisions a real Telelem.Ops.FileStore under TMP/healthy and opens it
#      through RouteStore.Foreground.sequence/1. Every io function except the store's
#      and the composition's own is a constant pass; boot returns real Sandbox Bindings
#      (Bootstrap.from_map/2, inline fixture CA). The store's own are FileStore.start/1
#      and fetch/3, Process.monitor/1 and the entry's own mailbox helpers, and the
#      production close, RouteStore.Foreground.store_stop/1. The composition's are the
#      production RouteStore.Foreground.Composition.start/1, stop/1 and lost?/1 (a real
#      spool-free Instance, receipts store, Tree, Primary config and inert HTTP options
#      over that exact store). With the store open and composed, the VM must still be
#      listener-free and no file may appear outside the store (`composed isolated ok`).
#      It then queues {:stop, :sigterm} and takes the final decision. That decision must
#      be exactly stopped/sigterm/closed (exit 0) within the fixed timeout, every
#      composition pid dead. The monitored pid's DOWN must have reason :normal, and the
#      same directory must reopen in this VM, so terminate/2 released the in-VM guard
#      (`healthy closed ok`);
#   3. held: the same open under TMP/held, with the store's existing `:barrier` hook.
#      A separate process starts a compare-and-write, and the store holds it at
#      `:cas_synced` until it is sent `:go`. With the store held there, the same
#      queued stop and final decision must give exactly the fixed internal output
#      (exit 1), no "stopped", after no less than the fixed timeout. The store must
#      still be alive (nothing killed it) with no DOWN, the main file unchanged, the
#      staged temp present and nothing left in this process's mailbox
#      (`held timeout internal ok`);
#   4. the limit of a timeout: released after that, the held write still lands
#      (rev 2 on disk), and only then does the store end with :normal (the stop
#      request was still queued in it). The writer's own call has the default 5 s
#      timeout and may have given up first; either its {:ok, rev 2} or that call
#      timeout is accepted. So a timed-out close proves neither quiescence nor
#      rollback (`held late write ok`). In the artifact the VM halts with exit 1
#      right after the internal output instead.
#   5. loss: the same open and composition under TMP/loss, published ("ready"
#      decision), then the authority is killed as often as its instance restarts it.
#      Each time a successor must come up, and after the last the composition is still
#      live by a second final decision (`authority successor ok`). Then the last
#      successor is killed. RouteStore.Foreground.await/2
#      (the loop's decision) must give exactly the fixed internal output (exit 1); the
#      instance must be gone with no further incarnation announced, every other
#      composition pid stopped, the store closed (DOWN :normal) and reopenable, and
#      nothing left in this process's mailbox or links (`loss internal ok`).
#
# Then it prints `done` and halts 0. Any failed check prints `fail STEP` and halts 2.
# Every line is fixed text starting with "telelem-stop-child ".

for f <- ~w(store_lock boot_check foreground),
    do: Code.require_file("../../../scripts/route-store/#{f}.ex", __DIR__)

defmodule RouteStore.ForegroundStopChild do
  @moduledoc false

  alias RouteStore.Foreground, as: F
  alias RouteStore.Foreground.Composition
  alias Telelem.Instance
  alias Telelem.Ops.{FileStore, PlanDigest}
  alias Telelem.Route.Revision
  alias Telelem.Sandbox.Bootstrap

  @prefix "telelem-stop-child "
  @t "local"
  @r "chat"
  @wait_ms 5_000

  @internal [
    {:stdout, %{event: "error", op: "foreground", reason: "internal"}},
    {:stderr, "internal error"}
  ]

  def main([tmp]) do
    isolated()
    say("isolated ok")
    healthy(Path.join(tmp, "healthy"))
    say("healthy closed ok")
    held(Path.join(tmp, "held"))
    loss(Path.join(tmp, "loss"))
    say("loss internal ok")
    say("done")
    System.halt(0)
  end

  def main(_), do: fail("usage")

  defp isolated do
    check(node() == :nonode@nohost and not Node.alive?(), "distributed")
    check(:socket.which_sockets() == [], "sockets")

    inet =
      for p <- Port.list(),
          {:name, n} <- [Port.info(p, :name)],
          n in [~c"tcp_inet", ~c"udp_inet", ~c"sctp_inet"],
          do: p

    check(inet == [], "inet_ports")
  end

  defp healthy(dir) do
    rev1 = provision(dir)
    name = :fs_stop_child_healthy
    io = io(name, dir, fn -> FileStore.start(opts(name, dir)) end)
    files = listing(Path.dirname(dir))
    ctx = opened(io, "healthy_open")
    composed(ctx, "healthy")
    isolated()
    check(listing(Path.dirname(dir)) == files, "composed_files")
    say("composed isolated ok")

    send(self(), {:stop, :sigterm})
    {dt, got} = timed(fn -> F.ready_decision(ctx, io) end)

    check(
      got == {:exit, 0, [{:stdout, %{event: "stopped", reason: "sigterm", store: "closed"}}]},
      "healthy_decision"
    )

    check(dt < F.store_stop_timeout_ms(), "healthy_elapsed")
    check(all_dead?(ctx.comp), "healthy_comp_dead")
    check(down(ctx) == {:down, :normal}, "healthy_down")
    check(Process.whereis(name) == nil, "healthy_name")

    # terminate/2 ran: the in-VM guard is released and the directory reopens here.
    check(match?({:ok, %{revision: ^rev1}}, reopen_and_fetch(name, dir)), "healthy_reopen")
    check(mailbox() == [], "healthy_mailbox")
  end

  defp held(dir) do
    rev1 = provision(dir)
    me = self()
    name = :fs_stop_child_held

    barrier = fn
      :open_validated ->
        :ok

      stage ->
        send(me, {:at, stage, self()})
        receive do: (:go -> :ok)
    end

    io = io(name, dir, fn -> FileStore.start(opts(name, dir) ++ [barrier: barrier]) end)
    ctx = opened(io, "held_open")
    composed(ctx, "held")
    store = ctx.pid
    old = File.read!(main_file(dir))

    {:ok, r2} = Revision.with_preferred(rev1, "b")
    d = PlanDigest.compute(@t, @r, 1, "b", r2.digest)
    expected = %{rev: 1, digest: rev1.digest}

    # The writer's own call has the default 5 s timeout, so it may give up while the
    # store is held (outcome unknown to it). It reports only when asked, so nothing
    # from it can reach this mailbox before the checks below.
    writer =
      spawn(fn ->
        got =
          try do
            FileStore.compare_and_write(store, @t, @r, expected, r2, d)
          catch
            :exit, {:timeout, _} -> :call_timeout
          end

        receive do: ({:report, to} -> send(to, {:cas, got}))
      end)

    check(at(:cas_synced, store), "held_barrier")

    send(self(), {:stop, :sigterm})
    {dt, got} = timed(fn -> F.ready_decision(ctx, io) end)

    check(got == {:exit, 1, @internal}, "held_decision")
    # The composition stopped first (its own bounded stop), then the held close timed out.
    check(all_dead?(ctx.comp), "held_comp_dead")
    check(dt >= F.store_stop_timeout_ms(), "held_elapsed_min")
    check(dt < F.store_stop_timeout_ms() + @wait_ms, "held_elapsed_max")
    check(Process.alive?(store), "held_alive")
    check(not F.pending_down?(ctx.ref, store), "held_no_down")
    check(File.read!(main_file(dir)) == old, "held_main_unchanged")
    check(File.exists?(temp_file(dir)), "held_temp_staged")
    check(mailbox() == [], "held_mailbox")
    say("held timeout internal ok")

    # The limit: the timed-out close stopped nothing that was in flight.
    send(store, :go)
    check(at(:cas_renamed, store), "late_renamed")
    send(store, :go)
    check(down(ctx) == {:down, :normal}, "late_down")
    send(writer, {:report, self()})

    check(
      receive do
        {:cas, {:ok, %{revision: %Revision{rev: 2}}}} -> true
        {:cas, :call_timeout} -> true
      after
        @wait_ms -> false
      end,
      "late_writer"
    )

    check(
      match?(
        {:ok, %{revision: %Revision{rev: 2}}},
        FileStore.decode(File.read!(main_file(dir)), @t, @r)
      ),
      "late_on_disk"
    )

    check(mailbox() == [], "late_mailbox")
    say("held late write ok")
  end

  defp loss(dir) do
    rev1 = provision(dir)
    name = :fs_stop_child_loss
    io = io(name, dir, fn -> FileStore.start(opts(name, dir)) end)
    ctx = opened(io, "loss_open")
    c = composed(ctx, "loss")
    check(match?({:publish, %{event: "ready"}}, F.ready_decision(ctx, io)), "loss_ready")

    # An authority announces itself to subscribers: {:fenced, inc, _}, {:authority_up, pid, inc}.
    inst = c.http.primary.authority
    :ok = Instance.subscribe(inst)

    last =
      Enum.reduce(1..Composition.authority_restarts(), Instance.authority(inst), fn n, auth ->
        Process.exit(auth, :kill)
        successor = authority_up(n + 1)
        check(is_pid(successor), "loss_successor")
        successor
      end)

    check(match?({:publish, %{event: "ready"}}, F.ready_decision(ctx, io)), "loss_still_live")
    check(mailbox() == [], "loss_successor_mailbox")
    say("authority successor ok")

    imon = Process.monitor(c.instance)
    Process.exit(last, :kill)
    check(F.await(ctx, io) == {:exit, 1, @internal}, "loss_decision")

    check(
      receive do
        {:DOWN, ^imon, :process, _, _} -> true
      after
        @wait_ms -> false
      end,
      "loss_instance_gone"
    )

    check(
      receive do
        {:telelem_admission, _, _} -> false
      after
        0 -> true
      end,
      "loss_no_successor"
    )

    check(all_dead_eventually?(c), "loss_comp_dead")
    check(down(ctx) == {:down, :normal}, "loss_store_closed")
    check(match?({:ok, %{revision: ^rev1}}, reopen_and_fetch(name, dir)), "loss_reopen")
    check(Process.info(self(), :trap_exit) == {:trap_exit, false}, "loss_trap_exit")
    check(mailbox() == [], "loss_mailbox")
  end

  # The authority of this incarnation, once it announced itself; else nil.
  defp authority_up(inc) do
    receive do
      {:telelem_admission, _, {:fenced, ^inc, _}} -> authority_up(inc)
      {:telelem_admission, _, {:authority_up, pid, ^inc}} -> pid
    after
      @wait_ms -> nil
    end
  end

  # The ctx holds a started composition over exactly the opened store.
  defp composed(%{comp: %Composition{} = c, pid: store}, step) do
    pins = Map.values(c.monitors)
    check(length(pins) == 6 and Enum.all?(pins, &Process.alive?/1), step <> "_comp_alive")
    check(c.http.primary.ingress.context.store == {FileStore, store}, step <> "_comp_store")
    check(Process.info(self(), :trap_exit) == {:trap_exit, false}, step <> "_trap_exit")
    {:links, links} = Process.info(self(), :links)
    check(Enum.all?(pins, &(&1 not in links)), step <> "_comp_links")
    c
  end

  defp composed(_ctx, step), do: fail(step <> "_comp")

  defp all_dead?(%Composition{monitors: mons}),
    do: Enum.all?(Map.values(mons), &(not Process.alive?(&1)))

  # A killed parent's children exit asynchronously: bounded wait on each.
  defp all_dead_eventually?(%Composition{monitors: mons}) do
    Enum.all?(Map.values(mons), fn pid ->
      ref = Process.monitor(pid)

      receive do
        {:DOWN, ^ref, :process, ^pid, _} -> true
      after
        @wait_ms -> false
      end
    end)
  end

  # Real Sandbox Bindings for the store dir (sandbox root: its parent), inline CA.
  defp bindings(dir) do
    %{cert: der} = :public_key.pkix_test_root_cert(~c"telelem stop child CA", [])
    pem = :public_key.pem_encode([{:Certificate, der, :not_encrypted}])
    sb = Path.dirname(dir)
    fx = Path.join(sb, "fx")
    File.mkdir_p!(fx)

    doc = %{
      "version" => 2,
      "tenant_id" => @t,
      "mode" => "sandbox",
      "fixture_targets" => %{
        "a" => %{"host" => "127.0.0.1", "port" => 1, "ca_pem" => pem},
        "b" => %{"host" => "127.0.0.1", "port" => 2, "ca_pem" => pem}
      },
      "sandbox_store_root" => dir,
      "sandbox_signer_ref" => "sandbox:local-fixture"
    }

    case Bootstrap.from_map(doc, fixture_root: fx, sandbox_root: sb) do
      {:ok, b} -> b
      _ -> fail("bindings")
    end
  end

  defp listing(dir) do
    dir
    |> Path.join("**")
    |> Path.wildcard(match_dot: true)
    |> Enum.sort()
  end

  # The entry's own sequence over io: constant passes for everything that needs the
  # artifact VM; the real store, monitor, mailbox helpers and production close, and
  # the production composition over real bindings.
  defp io(name, dir, store_start) do
    b = bindings(dir)

    ok = fn -> :ok end
    h = String.duplicate("0", 64)

    args = %{
      tenant: @t,
      route: @r,
      boot_sha256: h,
      artifact_sha256: h,
      commit: String.duplicate("0", 40)
    }

    %{
      args: fn -> {:ok, args} end,
      argv_ok: fn -> true end,
      gate: ok,
      bind: fn _material -> :ok end,
      artifact_ok: ok,
      trusted_dir: ok,
      lock: fn -> {:ok, %{fd: 9, dev: 1, ino: 1}} end,
      boot: fn -> {:ok, %{}, :no_material, b, :deny_all} end,
      limits: fn -> {:ok, Telelem.Test.Serve.Box.limits()} end,
      pending_stop: &F.pending_stop/0,
      pending_down: &F.pending_down?/2,
      alive: &Process.alive?/1,
      store_start: store_start,
      store_fetch: fn -> FileStore.fetch(name, @t, @r) end,
      store_stop: &F.store_stop/1,
      compose: &Composition.start/1,
      comp_stop: &Composition.stop/1,
      comp_lost: &Composition.lost?/1,
      monitor: &Process.monitor/1,
      os_pid: &System.pid/0
    }
  end

  defp opened(io, step) do
    case F.sequence(io) do
      {:opened, %{pid: pid, ref: ref} = ctx} when is_pid(pid) and is_reference(ref) -> ctx
      _ -> fail(step)
    end
  end

  defp provision(dir) do
    File.mkdir_p!(dir)
    File.chmod!(dir, 0o700)

    rev1 =
      Revision.new!(
        route_id: @r,
        rev: 1,
        deployments: ["a", "b"],
        preferred: "a",
        fallback_on_refusal: true,
        deadline_ms: 5000,
        max_attempts: 2
      )

    check(FileStore.provision(dir, @t, rev1) == :ok, "provision")
    rev1
  end

  defp opts(name, dir), do: [name: name, dir: dir, tenant_id: @t, route_id: @r]

  defp reopen_and_fetch(name, dir) do
    with {:ok, pid} <- FileStore.start(opts(name, dir)) do
      got = FileStore.fetch(pid, @t, @r)
      :ok = FileStore.stop(pid)
      got
    end
  end

  defp main_file(dir), do: Path.join(dir, FileStore.main_name())
  defp temp_file(dir), do: Path.join(dir, FileStore.temp_name())

  defp at(stage, store) do
    receive do
      {:at, ^stage, ^store} -> true
    after
      @wait_ms -> false
    end
  end

  defp down(%{pid: pid, ref: ref}) do
    receive do
      {:DOWN, ^ref, :process, ^pid, reason} -> {:down, reason}
    after
      @wait_ms -> :none
    end
  end

  defp timed(fun) do
    t0 = System.monotonic_time(:millisecond)
    got = fun.()
    {System.monotonic_time(:millisecond) - t0, got}
  end

  defp mailbox do
    {:messages, ms} = Process.info(self(), :messages)
    ms
  end

  defp check(true, _step), do: :ok
  defp check(_, step), do: fail(step)

  defp fail(step) do
    say("fail " <> step)
    System.halt(2)
  end

  defp say(text), do: IO.puts(@prefix <> text)
end

RouteStore.ForegroundStopChild.main(System.argv())
