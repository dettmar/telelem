# Test-only child VM of test/telelem/serve/runner_fence_test.exs. Not a launcher, not a
# production listener owner and not the artifact entry. The test starts it as
#
#   timeout -s KILL 40 scripts/with-route-store-lock STORE -- erl ... -extra THIS MODE STORE
#
# so this OS process holds the real store lock. A spawned runner process takes the entry's
# own RouteStore.Foreground.sequence/1 and publish/2 over a real FileStore, as for a
# v2 boot manifest, with the entry's own bind step, rehearsal_bind/5: the real
# Telelem.Serve.Listener.start/5 on 127.0.0.1 port 0. Constant here: every check that needs
# the artifact or its container (the network check included), the boot inputs, the in-VM
# lock check (the test probes the lock from outside), the composition (an empty one) and
# the plug's primary configuration (inert). The final check is Diagnostics.check/0. The
# main process only relays; it does not link to the runner.
#
# MODE (the runner after "ready PORT"):
#   await  runs the entry's own loop decision, RouteStore.Foreground.await/2, reports it
#          and stays alive;
#   idle   acts on nothing; ends normally on `return`;
#   gate   as idle, but the "ready" write is held ("writing PORT") until `write`;
#   start  never gets there: the listener process parks in the final check ("in check"),
#          right before the delegated listen, and is never released, so nothing listens.
#
# Stdin, one line at a time:
#   kill     (any mode) the main process kills the runner;
#   return   (idle) lets the runner function return;
#   fence    (await) kills the fence, stop (await) sends the entry's SIGTERM request: each
#            prints "decided STATUS KIND fence up|down", then `end` halts with STATUS;
#   sigterm  (gate) the entry's own signal handler takes a SIGTERM event, in the main
#            process; the runner does not act on its stop: prints "signalled", then `end`
#            halts 0;
#   unfence  (idle) kills the fence, then the runner: prints "unfenced", then `end` halts 0.
# After kill and return nothing here halts the VM: only the fence can end it with
# status 1. EOF halts with status 5, a failed step with 2, no ready in time with 3.

for f <- ~w(store_lock boot_check foreground),
    do: Code.require_file("../../../scripts/route-store/#{f}.ex", __DIR__)

defmodule Telelem.Test.Serve.RunnerFenceChild do
  @moduledoc false

  alias RouteStore.Foreground, as: F
  alias RouteStore.Foreground.{Admission, Composition, Signals}
  alias Telelem.Ops.FileStore
  alias Telelem.Route.Revision
  alias Telelem.Sandbox.Bindings
  alias Telelem.Serve.{Diagnostics, HTTP, Listener, LoggerContainment}
  alias Telelem.Test.Serve.HTTPSLoopbackChild

  @prefix "telelem-runner-fence "
  @tenant "local"
  @route "chat"
  @name :telelem_runner_fence_store
  @ready_ms 15_000
  @san {:Extension, {2, 5, 29, 17}, false, [dNSName: ~c"localhost"]}

  def main(mode, store) when mode in ["await", "idle", "gate", "start"] do
    main = self()
    spawn(fn -> read_stdin(main) end)

    status =
      try do
        run(mode, store)
      catch
        _kind, _reason ->
          line("failed at line #{failed_line(__STACKTRACE__)}")
          2
      end

    System.halt(status)
  end

  defp run(mode, store) do
    {:ok, _} = Application.ensure_all_started([:logger, :ssl, :bandit])
    :ok = LoggerContainment.contain()
    material = material()
    provision(store)
    main = self()
    cell = Admission.new()
    runner = spawn(fn -> runner(mode, main, io(mode, main, store, material, cell)) end)

    receive do
      :checking ->
        line("in check")
        "kill" = next_line()
        Process.exit(runner, :kill)
        Process.sleep(:infinity)

      {:writing, port} ->
        line("writing #{port}")
        "write" = next_line()
        send(runner, :write)
        ready(runner, cell)

      {:ready, %Listener{} = l} ->
        line("ready #{l.port}")
        command(next_line(), runner, l)
    after
      @ready_ms -> 3
    end
  end

  # gate mode, after the write was let go.
  defp ready(runner, cell) do
    receive do
      {:ready, %Listener{} = l} -> line("ready #{l.port}")
    end

    "sigterm" = next_line()
    state = {runner, cell}
    {:ok, ^state} = Signals.handle_event(:sigterm, state)
    line("signalled")
    "end" = next_line()
    0
  end

  defp command("kill", runner, _l) do
    Process.exit(runner, :kill)
    Process.sleep(:infinity)
  end

  defp command("return", runner, _l) do
    send(runner, :return)
    Process.sleep(:infinity)
  end

  defp command("fence", _runner, l) do
    kill(l.fence)
    decided(l)
  end

  defp command("stop", runner, l) do
    send(runner, {:stop, :sigterm})
    decided(l)
  end

  defp command("unfence", runner, l) do
    kill(l.fence)
    kill(runner)
    line("unfenced")
    "end" = next_line()
    0
  end

  # The runner's own decision; the VM stays up until `end`.
  defp decided(l) do
    receive do
      {:decided, {:exit, status, [{:stdout, event} | _]}} ->
        fence = if Process.alive?(l.fence), do: "up", else: "down"
        line("decided #{status} #{kind(event)} fence #{fence}")
        "end" = next_line()
        status
    end
  end

  defp kind(%{event: "stopped", store: "closed"}), do: "stopped"
  defp kind(%{event: "error", reason: "internal"}), do: "internal"
  defp kind(_), do: "other"

  defp kill(pid) do
    ref = Process.monitor(pid)
    Process.exit(pid, :kill)

    receive do
      {:DOWN, ^ref, :process, ^pid, :killed} -> :ok
    end
  end

  ## the runner ---------------------------------------------------------------------------

  defp runner(mode, main, io) do
    {:opened, ctx} = F.sequence(io)
    :published = F.publish(ctx, io)
    send(main, {:ready, ctx.listener})

    case mode do
      "await" ->
        send(main, {:decided, F.await(ctx, io)})
        Process.sleep(:infinity)

      _idle_or_gate ->
        receive do
          :return -> :ok
        end
    end
  end

  # The "ready" write, in the runner; nothing is written anywhere here.
  defp write([{:stdout, %{event: "ready", listener: "bound"} = ready}], mode, main) do
    if mode == "gate" do
      send(main, {:writing, ready.listener_port})

      receive do
        :write -> :ok
      end
    else
      :ok
    end
  end

  # Called in the runner. The final check runs in the listener process; in `start` mode it
  # never returns, so the listen after it is never reached.
  defp bind(mode, main, material, cell) do
    check = fn ->
      if mode == "start" do
        send(main, :checking)
        Process.sleep(:infinity)
      end

      Diagnostics.check()
    end

    init = [primary: HTTPSLoopbackChild.inert_config(), path: HTTPSLoopbackChild.path()]
    F.rehearsal_bind(material, HTTP.init(init), 512, cell, check)
  end

  defp io(mode, main, store, material, cell) do
    ok = fn -> :ok end
    h = String.duplicate("0", 64)
    opts = %{tenant: @tenant, route: @route, boot_sha256: h, artifact_sha256: h, commit: h}
    comp = struct(Composition, monitors: %{})

    %{
      args: fn -> {:ok, opts} end,
      argv_ok: fn -> true end,
      gate: ok,
      artifact_ok: ok,
      trusted_dir: ok,
      lock: fn -> {:ok, %{fd: 9, dev: 1, ino: 1}} end,
      boot: fn ->
        {:ok, %{}, material, struct(Bindings), {:bearer_sha256, :binary.copy(<<0>>, 32)}}
      end,
      loopback_only: ok,
      limits: fn -> {:ok, Telelem.Test.Serve.Box.limits()} end,
      rehearsal_bind: fn material, _http, _connections -> bind(mode, main, material, cell) end,
      write: &write(&1, mode, main),
      open_serving: fn -> Admission.open(cell) end,
      close_serving: fn -> Admission.close(cell) end,
      pending_stop: &F.pending_stop/0,
      pending_down: &F.pending_down?/2,
      alive: &Process.alive?/1,
      store_start: fn ->
        FileStore.start(name: @name, dir: store, tenant_id: @tenant, route_id: @route)
      end,
      store_fetch: fn -> FileStore.fetch(@name, @tenant, @route) end,
      store_stop: &F.store_stop/1,
      compose: fn _spec -> {:ok, comp} end,
      comp_stop: fn ^comp -> :ok end,
      comp_lost: fn ^comp -> false end,
      monitor: &Process.monitor/1,
      os_pid: &System.pid/0
    }
  end

  ## fixtures -----------------------------------------------------------------------------

  defp provision(store) do
    revision =
      Revision.new!(
        route_id: @route,
        rev: 1,
        deployments: ["a", "b"],
        preferred: "a",
        fallback_on_refusal: false,
        deadline_ms: 5_000,
        max_attempts: 1
      )

    :ok = FileStore.provision(store, @tenant, revision)
  end

  # A disposable leaf for localhost; it never leaves this VM.
  defp material do
    opts = [digest: :sha256, key: {:namedCurve, :secp256r1}]

    %{server_config: server} =
      :public_key.pkix_test_data(%{
        server_chain: %{root: opts, peer: [{:extensions, [@san]} | opts]},
        client_chain: %{root: opts, peer: opts}
      })

    %{cert: Keyword.fetch!(server, :cert), key: Keyword.fetch!(server, :key)}
  end

  ## stdin and output ---------------------------------------------------------------------

  defp read_stdin(main) do
    case IO.gets(:stdio, "") do
      text when is_binary(text) ->
        send(main, {:line, String.trim_trailing(text, "\n")})
        read_stdin(main)

      _eof_or_error ->
        :erlang.halt(5, flush: false)
    end
  end

  # Bounded by the test's `timeout -s KILL` wrapper and by EOF.
  defp next_line do
    receive do
      {:line, text} -> text
    end
  end

  defp failed_line(stack) do
    Enum.find_value(stack, 0, fn {module, _, _, location} ->
      if module == __MODULE__, do: location[:line]
    end)
  end

  defp line(text), do: IO.write(:stdio, @prefix <> text <> "\n")
end
