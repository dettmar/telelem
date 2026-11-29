# Compiled foreground store entry of the listener-free runtime artifact (M2a, TEL-015;
# scripts/runtime). scripts/runtime/build compiles the commit's blob of this file, with
# boot_check.ex and store_lock.ex, into the artifact's telelem app. It runs only in the
# artifact VM that artifact_entry.sh starts:
#
#   with-route-store-lock /sbx/store -- erl -mode embedded \
#     -boot_var TELELEM /opt/artifact/rt -boot .../telelem -config .../sys.config \
#     -noinput -s Elixir.RouteStore.Foreground main TENANT ROUTE BOOT_SHA ARTIFACT_SHA COMMIT
#
# init calls main/1 after the boot script; main/1 spawns the runner and returns, so init
# can finish booting. The runner waits (bounded) for init's {started, started}, swaps
# OTP's SIGTERM handler, and then runs sequence/1 (below) on the real VM. It opens no
# listener and dials nothing; it changes no Logger, telemetry or application state.
#
# Order (sequence/1). No FileStore call and no route-record access before step 11; the
# lock wrapper has already opened the store directory itself, before the VM:
#   1. closed args (tenant, route, boot-manifest digest, artifact digest, commit)  -> 2
#   2. exact beam.smp argv (/proc/self/cmdline) and PID 1                          -> 6
#   3. G1: Telelem.Serve.RuntimeGate against the artifact's .rel                   -> 6
#   4. artifact corroboration: manifest digest, every manifested byte, PROVENANCE
#      commit, code path and loaded code from the artifact. Corroboration only:
#      artifact_entry.sh checked the mounted bytes before erl, and this runs after the
#      code was loaded.                                                            -> 6
#   5. trusted store directory                                                     -> 2
#   6. L1: this OS process holds the store lock (RouteStore.StoreLock)             -> 4
#   7. env, resolver, mounts (BootCheck profile :artifact), boot inputs
#      (BootCheck.inputs_with_material/1: summary and material, below)             -> 5
#   8. stop pending? -> "stopped", store "not_opened", exit 0, no FileStore call
#   9. L2: the same lock (descriptor, device, inode) still held                    -> 4
#  10. G2: a fresh RuntimeGate pass, immediately before the store; stop pending? as 8
#  11. FileStore.start/1 (it may remove an ordinary recovery temp)                 -> 3
#  12. monitor the returned pid; FileStore.fetch/3; on failure the opened store is
#      closed (below)                                                              -> 3
#  13. pre-bind, only after a successful fetch:
#        a. the store's lifecycle (the same check as 14 a-c): a pending DOWN of the
#           exact monitor or a dead pid -> "store_down", exit 1, no close; a stop
#           pending -> "stopped"/"closed" only after the close returned :ok (else
#           exit 1). Either skips b and c;
#        b. G3: a fresh RuntimeGate pass (its last read is a fresh Diagnostics.check/0);
#        c. on exactly :ok, at once (no I/O, mailbox read or log in between), the bind
#           step io.bind.(material): in production a constant that ignores the
#           material, returns :ok and binds nothing. It must return exactly :ok.
#      A G3 refusal with known codes (a proper, non-empty list) is the runtime refusal
#      (exit 6); any other G3 result, or a bind result other than :ok, is internal
#      (exit 1). Each is reported only after the close returned :ok, else
#      internal (exit 1), never "ready". Step 14 runs only when G3 and the bind step
#      both returned exactly :ok.
#  14. the final readiness decision (ready_decision/2), made immediately before the
#      "ready" write with nothing in between, keyed to the exact monitored store
#      (monitor ref and pid):
#        a. a pending DOWN of that monitor -> "store_down", exit 1, no "ready";
#        b. that pid not alive (its DOWN not delivered yet) -> the same;
#        c. a stop pending -> no "ready"; the close, and only if it returned :ok
#           "stopped" with store "closed", exit 0 (else exit 1, no "stopped");
#        d. otherwise "ready" is written next.
#      Other messages, including DOWNs of other monitors, are left in the mailbox and
#      do not affect the decision. A stop or store exit that arrives during a G3 and
#      bind step that both returned :ok is caught here.
#  15. "ready": the store is open under the lock, listener "none", serving
#      "not_authorized". Then the foreground loop: a stop -> the close ->
#      "stopped"/"closed" -> exit 0 (exit 1 without "stopped" if the close fails); that
#      store's own DOWN -> "store_down" -> exit 1.
#
# Readiness is not atomic. Steps 13a and 14 read the mailbox and the store's liveness
# at one moment each, and G3 is a snapshot of separate reads; a SIGTERM (whose stop
# message the signal handler sends asynchronously) or a store exit can arrive after
# such a read, before or after "ready" is written. Such a later event is handled by
# the loop, so "ready" can be followed at once by "stopped" or "store_down". "ready"
# reports the state at the decision, not a guarantee about any later moment, and
# nothing here can make it one. G3 and the bind step run while the store is open and
# the route record has been read; neither touches the store. A G3 pass binds nothing
# and authorizes nothing.
#
# Material. Step 7 also returns the validated downstream cert DER and key PEM entry
# {tag, der} (BootCheck.inputs_with_material/1; never re-read by path). The runner
# keeps it as a separate argument from step 7 to the bind step 13c and passes it only
# there, only after an exact fresh G3 :ok. It is not in the readiness ctx, the ready
# event, the foreground loop, any output or the store; a refusal or skip before 13c
# never passes it on, and a bind result other than :ok is discarded for the fixed
# internal output. This is scoping only: the bytes stay in this VM's memory until
# garbage collected; nothing here zeroizes them or defeats VM introspection.
#
# Close and deadline. Every decided exit after step 11 except store_down closes the
# store first (a raise in the runner is internal, exit 1, without a close; the VM
# halts). Every such close (steps 12, 13a, 13 after G3 or the bind step, 14c and the
# loop) is the same call, store_stop/1: FileStore.stop/2 on exactly the pid
# FileStore.start/1 returned (the one step 12 monitors, not the registered name),
# with the fixed timeout @store_stop_timeout_ms (5000 ms). A close that returned :ok
# within it keeps the decision it closes for. A timeout, or any other result (a dead
# pid, an exit reason other than :normal), is the fixed internal output and exit 1:
# no "stopped", and no retry, kill or reopen; the VM halts right after that output. A
# timed-out close means only that the store did not terminate within the bound: the
# stop request may still be queued in the store when the VM halts, and the timeout
# proves neither that the store's file I/O is quiescent nor that anything was rolled
# back (this entry requests no compare-and-write, but a timeout cannot show what the
# store was doing). Nothing in this VM bounds G3 or the bind step. Under
# scripts/route-store/supervise (--startup-deadline-ms) the startup deadline covers
# them and any close before "ready": if it passes before "ready" or a terminal event,
# the supervisor's cleanup SIGKILLs the client and, only with a complete container ID
# that inspect verified, attempts `docker container rm -f ID` (a SIGKILL); that
# removal may fail or stay "unconfirmed" (launch header). Either way the close may not
# run or finish, and the disk is the only truth. A direct (unsupervised) launch has
# no startup deadline; its caller must apply its own.
#
# Exit status: 0 stopped; 2 usage or store-directory contract; 3 store refused; 4 lock
# not held; 5 boot check refused (op "boot"); 6 runtime refused (op "runtime"); 1
# internal. Exit 0 is never readiness: a SIGTERM before the handler swap goes to OTP's
# default handler (init:stop) and the VM may exit 0 with no event at all. Only the
# "ready" event means ready, and it does not authorize serving. A boot that never
# reaches main/1 is not bounded here; the supervisor needs its own startup deadline.
# Output is fixed: JSON events with closed-set codes and digests on stdout, fixed
# "route-store:" lines on stderr.

defmodule RouteStore.Foreground.Signals do
  @moduledoc false
  # Replaces erl_signal_handler: SIGTERM -> orderly stop request to the runner;
  # SIGQUIT and SIGUSR1 keep OTP's default (halt) behavior.
  @behaviour :gen_event

  @impl true
  def init({runner, _old_handler_state}), do: {:ok, runner}

  @impl true
  def handle_event(:sigterm, runner) do
    send(runner, {:stop, :sigterm})
    {:ok, runner}
  end

  def handle_event(:sigquit, _runner), do: :erlang.halt()
  def handle_event(:sigusr1, _runner), do: :erlang.halt(~c"Received SIGUSR1")
  def handle_event(_other, runner), do: {:ok, runner}

  @impl true
  def handle_call(_req, runner), do: {:ok, :ok, runner}

  @impl true
  def handle_info(_msg, runner), do: {:ok, runner}
end

defmodule RouteStore.Foreground do
  @moduledoc false

  alias RouteStore.{BootCheck, StoreLock}
  alias Telelem.Ops.FileStore
  alias Telelem.Route.Revision
  alias Telelem.Sandbox.PathPolicy
  alias Telelem.Serve.RuntimeGate

  @name :telelem_route_store
  @sandbox_root "/sbx"
  @store_dir "/sbx/store"
  @boot_dir "/sbx/boot"

  @artifact "/opt/artifact"
  @rt "/opt/artifact/rt"
  @manifest "/opt/artifact/MANIFEST.sha256"
  @provenance "/opt/artifact/PROVENANCE"
  @rel_dir "/opt/artifact/rt/releases/0.1.0"

  # The approved image's OTP (scripts/runtime/app-closure, telelem_rt_probe).
  @otp_root "/usr/local/lib/erlang"
  @erts "16.4.0.7"
  @home "/nonexistent"

  @wait_polls 1000
  @wait_ms 10

  # Fixed bound of every explicit close (store_stop/1; header, "Close and deadline").
  @store_stop_timeout_ms 5_000

  # Modules whose loaded code must be the artifact's beam (step 4).
  @bound_modules [
    {:telelem_runtime_app, "telelem_runtime-0.1.0"},
    {Telelem.Serve.LoggerContainment, "telelem-0.1.0"},
    {Telelem.Serve.Diagnostics, "telelem-0.1.0"},
    {Telelem.Serve.RuntimeGate, "telelem-0.1.0"},
    {RouteStore.Foreground, "telelem-0.1.0"},
    {RouteStore.Foreground.Signals, "telelem-0.1.0"},
    {RouteStore.BootCheck, "telelem-0.1.0"},
    {RouteStore.StoreLock, "telelem-0.1.0"},
    {Telelem.Ops.FileStore, "telelem-0.1.0"}
  ]

  @runtime_codes [
    :boot_not_started,
    :argv_unexpected,
    :artifact_manifest_mismatch,
    :artifact_files_mismatch,
    :artifact_provenance_mismatch,
    :code_not_artifact
  ]

  @doc false
  def runtime_codes, do: @runtime_codes ++ RuntimeGate.codes()

  ## entry -------------------------------------------------------------------------------

  @doc false
  # Called by init (-s): spawn the runner and return at once, so init can finish.
  def main(args) do
    _ = spawn(fn -> runner(args) end)
    :ok
  end

  defp runner(args) do
    try do
      case wait_started(@wait_polls) do
        :ok ->
          install_signals(self())
          io = real_io(args)
          finish(sequence(io), io)

        :timeout ->
          finish({:exit, 6, runtime_refusal([:boot_not_started])}, nil)
      end
    catch
      _, _ -> finish({:exit, 1, internal()}, nil)
    end
  end

  defp wait_started(0), do: :timeout

  defp wait_started(n) do
    case :init.get_status() do
      {:started, :started} ->
        :ok

      _ ->
        receive do
        after
          @wait_ms -> wait_started(n - 1)
        end
    end
  end

  # Replace the default SIGTERM action (init:stop, which would kill the store without
  # terminate/2) with RouteStore.Foreground.Signals.
  defp install_signals(runner) do
    :ok =
      :gen_event.swap_handler(
        :erl_signal_server,
        {:erl_signal_handler, :swap},
        {RouteStore.Foreground.Signals, runner}
      )

    true = :erl_signal_handler not in :gen_event.which_handlers(:erl_signal_server)
    :ok
  end

  defp finish({:exit, status, out}, _io) do
    write(out)
    halt(status)
  end

  # The readiness decision and the "ready" write are adjacent: nothing runs between
  # ready_decision/2 returning {:publish, event} and the write.
  defp finish({:opened, ctx}, io) do
    case ready_decision(ctx, io) do
      {:publish, event} ->
        write([{:stdout, event}])
        loop(ctx, io)

      other ->
        finish(other, io)
    end
  end

  # Selective receive: only a stop request or this store's own DOWN; any other message
  # (for example a DOWN of another monitor) stays queued and is never acted on.
  defp loop(%{pid: pid, ref: ref}, io) do
    receive do
      {:stop, why} ->
        finish(close(io, pid, why), io)

      {:DOWN, ^ref, :process, ^pid, _reason} ->
        # The store stopped by itself: the disk is the only truth now. Never reopen.
        finish({:exit, 1, store_down()}, io)
    end
  end

  @doc false
  # The final readiness decision for the opened store ctx (pid and its monitor ref),
  # immediately before "ready" would be written. Returns {:publish, ready_event} or
  # {:exit, status, outputs}. See the header (step 14) for the order and the limit:
  # this is a check at one moment, not an atomic guarantee.
  def ready_decision(%{ready: event} = ctx, io) do
    case lifecycle(ctx, io) do
      :live -> {:publish, event}
      decided -> decided
    end
  end

  # The exact monitored store at one moment: :live, or the decided {:exit, ...}. Used
  # after the fetch (step 13) and at the final decision (step 14).
  defp lifecycle(%{pid: pid, ref: ref}, io) do
    cond do
      io.pending_down.(ref, pid) -> {:exit, 1, store_down()}
      not io.alive.(pid) -> {:exit, 1, store_down()}
      true -> live_or_close(io.pending_stop.(), pid, io)
    end
  end

  defp live_or_close(nil, _pid, _io), do: :live
  defp live_or_close(why, pid, io), do: close(io, pid, why)

  # "stopped"/"closed" only after the bounded close of exactly pid (store_stop/1)
  # returned :ok.
  defp close(io, pid, why) do
    case io.store_stop.(pid) do
      :ok -> {:exit, 0, [{:stdout, stopped(why, "closed")}]}
      _ -> {:exit, 1, internal()}
    end
  end

  @doc false
  # Consume a pending DOWN of exactly this monitor (ref and pid); never wait, never
  # touch any other message.
  def pending_down?(ref, pid) do
    receive do
      {:DOWN, ^ref, :process, ^pid, _reason} -> true
    after
      0 -> false
    end
  end

  @doc false
  # Consume one pending stop request; never wait, never touch any other message.
  def pending_stop do
    receive do
      {:stop, why} -> why
    after
      0 -> nil
    end
  end

  ## the ordered sequence (pure over io) --------------------------------------------------

  @doc false
  # io is a map of functions (see real_io/1); tests pass fakes. Returns
  # {:exit, status, outputs} or {:opened, %{ready: event, pid: store, ref: monitor}};
  # an opened store is published only through ready_decision/2.
  def sequence(io) do
    with {:ok, opts} <- usage(io.args.()),
         :ok <- runtime(if(io.argv_ok.(), do: :ok, else: {:refuse, [:argv_unexpected]})),
         :ok <- runtime(io.gate.()),
         :ok <- runtime(io.artifact_ok.()),
         :ok <- contract(io.trusted_dir.()),
         {:ok, l1} <- lock(io.lock.()),
         {:ok, summary, material} <- boot(io.boot.()),
         :ok <- not_opened(io.pending_stop.()),
         {:ok, l2} <- lock(io.lock.()),
         :ok <- if(StoreLock.same?(l1, l2), do: :ok, else: lock(:error)),
         :ok <- runtime(io.gate.()),
         :ok <- not_opened(io.pending_stop.()),
         {:ok, pid} <- store(io.store_start.()) do
      opened(io, opts, summary, pid, material)
    end
  end

  # material (see the header) is a separate argument from here to the bind step only;
  # it is never put in ctx, the ready event or any output.
  defp opened(io, opts, summary, pid, material) do
    ref = io.monitor.(pid)

    case io.store_fetch.() do
      {:ok, %{revision: %Revision{} = rev, last_plan_digest: last}} ->
        ctx = %{ready: ready(opts, summary, rev, last, io.os_pid.()), pid: pid, ref: ref}
        pre_bind(ctx, io, material)

      _ ->
        closed_then(io, pid, {:exit, 3, store_refusal("fetch_failed")})
    end
  end

  # Step 13 (header): the store's lifecycle at one moment, then, only if it is live, G3
  # and the bind step. A known DOWN or a dead pid is store_down (no close); a known
  # stop closes as at the final decision. Neither runs G3 or the bind step.
  defp pre_bind(ctx, io, material) do
    case lifecycle(ctx, io) do
      :live -> after_bind(gate_then_bind(io, material), ctx, io)
      decided -> decided
    end
  end

  # G3, then on exactly :ok the bind step at once, given the material: nothing (no I/O,
  # no mailbox read, no log) runs between the gate returning :ok and the bind call.
  defp gate_then_bind(io, material) do
    case io.gate.() do
      :ok -> {:bound, io.bind.(material)}
      other -> {:gate, other}
    end
  end

  defp after_bind({:bound, :ok}, ctx, _io), do: {:opened, ctx}
  # Any other bind result is discarded unread (it may hold the material): fixed internal.
  defp after_bind({:bound, _}, ctx, io), do: closed_then(io, ctx.pid, {:exit, 1, internal()})
  # runtime/1 maps a known refusal to exit 6 and anything else to internal; either is
  # reported only after the store closed.
  defp after_bind({:gate, result}, ctx, io), do: closed_then(io, ctx.pid, runtime(result))

  # A refusal once the store is open: the store (exactly pid) is stopped first; the
  # refusal is reported only if that bounded stop returned :ok, else internal.
  defp closed_then(io, pid, {:exit, _, _} = refusal) do
    case io.store_stop.(pid) do
      :ok -> refusal
      _ -> {:exit, 1, internal()}
    end
  end

  defp usage({:ok, _} = ok), do: ok

  defp usage(_),
    do:
      {:exit, 2,
       [
         {:stderr,
          "usage: -s Elixir.RouteStore.Foreground main TENANT ROUTE BOOT_SHA256 ARTIFACT_SHA256 COMMIT"}
       ]}

  defp runtime(:ok), do: :ok

  # length/1 fails the guard (no raise) on an improper list, so only a proper, non-empty
  # list reaches Enum.all?/2; anything else is internal.
  defp runtime({:refuse, codes}) when is_list(codes) and length(codes) > 0 do
    known = runtime_codes()

    if Enum.all?(codes, &(&1 in known)),
      do: {:exit, 6, runtime_refusal(codes)},
      else: {:exit, 1, internal()}
  end

  defp runtime(_), do: {:exit, 1, internal()}

  defp contract(:ok), do: :ok

  defp contract(_),
    do:
      {:exit, 2,
       [{:stderr, "store directory #{@store_dir} fails the trusted-directory contract"}]}

  defp lock({:ok, %{fd: _, dev: _, ino: _} = l}), do: {:ok, l}

  defp lock(_),
    do:
      {:exit, 4,
       [
         {:stderr,
          "this process does not hold the store lock on #{@store_dir}; run it through scripts/route-store"}
       ]}

  # BootCheck.inputs_with_material/1's result. A summary-only {:ok, summary} is internal.
  defp boot({:ok, %{} = summary, material}), do: {:ok, summary, material}

  defp boot({:error, code}) when is_atom(code) do
    if code in BootCheck.codes() do
      text = Atom.to_string(code)

      {:exit, 5,
       [
         {:stdout, %{event: "error", op: "boot", reason: text}},
         {:stderr, "boot refused: " <> text}
       ]}
    else
      {:exit, 1, internal()}
    end
  end

  defp boot(_), do: {:exit, 1, internal()}

  defp not_opened(nil), do: :ok
  defp not_opened(why), do: {:exit, 0, [{:stdout, stopped(why, "not_opened")}]}

  defp store({:ok, pid}) when is_pid(pid), do: {:ok, pid}
  defp store({:error, reason}), do: {:exit, 3, store_refusal(sanitized_reason(reason))}
  defp store(_), do: {:exit, 1, internal()}

  defp runtime_refusal(codes) do
    texts = Enum.map(codes, &Atom.to_string/1)

    [
      {:stdout, %{event: "error", op: "runtime", reason: hd(texts), codes: texts}},
      {:stderr, "runtime refused: " <> Enum.join(texts, " ")}
    ]
  end

  defp store_refusal(code),
    do: [
      {:stdout, %{event: "error", op: "start", reason: code}},
      {:stderr, "start refused: " <> code}
    ]

  defp store_down, do: [{:stdout, %{event: "store_down", reason: "exited"}}]

  defp internal,
    do: [
      {:stdout, %{event: "error", op: "foreground", reason: "internal"}},
      {:stderr, "internal error"}
    ]

  defp stopped(why, store) when why in [:sigterm],
    do: %{event: "stopped", reason: Atom.to_string(why), store: store}

  defp stopped(_why, store), do: %{event: "stopped", reason: "other", store: store}

  defp ready(opts, summary, rev, last, os_pid) do
    %{
      event: "ready",
      mode: "boot_artifact",
      tenant_id: opts.tenant,
      os_pid: os_pid,
      listener: "none",
      serving: "not_authorized",
      runtime: "gate_pass",
      artifact_sha256: opts.artifact_sha256,
      commit: opts.commit,
      record: record_json(rev, last),
      boot: summary
    }
  end

  # Store refusals as fixed text: an atom, or a tuple of atoms joined by "_"; anything
  # else collapses to "store_refused".
  defp sanitized_reason(r) when is_atom(r), do: Atom.to_string(r)

  defp sanitized_reason(r) when is_tuple(r) and tuple_size(r) in 1..4 do
    parts = Tuple.to_list(r)

    if Enum.all?(parts, &is_atom/1),
      do: Enum.map_join(parts, "_", &Atom.to_string/1),
      else: "store_refused"
  end

  defp sanitized_reason(_), do: "store_refused"

  defp record_json(%Revision{} = r, last) do
    %{
      route_id: r.route_id,
      rev: r.rev,
      deployments: r.deployments,
      preferred: r.preferred,
      fallback_on_refusal: r.fallback_on_refusal,
      deadline_ms: r.deadline_ms,
      max_attempts: r.max_attempts,
      digest: r.digest,
      last_plan_digest: last
    }
  end

  ## pure helpers (tested) ------------------------------------------------------------------

  @doc false
  # init passes -s arguments as atoms.
  def parse_args([t, r, b, a, c])
      when is_atom(t) and is_atom(r) and is_atom(b) and is_atom(a) and is_atom(c) do
    [t, r, b, a, c] = Enum.map([t, r, b, a, c], &Atom.to_string/1)

    if id?(t) and id?(r) and hex?(b, 64) and hex?(a, 64) and hex?(c, 40),
      do: {:ok, %{tenant: t, route: r, boot_sha256: b, artifact_sha256: a, commit: c}},
      else: :error
  end

  def parse_args(_), do: :error

  @doc false
  # The exact beam.smp argv (/proc/self/cmdline split on NUL) that artifact_entry.sh's
  # erl command produces on the approved image: erl's prefix as telelem_rt_probe
  # observed it for the same image, erl inserting -noshell before -noinput, and the
  # -s arguments in order.
  def expected_argv(%{} = o) do
    bindir = "#{@otp_root}/erts-#{@erts}/bin"

    [
      "#{bindir}/beam.smp",
      "--",
      "-root",
      @otp_root,
      "-bindir",
      bindir,
      "-progname",
      "erl",
      "--",
      "-home",
      @home,
      "--",
      "-mode",
      "embedded",
      "-boot_var",
      "TELELEM",
      @rt,
      "-noshell",
      "-noinput",
      "-boot",
      "#{@rel_dir}/telelem",
      "-config",
      "#{@rel_dir}/sys.config",
      "-s",
      "Elixir.RouteStore.Foreground",
      "main",
      o.tenant,
      o.route,
      o.boot_sha256,
      o.artifact_sha256,
      o.commit,
      "--",
      ""
    ]
  end

  @doc false
  # The {name, vsn} list of a consulted .rel file, or :invalid.
  def rel_apps({:ok, [{:release, {~c"telelem", ~c"0.1.0"}, {:erts, _}, apps}]})
      when is_list(apps) do
    if Enum.all?(apps, &match?({a, v} when is_atom(a) and is_list(v), &1)),
      do: apps,
      else: :invalid
  end

  def rel_apps(_), do: :invalid

  @doc false
  # A sha256sum listing ("HEX  PATH" lines) as a map path => hex, or :invalid.
  def manifest_entries(text) when is_binary(text) do
    lines = String.split(text, "\n")

    with [_ | _] <- lines,
         "" <- List.last(lines),
         entries = Enum.map(Enum.drop(lines, -1), &manifest_line/1),
         false <- :invalid in entries,
         map = Map.new(entries),
         true <- entries != [] and map_size(map) == length(entries) do
      map
    else
      _ -> :invalid
    end
  end

  def manifest_entries(_), do: :invalid

  defp manifest_line(line) do
    case Regex.run(~r/\A([0-9a-f]{64})  ((?:PROVENANCE|rt\/[A-Za-z0-9._+\/-]+))\z/, line) do
      [_, hex, path] ->
        if String.contains?(path, ["//", "/./", "/../"]), do: :invalid, else: {path, hex}

      _ ->
        :invalid
    end
  end

  defp id?(s), do: Regex.match?(~r/\A[a-zA-Z0-9_-]{1,64}\z/, s)
  defp hex?(s, n), do: byte_size(s) == n and Regex.match?(~r/\A[0-9a-f]+\z/, s)

  ## the real VM (not exercised by unit tests) -----------------------------------------------

  defp real_io(args) do
    parsed = parse_args(args)

    opts =
      case parsed do
        {:ok, o} -> o
        _ -> nil
      end

    rel = rel_apps(:file.consult(~c"#{@rel_dir}/telelem.rel"))

    %{
      args: fn -> parsed end,
      argv_ok: fn -> argv_ok?(opts) end,
      gate: fn -> RuntimeGate.run(rel) end,
      bind: &no_bind/1,
      artifact_ok: fn -> artifact_ok(opts, rel) end,
      trusted_dir: &trusted_dir/0,
      lock: fn -> StoreLock.held(@store_dir) end,
      boot: fn -> boot_checks(opts) end,
      pending_stop: &pending_stop/0,
      pending_down: &pending_down?/2,
      alive: &Process.alive?/1,
      store_start: fn ->
        FileStore.start(
          name: @name,
          dir: @store_dir,
          tenant_id: opts.tenant,
          route_id: opts.route
        )
      end,
      store_fetch: fn -> FileStore.fetch(@name, opts.tenant, opts.route) end,
      store_stop: &store_stop/1,
      monitor: &Process.monitor/1,
      os_pid: &System.pid/0
    }
  end

  defp argv_ok?(nil), do: false

  defp argv_ok?(opts) do
    with {:ok, bin} <- File.read("/proc/self/cmdline") do
      :binary.split(bin, <<0>>, [:global]) == expected_argv(opts) and
        :os.getpid() == ~c"1" and List.to_string(:code.root_dir()) == @otp_root and
        List.to_string(:erlang.system_info(:version)) == @erts and
        :init.get_plain_arguments() == []
    else
      _ -> false
    end
  end

  defp artifact_ok(opts, rel) do
    cond do
      opts == nil or rel == :invalid -> {:refuse, [:artifact_manifest_mismatch]}
      true -> artifact_bytes(opts, rel)
    end
  end

  defp artifact_bytes(opts, rel) do
    with {:ok, mbin} <- read_file(@manifest, :artifact_manifest_mismatch),
         :ok <- expect(sha256(mbin) == opts.artifact_sha256, :artifact_manifest_mismatch),
         %{} = want <- manifest_entries(mbin),
         {:ok, files} <- rt_files(),
         :ok <-
           expect(
             Map.keys(want) |> Enum.sort() == Enum.sort(["PROVENANCE" | files]),
             :artifact_files_mismatch
           ),
         :ok <-
           expect(
             Enum.all?(want, fn {p, h} -> file_sha256(Path.join(@artifact, p)) == h end),
             :artifact_files_mismatch
           ),
         {:ok, prov} <- read_file(@provenance, :artifact_provenance_mismatch),
         :ok <-
           expect(
             String.starts_with?(prov, "commit #{opts.commit}\n"),
             :artifact_provenance_mismatch
           ),
         :ok <- expect(code_from_artifact?(rel), :code_not_artifact) do
      :ok
    else
      :invalid -> {:refuse, [:artifact_manifest_mismatch]}
      {:error, code} -> {:refuse, [code]}
    end
  end

  # Every entry below rt/, as manifest paths ("rt/..."): regular files and directories
  # only (lstat; no symlinks, no other kinds).
  defp rt_files do
    case walk(@rt, "rt") do
      {:ok, files} -> {:ok, files}
      :error -> {:error, :artifact_files_mismatch}
    end
  end

  defp walk(abs, rel) do
    with {:ok, names} <- File.ls(abs) do
      Enum.reduce_while(Enum.sort(names), {:ok, []}, fn n, {:ok, acc} ->
        a = Path.join(abs, n)
        r = rel <> "/" <> n

        case File.lstat(a) do
          {:ok, %File.Stat{type: :regular}} ->
            {:cont, {:ok, [r | acc]}}

          {:ok, %File.Stat{type: :directory}} ->
            case walk(a, r) do
              {:ok, more} -> {:cont, {:ok, more ++ acc}}
              :error -> {:halt, :error}
            end

          _ ->
            {:halt, :error}
        end
      end)
    else
      _ -> :error
    end
  end

  # The code path is exactly the .rel's artifact ebin dirs; every loaded module is
  # preloaded or from the artifact; the bound modules' loaded md5 equals their beam's.
  defp code_from_artifact?(rel) do
    want = Enum.sort(for {a, v} <- rel, do: ~c"#{@rt}/lib/#{a}-#{v}/ebin")

    Enum.sort(:code.get_path()) == want and
      Enum.all?(:code.all_loaded(), fn
        {_, :preloaded} -> true
        {_, f} when is_list(f) -> List.starts_with?(f, ~c"#{@rt}/lib/")
        _ -> false
      end) and
      Enum.all?(@bound_modules, fn {m, dir} ->
        f = ~c"#{@rt}/lib/#{dir}/ebin/#{Atom.to_string(m)}.beam"
        :code.is_loaded(m) == {:file, f} and :beam_lib.md5(f) == {:ok, {m, m.module_info(:md5)}}
      end)
  end

  defp trusted_dir do
    ok =
      PathPolicy.normalized_absolute?(@store_dir) and
        PathPolicy.under?(@store_dir, @sandbox_root) and
        not PathPolicy.denied?(@store_dir, PathPolicy.default_denied_roots()) and
        PathPolicy.safe_root(@sandbox_root) == :ok and
        match?({:ok, _}, PathPolicy.walk_below(@sandbox_root, @store_dir, :directory))

    if ok, do: :ok, else: :error
  end

  defp boot_checks(opts) do
    env = System.get_env()

    with :ok <- BootCheck.env(env, :artifact, @otp_root),
         :ok <- BootCheck.resolver(env),
         {:ok, mi} <- read_file("/proc/self/mountinfo", :mountinfo_unreadable),
         :ok <- BootCheck.mounts(mi, :artifact) do
      BootCheck.inputs_with_material(
        sandbox_root: @sandbox_root,
        boot_dir: @boot_dir,
        store_dir: @store_dir,
        tenant: opts.tenant,
        manifest_sha256: opts.boot_sha256
      )
    end
  end

  @doc false
  # The production close (io.store_stop, every explicit close; header, "Close and
  # deadline"): FileStore.stop/2 on exactly the pid FileStore.start/1 returned (the
  # monitored store, never the registered name), bounded by @store_stop_timeout_ms.
  # :ok only if that process terminated with reason :normal within the bound. A
  # timeout, a dead or never-started pid, another exit reason or a non-pid is :error,
  # which every caller maps to the fixed internal exit 1. Nothing here retries, kills
  # or reopens the store; on a timeout the stop request may stay queued in the store.
  def store_stop(pid) when is_pid(pid) do
    case FileStore.stop(pid, @store_stop_timeout_ms) do
      :ok -> :ok
      _ -> :error
    end
  catch
    _, _ -> :error
  end

  def store_stop(_), do: :error

  @doc false
  def store_stop_timeout_ms, do: @store_stop_timeout_ms

  # The production bind step (io.bind): a constant that ignores the material and binds,
  # opens and sends nothing. It stands where a future listener's bind will run, right
  # after G3.
  defp no_bind(_material), do: :ok

  defp read_file(path, code) do
    case File.read(path) do
      {:ok, bin} -> {:ok, bin}
      _ -> {:error, code}
    end
  end

  defp file_sha256(path) do
    case File.read(path) do
      {:ok, bin} -> sha256(bin)
      _ -> :unreadable
    end
  end

  defp sha256(bin), do: Base.encode16(:crypto.hash(:sha256, bin), case: :lower)
  defp expect(true, _), do: :ok
  defp expect(_, code), do: {:error, code}

  defp write(out) do
    Enum.each(out, fn
      {:stdout, map} -> IO.puts(JSON.encode!(map))
      {:stderr, text} -> IO.puts(:stderr, "route-store: " <> text)
    end)
  end

  defp halt(status), do: System.halt(status)
end
