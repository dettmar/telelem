# Compiled foreground store entry of the runtime artifact (M2a, TEL-015;
# scripts/runtime). scripts/runtime/build compiles the commit's blob of this file, with
# boot_check.ex and store_lock.ex, into the artifact's telelem app. It runs only in the
# artifact VM that artifact_entry.sh starts:
#
#   with-route-store-lock /sbx/store -- erl +sbwt none +sbwtdcpu none +sbwtdio none \
#     +S SCHEDULERS +P PROCESSES -mode embedded -boot_var TELELEM /opt/artifact/rt -boot .../telelem -config .../sys.config \
#     -noinput -s Elixir.RouteStore.Foreground main TENANT ROUTE BOOT_SHA ARTIFACT_SHA COMMIT \
#     [MAX_STREAMS]
#
# init calls main/1 after the boot script; main/1 spawns the runner and returns, so init
# can finish booting. The runner waits (bounded) for init's {started, started}, swaps
# OTP's SIGTERM handler, and then runs sequence/1 (below) on the real VM. It changes no
# Logger or telemetry state, and one application setting: how far OTP `ssl` reads ahead
# (Composition, step 1). It starts one serving composition (step 13.0) and owns its pids.
# With a v1 boot manifest it opens no listener. Only a valid v2 or v3 boot directory makes
# it open one, on 127.0.0.1, for a synthetic rehearsal (below).
# Everything said of v2 below holds for v3 too, except where v3 is named: v3 is v2 plus an
# operator token and the route operations ("Manifest version").
#
# Order (sequence/1). No FileStore call and no route-record access before step 11, and
# no composition before the fetch (step 12) succeeded; the lock wrapper has already
# opened the store directory itself, before the VM:
#   1. closed args (tenant, route, boot-manifest digest, artifact digest, commit,
#      and, only if the operator gave one, the number of streams)                  -> 2
#   2. exact beam.smp argv (/proc/self/cmdline) and PID 1; the numbers of +S and +P are
#      those that this VM has (vm_sizes/1)                                         -> 6
#   3. G1: Telelem.Serve.RuntimeGate against the artifact's .rel                   -> 6
#   4. artifact corroboration: manifest digest, every manifested byte, PROVENANCE
#      commit, code path and loaded code from the artifact. Corroboration only:
#      artifact_entry.sh checked the mounted bytes before erl, and this runs after the
#      code was loaded.                                                            -> 6
#   5. trusted store directory                                                     -> 2
#   6. L1: this OS process holds the store lock (RouteStore.StoreLock)             -> 4
#   7. env, resolver, mounts (BootCheck), then the output sinks: this
#      VM's open fd 2 (stderr_sink/2), then fd 1 (stdout_sink/3), are the null device by
#      stat, not by name, and the event channel ("Output", below) is open (refusals
#      stderr_unexpected and stdout_unexpected, as events only), then the boot inputs
#      (BootCheck.inputs_with_auth/1: summary, material, the validated Sandbox
#      Bindings and the manifest's authentication choice, below), the first read of
#      key material                                                               -> 5
#      v2 and v3, next: this network namespace is loopback-only (loopback_only/2,
#      below), else network_not_loopback                                          -> 6
#      Every version, next: the limits, from what this machine or container has
#      (Telelem.Serve.Sizing), read here once and never again, with the operator's number
#      of streams, if there is one, in place of the slots. A box that is too small or
#      cannot be read is refused, with what would be enough (needs_mib or
#      needs_open_files)                                                          -> 6
#   8. stop pending? -> "stopped", store "not_opened", exit 0, no FileStore call
#   9. L2: the same lock (descriptor, device, inode) still held                    -> 4
#  10. G2: a fresh RuntimeGate pass, immediately before the store; stop pending? as 8
#  11. FileStore.start/1 (it may remove an ordinary recovery temp)                 -> 3
#  12. monitor the returned pid; FileStore.fetch/3; on failure the opened store is
#      closed (below)                                                              -> 3
#  13. pre-bind, only after a successful fetch:
#        0. the composition, which itself opens no listener, once (io.compose, production
#           RouteStore.Foreground.Composition.start/1, above): the exact store pid,
#           tenant, route and the step-7 Bindings, authentication choice and limits
#           (retained, not re-read) -> a spool-free Instance, which may restart its
#           authority, a bounded receipts store, a holder of upstream connections, a
#           switch between the two deployments, a budget for the requests' memory, a
#           Serve.Tree, the Ops.Context over that
#           exact store, the Primary config and inert HTTP plug options. No socket,
#           listener, dial or request. A composition that does not start has stopped what
#           it started itself; then the store close and internal (exit 1), never "ready";
#        a. the lifecycle (the same check as 14 a-d): a pending DOWN of the store's
#           exact monitor or a dead store pid -> the composition stop, then
#           "store_down", exit 1, no store close; a lost component -> the teardown,
#           then internal (exit 1); a stop pending -> "stopped"/"closed" only after
#           the teardown returned :ok (else exit 1). Each skips b and c;
#        b. G3: a fresh RuntimeGate pass (its last read is a fresh Diagnostics.check/0);
#        c. on exactly :ok, at once (no I/O, mailbox read or log in between), the bind
#           step that the manifest's version selected in step 7:
#             v1  io.bind.(material): in production a constant that ignores the
#                 material, returns :ok and binds nothing. Only :ok is accepted;
#             v2 and v3
#                 io.rehearsal_bind.(material, composition's HTTP options, the most client
#                 connections): in production
#                 rehearsal_bind/5, which is Telelem.Serve.Listener.start/5 with this same
#                 gate (b) as the final check, behind a closed admission (below). That
#                 gate runs again, in full, in the listen callback, right before the
#                 listen. Only {:ok, %Listener{}} is accepted; the ctx then owns it.
#      A G3 refusal with known codes (a proper, non-empty list) is the runtime refusal
#      (exit 6); any other G3 result, or any other bind result, is internal
#      (exit 1). Each is reported only after the teardown returned :ok, else
#      internal (exit 1), never "ready". Step 14 runs only when both succeeded.
#  14. the final readiness decision (ready_decision/2), made immediately before the
#      "ready" write with nothing in between, keyed to the exact monitored store
#      (monitor ref and pid) and the composition's exact monitors:
#        a. a pending DOWN of the store's monitor -> the composition stop, then
#           "store_down", exit 1, no "ready";
#        b. the store pid not alive (its DOWN not delivered yet) -> the same;
#        c. a component lost (a pending DOWN of one of its exact monitors, consumed,
#           or a pinned pid not alive) -> the teardown, then internal, exit 1;
#        d. a stop pending -> no "ready"; the teardown, and only if it returned :ok
#           "stopped" with store "closed", exit 0 (else exit 1, no "stopped");
#        e. otherwise "ready" is written next. If that write fails: the teardown, then
#           internal, exit 1.
#      Other messages, including DOWNs of other monitors, are left in the mailbox and
#      do not affect the decision. A stop, store exit or component exit that arrives
#      during a G3 and bind step that both succeeded is caught here.
#  15. "ready": the store is open under the lock and composed. Its `limits` are those of
#      step 7, with what set them (Telelem.Serve.Sizing.to_map/1). v1: listener "none",
#      serving "not_authorized". v2 and v3: listener "bound", listener_port (the port
#      read back from the listener), serving "synthetic_rehearsal" (below). That write may
#      block for any time ("Output", below), so with these two the checks 14a to 14d are
#      made again, with the same outcomes, and only if all still pass does the admission
#      open. Then the "at_limit" process starts ("Output", below), and the
#      foreground loop (await/2): a stop -> the teardown -> "stopped"/"closed" -> exit
#      0 (exit 1 without "stopped" if either part fails); that store's own DOWN -> the
#      composition stop -> "store_down" -> exit 1; the DOWN of one of the
#      composition's or the listener's exact monitors -> the teardown -> internal, exit
#      1. Nothing monitored is restarted, rebound, re-resolved or reselected on any path:
#      there is one composition, one store and at most one listen per VM life. An
#      authority exit alone is not such a loss: its instance restarts it within a limit
#      (Composition), and only the instance's own exit gets here.
#
# Readiness is not atomic. Steps 13a and 14 read the mailbox and the store's liveness
# at one moment each, and G3 is a snapshot of separate reads; a SIGTERM (whose stop
# message the signal handler sends asynchronously) or a store exit can arrive after
# such a read, before or after "ready" is written. Such a later event is handled by
# the loop, so "ready" can be followed at once by "stopped" or "store_down". "ready"
# reports the state at the decision, not a guarantee about any later moment, and
# nothing here can make it one. G3 and the bind step run while the store is open,
# the route record has been read and the composition runs; neither touches the store
# or the composition. A G3 pass binds nothing and authorizes nothing. The composition
# is not an authorization either: with v1 its HTTP options are held by no listener.
#
# Manifest version. It alone selects these things, together: v1 refuses every credential
# and binds nothing; v2 names the SHA-256 of one rehearsal client token (Composition
# header) and selects the listener; v3 also names that of a second, different token, the
# operator's, and switches on the route operations, POST /v1/ops/{plan,apply,read}, the
# same three as MCP tools, POST /v1/mcp, and the static operator page, GET /v1/ui, which
# anyone who reaches the listener can load and which holds no route data. No argument,
# flag or environment variable does, and anything but these three versions is refused in
# step 7. A token itself is never a boot input. Its digest goes only to the composition:
# not to the ctx beside it, the bind step, the ready event or any output. So "ready" does
# not tell v3 from v2, except by the manifest's digest.
#
# Route changes (v3). An operator's apply is this VM's one way to write the route record:
# one compare-and-write of `preferred` in the store of step 11, which serving reads for
# each request. If the store cannot finish a write it stops, and that is store_down
# (step 15): the VM ends, with any open stream. An apply whose reply was lost, by that or
# by a stop, may have been written: read back after the next start.
#
# Synthetic rehearsal. "synthetic_rehearsal" names what v2 and v3 are for: throwaway
# credentials and synthetic data on container loopback. It grants nothing, it is not a serving
# authorization, and this VM cannot tell whether the data really is synthetic: that is
# the operator's duty, and each run needs its own authorization.
#
# Admission (v2 and v3). The listener is bound before "ready", so its plug asks one cell
# first (RouteStore.Foreground.Admission): closed until "ready" was written and everything was
# checked once more (step 15), then open, then ended for good by the SIGTERM handler
# itself, before it queues the stop, or by any teardown, before the listener's stop. A
# SIGTERM that comes first wins: the cell then never opens. While it is not open every
# request gets the fixed 503 `unavailable`, with nothing of it checked, authenticated,
# read or dispatched. A request admitted before the end is not cut off by it; the
# listener's bounded stop is its only limit. TLS handshakes and Bandit's own replies to
# malformed HTTP are not requests here and are not gated.
#
# Network. launch runs this container with --network none and publishes no port. v2 and v3
# check what this VM can see of that, before the store opens (loopback_only/2): `lo` is up
# and every other interface is down. A bridged or host-network container has another
# interface up, so it is refused, and without one a published port has nothing to forward
# to. It is a check at one moment. It cannot see docker's own settings, or another
# container that joined this network namespace: that one reaches the listener, as the
# rehearsal client must. The listener binds 127.0.0.1 whatever this check saw.
#
# Material. Step 7 also returns the validated downstream cert DER and key PEM entry
# {tag, der} (BootCheck.inputs_with_auth/1; never re-read by path). The runner
# keeps it as a separate argument from step 7 to the bind step 13c and passes it only
# there, only after an exact fresh G3 :ok. It is not in the readiness ctx, the
# composition, the ready event, the foreground loop, any output or the store; a
# refusal or skip before 13c never passes it on, and a refused bind result is
# discarded for the fixed internal output. With v2 or v3 the listener's SNI holder process
# keeps it until the listener stops. This is scoping only: the bytes stay in
# this VM's memory until garbage collected; nothing here zeroizes them or defeats VM
# introspection. The step-7 Sandbox Bindings (deployment targets with the pinned
# fixture CA certificates; no key material) are a separate value that goes only to
# the composition (13.0), which keeps it in its Ingress config.
#
# Close and deadline. Every decided exit after step 11 except store_down closes the
# store first (a raise in the runner is internal, exit 1, without a close; the VM
# halts). Every such close (steps 12, 13.0, 13a, 13 after G3 or the bind step, 14c-d
# and the loop) ends with the same call, store_stop/1: FileStore.stop/2 on exactly the pid
# FileStore.start/1 returned (the one step 12 monitors, not the registered name),
# with the fixed timeout @store_stop_timeout_ms (5000 ms). A close that returned :ok
# within it keeps the decision it closes for. A timeout, or any other result (a dead
# pid, an exit reason other than :normal), is the fixed internal output and exit 1:
# no "stopped", and no retry, kill or reopen; the VM halts right after that output. A
# timed-out close means only that the store did not terminate within the bound: the
# stop request may still be queued in the store when the VM halts, and the timeout
# proves neither that the store's file I/O is quiescent nor that anything was rolled
# back (with v3 an operator's compare-and-write may be what the store was doing).
#
# Once the composition started (13.0), every such close is the teardown instead: the
# composition's own bounded stop (io.comp_stop, Composition.stop/1: the tree root, the
# switch, the connection holder, the receipts store, then the instance, at most 1000 ms
# each and 250 ms each for the switch and the holder) and then store_stop/1, each called
# exactly once whatever the other returned. The decision survives only if both returned
# :ok; otherwise the fixed internal output, exit 1. On store_down the composition is stopped the same way (its
# result does not change store_down) and the store is not closed. At most
# 3 x 1000 + 2 x 250 + 5000 ms.
#
# A listener in the ctx (step 13c; v2 and v3) is stopped before the
# composition on each of these paths (Listener.stop/1, at most 1000 + 250 ms more, so
# 9750 ms in all, and with at most 200 ms for the last event ("Output", below) 9950 ms, under
# a 10 s host stop budget), with the same rule: its failure is
# internal, except on store_down. A connection still draining after the 1000 ms (Thousand
# Island allows 15 s) is such a failure. Its exact monitors count as the composition's do
# in steps 14c and 15.
#
# Runner loss. The store, the composition and a listener are not linked to the runner. If
# it dies without reaching the halt (for example killed), the fence that the listener's
# owner module spawned before its listen halts this VM at once: exit 1, no event, no store
# close, the listen socket and the store lock released with the process. The runner
# monitors that fence as one of the listener's exact monitors, as it does the process that
# owns the listen socket, so the loss of either is the listener's loss above. There is no
# fence without a listener, so none with v1: a runner lost there, or with v2 or v3 before the
# bind step, leaves a VM that listens on nothing and still holds the store lock, and
# recovery is manual (below).
#
# Nothing in this VM bounds the composition's starts, G3 or either bind step, and the host
# launcher (scripts/route-store/launch boot-artifact) has no startup deadline: it execs
# the docker client and never stops or removes the container by itself. The caller must
# apply its own deadline; if that passes before "ready" or a terminal event, or the
# client dies, the outcome is unconfirmed (the container may still run and hold the
# store lock) and recovery is manual (launch header). A stop that ends in SIGKILL may
# keep a close from running or finishing, and nothing reports which; the disk is the
# only truth.
#
# Exit status: 0 stopped; 2 usage or store-directory contract; 3 store refused; 4 lock
# not held; 5 boot check refused (op "boot"); 6 runtime refused (op "runtime"); 1
# internal, or, only with a listener, runner loss (above; no event). A stop whose
# "stopped" could not be written is exit 1, not 0; any other status is kept without its
# event. Exit 0 is never readiness: a SIGTERM before the handler swap goes to OTP's
# default handler (init:stop) and the VM may exit 0 with no event at all. Only the
# "ready" event means ready, and it does not authorize serving. A boot that never
# reaches main/1 is not bounded here; the caller needs its own startup deadline.
#
# Output. Fixed: JSON events with closed-set codes and digests, and fixed "route-store:"
# lines on stderr. artifact_entry.sh (its step 5) makes fds 1 and 2 /dev/null before this
# VM starts and keeps the container's stdout, a pipe, only as fd 3: the event channel. So
# what writes to standard output or error stays in the container: IO, Logger,
# erlang:display, the emulator's own messages, a NIF's printf. "stdout" elsewhere in this
# file means that channel. The runner opens it once (open_events/1) and writes every event up
# to and including "ready" (write/2). After that the "at_limit" process and the one that writes
# the last event each open it for themselves. Each event is one synchronous raw
# :file.write, of one complete line of at
# most PIPE_BUF bytes including its newline. The kernel puts such a line into the pipe
# whole or not at all. There is no queued delivery, and no retry after a reported failure.
# So :ok means that the whole line is in the pipe (not that anyone read it), and an error
# means that none of it is or will be; that writer's channel is then closed for good.
#
# "at_limit" (v2 and v3) says how many requests were refused because the gateway is full,
# and by which limit (Telelem.Serve.AtLimit): `refused` since the last such event, and
# `refused_total` since the start. Its process looks once a second and writes one if any was
# refused, but never within @at_limit_every_ms (a minute) of the last one, a stop included:
# what was refused since then is not reported. It is the only repeated event. Over hours
# these lines can fill the pipe of a reader that no longer reads. That blocks only their own
# process, whose loss ends nothing and is not reported.
#
# The last event waits for nothing but room for its own line, and for that at most
# @last_event_ms (200 ms). Without it, a stop is exit 1, as after any "stopped" that could
# not be written. The halt waits for no blocked write. "stopped" is the last lifecycle event,
# not always the last line: an "at_limit" that is already waiting for a slow reader may follow
# it, if that reader makes room before the halt. Killing its process first does not take back
# such a write. So a consumer must go by the event itself and not by the order of the lines.
#
# Limits: a full pipe whose reader is alive but does not read blocks the runner in the write
# of "ready", with no deadline, and a stop waits with it. (Nothing was written before, and a
# pipe normally holds 64 KiB.) Not covered: code in this VM that writes to fd 3 on
# purpose, or a native fault that does. The stderr lines are not forwarded: the usage,
# store-directory and lock refusals (exit 2, 2, 4), which have no event, are visible only
# as their exit status.

defmodule RouteStore.Foreground.Signals do
  @moduledoc false
  # Replaces erl_signal_handler: SIGTERM -> end the admission, then an orderly stop
  # request to the runner; SIGQUIT and SIGUSR1 keep OTP's default (halt) behavior.
  # State: {runner, admission cell}.
  @behaviour :gen_event

  alias RouteStore.Foreground.Admission

  @impl true
  def init({{_runner, _admission} = state, _old_handler_state}), do: {:ok, state}

  @impl true
  def handle_event(:sigterm, {runner, admission} = state) do
    Admission.close(admission)
    send(runner, {:stop, :sigterm})
    {:ok, state}
  end

  def handle_event(:sigquit, _state), do: :erlang.halt()
  def handle_event(:sigusr1, _state), do: :erlang.halt(~c"Received SIGUSR1")
  def handle_event(_other, state), do: {:ok, state}

  @impl true
  def handle_call(_req, state), do: {:ok, :ok, state}

  @impl true
  def handle_info(_msg, state), do: {:ok, state}
end

defmodule RouteStore.Foreground.Admission do
  @moduledoc false
  # Whether the rehearsal listener's requests are served (file header, "Admission"): one
  # atomics cell, closed -> open -> ended. Ended is final, also from closed.

  alias Telelem.Serve.HTTP

  @closed 0
  @open 1
  @ended 2

  def new, do: :atomics.new(1, signed: false)

  # Only from closed; :error once ended.
  def open(cell) do
    case :atomics.compare_exchange(cell, 1, @closed, @open) do
      :ok -> :ok
      _ -> :error
    end
  end

  def close(cell), do: :atomics.put(cell, 1, @ended)

  # The listener's plug: one read of the cell, then the composition's HTTP options or the
  # fixed 503.
  def call(conn, {cell, http}) do
    if :atomics.get(cell, 1) == @open, do: HTTP.call(conn, http), else: HTTP.unavailable(conn)
  end
end

defmodule RouteStore.Foreground.Composition do
  @moduledoc false
  # Serving composition, owned by the foreground runner (step 13, RouteStore.Foreground
  # header; the listener is not part of it). Nothing here opens a socket, starts a
  # listener, dials, runs a request or touches a file; nothing is registered by name.
  #
  # start/1 (in the runner, after the locked FileStore fetch, before the fresh G3), in
  # this order; the first failure stops what was started (stop order, below) and returns
  # :error:
  #   0. the spec: the exact FileStore pid, the tenant and route, the Sandbox
  #      Bindings that BootCheck already validated (retained, never re-read: only the
  #      pure Bindings.check/1 runs on them), with bindings.tenant_id == tenant, and
  #      the limits of step 7 (a Telelem.Serve.Sizing), which size every component below, and
  #      BootCheck's authentication choice, which gives the one callback:
  #        :deny_all                  deny_all/1;
  #        {:bearer_sha256, digest}   Telelem.Serve.Bearer over that one 32-byte digest
  #                                   (constant-time comparison), as the tenant's
  #                                   @client_subject with @client_permissions only
  #                                   (:dispatch and :receipt_read); a token shorter
  #                                   than @min_token_chars is refused;
  #        {:bearer_sha256, client, operator}   the same, plus the operator's digest, as
  #                                   the tenant's @operator_subject with
  #                                   @operator_permissions only (:route_read and
  #                                   :route_write). Equal digests are a failure.
  #      Any other choice is a failure. Nothing here logs a credential;
  #   1. Telelem.Wire.Upstream.limit_read_ahead/0, a setting of the whole VM that only
  #      later TLS connections take up: so here, before the listener and any upstream
  #      connection. Then a spool-free Telelem.Instance (authority_spool:
  #      :none_sandbox_rehearsal, no spool_dir, no worker is ever started) that may restart
  #      its authority up to @authority_restarts times within @authority_restart_s seconds;
  #   2. that instance's handle (two calls, 5000 ms each);
  #   3. a bounded Telelem.Receipts.Store (mode :sandbox, receipts_opts/1);
  #   4. a Telelem.Wire.Holder under its own supervisor (Holder.start_supervisor/1), which
  #      keeps upstream connections between requests, then a Telelem.Serve.Switch,
  #      which sends new requests to the backup while the preferred deployment keeps
  #      failing, then a Telelem.Wire.BodyBudget, the memory that all requests may use
  #      together, then a Telelem.Serve.Tree root;
  #   5. Telelem.Ops.Context {mode :sandbox, store {FileStore, exact pid}, revisions
  #      Telelem.Route.Revision}; Ingress.config/1 with the retained bindings, the
  #      step-0 callback, the switch and max_attempts: 2 (a route revision with two
  #      attempts and fallback_on_refusal gets one backup, only after a proved connect
  #      refusal or a complete 429 or 503, or with retry_failures after most other failures
  #      before any output reaches the client; a one-attempt revision gets none), and a body of at most 1 MiB, or 16 MiB
  #      on a long route, or less there if the box is too small for that; Primary.config/1 over that instance handle and
  #      the exact receipts store, tree root, holder supervisor and body budget (it resolves
  #      the tree pins once and the canonical producer); the result must name exactly those;
  #   6. Telelem.Serve.HTTP.init/1 over that config, with the receipt read route under
  #      @receipts_path (it pins the same receipts store): plug options that nothing
  #      here runs a request through. Only the v2 and v3 bind step gives them to a listener (a
  #      request without an accepted credential gets :unauthenticated before any route or
  #      receipt read). They also hold the counts of the requests that are refused because
  #      the gateway is full (Telelem.Serve.AtLimit). The @client_subject principal can read
  #      its own tenant's receipts; the store answers another tenant's request as it does a missing one. Only with an
  #      operator are the route operations on, under @ops_path and as MCP tools at
  #      @mcp_path, over the step-5 context, and the page that calls them at @ui_path;
  #      otherwise their paths are a 404 like any unknown one;
  #   7. Telelem.Wire.Upstream.collect_early/0, a setting of the whole VM that every
  #      later process gets: those of the streams, but also the listener with its socket's
  #      owner, SNI holder and fence, and a component that is restarted, such as a successor
  #      of the authority. The components above, some of which have large heaps, do not.
  #
  # PID ownership: each component is started linked with trap_exit set only for the
  # duration of start/1, then unlinked at once and monitored; any EXIT message of a
  # started pid is flushed and the earlier trap_exit flag restored before start/1
  # returns. The runner therefore keeps no link to any component, and a component exit
  # reaches it only as the DOWN of an exact monitor: of the instance, the receipts store,
  # the tree root, either pinned branch or the body budget. None of these is ever restarted,
  # re-resolved or reselected: the tree allows zero restarts, the other two have no
  # supervisor. A new body budget would not know what the requests in progress hold, and
  # without one every request gets a 503.
  #
  # The holder and the switch are the exceptions: they have no monitor, and
  # losing one is no loss here, and no event says so. The holder's supervisor restarts it, at most 3 times
  # within 60 seconds; after that this VM opens a new upstream connection for every attempt.
  # Nothing restarts the switch, which only owns a table that the requests use themselves:
  # without it every request goes to the preferred deployment first.
  #
  # Authority loss: the instance starts a successor, and nothing here acts on it. Every
  # request pins the authority that is current when it enters, before its body is read,
  # and never moves to a successor (Telelem.Serve.Primary, "Authority successor"). The
  # successor starts from the instance's ledger: it releases holds that were never
  # dispatched, keeps the units of dispatched ones, and refuses every earlier grant. So
  # a restart forgets no dispatch. The receipts store is not touched. One
  # exit beyond the limit takes the instance down: a loss like any other above. The limit
  # is a rate, not a total for the VM's life.
  #
  # stop/1: GenServer.stop/3 (:normal) on exactly the tree root, then the switch, the holder's
  # supervisor, the receipts store and the instance (reverse start order; the body budget,
  # after the tree root, has nothing to finish and is killed, without a wait), each
  # bounded by @stop_timeout_ms (1000 ms; the switch's and the holder's by
  # @optional_stop_ms, 250 ms; a timeout kills nothing). :ok only if every stop returned
  # :ok and every pinned pid is dead afterwards; a component that is already dead is not
  # stopped and makes the result :error, except the switch, the holder's supervisor and the
  # body budget, which only have to be dead. Every monitor is then removed with its DOWN flushed. At most
  # 3 x 1000 + 2 x 250 ms; the store close that follows has its own bound
  # (5000 ms, file header). The tree goes first, so no attempt can give a connection back
  # to a holder that stops. The holder's idle connections close with it: OTP `ssl` sees
  # its exit. That, and a connection it was already closing, is not waited for.
  # The stop timeout of a host-side `docker stop` is not coordinated with either.
  #
  # lost?/1: consumes a pending DOWN of any exact monitor, else checks liveness; true
  # if any pinned pid is gone. Never waits.
  #
  # Not bounded here: the component starts themselves (local, in-memory inits) and
  # Primary.config/1's own bounded calls (5 s each). No startup deadline
  # covers them (file header).

  alias Telelem.Instance
  alias Telelem.Ops.{Context, FileStore}
  alias Telelem.Receipts.Store
  alias Telelem.Route.Revision
  alias Telelem.Sandbox.Bindings
  alias Telelem.Serve.{AtLimit, Bearer, HTTP, Ingress, Primary, Sizing, Switch, Tree}
  alias Telelem.Serve.Tree.Pins
  alias Telelem.Wire.{BodyBudget, Holder, Limits, Upstream}

  # No Inspect override: the only non-pid field, http, is a Telelem.Serve.HTTP.Opts,
  # whose own Inspect shows only the path. It holds no TLS material.
  @enforce_keys [:instance, :receipts, :holder, :switch, :bodies, :tree, :http, :monitors]
  defstruct @enforce_keys

  @type t :: %__MODULE__{
          instance: pid(),
          receipts: pid(),
          holder: pid(),
          switch: pid(),
          bodies: pid(),
          tree: Pins.t(),
          http: HTTP.Opts.t(),
          monitors: %{reference() => pid()}
        }

  @path "/v1/chat/completions"
  @receipts_path "/v1/receipts"
  @stop_timeout_ms 1_000
  # Shorter, so that the whole stop stays under 10 s (file header). The switch, the holder
  # and its supervisor never wait for anything.
  @optional_stop_ms 250
  @call_timeout_ms 5_000
  # For synthetic loopback runs only. Nothing here limits what a real provider key could
  # spend: that needs its own decision first. At most `limits.slots` attempts hold a slot at
  # once. A request past that is refused at admission (503), not queued. Normally the body
  # budget has refused it before, since each request takes at least the memory that one slot
  # was counted with. A slot is free again once the attempt's owner
  # process has exited. A refused primary gives its slot back before its backup asks for
  # one, so with every other slot taken another request can get it first: the call is then
  # refused too, with nothing sent. Units count dispatches and cap nothing: @request_units for each attempt. A refused
  # primary gives its unit back. A dispatched attempt keeps it whatever its outcome, also
  # across an authority restart: nothing here settles, reconciles or refunds it. Volatile:
  # a new VM counts from zero and knows nothing of an earlier one's exposure.
  @request_units 1
  # Finished grants the ledger keeps one by one, for inspecting a fault; older ones only
  # as totals, with their units still held. Needs a new op id for every reservation: the
  # coordinator (Telelem.Handoff) makes a fresh reference for each one.
  @keep_closed 64
  # Telelem.Instance's own defaults, stated because the foreground relies on them.
  @authority_restarts 3
  @authority_restart_s 5
  @client_subject "rehearsal-client"
  @client_permissions [:dispatch, :receipt_read]
  @operator_subject "rehearsal-operator"
  @operator_permissions [:route_read, :route_write]
  @ops_path "/v1/ops"
  @mcp_path "/v1/mcp"
  @ui_path "/v1/ui"
  # The shortest token68 (an alphabet of 68 characters) that can carry 128 bits. A
  # length, not entropy.
  @min_token_chars 22

  @doc false
  def stop_timeout_ms, do: @stop_timeout_ms

  @doc false
  def authority_restarts, do: @authority_restarts

  @doc false
  # The authentication callback for :deny_all: every credential is refused, unread.
  def deny_all(_auth_input), do: :denied

  defp authenticate(:deny_all, _tenant), do: {:ok, &__MODULE__.deny_all/1}

  defp authenticate({:bearer_sha256, digest}, tenant),
    do: Bearer.new([client(digest, tenant)], @min_token_chars)

  # Bearer refuses two entries with the same digest.
  defp authenticate({:bearer_sha256, digest, operator}, tenant) do
    entries = [
      client(digest, tenant),
      {operator, tenant, @operator_subject, @operator_permissions}
    ]

    Bearer.new(entries, @min_token_chars)
  end

  defp authenticate(_auth, _tenant), do: :error

  defp client(digest, tenant), do: {digest, tenant, @client_subject, @client_permissions}

  # The route operations' HTTP options: only for an authentication with an operator.
  defp ops({:bearer_sha256, _client, _operator}),
    do: [ops: @ops_path, mcp: @mcp_path, ui: @ui_path]

  defp ops(_auth), do: []

  @doc false
  # The production starters (each start_link/1); tests may substitute any of them.
  def starters do
    %{
      instance: &Instance.start_link/1,
      receipts: &Store.start_link/1,
      holder: &Holder.start_supervisor/1,
      switch: &Switch.start_link/1,
      bodies: &BodyBudget.start_link/1,
      tree: &Tree.start_link/1
    }
  end

  # What each component gets of the limits. Of the receipts store's two, an event past the
  # first is dropped and marked, and the request goes on; past the second, finished requests
  # lose their events, before any open one does.
  defp receipts_opts(limits),
    do: [mode: :sandbox, max_pending: limits.pending, max_retained: limits.retained]

  # An operator's own number of streams is kept here too, so that what is above it is refused
  # before its body is read and leaves no receipt. The slots alone would refuse it after that.
  defp bodies_opts(limits) do
    opts = [limit: limits.requests, large: limits.large, stream: limits.stream]
    if limits.slots_set_by == :max_streams, do: [{:shares, limits.slots} | opts], else: opts
  end

  defp instance_opts(tenant, route, limits) do
    [
      id: :telelem_listener_disabled,
      scope: %{tenant: tenant, route: route},
      limits: %{slots: limits.slots, units: :infinity},
      keep_closed: @keep_closed,
      authority_spool: :none_sandbox_rehearsal,
      reserve_ttl: nil,
      max_restarts: @authority_restarts,
      max_seconds: @authority_restart_s
    ]
  end

  @doc false
  # {:ok, %Composition{}} or :error (after the bounded stop of whatever was started).
  def start(spec, starters \\ starters())

  def start(
        %{store: store, tenant: tenant, route: route, bindings: b, auth: auth, limits: limits},
        %{} = starters
      )
      when is_pid(store) and is_binary(tenant) and is_binary(route) and
             is_struct(limits, Sizing) do
    with true <- Bindings.check(b) == :ok and b.tenant_id == tenant and Revision.id?(route),
         {:ok, authenticate} <- authenticate(auth, tenant) do
      started(store, {tenant, route, limits}, {b, authenticate, ops(auth)}, starters)
    else
      _ -> :error
    end
  end

  def start(_spec, _starters), do: :error

  # b_auth: {bindings, authentication callback, HTTP options for the route operations};
  # the first two only for Ingress.config/1.
  defp started(store, scope, b_auth, starters) do
    :ok = Upstream.limit_read_ahead()
    old = Process.flag(:trap_exit, true)
    result = steps(store, scope, b_auth, starters, %{pids: [], monitors: %{}})
    acc = elem(result, tuple_size(result) - 1)
    flush_exits(acc.pids)
    Process.flag(:trap_exit, old)

    case result do
      {:ok, comp, _acc} ->
        :ok = Upstream.collect_early()
        {:ok, comp}

      {:error, acc} ->
        _ = stop_pids(acc.pids, acc.monitors)
        :error
    end
  end

  # {:ok, comp, acc} or {:error, acc}. Every step is contained, so acc always holds every
  # pid started so far (most recent first: the stop order; the holder's and the switch's as
  # {:optional, pid}, the body budget's as {:kill, pid}) and every monitor.
  defp steps(store, {tenant, route, limits}, b_auth, starters, acc) do
    with {:ok, inst, acc} <- launch(starters.instance, instance_opts(tenant, route, limits), acc),
         {:ok, handle} <- handle(inst, acc),
         {:ok, rcpt, acc} <- launch(starters.receipts, receipts_opts(limits), acc),
         {:ok, holder, acc} <- launch(starters.holder, [max_idle: limits.kept], acc, :optional),
         {:ok, switch, acc} <- launch(starters.switch, [], acc, :optional),
         {:ok, bodies, acc} <- launch(starters.bodies, bodies_opts(limits), acc, :kill),
         {:ok, root, acc} <- launch(starters.tree, [], acc) do
      parts = {handle, rcpt, {holder, switch, bodies}, root}
      configured(store, {route, limits.max_body}, b_auth, parts, acc)
    end
  end

  defp configured(store, route_max, {_b, _authenticate, ops} = b_auth, parts, acc) do
    {handle, rcpt, {holder, switch, bodies}, _root} = parts

    with {:ok, cfg} <- primary(store, route_max, b_auth, parts),
         {:ok, http} <- http(cfg, ops) do
      acc = acc |> watch(cfg.tree.coordinators) |> watch(cfg.tree.guards)

      {:ok,
       %__MODULE__{
         instance: handle.sup,
         receipts: rcpt,
         holder: holder,
         switch: switch,
         bodies: bodies,
         tree: cfg.tree,
         http: http,
         monitors: acc.monitors
       }, acc}
    else
      _ -> {:error, acc}
    end
  end

  # A local pid is unlinked at once, and monitored unless its loss is no loss here (:optional).
  # Any other result, or a raise, throw or exit of the starter, is a failure.
  defp launch(start, opts, acc, kind \\ :pinned) do
    case contained(fn -> start.(opts) end) do
      {:returned, {:ok, pid}} when is_pid(pid) and node(pid) == node() ->
        Process.unlink(pid)
        acc = if kind == :optional, do: acc, else: watch(acc, pid)
        {:ok, pid, %{acc | pids: [if(kind == :pinned, do: pid, else: {kind, pid}) | acc.pids]}}

      _ ->
        {:error, acc}
    end
  end

  # The handle of exactly the instance started above.
  defp handle(inst, acc) do
    case contained(fn -> Instance.handle(inst, @call_timeout_ms) end) do
      {:returned, %Instance{sup: ^inst} = handle} -> {:ok, handle}
      _ -> {:error, acc}
    end
  end

  defp primary(store, {route, max_body}, {b, authenticate, _ops}, {handle, rcpt, more, root}) do
    {holder, switch, bodies} = more

    ingress = [
      authenticate: authenticate,
      context: %Context{mode: :sandbox, store: {FileStore, store}, revisions: Revision},
      bindings: b,
      route_id: route,
      max_attempts: 2,
      deadline_ceiling_ms: Ingress.max_ceiling_ms(),
      max_body_bytes: BodyBudget.free_bytes(),
      # D-062. Only here is a body above 1 MiB allowed at all. No larger one could ever get
      # its share, so it is a 413 and not a 503.
      long_body_bytes: max_body,
      clock: {Telelem.Instance.SystemClock, nil},
      switch: switch
    ]

    primary = [
      authority: handle,
      store: rcpt,
      holder: holder,
      bodies: bodies,
      tree: root,
      units: @request_units,
      limits: Limits.new(max_request_body: max_body),
      coordinator_ms: 5_000,
      grace_ms: 5_000,
      activation_ms: 5_000
    ]

    with {:returned, {:ok, ing}} <- contained(fn -> Ingress.config(ingress) end),
         {:returned, {:ok, %Primary.Config{} = cfg}} <-
           contained(fn -> Primary.config([{:ingress, ing} | primary]) end),
         true <- cfg.authority == handle and cfg.store == rcpt and cfg.tree.root == root,
         true <- cfg.holder == holder and :ets.info(cfg.ingress.switch, :owner) == switch,
         true <- cfg.bodies == bodies do
      {:ok, cfg}
    else
      _ -> :error
    end
  end

  defp http(cfg, ops) do
    opts = [primary: cfg, path: @path, requester: [], receipts: @receipts_path]
    opts = opts ++ [at_limit: AtLimit.new()] ++ ops

    case contained(fn -> HTTP.init(opts) end) do
      {:returned, %HTTP.Opts{} = opts} -> {:ok, opts}
      _ -> :error
    end
  end

  defp watch(acc, pid), do: %{acc | monitors: Map.put(acc.monitors, Process.monitor(pid), pid)}

  # Only the EXIT messages of exactly the pids this call started.
  defp flush_exits(pids) do
    for p <- pids, pid = pid(p) do
      receive do
        {:EXIT, ^pid, _} -> :ok
      after
        0 -> :ok
      end
    end

    :ok
  end

  @doc false
  # The bounded stop of a started composition (see above): :ok or :error.
  def stop(%__MODULE__{tree: %Pins{root: root}} = c) do
    optional = [{:kill, c.bodies}, {:optional, c.switch}, {:optional, c.holder}]
    stop_pids([root] ++ optional ++ [c.receipts, c.instance], c.monitors)
  end

  def stop(_), do: :error

  # pids in stop order. Every monitor in mons is removed (DOWN flushed) at the end.
  defp stop_pids(pids, mons) do
    stops = Enum.map(pids, &stop_one/1)
    gone = Enum.all?(Map.values(mons) ++ Enum.map(pids, &pid/1), &(not Process.alive?(&1)))
    for ref <- Map.keys(mons), do: Process.demonitor(ref, [:flush])
    if gone and Enum.all?(stops, &(&1 == :ok)), do: :ok, else: :error
  end

  # Its loss is no fault, so only that it is gone counts, which stop_pids/2 checks.
  defp stop_one({:optional, pid}) do
    _ = if Process.alive?(pid), do: stop_within(pid, @optional_stop_ms)
    :ok
  end

  # The body budget has nothing to finish, also if it was lost before: that is reported by its
  # DOWN or lost?/1, not here. No wait: a later Process.alive?/1 from here sees the kill.
  defp stop_one({:kill, pid}) do
    Process.exit(pid, :kill)
    :ok
  end

  defp stop_one(pid),
    do: if(Process.alive?(pid), do: stop_within(pid, @stop_timeout_ms), else: :error)

  defp stop_within(pid, ms) do
    case contained(fn -> GenServer.stop(pid, :normal, ms) end) do
      {:returned, :ok} -> :ok
      _ -> :error
    end
  end

  defp pid({_kind, pid}), do: pid
  defp pid(pid), do: pid

  @doc false
  # True if any exact monitored pid is gone: a pending DOWN of its monitor (consumed),
  # or not alive. Never waits; touches no other message.
  def lost?(%__MODULE__{monitors: mons}) do
    Enum.any?(mons, fn {ref, pid} ->
      receive do
        {:DOWN, ^ref, :process, ^pid, _} -> true
      after
        0 -> false
      end
    end) or Enum.any?(Map.values(mons), &(not Process.alive?(&1)))
  end

  def lost?(_), do: true

  defp contained(fun) do
    {:returned, fun.()}
  catch
    _, _ -> :failed
  end
end

defmodule RouteStore.Foreground do
  @moduledoc false

  alias RouteStore.{BootCheck, StoreLock}
  alias RouteStore.Foreground.{Admission, Composition}
  alias Telelem.Ops.FileStore
  alias Telelem.Route.Revision
  alias Telelem.Sandbox.{Bindings, PathPolicy}
  alias Telelem.Serve.{AtLimit, HTTP, Listener, RuntimeGate, Sizing}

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

  # The event channel (header, "Output"): the container's stdout, as artifact_entry.sh
  # hands it over. A line of at most @max_line bytes (Linux PIPE_BUF) is atomic in a pipe.
  @events_path "/proc/self/fd/3"
  @max_line 4096
  @s_ififo 0o010000

  # Header, "Output": the least time between two "at_limit" events, how often the counts are
  # looked at, and how long the runner waits for its last event ("Close and deadline").
  @at_limit_every_ms 60_000
  @at_limit_look_ms 1_000
  @last_event_ms 200

  # The output sinks (step 7): this VM's fds 1 and 2 must be the Linux null device, 1:3
  # (st_rdev as the kernel encodes it: minor & 0xff | major << 8), a character device.
  @stdout_fd "/proc/self/fd/1"
  @stderr_fd "/proc/self/fd/2"
  @null_dev "/dev/null"
  @null_rdev 0x103
  @s_ifmt 0o170000
  @s_ifchr 0o020000

  # The network check (v2 and v3): interface names, and each one's flags in hex.
  @net_dev "/proc/self/net/dev"
  @net_class "/sys/class/net"
  @iff_up 0x1
  @iff_loopback 0x8

  # The rehearsal listener's port: 0, so the kernel assigns a free one. "ready" reports it.
  @rehearsal_port 0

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
    {Telelem.Serve.Listener, "telelem-0.1.0"},
    {Telelem.Serve.Listener.SNI, "telelem-0.1.0"},
    {Telelem.Serve.OneShotSSL, "telelem-0.1.0"},
    {Telelem.Serve.OneShotSSL.Permit, "telelem-0.1.0"},
    {Telelem.Serve.Bearer, "telelem-0.1.0"},
    {RouteStore.Foreground, "telelem-0.1.0"},
    {RouteStore.Foreground.Signals, "telelem-0.1.0"},
    {RouteStore.Foreground.Admission, "telelem-0.1.0"},
    {RouteStore.Foreground.Composition, "telelem-0.1.0"},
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
    :code_not_artifact,
    :network_not_loopback
  ]

  @doc false
  def runtime_codes, do: @runtime_codes ++ Sizing.codes() ++ RuntimeGate.codes()

  ## entry -------------------------------------------------------------------------------

  @doc false
  # Called by init (-s): spawn the runner and return at once, so init can finish.
  def main(args) do
    _ = spawn(fn -> runner(args) end)
    :ok
  end

  defp runner(args) do
    events = open_events(@events_path)
    write = &write(events, &1)
    admission = Admission.new()

    try do
      case wait_started(@wait_polls) do
        :ok ->
          install_signals(self(), admission)
          io = real_io(args, events, write, admission)
          finish(sequence(io), io)

        :timeout ->
          finish({:exit, 6, runtime_refusal([:boot_not_started])}, %{write: write})
      end
    catch
      _, _ ->
        # No teardown here (header): a listener, if any, ends with the halt.
        Admission.close(admission)
        finish({:exit, 1, internal()}, %{write: write})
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
  defp install_signals(runner, admission) do
    :ok =
      :gen_event.swap_handler(
        :erl_signal_server,
        {:erl_signal_handler, :swap},
        {RouteStore.Foreground.Signals, {runner, admission}}
      )

    true = :erl_signal_handler not in :gen_event.which_handlers(:erl_signal_server)
    :ok
  end

  # write never raises, so the halt always follows.
  defp finish({:exit, status, out}, io), do: status |> exit_status(io.write.(out)) |> halt()

  defp finish({:opened, ctx}, io) do
    case publish(ctx, io) do
      :published -> loop(ctx, io, start_at_limit(@events_path, ctx.comp.http.at_limit))
      other -> finish(other, io)
    end
  end

  @doc false
  # Exit 0 is only for a "stopped" that was written.
  def exit_status(0, written) when written != :ok, do: 1
  def exit_status(status, _written), do: status

  @doc false
  # The readiness decision and the "ready" write are adjacent: nothing runs between
  # ready_decision/2 returning {:publish, event} and the write. Returns :published only if
  # the line was written (v2 and v3: and admit/2 found everything still live), else
  # {:exit, status, outputs}.
  def publish(ctx, io) do
    case ready_decision(ctx, io) do
      {:publish, event} ->
        case io.write.([{:stdout, event}]) do
          :ok -> admit(ctx, io)
          _ -> torn_then(io, ctx, {:exit, 1, internal()})
        end

      decided ->
        decided
    end
  end

  # v2 and v3: the write may have blocked for any time, so the whole lifecycle is checked
  # again, and only if everything still lives does admission open. A SIGTERM after this
  # check has ended the admission itself, so that it cannot open; its stop is queued for
  # the loop, as is the DOWN of anything lost after it.
  defp admit(%{listener: %Listener{}} = ctx, io) do
    case lifecycle(ctx, io) do
      :live ->
        _ = io.open_serving.()
        :published

      decided ->
        decided
    end
  end

  defp admit(_ctx, _io), do: :published

  defp loop(ctx, io, at_limit) do
    {:exit, status, out} = await(ctx, io)
    status |> exit_status(last_event(at_limit, @events_path, out)) |> halt()
  end

  @doc false
  # The foreground loop's one decision after "ready" (step 15): waits for, and acts on,
  # only a stop request, this store's own DOWN, or the DOWN of one of the composition's
  # exact monitors (ref and pid); any other message (for example a DOWN of another
  # monitor) stays queued and is never acted on. Returns {:exit, status, outputs}.
  # A bound listener's exact monitors count as the composition's.
  def await(%{pid: pid, ref: ref, comp: %Composition{monitors: mons}} = ctx, io) do
    mons = Map.merge(mons, listener_monitors(ctx))

    receive do
      {:stop, why} ->
        close(io, ctx, why)

      {:DOWN, ^ref, :process, ^pid, _reason} ->
        # The store stopped by itself: the disk is the only truth now. Never reopen.
        store_lost(io, ctx)

      {:DOWN, r, :process, p, _reason}
      when is_map_key(mons, r) and :erlang.map_get(r, mons) == p ->
        # A component is gone: nothing is restarted, re-resolved or reselected.
        torn_then(io, ctx, {:exit, 1, internal()})
    end
  end

  @doc false
  # The final readiness decision for the opened ctx (the store pid and its monitor ref,
  # and the composition), immediately before "ready" would be written. Returns
  # {:publish, ready_event} or {:exit, status, outputs}. See the header (step 14) for
  # the order and the limit: this is a check at one moment, not an atomic guarantee.
  def ready_decision(%{ready: event} = ctx, io) do
    case lifecycle(ctx, io) do
      :live -> {:publish, event}
      decided -> decided
    end
  end

  # The exact monitored store and composition at one moment: :live, or the decided
  # {:exit, ...}. Used after the composition (step 13) and at the final decision (14).
  defp lifecycle(%{pid: pid, ref: ref, comp: comp} = ctx, io) do
    cond do
      io.pending_down.(ref, pid) -> store_lost(io, ctx)
      not io.alive.(pid) -> store_lost(io, ctx)
      io.comp_lost.(comp) or listener_lost?(ctx) -> torn_then(io, ctx, {:exit, 1, internal()})
      true -> live_or_close(io.pending_stop.(), ctx, io)
    end
  end

  defp live_or_close(nil, _ctx, _io), do: :live
  defp live_or_close(why, ctx, io), do: close(io, ctx, why)

  # "stopped"/"closed" only after the bounded stop of the composition and the bounded
  # close of exactly the store pid (teardown/2) both returned :ok.
  defp close(io, ctx, why) do
    case teardown(io, ctx) do
      :ok -> {:exit, 0, [{:stdout, stopped(why, "closed")}]}
      _ -> {:exit, 1, internal()}
    end
  end

  # The store is gone (it cannot be closed): a bound listener, then the composition, is
  # stopped (bounded, the results do not change the outcome), then "store_down".
  defp store_lost(io, %{comp: comp} = ctx) do
    _ = listener_stop(io, ctx)
    _ = io.comp_stop.(comp)
    {:exit, 1, store_down()}
  end

  # A bound listener first, then the composition (io.comp_stop), then the store
  # (io.store_stop), each bounded and called exactly once whatever the others returned;
  # :ok only if all returned exactly :ok.
  defp teardown(io, %{pid: pid, comp: comp} = ctx) do
    l = listener_stop(io, ctx)
    c = io.comp_stop.(comp)
    s = io.store_stop.(pid)
    if l == :ok and c == :ok and s == :ok, do: :ok, else: :error
  end

  # The admission ends before the listener's stop. Without a listener in the ctx (always
  # so with v1) there is nothing to do.
  defp listener_stop(io, %{listener: %Listener{} = l}) do
    _ = io.close_serving.()
    Listener.stop(l)
  end

  defp listener_stop(_io, _ctx), do: :ok

  defp listener_lost?(%{listener: %Listener{} = l}), do: Listener.lost?(l)
  defp listener_lost?(_ctx), do: false

  defp listener_monitors(%{listener: %Listener{monitors: mons}}), do: mons
  defp listener_monitors(_ctx), do: %{}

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
  # {:exit, status, outputs} or {:opened, %{ready: event, pid: store, ref: monitor,
  # comp: composition}}; an opened store is published only through ready_decision/2.
  def sequence(io) do
    with {:ok, opts} <- usage(io.args.()),
         :ok <- runtime(if(io.argv_ok.(), do: :ok, else: {:refuse, [:argv_unexpected]})),
         :ok <- runtime(io.gate.()),
         :ok <- runtime(io.artifact_ok.()),
         :ok <- contract(io.trusted_dir.()),
         {:ok, l1} <- lock(io.lock.()),
         {:ok, summary, material, bindings, auth} <- boot(io.boot.()),
         :ok <- network(auth, io),
         {:ok, limits} <- limits(io.limits.()),
         :ok <- not_opened(io.pending_stop.()),
         {:ok, l2} <- lock(io.lock.()),
         :ok <- if(StoreLock.same?(l1, l2), do: :ok, else: lock(:error)),
         :ok <- runtime(io.gate.()),
         :ok <- not_opened(io.pending_stop.()),
         {:ok, pid} <- store(io.store_start.()) do
      opened(io, opts, summary, pid, material, {bindings, auth, limits})
    end
  end

  # Step 7's last part (header). A box that is too small says how much would be enough.
  defp limits({:ok, %Sizing{} = limits}), do: {:ok, limits}
  defp limits({:error, code}), do: runtime({:refuse, [code]})

  defp limits({:error, code, needed}) do
    with {:exit, 6, [{:stdout, event}, {:stderr, text}]} <- runtime({:refuse, [code]}) do
      {key, n} = needs(code, needed)
      {:exit, 6, [{:stdout, Map.put(event, key, n)}, {:stderr, "#{text} (#{key}: #{n})"}]}
    end
  end

  defp limits(_), do: {:exit, 1, internal()}

  defp needs(:memory_too_small, bytes), do: {:needs_mib, ceil(bytes / 1_048_576)}
  defp needs(:open_files_too_few, files), do: {:needs_open_files, files}

  # v2 and v3 only (header, "Network"); v1 binds nothing and never reads it.
  defp network(:deny_all, _io), do: :ok
  defp network({:bearer_sha256, _}, io), do: runtime(io.loopback_only.())
  defp network({:bearer_sha256, _, _}, io), do: runtime(io.loopback_only.())

  # material (see the header) is a separate argument from here to the bind step only;
  # it is never put in ctx, the composition, the ready event or any output. bindings
  # (the step-7 Sandbox Bindings, not re-read) and auth (the step-7 authentication
  # choice) go only to the composition; past it, only which bind step auth selects.
  # limits go to the composition, the ready event and, as one number, the bind step.
  defp opened(io, opts, summary, pid, material, {bindings, auth, limits}) do
    ref = io.monitor.(pid)

    case io.store_fetch.() do
      {:ok, %{revision: %Revision{} = rev, last_plan_digest: last}} ->
        ready = ready(opts, summary, rev, last, io.os_pid.())

        spec = %{
          store: pid,
          tenant: opts.tenant,
          route: opts.route,
          bindings: bindings,
          auth: auth,
          limits: limits
        }

        ctx = %{ready: Map.put(ready, :limits, Sizing.to_map(limits)), pid: pid, ref: ref}
        composed(io.compose.(spec), ctx, io, {bind_step(auth), material, limits.connections})

      _ ->
        closed_then(io, pid, {:exit, 3, store_refusal("fetch_failed")})
    end
  end

  # The bind step, by the manifest's version: v1 no_bind, v2 and v3 rehearsal. boot/1 let
  # no other choice through, and none has a clause here.
  defp bind_step(:deny_all), do: :no_bind
  defp bind_step({:bearer_sha256, _}), do: :rehearsal
  defp bind_step({:bearer_sha256, _, _}), do: :rehearsal

  # Step 13 (header): a composition that did not start (it stopped whatever it had
  # started itself) closes the store, then internal.
  defp composed({:ok, %Composition{} = comp}, ctx, io, step),
    do: pre_bind(Map.put(ctx, :comp, comp), io, step)

  defp composed(_failed, ctx, io, _step),
    do: closed_then(io, ctx.pid, {:exit, 1, internal()})

  # Step 13 (header): the store's and the composition's lifecycle at one moment, then,
  # only if both are live, G3 and the bind step. A known store DOWN or a dead store pid
  # is store_down (no close); a lost component, or a known stop, tears down as at the
  # final decision. None of these runs G3 or the bind step.
  defp pre_bind(%{comp: comp} = ctx, io, step) do
    case lifecycle(ctx, io) do
      :live -> after_bind(gate_then_bind(io, step, comp.http), ctx, io)
      decided -> decided
    end
  end

  # G3, then on exactly :ok the selected bind step at once, given the material: nothing
  # (no I/O, no mailbox read, no log) runs between the gate returning :ok and that call.
  defp gate_then_bind(io, {step, material, connections}, http) do
    case io.gate.() do
      :ok -> {step, bind(step, io, material, http, connections)}
      other -> {:gate, other}
    end
  end

  defp bind(:no_bind, io, material, _http, _connections), do: io.bind.(material)

  defp bind(:rehearsal, io, material, http, connections),
    do: io.rehearsal_bind.(material, http, connections)

  # Each step has one accepted result: no_bind cannot report a listener, and a rehearsal
  # is ready only with one.
  defp after_bind({:no_bind, :ok}, ctx, _io), do: {:opened, ctx}

  defp after_bind({:rehearsal, {:ok, %Listener{} = l}}, ctx, _io),
    do: {:opened, Map.merge(ctx, %{listener: l, ready: rehearsal_ready(ctx.ready, l.port)})}

  # runtime/1 maps a known refusal to exit 6 and anything else to internal; either is
  # reported only after the teardown.
  defp after_bind({:gate, result}, ctx, io), do: torn_then(io, ctx, runtime(result))
  # Any other bind result is discarded unread (it may hold the material): fixed internal.
  defp after_bind({_step, _}, ctx, io), do: torn_then(io, ctx, {:exit, 1, internal()})

  # A refusal once the store is open, before any composition: the store (exactly pid)
  # is stopped first; the refusal is reported only if that bounded stop returned :ok,
  # else internal.
  defp closed_then(io, pid, {:exit, _, _} = refusal) do
    case io.store_stop.(pid) do
      :ok -> refusal
      _ -> {:exit, 1, internal()}
    end
  end

  # The same once the composition started: teardown/2 (composition, then store); the
  # refusal is reported only if both returned :ok, else internal.
  defp torn_then(io, ctx, {:exit, _, _} = refusal) do
    case teardown(io, ctx) do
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
          "usage: -s Elixir.RouteStore.Foreground main TENANT ROUTE BOOT_SHA256 ARTIFACT_SHA256 COMMIT [MAX_STREAMS]"}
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

  # BootCheck.inputs_with_auth/1's result: summary, material, the validated Bindings and
  # the authentication choice. Any other success shape (summary only, no bindings, no or
  # an unknown choice) is internal: nothing defaults to an authentication.
  defp boot({:ok, %{} = summary, material, %Bindings{} = bindings, :deny_all}),
    do: {:ok, summary, material, bindings, :deny_all}

  defp boot({:ok, %{} = summary, material, %Bindings{} = bindings, {:bearer_sha256, d}})
       when is_binary(d) and byte_size(d) == 32,
       do: {:ok, summary, material, bindings, {:bearer_sha256, d}}

  defp boot({:ok, %{} = summary, material, %Bindings{} = bindings, {:bearer_sha256, c, o}})
       when is_binary(c) and byte_size(c) == 32 and is_binary(o) and byte_size(o) == 32 and
              c != o,
       do: {:ok, summary, material, bindings, {:bearer_sha256, c, o}}

  # A refused output sink writes nothing to stderr: the event only.
  defp boot({:error, code}) when code in [:stderr_unexpected, :stdout_unexpected],
    do: {:exit, 5, [{:stdout, %{event: "error", op: "boot", reason: Atom.to_string(code)}}]}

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

  # The "ready" of v2 and v3 (header, "Synthetic rehearsal"): the facts of the bound
  # listener, and what it is for. Nothing in it says that serving is authorized.
  defp rehearsal_ready(ready, port) do
    Map.merge(ready, %{
      listener: "bound",
      listener_port: port,
      serving: "synthetic_rehearsal"
    })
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
      retry_failures: r.retry_failures,
      digest: r.digest,
      last_plan_digest: last
    }
  end

  ## pure helpers (tested) ------------------------------------------------------------------

  @doc false
  # init passes -s arguments as atoms. The sixth, the operator's number of streams, is there
  # only if one was given.
  def parse_args([_, _, _, _, _ | more] = args) when length(more) <= 1 do
    if Enum.all?(args, &is_atom/1),
      do: args |> Enum.map(&Atom.to_string/1) |> parsed(),
      else: :error
  end

  def parse_args(_), do: :error

  defp parsed([t, r, b, a, c | more]) do
    with true <- id?(t) and id?(r) and hex?(b, 64) and hex?(a, 64) and hex?(c, 40),
         {:ok, n} <- max_streams(more) do
      {:ok,
       %{tenant: t, route: r, boot_sha256: b, artifact_sha256: a, commit: c, max_streams: n}}
    else
      _ -> :error
    end
  end

  defp max_streams([]), do: {:ok, nil}

  # As in artifact_entry.sh.
  defp max_streams([n]),
    do: if(n =~ ~r/\A[1-9][0-9]{0,4}\z/, do: {:ok, String.to_integer(n)}, else: :error)

  @doc false
  # The exact beam.smp argv (/proc/self/cmdline split on NUL) that artifact_entry.sh's
  # erl command produces on the approved image: erl's prefix as telelem_rt_probe
  # observed it for the same image, erl inserting -noshell before -noinput, and the
  # -s arguments in order. erl moves the emulator flags (+sbwt ...) in front of the
  # first "--" and writes their "+" as "-". `vm` has the two numbers that depend on the box
  # (vm_sizes/1).
  def expected_argv(%{} = o, %{schedulers: schedulers, processes: processes}) do
    bindir = "#{@otp_root}/erts-#{@erts}/bin"

    [
      "#{bindir}/beam.smp",
      "-sbwt",
      "none",
      "-sbwtdcpu",
      "none",
      "-sbwtdio",
      "none",
      "-S",
      "#{schedulers}",
      "-P",
      "#{processes}",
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
      o.commit
    ] ++ if(o.max_streams, do: ["#{o.max_streams}"], else: []) ++ ["--", ""]
  end

  @doc false
  # What this VM really has of the two sizes that artifact_entry.sh gave it. So the argv
  # check also shows that they are in effect.
  def vm_sizes(system_info),
    do: %{schedulers: system_info.(:schedulers), processes: system_info.(:process_limit)}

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

  defp real_io(args, events, write, admission) do
    parsed = parse_args(args)

    opts =
      case parsed do
        {:ok, o} -> o
        _ -> nil
      end

    rel = rel_apps(:file.consult(~c"#{@rel_dir}/telelem.rel"))
    # The one full gate: G1, G2, G3 and the rehearsal listener's final check.
    gate = fn -> RuntimeGate.run(rel) end

    %{
      args: fn -> parsed end,
      argv_ok: fn -> argv_ok?(opts) end,
      gate: gate,
      bind: &no_bind/1,
      rehearsal_bind: &rehearsal_bind(&1, &2, &3, admission, gate),
      limits: fn -> limits_of_this_box(opts.max_streams) end,
      open_serving: fn -> Admission.open(admission) end,
      close_serving: fn -> Admission.close(admission) end,
      loopback_only: fn -> loopback_only(File.read(@net_dev), &interface_flags/1) end,
      artifact_ok: fn -> artifact_ok(opts, rel) end,
      trusted_dir: &trusted_dir/0,
      lock: fn -> StoreLock.held(@store_dir) end,
      boot: fn -> real_boot_checks(opts, events) end,
      write: write,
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
      compose: &Composition.start/1,
      comp_stop: &Composition.stop/1,
      comp_lost: &Composition.lost?/1,
      monitor: &Process.monitor/1,
      os_pid: &System.pid/0
    }
  end

  defp limits_of_this_box(max_streams),
    do: with({:ok, box} <- Sizing.read(), do: Sizing.derive(box, max_streams))

  defp argv_ok?(nil), do: false

  defp argv_ok?(opts) do
    with {:ok, bin} <- File.read("/proc/self/cmdline"),
         vm = vm_sizes(&:erlang.system_info/1) do
      :binary.split(bin, <<0>>, [:global]) == expected_argv(opts, vm) and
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

  # Step 7 with the production checks (boot_checks/1 fixes their order).
  defp real_boot_checks(opts, events) do
    boot_checks(%{
      pre: &pre_boot_checks/0,
      stderr: fn -> stderr_sink(@stderr_fd, @null_dev) end,
      stdout: fn -> stdout_sink(@stdout_fd, @null_dev, events) end,
      inputs: fn ->
        BootCheck.inputs_with_auth(
          sandbox_root: @sandbox_root,
          boot_dir: @boot_dir,
          store_dir: @store_dir,
          tenant: opts.tenant,
          manifest_sha256: opts.boot_sha256
        )
      end
    })
  end

  @doc false
  # Step 7's order: env, resolver and mounts (pre), then the stderr and stdout sinks, then,
  # only if all returned exactly :ok and with nothing in between, the boot inputs: the first
  # read of key material. The first refusal is returned as is; inputs is then never
  # called.
  def boot_checks(%{pre: pre, stderr: stderr, stdout: stdout, inputs: inputs}) do
    with :ok <- pre.(),
         :ok <- stderr.(),
         :ok <- stdout.() do
      inputs.()
    end
  end

  defp pre_boot_checks do
    env = System.get_env()

    with :ok <- BootCheck.env(env, @otp_root),
         :ok <- BootCheck.resolver(env),
         {:ok, mi} <- read_file("/proc/self/mountinfo", :mountinfo_unreadable) do
      BootCheck.mounts(mi)
    end
  end

  @doc false
  # The stderr sink (step 7, header): :ok only if fd_path (in production
  # /proc/self/fd/2, which stat follows to the file the descriptor has open, whatever
  # its name) and null_path (/dev/null, lstat: not followed) are both the Linux null
  # device by their stat (S_IFCHR in the mode, st_rdev 1:3) and the same node (device
  # and inode). Anything else, including a stat failure (closed descriptor, no /proc),
  # is {:error, :stderr_unexpected}. No name is compared, nothing is read or written
  # and no path or value is returned.
  def stderr_sink(fd_path, null_path) do
    with {:ok, %File.Stat{} = fd} <- File.stat(fd_path),
         {:ok, %File.Stat{} = null} <- File.lstat(null_path),
         true <- null_device?(fd) and null_device?(null),
         true <- {fd.major_device, fd.inode} == {null.major_device, null.inode} do
      :ok
    else
      _ -> {:error, :stderr_unexpected}
    end
  end

  @doc false
  # The stdout sink (step 7, header): :ok only if fd_path (in production /proc/self/fd/1)
  # passes the same check as stderr's and the event channel is open (open_events/1: a
  # pipe). Else {:error, :stdout_unexpected}.
  def stdout_sink(fd_path, null_path, events) do
    if events != nil and stderr_sink(fd_path, null_path) == :ok,
      do: :ok,
      else: {:error, :stdout_unexpected}
  end

  # Erlang's file_info: mode is st_mode (type bits included), minor_device is st_rdev.
  defp null_device?(%File.Stat{type: :device, mode: mode, minor_device: rdev})
       when is_integer(mode),
       do: Bitwise.band(mode, @s_ifmt) == @s_ifchr and rdev == @null_rdev

  defp null_device?(_), do: false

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

  # The v1 bind step (io.bind): a constant that ignores the material and binds, opens and
  # sends nothing.
  defp no_bind(_material), do: :ok

  @doc false
  # The v2 and v3 bind step (io.rehearsal_bind): the one-shot listener on 127.0.0.1 over exactly
  # the HTTP options that the composition built, for at most that many client connections,
  # served only while admission is open, with
  # gate as the final check that runs in the listen callback. Public for tests, whose VM is
  # not the artifact and cannot pass the full gate; real_io/4 passes io.gate itself.
  def rehearsal_bind(material, %HTTP.Opts{} = http, connections, admission, gate) do
    plug = {&Admission.call/2, {admission, http}}
    Listener.start(material, plug, @rehearsal_port, connections, gate)
  end

  @doc false
  # The network check (header, "Network"). dev is the result of reading /proc/self/net/dev,
  # which lists every interface of this network namespace, up or down; read_flags reads
  # one interface's flags. :ok only if `lo` is an up loopback interface and every other one
  # is down (some kernels add unused, down tunnel devices to each new namespace).
  # Names are compared and looked up byte for byte: only the kernel's own padding, ASCII
  # spaces on the left, is removed (a name may hold other bytes that Unicode calls spaces).
  # Anything else, unreadable, malformed or repeated names included, is refused; no name
  # is returned.
  def loopback_only({:ok, dev}, read_flags) when is_binary(dev) do
    with [_header, _columns | rows] <- :binary.split(dev, "\n", [:global]),
         {rows, [""]} <- Enum.split(rows, -1),
         names = Enum.map(rows, &interface_name/1),
         true <- "lo" in names and :error not in names and names == Enum.uniq(names),
         true <- Enum.all?(names, &interface_ok?(&1, flag_bits(read_flags.(&1)))) do
      :ok
    else
      _ -> {:refuse, [:network_not_loopback]}
    end
  end

  def loopback_only(_unreadable, _read_flags), do: {:refuse, [:network_not_loopback]}

  # "NAME: counters"; the kernel allows no ":", "/" or ASCII space in NAME.
  defp interface_name(<<" ", rest::binary>>), do: interface_name(rest)

  defp interface_name(row) do
    case :binary.split(row, ":") do
      [name, _counters] when name != "" -> name
      _ -> :error
    end
  end

  defp interface_ok?("lo", flags) when is_integer(flags) do
    up_loopback = Bitwise.bor(@iff_up, @iff_loopback)
    Bitwise.band(flags, up_loopback) == up_loopback
  end

  defp interface_ok?(_name, flags) when is_integer(flags), do: Bitwise.band(flags, @iff_up) == 0
  defp interface_ok?(_name, _unreadable), do: false

  defp flag_bits({:ok, "0x" <> hex}) do
    case Integer.parse(hex, 16) do
      {bits, "\n"} when bits >= 0 -> bits
      _ -> :unreadable
    end
  end

  defp flag_bits(_), do: :unreadable

  defp interface_flags(name), do: File.read(@net_class <> "/" <> name <> "/flags")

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

  @doc false
  # Opens the event channel (header, "Output") for appending, in the process that will
  # write to it. The open file itself, not its name, must be a pipe. Else nil.
  def open_events(path) do
    case :file.open(path, [:raw, :binary, :append]) do
      {:ok, events} -> pipe_or_close(events)
      _ -> nil
    end
  catch
    _, _ -> nil
  end

  defp pipe_or_close(events) do
    with {:ok, info} <- :file.read_file_info(events, time: :posix),
         %File.Stat{mode: mode} when is_integer(mode) <- File.Stat.from_record(info),
         true <- Bitwise.band(mode, @s_ifmt) == @s_ififo do
      events
    else
      _ ->
        close_events(events)
        nil
    end
  end

  defp close_events(nil), do: :ok

  defp close_events(events) do
    _ = :file.close(events)
    :ok
  end

  @doc false
  def max_line, do: @max_line

  @doc false
  # Writes the fixed outputs in order: events to the channel, one line each, and
  # "route-store:" lines to stderr. :ok only if every event was written. After the first
  # event that was not, the channel is closed and nothing more goes to it, now or in a
  # later call. Never raises.
  def write(events, out) do
    for {:stderr, text} <- out, do: stderr_line(text)
    lines = for {:stdout, map} <- out, do: JSON.encode!(map) <> "\n"
    if Enum.all?(lines, &(event(events, &1) == :ok)), do: :ok, else: :error
  catch
    _, _ ->
      close_events(events)
      :error
  end

  @doc false
  # The "at_limit" process (header, "Output"): writes these events and no other. It opens the
  # channel itself, since only the process that opened a raw file can use it. It ends at the
  # first event that it cannot write.
  def start_at_limit(path, counts, every_ms \\ @at_limit_every_ms, look_ms \\ @at_limit_look_ms),
    do: spawn(fn -> path |> open_events() |> at_limit(counts, every_ms, look_ms) end)

  defp at_limit(events, counts, every_ms, look_ms) do
    Process.sleep(look_ms)

    case AtLimit.take(counts) do
      nil ->
        at_limit(events, counts, every_ms, look_ms)

      %{} = refused ->
        with :ok <- write(events, [{:stdout, Map.put(refused, :event, "at_limit")}]) do
          Process.sleep(every_ms)
          at_limit(events, counts, every_ms, look_ms)
        end
    end
  end

  @doc false
  # Writes the last outputs, after "ready", in a process of its own with its own channel: an
  # "at_limit" that waits for room in the pipe does not hold them back. :ok only if they were
  # written within wait_ms. The caller halts next.
  def last_event(at_limit, path, out, wait_ms \\ @last_event_ms) do
    Process.exit(at_limit, :kill)
    {_, ref} = spawn_monitor(fn -> exit({:written, path |> open_events() |> write(out)}) end)

    receive do
      {:DOWN, ^ref, :process, _, {:written, written}} -> written
      {:DOWN, ^ref, :process, _, _} -> :error
    after
      wait_ms -> :error
    end
  end

  @doc false
  def last_event_ms, do: @last_event_ms

  defp event(nil, _line), do: :error

  # One synchronous raw :file.write of the complete line: no queued delivery, and no retry
  # after a reported failure. A closed channel answers with an error.
  defp event(events, line) do
    with true <- byte_size(line) <= @max_line,
         :ok <- :file.write(events, line) do
      :ok
    else
      _ ->
        close_events(events)
        :error
    end
  end

  defp stderr_line(text) do
    IO.puts(:stderr, "route-store: " <> text)
  catch
    _, _ -> :error
  end

  defp halt(status), do: System.halt(status)
end
