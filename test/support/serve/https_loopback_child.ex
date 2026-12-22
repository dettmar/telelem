defmodule Telelem.Test.Serve.HTTPSLoopbackChild do
  @moduledoc """
  Test-only child VM entry for `Telelem.Serve.HTTPSLoopbackTest`. Not a
  launcher, not a production listener owner and not an artifact: it exists
  only so the test can bind the actual `Telelem.Serve.HTTP` plug behind
  pinned Bandit over HTTPS in a VM whose global Logger/telemetry state no
  other test shares.

  The test starts it as a separate OS process (plain `erl -noshell -boot
  no_dot_erlang -config scripts/runtime/sys.config`, unnamed, with only the
  needed code paths) and runs `main/0` (or `main(:held)`, see below). In
  that VM, in this order:

    1. Starts only `:logger`, `:ssl` and `:bandit` (and their dependencies).
    2. `Telelem.Serve.LoggerContainment.contain/0` must return `:ok` (the
       existing serving-owned step for OTP `ssl`'s own logger state).
    3. Generates a disposable in-memory test PKI (`:public_key.pkix_test_data/1`,
       a root and a `localhost` leaf). The key never leaves this VM and is
       never written to disk or output.
    4. Starts the one SNI holder (`Telelem.Serve.Listener.SNI`) with the
       generated leaf certificate and key.
    5. Checks that the inert primary configuration below is refused by
       `Telelem.Serve.Primary.start/4` as `:invalid_config`, and builds the
       Bandit options (pure, no output): `Telelem.Serve.ListenerSpec.options/0`
       unchanged plus only the runnable parts that module leaves out: the
       plug (`{Telelem.Serve.HTTP, init_opts}`; Bandit runs `init/1` and
       serves through `call/2`), `ip: {127, 0, 0, 1}`, `port: 0` and TLS
       `transport_options`, which are exactly `tls_options/0`:
       `Telelem.Serve.Listener.tls_options/0` and no certificate, key or other
       credential option.
    6. Calls the unchanged `Telelem.Serve.Diagnostics.check/0`; anything but
       `:ok` stops here, before any bind. Between this check and the bind
       the child only prints the fixed `diagnostics ok` line.
    7. Binds `Bandit` with the options built in step 5.
    8. Prints the bound port and the root certificate (public DER, Base64),
       then waits for `stop`, stops the listener with a bounded wait, then
       the holder with a bounded wait, and halts with status 0. If the
       holder exits while the listener is up, the child prints `holder
       refused` and halts with status 3.

  ## SNI credentials

  The listener has no default credentials; a handshake gets them only from
  `SNI.sni/1`, an external function (`&Module.fun/1`, no captured
  environment). For exactly the name `localhost` it asks the holder, with a
  bounded call, for `[certs_keys: [%{cert: leaf, key: key}]]`; any other
  name, a missing holder, a timeout or a holder exit answers
  `:unrecognized`, which OTP `ssl` turns into a fatal `unrecognized_name`
  alert. A ClientHello without SNI never reaches `sni/1` and has no
  certificate to use; the pinned `ssl` refuses it with `illegal_parameter`.
  The holder is a process registered under its module name. This child
  starts it itself before the Diagnostics check and stops it only after
  `ThousandIsland.stop/2` returned, so it outlives the listener; in the
  owner modes below `Telelem.Serve.Listener` does both, in the same order.

  Every output line is fixed text starting with `telelem-loopback `, except
  the port number and the public root DER on the `ready` line, the port
  and OS PID on the `:unpublished` mode's `listen held` line, and the port,
  OS PID and descriptor number on the `:owner_exit` mode's `owner held`
  line, and the OS PID on the `:accepted` mode's `accepted pid` line. A
  refusal or
  failure prints one fixed line and halts with a fixed nonzero status.

  ## Stdin control and bounds

  Before step 1, `main/1` starts a watchdog and one stdin reader. The reader
  forwards exactly the lines `release`, `reinit` (acted on only by
  `:permit`, see below), `cancel` (forwarded only in `:owner_exit`; in every
  other mode it is an other line), `unbind` (likewise, only in `:accepted`)
  and `stop` to `main/1` and keeps reading;
  any other
  line (the test sends `abort`), EOF or a read error
  halts the VM at once with status 5 and `flush: false`, whatever step is
  running, before or after `ready`. `stop` is acted on only after `ready`;
  after it, any further input or EOF also halts with status 5. Halting the
  VM ends every socket it holds. The watchdog halts with status 4 after
  `@lifetime_ms`. Stdin is a pipe from the test's port, so input sent
  before `main/1` runs is read once the reader starts. Neither bounds the
  time before `main/1` runs; the test wraps the VM in coreutils `timeout -s
  KILL` for that.

  **Boot barrier (lifecycle test only).** `main(:held)` prints `held` after
  the reader has started and then waits for `release` before step 1, so it
  cannot reach `ready` until released (bounded only by the watchdog and the
  test's `timeout` wrapper). The lifecycle test never releases it: it sends
  `abort` while the barrier is held. `main/0` is `main(:run)`, which has no
  barrier.

  ## One-shot listen permit modes (permit tests only)

  `main(:permit)`, `main(:revoked)` and `main(:busy)` run the same steps 1-6
  with three additions, and bind through `Telelem.Serve.OneShotSSL` (the
  pinned SSL transport behind a one-shot listen permit) instead of the
  default SSL transport:

    * right after `contain`, an observer: `:erlang.trace_pattern/3` call
      counters (no trace messages, no tracer output) on
      `OneShotSSL.listen/2`, `ThousandIsland.Transports.SSL.listen/2` and
      `:ssl.listen/2`, printed by the fixed `listen calls` line. These count
      calls independently of the permit's own state;
    * after `inert`, `OneShotSSL.Permit.arm/1` (`permit ok`), the one launch
      permit of this VM, with `Diagnostics.check/0` as its final check (this
      VM is not the artifact, so the full `RuntimeGate` cannot pass here);
    * the Bandit options are `permit_options/1`: `bandit_options/4` with only
      `thousand_island_options` `transport_module: OneShotSSL` and
      `handshake_timeout: handshake_ms()` added, the same `tls_options/0`.

  `:permit` binds on port 0 and prints `ready` like `:run`. Its next control
  line is `stop` (the normal stop above) or `reinit`: an orderly
  `ThousandIsland.stop/2` of that listener (`unbind ok`), then the same
  `Bandit.start_link/1` again, which must fail with the listener's start
  error `:listen_permit_consumed` (`reinit listen_permit_consumed`), then the
  counters; it then waits for `stop` and stops the holder.

  `:revoked` revokes the armed permit before Diagnostics (`revoke ok`); its
  one bind must fail with `:listen_permit_revoked`. `:busy` holds a plain
  `127.0.0.1` port-0 TCP listen socket in this VM (`occupier ok`) and binds
  on that port, which must fail with `:eaddrinuse` from the one delegated
  call; it then closes that socket, retries the same options and must be
  denied with `:listen_permit_consumed`, and then shows the port could be
  bound again (`port free ok`). Both then print the counters, stop the holder,
  print `stopped` and halt with status 0 without any control line and without
  `ready`. Any other start result prints `<name> unexpected` and halts with
  status 3.

  ## Unpublished bind mode (abort test only)

  `main(:unpublished)` runs the permit modes' prelude (the observer and one
  `OneShotSSL.Permit.arm/1`), then Diagnostics, and then starts Bandit with
  `unpublished_options/0`: `permit_options(0)` with only the transport module
  replaced by `Telelem.Test.Serve.HeldListenSSL`, the same `handshake_timeout`
  and `tls_options/0`. That transport calls `OneShotSSL.listen/2` (permit
  claim, final check, then the real delegated listen) and, once it has succeeded, prints
  the `listen calls` counter line and then `listen held <port> <os pid>` (the
  bound 127.0.0.1 port and this VM's OS PID, both decimal), and holds inside
  the listener's `init/1`. `Bandit.start_link/1` therefore never returns, the address is
  never read back through `ThousandIsland.listener_info/1`, and `ready` is
  never printed. The only way out is a halt: the `abort` line or EOF (status
  5), the watchdog (4) or the `timeout` wrapper. If the start returns at all
  the child prints `unpublished unexpected` and halts with status 3. The test
  uses the port and PID only to locate this VM and its socket under `/proc`.

  ## Exact owner exit mode (owner exit test only)

  `main(:owner_exit)` runs the same prelude, Diagnostics and
  `unpublished_options/0` as `:unpublished`, with these differences only:

    * Before Diagnostics the main process records itself as this VM's
      coordinator (`:persistent_term`, read only by `held_listen_check/0`
      and `unpublished_bound/1`). It does not start Bandit itself: one
      spawned, monitored starter process (trapping exits) calls
      `Bandit.start_link/1` once and sends its result to the coordinator.
    * In the listener process, `HeldListenSSL` first runs the final
      unchanged `Diagnostics.check/0` immediately before `OneShotSSL.listen/2`:
      on `:ok` nothing (no output) lies between them; anything else prints
      `listener diagnostics refused` and the listen returns `{:error,
      :diagnostics_refused}` before any permit claim. Only after the
      permitted listen has returned does it print `listener diagnostics ok`,
      then, on success, the counters, and hands the socket to the
      coordinator, then holds as in `:unpublished`.
    * The coordinator verifies, from this VM only: the socket is the pinned
      listen `sslsocket` record (8 fields, the second an inet port, the
      connection fields `:undefined`); `:ssl.sockname/1` and
      `:inet.sockname/1` of that port agree on 127.0.0.1 and a nonzero port;
      the port is a `tcp_inet` port whose connected process and only link is
      the sending process, which owns no other port; that process started as
      `ThousandIsland.Listener` under a `ThousandIsland.Server` supervisor
      started by the starter. It then reads the port's OS descriptor
      (`:inet.getfd/1`, positive), installs one process monitor on that
      listener and one port monitor on that port, re-reads the connected
      process, address and descriptor, and only then prints `owner held
      <port> <os pid> <fd>` (decimal).
    * The next control line must be `cancel` (anything else first, a monitor
      firing, the start returning or the holder exiting prints `owner_exit
      unexpected` and halts with status 3). On `cancel` it re-checks the
      port's connected process, sends that exact listener process an exit
      signal `:kill` (a BEAM process exit, no OS signal), and then waits
      under one absolute deadline (`@cancel_ms`; a message dequeued at or
      after it is not accepted, since `after 0` still takes a queued
      message) for exactly four events:
      the listener's `DOWN` (`:killed`), the port's `DOWN` (`:killed`), the
      starter's result `{:error, {:shutdown, {:failed_to_start_child,
      :listener, :killed}}}` and the starter's `DOWN` (`:normal`). Any other
      message, result or reason prints `owner_exit unexpected`; the deadline
      prints `cancel incomplete`; both halt with status 3. A start that
      succeeds, before or after `cancel`, is never published: no `ready`.
      Then, with the port and listener checked gone in this VM, it prints
      `owner down killed`, `port down killed`, `start failed listener
      killed` and the counters again (a retry or restart would show).
    * The VM stays up. The next control line must be `stop`, which stops
      the holder (`stopped`, status 0) as in the other modes.

  Not done here: no ownership transfer, no close call on the socket, no
  peer connection, no retry or second start.

  ## Accepted keep-alive teardown mode (accepted test only)

  `main(:accepted)` runs the permit modes' prelude (the observer and one
  `OneShotSSL.Permit.arm/1`), then Diagnostics and, with nothing in between
  but `diagnostics ok`, the bind with `accepted_options/0`: `permit_options(0)`
  with only the plug replaced by the fixture-only `__MODULE__.Fixed` (one
  fixed length-delimited `GET` response, `Telelem.Serve.HTTP` is not used)
  and only `http_1_options` `max_requests` raised from the policy's `1` to
  `2`, so a completed response does not end the connection. Bandit's
  `handshake_timeout`, `read_timeout`, `shutdown_timeout` and every other
  option keep their values. It prints `ready` like `:permit`, then `accepted
  pid <os pid>` (decimal; the test uses it only to read `/proc`). The child
  does not observe the connection itself: no tracing, and no inspection of
  the handler, its socket or OTP `ssl` processes.

  The next control line must be `unbind` (forwarded only in this mode; in
  every other mode it is any other line and halts with status 5); any other
  message first is `accepted unexpected`. On `unbind`: the ordinary
  `ThousandIsland.stop/2` of that listener with the same bounded wait as
  `:permit`'s `reinit` (no handler is killed, no reason forced, no socket
  is closed by this process), then the `EXIT` of the listener's link with
  reason `:normal` within that wait (`unbind ok`), then the counters (a
  retry or restart would show; none is attempted). The VM stays up; the next
  control line must be `stop`, which stops the holder (`stopped`, status 0).

  ## Production owner modes (owned tests only)

  `main(:owned)` and `main(:owned_refused)` run the prelude without its
  holder and `arm/1`, then `Telelem.Serve.Listener.start/4` itself (which does
  both) with the generated leaf as material, the inert `HTTP` plug and port 0.
  The calling process does not trap exits, so a remaining link would end it.
  The injected final check reports its process and the permit, then runs
  `Diagnostics.check/0`.

  `:owned` prints `ready` only if that check ran in the Thousand Island
  listener process with the permit already claimed. On `stop`,
  `Listener.stop/1` must return `:ok` with the holder gone (`stopped`,
  status 0). On `crash` (a control line only in this mode) it kills exactly
  the Thousand Island listener process, waits for the supervisor's `DOWN`,
  and checks that `lost?/1` is true, that `stop/1` is `:error` but ends the
  holder, and that a second `start/4` is refused; then `crash contained` and
  the counters, and waits for `stop`. `:owned_refused` attaches a telemetry
  handler first: the start must be `:error` with no holder left (`start
  refused`), then the counters and `stopped`.

  ## The inert primary configuration

  `HTTP.init/1` requires a `Primary.Config` with an ingress `max_body_bytes`.
  This fixture builds that struct directly with every other field `nil`
  instead of through `Primary.config/1`, so there is no authority, store,
  tree, producer, route or authentication callback. The test's requests
  are all answered by the adapter's own checks before `Requester.run/5`;
  step 4 shows that a request that did get past those checks would be
  refused by `Primary.start/4` as `:invalid_config` before ingress runs.
  """

  alias Telelem.Serve.{Diagnostics, HTTP, Ingress, Listener, ListenerSpec, LoggerContainment}
  alias Telelem.Serve.{OneShotSSL, Primary}
  alias Telelem.Serve.Listener.SNI
  alias Telelem.Serve.OneShotSSL.Permit
  alias Telelem.Test.Serve.HeldListenSSL

  @path "/v1/chat/completions"
  @max_body 1024
  @lifetime_ms 60_000
  @stop_wait_ms 2_000
  @handshake_ms 1_000
  @cancel_ms 2_000
  @coordinator {__MODULE__, :owner_exit_coordinator}
  @modes ~w(run held permit revoked busy unpublished owner_exit accepted owned owned_refused)a
  @observed [
    {OneShotSSL, :listen, 2},
    {ThousandIsland.Transports.SSL, :listen, 2},
    {:ssl, :listen, 2}
  ]
  @san {:Extension, {2, 5, 29, 17}, false, [dNSName: ~c"localhost"]}

  # Halt statuses: 0 stopped cleanly; 2 raised; 3 refused or failed (see the
  # printed fixed line); 4 watchdog; 5 abort line, EOF or stdin error.
  @refused 3
  @aborted 5

  @doc "The route path the child serves."
  def path, do: @path

  @doc "Child VM entry without the boot barrier; never returns."
  def main, do: main(:run)

  @doc "The `handshake_timeout` (ms) the permit modes configure."
  def handshake_ms, do: @handshake_ms

  @doc "Child VM entry; `:held` adds the boot barrier; see the moduledoc for the permit and unpublished modes. Never returns."
  def main(mode) when mode in @modes do
    watchdog()
    control(self(), mode)
    Process.flag(:trap_exit, true)

    if mode == :held do
      line("held")

      receive do
        :release -> :ok
      end
    end

    status =
      try do
        run(mode)
      catch
        _, _ -> 2
      end

    :erlang.halt(status)
  end

  defp run(mode) when mode in [:run, :held], do: run()

  defp run(:permit) do
    with {:ok, holder, ca} <- permit_prelude(),
         options = permit_options(0),
         :ok <- step(Diagnostics.check(), "diagnostics"),
         {:ok, pid, port} <- bind(options) do
      line("ready #{port} #{Base.encode64(ca)}")

      receive do
        :stop ->
          stop(pid, holder)

        :reinit ->
          reinit(pid, holder, options)

        {:EXIT, ^holder, _} ->
          line("holder refused")
          @refused
      end
    end
  end

  defp run(:revoked) do
    with {:ok, holder, _ca} <- permit_prelude(),
         :ok <- step(Permit.revoke(), "revoke"),
         options = permit_options(0),
         :ok <- step(Diagnostics.check(), "diagnostics"),
         :ok <- expect_start(options, "bind", :listen_permit_revoked) do
      listen_calls()
      stop_holder(holder)
    end
  end

  defp run(:busy) do
    with {:ok, holder, _ca} <- permit_prelude(),
         {:ok, occupier, port} <- occupy(),
         options = permit_options(port),
         :ok <- step(Diagnostics.check(), "diagnostics"),
         :ok <- expect_start(options, "bind", :eaddrinuse),
         :ok <- step(:gen_tcp.close(occupier), "occupier close"),
         :ok <- expect_start(options, "retry", :listen_permit_consumed),
         :ok <- step(port_free(port), "port free") do
      listen_calls()
      stop_holder(holder)
    end
  end

  # The permit prelude (one `arm/1`) and Diagnostics, then a start through
  # `HeldListenSSL`, which does not return after a successful
  # `OneShotSSL.listen/2` (see the moduledoc). A start that returns at all is
  # refused.
  defp run(:unpublished) do
    with {:ok, _holder, _ca} <- permit_prelude(),
         options = unpublished_options(),
         :ok <- step(Diagnostics.check(), "diagnostics") do
      _ = Bandit.start_link(options)
      line("unpublished unexpected")
      @refused
    end
  end

  # As `:unpublished`, but Bandit starts in a monitored starter process and
  # this process coordinates; see the moduledoc.
  defp run(:owner_exit) do
    with {:ok, holder, _ca} <- permit_prelude(),
         options = unpublished_options(),
         :ok <- :persistent_term.put(@coordinator, self()),
         :ok <- step(Diagnostics.check(), "diagnostics") do
      main = self()

      {starter, sref} =
        spawn_monitor(fn ->
          Process.flag(:trap_exit, true)
          send(main, {:start_result, self(), Bandit.start_link(options)})
        end)

      with {:ok, held} <- owner_held(starter),
           :ok <- await_cancel(),
           :ok <- cancel(held, starter, sref) do
        listen_calls()
        await_stop(holder, :owner_exit)
      else
        :incomplete ->
          line("cancel incomplete")
          @refused

        status when is_integer(status) ->
          status

        _ ->
          unexpected(:owner_exit)
      end
    end
  end

  # A keep-alive listener the test connects to, then, on `unbind`, its
  # ordinary stop; see the moduledoc.
  defp run(:accepted) do
    with {:ok, holder, ca} <- permit_prelude(),
         options = accepted_options(),
         :ok <- step(Diagnostics.check(), "diagnostics"),
         {:ok, pid, port} <- bind(options) do
      line("ready #{port} #{Base.encode64(ca)}")
      line("accepted pid #{List.to_string(:os.getpid())}")

      with :ok <- await_unbind(),
           :ok <- ThousandIsland.stop(pid, @stop_wait_ms),
           :ok <- stopped_link(pid) do
        line("unbind ok")
        listen_calls()
        await_stop(holder, :accepted)
      else
        _ -> unexpected(:accepted)
      end
    end
  end

  defp run(:owned) do
    with {:ok, material, ca} <- owned_prelude(),
         {:ok, %Listener{} = l} <- owned_start(material),
         :ok <- owned_checked(l.server),
         true <- l.socket_owner == owned_listener(l.server) do
      line("ready #{l.port} #{Base.encode64(ca)}")

      receive do
        :stop -> if Listener.stop(l) == :ok, do: owned_stopped(), else: stop_refused()
        :crash -> owned_crash(l, material)
      end
    else
      _ -> unexpected(:owned)
    end
  end

  defp run(:owned_refused) do
    event = [:bandit, :request, :stop]

    with {:ok, material, _ca} <- owned_prelude(),
         :ok <- :telemetry.attach(__MODULE__, event, &__MODULE__.ignore/4, nil),
         :error <- owned_start(material),
         nil <- Process.whereis(SNI) do
      line("start refused")
      listen_calls()
      owned_stopped()
    else
      _ -> unexpected(:owned_refused)
    end
  end

  defp owned_prelude do
    Process.flag(:trap_exit, false)

    with :ok <- step(start_apps(), "apps"),
         :ok <- step(LoggerContainment.contain(), "contain"),
         :ok <- step(observe(), "observer"),
         {:ok, server, ca} <- pki(),
         :ok <- step(inert_refused(), "inert") do
      {:ok, %{cert: Keyword.fetch!(server, :cert), key: Keyword.fetch!(server, :key)}, ca}
    end
  end

  defp owned_start(material) do
    main = self()

    # `revoke/0` changes nothing once the permit is claimed; before, it would deny it.
    check = fn ->
      send(main, {:final_check, self(), Permit.revoke()})
      Diagnostics.check()
    end

    Listener.start(material, {HTTP, [primary: inert_config(), path: @path]}, 0, check)
  end

  defp owned_checked(server) do
    listener = owned_listener(server)

    receive do
      {:final_check, ^listener, {:error, :listen_permit_consumed}} -> :ok
      {:final_check, _, _} -> :error
    after
      @cancel_ms -> :error
    end
  end

  defp owned_listener(server) do
    [listener] = for {:listener, pid, _, _} <- Supervisor.which_children(server), do: pid
    listener
  end

  defp owned_crash(%Listener{server: server} = l, material) do
    ref = Process.monitor(server)
    Process.exit(owned_listener(server), :kill)

    down =
      receive do
        {:DOWN, ^ref, :process, ^server, _} -> true
      after
        @cancel_ms -> false
      end

    with true <- down and Listener.lost?(l),
         :error <- Listener.stop(l),
         nil <- Process.whereis(SNI),
         :error <- owned_start(material) do
      line("crash contained")
      listen_calls()

      receive do
        :stop -> owned_stopped()
      end
    else
      _ -> unexpected(:owned)
    end
  end

  defp owned_stopped do
    if Process.whereis(SNI) do
      stop_refused()
    else
      line("stopped")
      0
    end
  end

  @doc false
  def ignore(_event, _measurements, _metadata, _config), do: :ok

  # The listener's hand-off, verified and monitored; see the moduledoc.
  # Anything else first is unexpected. Bounded by the watchdog.
  defp owner_held(starter) do
    receive do
      {:owner_held, listener, socket} when is_pid(listener) ->
        case owner_evidence(listener, socket, starter) do
          {:ok, held} ->
            line("owner held #{held.port} #{List.to_string(:os.getpid())} #{held.fd}")
            {:ok, held}

          :error ->
            line("owner held refused")
            @refused
        end

      _ ->
        :error
    end
  end

  defp owner_evidence(listener, socket, starter) do
    with {:sslsocket, inet, :undefined, :undefined, :undefined, :undefined, :undefined, _}
         when is_port(inet) <- socket,
         {:ok, {{127, 0, 0, 1}, port}} when is_integer(port) and port > 0 <-
           :ssl.sockname(socket),
         {:ok, {{127, 0, 0, 1}, ^port}} <- :inet.sockname(inet),
         {:name, ~c"tcp_inet"} <- :erlang.port_info(inet, :name),
         {:connected, ^listener} <- :erlang.port_info(inet, :connected),
         {:links, [^listener]} <- :erlang.port_info(inet, :links),
         [^inet] <-
           Enum.filter(
             Port.list(),
             &(:erlang.port_info(&1, :connected) == {:connected, listener})
           ),
         {{ThousandIsland.Listener, :init, 1}, [server, ^starter]} <- started_as(listener),
         {{:supervisor, ThousandIsland.Server, 1}, [^starter]} <- started_as(server),
         {:ok, fd} when is_integer(fd) and fd > 0 <- :inet.getfd(inet),
         pref = Process.monitor(listener),
         iref = :erlang.monitor(:port, inet),
         # Re-read after both monitors are in place: the same owner, address
         # and descriptor (a port or process already gone gives a DOWN).
         {:connected, ^listener} <- :erlang.port_info(inet, :connected),
         {:ok, {{127, 0, 0, 1}, ^port}} <- :inet.sockname(inet),
         {:ok, ^fd} <- :inet.getfd(inet) do
      {:ok, %{listener: listener, inet: inet, pref: pref, iref: iref, port: port, fd: fd}}
    else
      _ -> :error
    end
  end

  defp started_as(pid) do
    case Process.info(pid, :dictionary) do
      {:dictionary, dict} ->
        {Keyword.get(dict, :"$initial_call"), Keyword.get(dict, :"$ancestors")}

      _ ->
        :error
    end
  end

  # Any message before `cancel` (another control line, a DOWN, the start
  # result, a holder exit) is unexpected. Bounded by the watchdog.
  defp await_cancel do
    receive do
      :cancel -> :ok
      _ -> :error
    end
  end

  # Kills exactly the verified listener process, then waits for exactly the
  # four events of the moduledoc under one absolute deadline.
  defp cancel(%{listener: listener, inet: inet} = held, starter, sref) do
    failed = {:error, {:shutdown, {:failed_to_start_child, :listener, :killed}}}

    want =
      MapSet.new([
        {:DOWN, held.pref, :process, listener, :killed},
        {:DOWN, held.iref, :port, inet, :killed},
        {:start_result, starter, failed},
        {:DOWN, sref, :process, starter, :normal}
      ])

    with {:connected, ^listener} <- :erlang.port_info(inet, :connected),
         deadline = System.monotonic_time(:millisecond) + @cancel_ms,
         true <- Process.exit(listener, :kill),
         :ok <- await_all(want, deadline),
         :undefined <- :erlang.port_info(inet),
         false <- Process.alive?(listener) do
      for text <- ["owner down killed", "port down killed", "start failed listener killed"],
          do: line(text)

      :ok
    end
  end

  # Every message in `want`, each once, and nothing else, each dequeued
  # before `deadline`.
  defp await_all(want, deadline) do
    if MapSet.size(want) == 0 do
      :ok
    else
      left = max(deadline - System.monotonic_time(:millisecond), 0)

      receive do
        message ->
          cond do
            System.monotonic_time(:millisecond) >= deadline -> :incomplete
            MapSet.member?(want, message) -> await_all(MapSet.delete(want, message), deadline)
            true -> :error
          end
      after
        left -> :incomplete
      end
    end
  end

  defp await_stop(holder, mode) do
    receive do
      :stop -> stop_holder(holder)
      _ -> unexpected(mode)
    end
  end

  defp unexpected(mode) do
    line("#{mode} unexpected")
    @refused
  end

  # Any message before `unbind` (another control line or a holder exit) is
  # unexpected. Bounded by the watchdog.
  defp await_unbind do
    receive do
      :unbind -> :ok
      _ -> :error
    end
  end

  # The listener's link `EXIT` after `ThousandIsland.stop/2` returned.
  defp stopped_link(pid) do
    receive do
      {:EXIT, ^pid, :normal} -> :ok
    after
      @stop_wait_ms -> :error
    end
  end

  # Steps 1-5 of `run/0` up to the inert check, plus the observer and the
  # launch permit.
  defp permit_prelude do
    with :ok <- step(start_apps(), "apps"),
         :ok <- step(LoggerContainment.contain(), "contain"),
         :ok <- step(observe(), "observer"),
         {:ok, server, ca} <- pki(),
         {:ok, holder} <- start_holder(server),
         :ok <- step(inert_refused(), "inert"),
         :ok <- step(Permit.arm(&Diagnostics.check/0), "permit") do
      {:ok, holder, ca}
    end
  end

  # Orderly stop of the bound listener, then the same start once more.
  defp reinit(pid, holder, options) do
    with :ok <- step(ThousandIsland.stop(pid, @stop_wait_ms), "unbind"),
         :ok <- expect_start(options, "reinit", :listen_permit_consumed) do
      listen_calls()

      receive do
        :stop ->
          stop_holder(holder)

        {:EXIT, ^holder, _} ->
          line("holder refused")
          @refused
      end
    end
  end

  # A start that must fail in the listener's init with exactly `reason`. A
  # start that succeeds instead is left to the halt that follows.
  defp expect_start(options, name, reason) do
    case Bandit.start_link(options) do
      {:error, {:shutdown, {:failed_to_start_child, :listener, ^reason}}} ->
        line("#{name} #{reason}")
        :ok

      _ ->
        line("#{name} unexpected")
        @refused
    end
  end

  defp observe do
    Enum.reduce_while(@observed, :ok, fn {m, _, _} = mfa, :ok ->
      with {:module, ^m} <- Code.ensure_loaded(m),
           1 <- :erlang.trace_pattern(mfa, true, [:call_count]) do
        {:cont, :ok}
      else
        _ -> {:halt, :error}
      end
    end)
  end

  defp listen_calls do
    [wrapper, transport, ssl] =
      for mfa <- @observed do
        case :erlang.trace_info(mfa, :call_count) do
          {:call_count, n} when is_integer(n) -> n
          _ -> -1
        end
      end

    line("listen calls wrapper #{wrapper} transport #{transport} ssl #{ssl}")
  end

  defp occupy do
    with {:ok, sock} <- :gen_tcp.listen(0, ip: {127, 0, 0, 1}, active: false),
         {:ok, {{127, 0, 0, 1}, port}} <- :inet.sockname(sock) do
      line("occupier ok")
      {:ok, sock, port}
    else
      _ ->
        line("occupier refused")
        @refused
    end
  end

  defp port_free(port) do
    case :gen_tcp.listen(port, ip: {127, 0, 0, 1}, active: false, reuseaddr: true) do
      {:ok, sock} -> :gen_tcp.close(sock)
      _ -> :error
    end
  end

  defp run do
    with :ok <- step(start_apps(), "apps"),
         :ok <- step(LoggerContainment.contain(), "contain"),
         {:ok, server, ca} <- pki(),
         {:ok, holder} <- start_holder(server),
         :ok <- step(inert_refused(), "inert"),
         options = bandit_options([primary: inert_config(), path: @path], tls_options()),
         :ok <- step(Diagnostics.check(), "diagnostics"),
         {:ok, pid, port} <- bind(options) do
      line("ready #{port} #{Base.encode64(ca)}")

      receive do
        :stop ->
          stop(pid, holder)

        {:EXIT, ^holder, _} ->
          line("holder refused")
          @refused
      end
    end
  end

  defp step(:ok, name) do
    line("#{name} ok")
    :ok
  end

  defp step(_other, name) do
    line("#{name} refused")
    @refused
  end

  defp start_apps do
    case Application.ensure_all_started([:logger, :ssl, :bandit]) do
      {:ok, _} -> :ok
      _ -> :error
    end
  end

  defp pki do
    opts = [digest: :sha256, key: {:namedCurve, :secp256r1}]

    %{server_config: server, client_config: client} =
      :public_key.pkix_test_data(%{
        server_chain: %{root: opts, peer: [{:extensions, [@san]} | opts]},
        client_chain: %{root: opts, peer: opts}
      })

    # The client side's cacerts hold both generated roots; keep only the
    # one that issued the server leaf (there is no intermediate).
    leaf = Keyword.fetch!(server, :cert)

    roots =
      for ca <- Keyword.fetch!(client, :cacerts), :public_key.pkix_is_issuer(leaf, ca), do: ca

    case roots do
      [ca] when is_binary(ca) ->
        line("pki ok")
        {:ok, server, ca}

      _ ->
        line("pki refused")
        @refused
    end
  end

  @doc false
  # The inert configuration; see the moduledoc.
  def inert_config do
    ingress = %Ingress.Config{
      authenticate: nil,
      context: nil,
      bindings: nil,
      route_id: nil,
      max_attempts: nil,
      deadline_ceiling_ms: nil,
      max_body_bytes: @max_body,
      clock: nil,
      new_gateway_id: nil
    }

    %Primary.Config{
      ingress: ingress,
      authority: nil,
      store: nil,
      producer: nil,
      tree: nil,
      units: nil,
      limits: nil,
      coordinator_ms: nil,
      grace_ms: nil,
      activation_ms: nil
    }
  end

  defp inert_refused do
    reader = fn _max, _remaining -> {:error, :unavailable} end

    if Primary.start(inert_config(), "", reader) == {:error, :invalid_config},
      do: :ok,
      else: :error
  end

  @doc false
  # Bandit options: the unchanged policy plus only the runnable parts.
  # Bandit itself calls `HTTP.init/1` on `plug_init` when it starts.
  def bandit_options(plug_init, tls), do: bandit_options(plug_init, tls, [], 0)

  @doc false
  # As `bandit_options/2`, plus `ti_extra` added to `thousand_island_options`
  # and the given port (the permit modes; see the moduledoc).
  def bandit_options(plug_init, tls, ti_extra, port) do
    policy = ListenerSpec.options()
    ti = Keyword.fetch!(policy, :thousand_island_options)
    runnable = [plug: {HTTP, plug_init}, ip: {127, 0, 0, 1}, port: port]

    # Only adds keys the policy leaves out; never replaces a policy value.
    false = Enum.any?(Keyword.keys(runnable), &Keyword.has_key?(policy, &1))
    false = Keyword.has_key?(ti, :transport_options)

    false =
      Enum.any?(Keyword.keys(ti_extra), &(Keyword.has_key?(ti, &1) or &1 == :transport_options))

    Keyword.replace!(policy, :thousand_island_options, ti ++ ti_extra ++ [transport_options: tls]) ++
      runnable
  end

  @doc false
  # The permit modes' Bandit options on `port`; see the moduledoc.
  def permit_options(port) do
    bandit_options(
      [primary: inert_config(), path: @path],
      tls_options(),
      [transport_module: OneShotSSL, handshake_timeout: @handshake_ms],
      port
    )
  end

  @doc false
  # The `:unpublished` mode's Bandit options: `permit_options(0)` with only
  # the transport module replaced by `HeldListenSSL`; see the moduledoc.
  def unpublished_options do
    bandit_options(
      [primary: inert_config(), path: @path],
      tls_options(),
      [transport_module: HeldListenSSL, handshake_timeout: @handshake_ms],
      0
    )
  end

  @doc false
  # The `:accepted` mode's Bandit options: `permit_options(0)` with only the
  # plug and `http_1_options` `max_requests` replaced; see the moduledoc.
  def accepted_options do
    permit_options(0)
    |> Keyword.replace!(:plug, {__MODULE__.Fixed, @path})
    |> Keyword.update!(:http_1_options, &Keyword.replace!(&1, :max_requests, 2))
  end

  @doc false
  # Called by `HeldListenSSL.listen/2` in the listener process before
  # `OneShotSSL.listen/2`. `:ok` with no output unless this VM runs the
  # `:owner_exit` mode; there, the final unchanged `Diagnostics.check/0`,
  # immediately before the permit claim; see the moduledoc.
  # On success it returns at once, with no output, so nothing but the return
  # lies between the check and the claim; the success line is printed by
  # `held_listen_returned/0`.
  def held_listen_check do
    case :persistent_term.get(@coordinator, nil) do
      nil ->
        :ok

      _coordinator ->
        case Diagnostics.check() do
          :ok ->
            :ok

          _ ->
            line("listener diagnostics refused")
            {:error, :diagnostics_refused}
        end
    end
  end

  @doc false
  # Called by `HeldListenSSL.listen/2` in the listener process once
  # `OneShotSSL.listen/2` has returned (only after `held_listen_check/0`
  # returned `:ok`): in the `:owner_exit` mode the deferred `listener
  # diagnostics ok` line, otherwise nothing.
  def held_listen_returned do
    case :persistent_term.get(@coordinator, nil) do
      nil -> :ok
      _coordinator -> line("listener diagnostics ok")
    end
  end

  @doc false
  # Called by `HeldListenSSL.listen/2` in the listener process right after a
  # successful `OneShotSSL.listen/2`, before it holds: the fixed `listen
  # calls` counter line, then, in the `:owner_exit` mode, the socket to the
  # coordinator (which verifies and reports it; see the moduledoc), or else
  # one line with the bound loopback port and this VM's OS PID
  # (`:os.getpid/0`). Halts with status 3 if the socket is not bound on
  # 127.0.0.1 with a nonzero port.
  def unpublished_bound(socket) do
    listen_calls()

    case :persistent_term.get(@coordinator, nil) do
      nil -> unpublished_line(socket)
      coordinator -> send(coordinator, {:owner_held, self(), socket})
    end
  end

  defp unpublished_line(socket) do
    with {:ok, {{127, 0, 0, 1}, port}} when is_integer(port) and port > 0 <-
           :ssl.sockname(socket),
         os_pid = List.to_string(:os.getpid()),
         {pid, ""} when pid > 0 <- Integer.parse(os_pid) do
      line("listen held #{port} #{pid}")
    else
      _ ->
        line("listen held refused")
        :erlang.halt(@refused)
    end
  end

  @doc "The production listener owner's TLS options: only its external `sni_fun`."
  def tls_options, do: Listener.tls_options()

  defp start_holder(server) do
    certs_keys = [%{cert: Keyword.fetch!(server, :cert), key: Keyword.fetch!(server, :key)}]

    case SNI.start_link(certs_keys) do
      {:ok, holder} ->
        line("holder ok")
        {:ok, holder}

      _ ->
        line("holder refused")
        @refused
    end
  end

  defp bind(options) do
    with {:ok, pid} <- Bandit.start_link(options),
         {:ok, {{127, 0, 0, 1}, port}} when is_integer(port) and port > 0 <-
           ThousandIsland.listener_info(pid) do
      {:ok, pid, port}
    else
      _ ->
        line("bind refused")
        @refused
    end
  end

  # The listener first, then the holder: the holder outlives the listener.
  defp stop(pid, holder) do
    case ThousandIsland.stop(pid, @stop_wait_ms) do
      :ok -> stop_holder(holder)
      _ -> stop_refused()
    end
  end

  defp stop_holder(holder) do
    case SNI.stop(holder, @stop_wait_ms) do
      :ok ->
        line("stopped")
        0

      _ ->
        stop_refused()
    end
  end

  defp stop_refused do
    line("stop refused")
    @refused
  end

  defp control(main, mode), do: spawn(fn -> control_loop(main, mode) end)

  # `cancel` is a control line only in the `:owner_exit` mode and `unbind`
  # only in the `:accepted` mode; in every other mode each is any other line
  # and halts, as before those modes existed.
  defp control_loop(main, mode) do
    case IO.gets(:stdio, "") do
      "release\n" ->
        send(main, :release)
        control_loop(main, mode)

      "reinit\n" ->
        send(main, :reinit)
        control_loop(main, mode)

      "cancel\n" when mode == :owner_exit ->
        send(main, :cancel)
        control_loop(main, mode)

      "unbind\n" when mode == :accepted ->
        send(main, :unbind)
        control_loop(main, mode)

      "crash\n" when mode == :owned ->
        send(main, :crash)
        control_loop(main, mode)

      "stop\n" ->
        send(main, :stop)
        # After `stop`, any further input or EOF also halts at once.
        _ = IO.gets(:stdio, "")
        :erlang.halt(@aborted, flush: false)

      _ ->
        :erlang.halt(@aborted, flush: false)
    end
  end

  defp watchdog do
    spawn(fn ->
      Process.sleep(@lifetime_ms)
      :erlang.halt(4)
    end)
  end

  defp line(text), do: IO.write(:stdio, "telelem-loopback " <> text <> "\n")

  defmodule Fixed do
    @moduledoc """
    Fixture-only plug of the `:accepted` mode: `GET` on the child's route path
    answers `200` with the fixed `body/0` (Bandit sends it with a
    `content-length`), anything else `404` with an empty body. Not
    `Telelem.Serve.HTTP` and not production wiring.
    """
    @behaviour Plug

    @body "telelem keep-alive fixture\n"

    @doc "The fixed `200` body."
    def body, do: @body

    @impl true
    def init(opts), do: opts

    @impl true
    # `path` is the init option: the child's route path.
    def call(%Plug.Conn{method: "GET", request_path: path} = conn, path),
      do: Plug.Conn.send_resp(conn, 200, @body)

    def call(conn, _path), do: Plug.Conn.send_resp(conn, 404, "")
  end
end
