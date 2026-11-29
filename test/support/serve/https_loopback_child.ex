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
    4. Starts the one SNI holder (`__MODULE__.SNI`, see below) with the
       generated leaf certificate and key.
    5. Checks that the inert primary configuration below is refused by
       `Telelem.Serve.Primary.start/4` as `:invalid_config`, and builds the
       Bandit options (pure, no output): `Telelem.Serve.ListenerSpec.options/0`
       unchanged plus only the runnable parts that module leaves out: the
       plug (`{Telelem.Serve.HTTP, init_opts}`; Bandit runs `init/1` and
       serves through `call/2`), `ip: {127, 0, 0, 1}`, `port: 0` and TLS
       `transport_options`, which are exactly `tls_options/0`:
       `[sni_fun: &__MODULE__.SNI.sni/1]` and no certificate, key or other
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
  The holder is a process registered under its module name in this child
  VM only; it is started before the Diagnostics check and stopped only
  after `ThousandIsland.stop/2` returned, so it outlives the listener.

  Every output line is fixed text starting with `telelem-loopback `, except
  the port number and the public root DER on the `ready` line, and the port
  and OS PID on the `:unpublished` mode's `listen held` line. A refusal or
  failure prints one fixed line and halts with a fixed nonzero status.

  ## Stdin control and bounds

  Before step 1, `main/1` starts a watchdog and one stdin reader. The reader
  forwards exactly the lines `release`, `reinit` (acted on only by
  `:permit`, see below) and `stop` to `main/1` and keeps reading; any other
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
  with three additions, and bind through `Telelem.Test.Serve.OneShotSSL` (the
  pinned SSL transport behind a one-shot listen permit) instead of the
  default SSL transport:

    * right after `contain`, an observer: `:erlang.trace_pattern/3` call
      counters (no trace messages, no tracer output) on
      `OneShotSSL.listen/2`, `ThousandIsland.Transports.SSL.listen/2` and
      `:ssl.listen/2`, printed by the fixed `listen calls` line. These count
      calls independently of the permit's own state;
    * after `inert`, `OneShotSSL.Permit.arm/0` (`permit ok`), the one launch
      permit of this VM;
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
  `OneShotSSL.Permit.arm/0`), then Diagnostics, and then starts Bandit with
  `unpublished_options/0`: `permit_options(0)` with only the transport module
  replaced by `Telelem.Test.Serve.HeldListenSSL`, the same `handshake_timeout`
  and `tls_options/0`. That transport calls `OneShotSSL.listen/2` (permit
  claim, then the real delegated listen) and, once it has succeeded, prints
  the `listen calls` counter line and then `listen held <port> <os pid>` (the
  bound 127.0.0.1 port and this VM's OS PID, both decimal), and holds inside
  the listener's `init/1`. `Bandit.start_link/1` therefore never returns, the address is
  never read back through `ThousandIsland.listener_info/1`, and `ready` is
  never printed. The only way out is a halt: the `abort` line or EOF (status
  5), the watchdog (4) or the `timeout` wrapper. If the start returns at all
  the child prints `unpublished unexpected` and halts with status 3. The test
  uses the port and PID only to locate this VM and its socket under `/proc`.

  ## The inert primary configuration

  `HTTP.init/1` requires a `Primary.Config` with an ingress `max_body_bytes`.
  This fixture builds that struct directly with every other field `nil`
  instead of through `Primary.config/1`, so there is no authority, store,
  tree, producer, route or authentication callback. The test's requests
  are all answered by the adapter's own checks before `Requester.run/5`;
  step 4 shows that a request that did get past those checks would be
  refused by `Primary.start/4` as `:invalid_config` before ingress runs.
  """

  alias Telelem.Serve.{Diagnostics, HTTP, Ingress, ListenerSpec, LoggerContainment, Primary}
  alias Telelem.Test.Serve.{HeldListenSSL, OneShotSSL}
  alias Telelem.Test.Serve.OneShotSSL.Permit

  @path "/v1/chat/completions"
  @max_body 1024
  @lifetime_ms 60_000
  @stop_wait_ms 2_000
  @handshake_ms 1_000
  @modes [:run, :held, :permit, :revoked, :busy, :unpublished]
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
    control(self())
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

  # The permit prelude (one `arm/0`) and Diagnostics, then a start through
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

  # Steps 1-5 of `run/0` up to the inert check, plus the observer and the
  # launch permit.
  defp permit_prelude do
    with :ok <- step(start_apps(), "apps"),
         :ok <- step(LoggerContainment.contain(), "contain"),
         :ok <- step(observe(), "observer"),
         {:ok, server, ca} <- pki(),
         {:ok, holder} <- start_holder(server),
         :ok <- step(inert_refused(), "inert"),
         :ok <- step(Permit.arm(), "permit") do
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
  # Called by `HeldListenSSL.listen/2` in the listener process right after a
  # successful `OneShotSSL.listen/2`, before it holds: the fixed `listen
  # calls` counter line, then one line with the bound loopback port and this
  # VM's OS PID (`:os.getpid/0`). Halts with status 3 if the socket is not
  # bound on 127.0.0.1 with a nonzero port.
  def unpublished_bound(socket) do
    listen_calls()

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

  @doc """
  The listener's TLS `transport_options`: only the SNI callback, as an
  external function with no captured environment. No certificate, key or
  other credential material.
  """
  def tls_options, do: [sni_fun: &__MODULE__.SNI.sni/1]

  defp start_holder(server) do
    certs_keys = [%{cert: Keyword.fetch!(server, :cert), key: Keyword.fetch!(server, :key)}]

    case __MODULE__.SNI.start_link(certs_keys) do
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
    case __MODULE__.SNI.stop(holder, @stop_wait_ms) do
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

  defp control(main), do: spawn(fn -> control_loop(main) end)

  defp control_loop(main) do
    case IO.gets(:stdio, "") do
      "release\n" ->
        send(main, :release)
        control_loop(main)

      "reinit\n" ->
        send(main, :reinit)
        control_loop(main)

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

  defmodule SNI do
    @moduledoc """
    Test-only SNI holder and callback for `Telelem.Test.Serve.HTTPSLoopbackChild`.

    One process, registered under this module's name and started only by
    the child VM, holds the generated `certs_keys`. `sni/1` is the listener's
    `sni_fun`: for exactly `~c"localhost"` it fetches them with a call
    bounded by `@lookup_ms`; every other name, and any lookup failure
    (no holder, timeout, holder exit), answers `:unrecognized`. It never
    raises, so OTP `ssl` never logs a crashed or erroneous `sni_fun`.
    Nowhere else in this repository starts the holder.
    """
    use GenServer

    @host ~c"localhost"
    @lookup_ms 1_000

    @doc "Starts the holder, linked to the caller."
    def start_link([_ | _] = certs_keys),
      do: GenServer.start_link(__MODULE__, certs_keys, name: __MODULE__)

    @doc "Stops the holder within `timeout` ms; `:ok` or `:error`."
    def stop(holder, timeout) do
      GenServer.stop(holder, :normal, timeout)
    catch
      :exit, _ -> :error
    end

    @doc "The listener's `sni_fun`; see the moduledoc."
    def sni(@host) do
      GenServer.call(__MODULE__, :certs_keys, @lookup_ms)
    catch
      :exit, _ -> :unrecognized
    end

    def sni(_name), do: :unrecognized

    @impl true
    def init(certs_keys), do: {:ok, certs_keys}

    @impl true
    def handle_call(:certs_keys, _from, certs_keys),
      do: {:reply, [certs_keys: certs_keys], certs_keys}

    # Replaces the `:state` field (the held `certs_keys`) with `:redacted`.
    @impl true
    def format_status(status), do: Map.replace(status, :state, :redacted)
  end
end
