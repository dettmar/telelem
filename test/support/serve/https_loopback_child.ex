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
    4. Checks that the inert primary configuration below is refused by
       `Telelem.Serve.Primary.start/4` as `:invalid_config`.
    5. Calls the unchanged `Telelem.Serve.Diagnostics.check/0`; anything but
       `:ok` stops here, before any bind.
    6. Binds `Bandit` with `Telelem.Serve.ListenerSpec.options/0` unchanged
       plus only the runnable parts that module leaves out: the plug
       (`{Telelem.Serve.HTTP, init_opts}`; Bandit runs `init/1` and
       serves through `call/2`), `ip:
       {127, 0, 0, 1}`, `port: 0` and TLS `transport_options` (cert and key).
    7. Prints the bound port and the root certificate (public DER, Base64),
       then waits for `stop`, stops the listener with a bounded wait and
       halts with status 0.

  Every output line is fixed text starting with `telelem-loopback `, except
  the port number and the public root DER on the `ready` line. A refusal or
  failure prints one fixed line and halts with a fixed nonzero status.

  ## Stdin control and bounds

  Before step 1, `main/1` starts a watchdog and one stdin reader. The reader
  forwards exactly the lines `release` and `stop` to `main/1` and keeps
  reading; any other line (the test sends `abort`), EOF or a read error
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

  @path "/v1/chat/completions"
  @max_body 1024
  @lifetime_ms 60_000
  @stop_wait_ms 2_000
  @san {:Extension, {2, 5, 29, 17}, false, [dNSName: ~c"localhost"]}

  # Halt statuses: 0 stopped cleanly; 2 raised; 3 refused or failed (see the
  # printed fixed line); 4 watchdog; 5 abort line, EOF or stdin error.
  @refused 3
  @aborted 5

  @doc "The route path the child serves."
  def path, do: @path

  @doc "Child VM entry without the boot barrier; never returns."
  def main, do: main(:run)

  @doc "Child VM entry; `:held` adds the boot barrier. Never returns."
  def main(mode) when mode in [:run, :held] do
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
        run()
      catch
        _, _ -> 2
      end

    :erlang.halt(status)
  end

  defp run do
    with :ok <- step(start_apps(), "apps"),
         :ok <- step(LoggerContainment.contain(), "contain"),
         {:ok, server, ca} <- pki(),
         :ok <- step(inert_refused(), "inert"),
         :ok <- step(Diagnostics.check(), "diagnostics"),
         {:ok, pid, port} <- bind(server) do
      line("ready #{port} #{Base.encode64(ca)}")

      receive do
        :stop -> stop(pid)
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
  def bandit_options(plug_init, tls) do
    policy = ListenerSpec.options()
    ti = Keyword.fetch!(policy, :thousand_island_options)
    runnable = [plug: {HTTP, plug_init}, ip: {127, 0, 0, 1}, port: 0]

    # Only adds keys the policy leaves out; never replaces a policy value.
    false = Enum.any?(Keyword.keys(runnable), &Keyword.has_key?(policy, &1))
    false = Keyword.has_key?(ti, :transport_options)

    Keyword.replace!(policy, :thousand_island_options, ti ++ [transport_options: tls]) ++
      runnable
  end

  defp bind(server) do
    plug_init = [primary: inert_config(), path: @path]
    tls = [cert: Keyword.fetch!(server, :cert), key: Keyword.fetch!(server, :key)]

    with {:ok, pid} <- Bandit.start_link(bandit_options(plug_init, tls)),
         {:ok, {{127, 0, 0, 1}, port}} when is_integer(port) and port > 0 <-
           ThousandIsland.listener_info(pid) do
      {:ok, pid, port}
    else
      _ ->
        line("bind refused")
        @refused
    end
  end

  defp stop(pid) do
    case ThousandIsland.stop(pid, @stop_wait_ms) do
      :ok ->
        line("stopped")
        0

      _ ->
        line("stop refused")
        @refused
    end
  end

  defp control(main), do: spawn(fn -> control_loop(main) end)

  defp control_loop(main) do
    case IO.gets(:stdio, "") do
      "release\n" ->
        send(main, :release)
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
end
