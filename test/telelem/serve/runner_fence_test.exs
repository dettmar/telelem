defmodule Telelem.Serve.RunnerFenceTest do
  @moduledoc """
  The runner-loss fence of `Telelem.Serve.Listener`: if the process that started the
  listener ends without halting the VM, the VM halts at once.

  Each test starts its own child VM (`test/support/serve/runner_fence_child.exs`, see its
  header) under `timeout -s KILL` and the real `scripts/with-route-store-lock`, on a store
  directory in its own `tmp_dir`. The child's runner goes through the foreground entry's
  own decision functions with a real `FileStore` and the real listener. Runner and fence
  are killed inside that VM by BEAM exit signals; the test sends no OS signal.

  Observed from this VM only: the child's exit status, the listening port, one open TLS
  connection, and the store lock, by running the same wrapper again on the same
  directory (75 while the child holds it, 0 once it is free).

  The control shows that these observations detect a missing fence: with the fence killed
  first, the same runner loss leaves the child accepting and holding the lock.

  Not shown: the artifact VM, `main/1` and its halt, the full `RuntimeGate` as the final
  check, a real composition, a request in flight, or a runner that is alive but stuck.

      scripts/mix test test/telelem/serve/runner_fence_test.exs --seed 0
  """
  use ExUnit.Case, async: false

  @moduletag :tmp_dir
  @moduletag timeout: 90_000

  @child Path.expand("../../support/serve/runner_fence_child.exs", __DIR__)
  @wrapper Path.expand("../../../scripts/with-route-store-lock", __DIR__)
  @sys_config Path.expand("../../../scripts/runtime/sys.config", __DIR__)
  @child_apps [
    :telelem,
    :elixir,
    :logger,
    :eex,
    :bandit,
    :thousand_island,
    :plug,
    :plug_crypto,
    :mime,
    :telemetry,
    :hpax,
    :websock
  ]
  # `-extra` arguments are read back as data, so no path is spliced into code.
  @eval "{ok,_}=application:ensure_all_started(elixir)," <>
          "[F,M,S]=[list_to_binary(A)||A<-init:get_plain_arguments()]," <>
          "'Elixir.Code':require_file(F)," <>
          "'Elixir.Telelem.Test.Serve.RunnerFenceChild':main(M,S)."

  @prefix "telelem-runner-fence "
  @hard_limit_s 40
  @boot_ms 30_000
  @io_ms 5_000
  # From the loss to the last observation. Below the 15 s that Thousand Island's own drain
  # would give the open connection.
  @loss_ms 5_000
  @busy 75

  for {mode, command, what} <- [
        {"await", "kill", "a killed runner"},
        {"idle", "return", "a runner that returns without halting"}
      ] do
    test "#{what} halts the VM, with a connection open", %{tmp_dir: tmp} do
      {child, store, port} = ready(unquote(mode), tmp)
      {:ok, sock} = connect(port)
      assert lock(store) == @busy

      deadline = now() + @loss_ms
      tell(child, unquote(command))
      assert exit_status(child, deadline) == 1
      assert {:error, reason} = :ssl.recv(sock, 0, left(deadline))
      assert reason != :timeout
      assert refused?(port)
      assert lock_freed?(store, deadline)
    end
  end

  test "a runner killed inside start/4, before the listen, halts the VM", %{tmp_dir: tmp} do
    {child, store} = start_child("start", tmp)
    assert line(child, now() + @boot_ms) == "in check"
    assert lock(store) == @busy

    # The final check stays parked, so the listen is never reached: only the fence, armed
    # before it, can end this VM with status 1. Any further output fails exit_status/2.
    deadline = now() + @loss_ms
    tell(child, "kill")
    assert exit_status(child, deadline) == 1
    assert lock_freed?(store, deadline)
  end

  test "control: without the fence the listener and the lock stay", %{tmp_dir: tmp} do
    {child, store, port} = ready("idle", tmp)
    tell(child, "unfence")
    assert line(child, now() + @io_ms) == "unfenced"

    # The VM is still there and still completes a new handshake.
    refute_receive {^child, {:exit_status, _}}, 1_000
    assert {:ok, sock} = connect(port)
    :ssl.close(sock)
    assert lock(store) == @busy

    tell(child, "end")
    assert exit_status(child, now() + @io_ms) == 0
  end

  test "a lost fence ends in the runner's own teardown, internal", %{tmp_dir: tmp} do
    {child, _store, port} = ready("await", tmp)
    tell(child, "fence")
    assert line(child, now() + @io_ms) == "decided 1 internal fence down"
    # The VM is still up here, so the port was closed by the stop, not by the halt.
    assert refused?(port)
    tell(child, "end")
    assert exit_status(child, now() + @io_ms) == 1
  end

  test "an orderly stop is not preempted: stopped, exit 0", %{tmp_dir: tmp} do
    {child, _store, port} = ready("await", tmp)
    tell(child, "stop")
    assert line(child, now() + @io_ms) == "decided 0 stopped fence up"
    assert refused?(port)
    tell(child, "end")
    assert exit_status(child, now() + @io_ms) == 0
  end

  test "requests are refused until ready is written, and again once SIGTERM arrived", %{
    tmp_dir: tmp
  } do
    {child, _store} = start_child("gate", tmp)
    "writing " <> port = line(child, now() + @boot_ms)
    port = String.to_integer(port)

    # Bound and accepting, with the "ready" write still held. 401 is the plug's own answer
    # to a request without a credential, so it shows that the request was let through.
    assert status(port) == "503"
    tell(child, "write")
    assert line(child, now() + @io_ms) == "ready #{port}"
    assert status(port) == "401"

    # The listener is still up, so this 503 is the admission's.
    tell(child, "sigterm")
    assert line(child, now() + @io_ms) == "signalled"
    assert status(port) == "503"

    tell(child, "end")
    assert exit_status(child, now() + @io_ms) == 0
  end

  # ── Observers ───────────────────────────────────────────────────────────

  # The wrapper's own status: 75 if another process holds the lock, else `true`'s 0.
  defp lock(store) do
    {_out, status} = System.cmd(@wrapper, [store, "--", "true"], stderr_to_stdout: true)
    status
  end

  # The child's helper processes may close their copy of the descriptor a little later.
  defp lock_freed?(store, deadline) do
    case lock(store) do
      0 ->
        true

      @busy ->
        if now() < deadline do
          Process.sleep(20)
          lock_freed?(store, deadline)
        else
          false
        end
    end
  end

  # The status of one request without a credential, on its own connection.
  defp status(port) do
    {:ok, sock} = connect(port)

    :ok =
      :ssl.send(sock, [
        "POST /v1/chat/completions HTTP/1.1\r\n",
        "host: localhost\r\ncontent-length: 0\r\n\r\n"
      ])

    {:ok, <<"HTTP/1.1 ", status::binary-size(3), _::binary>>} = :ssl.recv(sock, 0, @io_ms)
    :ssl.close(sock)
    status
  end

  # A complete TLS handshake with the child. The peer's identity is not the claim here.
  defp connect(port) do
    opts = [
      :binary,
      active: false,
      verify: :verify_none,
      server_name_indication: ~c"localhost",
      versions: [:"tlsv1.3"],
      log_level: :none
    ]

    :ssl.connect({127, 0, 0, 1}, port, opts, @io_ms)
  end

  defp refused?(port),
    do: :gen_tcp.connect({127, 0, 0, 1}, port, [], @io_ms) == {:error, :econnrefused}

  # ── Child VM ────────────────────────────────────────────────────────────

  defp ready(mode, tmp) do
    {child, store} = start_child(mode, tmp)
    "ready " <> port = line(child, now() + @boot_ms)
    {child, store, String.to_integer(port)}
  end

  # `timeout` starts the lock wrapper, which execs `erl` in the same OS process; at the
  # limit it kills only what it started. If the test process ends first, its port closes
  # and the child halts on EOF.
  defp start_child(mode, tmp) do
    [timeout, erl] =
      for exe <- ~w(timeout erl),
          do: System.find_executable(exe) || flunk("#{exe} not on PATH")

    store = Path.join(tmp, "store")
    File.mkdir_p!(store)
    File.chmod!(store, 0o700)

    paths =
      Enum.flat_map(@child_apps, fn app ->
        dir = :code.lib_dir(app)
        assert is_list(dir), "no code path for #{app}"
        ["-pa", Path.join(List.to_string(dir), "ebin")]
      end)

    args =
      ["-s", "KILL", Integer.to_string(@hard_limit_s), @wrapper, store, "--", erl] ++
        ["-noshell", "-boot", "no_dot_erlang", "-config", @sys_config] ++
        paths ++ ["-eval", @eval, "-extra", @child, mode, store]

    # Unset VM flag variables the runner may forward; no crash dump file.
    env =
      for(v <- ~w(ERL_AFLAGS ERL_FLAGS ERL_ZFLAGS ELIXIR_ERL_OPTIONS), do: {~c"#{v}", false}) ++
        [{~c"ERL_CRASH_DUMP_SECONDS", ~c"0"}]

    child =
      Port.open(
        {:spawn_executable, timeout},
        [:binary, :exit_status, :eof, :use_stdio, :stderr_to_stdout, {:line, 1024}] ++
          [args: args, env: env]
      )

    {child, store}
  end

  defp tell(child, text), do: true = Port.command(child, text <> "\n")

  # The next line, which must be one of the child's own; anything else by size only.
  defp line(child, deadline) do
    receive do
      {^child, {:data, {:eol, @prefix <> text}}} -> text
      {^child, {:data, {_, other}}} -> flunk("unexpected output (#{byte_size(other)} bytes)")
      {^child, {:exit_status, status}} -> flunk("child exited with status #{status}")
    after
      left(deadline) -> flunk("no child line in time")
    end
  end

  # The exit status, once the end of output arrived too (the status can come first). Any
  # further output fails.
  defp exit_status(child, deadline, status \\ nil, eof \\ false) do
    if status && eof do
      status
    else
      receive do
        {^child, {:exit_status, status}} -> exit_status(child, deadline, status, eof)
        {^child, :eof} -> exit_status(child, deadline, status, true)
        {^child, {:data, {_, data}}} -> flunk("unexpected output (#{byte_size(data)} bytes)")
      after
        left(deadline) -> flunk("child did not exit in time (status #{inspect(status)})")
      end
    end
  end

  defp left(deadline), do: max(deadline - now(), 0)
  defp now, do: System.monotonic_time(:millisecond)
end
