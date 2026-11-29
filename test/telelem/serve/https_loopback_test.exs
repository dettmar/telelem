defmodule Telelem.Serve.HTTPSLoopbackTest do
  @moduledoc """
  Test-only HTTPS contract slice: the actual `Telelem.Serve.HTTP` plug
  (through `call/2`) behind pinned Bandit 1.14.1 with the unchanged
  `Telelem.Serve.ListenerSpec` policy, bound on `127.0.0.1` port 0 in a
  separate child VM (`Telelem.Test.Serve.HTTPSLoopbackChild`), and driven
  from this VM by a raw `:ssl` client over loopback.

  Why a child VM: the unchanged `Telelem.Serve.Diagnostics.check/0` refuses
  in this shared ExUnit VM (Elixir's default Logger handler), and this test
  neither overrides that check nor changes this VM's Logger or telemetry
  state. The child boots with `scripts/runtime/sys.config`, runs
  `LoggerContainment.contain/0`, and binds only after a fresh
  `Diagnostics.check/0` returned `:ok`.

  Each test owns one child through one port: it starts it, sends only
  ordinary benign requests with no `authorization` header and no body,
  then sends `stop` and requires the `stopped` line and exit status 0, with
  bounded waits throughout. That normal stop runs in an `after`, so it
  also runs when a request assertion failed. If the stop then succeeds,
  the test fails with that request assertion; if `stop_child` raises in
  the `after`, its cleanup error replaces the request assertion as the
  reported failure. `abort` (the child halts with status 5) is sent on
  that port only when start fails before `ready` or the normal stop fails,
  followed by a bounded wait for the exit status; if none arrives the port
  is closed. If this test process dies, the port closes and the child
  halts on EOF. The child's watchdog (60 s) and the `timeout -s KILL`
  wrapper (90 s) bound it regardless. The test itself sends no OS signal
  and never uses a numeric OS PID.

  Observed per request: TLS 1.3, a peer verified against the child's
  disposable root (and `localhost`), ALPN `http/1.1` while the client also
  offered `h2`, the exact fixed status line, header set and body, and the
  connection closed by the server after exactly that response.

  Not claimed: anything about requests that reach `Requester.run/5` (the
  child's primary configuration is inert; see the child's moduledoc), a
  production listener owner, startup authorization, single-owner or
  no-rebind properties, or Logger/telemetry silence beyond the point-in-time
  `Diagnostics.check/0` before the bind.
  """
  use ExUnit.Case, async: true

  alias Telelem.Serve.HTTP
  alias Telelem.Test.Serve.HTTPSLoopbackChild, as: Child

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
  @hard_limit_s 90
  @boot_ms 30_000
  @stop_ms 10_000
  @io_ms 5_000
  @prefix "telelem-loopback "
  @pre_ready ["apps ok", "contain ok", "pki ok", "inert ok", "diagnostics ok"]

  test "wrong path: fixed 404 over verified TLS 1.3, ALPN http/1.1, then peer close" do
    with_child(fn child ->
      req = "POST /v1/not-the-route HTTP/1.1\r\nhost: localhost\r\ncontent-length: 0\r\n\r\n"
      assert_fixed(exchange(child, req), :not_found, "404 Not Found")
    end)
  end

  test "correct path, wrong method: fixed 405 with allow: POST, then peer close" do
    with_child(fn child ->
      req = "GET #{Child.path()} HTTP/1.1\r\nhost: localhost\r\n\r\n"
      assert_fixed(exchange(child, req), :method_not_allowed, "405 Method Not Allowed")
    end)
  end

  test "POST with content-length 0 and no authorization: fixed 401 Bearer challenge, then peer close" do
    with_child(fn child ->
      req = "POST #{Child.path()} HTTP/1.1\r\nhost: localhost\r\ncontent-length: 0\r\n\r\n"
      assert_fixed(exchange(child, req), :unauthenticated, "401 Unauthorized")
    end)
  end

  test "control: a client that does not trust the child's root is refused (unknown_ca)" do
    with_child(fn child ->
      %{cert: other} = :public_key.pkix_test_root_cert(~c"untrusted test root", [])

      assert {:error, {:tls_alert, {:unknown_ca, _}}} =
               :ssl.connect({127, 0, 0, 1}, child.port, client_opts([other]), @io_ms)
    end)
  end

  test "lifecycle: abort while the boot barrier is held ends the child with status 5, no ready" do
    port = open_child(:held)
    deadline = System.monotonic_time(:millisecond) + @boot_ms
    # `held` is printed only once the stdin reader runs, and the child cannot
    # reach `ready` until `release`, which this test never sends.
    assert next_line(%{owner: port}, deadline) == "held"

    true = Port.command(port, "abort\n")
    {result, lines} = collect_exit(port, System.monotonic_time(:millisecond) + @stop_ms, [])

    if result != {:exited, 5} do
      _ = abort_child(port)
      flunk("child did not exit with status 5 on abort: #{inspect(result)}")
    end

    # Output is checked by count and prefix only, never shown.
    ready = Enum.count(lines, &String.starts_with?(&1, @prefix <> "ready"))
    assert {ready, length(lines)} == {0, 0}
    refute Port.info(port)
  end

  test "lifecycle: abort after ready ends the child with status 5" do
    child = start_child()
    assert abort_child(child.owner) == {:exited, 5}
    refute Port.info(child.owner)
  end

  # ── Assertions ──────────────────────────────────────────────────────────

  defp assert_fixed(%{bytes: bytes, tls: tls}, code, status_line) do
    assert tls.protocol == :"tlsv1.3"
    assert tls.alpn == {:ok, "http/1.1"}
    assert tls.path_valid

    {status, body} = Map.fetch!(HTTP.responses(), code)
    assert status_line =~ Integer.to_string(status)

    assert [head, ^body] = :binary.split(bytes, "\r\n\r\n")
    assert ["HTTP/1.1 " <> ^status_line | header_lines] = String.split(head, "\r\n")

    # Exactly the adapter's fixed headers plus Bandit's own content-length and
    # date, each once. Wire order is Bandit's (it writes `connection` first)
    # and is not part of the adapter contract, so it is compared as a multiset.
    headers = Enum.map(header_lines, &header/1)
    assert [{"date", _}] = for({"date", _} = h <- headers, do: h)
    length = {"content-length", Integer.to_string(byte_size(body))}

    assert Enum.sort(for {n, _} = h <- headers, n != "date", do: h) ==
             Enum.sort([length | HTTP.fixed_headers(code)])

    assert {"connection", "close"} in headers
  end

  defp header(line) do
    assert [name, value] = :binary.split(line, ": ")
    {name, value}
  end

  # ── Client: one request per connection, read until the peer closes ─────

  defp exchange(child, request) do
    {:ok, sock} = :ssl.connect({127, 0, 0, 1}, child.port, client_opts([child.ca]), @io_ms)

    try do
      {:ok, [protocol: protocol]} = :ssl.connection_information(sock, [:protocol])
      alpn = :ssl.negotiated_protocol(sock)
      {:ok, leaf} = :ssl.peercert(sock)
      ca = :public_key.pkix_decode_cert(child.ca, :otp)
      path_valid = match?({:ok, _}, :public_key.pkix_path_validation(ca, [leaf], []))

      :ok = :ssl.send(sock, request)
      deadline = System.monotonic_time(:millisecond) + @io_ms
      bytes = recv_until_closed(sock, deadline, [])
      %{bytes: bytes, tls: %{protocol: protocol, alpn: alpn, path_valid: path_valid}}
    after
      :ssl.close(sock)
    end
  end

  defp recv_until_closed(sock, deadline, acc) do
    left = deadline - System.monotonic_time(:millisecond)
    assert left > 0, "peer did not close within #{@io_ms} ms"

    case :ssl.recv(sock, 0, left) do
      {:ok, data} -> recv_until_closed(sock, deadline, [acc | data])
      {:error, :closed} -> IO.iodata_to_binary(acc)
      {:error, other} -> flunk("recv failed before peer close: #{inspect(other)}")
    end
  end

  defp client_opts(cacerts) do
    [
      :binary,
      active: false,
      verify: :verify_peer,
      cacerts: cacerts,
      server_name_indication: ~c"localhost",
      versions: [:"tlsv1.3"],
      alpn_advertised_protocols: ["h2", "http/1.1"],
      log_level: :none
    ]
  end

  # ── Child VM ownership ──────────────────────────────────────────────────

  defp with_child(fun) do
    child = start_child()

    try do
      fun.(child)
    after
      stop_child(child)
    end
  end

  defp start_child do
    child = %{port: nil, ca: nil, owner: open_child()}
    deadline = System.monotonic_time(:millisecond) + @boot_ms

    try do
      for want <- @pre_ready, do: assert(next_line(child, deadline) == want)

      "ready " <> rest = next_line(child, deadline)
      [port_s, ca_b64] = String.split(rest, " ")
      %{child | port: String.to_integer(port_s), ca: Base.decode64!(ca_b64)}
    rescue
      e ->
        _ = abort_child(child.owner)
        reraise e, __STACKTRACE__
    end
  end

  # The child VM under GNU coreutils `timeout -s KILL` (no `--foreground`),
  # so even a VM that never reaches the child's own watchdog ends within
  # @hard_limit_s. Without `--foreground`, `timeout` first puts itself in a
  # new process group of its own (`setpgid(0, 0)`); at the limit it sends
  # KILL to the command it started and then to that whole group, so it
  # reaches only itself and its descendants that stayed in the group. This
  # test sends no signal to any process. Stdin, stdout and the exit status
  # pass through.
  defp open_child(mode \\ :run) do
    timeout = System.find_executable("timeout") || flunk("timeout not on PATH")
    erl = System.find_executable("erl") || flunk("erl not on PATH")

    paths =
      Enum.flat_map(@child_apps, fn app ->
        dir = :code.lib_dir(app)
        assert is_list(dir), "no code path for #{app}"
        ["-pa", Path.join(List.to_string(dir), "ebin")]
      end)

    args =
      ["-s", "KILL", Integer.to_string(@hard_limit_s), erl] ++
        ["-noshell", "-boot", "no_dot_erlang", "-config", @sys_config] ++
        paths ++ ["-eval", "'Elixir.Telelem.Test.Serve.HTTPSLoopbackChild':main(#{mode})."]

    # Unset VM flag variables the runner may forward; no crash dump file.
    env =
      for(v <- ~w(ERL_AFLAGS ERL_FLAGS ERL_ZFLAGS ELIXIR_ERL_OPTIONS), do: {~c"#{v}", false}) ++
        [{~c"ERL_CRASH_DUMP_SECONDS", ~c"0"}]

    Port.open({:spawn_executable, timeout}, [
      :binary,
      :exit_status,
      :use_stdio,
      :stderr_to_stdout,
      {:line, 4096},
      args: args,
      env: env
    ])
  end

  # Only fixed text is compared; unexpected output is reported by size only.
  defp next_line(child, deadline) do
    port = child.owner
    left = max(deadline - System.monotonic_time(:millisecond), 0)

    receive do
      {^port, {:data, {:eol, @prefix <> text}}} ->
        text

      {^port, {:data, other}} ->
        flunk("unexpected child output (#{byte_size(elem(other, 1))} bytes)")

      {^port, {:exit_status, s}} ->
        flunk("child exited with status #{s}")
    after
      left -> flunk("child line timeout")
    end
  end

  defp stop_child(child) do
    port = child.owner
    deadline = System.monotonic_time(:millisecond) + @stop_ms

    try do
      true = Port.command(port, "stop\n")
      assert "stopped" = next_line(child, deadline)
      assert {:exited, 0} = await_exit(port, deadline)
    rescue
      e ->
        _ = abort_child(port)
        reraise e, __STACKTRACE__
    end
  end

  # Ends this test's own child through the port it owns: one `abort` line
  # (the child halts with status 5 on it, or on EOF, from the start of
  # main/0, before or after `ready`), then a bounded wait for the exit
  # status. If none arrives in time, closes the port (EOF to the child) and
  # returns :not_observed; the child's watchdog and `timeout` still bound it.
  defp abort_child(port) do
    if Port.info(port) do
      try do
        Port.command(port, "abort\n")
      rescue
        ArgumentError -> :closed
      end
    end

    case await_exit(port, System.monotonic_time(:millisecond) + @stop_ms) do
      {:exited, status} ->
        {:exited, status}

      :closed ->
        :closed

      :timeout ->
        try do
          Port.close(port)
        rescue
          ArgumentError -> :closed
        end

        :not_observed
    end
  end

  # Waits for the port's exit status, discarding child output (never shown).
  # A port already closed with no pending status (its status was consumed
  # earlier) answers :closed at once.
  defp await_exit(port, deadline), do: elem(collect_exit(port, deadline, []), 0)

  # Like await_exit/2, also returning the complete output lines received.
  defp collect_exit(port, deadline, acc) do
    left =
      if Port.info(port), do: max(deadline - System.monotonic_time(:millisecond), 0), else: 0

    receive do
      {^port, {:exit_status, status}} -> {{:exited, status}, Enum.reverse(acc)}
      {^port, {:data, {:eol, line}}} -> collect_exit(port, deadline, [line | acc])
      {^port, {:data, _}} -> collect_exit(port, deadline, acc)
    after
      left -> {if(Port.info(port), do: :timeout, else: :closed), Enum.reverse(acc)}
    end
  end
end
