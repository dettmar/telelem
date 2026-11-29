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

  Credentials come only from the child's SNI callback (see the child's
  moduledoc). Checked here: the configured TLS options are exactly one
  external `sni_fun` with no captured environment and no credential option,
  also after `Plug.SSL.configure/1`; a successful handshake sends SNI
  `localhost`; a ClientHello without SNI is refused (`illegal_parameter` on
  the pinned `ssl`, see that test) and any other name gets
  `unrecognized_name`. Handshake failures are compared as fixed
  outcomes only (alert atom), never as bytes or alert text.

  One-shot listen permit (the `permit` tests, test-only): the child binds
  through `Telelem.Test.Serve.OneShotSSL`, the pinned SSL transport behind a
  one-shot launch permit (see both moduledocs). Observed: the bound listener
  serves exactly as above (TLS 1.3, ALPN, verified peer, SNI outcomes) and
  enforces the configured `handshake_timeout` on a TCP client that never
  sends a ClientHello; after an orderly `ThousandIsland.stop/2`, starting the
  same listener again in the same VM is denied in the listener's init with
  `:listen_permit_consumed` while the child's independent call counters show
  the wrapper entered twice and `ThousandIsland.Transports.SSL.listen/2` and
  `:ssl.listen/2` each called once; a permit revoked before the bind admits
  no delegated call at all; a delegated call that fails (`:eaddrinuse` on a
  port the child holds) still consumes the permit, and the retry on the
  freed port is denied without a second delegated call. Counters and
  outcomes are read only from the child's fixed lines.

  Not claimed: anything about requests that reach `Requester.run/5` (the
  child's primary configuration is inert; see the child's moduledoc), a
  production listener owner or production wiring of the permit, startup
  authorization, binds that bypass the wrapper, socket or listener lifetime
  after an abort or a failed start (in particular an abort after a bind
  that was not yet reported), teardown by any external supervisor, or
  Logger/telemetry silence beyond the point-in-time `Diagnostics.check/0`
  before the bind.
  """
  use ExUnit.Case, async: true

  alias Telelem.Serve.HTTP
  alias Telelem.Test.Serve.HTTPSLoopbackChild, as: Child
  alias Telelem.Test.Serve.OneShotSSL
  alias Telelem.Test.Serve.OneShotSSL.Permit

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
  # Pinned thousand_island 1.6.0 `ServerConfig` default handshake_timeout
  # (checked in the permit test) and the permit test's close deadline:
  # 2.5x the child's configured 1 s, half the default.
  @ti_default_handshake_ms 5_000
  @handshake_deadline_ms 2_500
  @prefix "telelem-loopback "
  @pre_ready ["apps ok", "contain ok", "pki ok", "holder ok", "inert ok", "diagnostics ok"]
  @permit_prelude ~w(apps contain observer pki holder inert permit) |> Enum.map(&(&1 <> " ok"))
  # TLS options that would carry credential material or a default identity.
  @credential_keys ~w(cert key certfile keyfile certs_keys sni_hosts password
                      cacerts cacertfile dh dhfile otp_app cipher_suite)a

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

  test "credential options: only an external sni_fun with no environment, no inline or default credentials" do
    tls = Child.tls_options()
    assert [sni_fun: fun] = tls
    assert fun == (&Child.SNI.sni/1)
    assert Function.info(fun, :type) == {:type, :external}
    assert Function.info(fun, :env) == {:env, []}

    opts = Child.bandit_options([primary: Child.inert_config(), path: Child.path()], tls)
    ti = Keyword.fetch!(opts, :thousand_island_options)
    assert Keyword.get_values(ti, :transport_options) == [tls]
    assert Enum.filter(Keyword.keys(opts) ++ Keyword.keys(ti), &(&1 in @credential_keys)) == []

    # What pinned Bandit 1.14.1 hands to Thousand Island for `scheme: :https`
    # (bandit.ex: the top-level ip/keyfile/certfile/otp_app/cipher_suite plus
    # ALPN, appended to transport_options, through Plug.SSL.configure/1).
    top = Keyword.take(opts, [:ip, :keyfile, :certfile, :otp_app, :cipher_suite])

    assert {:ok, configured} =
             Plug.SSL.configure(tls ++ top ++ [alpn_preferred_protocols: ["http/1.1"]])

    assert Keyword.get_values(configured, :sni_fun) == [fun]
    assert Enum.filter(Keyword.keys(configured), &(&1 in @credential_keys)) == []

    # This VM never starts the holder: every name is unrecognized, at once.
    assert Child.SNI.sni(~c"localhost") == :unrecognized
    assert Child.SNI.sni(~c"other.invalid") == :unrecognized
  end

  # Pinned OTP 28.5 / ssl 11.6.0.7: with no default certificate the TLS 1.3
  # server's certificate selection raises (`public_key:pkix_decode_cert([],
  # otp)`, function_clause) and `tls_server_connection_1_3` maps that to a
  # fatal `illegal_parameter` alert (`illegal_parameter_in_client_hello`),
  # not `handshake_failure`. The handshake is refused either way.
  test "absent SNI: no default credentials, refused with illegal_parameter (pinned ssl)" do
    with_child(fn child ->
      assert handshake(child, :disable) == {:tls_alert, :illegal_parameter}
    end)
  end

  test "wrong SNI: unrecognized_name for any name but exactly localhost" do
    with_child(fn child ->
      for name <- [~c"other.invalid", ~c"localhost.invalid", ~c"Localhost"] do
        assert handshake(child, name) == {:tls_alert, :unrecognized_name}
      end
    end)
  end

  test "lifecycle: abort while the boot barrier is held ends the child with status 5, no ready" do
    port = open_child(:held)
    deadline = System.monotonic_time(:millisecond) + @boot_ms
    # `held` is printed only once the stdin reader runs, and the child cannot
    # reach `ready` until `release`, which this test never sends.
    expect_line(%{owner: port}, deadline, "held")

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

  # ── One-shot listen permit ──────────────────────────────────────────────

  test "permit cell: exactly one of many concurrent claims wins; revoke only before the claim" do
    cell = Permit.new()
    assert Permit.state(cell) == :armed

    results =
      1..64
      |> Enum.map(fn _ -> Task.async(fn -> Permit.claim(cell) end) end)
      |> Task.await_many(5_000)

    assert Enum.frequencies(results) == %{:ok => 1, {:error, :listen_permit_consumed} => 63}
    assert Permit.revoke(cell) == {:error, :listen_permit_consumed}
    assert Permit.state(cell) == :claimed

    revoked = Permit.new()
    assert Permit.revoke(revoked) == :ok
    assert Permit.revoke(revoked) == :ok
    assert Permit.claim(revoked) == {:error, :listen_permit_revoked}
    assert Permit.state(revoked) == :revoked
  end

  test "permit transport: every Transport callback delegated, incl. handshake/2; unarmed VM denies listen" do
    Code.ensure_loaded!(OneShotSSL)
    callbacks = ThousandIsland.Transport.behaviour_info(:callbacks)
    assert {:handshake, 2} in callbacks
    assert Enum.reject(callbacks, fn {f, a} -> function_exported?(OneShotSSL, f, a) end) == []
    assert OneShotSSL.secure?()

    # This VM never arms a launch permit (only the child does), so the
    # wrapper denies before any delegated call; nothing is bound.
    assert OneShotSSL.listen(0, [ip: {127, 0, 0, 1}] ++ Child.tls_options()) ==
             {:error, :listen_permit_unarmed}

    # The permit options are the plain options plus exactly the transport
    # module and handshake timeout; TLS options are unchanged.
    plain =
      Child.bandit_options(
        [primary: Child.inert_config(), path: Child.path()],
        Child.tls_options()
      )

    permit = Child.permit_options(0)
    {plain_ti, plain_rest} = Keyword.pop!(plain, :thousand_island_options)
    {permit_ti, permit_rest} = Keyword.pop!(permit, :thousand_island_options)
    assert permit_rest == plain_rest

    assert permit_ti -- plain_ti == [
             transport_module: OneShotSSL,
             handshake_timeout: Child.handshake_ms()
           ]

    assert plain_ti -- permit_ti == []
    assert Keyword.get_values(permit_ti, :transport_options) == [Child.tls_options()]
  end

  test "permit: serves through the wrapper, enforces handshake_timeout, then an orderly reinit is denied before delegation" do
    child = start_child(:permit, @permit_prelude ++ ["diagnostics ok"])

    try do
      req = "POST /v1/not-the-route HTTP/1.1\r\nhost: localhost\r\ncontent-length: 0\r\n\r\n"
      assert_fixed(exchange(child, req), :not_found, "404 Not Found")
      assert handshake(child, ~c"other.invalid") == {:tls_alert, :unrecognized_name}
      assert handshake(child, :disable) == {:tls_alert, :illegal_parameter}

      # A TCP client that never sends a ClientHello: still open well before
      # the configured timeout, closed by the server (no bytes) after it and
      # well before the pinned default would have applied.
      assert %ThousandIsland.ServerConfig{}.handshake_timeout == @ti_default_handshake_ms
      assert Child.handshake_ms() < @handshake_deadline_ms
      assert @handshake_deadline_ms <= div(@ti_default_handshake_ms, 2)

      {early, outcome, elapsed} = silent_client(child)
      assert early == {:error, :timeout}
      assert outcome == {:closed, 0}
      assert elapsed >= div(Child.handshake_ms() * 9, 10)
      assert elapsed < @handshake_deadline_ms

      deadline = System.monotonic_time(:millisecond) + @stop_ms
      true = Port.command(child.owner, "reinit\n")
      expect_line(child, deadline, "unbind ok")
      expect_line(child, deadline, "reinit listen_permit_consumed")
      expect_line(child, deadline, "listen calls wrapper 2 transport 1 ssl 1")

      # The first listener is gone and nothing was bound in its place there.
      assert :gen_tcp.connect({127, 0, 0, 1}, child.port, [], @io_ms) == {:error, :econnrefused}
    after
      stop_child(child)
    end
  end

  test "permit revoked before the bind: the one bind is denied, no delegated listen" do
    expected =
      @permit_prelude ++
        [
          "revoke ok",
          "diagnostics ok",
          "bind listen_permit_revoked",
          "listen calls wrapper 1 transport 0 ssl 0",
          "stopped"
        ]

    assert run_to_exit(:revoked, expected) == {{:exited, 0}, expected}
  end

  test "permit consumed by a failed delegated listen: the retry on the freed port is denied" do
    expected =
      @permit_prelude ++
        [
          "occupier ok",
          "diagnostics ok",
          "bind eaddrinuse",
          "occupier close ok",
          "retry listen_permit_consumed",
          "port free ok",
          "listen calls wrapper 2 transport 1 ssl 1",
          "stopped"
        ]

    assert run_to_exit(:busy, expected) == {{:exited, 0}, expected}
  end

  # A plain TCP connection that sends nothing: one short read (expected to
  # time out while the server still waits for a ClientHello), then reads
  # until the server closes or @handshake_deadline_ms after connect. Only
  # outcomes and byte counts are returned; received bytes are never kept or
  # shown.
  defp silent_client(child) do
    {:ok, sock} = :gen_tcp.connect({127, 0, 0, 1}, child.port, [:binary, active: false], @io_ms)
    t0 = System.monotonic_time(:millisecond)

    try do
      early =
        case :gen_tcp.recv(sock, 0, div(Child.handshake_ms(), 4)) do
          {:ok, data} -> {:data, byte_size(data)}
          {:error, reason} -> {:error, reason}
        end

      outcome = tcp_until_closed(sock, t0 + @handshake_deadline_ms, 0)
      {early, outcome, System.monotonic_time(:millisecond) - t0}
    after
      :gen_tcp.close(sock)
    end
  end

  defp tcp_until_closed(sock, deadline, n) do
    left = max(deadline - System.monotonic_time(:millisecond), 0)

    case :gen_tcp.recv(sock, 0, left) do
      {:ok, data} -> tcp_until_closed(sock, deadline, n + byte_size(data))
      {:error, :closed} -> {:closed, n}
      {:error, :timeout} -> {:open_at_deadline, n}
      {:error, _} -> {:recv_error, n}
    end
  end

  # A child mode that runs to completion without control lines: its exit
  # status and its lines. A line is shown (without the prefix) only if it is
  # exactly one of `expected`; any other line, prefixed or not (for example
  # a `ready` line with its DER), is shown by size only.
  defp run_to_exit(mode, expected) do
    port = open_child(mode)
    {result, lines} = collect_exit(port, System.monotonic_time(:millisecond) + @boot_ms, [])

    if not match?({:exited, _}, result), do: _ = abort_child(port)

    shown =
      Enum.map(lines, fn
        @prefix <> text = line ->
          if text in expected, do: text, else: {:unexpected_line, byte_size(line)}

        other ->
          {:unexpected_line, byte_size(other)}
      end)

    {result, shown}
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

  # A handshake reduced to a fixed outcome; no socket data, alert text or
  # other bytes are kept or shown.
  defp handshake(child, sni) do
    case :ssl.connect({127, 0, 0, 1}, child.port, client_opts([child.ca], sni), @io_ms) do
      {:ok, sock} ->
        :ssl.close(sock)
        :connected

      {:error, {:tls_alert, {alert, _}}} when is_atom(alert) ->
        {:tls_alert, alert}

      {:error, _} ->
        :other_error
    end
  end

  defp client_opts(cacerts, sni \\ ~c"localhost") do
    [
      :binary,
      active: false,
      verify: :verify_peer,
      cacerts: cacerts,
      server_name_indication: sni,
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

  defp start_child(mode \\ :run, pre_ready \\ @pre_ready) do
    child = %{port: nil, ca: nil, owner: open_child(mode)}
    deadline = System.monotonic_time(:millisecond) + @boot_ms

    try do
      for want <- pre_ready, do: expect_line(child, deadline, want)

      {port, ca} = ready_line(child, deadline)
      %{child | port: port, ca: ca}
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
  defp open_child(mode) do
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

  # The next line must be exactly `want` (fixed text, safe to show); any
  # other line is reported by size only.
  defp expect_line(child, deadline, want) do
    line = next_line(child, deadline)

    if line != want,
      do: flunk("unexpected child line (#{byte_size(line)} bytes), expected #{inspect(want)}")

    :ok
  end

  # `ready <port> <root DER Base64>`; a malformed line is reported by size
  # only, never shown or put in a match error.
  defp ready_line(child, deadline) do
    line = next_line(child, deadline)

    with "ready " <> rest <- line,
         [port_s, ca_b64] <- String.split(rest, " "),
         {port, ""} when port > 0 and port < 65_536 <- Integer.parse(port_s),
         {:ok, ca} <- Base.decode64(ca_b64) do
      {port, ca}
    else
      _ -> flunk("malformed or unexpected ready line (#{byte_size(line)} bytes)")
    end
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
      expect_line(child, deadline, "stopped")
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
