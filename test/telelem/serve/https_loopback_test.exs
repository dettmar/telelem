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
  wrapper (90 s) bound it regardless. The test itself sends no OS signal.
  Only the unpublished-bind, owner-exit and accepted-teardown tests use
  numeric OS PIDs, and only to read `/proc` (below).

  Observed per request: TLS 1.3, a peer verified against the child's
  disposable root (and `localhost`), ALPN `http/1.1` while the client also
  offered `h2`, the exact fixed status line, header set and body, and the
  connection closed by the server after exactly that response.

  Credentials come only from the child's SNI callback (see the child's
  moduledoc). Checked here: the configured TLS options are exactly one
  external `sni_fun` with no captured environment and the send buffer, with no credential
  option, also after `Plug.SSL.configure/1`; a successful handshake sends SNI
  `localhost`; a ClientHello without SNI is refused (`illegal_parameter` on
  the pinned `ssl`, see that test) and any other name gets
  `unrecognized_name`. Handshake failures are compared as fixed
  outcomes only (alert atom), never as bytes or alert text.

  One-shot listen permit (the `permit` tests): the child binds
  through `Telelem.Serve.OneShotSSL`, the pinned SSL transport behind a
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

  Unpublished bind (test-only, Linux `/proc`): the child arms its one launch
  permit and binds through `Telelem.Test.Serve.HeldListenSSL`, which calls
  `OneShotSSL.listen/2` and, once that real permitted listen has succeeded,
  holds inside the listener's init, so `ready` is never printed (see the
  child's moduledoc). The child's independent counters show the wrapper
  entered once and `ThousandIsland.Transports.SSL.listen/2` and
  `:ssl.listen/2` each called once before the barrier. Before `abort` the
  test pins, read only from `/proc`: the wrapper as the port's own OS PID,
  `timeout` with exactly this test's arguments, leading its own process
  group, whose parent is this VM's `erl_child_setup`; the BEAM as the
  wrapper's only child, equal to the PID the child reported, `beam.smp` with
  exactly this test's VM arguments, in the wrapper's process group and this
  VM's network namespace, each by PID and start time; and exactly one LISTEN
  row on `127.0.0.1:<reported port>` whose socket inode is held by exactly
  one of that BEAM's descriptors and none of this VM's. After `abort`, with
  the exit status and end of output (`:eof`) awaited together under one
  deadline, since pinned OTP can deliver the status before the last partial
  output: exit status 5, no output at all (complete lines and partial
  fragments counted, never kept, so no `ready`), the port closed, no `/proc`
  entry with either pinned start time (a zombie counts as present) and no
  tcp/tcp6 row with that inode, read by the same readers that found them.
  Every `/proc` record used is validated field by field (socket table rows
  against the exact Linux full and request/TIME_WAIT layouts); a missing,
  unreadable, malformed or shifted entry fails the test, with fixed text
  only. Two local regressions cover the drain (an ordinary `sh` subprocess
  with partial output and status 5) and the row parser (synthetic rows,
  including a LISTEN row missing its inode).

  Exact owner exit (test-only, Linux `/proc`): the same held bind
  (`:owner_exit` mode; Bandit started by a monitored starter process in the
  child, and a final unchanged `Diagnostics.check/0` in the listener process
  immediately before the permit claim; see the child's moduledoc). The child
  verifies in its own VM that the returned listen socket's inet port is
  connected to, and linked only to, the `ThousandIsland.Listener` process
  holding it under the starter's `ThousandIsland.Server`, monitors exactly
  that process and that port, and reports the port's OS descriptor number.
  The test pins the wrapper, BEAM and LISTEN inode as in the unpublished-bind
  test and also requires the reported descriptor of that BEAM to link to that
  inode. Only then does it send `cancel`: the child kills exactly that
  listener process (a BEAM exit signal; no OS signal), and the test requires,
  under one deadline, the child's report that the listener's and the port's
  `DOWN` (both `:killed`), the start's failure with `:killed` and the
  starter's normal exit all arrived under the child's own deadline, with the
  counters unchanged (no retry or restart). Then, under the same deadline,
  while the same pinned BEAM is still live, `/proc` shows the inode in none
  of its descriptors and in neither shared tcp/tcp6 table, and no LISTEN row
  for the exact IPv4 endpoint 127.0.0.1:<bound port> in its IPv4 table (not
  a claim about other addresses or tcp6). That snapshot is
  retried (10 ms apart) only while every read is valid, the BEAM identity
  still matches and the old inode is still present; anything else fails at
  once. A line or snapshot is accepted only if taken before the deadline.
  That BEAM then answers `stop` with `stopped` and exits 0, with no other
  output (so no `ready`), each taken before the same deadline. In every other
  mode `cancel` is not a control
  line: the child halts with status 5 on it, as on any other line.

  Accepted teardown (test-only, Linux `/proc`): the child (`:accepted` mode)
  binds a one-shot listener as in the permit tests, but with a fixture-only
  plug (`HTTPSLoopbackChild.Fixed`, one fixed length-delimited `GET`
  response), which asks for no close, so a completed
  response leaves the connection open; the test pins exactly that options
  difference. Over one verified TLS 1.3 / ALPN `http/1.1` connection this
  test sends one fixed `GET` and reads the whole response by its
  `content-length` (exact status, header set and body; no `connection`
  header, no close; mismatches fail with fixed text only, never the bytes).
  Claimed: a completed response on one accepted connection that is still
  open (its server side ESTABLISHED and held by the BEAM, below); not that
  the handler had re-armed or was idle (the child observes nothing about the
  connection). The child reports its OS PID (`accepted pid`), used only for
  `/proc`. Before any teardown the test pins the wrapper,
  BEAM and LISTEN inode as in the owner-exit test, plus a second, distinct
  inode: the one ESTABLISHED row with the full tuple (127.0.0.1:bound port,
  127.0.0.1:client port), held by exactly one BEAM descriptor and none of
  this VM's. Then `unbind`: the child's ordinary `ThousandIsland.stop/2`
  (default handler shutdown, no kill, no forced reason). Under one
  absolute deadline, in either order, this client's next read is `:closed`
  with no bytes (it never closed or wrote first) and the child reports the
  stop returned and the listener's link exited `:normal` (`unbind ok`), with
  unchanged counters (no retry bind). Then, as in the owner-exit test (same
  bounded retry), the same live BEAM holds neither inode, neither is in
  either table, and its IPv4 table has no LISTEN row for exactly
  127.0.0.1:<bound port>; the BEAM then answers
  `stop` and exits 0 with no other output. `unbind` is a control line only
  in this mode.

  Not claimed: anything about requests that reach `Requester.run/5` (the
  child's primary configuration is inert; see the child's moduledoc), a
  production listener owner or production wiring of the permit, startup
  authorization, binds that bypass the wrapper, socket or listener lifetime
  after a failed start other than the exercised exit of the exact listener
  process holding an unpublished bind, after any abort other than the
  exercised one after an unpublished bind, or beyond this one child VM (its
  own helper processes, such as its `erl_child_setup`, are not tracked),
  graceful listener teardown other than the exercised ordinary stop with
  one still-open accepted connection after a complete response (not whether
  its handler was idle or re-armed, not with a request in flight,
  several connections, a connection still in the listen backlog, or
  `Telelem.Serve.HTTP`), which process
  closed which socket or in what order during that stop, the exit of any
  other process (Bandit or
  Thousand Island supervisor, acceptor, a process that received the socket),
  any other exit reason, ownership transfer or explicit close, a kill after
  acceptors started or connections were accepted, an in-VM (same VM) abort,
  teardown by any external supervisor, what happens to OTP `ssl`'s listen
  tracker processes, or Logger/telemetry silence beyond the point-in-time
  `Diagnostics.check/0` checks before the bind.
  """
  use ExUnit.Case, async: true

  alias Telelem.Serve.{HTTP, Listener, OneShotSSL}
  alias Telelem.Serve.OneShotSSL.Permit
  alias Telelem.Test.Serve.HeldListenSSL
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
  # Pinned thousand_island 1.6.0 `ServerConfig` default handshake_timeout
  # (checked in the permit test) and the permit test's close deadline:
  # 2.5x the child's configured 1 s, half the default.
  @ti_default_handshake_ms 5_000
  @handshake_deadline_ms 2_500
  @prefix "telelem-loopback "
  @pre_ready ["apps ok", "contain ok", "pki ok", "holder ok", "inert ok", "diagnostics ok"]
  @permit_prelude ~w(apps contain observer pki holder inert permit) |> Enum.map(&(&1 <> " ok"))
  @owned_prelude ~w(apps contain observer pki inert) |> Enum.map(&(&1 <> " ok"))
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

  test "TLS options: an external sni_fun with no environment and a send buffer, no inline or default credentials" do
    tls = Child.tls_options()
    assert [sni_fun: fun, sndbuf: 65_536, sender_spawn_opts: [fullsweep_after: 0]] = tls
    assert fun == (&Listener.SNI.sni/1)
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
    assert Keyword.get_values(configured, :sndbuf) == [65_536]
    assert Enum.filter(Keyword.keys(configured), &(&1 in @credential_keys)) == []

    # This VM never starts the holder: every name is unrecognized, at once.
    assert Listener.SNI.sni(~c"localhost") == :unrecognized
    assert Listener.SNI.sni(~c"other.invalid") == :unrecognized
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
    port = open_child(:held, [:eof])
    deadline = System.monotonic_time(:millisecond) + @boot_ms
    # `held` is printed only once the stdin reader runs, and the child cannot
    # reach `ready` until `release`, which this test never sends.
    expect_line(%{owner: port}, deadline, "held")

    true = Port.command(port, "abort\n")
    assert_aborted_silent(port)
  end

  test "lifecycle: cancel outside the owner exit mode is any other line: status 5, no ready" do
    port = open_child(:held, [:eof])
    expect_line(%{owner: port}, System.monotonic_time(:millisecond) + @boot_ms, "held")

    true = Port.command(port, "cancel\n")
    assert_aborted_silent(port)
  end

  test "lifecycle: abort after ready ends the child with status 5" do
    child = start_child()
    assert abort_child(child.owner) == {:exited, 5}
    assert_port_closed(child.owner)
  end

  test "held-listen transport: every Transport callback delegated, incl. handshake/2; only the transport module differs" do
    Code.ensure_loaded!(HeldListenSSL)
    callbacks = ThousandIsland.Transport.behaviour_info(:callbacks)
    assert {:handshake, 2} in callbacks
    assert Enum.reject(callbacks, fn {f, a} -> function_exported?(HeldListenSSL, f, a) end) == []
    assert HeldListenSSL.secure?()

    # Like the wrapper it calls, this VM has no launch permit: denied before
    # any delegated call; nothing is bound and the barrier is not reached.
    assert HeldListenSSL.listen(0, [ip: {127, 0, 0, 1}] ++ Child.tls_options()) ==
             {:error, :listen_permit_unarmed}

    {permit_ti, permit_rest} = Keyword.pop!(Child.permit_options(0), :thousand_island_options)
    {held_ti, held_rest} = Keyword.pop!(Child.unpublished_options(), :thousand_island_options)
    assert held_rest == permit_rest
    assert held_ti -- permit_ti == [transport_module: HeldListenSSL]
    assert permit_ti -- held_ti == [transport_module: OneShotSSL]
    assert Keyword.get_values(held_ti, :transport_options) == [Child.tls_options()]
  end

  test "lifecycle: abort after a real one-shot bind that was never published ends the pinned child BEAM and its LISTEN socket" do
    port = open_child(:unpublished, [:eof])
    child = %{owner: port}
    deadline = System.monotonic_time(:millisecond) + @boot_ms

    # Everything before `abort` aborts the child on failure (bounded).
    pinned =
      try do
        for want <- @permit_prelude ++ ["diagnostics ok"], do: expect_line(child, deadline, want)
        # One permit claim and exactly one delegated listen, counted
        # independently of the permit, before the barrier holds.
        expect_line(child, deadline, "listen calls wrapper 1 transport 1 ssl 1")
        {bound, reported} = held_line(child, deadline)
        redacted(fn -> pin_unpublished(port, bound, reported, :unpublished) end)
      rescue
        e ->
          _ = abort_child(port)
          close_port(port)
          reraise e, __STACKTRACE__
      end

    true = Port.command(port, "abort\n")
    assert_aborted_silent(port)

    # The exit status is reported only after this VM's erl_child_setup reaped
    # `timeout`, which exits only after reaping the BEAM. Both pinned
    # processes and the socket inode must be gone, read by the same validated
    # readers that found them.
    redacted(fn ->
      check(link("/proc/self/ns/net") == pinned.net, "network namespace after exit")
      check(proc_after(pinned.beam) == :gone, "beam gone")
      check(proc_after(pinned.wrapper) == :gone, "wrapper gone")
      check(inode_rows(pinned.inode) == 0, "socket inode gone")
    end)
  end

  test "owner exit: killing the verified listener process that owns a held one-shot TLS listen socket closes it in the still-live child BEAM; the start fails, no ready" do
    port = open_child(:owner_exit, [:eof])
    child = %{owner: port}
    deadline = System.monotonic_time(:millisecond) + @boot_ms
    calls = "listen calls wrapper 1 transport 1 ssl 1"
    held = @permit_prelude ++ ["diagnostics ok", "listener diagnostics ok", calls]
    cancelled = ["owner down killed", "port down killed", "start failed listener killed", calls]

    # Everything before the final drain aborts the child on failure (bounded).
    # The try returns the cancellation deadline, which also bounds the drain.
    deadline =
      try do
        for want <- held, do: expect_line(child, deadline, want)
        {bound, reported, fd} = owner_line(child, deadline)

        # The pins of the unpublished-bind test, plus: the descriptor number the
        # child read from the listener's inet port is the one BEAM descriptor
        # that holds the LISTEN row's inode.
        pinned =
          redacted(fn ->
            pinned = pin_unpublished(port, bound, reported, :owner_exit)
            check(fd_link(reported, fd) == ~c"socket:[#{pinned.inode}]", "reported descriptor")
            check(pinned.held == [{pinned.inode, Integer.to_string(fd)}], "reported descriptor")
            pinned
          end)

        # Only now does the child kill that listener process (in its own VM),
        # and report the owner and port DOWNs and the failed start under its
        # own deadline. This test takes those lines and the release below
        # under one absolute deadline, each only if taken before it.
        deadline = System.monotonic_time(:millisecond) + @stop_ms
        true = Port.command(port, "cancel\n")
        for want <- cancelled, do: expect_line_before(child, deadline, want)

        # Same pinned BEAM, still live; the inode is in none of its descriptors
        # and in neither shared socket table (bounded retry; see released/2).
        redacted(fn -> released(pinned, deadline) end)

        # That BEAM still answers a control line after the cancel, before the
        # same deadline.
        true = Port.command(port, "stop\n")
        expect_line_before(child, deadline, "stopped")
        deadline
      rescue
        e ->
          _ = abort_child(port)
          close_port(port)
          reraise e, __STACKTRACE__
      end

    # Exit status 0 and end of output, with nothing else, only if the drain
    # (including its final flush) finished before the same deadline.
    {result, counts} = drain_exit(port, deadline)
    drained = System.monotonic_time(:millisecond)
    assert {result, counts} == {{:exited, 0}, %{lines: 0, fragments: 0, ready: 0}}
    if drained >= deadline, do: flunk("child exit taken at or after the deadline")
    assert_port_closed(port)
  end

  test "accepted teardown: the ordinary stop of a one-shot listener closes its still-open accepted TLS connection after a complete response, and both sockets in the still-live child BEAM" do
    # The fixture options are the permit options with only the plug replaced;
    # TLS, transport, request cap and timeouts are unchanged.
    accepted = Child.accepted_options()
    permit = Child.permit_options(0)

    assert Keyword.delete(accepted, :plug) == Keyword.delete(permit, :plug)
    assert Keyword.fetch!(accepted, :plug) == {Child.Fixed, Child.path()}

    port = open_child(:accepted, [:eof])
    calls = "listen calls wrapper 1 transport 1 ssl 1"
    boot = System.monotonic_time(:millisecond) + @boot_ms

    # Everything before the final drain aborts the child on failure (bounded).
    # The try returns the teardown deadline, which also bounds the drain.
    deadline =
      try do
        # Diagnostics, then the bind with nothing but `diagnostics ok` between.
        for want <- @permit_prelude ++ ["diagnostics ok"],
            do: expect_line(%{owner: port}, boot, want)

        {bound, ca} = ready_line(%{owner: port}, boot)
        reported = pid_line(%{owner: port}, boot)
        child = %{owner: port, port: bound, ca: ca}
        {:ok, sock} = :ssl.connect({127, 0, 0, 1}, bound, client_opts([ca]), @io_ms)

        try do
          tls = tls_evidence(child, sock)

          if tls != %{protocol: :"tlsv1.3", alpn: {:ok, "http/1.1"}, path_valid: true},
            do: flunk("accepted: not verified TLS 1.3 with ALPN http/1.1")

          peer =
            case :ssl.sockname(sock) do
              {:ok, {{127, 0, 0, 1}, peer}} -> peer
              _ -> flunk("accepted: client sockname not loopback")
            end

          # One fixed GET on this connection; the whole response is read by
          # its length, with no close, and compared with fixed failures only.
          :ok = :ssl.send(sock, "GET #{Child.path()} HTTP/1.1\r\nhost: localhost\r\n\r\n")
          {head, body} = recv_response(sock, System.monotonic_time(:millisecond) + @io_ms, "")
          if not keep_alive_response?(head, body), do: flunk("accepted: unexpected response")

          # The pins of the owner exit test (wrapper, BEAM, LISTEN inode and
          # its one descriptor) plus the accepted connection's own inode by
          # its full tuple, still ESTABLISHED, and its one descriptor, all
          # after the complete response and before `unbind`.
          pinned = redacted(fn -> pin_unpublished(port, bound, reported, :accepted, peer) end)

          # The ordinary stop, while the connection is still open and this
          # client has not closed or written anything since the response.
          # Under one absolute deadline, in either order: the peer's close
          # (no bytes) and the child's stop acknowledgement, then the
          # unchanged counters.
          deadline = System.monotonic_time(:millisecond) + @stop_ms
          true = Port.command(port, "unbind\n")
          closed = :ssl.recv(sock, 0, max(deadline - System.monotonic_time(:millisecond), 0))
          if closed != {:error, :closed}, do: flunk("peer did not close the open connection")

          if System.monotonic_time(:millisecond) >= deadline,
            do: flunk("peer close at or after the deadline")

          for want <- ["unbind ok", calls], do: expect_line_before(child, deadline, want)

          # Same pinned BEAM, still live: neither inode in any of its
          # descriptors or in either shared table, and no LISTEN row for
          # exactly 127.0.0.1:`bound` in its IPv4 table (bounded retry; see
          # released/2).
          redacted(fn -> released(pinned, deadline) end)

          # That BEAM still answers a control line, before the same deadline.
          true = Port.command(port, "stop\n")
          expect_line_before(child, deadline, "stopped")
          deadline
        after
          :ssl.close(sock)
        end
      rescue
        e ->
          _ = abort_child(port)
          close_port(port)
          reraise e, __STACKTRACE__
      end

    {result, counts} = drain_exit(port, deadline)
    drained = System.monotonic_time(:millisecond)
    assert {result, counts} == {{:exited, 0}, %{lines: 0, fragments: 0, ready: 0}}
    if drained >= deadline, do: flunk("child exit taken at or after the deadline")
    assert_port_closed(port)
  end

  # `accepted pid <os pid>`; a malformed line is reported by size only.
  defp pid_line(child, deadline) do
    line = next_line(child, deadline)

    with "accepted pid " <> pid_s <- line,
         {:ok, pid} when pid > 1 <- decimal(pid_s) do
      pid
    else
      _ -> flunk("malformed or unexpected accepted pid line (#{byte_size(line)} bytes)")
    end
  end

  # The fixture's response, exactly: status line `200 OK`, the fixed body,
  # and as headers exactly one `date`, Plug's default cache-control and
  # Bandit's content-length, each once; no `connection` header (keep-alive
  # is the HTTP/1.1 default; pinned Bandit adds `connection: close` when it
  # closes). A boolean, so no byte reaches a failure message.
  defp keep_alive_response?(head, body) do
    with true <- body == Child.Fixed.body(),
         ["HTTP/1.1 200 OK" | lines] <- String.split(head, "\r\n"),
         headers = Enum.map(lines, &:binary.split(&1, ": ")),
         true <- Enum.all?(headers, &match?([_, _], &1)),
         [_] <- for(["date", _] = h <- headers, do: h) do
      Enum.sort(for [n, _] = h <- headers, n != "date", do: h) == [
        ["cache-control", "max-age=0, private, must-revalidate"],
        ["content-length", Integer.to_string(byte_size(body))]
      ]
    else
      _ -> false
    end
  end

  # Regression for drain_exit/2 on an ordinary local subprocess (no network):
  # on pinned OTP the final partial output can arrive after the exit status;
  # status 5 with nonempty output, partial or complete, never reads as
  # silence. Output is a fixed literal, counted only.
  test "abort drain: status 5 with trailing partial output is counted, never silence" do
    sh = System.find_executable("sh") || flunk("sh not on PATH")

    for {script, want} <- [
          {"printf partial; exit 5", %{lines: 0, fragments: 1, ready: 0}},
          {"printf 'line\\npartial'; exit 5", %{lines: 1, fragments: 1, ready: 0}},
          {"exit 5", %{lines: 0, fragments: 0, ready: 0}}
        ] do
      port = Port.open({:spawn_executable, sh}, port_options(["-c", script], [], [:eof]))
      {result, counts} = drain_exit(port, System.monotonic_time(:millisecond) + @stop_ms)
      assert {result, counts} == {{:exited, 5}, want}
      assert silent?(counts) == (want.lines + want.fragments == 0)
      assert_port_closed(port)
    end
  end

  # Regression for tcp_row/2 on synthetic rows in the pinned runner's layouts
  # (made-up addresses and inodes; no socket is read).
  test "socket table rows: only the exact full and short layouts parse; a LISTEN row missing its inode is rejected" do
    head =
      "   0: 0100007F:E989 00000000:0000 0A 00000000:00000000 00:00000000 00000000  1000        0"

    ptr = "0000000000000000"
    listen = "#{head} 4242 1 #{ptr} 100 0 0 10 0"

    tw =
      "   1: 0100007F:9062 0100007F:E989 06 00000000:00000000 03:00001765 00000000     0        0 0 3 #{ptr}"

    six = String.duplicate("0", 24) <> "01000000"

    listen6 =
      "   0: #{six}:ADB9 #{String.duplicate("0", 32)}:0000 0A 00000000:00000000 00:00000000 00000000  1000        0 4243 1 #{ptr} 100 0 0 10 0"

    assert tcp_row(listen, :tcp) ==
             {:ok, %{local: "0100007F:E989", remote: "00000000:0000", st: "0A", inode: 4242}}

    assert tcp_row(tw, :tcp) ==
             {:ok, %{local: "0100007F:9062", remote: "0100007F:E989", st: "06", inode: 0}}

    assert {:ok, %{inode: 4243}} = tcp_row(listen6, :tcp6)

    # An orphaned FIN_WAIT2 time-wait socket: the short layout, state 05.
    assert {:ok, %{st: "05", inode: 0}} = tcp_row(String.replace(tw, " 06 ", " 05 "), :tcp)
    assert tcp_row(String.replace(tw, " 06 ", " 01 "), :tcp) == :error

    # A LISTEN row with its inode missing: every later field shifts left by
    # one (refcount where the inode was). Also 12-field LISTEN rows, extra or
    # missing tail fields, a short row with a nonzero inode, a wrong-family
    # address and a non-canonical number.
    assert tcp_row("#{head} 1 #{ptr} 100 0 0 10 0", :tcp) == :error
    assert tcp_row("#{head} 0 1 #{ptr}", :tcp) == :error
    assert tcp_row("#{head} 4242 1 #{ptr}", :tcp) == :error
    assert tcp_row(listen <> " 0", :tcp) == :error
    assert tcp_row(String.replace(tw, " 0 3 ", " 7 3 "), :tcp) == :error
    assert tcp_row(listen, :tcp6) == :error
    assert tcp_row(String.replace(listen, " 4242 ", " 04242 "), :tcp) == :error
  end

  # After `abort` on a port opened with `:eof`: exit status 5 and end of
  # output, then no output at all (complete lines and partial fragments
  # counted, contents neither kept nor shown, so no `ready` either), and the
  # port closed. Fixed messages only.
  defp assert_aborted_silent(port) do
    {result, counts} = drain_exit(port, System.monotonic_time(:millisecond) + @stop_ms)

    if result != {:exited, 5} do
      _ = abort_child(port)
      close_port(port)
      flunk("child did not exit with status 5 and end of output on abort: #{inspect(result)}")
    end

    if not silent?(counts), do: flunk("child output after abort: #{inspect(counts)}")
    assert_port_closed(port)
  end

  defp silent?(counts), do: counts == %{lines: 0, fragments: 0, ready: 0}

  defp assert_port_closed(port) do
    if Port.info(port) != nil, do: flunk("child port still open after its exit status")
    :ok
  end

  defp close_port(port) do
    Port.close(port)
  rescue
    ArgumentError -> :ok
  end

  # Waits, under one absolute deadline, for both the exit status and `eof`
  # of a port opened with `:eof`, counting output without keeping it:
  # complete lines, partial (`:noeol`) fragments, and complete lines with
  # the `ready` prefix. Pinned OTP 28 (erts 16.4.0.7) delivers the exit
  # status before the final `:noeol` fragment; without `:eof` the port is
  # already closed by then. With `:eof` the port stays open and `eof` comes
  # after all output, so only both together end the wait. Then the port is
  # closed and any message already queued for it is still counted. Returns
  # `{:exited, status}`, or `{:incomplete, status_or_nil, eof?}` at the
  # deadline.
  defp drain_exit(port, deadline) do
    acc = drain(port, deadline, %{status: nil, eof: false, lines: 0, fragments: 0, ready: 0})
    close_port(port)
    acc = drain(port, :flush, acc)
    counts = Map.take(acc, [:lines, :fragments, :ready])

    case acc do
      %{status: s, eof: true} when is_integer(s) -> {{:exited, s}, counts}
      %{status: s, eof: eof} -> {{:incomplete, s, eof}, counts}
    end
  end

  defp drain(_port, deadline, %{status: s, eof: true} = acc)
       when is_integer(s) and deadline != :flush,
       do: acc

  defp drain(port, deadline, acc) do
    left =
      if deadline == :flush,
        do: 0,
        else: max(deadline - System.monotonic_time(:millisecond), 0)

    receive do
      {^port, {:exit_status, s}} when acc.status == nil ->
        drain(port, deadline, %{acc | status: s})

      {^port, :eof} when not acc.eof ->
        drain(port, deadline, %{acc | eof: true})

      {^port, {:data, {:eol, line}}} ->
        ready = if String.starts_with?(line, @prefix <> "ready"), do: 1, else: 0
        drain(port, deadline, %{acc | lines: acc.lines + 1, ready: acc.ready + ready})

      {^port, {:data, _}} ->
        drain(port, deadline, %{acc | fragments: acc.fragments + 1})
    after
      left -> acc
    end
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

  test "owner options: the reviewed permit options, without the fixture's handshake timeout" do
    plug = {HTTP, [primary: Child.inert_config(), path: Child.path()]}

    want =
      Keyword.update!(
        Child.permit_options(0),
        :thousand_island_options,
        &Keyword.delete(&1, :handshake_timeout)
      )

    assert Listener.options(plug, 0, Child.connections()) == want
    # Malformed material, port, connections or final check: refused before the permit is armed.
    material = %{cert: "synthetic", key: {:PrivateKeyInfo, "synthetic"}}

    check = fn -> :ok end

    for {m, port, connections, final} <- [
          {nil, 0, 512, check},
          {%{material | key: "synthetic"}, 0, 512, check},
          {material, 65_536, 512, check},
          {material, 0, nil, check},
          {material, 0, 512, nil},
          {material, 0, 512, :ok}
        ],
        do: assert(Listener.start(m, plug, port, connections, final) == :error)

    assert Permit.claim() == {:error, :listen_permit_unarmed}
    assert Permit.final_check() == {:error, :final_check_refused}
  end

  test "owner: serves with the material handed over, then stops the listener and the holder" do
    child = start_child(:owned, @owned_prelude)

    try do
      req = "POST /v1/not-the-route HTTP/1.1\r\nhost: localhost\r\ncontent-length: 0\r\n\r\n"
      assert_fixed(exchange(child, req), :not_found, "404 Not Found")
    after
      stop_child(child)
    end
  end

  test "owner: a killed listener never rebinds or ends the runner; a second start is refused" do
    child = start_child(:owned, @owned_prelude)

    try do
      deadline = System.monotonic_time(:millisecond) + @stop_ms
      true = Port.command(child.owner, "crash\n")
      expect_line(child, deadline, "crash contained")
      # The first listen, then the supervisor's three denied restarts.
      expect_line(child, deadline, "listen calls wrapper 4 transport 1 ssl 1")
      assert :gen_tcp.connect({127, 0, 0, 1}, child.port, [], @io_ms) == {:error, :econnrefused}
    after
      stop_child(child)
    end
  end

  test "owner: a telemetry handler attached before the start is refused inside listen" do
    expected =
      @owned_prelude ++
        ["start refused", "listen calls wrapper 1 transport 0 ssl 0", "stopped"]

    assert run_to_exit(:owned_refused, expected) == {{:exited, 0}, expected}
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

  # ── Unpublished bind: /proc identity and socket ownership ──────────────
  #
  # Read-only /proc evidence, Linux only. Every reader validates the whole
  # record it relies on and fails closed: a missing, unreadable, malformed or
  # shifted entry fails the test (before `abort` the test's rescue then aborts
  # the child, bounded). Failures name the check in fixed text only, never a
  # PID, path, argument or socket row, and `redacted/1` turns any other
  # exception from these readers into one fixed failure, so no exception
  # message or stacktrace argument carries /proc content. Absence is
  # concluded only by the same validated readers that first found the
  # process or socket.

  defp redacted(fun) do
    fun.()
  rescue
    e in ExUnit.AssertionError -> reraise e, __STACKTRACE__
    _ -> flunk("unpublished: /proc evidence reader raised")
  end

  # `listen held <port> <os pid>`; a malformed line is reported by size only.
  defp held_line(child, deadline) do
    line = next_line(child, deadline)

    with "listen held " <> rest <- line,
         [port_s, pid_s] <- String.split(rest, " "),
         {:ok, port} when port > 0 and port < 65_536 <- decimal(port_s),
         {:ok, pid} when pid > 1 <- decimal(pid_s) do
      {port, pid}
    else
      _ -> flunk("malformed or unexpected listen held line (#{byte_size(line)} bytes)")
    end
  end

  # After `cancel` (or `unbind`): one snapshot of the pinned BEAM and the old
  # sockets, by the same validated readers; repeated only while the snapshot
  # is valid, the BEAM is the pinned one (stat, wrapper's only child,
  # namespace, before and after the socket reads) and an old inode is still
  # present (each in at most its pinned descriptor and at most one table
  # row) or the old LISTEN inode is still the only LISTEN row for exactly
  # 127.0.0.1:<pinned port> in the BEAM's IPv4 table (no other address or
  # tcp6 is read for LISTEN rows; the inode scans read tcp and tcp6). Any
  # reader failure, identity change, other count or other such LISTEN row
  # fails at once. Absence of every pinned inode and of any such LISTEN row
  # is accepted only from a snapshot started and completed
  # before `deadline`; a snapshot is not started at or after it, and at the
  # deadline it fails.
  @release_poll_ms 10
  defp released(pinned, deadline) do
    if System.monotonic_time(:millisecond) >= deadline,
      do: flunk("unpublished: socket not released before the deadline")

    {wpid, _} = pinned.wrapper
    {beam, _} = pinned.beam
    check(same_process(live_stat(beam, "beam"), pinned.stat), "beam live after teardown")
    check(children(wpid) == [beam], "wrapper children after teardown")
    check(link("/proc/#{beam}/ns/net") == pinned.net, "network namespace after teardown")

    present =
      Enum.map(pinned.held, fn {inode, fd} ->
        fds = socket_fds(beam, inode)
        rows = inode_rows(inode)
        check(fds in [0, 1] and rows in [0, 1], "socket counts after teardown")

        if fds == 1,
          do: check(fd_link(beam, fd) == ~c"socket:[#{inode}]", "descriptor after teardown")

        fds + rows
      end)

    listening = listen_inodes(beam, pinned.bound)
    check(listening in [[], [pinned.inode]], "IPv4 LISTEN rows on 127.0.0.1:port after teardown")
    check(same_process(live_stat(beam, "beam"), pinned.stat), "beam re-read after teardown")
    check(children(wpid) == [beam], "wrapper children re-read after teardown")
    check(link("/proc/#{beam}/ns/net") == pinned.net, "network namespace re-read after teardown")
    left = deadline - System.monotonic_time(:millisecond)

    cond do
      left <= 0 ->
        flunk("unpublished: socket not released before the deadline")

      Enum.sum(present) == 0 and listening == [] ->
        :ok

      true ->
        Process.sleep(min(@release_poll_ms, left))
        released(pinned, deadline)
    end
  end

  # expect_line/3, and the line must have been taken before `deadline`
  # (`receive ... after 0` still takes a message queued after it).
  defp expect_line_before(child, deadline, want) do
    expect_line(child, deadline, want)

    if System.monotonic_time(:millisecond) >= deadline,
      do: flunk("child line #{inspect(want)} taken at or after the deadline")

    :ok
  end

  # `owner held <port> <os pid> <fd>`; a malformed line is reported by size
  # only.
  defp owner_line(child, deadline) do
    line = next_line(child, deadline)

    with "owner held " <> rest <- line,
         [port_s, pid_s, fd_s] <- String.split(rest, " "),
         {:ok, port} when port > 0 and port < 65_536 <- decimal(port_s),
         {:ok, pid} when pid > 1 <- decimal(pid_s),
         {:ok, fd} when fd > 0 <- decimal(fd_s) do
      {port, pid, fd}
    else
      _ -> flunk("malformed or unexpected owner held line (#{byte_size(line)} bytes)")
    end
  end

  # Pins the wrapper and the BEAM of the child started in `mode` by (PID,
  # start time) and finds the one LISTEN socket on 127.0.0.1:`bound`, held by
  # that BEAM (and, with `peer`, its accepted connection; see below).
  defp pin_unpublished(port, bound, reported, mode, peer \\ nil) do
    # /proc/net/tcp prints the IPv4 address in host byte order.
    check(:erlang.system_info(:endian) == :little, "little-endian host")
    own = own_os_pid()

    wpid =
      case Port.info(port, :os_pid) do
        {:os_pid, n} when is_integer(n) and n > 1 -> n
        _ -> flunk("unpublished: no OS PID for the port")
      end

    {timeout, args} = child_argv(mode)

    # The wrapper: this port's own OS process, `timeout` with exactly the
    # arguments this test gave it, leading its own process group, forked by
    # this VM's erl_child_setup.
    w = live_stat(wpid, "wrapper")
    check(w.pgrp == wpid, "wrapper process group")
    check(cmdline(wpid) == [timeout | args], "wrapper cmdline")
    setup = live_stat(w.ppid, "wrapper parent")
    check({setup.comm, setup.ppid} == {"erl_child_setup", own}, "wrapper parent")

    # The BEAM: the wrapper's only child, the PID the child VM reported
    # itself, beam.smp with exactly this test's VM arguments, in the
    # wrapper's process group and this VM's network namespace.
    check(children(wpid) == [reported], "wrapper children")
    b = live_stat(reported, "beam")
    check({b.comm, b.ppid, b.pgrp} == {"beam.smp", wpid, wpid}, "beam stat")
    check(b.start >= w.start, "beam start time")
    [exe | rest] = cmdline(reported)
    tail = vm_args(mode) ++ ["--"]
    check(Path.basename(exe) == "beam.smp", "beam executable")
    check(Enum.take(rest, -length(tail)) == tail, "beam cmdline")
    net = link("/proc/#{reported}/ns/net")
    check(net == link("/proc/self/ns/net"), "network namespace")

    # Exactly one LISTEN row on 127.0.0.1:`bound` in that namespace; its
    # socket is held by exactly one of the BEAM's descriptors and none of
    # this VM's, and this VM's own tcp/tcp6 reader (used again after the
    # exit) sees exactly one row with that inode.
    inode =
      case listen_inodes(reported, bound) do
        [inode] -> inode
        _ -> flunk("unpublished: not exactly one LISTEN row on the reported port")
      end

    held = [owned_socket(reported, own, inode, "")]

    # With `peer` (the accepted test): also exactly one ESTABLISHED row with
    # the full tuple local 127.0.0.1:`bound`, remote 127.0.0.1:`peer` (this
    # VM's client), a second inode held, like the first, by exactly one of
    # the BEAM's descriptors and none of this VM's.
    held =
      if peer do
        accepted =
          case tuple_inodes(reported, bound, peer, "01") do
            [accepted] when accepted != inode -> accepted
            _ -> flunk("unpublished: not exactly one ESTABLISHED row for the accepted tuple")
          end

        held ++ [owned_socket(reported, own, accepted, "accepted ")]
      else
        held
      end

    # Still the same two processes after the scan (no PID reuse in between).
    check(same_process(live_stat(wpid, "wrapper"), w), "wrapper re-read")
    check(same_process(live_stat(reported, "beam"), b), "beam re-read")
    check(children(wpid) == [reported], "wrapper children re-read")
    check(link("/proc/#{reported}/ns/net") == net, "network namespace re-read")

    %{
      wrapper: {wpid, w.start},
      beam: {reported, b.start},
      inode: inode,
      bound: bound,
      held: held,
      net: net,
      stat: b
    }
  end

  # `{inode, fd}`: the one BEAM descriptor that holds `inode`; none of this
  # VM's does, and this VM's own tcp/tcp6 reader sees exactly one row with it.
  defp owned_socket(beam, own, inode, what) do
    fd =
      case socket_fd_list(beam, inode) do
        [fd] -> fd
        _ -> flunk("unpublished: #{what}beam socket fd check failed")
      end

    check(socket_fds(own, inode) == 0, "#{what}test VM socket fd")
    check(inode_rows(inode) == 1, "#{what}socket inode present")
    {inode, fd}
  end

  defp check(true, _what), do: :ok
  defp check(_, what), do: flunk("unpublished: #{what} check failed")

  defp same_process(a, b), do: Map.delete(a, :state) == Map.delete(b, :state)

  defp own_os_pid do
    case decimal(List.to_string(:os.getpid())) do
      # 1 when this VM is a container's init.
      {:ok, pid} when pid > 0 -> pid
      _ -> flunk("unpublished: own OS PID check failed")
    end
  end

  # A canonical non-negative decimal: digits only, no sign, no leading zero.
  defp decimal(s) do
    if is_binary(s) and s =~ ~r/\A(0|[1-9][0-9]{0,18})\z/,
      do: {:ok, String.to_integer(s)},
      else: :error
  end

  defp live_stat(pid, what) do
    case proc_stat(pid) do
      {:ok, %{state: state} = stat} when state not in ["Z", "X", "x"] -> stat
      _ -> flunk("unpublished: no live /proc entry for the #{what}")
    end
  end

  # After the exit: `:gone` if the pinned PID has no /proc entry, or now names
  # a process with another start time (reuse). The pinned start time still
  # present (also as a zombie) is `:present`. A read or parse error fails;
  # before concluding absence, the same reader must parse this VM's own entry.
  defp proc_after({pid, start}) do
    check(match?({:ok, %{}}, proc_stat(own_os_pid())), "/proc control read")

    case proc_stat(pid) do
      :absent -> :gone
      {:ok, %{start: ^start}} -> :present
      {:ok, %{}} -> :gone
    end
  end

  # /proc/<pid>/stat: exactly 52 space-separated fields ending in a newline.
  # comm (2) is everything between the first "(" after the PID and the last
  # ")"; state (3) is one letter; every later field is a decimal integer;
  # ppid (4), pgrp (5) and starttime (22) must be canonical non-negative
  # decimals, starttime nonzero. Only ENOENT reads as absent.
  @stat_fields 52
  defp proc_stat(pid) do
    case File.read("/proc/#{pid}/stat") do
      {:ok, data} -> parse_stat(pid, data)
      {:error, :enoent} -> :absent
      {:error, _} -> flunk("unpublished: unreadable stat")
    end
  end

  defp parse_stat(pid, data) do
    head = "#{pid} ("
    hs = byte_size(head)
    size = byte_size(data)

    with true <- String.starts_with?(data, head) and String.ends_with?(data, "\n"),
         {close, 1} when close >= hs and close + 2 < size <-
           data |> :binary.matches(")") |> List.last(),
         comm = binary_part(data, hs, close - hs),
         true <- comm != "" and byte_size(comm) <= 64 and not String.contains?(comm, "\n"),
         " " <> rest <- binary_part(data, close + 1, size - close - 2),
         [state | nums] = fields <- String.split(rest, " "),
         true <- length(fields) == @stat_fields - 2,
         true <- state =~ ~r/\A[A-Za-z]\z/,
         true <- Enum.all?(nums, &(&1 =~ ~r/\A-?[0-9]{1,20}\z/)),
         {:ok, ppid} <- decimal(Enum.at(nums, 0)),
         {:ok, pgrp} <- decimal(Enum.at(nums, 1)),
         {:ok, start} when start > 0 <- decimal(Enum.at(nums, 18)) do
      {:ok, %{comm: comm, state: state, ppid: ppid, pgrp: pgrp, start: start}}
    else
      _ -> flunk("unpublished: malformed stat")
    end
  end

  defp cmdline(pid) do
    with {:ok, data} <- File.read("/proc/#{pid}/cmdline"),
         true <- String.ends_with?(data, <<0>>),
         [_ | _] = argv <-
           :binary.split(binary_part(data, 0, byte_size(data) - 1), <<0>>, [:global]) do
      argv
    else
      _ -> flunk("unpublished: unreadable cmdline")
    end
  end

  # `/proc/<pid>/task/<pid>/children`: PIDs, each followed by one space.
  defp children(pid) do
    with {:ok, data} <- File.read("/proc/#{pid}/task/#{pid}/children"),
         true <- data =~ ~r/\A([1-9][0-9]{0,9} )*\z/ do
      data |> String.split() |> Enum.map(&String.to_integer/1)
    else
      _ -> flunk("unpublished: unreadable children list")
    end
  end

  defp link(path) do
    with {:ok, target} <- :file.read_link_all(path),
         target = List.to_string(target),
         true <- target =~ ~r/\Anet:\[[1-9][0-9]{0,19}\]\z/ do
      target
    else
      _ -> flunk("unpublished: unreadable namespace link")
    end
  end

  # Inodes of the LISTEN (st 0A) rows bound to 127.0.0.1:`port` in the
  # process's network namespace.
  defp listen_inodes(pid, port), do: tuple_inodes(pid, port, nil, "0A")

  # Inodes of the rows in state `st` with local 127.0.0.1:`port` and remote
  # 127.0.0.1:`peer` (`nil`: the unconnected 0.0.0.0:0) in the process's
  # network namespace; a matching row without an inode fails.
  defp tuple_inodes(pid, port, peer, st) do
    {local, remote} =
      {loopback_hex(port), if(peer, do: loopback_hex(peer), else: "00000000:0000")}

    for %{local: ^local, remote: ^remote, st: ^st, inode: inode} <-
          tcp_rows("/proc/#{pid}/net/tcp", :tcp) do
      if inode > 0, do: inode, else: flunk("unpublished: #{st} row without inode")
    end
  end

  # /proc/net/tcp prints the IPv4 address in host byte order.
  defp loopback_hex(port),
    do: "0100007F:" <> String.pad_leading(Integer.to_string(port, 16), 4, "0")

  # Rows in this VM's tcp and tcp6 tables (the BEAM's namespace, checked
  # above) whose inode is `inode`.
  defp inode_rows(inode) do
    rows = tcp_rows("/proc/self/net/tcp", :tcp) ++ tcp_rows("/proc/self/net/tcp6", :tcp6)
    Enum.count(rows, &(&1.inode == inode))
  end

  @tcp_header ~w(sl local_address rem_address st tx_queue rx_queue tr tm->when retrnsmt uid timeout inode)
  @tcp6_header ~w(sl local_address remote_address st tx_queue rx_queue tr tm->when retrnsmt uid timeout inode)

  # Every row of the table, each validated against one of the two exact
  # layouts below (so a shifted, truncated, padded or malformed row fails
  # instead of being skipped or misread). The whole table must end in a
  # newline and start with the exact header.
  defp tcp_rows(path, family) do
    header = if family == :tcp, do: @tcp_header, else: @tcp6_header

    with {:ok, data} <- File.read(path),
         true <- String.ends_with?(data, "\n"),
         [head | rows] <- String.split(binary_part(data, 0, byte_size(data) - 1), "\n"),
         ^header <- String.split(head) do
      Enum.map(rows, fn row ->
        case tcp_row(row, family) do
          {:ok, parsed} -> parsed
          :error -> flunk("unpublished: malformed socket table row")
        end
      end)
    else
      _ -> flunk("unpublished: unreadable socket table")
    end
  end

  # Row layouts of /proc/net/tcp and /proc/net/tcp6 on the pinned runner's
  # Linux (net/ipv4/tcp_ipv4.c, net/ipv6/tcp_ipv6.c), after whitespace
  # splitting. Common 9-field head: `N:`, local and remote `ADDR:PORT`
  # (8 or 32 upper-case hex digits, 4 for the port), state (2 hex),
  # `tx:rx` queues (8:8 hex), `tr:tm->when` (2:8-16 hex), retransmits (8
  # hex), uid and timeout (decimal). Then exactly one of:
  #
  #   * full socket (get_tcp4_sock / get_tcp6_sock), 17 fields: inode,
  #     refcount, pointer (16 lower-case hex), rto, ato, quick/pingpong,
  #     cwnd, ssthresh; any state but TIME_WAIT (06), LISTEN (0A) included;
  #   * request or TIME_WAIT socket (get_openreq*, get_timewait*_sock),
  #     12 fields: inode (always 0), refcount, pointer; state SYN_RECV (03),
  #     or the time-wait socket's substate: FIN_WAIT2 (05, an orphaned
  #     socket after its own active close, as the accepted test's server side
  #     is) or TIME_WAIT (06) only.
  #
  # Anything else, including a LISTEN row with a field missing, is `:error`.
  @full_states ~w(01 02 03 04 05 07 08 09 0A 0B)
  @short_states ~w(03 05 06)

  defp tcp_row(row, family) do
    addr =
      if family == :tcp,
        do: ~r/\A[0-9A-F]{8}:[0-9A-F]{4}\z/,
        else: ~r/\A[0-9A-F]{32}:[0-9A-F]{4}\z/

    with [sl, local, remote, st, queues, timer, retr, uid, timeout | tail] <- String.split(row),
         true <- sl =~ ~r/\A(0|[1-9][0-9]{0,9}):\z/,
         true <- local =~ addr and remote =~ addr,
         true <- queues =~ ~r/\A[0-9A-F]{8}:[0-9A-F]{8}\z/,
         true <- timer =~ ~r/\A[0-9A-F]{2}:[0-9A-F]{8,16}\z/,
         true <- retr =~ ~r/\A[0-9A-F]{8}\z/,
         {:ok, _} <- decimal(uid),
         {:ok, _} <- decimal(timeout),
         {:ok, inode} <- tcp_tail(st, tail) do
      {:ok, %{local: local, remote: remote, st: st, inode: inode}}
    else
      _ -> :error
    end
  end

  defp tcp_tail(st, [inode_s, refs, ptr, rto, ato, quick, cwnd, ssthresh])
       when st in @full_states do
    with {:ok, inode} <- decimal(inode_s),
         {:ok, _} <- signed(refs),
         true <- ptr =~ ~r/\A[0-9a-f]{16}\z/,
         true <- Enum.all?([rto, ato, quick, cwnd], &match?({:ok, _}, decimal(&1))),
         {:ok, _} <- signed(ssthresh) do
      {:ok, inode}
    end
  end

  defp tcp_tail(st, ["0", refs, ptr]) when st in @short_states do
    with {:ok, _} <- signed(refs),
         true <- ptr =~ ~r/\A[0-9a-f]{16}\z/ do
      {:ok, 0}
    end
  end

  defp tcp_tail(_st, _tail), do: :error

  # A canonical decimal, optionally negative.
  defp signed("-" <> s) when s != "0", do: decimal(s)
  defp signed(s), do: decimal(s)

  # How many of the process's descriptors link to `socket:[inode]`.
  defp socket_fds(pid, inode), do: length(socket_fd_list(pid, inode))

  # The process's descriptors (decimal names) that link to `socket:[inode]`.
  # A descriptor closed between listing and reading is skipped; any other
  # read error or a non-numeric descriptor name fails.
  defp socket_fd_list(pid, inode) do
    dir = "/proc/#{pid}/fd"
    want = ~c"socket:[#{inode}]"

    fds =
      with {:ok, fds} <- File.ls(dir),
           true <- Enum.all?(fds, &match?({:ok, _}, decimal(&1))) do
        fds
      else
        _ -> flunk("unpublished: unreadable descriptor list")
      end

    Enum.filter(fds, fn fd ->
      case :file.read_link_all(Path.join(dir, fd)) do
        {:ok, ^want} -> true
        {:ok, _} -> false
        {:error, :enoent} -> false
        _ -> flunk("unpublished: unreadable descriptor")
      end
    end)
  end

  # The link target of one descriptor; any read error fails.
  defp fd_link(pid, fd) do
    case :file.read_link_all("/proc/#{pid}/fd/#{fd}") do
      {:ok, target} -> target
      _ -> flunk("unpublished: unreadable descriptor")
    end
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
      tls = tls_evidence(child, sock)
      :ok = :ssl.send(sock, request)
      deadline = System.monotonic_time(:millisecond) + @io_ms
      bytes = recv_until_closed(sock, deadline, [])
      %{bytes: bytes, tls: tls}
    after
      :ssl.close(sock)
    end
  end

  defp tls_evidence(child, sock) do
    {:ok, [protocol: protocol]} = :ssl.connection_information(sock, [:protocol])
    alpn = :ssl.negotiated_protocol(sock)
    {:ok, leaf} = :ssl.peercert(sock)
    ca = :public_key.pkix_decode_cert(child.ca, :otp)
    path_valid = match?({:ok, _}, :public_key.pkix_path_validation(ca, [leaf], []))
    %{protocol: protocol, alpn: alpn, path_valid: path_valid}
  end

  # One length-delimited response on a connection that stays open: the head
  # up to the blank line, which must carry exactly one `content-length`, then
  # exactly that many body bytes, all before `deadline` and with no close.
  # Returns `{head, body}`; bytes past the body (a second response) fail.
  defp recv_response(sock, deadline, acc) do
    case :binary.split(acc, "\r\n\r\n") do
      [head, body] ->
        lengths = for "content-length: " <> n <- String.split(head, "\r\n"), do: decimal(n)

        case lengths do
          [{:ok, n}] when byte_size(body) < n -> recv_more(sock, deadline, acc)
          [{:ok, n}] when byte_size(body) == n -> {head, body}
          _ -> flunk("response not exactly one length-delimited message")
        end

      [_] ->
        recv_more(sock, deadline, acc)
    end
  end

  defp recv_more(sock, deadline, acc) do
    left = deadline - System.monotonic_time(:millisecond)
    if left <= 0, do: flunk("response not complete within #{@io_ms} ms")

    case :ssl.recv(sock, 0, left) do
      {:ok, data} ->
        recv_response(sock, deadline, acc <> data)

      {:error, reason} when is_atom(reason) ->
        flunk("recv failed before a complete response: #{reason}")

      {:error, _} ->
        flunk("recv failed before a complete response")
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
  # `extra` port options: the abort tests add `:eof` (see drain_exit/2).
  defp open_child(mode, extra \\ []) do
    {timeout, args} = child_argv(mode)

    # Unset VM flag variables the runner may forward; no crash dump file.
    env =
      for(v <- ~w(ERL_AFLAGS ERL_FLAGS ERL_ZFLAGS ELIXIR_ERL_OPTIONS), do: {~c"#{v}", false}) ++
        [{~c"ERL_CRASH_DUMP_SECONDS", ~c"0"}]

    Port.open({:spawn_executable, timeout}, port_options(args, env, extra))
  end

  defp port_options(args, env, extra) do
    [:binary, :exit_status, :use_stdio, :stderr_to_stdout, {:line, 4096}, args: args, env: env] ++
      extra
  end

  # The wrapper executable and its arguments: `-s KILL <limit> <erl>` followed
  # by the VM arguments (`vm_args/1`).
  defp child_argv(mode) do
    timeout = System.find_executable("timeout") || flunk("timeout not on PATH")
    erl = System.find_executable("erl") || flunk("erl not on PATH")
    {timeout, ["-s", "KILL", Integer.to_string(@hard_limit_s), erl] ++ vm_args(mode)}
  end

  defp vm_args(mode) do
    paths =
      Enum.flat_map(@child_apps, fn app ->
        dir = :code.lib_dir(app)
        assert is_list(dir), "no code path for #{app}"
        ["-pa", Path.join(List.to_string(dir), "ebin")]
      end)

    ["-noshell", "-boot", "no_dot_erlang", "-config", @sys_config] ++
      paths ++ ["-eval", "'Elixir.Telelem.Test.Serve.HTTPSLoopbackChild':main(#{mode})."]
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
