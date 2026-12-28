defmodule Telelem.WireHolderTest.Stub do
  @moduledoc false
  # Answers every take with one given lease: a holder that did not notice what
  # happened to its connection.
  use GenServer

  @impl true
  def init(lease), do: {:ok, lease}

  @impl true
  def handle_call({:take, _, _, _}, _, lease), do: {:reply, {:ok, lease}, lease}

  def handle_call(_, _, lease), do: {:reply, :refused, lease}

  @impl true
  def handle_cast(_, lease), do: {:noreply, lease}
end

defmodule Telelem.WireHolderTest.Relay do
  @moduledoc false
  # Stands between an attempt and a real holder, and passes everything on. Before
  # an attempt's `call` of the kind `at` it runs `f.(attempt, message)`: the
  # attempt is waiting for the answer then.

  def start(holder) do
    pid = spawn(fn -> loop(holder, {nil, nil}) end)
    ExUnit.Callbacks.on_exit(fn -> Process.exit(pid, :kill) end)
    pid
  end

  def at(relay, kind, f), do: send(relay, {:at, kind, f})

  defp loop(holder, {kind, f} = hook) do
    receive do
      {:at, kind, f} ->
        loop(holder, {kind, f})

      msg ->
        with {:"$gen_call", {attempt, _}, call} when elem(call, 0) == kind <- msg,
             do: f.(attempt, call)

        send(holder, msg)
        loop(holder, hook)
    end
  end
end

defmodule Telelem.WireHolderTest do
  @moduledoc """
  Kept upstream connections (D-034): `Telelem.Wire.Holder` and the attempt's
  `reuse:` option, over real TLS on loopback.

  Every request is a guarded, gated `Upstream` with a real coordinator and a
  real `Admission.Authority`; the test process is the requester. The upstream is
  `Peer`, which writes scripted bytes and reports the connections, requests and
  closes it sees. Those reports are the evidence for "reused", "a new
  connection", "nothing sent" and "closed".

  Also here, since they need the same setup: a gated attempt's several deliveries at
  once, and the memory bound that `Telelem.Wire.Limits` declares for it.

  Not covered: `Primary` and the composition (`route_store/upstream_reuse_test.exs`);
  a real provider; bytes that arrive between the attempt's last look and its
  request (the same file).

      scripts/mix test test/telelem/wire_holder_test.exs --seed 0
  """
  use ExUnit.Case, async: false

  alias Telelem.{Handoff, Instance}
  alias Telelem.Sandbox.VerifiedTarget
  alias Telelem.Wire.{Holder, Limits, OwnerGuard, Upstream}
  alias Telelem.Test.Wire.Peer
  alias Telelem.WireHolderTest.{Relay, Stub}

  @moduletag :tmp_dir
  @t 5_000
  # Shorter than the holder's idle limit, which would close a connection too.
  @soon 2_000
  @units 1
  @none %{idle: 0, offered: 0, lent: 0}
  @done "data: [DONE]\n\n"
  @san {:Extension, {2, 5, 29, 17}, false, [iPAddress: <<127, 0, 0, 1>>]}
  @fields "HTTP/1.1 200 OK\r\ncontent-type: text/event-stream\r\ntransfer-encoding: chunked\r\n"
  @head @fields <> "\r\n"
  @early "HTTP/1.1 103 Early Hints\r\nlink: </x>\r\n\r\n"
  @timeout "HTTP/1.1 408 Request Timeout\r\nconnection: close\r\ncontent-length: 0\r\n\r\n"
  @last "0\r\n\r\n"

  setup %{tmp_dir: dir} do
    sup =
      start_supervised!({
        Instance,
        id: :wire_holder_gw,
        limits: %{slots: 100, units: 10_000},
        spool_dir: Path.join(dir, "spool"),
        transport: {:unused_no_workers, nil},
        reserve_ttl: nil
      })

    %{
      auth: sup |> Instance.handle() |> Instance.authority(),
      gsup: start_supervised!({DynamicSupervisor, strategy: :one_for_one}, id: :guards),
      pki: pki()
    }
  end

  # ── reuse ───────────────────────────────────────────────────────────────

  test "clean exchanges share one connection, each with its own answer", ctx do
    c = kept!(ctx, fn {_, k} -> ok("answer #{k}") end)

    for k <- 1..5 do
      body = "body #{k}"
      assert finished(run!(c, body: body)) == ok_events("answer #{k}")
      assert_received {:request, 1, ^k, ^body}
      assert held(c) == %{idle: 1, offered: 0, lent: 0}
    end

    assert conns() == 1
  end

  test "off by default: without :reuse, or with nil, each request opens and closes its own",
       ctx do
    c = kept!(ctx, fn _ -> ok("x") end)

    for {reuse, n} <- [{:absent, 1}, {nil, 2}] do
      assert finished(run!(c, reuse: reuse)) == ok_events("x")
      assert_receive {:closed, ^n}, @soon
    end

    assert held(c) == @none
    assert conns() == 2
  end

  test "two requests at once never share a connection", ctx do
    c = kept!(ctx, fn _ -> [@head, chunk(event("x")), :hold] end)
    rs = for _ <- 1..2, do: start!(c)
    peers = Map.new(1..2, &{&1, holding!(&1)})
    for n <- 1..2, do: Peer.tell(peers, n, [chunk(stop() <> @done) <> @last])
    for r <- rs, do: assert(finished(await!(r)) == ok_events("x"))
    assert Holder.counts(c.holder).idle == 2
  end

  test "interim responses and complete trailers are part of a clean exchange", ctx do
    c =
      kept!(ctx, fn
        {1, 1} -> [@early, @early <> @head, chunk(all("one")), @last]
        {1, 2} -> [@head, chunk(all("two")), "0\r\nx-checksum: abc\r\nx-other: d\r\n\r\n"]
        {1, 3} -> [@head, chunk(all("three")), "0\r\nx-check", "sum: abc\r\n\r", "\n"]
        {1, 4} -> ok("four")
      end)

    for x <- ~w(one two three four), do: assert(finished(run!(c)) == ok_events(x))
    assert conns() == 1
  end

  # ── what is not kept ────────────────────────────────────────────────────

  not_kept = [
    {"Connection: close", :finished, [@fields <> "connection: close\r\n\r\n", :all, @last]},
    {"Connection: close in an interim response", :finished,
     ["HTTP/1.1 103 Early Hints\r\nconnection: close\r\n\r\n", @head, :all, @last]},
    {"extra bytes after the last chunk", :finished, [@head, :all, @last <> "X"]},
    {"a whole second answer after the last chunk", :finished,
     [@head, :all, @last <> @head <> @last]},
    {"extra bytes after the trailers", :finished, [@head, :all, "0\r\nx-a: b\r\n\r\nHTTP/1.1"]},
    {"a partial event after [DONE]", {:protocol_violation, :unparsed_after_done},
     [@head, :all, :partial, @last]},
    {"a comment line without a blank line after [DONE]", :finished,
     [@head, :all, :comment, @last]},
    {"a 500 with a complete body", {:upstream_status, 500},
     ["HTTP/1.1 500 No\r\ncontent-length: 2\r\n\r\nno"]},
    {"a 429 with a chunked body", {:upstream_status, 429},
     ["HTTP/1.1 429 No\r\ntransfer-encoding: chunked\r\n\r\n0\r\n\r\n"]},
    {"a content-length stream", {:protocol_violation, :unsupported_framing},
     ["HTTP/1.1 200 OK\r\ncontent-type: text/event-stream\r\ncontent-length: 0\r\n\r\n"]},
    {"a body without [DONE]", :upstream_ended_without_done, [@head, :event, @last]},
    {"trailers cut off", :upstream_broken, [@head, :all, "0\r\nx-a: b\r\n", :close]},
    {"no last chunk", :upstream_broken, [@head, :all, :close]}
  ]

  for {name, reason, steps} <- not_kept do
    @reason reason
    @steps steps
    test "not kept: #{name}", ctx do
      steps = Enum.map(@steps, &bytes/1)
      c = kept!(ctx, fn {n, _} -> if n == 1, do: steps, else: ok("clean") end)
      assert {:ended, reason, %{cleaned_ack: :ok}} = run!(c).result
      assert reason == @reason
      assert held(c) == @none
      assert_receive {:closed, 1}, @soon
      assert finished(run!(c)) == ok_events("clean")
      assert_received {:request, 2, 1, _}
    end
  end

  test "not kept: cancelled, owner killed, coordinator lost, past the deadline", ctx do
    c = kept!(ctx, fn _ -> [@head, chunk(event("x")), :hold] end)

    ends = [
      fn r -> Handoff.cancel(r.h, :client_gone) end,
      fn r -> Process.exit(r.owner, :kill) end,
      fn r -> Process.exit(r.h, :kill) end
    ]

    for {f, n} <- Enum.with_index(ends, 1) do
      r = start!(c)
      holding!(n)
      f.(r)
      gone!(r)
      assert_receive {:closed, ^n}, @soon
    end

    r = start!(c, deadline_ms: 1_000)
    gone!(r)
    assert_receive {:closed, 4}, @soon
    assert held(c) == @none
  end

  test "a cancel that arrives with the end of a clean stream still closes the connection", ctx do
    c = kept!(ctx, fn _ -> [@head, chunk(event("x")), :hold] end)
    r = start!(c)
    h = r.h
    peers = %{1 => holding!(1)}
    assert_receive {:telelem_handoff, ^h, {:data, _}}, @t
    # The owner is held in a call; the cancel is there before its next step.
    :ok = :sys.suspend(h)
    Peer.tell(peers, 1, [chunk(stop() <> @done) <> @last])
    await_mail!(h, &match?({:"$gen_call", _, {:transfer, _}}, &1))
    send(r.owner, {:telelem_handoff, h, {:cancel, :client_gone}})
    :ok = :sys.resume(h)
    assert {:ended, :finished, _} = await!(r).result
    assert held(c) == @none
    assert_receive {:closed, 1}, @soon
  end

  # ── while idle ──────────────────────────────────────────────────────────

  for {name, steps} <- [
        {"a 408", [@timeout]},
        {"a late interim response", [@early]},
        {"one byte", ["\n"]},
        {"a complete, valid answer nobody asked for", [@head, :all, @last]},
        {"a close", [:close]},
        {"a FIN without close_notify", [:cut]}
      ] do
    @steps steps
    test "while idle, #{name}: discarded, and the next request gets its own answer", ctx do
      c = kept!(ctx, fn {n, _} -> ok("from #{n}") end)
      assert finished(run!(c)) == ok_events("from 1")
      Peer.tell(peers(), 1, Enum.map(@steps, &bytes/1))
      idle!(c, 0)
      assert finished(run!(c)) == ok_events("from 2")
      assert_received {:request, 2, 1, _}
      refute_received {:request, 1, 2, _}
    end
  end

  test "a second answer sent right behind the first, in its own record, is never read", ctx do
    c = kept!(ctx, fn _ -> ok("own") ++ ok("smuggled") end)
    for _ <- 1..30, do: assert(finished(run!(c)) == ok_events("own"))
    assert conns() == 30
  end

  test "a take ahead of the holder's own notice: the touched connection is not used",
       ctx do
    c = kept!(ctx, fn _ -> [] end)
    for _ <- 1..2, do: give!(c, open!(c))
    :ok = :sys.suspend(c.holder)
    # Queued before the bytes, so the holder handles the take first.
    queued_take!(c)
    Peer.tell(peers(2), 2, [@timeout])
    await_mail!(c.holder, &match?({:ssl, _, _}, &1))
    :ok = :sys.resume(c.holder)
    assert_receive {:took, _, :none}, @t
    assert_receive {:closed, 2}, @soon
    idle!(c, 1)
    refute_received {:closed, 1}
  end

  # ── failure with a kept connection ──────────────────────────────────────

  test "dead before the permission: a new connection serves the request", ctx do
    c = kept!(ctx, fn {n, _} -> ok("from #{n}") end)
    lease = open!(c)
    Peer.tell(peers(), 1, [:close])
    dead_socket!(lease)
    assert finished(run!(c, holder: stub!(lease))) == ok_events("from 2")
    refute_received {:request, 1, _, _}
  end

  test "touched before the permission, still open, unnoticed by the holder: a new connection serves the request",
       ctx do
    c = kept!(ctx, fn {n, _} -> ok("from #{n}") end)
    lease = open!(c)
    s = sock(lease)
    :ok = :ssl.setopts(s, active: :once)
    Peer.tell(peers(), 1, [bytes(:answer)])
    assert_receive {:ssl, ^s, _}, @t
    assert finished(run!(c, holder: stub!(lease))) == ok_events("from 2")
    refute_received {:request, 1, _, _}
  end

  test "dead before the permission and nobody listens: a proved refusal, so the backup may run",
       ctx do
    c = kept!(ctx, fn _ -> ok("x") end)
    lease = open!(c)
    Peer.tell(peers(), 1, [:close])
    dead_socket!(lease)
    Peer.stop(c.peer)
    r = run!(c, holder: stub!(lease), backup: true)
    refused_with_backup!(r)
    refute_received {:request, _, _, _}
  end

  test "upstream gone while idle: discarded, the new connect is refused, the backup may run",
       ctx do
    c = kept!(ctx, fn _ -> ok("x") end)
    finished(run!(c))
    Peer.stop(c.peer)
    Peer.tell(peers(), 1, [:close])
    idle!(c, 0)
    refused_with_backup!(run!(c, backup: true))
  end

  for {name, step} <- [
        {"a close", :close},
        {"a 408", @timeout},
        {"a complete, valid answer", :answer}
      ] do
    @step step
    test "after the permission, before the request, #{name}: possible, nothing sent, no second try",
         ctx do
      c = kept!(ctx, fn _ -> ok("x") end)
      finished(run!(c))
      assert_received {:request, 1, 1, _}
      r = at_permission!(c)
      Peer.tell(peers(), 1, [bytes(@step)])
      await_mail!(r.owner, &(is_tuple(&1) and elem(&1, 0) in [:ssl, :ssl_closed]))
      :ok = :sys.resume(r.h)
      r = await!(r)
      assert {:ended, :dispatch_error, %{claim: :possible}} = r.result
      assert r.events == []
      possible_and_final!(r)
      assert_receive {:closed, 1}, @soon
      refute_received {:request, _, _, _}
      assert conns() == 1
    end
  end

  for {name, steps} <- [
        {"before any answer", [:close]},
        {"FIN before any answer", [:cut]},
        {"inside the status line", ["HTTP/1.1 20", :close]},
        {"after an interim response", [@early, :close]},
        {"inside the headers", ["HTTP/1.1 200 OK\r\ncontent-ty", :close]},
        {"after the headers", [@head, :close]},
        {"after an event", [@head, :event, :close]},
        {"inside an event", [@head, :partial, :close]},
        {"before the last chunk", [@head, :all, :close]}
      ] do
    @steps steps
    test "closed after the request, #{name}: possible, sent once, no retry and no backup", ctx do
      steps = Enum.map(@steps, &bytes/1)
      c = kept!(ctx, fn {_, k} -> if k == 2, do: steps, else: ok("x") end)
      finished(run!(c))
      r = run!(c, backup: true)
      assert {:ended, :upstream_broken, %{claim: :possible}} = r.result
      refute @done in r.events
      possible_and_final!(r)
      assert_received {:request, 1, 1, _}
      assert_received {:request, 1, 2, _}
      refute_received {:request, _, _, _}
      assert conns() == 1
      assert held(c) == @none
    end
  end

  # ── keys ────────────────────────────────────────────────────────────────

  test "no reuse across tenant, deployment, CA set or socket options", ctx do
    c = kept!(ctx, fn _ -> ok("x") end)
    finished(run!(c))
    assert conns() == 1

    others = [
      tenant: "other",
      target: target!("b", c.peer.port, [ctx.pki.ca]),
      target: target!("a", c.peer.port, [ctx.pki.ca, pki().ca]),
      limits: Limits.new(upstream_recbuf: 8_192)
    ]

    for {other, n} <- Enum.with_index(others, 2) do
      assert finished(run!(c, [other])) == ok_events("x")
      assert conns() == 1
      assert_received {:request, ^n, 1, _}
    end

    # The first one is still there for its own key.
    finished(run!(c))
    assert_received {:request, 1, 2, _}
    assert conns() == 0
  end

  test "a changed CA is checked in a new handshake although a kept connection exists", ctx do
    c = kept!(ctx, fn _ -> ok("x") end)
    finished(run!(c))
    r = run!(c, target: target!("a", c.peer.port, [pki().ca]))
    assert {:connect_failed, :ambiguous, :tls_alert} = r.result
    assert_receive {:handshake_failed, 2}, @t
    assert Holder.counts(c.holder).idle == 1
  end

  test "the key: equal for equal inputs, different in every part" do
    ca = pki().ca
    l = Limits.new()
    a = target!("a", 4_001, [ca])
    key = Holder.key("t", a, l)
    assert key == Holder.key("t", target!("a", 4_001, [ca]), Limits.new())
    {:ok, address} = VerifiedTarget.build("a", "127.0.0.2", 4_001, [ca])

    others = [
      Holder.key("u", a, l),
      Holder.key("t", target!("b", 4_001, [ca]), l),
      Holder.key("t", target!("a", 4_002, [ca]), l),
      Holder.key("t", address, l),
      Holder.key("t", target!("a", 4_001, [pki().ca]), l),
      Holder.key("t", a, Limits.new(upstream_read_buffer: 8_192))
    ]

    refute key in others
  end

  # ── limits ──────────────────────────────────────────────────────────────

  test "uses: a connection carries at most max_uses requests", ctx do
    c = kept!(ctx, fn _ -> ok("x") end, max_uses: 3)
    for _ <- 1..4, do: finished(run!(c))
    for k <- 1..3, do: assert_received({:request, 1, ^k, _})
    assert_received {:request, 2, 1, _}
    assert_receive {:closed, 1}, @soon
  end

  test "idle time closes a connection that nobody asks for", ctx do
    c = kept!(ctx, fn _ -> [] end, idle_ms: 100)
    give!(c, open!(c))
    assert_receive {:closed, 1}, @soon
    assert held(c) == @none
  end

  test "age closes an idle connection, and one that is too old is not accepted", ctx do
    c = kept!(ctx, fn _ -> [] end, max_age_ms: 500)
    give!(c, open!(c))
    assert_receive {:closed, 1}, @soon
    old = %{open!(c) | opened_ms: now() - 500}
    assert Holder.give(c.holder, c.key, old) == :refused
  end

  test "an expired connection is not handed out, also when its timer is late", ctx do
    c = kept!(ctx, fn _ -> [] end, idle_ms: 200)
    give!(c, open!(c))
    :ok = :sys.suspend(c.holder)
    # Queued before the timer's message, so the holder handles the take first.
    queued_take!(c)
    await_mail!(c.holder, &match?({:expired, _}, &1))
    :ok = :sys.resume(c.holder)
    assert_receive {:took, _, :none}, @t
    assert_receive {:closed, 1}, @soon
  end

  test "full: the newest is refused; of those kept, the newest is used first", ctx do
    c = kept!(ctx, fn _ -> [] end, max_idle: 2)
    [a, b, d] = for _ <- 1..3, do: open!(c)
    for l <- [a, b], do: give!(c, l)
    assert Holder.give(c.holder, c.key, d) == :refused
    assert Holder.counts(c.holder).idle == 2

    for l <- [b, a] do
      assert {:ok, %{conn: conn}} = Holder.take(c.holder, c.key, 1_000)
      assert conn == l.conn
    end

    assert Holder.take(c.holder, c.key, 1_000) == :none
  end

  test "options: only smaller limits, and a closed :reuse interface", ctx do
    for bad <- [[max_idle: 129], [idle_ms: 0], [max_uses: 1.0], [other: 1]] do
      assert_raise ArgumentError, ~r/^Holder: /, fn -> Holder.start_link(bad) end
    end

    c = kept!(ctx, fn _ -> [] end)
    h = c.holder
    good = payload(c, self(), now() + 10_000, [])
    assert %{} = Upstream.validate_guarded!(good)

    for bad <- [
          true,
          [],
          [holder: h],
          [holder: h, tenant: "a b"],
          [holder: :name, tenant: "t"],
          [holder: h, tenant: "t", x: 1],
          [holder: h, holder: h],
          %{holder: h, tenant: "t"}
        ] do
      opts = Keyword.put(good, :reuse, bad)
      e = assert_raise ArgumentError, fn -> Upstream.validate_guarded!(opts) end
      assert e.message == "Upstream gate: :reuse must be exactly [holder: local pid, tenant: id]"
    end
  end

  test ":reuse is refused for a target that does not allow it, which is the default", ctx do
    c = kept!(ctx, fn _ -> [] end)
    {:ok, new} = VerifiedTarget.build("a", "127.0.0.1", c.peer.port, [ctx.pki.ca])
    assert new == %{c.target | connections: :new}
    opts = payload(c, self(), now() + 10_000, target: new)
    e = assert_raise ArgumentError, fn -> Upstream.validate_guarded!(opts) end
    assert e.message == "Upstream gate: :reuse is not allowed for this target"
    # Without it, or with nil, the same payload is valid.
    assert %{} = Upstream.validate_guarded!(Keyword.delete(opts, :reuse))
    assert %{} = Upstream.validate_guarded!(Keyword.put(opts, :reuse, nil))
  end

  # ── changing hands ──────────────────────────────────────────────────────

  test "the attempt dies at each step of giving back: no socket stays open", ctx do
    c = kept!(ctx, fn _ -> [] end)

    offer = fn lease ->
      :ok = GenServer.call(c.holder, {:offer, make_ref(), c.key, lease})
    end

    transfer = fn lease ->
      offer.(lease)
      :ok = :ssl.controlling_process(sock(lease), c.holder)
    end

    arm = fn lease ->
      transfer.(lease)
      :ok = :ssl.setopts(sock(lease), active: :once)
    end

    for {step, n} <- Enum.with_index([fn _ -> :ok end, offer, transfer, arm], 1) do
      killed_after!(fn -> step.(open!(c)) end)
      assert_receive {:closed, ^n}, @soon
      idle!(c, 0)
    end

    # After "given" it is the holder's, and stays.
    killed_after!(fn -> give!(c, open!(c)) end)
    idle!(c, 1)
    refute_received {:closed, _}
  end

  test "the attempt dies or gives up at each step of taking: no socket stays open", ctx do
    c = kept!(ctx, fn _ -> [] end)
    take = fn ref -> GenServer.call(c.holder, {:take, ref, c.key, now() + @t}) end

    steps = [
      fn -> assert {:ok, _} = take.(make_ref()) end,
      fn -> assert {:ok, _} = Holder.take(c.holder, c.key, 1_000) end
    ]

    for {step, n} <- Enum.with_index(steps, 1) do
      give!(c, open!(c))
      killed_after!(step)
      assert_receive {:closed, ^n}, @soon
      idle!(c, 0)
    end

    # Alive, but it stopped waiting before the answer.
    give!(c, open!(c))
    ref = make_ref()
    assert {:ok, _} = take.(ref)
    GenServer.cast(c.holder, {:not_taken, ref})
    assert_receive {:closed, 3}, @soon
    idle!(c, 0)
  end

  test "a holder that does not answer: a new connection, a bounded wait, nothing left behind",
       ctx do
    c = kept!(ctx, fn _ -> ok("x") end)
    finished(run!(c))
    :ok = :sys.suspend(c.holder)
    t0 = now()
    assert finished(run!(c)) == ok_events("x")
    # One take and one offer without an answer; the rest is margin.
    assert now() - t0 < 2 * Holder.call_ms() + 2_000
    assert_received {:request, 2, 1, _}
    assert_receive {:closed, 2}, @soon
    # What it finds in its mailbox later changes nothing.
    :ok = :sys.resume(c.holder)
    until!(fn -> match?(%{offered: 0, lent: 0, closing: 0}, Holder.counts(c.holder)) end)
    assert finished(run!(c)) == ok_events("x")
  end

  # ── a cancel during a step that blocks ──────────────────────────────────

  test "a cancel during the last look at a kept connection: the request is not sent", ctx do
    c = kept!(ctx, fn _ -> ok("x") end)
    finished(run!(c))
    assert_received {:request, 1, 1, _}
    tls = idle_tls!(c)
    r = at_permission!(c)
    # The permission is given, and the attempt waits for `ssl` when it arrives.
    true = :erlang.suspend_process(tls)
    :ok = :sys.resume(r.h)
    asked!(tls, [:get_opts, :set_opts])
    :ok = Handoff.cancel(r.h, :client_gone)
    true = :erlang.resume_process(tls)
    result = await!(r).result
    # The peer reports a request before the close that follows it.
    assert_receive {:closed, 1}, @soon
    refute_received {:request, _, _, _}
    assert conns() == 1
    assert {:ended, reason, %{claim: :possible}} = result
    # The second if this test took longer than the attempt waits.
    assert reason in [{:stopped, :before_request, {:cancelled, :other}}, :dispatch_error]
  end

  test "a cancel while the attempt offers the connection: closed, not given", ctx do
    {c, r, finish} = finishing!(ctx)
    Relay.at(c.relay, :offer, fn attempt, _ -> cancel!(attempt, r) end)
    finish.()
    assert {:ended, :finished, _} = await!(r).result
    assert_receive {:closed, 1}, @soon
    idle!(c, 0)
  end

  test "a cancel while the socket changes owner: closed, not given", ctx do
    {c, r, finish} = finishing!(ctx)
    test = self()

    Relay.at(c.relay, :offer, fn _, {:offer, _, _, lease} ->
      send(test, {:offering, self(), lease})
      receive do: (:go -> :ok)
    end)

    finish.()
    assert_receive {:offering, relay, lease}, @t
    tls = tls(lease)
    true = :erlang.suspend_process(tls)
    send(relay, :go)
    asked!(tls, [:new_user])
    cancel!(r.owner, r)
    true = :erlang.resume_process(tls)
    assert {:ended, :finished, _} = await!(r).result
    assert_receive {:closed, 1}, @soon
    idle!(c, 0)
  end

  test "a cancel while the attempt asks for a connection, or takes it over: nothing is sent",
       ctx do
    for step <- [:ask, :take_over] do
      c = kept!(ctx, fn _ -> ok("x") end)
      relay = Relay.start(c.holder)
      finished(run!(c))
      assert_received {:request, 1, 1, _}
      tls = idle_tls!(c)
      test = self()

      Relay.at(relay, :take, fn attempt, _ ->
        send(test, {:taking, self(), attempt})
        receive do: (:go -> :ok)
      end)

      r = start!(c, holder: relay)
      assert_receive {:taking, ^relay, _}, @t

      if step == :ask do
        cancel!(r.owner, r)
        send(relay, :go)
      else
        true = :erlang.suspend_process(tls)
        send(relay, :go)
        asked!(tls, [:new_user])
        cancel!(r.owner, r)
        true = :erlang.resume_process(tls)
      end

      assert {:ended, {:stopped, _, {:cancelled, :other}}, %{claim: :none}} = await!(r).result
      assert_receive {:closed, 1}, @soon
      refute_received {:request, _, _, _}
      assert conns() == 1
      idle!(c, 0)
    end
  end

  # ── a stalled connection ────────────────────────────────────────────────

  test "a connection whose ssl process hangs holds up neither the holder nor other requests",
       ctx do
    c = kept!(ctx, fn {n, _} -> ok("from #{n}") end)
    finished(run!(c))
    tls = idle_tls!(c)
    true = :erlang.suspend_process(tls)
    t0 = now()
    assert finished(run!(c)) == ok_events("from 2")
    assert finished(run!(c)) == ok_events("from 2")
    assert finished(run!(c, tenant: "other")) == ok_events("from 3")
    assert now() - t0 < 3_000
    # It is still open, and counted.
    assert Holder.counts(c.holder) == %{idle: 2, offered: 0, lent: 0, closing: 1}
    refute_received {:closed, 1}
    true = :erlang.resume_process(tls)
    assert_receive {:closed, 1}, @soon
    until!(fn -> Holder.counts(c.holder).closing == 0 end)
  end

  test "connections waiting to be closed count toward the limit until they are closed", ctx do
    c = kept!(ctx, fn _ -> [] end, max_idle: 2)
    [a, b, d] = for _ <- 1..3, do: open!(c)
    for l <- [a, b], do: give!(c, l)
    peers = peers(3)
    # Discarded, but this upstream never closes its side.
    for n <- 1..2, do: Peer.tell(peers, n, [:freeze, "X"])
    until!(fn -> Holder.counts(c.holder) == %{idle: 0, offered: 0, lent: 0, closing: 2} end)
    assert Holder.give(c.holder, c.key, d) == :refused
    Process.exit(peers[1], :kill)
    until!(fn -> Holder.counts(c.holder).closing == 1 end)
    give!(c, d)
    assert Holder.counts(c.holder) == %{idle: 1, offered: 0, lent: 0, closing: 1}
    Process.exit(peers[2], :kill)
  end

  test "a holder that dies closes its connections; requests go on without it", ctx do
    Process.flag(:trap_exit, true)
    c = kept!(ctx, fn _ -> ok("x") end)
    finished(run!(c))
    holder = c.holder
    Process.exit(holder, :kill)
    assert_receive {:EXIT, ^holder, :killed}, @t
    assert_receive {:closed, 1}, @soon
    assert finished(run!(c)) == ok_events("x")
    assert_receive {:closed, 2}, @soon
  end

  test "an upstream that never answers a close delays neither the holder nor the next request",
       ctx do
    c = kept!(ctx, fn {n, _} -> ok("from #{n}") end)
    finished(run!(c))
    # `ssl` waits up to 5 s for the other side when the holder discards this one.
    peer = peers()[1]
    t0 = now()
    Peer.tell(%{1 => peer}, 1, [:freeze, "X"])
    idle!(c, 0)
    assert finished(run!(c)) == ok_events("from 2")
    assert now() - t0 < 3_000
    Process.exit(peer, :kill)
  end

  test "a status or crash report of the holder names no tenant and no address", ctx do
    c = kept!(ctx, fn _ -> [] end)
    give!(c, open!(c))
    state = inspect(:sys.get_state(c.holder), limit: :infinity)
    shown = inspect(:sys.get_status(c.holder), limit: :infinity)

    for x <- ["tenant-1", "127.0.0.1"] do
      # Control: the state itself has both.
      assert state =~ x
      refute shown =~ x
    end

    status = %{state: 1, message: {:offer, 2}, reason: 3, log: [4]}

    assert Holder.format_status(status) ==
             %{state: :redacted, message: :redacted, reason: :redacted, log: []}
  end

  # ── several deliveries at once, and credit in portions ─────────────────

  test "deliveries/2: four only if three of the largest expected still fit below high_water" do
    for l <- [Limits.new(), Limits.new(upstream_recbuf: 8_192), Limits.new(high_water: 98_305)] do
      for r <- [0, 1, 32_767, 32_768, 81_919, 81_920, l.high_water - 1], r < l.high_water do
        fits? = r + 3 * 2 * l.upstream_recbuf < l.high_water
        assert Upstream.deliveries(r, l) == if(fits?, do: 4, else: 1)
      end
    end

    assert Upstream.deliveries(0, Limits.new()) == 4
    assert Upstream.deliveries(0, Limits.new(high_water: 98_304)) == 1
  end

  test "a paced stream asks `ssl` once for four deliveries", ctx do
    c = kept!(ctx, fn _ -> [@head, :hold] end)
    r = start!(c)
    peers = %{1 => holding!(1)}

    for i <- 1..40 do
      Peer.tell(peers, 1, [chunk(event("#{i}"))])
      eventually!(fn -> probe!(r).stats.events_forwarded == i end)
    end

    Peer.tell(peers, 1, [chunk(stop() <> @done) <> @last])
    r = await!(r)
    assert finished(r) == for(i <- 1..40, do: event("#{i}")) ++ [stop(), @done]
    {:ended, :finished, stats} = r.result
    assert stats.deliveries > 40
    # Rounded up.
    assert stats.arms == div(stats.deliveries + 3, 4)
  end

  # What an attempt and its requester hold is `retained`, its mailbox and what the
  # requester got without giving credit. The owner is suspended while the upstream sends
  # as much as it can, so its mailbox shows every delivery that it asked for.
  for held <- [0, 20_000, 40_000, 90_000, 125_000] do
    @tag held: held
    test "memory: with #{held} bytes held, a flood adds no more than the declared bound", ctx do
      held = ctx.held
      l = Limits.new()
      in_flight = l.window + Limits.credit_portion()
      c = kept!(ctx, fn _ -> [@head, :hold] end)
      r = start!(c)
      peer = holding!(1)
      fill = if held == 0, do: 1, else: div(in_flight + held, 1_024)
      small = for i <- 1..fill, do: sized(1_024, "small #{i}")
      for ev <- small, do: Peer.tell(%{1 => peer}, 1, [chunk(ev)])
      eventually!(fn -> probe!(r).stats.events_in == fill end)
      before = probe!(r)
      if held > 0, do: assert(before.retained in (held - 1_024)..held)
      assert before.armed

      true = :erlang.suspend_process(r.owner)
      flood = for i <- 1..100, do: sized(16_000, "flood #{i}")
      send(peer, {:steps, self(), make_ref(), Enum.map(flood, &chunk/1)})
      sizes = settled_deliveries!(r.owner)

      # Exactly those that were due came. How many that is depends on how `ssl` cut the
      # fill: several events can be one delivery. But the last one due must start below
      # `high_water` if those before it have the largest size expected.
      assert length(sizes) == before.due
      assert before.retained + (before.due - 1) * 2 * l.upstream_recbuf < l.high_water
      assert before.retained + Enum.sum(sizes) < declared(l, Enum.max(sizes))

      # It goes on until it is full. Still no credit.
      true = :erlang.resume_process(r.owner)
      eventually!(fn -> probe!(r).paused end)
      full = probe!(r)
      assert full.retained >= l.high_water
      assert full.stats.peak_retained < declared(l, full.stats.max_delivery)
      # All credit is used up but for less than one event.
      assert full.credit in 0..15_999
      assert bytes_got(r.h) == in_flight - full.credit

      # Nothing was lost, repeated or moved: every event is different.
      send(r.owner, {:telelem_wire_credit, r.h, 10_000_000})
      send(peer, {:steps, self(), make_ref(), [chunk(stop() <> @done) <> @last]})
      assert finished(await!(r)) == small ++ flood ++ [stop(), @done]
    end
  end

  test "an event as large as the window goes out although the requester holds back credit",
       ctx do
    l = Limits.new()
    # All of the first event is written, and it is one byte short of a portion.
    first = sized(Limits.credit_portion() - 1, "first")
    large = sized(l.window, "large")
    assert byte_size(large) == l.max_event
    steps = [@head, chunk(first), chunk(large), chunk(stop() <> @done), @last]
    c = kept!(ctx, fn _ -> steps end)
    r = start!(c)
    eventually!(fn -> bytes_got(r.h) >= byte_size(first <> large) end)
    # Now the requester returns both in one portion.
    send(r.owner, {:telelem_wire_credit, r.h, byte_size(first <> large)})
    assert finished(await!(r)) == [first, large, stop(), @done]
  end

  for {name, late} <- [{"nothing more", []}, {"one more byte", ["X"]}, {"a close", [:close]}] do
    @tag late: late
    test "the stream has ended, the client is slow, deliveries are still due, and #{name} comes",
         ctx do
      c = kept!(ctx, fn _ -> [@head, :hold] end)
      # Shorter than the wait for the client below.
      r = start!(c, limits: Limits.new(response_timeout_ms: 1_500))
      peers = %{1 => holding!(1)}
      small = &sized(1_024, "small #{&1}")
      tell = fn steps -> Peer.tell(peers, 1, steps) end

      # More than the credit, and at least two deliveries due.
      sent = until_due!(r, fn i -> tell.([chunk(small.(i))]) end, 75, 0)
      tell.([chunk(stop() <> @done) <> @last])
      eventually!(fn -> probe!(r).stats.events_in == sent + 2 end)
      assert %{armed: true, pending: pending} = probe!(r)
      assert pending > 0

      if ctx.late == [] do
        Process.sleep(2_000)
      else
        s = probe!(r).stats
        tell.(ctx.late)
        # Not a delivery of this answer: it is not even counted.
        Process.sleep(200)
        assert probe!(r).stats == s
      end

      send(r.owner, {:telelem_wire_credit, r.h, 10_000_000})
      assert finished(await!(r)) == Enum.map(1..sent, small) ++ [stop(), @done]

      if ctx.late == [] do
        assert held(c) == %{idle: 1, offered: 0, lent: 0}
      else
        assert held(c) == @none
        assert_receive {:closed, 1}, @soon
      end
    end
  end

  # ── requests ────────────────────────────────────────────────────────────

  defp kept!(ctx, script, limits \\ []) do
    peer = Peer.start(ctx.pki, script)
    {:ok, holder} = Holder.start_link(limits)
    target = target!("a", peer.port, [ctx.pki.ca])
    key = Holder.key("tenant-1", target, Limits.new())
    Map.merge(ctx, %{peer: peer, holder: holder, target: target, key: key})
  end

  defp payload(c, h, d, opts) do
    holder = Keyword.get(opts, :holder, c.holder)
    on = [holder: holder, tenant: Keyword.get(opts, :tenant, "tenant-1")]
    reuse = Keyword.get(opts, :reuse, on)

    [
      handoff: h,
      id: :primary,
      controller: self(),
      body: Keyword.get(opts, :body, "{}"),
      limits: Keyword.get(opts, :limits, Limits.new()),
      gate: [target: Keyword.get(opts, :target, c.target), deadline: d]
    ] ++ if(reuse == :absent, do: [], else: [reuse: reuse])
  end

  defp start!(c, opts \\ []) do
    d = now() + Keyword.get(opts, :deadline_ms, 60_000)

    {attempts, grant} =
      if Keyword.get(opts, :backup, false),
        do: {[:primary, :backup], :refusal_backup},
        else: {[:primary], :one_primary}

    {:ok, h} =
      Handoff.start(
        requester: self(),
        attempts: attempts,
        admission_authority: c.auth,
        terminal_deadline: d,
        coordinator_grant: {grant, @units},
        register_timeout: 60_000
      )

    on_exit(fn -> Process.exit(h, :kill) end)

    {:ok, %{owner: o, ref: ref}} =
      OwnerGuard.start(c.gsup,
        upstream: payload(c, h, d, opts),
        requester: self(),
        observer: self(),
        grace_ms: 10_000,
        activation_ms: 5_000
      )

    %{h: h, owner: o, ref: ref}
  end

  defp run!(c, opts \\ []), do: c |> start!(opts) |> await!()

  # The attempt's one report, after its owner is gone.
  defp await!(%{h: h, owner: o} = r) do
    assert_receive {:telelem_wire, ^o, :primary, result}, @t
    gone!(r)
    Map.merge(r, %{result: result, events: events(h, [])})
  end

  defp gone!(%{owner: o, ref: ref}),
    do: assert_receive({:telelem_owner_witness, ^ref, :owner_down, ^o}, @t)

  # The events the requester got, in order. One transfer may carry several, but
  # only whole ones, and [DONE] never with others.
  defp events(h, acc) do
    receive do
      {:telelem_handoff, ^h, {:data, b}} ->
        {events, [rest]} = b |> String.split("\n\n") |> Enum.split(-1)
        assert rest == "" and events != [], "not whole events: #{inspect(b)}"
        if String.contains?(b, "[DONE]"), do: assert(b == @done)
        events(h, acc ++ Enum.map(events, &(&1 <> "\n\n")))
    after
      0 -> acc
    end
  end

  # What the requester got from a request that ended well.
  defp finished(%{h: h} = r) do
    assert {:ended, :finished, %{claim: :possible, cleaned_ack: :ok}} = r.result
    assert_receive {:telelem_handoff, ^h, {:done, _}}, @t
    r.events
  end

  defp refused_with_backup!(%{h: h} = r) do
    assert r.result == {:connect_failed, :refused, :econnrefused}
    assert_receive {:telelem_handoff, ^h, {:fallback, :backup}}, @t
  end

  # The request failed after its permission: no backup was opened.
  defp possible_and_final!(%{h: h}) do
    assert_receive {:telelem_handoff, ^h, {:closed, report}}, @t
    assert %{charge: :possible} = report.attempts.primary
    refute_received {:telelem_handoff, ^h, {:fallback, _}}
    refute_received {:telelem_handoff, ^h, {:done, _}}
  end

  # An attempt that holds the kept connection and waits for its permission: the
  # coordinator is suspended with the request for it in its mailbox.
  defp at_permission!(c) do
    :ok = :sys.suspend(c.auth)
    r = start!(c, backup: true)
    await_mail!(c.auth, &match?({:"$gen_call", _, {:reserve, _, _, _}}, &1))
    true = :erlang.suspend_process(r.owner)
    :ok = :sys.resume(c.auth)
    await_mail!(r.owner, &match?({_, :ok}, &1))
    :ok = :sys.suspend(r.h)
    true = :erlang.resume_process(r.owner)
    await_mail!(r.h, &match?({:"$gen_call", _, {:begin_dispatch, _, _}}, &1))
    idle!(c, 0)
    r
  end

  # A live view of an attempt.
  defp probe!(r) do
    ref = make_ref()
    send(r.owner, {:telelem_wire_probe, self(), ref})
    assert_receive {^ref, snapshot}, @t
    snapshot
  end

  # Sends one event after another, each its own delivery: at least `min`, and until two
  # deliveries are due. Returns how many. Every arming here asked for four.
  defp until_due!(r, one, min, sent) do
    st = probe!(r).stats

    if sent >= min and 4 * st.arms - st.deliveries >= 2 do
      sent
    else
      one.(sent + 1)
      eventually!(fn -> probe!(r).stats.events_in == sent + 1 end)
      until_due!(r, one, min, sent + 1)
    end
  end

  # The bound on upstream bytes in `Telelem.Wire.Limits`, for deliveries of up to `d`.
  defp declared(l, d),
    do: max(l.high_water + d, l.high_water - 3 * 2 * l.upstream_recbuf + 4 * d)

  # The sizes of the deliveries in a suspended process's mailbox, once no more come.
  defp settled_deliveries!(pid, last \\ []) do
    {:messages, ms} = Process.info(pid, :messages)
    sizes = for {:ssl, _, data} <- ms, do: byte_size(data)

    if sizes != [] and sizes == last do
      sizes
    else
      Process.sleep(300)
      settled_deliveries!(pid, sizes)
    end
  end

  # What this process, the requester, was given and has not read.
  defp bytes_got(h) do
    {:messages, ms} = Process.info(self(), :messages)
    sizes = for {:telelem_handoff, ^h, {:data, b}} <- ms, do: byte_size(b)
    Enum.sum(sizes)
  end

  defp eventually!(f, until \\ now() + @t) do
    cond do
      f.() -> :ok
      now() >= until -> flunk("it did not happen in time")
      true -> Process.sleep(5) && eventually!(f, until)
    end
  end

  # An event of exactly `n` bytes: `text`, filled up.
  defp sized(n, text), do: event(String.pad_trailing(text, n - byte_size(event("")), "."))

  # ── connections without a request ───────────────────────────────────────

  # A connection to the peer owned by the calling process, as an attempt has it.
  defp open!(c) do
    tls = VerifiedTarget.tls_opts(c.target)
    opts = [mode: :passive, protocols: [:http1], transport_opts: tls]
    {:ok, conn} = Mint.HTTP.connect(:https, "127.0.0.1", c.peer.port, opts)
    %{conn: conn, opened_ms: now(), uses: 1}
  end

  defp give!(c, lease), do: assert(Holder.give(c.holder, c.key, lease) == :ok)
  defp sock(lease), do: Mint.HTTP.get_socket(lease.conn)

  # Runs `f` in a process that is then killed.
  defp killed_after!(f) do
    test = self()

    pid =
      spawn(fn ->
        f.()
        send(test, {:ready, self()})
        receive do: (:never -> :ok)
      end)

    assert_receive {:ready, ^pid}, @t
    Process.exit(pid, :kill)
  end

  # A take in the mailbox of the suspended holder, from a process that stays.
  defp queued_take!(c) do
    test = self()

    pid =
      spawn(fn ->
        send(test, {:took, self(), Holder.take(c.holder, c.key, 2 * @t)})
        receive do: (:never -> :ok)
      end)

    on_exit(fn -> Process.exit(pid, :kill) end)
    await_mail!(c.holder, &match?({:"$gen_call", {^pid, _}, _}, &1))
  end

  # Returns once `ssl` here knows that the peer closed.
  defp dead_socket!(lease) do
    s = sock(lease)
    if :ssl.setopts(s, active: :once) == :ok, do: assert_receive({:ssl_closed, ^s}, @t)
  end

  # A request through a relay, whose answer ends when the returned function runs.
  defp finishing!(ctx) do
    c = kept!(ctx, fn _ -> [@head, chunk(event("x")), :hold] end)
    c = Map.put(c, :relay, Relay.start(c.holder))
    r = start!(c, holder: c.relay)
    peers = %{1 => holding!(1)}
    {c, r, fn -> Peer.tell(peers, 1, [chunk(stop() <> @done) <> @last]) end}
  end

  # As the coordinator sends it.
  defp cancel!(owner, r), do: send(owner, {:telelem_handoff, r.h, {:cancel, :client_gone}})

  # The `ssl` process of a connection: the socket's second field.
  defp tls(lease), do: lease |> sock() |> elem(2)

  defp idle_tls!(c) do
    assert %{idle: [%{lease: lease}]} = :sys.get_state(c.holder)
    tls(lease)
  end

  # Returns once the suspended `ssl` process has been asked for one of `calls`.
  defp asked!(tls, calls) do
    await_mail!(tls, fn
      {:"$gen_call", _, call} when is_tuple(call) -> elem(call, 0) in calls
      _ -> false
    end)
  end

  defp stub!(lease) do
    {:ok, stub} = GenServer.start_link(Stub, lease)
    stub
  end

  # ── what the peer saw ───────────────────────────────────────────────────

  defp conns(n \\ 0) do
    receive do
      {:conn, _, _} -> conns(n + 1)
    after
      0 -> n
    end
  end

  # The peer's connection processes; leaves their messages for conns/1.
  defp peers(want \\ 1) do
    {:messages, ms} = Process.info(self(), :messages)
    found = for {:conn, n, pid} <- ms, into: %{}, do: {n, pid}
    if map_size(found) < want, do: peers(want), else: found
  end

  defp holding!(n) do
    assert_receive {:conn, ^n, pid}, @t
    assert_receive {:holding, ^n}, @t
    pid
  end

  # ── bytes ───────────────────────────────────────────────────────────────

  defp ok(text), do: [@head, chunk(all(text)), @last]
  defp ok_events(text), do: [event(text), stop(), @done]
  defp all(text), do: Enum.join(ok_events(text))

  defp bytes(:all), do: chunk(all("x"))
  defp bytes(:event), do: chunk(event("x"))
  defp bytes(:partial), do: chunk("data: {\"cho")
  defp bytes(:comment), do: chunk(": heartbeat\n")
  defp bytes(:answer), do: Enum.join(ok("smuggled"))
  defp bytes(step), do: step

  defp chunk(b), do: Integer.to_string(byte_size(b), 16) <> "\r\n" <> b <> "\r\n"
  defp event(text), do: sse(%{"content" => text}, nil)
  defp stop, do: sse(%{}, "stop")

  defp sse(delta, finish) do
    choice = %{"index" => 0, "delta" => delta, "finish_reason" => finish}
    "data: " <> JSON.encode!(%{"choices" => [choice]}) <> "\n\n"
  end

  # ── helpers ─────────────────────────────────────────────────────────────

  defp target!(id, port, cas) do
    {:ok, t} = VerifiedTarget.build(id, "127.0.0.1", port, cas, :keep_http1)
    t
  end

  defp pki do
    opts = [digest: :sha256, key: {:namedCurve, :secp256r1}]

    %{server_config: server, client_config: client} =
      :public_key.pkix_test_data(%{
        server_chain: %{root: opts, peer: [{:extensions, [@san]} | opts]},
        client_chain: %{root: opts, peer: opts}
      })

    [ca] = for c <- client[:cacerts], :public_key.pkix_is_issuer(server[:cert], c), do: c
    %{server: server, ca: ca}
  end

  # Without `closing`, which also counts what is being closed right now.
  defp held(c), do: c.holder |> Holder.counts() |> Map.delete(:closing)
  defp idle!(c, n), do: until!(fn -> held(c) == %{idle: n, offered: 0, lent: 0} end)

  defp until!(f, until \\ now() + @t) do
    cond do
      f.() -> :ok
      now() >= until -> flunk("the holder did not get there")
      true -> until!(f, until)
    end
  end

  # Bounded re-read of a live process's mailbox; no sleep.
  defp await_mail!(pid, pred), do: poll_mail!(pid, pred, now() + @t)

  defp poll_mail!(pid, pred, until) do
    {:messages, ms} = Process.info(pid, :messages)

    cond do
      Enum.any?(ms, pred) -> :ok
      now() >= until -> flunk("no matching message in #{inspect(pid)}")
      true -> poll_mail!(pid, pred, until)
    end
  end

  defp now, do: System.monotonic_time(:millisecond)
end
