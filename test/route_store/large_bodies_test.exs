for f <- ~w(store_lock boot_check foreground),
    do: Code.require_file("../../scripts/route-store/#{f}.ex", __DIR__)

defmodule RouteStore.LargeBodiesTest do
  @moduledoc """
  The memory of requests, and bodies above 1 MiB in particular, through the shipped
  `RouteStore.Foreground.Composition`, end to end over real TLS on loopback:

      raw TLS client --> Bandit with the `ListenerSpec` policy --> the composition's own
      HTTP options --> guarded attempt --> scripted TLS upstreams "a" (preferred) and "b"

  What is tested: which bodies are accepted, that a refusal comes before any of the body is
  read, that both connections go on after a success and end after anything else, and that
  `Telelem.Wire.BodyBudget` gets every share back, but only once the processes that can hold a
  copy are gone or cleaned: after a success, each kind of failure, a killed process, and with a
  client or an upstream that ignores the close.

  Every body is unique, and no body may arrive twice, over both upstreams together, but for
  one refused with 429 or 503: that one may arrive once at each.

  Not covered: how much memory the VM uses, a real network, and the real SDK.

      scripts/mix test test/route_store/large_bodies_test.exs --seed 0
  """
  use ExUnit.Case, async: false

  alias RouteStore.Foreground.Composition, as: C
  alias Telelem.Ops.FileStore
  alias Telelem.Receipts.Store
  alias Telelem.Route.Revision
  alias Telelem.Sandbox.Bootstrap
  alias Telelem.Serve.{AtLimit, HTTP, ListenerSpec, Sizing}
  alias Telelem.Test.Serve.{Box, RawClient, StreamProcesses}
  alias Telelem.Test.Wire.Peer
  alias Telelem.Wire.BodyBudget

  @moduletag :tmp_dir
  @moduletag :capture_log
  @t 15_000
  # Shorter than the holder keeps an idle connection, which it then closes too.
  @soon 2_000
  # For the holder of these tests, instead of 3 s: longer than any wait here, so that a
  # connection that ends was ended, and did not expire in the holder.
  @idle_ms 60_000
  @tenant "local"
  @route "chat"
  @token "synthetic-rehearsal-token-0001"
  @long 3_900_000
  @mib 1_048_576
  @head "HTTP/1.1 200 OK\r\ncontent-type: text/event-stream\r\ntransfer-encoding: chunked\r\n\r\n"
  @last "0\r\n\r\n"
  @limited "HTTP/1.1 429 Slow\r\nretry-after: 7\r\ncontent-length: 2\r\n\r\n{}"
  @close [{"connection", "close"}]
  @san {:Extension, {2, 5, 29, 17}, false, [dNSName: ~c"localhost", iPAddress: <<127, 0, 0, 1>>]}

  # ── what is accepted ────────────────────────────────────────────────────

  test "long: 16 MiB arrives unchanged, once; both connections are kept and the share comes back",
       ctx do
    g = gateway!(ctx)
    body = body(16 * @mib)
    sock = connect!(g)
    RawClient.send!(sock, post(body))
    r = RawClient.response!(sock)
    assert r.status == 200 and r.body =~ "[DONE]"
    assert RawClient.values(r, "connection") == []
    assert arrivals() == [{body, :a}]
    empty!(g)
    open!(sock)

    # The next request finds the upstream's connection.
    assert %{status: 200} = parsed(chat!(g))
    assert_received {:a, {:request, 1, 2, _}}
    refute_received {:a, {:conn, 2, _}}
    once!()
    stopped!(g)
  end

  for {name, bytes} <- [
        {"1 MiB, which is no large body", @mib},
        {"one byte more", @mib + 1},
        {"4 MB", 4_000_000},
        {"16 MiB, the largest", 16 * @mib}
      ] do
    test "#{name}: both connections are kept, and their processes give it back only when they have none of it left",
         ctx do
      g = gateway!(ctx)
      bytes = unquote(bytes)
      large = if bytes > @mib, do: bytes, else: 0
      share = Sizing.stream_bytes() + BodyBudget.body_cost(bytes)
      sock = connect!(g)

      for _ <- 1..3 do
        script(g, [@head, chunk(event("one")), :hold])
        RawClient.send!(sock, post(body(bytes)))
        assert_receive {:a, {:holding, n}}, @t
        # The client's connection and its two TLS processes, the attempt and its two.
        until!(fn -> length(holders(g)) == 6 end)
        kept = for pid <- holders(g), pid not in attempts(g), do: pid
        assert BodyBudget.counts(g.c.bodies) == %{used: share, large: large, shares: 1}

        Peer.tell(conns(), n, [chunk(all("two")), @last])
        r = RawClient.response!(sock)
        assert r.status == 200
        assert RawClient.values(r, "connection") == []

        # The share is back although all five live on, and none of them still has the body.
        empty!(g)
        assert length(kept) == 5
        for pid <- kept, do: assert({pid, true} == {pid, binaries(pid) < div(@mib, 8)})

        # Nor may any of them gather much garbage before it collects again. After one
        # collection it is still 14 MiB for a body of 16 MiB.
        if large > 0, do: for(pid <- kept, do: assert({pid, true} == {pid, gathers(pid) < @mib}))
      end

      assert_received {:a, {:conn, 1, _}}
      refute_received {:a, {:conn, 2, _}}
      once!()
      stopped!(g)
    end
  end

  # How many bytes of new binaries a process can have before the VM has it collect.
  defp gathers(pid) do
    {:garbage_collection_info, info} = Process.info(pid, :garbage_collection_info)
    info[:bin_vheap_block_size] * :erlang.system_info(:wordsize)
  end

  # The bytes of all binaries that a process refers to.
  defp binaries(pid) do
    {:binary, list} = Process.info(pid, :binary)
    list |> Enum.uniq_by(&elem(&1, 0)) |> Enum.map(&elem(&1, 1)) |> Enum.sum()
  end

  # ── connections that are kept after large bodies ────────────────────────

  test "many large bodies in a row, small ones between them: one connection on each side, and room for three is enough",
       ctx do
    g = gateway!(ctx, limit: 12_000_000)
    sock = connect!(g)

    for i <- 1..40, bytes <- [4_000_000, 100] do
      RawClient.send!(sock, post(body(bytes)))
      assert {i, bytes, 200} == {i, bytes, RawClient.response!(sock).status}
    end

    empty!(g)
    open!(sock)
    assert_received {:a, {:request, 1, 80, _}}
    refute_received {:a, {:conn, 2, _}}
    once!()
    stopped!(g)
  end

  test "a TLS process that is stuck when the answer ends is cleaned all the same, on either side, and the connections go on",
       ctx do
    g = gateway!(ctx, limit: 5 * @mib)
    sock = connect!(g)

    for {side, which} <- [client: :receiver, upstream: :sender] do
      script(g, [@head, chunk(event("one")), :hold])
      RawClient.send!(sock, post(body(4 * @mib)))
      assert_receive {:a, {:holding, n}}, @t
      until!(fn -> length(holders(g)) == 6 end)
      pid = tls!(g, side)[which]
      true = :erlang.suspend_process(pid)
      Peer.tell(conns(), n, [chunk(all("two")), @last])
      assert %{status: 200} = RawClient.response!(sock)

      # The VM has a suspended process collect too.
      empty!(g)
      open!(sock)
      assert {side, true} == {side, binaries(pid) < div(@mib, 8)}
      true = :erlang.resume_process(pid)
      assert Process.alive?(pid)
    end

    script(g, whole())
    RawClient.send!(sock, post(body(4 * @mib)))
    assert %{status: 200} = RawClient.response!(sock)
    refute_received {:a, {:conn, 2, _}}
    empty!(g)
    open!(sock)
    once!()
    stopped!(g)
  end

  test "large bodies sent ahead: one share at a time, answered in order; a client that vanishes takes them with it",
       ctx do
    g = gateway!(ctx, limit: 12 * @mib)
    script(g, [@head, chunk(event("one")), :hold])
    bodies = for _ <- 1..3, do: body(4 * @mib)
    sock = connect!(g)
    ahead!(sock, bodies)

    rest =
      for i <- 1..3, reduce: "" do
        rest ->
          assert_receive {:a, {:holding, n}}, @t
          # Those behind it are not read, so they have no share.
          until!(fn -> length(holders(g)) == 6 end)
          assert taken(g) == 4 * @mib
          assert length(arrivals()) == i
          Peer.tell(conns(), n, [chunk(all("two")), @last])
          r = RawClient.response!(sock, rest)
          assert r.status == 200
          r.rest
      end

    assert rest == ""
    assert arrivals() == for(b <- bodies, do: {b, :a})
    empty!(g)
    open!(sock)

    # The same again, but the client is gone during the first answer.
    gives = gives!()
    ahead!(sock, for(_ <- 1..3, do: body(4 * @mib)))
    assert_receive {:a, {:holding, n}}, @t
    assert Map.keys(conns()) == [n]
    :ok = :inet.setopts(elem(sock, 1), linger: {true, 0})
    Process.exit(elem(sock, 1), :kill)
    writes_until_gone!(g, n)
    empty!(g)
    assert length(arrivals()) == 4
    assert_receive {:a, {:closed, ^n}}, @t
    assert given(gives) == 0
    once!()
    stopped!(g)
  end

  # The upstream itself closes only at the last two. At the others only the gateway can end it.
  for {name, steps, status} <- [
        {"a 500", ["HTTP/1.1 500 Oops\r\ncontent-length: 2\r\n\r\n{}"], 502},
        {"a 413", ["HTTP/1.1 413 Large\r\ncontent-length: 2\r\n\r\n{}"], 502},
        {"a 429", [@limited], 429},
        {"nonsense", ["nonsense\r\n\r\n"], 502},
        {"a reset", [:reset], 502},
        {"a cut answer", [@head, :one, :close], :cut}
      ] do
    @steps steps
    test "on kept connections, #{name}: both are closed and the share comes back", ctx do
      g = gateway!(ctx, limit: 12 * @mib)
      {sock, n} = warm!(g)
      gives = gives!()
      script(g, for(step <- @steps, do: if(step == :one, do: chunk(event("one")), else: step)))
      body = body(4 * @mib)
      # The client does not ask for the close.
      RawClient.send!(sock, post(body))
      assert status(RawClient.until_closed!(sock)) == unquote(status)
      ended!(g, n, body, gives)
      warm!(g)
      stopped!(g)
    end
  end

  test "on kept connections, a whole answer from an upstream that wants to close: only that connection ends",
       ctx do
    g = gateway!(ctx, limit: 12 * @mib)
    {sock, n} = warm!(g)
    gives = gives!()
    close = String.replace(@head, "\r\n\r\n", "\r\nconnection: close\r\n\r\n")
    script(g, [close, chunk(all("one")), @last])
    body = body(4 * @mib)
    RawClient.send!(sock, post(body))
    assert %{status: 200} = RawClient.response!(sock)
    ended!(g, n, body, gives)
    open!(sock)
    # The trace does see one that is kept.
    gives = gives!()
    warm!(g)
    assert given(gives) == 1
    stopped!(g)
  end

  for {name, ending} <- [
        {"the client leaves", :leaves},
        {"the client's process is killed", :connection},
        {"the attempt is killed", :attempt}
      ] do
    @tag ending: ending
    test "on kept connections, #{name} during the answer: both are closed and the share comes back",
         ctx do
      g = gateway!(ctx, limit: 12 * @mib)
      {sock, n} = warm!(g)
      gives = gives!()
      script(g, [@head, chunk(event("one")), :hold])
      body = body(4 * @mib)
      RawClient.send!(sock, post(body))
      assert_receive {:a, {:holding, ^n}}, @t
      until!(fn -> length(holders(g)) == 6 end)

      if ctx.ending == :leaves do
        :ssl.close(sock)
        writes_until_gone!(g, n)
      else
        Process.exit(process!(g, ctx.ending), :kill)
        RawClient.until_closed!(sock)
      end

      ended!(g, n, body, gives)
      warm!(g)
      stopped!(g)
    end
  end

  # The large body went over the warm connection `n`, as its second request, and that ended
  # with it. It did not expire in the holder (`@idle_ms`), which was not even offered it.
  defp ended!(g, n, body, gives) do
    assert_receive {:a, {:closed, ^n}}, @t
    {:messages, ms} = Process.info(self(), :messages)
    assert [{^n, 2}] = for({:a, {:request, n, k, ^body}} <- ms, do: {n, k})
    empty!(g)
    assert given(gives) == 0
  end

  # Traces every new process, so each attempt from here on, when it gives the holder a
  # connection. That one is closed says too little: the holder also closes one at once if its
  # upstream closes it or still writes.
  defp gives! do
    session = :trace.session_create(:gives, self(), [])
    on_exit(fn -> :trace.session_destroy(session) end)
    1 = :trace.function(session, {Telelem.Wire.Holder, :give, 4}, true, [:local])
    _ = :trace.process(session, :new_processes, true, [:call, :arity])
    session
  end

  # How many connections the holder was given or offered. Ends the trace.
  defp given(session) do
    ref = :trace.delivered(session, :all)
    assert_receive {:trace_delivered, :all, ^ref}, @t
    :trace.session_destroy(session)
    {:messages, ms} = Process.info(self(), :messages)
    length(for {:trace, _, :call, {Telelem.Wire.Holder, :give, 4}} = m <- ms, do: m)
  end

  # The gateway has not closed it. An idle client's connection ends after 15 s, which is less
  # than `empty!/1` waits.
  defp open!(sock), do: assert(:ssl.recv(sock, 0, 0) == {:error, :timeout})

  test "a stop: the large request on kept connections is still answered, and then nothing is left",
       ctx do
    g = gateway!(ctx)
    {sock, n} = warm!(g)
    script(g, [@head, chunk(event("one")), :hold])
    RawClient.send!(sock, post(body(4 * @mib)))
    assert_receive {:a, {:holding, ^n}}, @t
    until!(fn -> length(holders(g)) == 6 end)
    held = holders(g)
    conns = conns()

    client =
      Task.async(fn ->
        # The stop has begun by then.
        until!(fn -> refused?(g.port) end)
        Peer.tell(conns, n, [chunk(all("two")), @last])
        RawClient.until_closed!(sock)
      end)

    stopped!(g)
    assert Task.await(client, @t) =~ "[DONE]"
    until!(fn -> not Enum.any?(held, &Process.alive?/1) end)
    assert_receive {:a, {:closed, ^n}}, @t
    once!()
  end

  defp refused?(port) do
    case :gen_tcp.connect({127, 0, 0, 1}, port, []) do
      {:ok, s} -> :gen_tcp.close(s) != :ok
      {:error, reason} -> reason == :econnrefused
    end
  end

  # A client connection and an upstream connection that have both carried a large body.
  defp warm!(g) do
    script(g, whole())
    sock = connect!(g)
    body = body(2 * @mib)
    RawClient.send!(sock, post(body))
    assert %{status: 200} = RawClient.response!(sock)
    kept!(g)
    {:messages, ms} = Process.info(self(), :messages)
    # On a new connection: nothing was left of the earlier ones.
    [{n, 1}] = for {:a, {:request, n, k, ^body}} <- ms, do: {n, k}
    {sock, n}
  end

  # Sends them from another process: the gateway does not take the later ones yet.
  defp ahead!(sock, bodies) do
    bytes = for b <- bodies, do: post(b)
    spawn(fn -> :ssl.send(sock, bytes) end)
  end

  # That a client has left is noticed at one of the next writes. The upstream's connection can
  # end at any of them, so nothing waits for its answer, as Peer.tell/3 would.
  defp writes_until_gone!(g, n) do
    upstream = conns()[n]
    more = [chunk(event(String.duplicate("x", 9_000)))]

    until!(fn ->
      send(upstream, {:steps, self(), make_ref(), more})
      BodyBudget.counts(g.c.bodies).shares == 0
    end)
  end

  # The TLS processes of the running request's client or upstream connection.
  defp tls!(g, side) do
    holders = holders(g)

    [port] =
      for p <- Port.list(),
          {:connected, pid} <- [Port.info(p, :connected)],
          pid in holders,
          {:ok, {_, at}} <- [:inet.sockname(p)],
          at == g.port == (side == :client),
          do: p

    StreamProcesses.tls!(port)
  end

  for {name, lane, opts} <- [
        {"the preferred deployment", :a, [new: "a"]},
        {"the backup, with a preferred one that is", :b, [new: "b", a: :refusing]}
      ] do
    @lane lane
    @opts opts
    test "a target that does not allow reuse, #{name}: a new connection for every body, small or large, and none kept",
         ctx do
      g = gateway!(ctx, @opts)

      for {bytes, n} <- Enum.with_index([100, 2 * @mib, @mib, @mib + 1, 100], 1) do
        assert %{status: 200} = parsed(chat!(g, body(bytes)))
        # One look, without a wait: the idle limit would empty the holder in the end.
        counts = g.c.holder |> Telelem.Wire.Holder.current() |> Telelem.Wire.Holder.counts()
        assert counts == %{idle: 0, offered: 0, lent: 0, closing: 0}
        assert_received {@lane, {:request, ^n, 1, _}}
        assert_receive {@lane, {:closed, ^n}}, @soon
      end

      empty!(g)
      stopped!(g)
    end
  end

  test "too large for any route, or for this one: 413, with nothing taken and nothing sent",
       ctx do
    g = gateway!(ctx)
    assert %{status: 413} = g |> announce!(16 * @mib + 1) |> answer!()
    assert %{status: 413} = g |> announce!(9_999_999_999_999_999) |> answer!()
    assert taken(g) == 0
    stopped!(g)

    g = gateway!(ctx, deadline_ms: 60_000)
    assert %{status: 413} = g |> announce!(@mib + 1) |> answer!()
    assert taken(g) == 0
    assert %{status: 200} = parsed(chat!(g, body(@mib)))
    assert [{_, :a}] = arrivals()
    stopped!(g)
  end

  # ── the announced length ────────────────────────────────────────────────

  test "chunked, with or without a length, is refused unread, however large", ctx do
    g = gateway!(ctx)
    chunked = {"transfer-encoding", "chunked"}

    for extra <- [
          [chunked],
          [chunked, {"content-length", "#{4 * @mib}"}],
          [{"content-length", "#{4 * @mib}"}, chunked]
        ] do
      sock = connect!(g)
      # The first chunk only: there is no end to wait for.
      RawClient.send!(sock, request(extra) <> chunk(String.duplicate("x", 1_000)))
      assert %{status: 400} = answer!(sock)
    end

    assert taken(g) == 0
    assert arrivals() == []
    stopped!(g)
  end

  test "two lengths, or one that is no number, are refused, and bytes past the length are the next request",
       ctx do
    g = gateway!(ctx)

    for lengths <- [["10", "#{4 * @mib}"], ["#{4 * @mib}, 10"], ["-1"], ["4e6"], ["+4194304"]] do
      sock = connect!(g)
      RawClient.send!(sock, request(for n <- lengths, do: {"content-length", n}))
      assert %{status: 400} = answer!(sock)
    end

    assert taken(g) == 0

    # Announces 2 MiB and sends more. The rest is not part of it: a request, or nonsense.
    {body, next} = {body(2 * @mib), body(100)}
    sock = connect!(g)
    RawClient.send!(sock, post(body) <> post(next) <> "nonsense\r\n\r\n")
    assert %{status: 200, rest: rest} = RawClient.response!(sock)
    assert %{status: 200, rest: rest} = RawClient.response!(sock, rest)
    assert %{status: 400} = sock |> RawClient.until_closed!(rest) |> parsed()
    assert arrivals() == [{body, :a}, {next, :a}]
    empty!(g)
    stopped!(g)
  end

  test "a length counts from the start: a body that never comes holds its share until its limit or the client's end",
       ctx do
    g = gateway!(ctx, body_ms: 700)
    slow = announce!(g, 8 * @mib)
    until!(fn -> taken(g) == 8 * @mib end)
    assert %{status: 408} = answer!(slow)
    empty!(g)

    gone = announce!(g, 8 * @mib)
    RawClient.send!(gone, String.duplicate("x", 3 * @mib))
    until!(fn -> taken(g) == 8 * @mib end)
    :ssl.close(gone)
    empty!(g)
    assert arrivals() == []
    stopped!(g)
  end

  test "without a valid key nothing is taken", ctx do
    g = gateway!(ctx)

    for auth <- ["Bearer wrong-token-of-enough-length", "Basic x"] do
      sock = connect!(g)
      length = {"content-length", "#{16 * @mib}"}

      RawClient.send!(
        sock,
        RawClient.request("POST", "/v1/chat/completions", [{"authorization", auth}, length])
      )

      assert %{status: 401} = answer!(sock)
    end

    assert taken(g) == 0
    stopped!(g)
  end

  # ── no room ─────────────────────────────────────────────────────────────

  test "full: 503 before any of the body, nothing sent, small bodies served, and room again afterwards",
       ctx do
    g = gateway!(ctx, limit: 5 * @mib)
    script(g, [@head, chunk(event("one")), :hold])
    first = Task.async(fn -> chat!(g, body(3 * @mib)) end)
    assert_receive {:a, {:holding, n}}, @t
    assert taken(g) == 3 * @mib
    script(g, whole())

    # Only heads are sent, so an answer means that nobody waited for a body.
    r = g |> announce!(2 * @mib + 1) |> answer!()
    assert r.status == 503 and r.body == ~s({"error":"unavailable"})
    assert RawClient.values(r, "connection") == ["close"]
    # Nothing was sent, so the client may try again.
    assert RawClient.values(r, "x-should-retry") == []
    assert taken(g) == 3 * @mib
    assert %{refused: %{large_bodies: 1, memory: 0, slots: 0}} = refused(g)

    # Exactly the rest still fits, and small ones need none of it.
    assert %{status: 200} = parsed(chat!(g, body(2 * @mib)))
    for _ <- 1..3, do: assert(%{status: 200} = parsed(chat!(g, body(@mib))))

    Peer.tell(conns(), n, [chunk(all("two")), @last])
    assert %{status: 200} = parsed(Task.await(first, @t))
    empty!(g)
    assert %{status: 200} = parsed(chat!(g, body(5 * @mib)))
    assert length(arrivals()) == 6
    once!()
    empty!(g)
    stopped!(g)
  end

  test "a budget that is gone or does not answer: 503 for every body, and nothing sent", ctx do
    g = gateway!(ctx)
    script(g, [@head, chunk(event("one")), :hold])
    running = Task.async(fn -> chat!(g, body(2 * @mib)) end)
    assert_receive {:a, {:holding, n}}, @t
    script(g, whole())

    true = :erlang.suspend_process(g.c.bodies)

    for bytes <- [2 * @mib, 100],
        do: assert(%{status: 503} = g |> announce!(bytes) |> answer!())

    Process.exit(g.c.bodies, :kill)
    until!(fn -> not Process.alive?(g.c.bodies) end)
    for bytes <- [2 * @mib, 100], do: assert(%{status: 503} = g |> announce!(bytes) |> answer!())

    # The foreground ends the gateway for this loss. One that has its share goes on until then.
    assert C.lost?(g.c)
    Peer.tell(conns(), n, [chunk(all("two")), @last])
    assert %{status: 200} = parsed(Task.await(running, @t))
    assert length(arrivals()) == 1
    :ok = stop_supervised(:listener)
    assert C.stop(g.c) == :ok
  end

  # ── the share comes back after every ending ─────────────────────────────

  test "after an upstream error, a cut answer, a rate limit at both deployments and an answer that does not wait for the body",
       ctx do
    g = gateway!(ctx)

    for {steps, status, lanes} <- [
          {["HTTP/1.1 500 Oops\r\ncontent-length: 2\r\n\r\n{}"], 502, [:a]},
          {[@limited], 429, [:a, :b]},
          {[@head, chunk(event("one")), :close], :cut, [:a]},
          {["nonsense\r\n\r\n", :close], 502, [:a]}
        ] do
      script(g, steps)
      body = body(4 * @mib)
      raw = chat!(g, body)

      if status == :cut,
        do: assert(RawClient.parse(raw) == :more and raw =~ "one"),
        else: assert(%{status: ^status} = parsed(raw))

      assert for({^body, lane} <- arrivals(), do: lane) == lanes
      empty!(g)
    end

    stopped!(g)
  end

  test "an upstream that answers 413 and never reads the body: a truthful answer, sent once",
       ctx do
    g = gateway!(ctx, a: {:answers_unread, "HTTP/1.1 413 No\r\ncontent-length: 2\r\n\r\n{}"})
    raw = chat!(g, body(12 * @mib))
    assert %{status: 502} = r = parsed(raw)
    assert JSON.decode!(r.body)["error"]["upstream_status"] == 413
    assert_receive :unread_connection, @t
    refute_received :unread_connection
    assert arrivals() == []
    # It had megabytes queued for that upstream.
    empty!(g)
    stopped!(g)
  end

  # ── two attempts, one share ─────────────────────────────────────────────

  for status <- [429, 503] do
    test "#{status}, and the body never read: the backup gets all of it, once, and the share comes back",
         ctx do
      answer = "HTTP/1.1 #{unquote(status)} No\r\ncontent-length: 2\r\n\r\n{}"
      g = gateway!(ctx, a: {:answers_unread, answer}, limit: 16 * @mib)

      # The second one needs the whole share of the first.
      for _ <- 1..2 do
        body = body(16 * @mib)
        assert %{status: 200} = parsed(chat!(g, body))
        assert_receive :unread_connection, @t
        refute_received :unread_connection
        assert for({^body, lane} <- arrivals(), do: lane) == [:b]
        empty!(g)
      end

      stopped!(g)
    end
  end

  test "refused, then served by the backup: one share for both, held to the end; the first connection is gone by then, also if that upstream ignores the close",
       ctx do
    g = gateway!(ctx, limit: 17 * @mib)
    script(g, [:hold], :a)
    script(g, [@head, chunk(event("one")), :hold], :b)
    body = body(16 * @mib)
    client = Task.async(fn -> chat!(g, body) end)
    assert_receive {:a, {:holding, n}}, @t
    # The client's connection and its two TLS processes, the attempt and its two.
    until!(fn -> length(holders(g)) == 6 end)
    first = holders(g)

    Peer.tell(conns(:a), n, [@limited, :freeze])
    assert_receive {:b, {:holding, n}}, @t
    assert arrivals() == [{body, :a}, {body, :b}]
    until!(fn -> length(holders(g)) == 6 end)
    # Only the client's three are the same.
    assert [_, _, _] = Enum.filter(first, &Process.alive?/1)
    assert %{large: 16_777_216, shares: 1} = BodyBudget.counts(g.c.bodies)
    assert %{status: 503} = g |> announce!(2 * @mib) |> answer!()

    Peer.tell(conns(:b), n, [chunk(all("two")), @last])
    assert %{status: 200} = parsed(Task.await(client, @t))
    empty!(g)
    stopped!(g)
  end

  test "killed between or during the two attempts: the share comes back, and nothing is sent again",
       ctx do
    g = gateway!(ctx, limit: 5 * @mib)
    script(g, [@limited], :a)
    script(g, [:hold], :b)

    for victim <- [:attempt, :connection] do
      body = body(4 * @mib)
      client = Task.async(fn -> chat!(g, body) end)
      assert_receive {:b, {:holding, _}}, @t
      until!(fn -> length(attempts(g)) == 1 end)
      assert taken(g) == 4 * @mib
      Process.exit(process!(g, victim), :kill)
      raw = Task.await(client, @t)
      if victim == :attempt, do: assert(%{status: 502} = parsed(raw)), else: assert(raw == "")
      assert for({^body, lane} <- arrivals(), do: lane) == [:a, :b]
      empty!(g)
    end

    stopped!(g)
  end

  for {name, bytes} <- [{"12 MiB", 12 * @mib}, {"a byte above 1 MiB", @mib + 1}] do
    test "a complete answer before the upstream has the whole body, #{name}: no success, and the share comes back",
         ctx do
      g = gateway!(ctx, a: {:answers_unread, IO.iodata_to_binary(whole())})
      raw = chat!(g, body(unquote(bytes)))
      # What came was passed on, without the `[DONE]` that says it was whole.
      assert RawClient.parse(raw) == :more
      assert raw =~ "answer"
      refute raw =~ "[DONE]"
      assert outcome!(g, raw) == "incomplete"
      assert_receive :unread_connection, @t
      refute_received :unread_connection
      empty!(g)
      stopped!(g)
    end
  end

  for {name, how} <- [{"a reset", :resets}, {"its FIN, which closes the socket here", :ends}] do
    test "a complete early answer, then #{name}: never a success, whenever that comes", ctx do
      # Milliseconds before the answer, and from there to the end. With 60 the request has been
      # written; then an end at once is often there before the gateway can ask anything.
      times = [{0, 0}, {0, 5}, {0, 100}, {60, 0}, {60, 0}, {60, 0}, {60, 0}, {60, 1}, {60, 30}]

      for bytes <- [@mib + 1, 12 * @mib], time <- times do
        g = gateway!(ctx, a: {unquote(how), IO.iodata_to_binary(whole()), time})
        raw = chat!(g, body(bytes))
        refute status(raw) == 200
        refute raw =~ "[DONE]"
        # Either the answer had started, or the end came first and it is an error.
        assert outcome!(g, raw) in ["incomplete", "failed"]
        assert_receive :unread_connection, @t
        refute_received :unread_connection
        empty!(g)
        stopped!(g)
      end
    end
  end

  test "a complete early answer on a kept connection: what an earlier request sent does not count for this one",
       ctx do
    g = gateway!(ctx)
    script(g, whole() ++ [:freeze])
    sock = connect!(g)
    RawClient.send!(sock, post(body(900_000)))
    assert %{status: 200} = RawClient.response!(sock)
    kept!(g)

    # The upstream does not read any more, but still answers. Not before the request is on
    # its way: the kept connection is among these ports, and the next client's is not.
    ports = Port.list()
    client = Task.async(fn -> chat!(g, body(12 * @mib)) end)
    until!(fn -> Enum.any?(ports, &(pend(&1) > @mib)) end)
    Peer.tell(conns(), 1, [IO.iodata_to_binary(whole())])
    raw = Task.await(client, @t)
    # On that connection, and on no other.
    refute_received {:a, {:conn, 2, _}}
    assert [{_, :a}] = arrivals()
    assert RawClient.parse(raw) == :more
    refute raw =~ "[DONE]"
    assert outcome!(g, raw) == "incomplete"
    empty!(g)
    stopped!(g)
  end

  test "a complete answer before the upstream reads, but after it has the whole body: a success that gets there whole",
       ctx do
    # Longer than `ssl` waits for the other side to close (5 s).
    body = body(2 * @mib)
    g = gateway!(ctx, a: {:reads_later, IO.iodata_to_binary(whole()), byte_size(body), 6_000})
    raw = chat!(g, body)
    assert %{status: 200} = r = parsed(raw)
    assert r.body =~ "[DONE]"
    assert outcome!(g, raw) == "done"
    assert_receive {:read_later, unread, got}, @t
    assert unread >= div(@mib, 8)
    assert String.ends_with?(got, body)
    empty!(g)
    stopped!(g)
  end

  test "an upstream that closes in one burst with its whole answer: the body had arrived, so the answer counts",
       ctx do
    g = gateway!(ctx)
    script(g, [:hold])

    # With a close_notify, and without one.
    for ending <- [:close, :cut], _ <- 1..5 do
      client = Task.async(fn -> chat!(g, body(4 * @mib)) end)
      assert_receive {:a, {:holding, n}}, @t
      # What a server needs at least to begin an answer to so much.
      Process.sleep(100)
      Peer.tell(conns(), n, [IO.iodata_to_binary(whole()), ending])
      assert %{status: 200} = r = parsed(Task.await(client, @t))
      assert r.body =~ "[DONE]"
    end

    once!()
    empty!(g)
    stopped!(g)
  end

  for {name, bytes} <- [{"256 KiB", div(@mib, 4)}, {"1 MiB", @mib}] do
    test "#{name}, and an upstream that has it all, answers and closes at once: always a success",
         ctx do
      g = gateway!(ctx, a: {:reads_all, IO.iodata_to_binary(whole())})
      looks = looks!()

      ends =
        for _ <- 1..200 do
          body = body(unquote(bytes))
          raw = chat!(g, body)
          assert_receive {:had, ^body}, @t
          {status(raw), raw =~ "[DONE]", outcome!(g, raw)}
        end

      assert Enum.frequencies(ends) == %{{200, true, "done"} => 200}
      refute_received {:had, _}
      # Else this tests nothing: the kernel must not have taken all of them at once.
      assert queued(looks) > 0
      empty!(g)
      stopped!(g)
    end
  end

  test "after a refused connect: the backup gets the body, once", ctx do
    g = gateway!(ctx, a: :refusing)
    script(g, [@head, chunk(event("one")), :hold])
    body = body(4 * @mib)
    client = Task.async(fn -> chat!(g, body) end)
    assert_receive {:b, {:holding, n}}, @t
    # One share for both attempts.
    assert taken(g) == 4 * @mib
    Peer.tell(conns(:b), n, [chunk(all("two")), @last])
    assert %{status: 200} = parsed(Task.await(client, @t))
    assert arrivals() == [{body, :b}]
    empty!(g)
    stopped!(g)
  end

  test "after the client's process, or the attempt, was killed during the answer", ctx do
    g = gateway!(ctx)
    script(g, [@head, chunk(event("one")), :hold])

    for victim <- [:connection, :attempt] do
      sock = connect!(g)
      RawClient.send!(sock, post(body(4 * @mib)))
      seen = one!(sock)
      assert taken(g) == 4 * @mib
      Process.exit(process!(g, victim), :kill)
      assert sock |> RawClient.until_closed!(seen) |> RawClient.parse() == :more
      empty!(g)
    end

    once!()
    stopped!(g)
  end

  test "an attempt killed before it reported to the coordinator: an answer at once, nothing sent, and the share comes back",
       ctx do
    g = gateway!(ctx, limit: 5 * @mib)
    guards = g.c.tree.guards
    # Held here, the launch leaves time to stop the client's process before it goes on.
    :ok = :sys.suspend(guards)
    client = Task.async(fn -> chat!(g, body(4 * @mib)) end)
    until!(fn -> Process.info(guards, :message_queue_len) == {:message_queue_len, 1} end)
    connection = process!(g, :connection)
    true = :erlang.suspend_process(connection)
    :ok = :sys.resume(guards)
    until!(fn -> length(attempts(g)) == 1 end)
    attempt = process!(g, :attempt)
    true = :erlang.suspend_process(attempt)
    true = :erlang.resume_process(connection)
    # It has the request, and has not run since.
    until!(fn -> Process.info(attempt, :message_queue_len) == {:message_queue_len, 1} end)
    assert taken(g) == 4 * @mib
    Process.exit(attempt, :kill)

    raw = Task.await(client, @t)
    assert %{status: 502} = r = parsed(raw)
    # Nothing was sent, so the client may try again.
    assert RawClient.values(r, "x-should-retry") == []
    assert outcome!(g, raw) == "failed"
    assert arrivals() == []
    empty!(g)
    assert %{status: 200} = parsed(chat!(g, body(5 * @mib)))
    empty!(g)
    stopped!(g)
  end

  test "processes killed while the upstream never reads nor closes: the queue goes, and there is room again each time",
       ctx do
    # Room for one of them only.
    g = gateway!(ctx, a: :deaf, limit: 13 * @mib)
    queued = fn -> for p <- Port.list(), pend(p) > @mib, do: p end

    for victims <- [[:attempt], [:tls, :attempt], [:attempt]] do
      client = Task.async(fn -> chat!(g, body(12 * @mib)) end)
      assert_receive :unread_connection, @t
      until!(fn -> match?([_], queued.()) end)
      [port] = queued.()
      {:connected, tls} = :erlang.port_info(port, :connected)
      attempt = process!(g, :attempt)
      for v <- victims, do: Process.exit(%{tls: tls, attempt: attempt}[v], :kill)
      until!(fn -> taken(g) == 0 end)
      assert :erlang.port_info(port) == :undefined
      assert %{status: 502} = parsed(Task.await(client, @t))
      refute_received :unread_connection
    end

    stopped!(g)
  end

  # ── peers that ignore the close ─────────────────────────────────────────

  test "a client that ignores the close after a cut answer keeps its share taken until its processes are gone",
       ctx do
    g = gateway!(ctx, limit: 5 * @mib)
    script(g, [@head, chunk(event("one")), :hold])
    sock = connect!(g)
    RawClient.send!(sock, post(body(4 * @mib)))
    assert_receive {:a, {:holding, n}}, @t
    one!(sock)
    [_ | _] = held = holders(g)

    # Neither its TLS process nor its port reads or closes from here on.
    true = sock |> elem(2) |> :erlang.suspend_process()
    :ok = sock |> elem(1) |> :inet.setopts(active: false)
    Peer.tell(conns(), n, [:close])
    assert_receive {:a, {:closed, ^n}}, @t
    script(g, whole())

    # The request has ended: its slot is free. Its share is not.
    until!(fn -> attempts(g) == [] end)
    assert Enum.any?(held, &Process.alive?/1)
    assert taken(g) == 4 * @mib
    assert %{status: 503} = g |> announce!(2 * @mib) |> answer!()
    assert %{status: 200} = parsed(chat!(g, body(@mib)))

    until!(fn -> taken(g) == 0 end)
    refute Enum.any?(held, &Process.alive?/1)
    assert %{status: 200} = parsed(chat!(g, body(4 * @mib)))
    empty!(g)
    once!()
    stopped!(g)
  end

  test "an upstream that ignores the close keeps the share taken until its processes are gone",
       ctx do
    # A target without reuse: the gateway would keep the connection otherwise.
    g = gateway!(ctx, limit: 5 * @mib, new: "a")
    script(g, [@head, chunk(all("one")), @last, :freeze])
    raw = chat!(g, body(4 * @mib))
    assert %{status: 200} = parsed(raw)
    script(g, whole())
    assert [_ | _] = held = holders(g)
    assert taken(g) == 4 * @mib
    assert %{status: 503} = g |> announce!(2 * @mib) |> answer!()
    until!(fn -> taken(g) == 0 end)
    refute Enum.any?(held, &Process.alive?/1)
    once!()
    stopped!(g)
  end

  # ── all of it at once ───────────────────────────────────────────────────

  test "many clients, failing upstreams, too little room and killed processes: never above the limit, never twice at an upstream, and empty at the end",
       ctx do
    limit = 16 * @mib
    g = gateway!(ctx, limit: limit)
    test = self()

    watcher =
      spawn_link(fn ->
        watch = fn watch, most ->
          receive do
            :stop -> send(test, {:most, most})
          after
            1 -> watch.(watch, max(most, taken(g)))
          end
        end

        watch.(watch, 0)
      end)

    faults = [
      whole(),
      whole(),
      ["HTTP/1.1 500 Oops\r\ncontent-length: 2\r\n\r\n{}"],
      [@head, chunk(event("x")), :close],
      [@limited],
      [:close]
    ]

    # Drawn per request: of every six at an upstream, each gets another fault, in random
    # order. Changed by the clock instead, a whole run could go by without a refusal.
    for lane <- [:a, :b] do
      mixed = List.to_tuple(for _ <- 1..40, fault <- Enum.shuffle(faults), do: fault)
      drawn = :atomics.new(1, [])
      script(g, fn -> elem(mixed, :atomics.add_get(drawn, 1, 1) - 1) end, lane)
    end

    killer =
      spawn_link(fn ->
        kill = fn kill ->
          Process.sleep(60)
          with [_ | _] = pids <- attempts(g), do: Process.exit(Enum.random(pids), :kill)
          kill.(kill)
        end

        kill.(kill)
      end)

    statuses =
      1..160
      |> Task.async_stream(fn i -> status(quiet_chat(g, body(rem(i, 5) * @mib + 100_000))) end,
        max_concurrency: 24,
        timeout: 60_000
      )
      |> Enum.map(fn {:ok, s} -> s end)
      |> Enum.frequencies()

    Process.unlink(killer)
    Process.exit(killer, :kill)

    empty!(g)
    send(watcher, :stop)
    assert_receive {:most, most}, @t
    assert most <= limit
    assert most > 8 * @mib
    assert Map.get(statuses, 200, 0) > 0
    assert Map.get(statuses, 503, 0) > 0, inspect(statuses)

    # Once at an upstream, or once at each. Some were at each: "a" refused every sixth, and
    # the killed processes are too few to stop all of those retries.
    arrived = arrivals()
    assert arrived == Enum.uniq(arrived)
    lanes = arrived |> Enum.map(&elem(&1, 1)) |> Enum.frequencies()
    twice = length(arrived) - (arrived |> Enum.uniq_by(&elem(&1, 0)) |> length())
    assert twice > 0, inspect(lanes)

    script(g, whole())
    assert %{status: 200} = parsed(chat!(g, body(limit)))
    empty!(g)
    stopped!(g)
  end

  # ── every request, whatever its size (D-082) ────────────────────────────

  test "a box with memory for 8 streams: 8 are served, the next gets a 503 before its body, with nothing sent; each end makes room for one",
       ctx do
    g = gateway!(ctx, box: Box.small(8))
    script(g, [@head, chunk(event("one")), :hold])
    held = for _ <- 1..8, do: held!(g, body(100))
    assert %{shares: 8, used: used} = BodyBudget.counts(g.c.bodies)
    assert used == 8 * Sizing.stream_bytes()

    # Only the head is sent, so the answer did not wait for a body. It is at once, too.
    for bytes <- [100, 0, @mib] do
      {us, r} = :timer.tc(fn -> g |> announce!(bytes) |> answer!() end)
      assert r.status == 503 and r.body == ~s({"error":"unavailable"})
      assert us < 1_000_000
      assert RawClient.values(r, "connection") == ["close"]
      # Nothing was sent and there is no receipt.
      for name <- ["x-should-retry", "x-telelem-rid"], do: assert(RawClient.values(r, name) == [])
    end

    assert length(arrivals()) == 8
    assert BodyBudget.counts(g.c.bodies).used == used
    assert %{refused: %{memory: 3, large_bodies: 0, slots: 0}} = refused(g)

    # A body above 16 KiB needs more than the one share that is free now.
    [{sock, n} | others] = held
    finish!(sock, n)
    until!(fn -> BodyBudget.counts(g.c.bodies).shares == 7 end)
    assert %{status: 503} = g |> announce!(div(@mib, 2)) |> answer!()
    last = held!(g, body(16_384))
    assert %{status: 503} = g |> announce!(1) |> answer!()

    for {sock, n} <- [last | others], do: finish!(sock, n)
    once!()
    empty!(g)
    assert %{refused: %{memory: 2}, refused_total: %{memory: 5}} = refused(g)
    stopped!(g)
  end

  # Well over every size a collected heap of this process was seen to take (25 KB at most).
  @refusals_heap 64 * 1024

  test "a flood of refusals leaves its number and nothing else: no receipt, no share, no memory",
       ctx do
    g = gateway!(ctx, box: Box.small(8))
    script(g, [@head, chunk(event("one")), :hold])
    held = for _ <- 1..8, do: held!(g, body(100))
    # Ingress, dispatch and commit of each.
    until!(fn -> match?(%{pending: 0, retained: 24}, Store.stats(g.c.receipts)) end)
    before = {Store.stats(g.c.receipts), BodyBudget.counts(g.c.bodies)}

    flood!(g, 50)
    held_words = state_words(g.c.bodies)
    dictionary = Process.info(g.c.bodies, :dictionary)
    flood!(g, 200)
    # Its state exactly, and nothing left queued or put aside. Its heap is no measure of that:
    # a collected heap takes one of a few sizes, the largest over twice the smallest.
    assert state_words(g.c.bodies) == held_words
    until!(fn -> Process.info(g.c.bodies, :message_queue_len) == {:message_queue_len, 0} end)
    assert Process.info(g.c.bodies, :dictionary) == dictionary
    assert collected(g.c.bodies) <= @refusals_heap

    assert {Store.stats(g.c.receipts), BodyBudget.counts(g.c.bodies)} == before
    assert %{refused: %{memory: 250, large_bodies: 0, slots: 0}} = refused(g)
    for {sock, n} <- held, do: finish!(sock, n)
    empty!(g)
    assert refused(g) == nil
    stopped!(g)
  end

  test "an operator's own number of streams, below what has room: the next is refused before its body, as `slots`",
       ctx do
    {:ok, box} = Sizing.derive(Box.box(), 2)
    g = gateway!(ctx, box: box)
    script(g, [@head, chunk(event("one")), :hold])
    held = for _ <- 1..2, do: held!(g, body(100))
    until!(fn -> match?(%{pending: 0, retained: 6}, Store.stats(g.c.receipts)) end)
    before = Store.stats(g.c.receipts)

    for bytes <- [0, 100, @mib + 1] do
      r = g |> announce!(bytes) |> answer!()
      assert {r.status, r.body} == {503, ~s({"error":"unavailable"})}
      assert RawClient.values(r, "x-telelem-rid") == []
    end

    assert Store.stats(g.c.receipts) == before
    assert %{refused: %{memory: 0, large_bodies: 0, slots: 3}} = refused(g)
    assert length(arrivals()) == 2

    # One that ends makes room for one.
    [{sock, n} | [other]] = held
    finish!(sock, n)
    until!(fn -> BodyBudget.counts(g.c.bodies).shares == 1 end)
    last = held!(g, body(100))
    assert %{status: 503} = g |> announce!(1) |> answer!()
    for {sock, n} <- [last, other], do: finish!(sock, n)
    empty!(g)
    stopped!(g)
  end

  # What was refused since the last time, by the composition's own counts.
  defp refused(g), do: AtLimit.take(g.c.http.at_limit)

  # The memory of a process without its garbage.
  defp collected(pid) do
    true = :erlang.garbage_collect(pid)
    {:memory, bytes} = Process.info(pid, :memory)
    bytes
  end

  defp state_words(pid), do: pid |> :sys.get_state() |> :erts_debug.flat_size()

  # Heads only, a few at a time: `n` answers, all of them the 503.
  defp flood!(g, n) do
    statuses =
      1..n
      |> Task.async_stream(fn _ -> (g |> announce!(100) |> answer!()).status end,
        max_concurrency: 8,
        timeout: 60_000
      )
      |> Enum.frequencies()

    assert statuses == %{{:ok, 503} => n}
  end

  test "the last share, used by one kept connection again and again: never a needless 503", ctx do
    g = gateway!(ctx, box: Box.small(8))
    script(g, [@head, chunk(event("one")), :hold])
    held = for _ <- 1..7, do: held!(g, body(100))
    script(g, whole())
    sock = connect!(g)

    for i <- 1..100 do
      RawClient.send!(sock, post(body(100)))
      assert {i, 200} == {i, RawClient.response!(sock).status}
    end

    for {sock, n} <- held, do: finish!(sock, n)
    empty!(g)
    once!()
    stopped!(g)
  end

  for {name, bytes} <- [{"100 bytes", 100}, {"300 KB", 300_000}] do
    test "#{name}: the share comes back after every ending, at once unless a connection lives on",
         ctx do
      g = gateway!(ctx, box: Box.small(8), body_ms: 300)
      bytes = unquote(bytes)
      full = Sizing.stream_bytes() + BodyBudget.body_cost(bytes)

      # What the upstreams do, and what the client gets.
      for {steps, status} <- [
            {whole(), 200},
            {["HTTP/1.1 500 Oops\r\ncontent-length: 2\r\n\r\n{}"], 502},
            {[@limited], 429},
            {[@head, chunk(event("one")), :close], :cut},
            {["nonsense\r\n\r\n", :close], 502}
          ] do
        script(g, steps)
        assert {steps, status(chat!(g, body(bytes)))} == {steps, status}
        empty!(g)
      end

      # On a connection that is kept.
      script(g, whole())
      sock = connect!(g)
      RawClient.send!(sock, post(body(bytes)))
      assert RawClient.response!(sock).status == 200
      empty!(g)

      # A body that never comes, or only in part, and a client that leaves meanwhile.
      assert %{status: 408} = g |> announce!(bytes) |> answer!()
      empty!(g)
      sock = announce!(g, bytes)
      :ok = :ssl.send(sock, "part")
      until!(fn -> BodyBudget.counts(g.c.bodies).used == full end)
      :ssl.close(sock)
      empty!(g)

      # During the answer: the client leaves, or a process is killed.
      script(g, [@head, chunk(event("one")), :hold])

      for ending <- [:leaves, :connection, :attempt] do
        {sock, n} = held!(g, body(bytes))
        assert %{used: ^full, large: 0, shares: 1} = BodyBudget.counts(g.c.bodies)

        if ending == :leaves do
          :ssl.close(sock)
          # It is noticed at one of the next writes. The upstream's connection can end at any
          # of them, so nothing waits for its answer, as Peer.tell/3 would.
          upstream = conns()[n]
          more = [chunk(event(String.duplicate("x", 9_000)))]

          until!(fn ->
            send(upstream, {:steps, self(), make_ref(), more})
            BodyBudget.counts(g.c.bodies).shares == 0
          end)
        else
          Process.exit(process!(g, ending), :kill)
        end

        empty!(g)
      end

      stopped!(g)
    end
  end

  test "after a refused connect, one share serves both attempts and comes back", ctx do
    g = gateway!(ctx, a: :refusing, box: Box.small(8))
    script(g, [@head, chunk(event("one")), :hold])
    {sock, n} = held!(g, body(100), :b)
    assert BodyBudget.counts(g.c.bodies).used == Sizing.stream_bytes()
    finish!(sock, n, :b)
    empty!(g)
    stopped!(g)
  end

  test "a small box, 40 clients with bodies of all sizes and killed processes: never more than fits, and all of it back at the end",
       ctx do
    box = Box.small(8)
    g = gateway!(ctx, box: box)
    faults = [whole(), whole(), [@limited], [@head, chunk(event("x")), :close]]

    for lane <- [:a, :b],
        do: script(g, fn -> Process.sleep(:rand.uniform(20)) && Enum.random(faults) end, lane)

    killer =
      spawn_link(fn ->
        Stream.repeatedly(fn ->
          Process.sleep(40)
          with [_ | _] = pids <- attempts(g), do: Process.exit(Enum.random(pids), :kill)
        end)
        |> Stream.run()
      end)

    sizes = [100, 20_000, 100_000, 900_000, @mib + 1]

    # Each client looks at the budget once after its request, while others run.
    {statuses, used} =
      1..400
      |> Task.async_stream(
        fn i ->
          status = status(quiet_chat(g, body(Enum.at(sizes, rem(i, 5)))))
          {status, BodyBudget.counts(g.c.bodies).used}
        end,
        max_concurrency: 40,
        timeout: 60_000
      )
      |> Enum.map(fn {:ok, seen} -> seen end)
      |> Enum.unzip()

    Process.unlink(killer)
    Process.exit(killer, :kill)
    empty!(g)
    assert Enum.max(used) in div(box.requests, 2)..box.requests
    statuses = Enum.frequencies(statuses)
    assert Map.get(statuses, 200, 0) > 0 and Map.get(statuses, 503, 0) > 0, inspect(statuses)

    # As many as at the start.
    script(g, [@head, chunk(event("one")), :hold])
    held = for _ <- 1..8, do: held!(g, body(100))
    assert %{status: 503} = g |> announce!(100) |> answer!()
    for {sock, n} <- held, do: finish!(sock, n)
    empty!(g)
    stopped!(g)
  end

  # A request whose answer has started and waits. Its client's socket, and the upstream's
  # connection that has it.
  defp held!(g, body, lane \\ :a) do
    sock = connect!(g)
    RawClient.send!(sock, post(body, @close))
    assert_receive {^lane, {:holding, n}}, @t
    one!(sock)
    {sock, n}
  end

  defp finish!(sock, n, lane \\ :a) do
    Peer.tell(conns(lane), n, [chunk(all("two")), @last])
    assert RawClient.until_closed!(sock) =~ "[DONE]"
    :ssl.close(sock)
  end

  # ── requests ────────────────────────────────────────────────────────────

  defp connect!(g), do: RawClient.connect!(g.port, [g.ca])

  # The client asks for a close, since a small body does not end the connection. Tests of
  # who closes it use `post/2` themselves.
  defp chat!(g, body \\ nil) do
    sock = connect!(g)
    RawClient.send!(sock, post(body || body(100), @close))
    raw = RawClient.until_closed!(sock)
    :ssl.close(sock)
    raw
  end

  # For a gateway that may answer and close while the client still sends.
  defp quiet_chat(g, body) do
    sock = connect!(g)
    _ = :ssl.send(sock, post(body, @close))
    raw = RawClient.until_closed!(sock)
    :ssl.close(sock)
    raw
  end

  defp status(raw) do
    case RawClient.parse(raw) do
      {:ok, %{status: status}} -> status
      :more -> :cut
    end
  end

  # What the receipt of this answer says.
  defp outcome!(g, raw) do
    assert [_, id] = Regex.run(~r/\r\nx-telelem-rid: ([A-Za-z0-9_-]+)\r\n/i, raw)
    sock = connect!(g)
    auth = [{"authorization", "Bearer " <> @token}]
    RawClient.send!(sock, RawClient.request("GET", "/v1/receipts/" <> id, auth))
    assert %{status: 200, body: body} = answer!(sock)
    assert %{"completeness" => "complete", "observed_outcome" => outcome} = JSON.decode!(body)
    outcome
  end

  # The head of a request, and nothing of its body.
  defp announce!(g, bytes) do
    sock = connect!(g)
    RawClient.send!(sock, request([{"content-length", "#{bytes}"}]))
    sock
  end

  defp answer!(sock), do: sock |> RawClient.until_closed!() |> parsed()

  defp request(headers) do
    auth = {"authorization", "Bearer " <> @token}
    RawClient.request("POST", "/v1/chat/completions", [auth | headers])
  end

  defp post(body, extra \\ []),
    do: RawClient.post("/v1/chat/completions", "Bearer " <> @token, body, extra)

  # What the client got, once it has the text "one".
  defp one!(sock, acc \\ "") do
    if acc =~ "one" do
      acc
    else
      assert {:ok, data} = :ssl.recv(sock, 0, @t)
      one!(sock, acc <> data)
    end
  end

  # Unique, and not all the same byte: a part that is lost or moved would show.
  defp body(bytes) do
    start = "marker-#{System.unique_integer([:positive])}-"
    line = for i <- 1..1_024, into: "", do: <<rem(i * 7, 251)>>
    rest = bytes - byte_size(start)
    start <> binary_part(:binary.copy(line, div(rest, 1_024) + 1), 0, rest)
  end

  defp parsed(raw) do
    assert {:ok, response} = RawClient.parse(raw)
    response
  end

  # ── the gateway's processes ─────────────────────────────────────────────

  # The body bytes of large bodies. A refusal must not take anything else either.
  defp taken(g) do
    counts = BodyBudget.counts(g.c.bodies)
    if counts.shares == 0, do: assert(counts == %{used: 0, large: 0, shares: 0})
    counts.large
  end

  defp empty!(g) do
    until!(fn -> BodyBudget.counts(g.c.bodies) == %{used: 0, large: 0, shares: 0} end)
    assert %{monitors: m} = :sys.get_state(g.c.bodies)
    assert m == %{}
  end

  defp holders(g) do
    {:monitors, ms} = Process.info(g.c.bodies, :monitors)
    for {:process, pid} <- ms, do: pid
  end

  defp attempts(g) do
    for {_, guard, _, _} <- DynamicSupervisor.which_children(g.c.tree.guards),
        is_pid(guard),
        {:links, links} <- [Process.info(guard, :links)],
        pid <- links,
        is_pid(pid) and pid != g.c.tree.guards,
        do: pid
  end

  defp process!(g, :attempt) do
    assert [pid] = attempts(g)
    pid
  end

  # The one holder that is a connection's process and no `ssl` process or attempt.
  defp process!(g, :connection) do
    assert [pid] =
             Enum.filter(
               holders(g),
               &(:proc_lib.translate_initial_call(&1) == {Bandit.HTTP1.Handler, :init, 1} or
                   :proc_lib.translate_initial_call(&1) == {Bandit.DelegatingHandler, :init, 1})
             )

    pid
  end

  defp kept!(g) do
    holder = Telelem.Wire.Holder.current(g.c.holder)
    until!(fn -> Telelem.Wire.Holder.counts(holder).idle == 1 end)
  end

  defp pend(port) do
    case :inet.getstat(port, [:send_pend]) do
      {:ok, [send_pend: n]} -> n
      _ -> 0
    end
  catch
    _, _ -> 0
  end

  # What this VM has read from a port's socket, or given it to send.
  defp octets(port, which) do
    {:ok, [{^which, n}]} = :inet.getstat(port, [which])
    n
  end

  # What the kernel has received and acknowledged, read or not: `tcpi_bytes_received` of its
  # `struct tcp_info`.
  defp received(port) do
    {:ok, [{:raw, 6, 11, <<_::binary-size(128), n::native-64>>}]} =
      :inet.getopts(port, [{:raw, 6, 11, 136}])

    n
  end

  # Traces what every new process, so each attempt too, is told when it looks at its send queue.
  defp looks! do
    session = :trace.session_create(:looks, self(), [])
    on_exit(fn -> :trace.session_destroy(session) end)
    returns = [{:_, [], [{:return_trace}]}]
    1 = :trace.function(session, {:ssl, :getstat, 2}, returns, [:global])
    _ = :trace.process(session, :new_processes, true, [:call])
    session
  end

  # How many processes found a part of their request still queued.
  defp queued(session) do
    ref = :trace.delivered(session, :all)
    assert_receive {:trace_delivered, :all, ^ref}, @t
    {:messages, ms} = Process.info(self(), :messages)

    for({:trace, pid, :return_from, _, {:ok, [send_pend: n]}} when n > 0 <- ms, do: pid)
    |> Enum.uniq()
    |> length()
  end

  # ── what the upstreams saw ──────────────────────────────────────────────

  defp once! do
    bodies = for {body, _lane} <- arrivals(), do: body
    assert bodies != []
    assert length(bodies) == length(Enum.uniq(bodies))
  end

  # Leaves the messages, so that a later call sees everything again.
  defp arrivals do
    {:messages, ms} = Process.info(self(), :messages)
    for {lane, {:request, _, _, body}} <- ms, do: {body, lane}
  end

  defp conns(lane \\ :a) do
    {:messages, ms} = Process.info(self(), :messages)
    for {^lane, {:conn, n, pid}} <- ms, into: %{}, do: {n, pid}
  end

  # ── gateway ─────────────────────────────────────────────────────────────

  # What both lanes, or one, do with their next requests.
  defp script(g, steps), do: for(lane <- [:a, :b], do: script(g, steps, lane))
  defp script(g, steps, lane), do: true = :ets.insert(g.does, {lane, steps})

  # A script can be a function that gives the steps for one request.
  defp does(table, lane) do
    steps = :ets.lookup_element(table, lane, 2)
    if is_function(steps), do: steps.(), else: steps
  end

  defp whole, do: [@head, chunk(all("answer")), @last]

  # Options: `deadline_ms`, `body_ms`, `box` (its limits), `limit` (body bytes of all large
  # bodies together, in place of the box's), `new` (the one deployment whose
  # target does not allow reuse), and for a lane `:refusing`, `:deaf`, `{:reads_all, bytes}` or `{:answers_unread, bytes}`.
  defp gateway!(%{tmp_dir: dir}, opts \\ []) do
    dir = Path.join(dir, "#{System.unique_integer([:positive])}")
    pki = pki()
    does = :ets.new(:does, [:public])
    for lane <- [:a, :b], do: :ets.insert(does, {lane, whole()})

    ports =
      for lane <- [:a, :b], into: %{} do
        port =
          case opts[lane] do
            nil ->
              Peer.start(pki, fn _ -> does(does, lane) end, &{lane, &1}).port

            :refusing ->
              refusing_port()

            unread ->
              unread_port(pki, unread)
          end

        {"#{lane}", port}
      end

    sb = Path.join(dir, "sbx")
    store_dir = Path.join(sb, "store")
    fx = Path.join(dir, "fx")
    for d <- [fx, store_dir], do: File.mkdir_p!(d)
    File.chmod!(store_dir, 0o700)

    rev =
      Revision.new!(
        route_id: @route,
        rev: 1,
        deployments: ["a", "b"],
        preferred: "a",
        fallback_on_refusal: true,
        deadline_ms: opts[:deadline_ms] || @long,
        max_attempts: 2
      )

    :ok = FileStore.provision(store_dir, @tenant, rev)

    {:ok, store} =
      FileStore.start(
        name: :"telelem_large_bodies_#{System.unique_integer([:positive])}",
        dir: store_dir,
        tenant_id: @tenant,
        route_id: @route
      )

    on_exit(fn -> if Process.alive?(store), do: FileStore.stop(store) end)
    ca_pem = :public_key.pem_encode([{:Certificate, pki.ca, :not_encrypted}])

    targets =
      for {lane, port} <- ports,
          into: %{},
          do: {lane, %{"host" => "127.0.0.1", "port" => port, "ca_pem" => ca_pem}}

    doc = %{
      "version" => 2,
      "tenant_id" => @tenant,
      "mode" => "sandbox",
      "fixture_targets" => targets,
      "sandbox_store_root" => store_dir,
      "sandbox_signer_ref" => "sandbox:local-fixture"
    }

    {:ok, bindings} = Bootstrap.from_map(doc, fixture_root: fx, sandbox_root: sb)

    bindings =
      if new = opts[:new],
        do: put_in(bindings.fixture_targets[new].connections, :new),
        else: bindings

    auth = {:bearer_sha256, :crypto.hash(:sha256, @token)}
    spec = %{store: store, tenant: @tenant, route: @route, bindings: bindings, auth: auth}
    limits = opts[:box] || Box.limits()
    # `:limit` is the body bytes of all large bodies together.
    limits = if limit = opts[:limit], do: %{limits | large: limit}, else: limits
    {:ok, c} = C.start(Map.put(spec, :limits, limits))
    on_exit(fn -> C.stop(c) end)
    # `Holder.start_link/1` accepts no longer time than its own.
    holder = Telelem.Wire.Holder.current(c.holder)

    %{limits: %{idle_ms: @idle_ms}} =
      :sys.replace_state(holder, &put_in(&1.limits.idle_ms, @idle_ms))

    c = if ms = opts[:body_ms], do: put_in(c.http.primary.ingress.body_ms, ms), else: c
    %{c: c, ca: pki.ca, does: does, port: listen!(pki, c.http)}
  end

  # The gateway's own policy. `Telelem.Serve.Listener` is not used: its fence would halt
  # this VM with a failed test.
  defp listen!(pki, http) do
    options =
      ListenerSpec.options(512)
      |> Keyword.update!(:thousand_island_options, fn policy ->
        Keyword.put(policy, :transport_options, Keyword.take(pki.server, [:cert, :key]))
      end)
      |> Keyword.merge(plug: {&HTTP.call/2, http}, ip: {127, 0, 0, 1}, port: 0)

    {:ok, {_, port}} =
      %{id: :listener, start: {Bandit, :start_link, [options]}, restart: :temporary}
      |> start_supervised!()
      |> ThousandIsland.listener_info()

    port
  end

  defp stopped!(g) do
    refute C.lost?(g.c)
    :ok = stop_supervised(:listener)
    assert C.stop(g.c) == :ok
  end

  # Bound and never listening: the kernel refuses every connect. The on_exit closure keeps
  # the socket referenced.
  defp refusing_port do
    {:ok, s} = :socket.open(:inet, :stream, :tcp)
    :ok = :socket.bind(s, %{family: :inet, addr: {127, 0, 0, 1}, port: 0})
    {:ok, %{port: port}} = :socket.sockname(s)
    on_exit(fn -> :socket.close(s) end)
    port
  end

  # Completes each handshake and reads nothing after it; sends `bytes` all the same.
  defp unread_port(pki, does) do
    test = self()
    opts = [ip: {127, 0, 0, 1}, mode: :binary, active: false, log_level: :none]

    # TCP_MAXSEG: segments as on an ordinary network. With those of loopback, the gateway's
    # kernel takes a body of 1 MiB at once.
    size =
      if match?({:reads_all, _}, does),
        do: {:raw, 6, 2, <<1460::native-32>>},
        else: {:recbuf, 4096}

    {:ok, l} = :ssl.listen(0, [size | opts] ++ Keyword.take(pki.server, [:cert, :key]))
    {:ok, {_, port}} = :ssl.sockname(l)
    pid = spawn(fn -> unread(l, test, does) end)

    on_exit(fn ->
      :ssl.close(l)
      Process.exit(pid, :kill)
    end)

    port
  end

  # Reads all of each request, then answers and closes in one burst.
  defp unread(l, test, {:reads_all, bytes} = does) do
    with {:ok, t} <- :ssl.transport_accept(l), {:ok, s} <- :ssl.handshake(t, 5_000) do
      body = request_body(s, "")
      :ok = :ssl.send(s, bytes)
      :ssl.close(s)
      send(test, {:had, body})
      unread(l, test, does)
    end
  end

  # Its TCP has the whole request, of more than `size` bytes, before it answers. It reads that
  # only `ms` after the answer: until then its kernel keeps the last 128 KiB, and the rest is
  # held back from its TLS process. The kernel would not keep all of it: what a socket may ask
  # for is capped (`net.core.rmem_max`), at 208 KiB, 1 MiB or 4 MiB on common hosts.
  defp unread(l, test, {:reads_later, bytes, size, ms}) do
    {:ok, t} = :ssl.transport_accept(l)
    {:ok, s} = :ssl.handshake(t, 5_000)
    {:sslsocket, port, tls, _} = List.to_tuple(for i <- 0..3, do: elem(s, i))
    true = :erlang.suspend_process(tls)
    :ok = :inet.setopts(port, active: false, recbuf: 212_992)
    tail = div(@mib, 8)
    {:ok, held} = :gen_tcp.recv(port, size - tail - octets(port, :recv_oct), @t)
    # The gateway's end of this connection, in the same VM.
    {:ok, peer} = :inet.peername(port)
    [near] = for p <- Port.list(), :inet.sockname(p) == {:ok, peer}, do: p

    # Until everything has come: the answer must not be early.
    until!(fn ->
      sent = octets(near, :send_oct)
      sent > size and pend(near) == 0 and received(port) == sent
    end)

    unread = received(port) - octets(port, :recv_oct)
    :ok = :ssl.send(s, bytes)
    Process.sleep(ms)
    # As if the port had sent it, and before what it sends from here on.
    send(tls, {:tcp, port, held})
    :ok = :inet.setopts(port, active: true)
    true = :erlang.resume_process(tls)
    send(test, {:read_later, unread, all_of(s, [])})
  end

  # Reads nothing, answers, and then resets the connection or ends its sending.
  defp unread(l, test, {how, bytes, {before, ms}} = does) when how in [:resets, :ends] do
    with {:ok, t} <- :ssl.transport_accept(l), {:ok, s} <- :ssl.handshake(t, 5_000) do
      true = s |> elem(2) |> :erlang.suspend_process()
      :ok = s |> elem(1) |> :inet.setopts(active: false, linger: {true, 0})
      send(test, :unread_connection)
      Process.sleep(before)
      :ok = :ssl.send(s, bytes)
      if ms > 0, do: Process.sleep(ms)
      port = elem(s, 1)

      if how == :resets,
        do: true = Process.exit(port, :kill),
        else: :ok = :gen_tcp.shutdown(port, :write)

      unread(l, test, does)
    end
  end

  defp unread(l, test, does) do
    with {:ok, t} <- :ssl.transport_accept(l), {:ok, s} <- :ssl.handshake(t, 5_000) do
      # Its TLS process would read ahead.
      true = s |> elem(2) |> :erlang.suspend_process()
      :ok = s |> elem(1) |> :inet.setopts(active: false)
      send(test, :unread_connection)
      with {:answers_unread, bytes} <- does, do: :ok = :ssl.send(s, bytes)
      unread(l, test, does)
    end
  end

  defp request_body(s, got) do
    with [head, body] <- String.split(got, "\r\n\r\n", parts: 2),
         [_, length] = Regex.run(~r/content-length: (\d+)/i, head),
         true <- byte_size(body) >= String.to_integer(length) do
      body
    else
      _ ->
        {:ok, data} = :ssl.recv(s, 0, 5_000)
        request_body(s, got <> data)
    end
  end

  defp all_of(s, acc) do
    case :ssl.recv(s, 0, 5_000) do
      {:ok, data} -> all_of(s, [acc | data])
      _ -> IO.iodata_to_binary(acc)
    end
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

  # ── bytes and time ──────────────────────────────────────────────────────

  defp all(text), do: event(text) <> sse(%{}, "stop") <> "data: [DONE]\n\n"
  defp chunk(b), do: Integer.to_string(byte_size(b), 16) <> "\r\n" <> b <> "\r\n"
  defp event(text), do: sse(%{"content" => text}, nil)

  defp sse(delta, finish) do
    choice = %{"index" => 0, "delta" => delta, "finish_reason" => finish}
    "data: " <> JSON.encode!(%{"choices" => [choice]}) <> "\n\n"
  end

  # Longer than a peer that ignores the close can hold our processes.
  defp until!(fun, tries \\ 1_000) do
    cond do
      fun.() -> :ok
      tries == 0 -> flunk("it did not happen within 20 s")
      true -> Process.sleep(20) && until!(fun, tries - 1)
    end
  end
end
