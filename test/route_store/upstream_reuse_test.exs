for f <- ~w(store_lock boot_check foreground),
    do: Code.require_file("../../scripts/route-store/#{f}.ex", __DIR__)

defmodule RouteStore.UpstreamReuseTest do
  @moduledoc """
  Kept upstream connections in the shipped `RouteStore.Foreground.Composition`, end to end
  over real TLS on loopback:

      raw TLS client --> Bandit with the `ListenerSpec` policy --> the composition's own
      HTTP options --> guarded attempt --> scripted TLS upstreams "a" (preferred) and "b"

  The upstreams are `Telelem.Test.Wire.Peer`. What they report is the evidence: which
  connection carried which request, which one ended, and that "b" got nothing at all. The
  client opens a new connection for each request, so that a shared upstream connection is
  not a shared client connection. The receipt is read over the same listener.

  A dead kept connection must never be taken for a refusal, and no request may be sent
  twice because of one. So every failure here has fallback switched on and a "b" that would
  answer. The second send after a 429 or 503 is in `refusal_retry_test.exs`.

  For the same reason, each way to fail before a response starts, on a new connection too,
  is checked for `x-should-retry: false`: there if the request may have been sent, else not.

  Not covered: the fixed limits and the ownership steps (`wire_holder_test.exs`), many
  clients at once (`fault_node_test.exs`, `request_limits_test.exs`) and the entry's bind
  step.

      scripts/mix test test/route_store/upstream_reuse_test.exs --seed 0
  """
  use ExUnit.Case, async: false

  alias RouteStore.Foreground.Composition, as: C
  alias Telelem.Admission.Authority
  alias Telelem.Instance
  alias Telelem.Ops.FileStore
  alias Telelem.Route.Revision
  alias Telelem.Sandbox.Bootstrap
  alias Telelem.Serve.{HTTP, ListenerSpec}
  alias Telelem.Test.Serve.RawClient
  alias Telelem.Test.Wire.Peer
  alias Telelem.Wire.Holder

  @moduletag :tmp_dir
  # A killed holder and a killed authority are reported by their supervisors.
  @moduletag :capture_log
  @t 10_000
  @tenant "local"
  @route "chat"
  @token "synthetic-rehearsal-token-0001"
  @done "data: [DONE]\n\n"
  @head "HTTP/1.1 200 OK\r\ncontent-type: text/event-stream\r\ntransfer-encoding: chunked\r\n\r\n"
  @timeout "HTTP/1.1 408 Request Timeout\r\nconnection: close\r\ncontent-length: 0\r\n\r\n"
  @last "0\r\n\r\n"
  @san {:Extension, {2, 5, 29, 17}, false, [dNSName: ~c"localhost", iPAddress: <<127, 0, 0, 1>>]}
  @done_events [
    {"ingress", 0, nil, "none", "none"},
    {"dispatch", 1, "a", "none", "possible"},
    {"commit", 1, "a", "none", "possible"},
    {"terminal", 0, nil, "done", "possible"}
  ]
  @failed_events [
    {"ingress", 0, nil, "none", "none"},
    {"dispatch", 1, "a", "none", "possible"},
    {"terminal", 0, nil, "failed", "possible"}
  ]
  @backup_events [
    {"ingress", 0, nil, "none", "none"},
    {"connect_refused", 1, "a", "none", "none"},
    {"dispatch", 2, "b", "none", "possible"},
    {"commit", 2, "b", "none", "possible"},
    {"terminal", 0, nil, "done", "possible"}
  ]

  # ── reuse ───────────────────────────────────────────────────────────────

  test "requests of different clients share one upstream connection; each has its own answer and the usual receipt",
       ctx do
    g = gateway!(ctx, a: fn {_, k} -> ok("answer #{k}") end)

    ids =
      for k <- 1..5 do
        id = served!(g, "body #{k}", "answer #{k}")
        body = "body #{k}"
        assert_received {:a, {:request, 1, ^k, ^body}}
        # The first one's receipt, on a new connection, is the same as the others'.
        assert receipt!(g, id) == {"done", @done_events}
        kept!(g, 1)
        id
      end

    assert length(Enum.uniq(ids)) == 5
    assert conns(:a) == 1
    untouched!(:b)
    stopped!(g)
    assert_receive {:a, {:closed, 1}}, @t
  end

  test "the backup's connection is kept too; each request needs its own refusal of the primary",
       ctx do
    g = gateway!(ctx, a: :refusing, b: fn {_, k} -> ok("backup #{k}") end)

    for k <- 1..3 do
      id = served!(g, "x", "backup #{k}")
      assert receipt!(g, id) == {"done", @backup_events}
      assert_received {:b, {:request, 1, ^k, _}}
      kept!(g, 1)
    end

    assert conns(:b) == 1
    stopped!(g)
  end

  # ── targets without reuse ───────────────────────────────────────────────

  # The sandbox bootstrap marks its targets for reuse. `new:` takes that mark away, which
  # is what a target made in any other way has.
  test "a target that does not allow reuse: a new connection for every request, none kept", ctx do
    g = gateway!(ctx, a: fn {n, k} -> ok("#{n}, #{k}") end, new: [:a])

    ids =
      for n <- 1..2 do
        id = served!(g, "body #{n}", "#{n}, 1")
        none_kept!(g)
        id
      end

    for id <- ids, do: assert(receipt!(g, id) == {"done", @done_events})
    for n <- 1..2, do: assert_receive({:a, {:closed, ^n}}, @t)
    assert requests(:a) == [{1, 1, "body 1"}, {2, 1, "body 2"}]
    assert conns(:a) == 2
    untouched!(:b)
    stopped!(g)
  end

  # The same bytes as in the "KNOWN LIMIT" tests below, sent on the first connection while
  # the second request waits for its answer.
  for {name, stray} <- [
        {"the start of a stream", :start},
        {"a whole stream", :answer},
        {"an error answer", @timeout}
      ] do
    @stray stray
    test "without reuse, bytes of another request reach nobody: #{name}", ctx do
      # A frozen upstream does not close its side, so it can go on sending.
      script = fn {n, _} -> if n == 1, do: ok("from 1") ++ [:freeze], else: [:hold] end
      g = gateway!(ctx, a: script, new: [:a])
      served!(g, "one", "from 1")
      ask = Task.async(fn -> chat(g, "two") end)
      assert_receive {:a, {:holding, 2}}, @t
      conns = peers()
      Peer.tell(conns, 1, [bytes(@stray)])
      Peer.tell(conns, 2, ok("from 2"))
      id = whole!(Task.await(ask, @t), "from 2")
      assert receipt!(g, id) == {"done", @done_events}
      assert requests(:a) == [{1, 1, "one"}, {2, 1, "two"}]
      none_kept!(g)
      Process.exit(conns[1], :kill)
      untouched!(:b)
      stopped!(g)
    end
  end

  for {name, new, a_conns, b_conns} <- [
        {"a kept primary with a backup that is not", :b, 1, 2},
        {"a primary that is not kept with a kept backup", :a, 2, 1}
      ] do
    @new new
    @want {a_conns, b_conns}
    test "each target decides for itself: #{name}", ctx do
      g = gateway!(ctx, new: [@new])
      {a_conns, b_conns} = @want

      for body <- ["one", "two"] do
        id = served!(g, body, "from a")
        if @new == :a, do: none_kept!(g), else: kept!(g, 1)
        assert receipt!(g, id) == {"done", @done_events}
      end

      assert conns_of(requests(:a)) == [1, a_conns]
      untouched!(:b)

      # Now "a" refuses, and its kept connection, if any, is gone.
      Peer.stop(g.a)
      if @new == :b, do: Peer.tell(peers(), 1, [:close])
      kept!(g, 0)

      for body <- ["three", "four"] do
        id = served!(g, body, "from b")
        if @new == :b, do: none_kept!(g), else: kept!(g, 1)
        assert receipt!(g, id) == {"done", @backup_events}
      end

      assert conns_of(requests(:b)) == [1, b_conns]
      assert {conns(:a), conns(:b)} == @want
      stopped!(g)
    end
  end

  # ── dead before the permission ──────────────────────────────────────────

  for {name, steps} <- [
        {"closes it", [:close]},
        {"sends a 408 on it", [@timeout]},
        {"sends a whole answer nobody asked for", [:answer]}
      ] do
    @steps steps
    test "while idle, the upstream #{name}: the next request goes to it on a new connection",
         ctx do
      g = gateway!(ctx, a: fn {n, _} -> ok("from #{n}") end)
      served!(g, "one", "from 1")
      kept!(g, 1)
      Peer.tell(peers(), 1, Enum.map(@steps, &bytes/1))
      kept!(g, 0)
      id = served!(g, "two", "from 2")
      assert receipt!(g, id) == {"done", @done_events}
      assert requests(:a) == [{1, 1, "one"}, {2, 1, "two"}]
      untouched!(:b)
      stopped!(g)
    end
  end

  for listening? <- [true, false], noticed? <- [true, false] do
    @listening listening?
    @noticed noticed?
    says = if listening?, do: "still listens: served by it", else: "is gone: the backup, once"
    how = if noticed?, do: "seen while idle", else: "seen only when it is taken"

    test "a kept connection dead before the permission, #{how}; the upstream #{says}", ctx do
      g = gateway!(ctx, a: fn {n, _} -> ok("from #{n}") end)
      served!(g, "one", "from 1")
      kept!(g, 1)
      unless @listening, do: Peer.stop(g.a)

      ask = Task.async(fn -> receive(do: (:go -> chat(g, "two"))) end)

      if @noticed do
        Peer.tell(peers(), 1, [:close])
        kept!(g, 0)
        send(ask.pid, :go)
      else
        # The holder has the request's question first, and the close behind it.
        holder = Holder.current(g.c.holder)
        :ok = :sys.suspend(holder)
        send(ask.pid, :go)
        await_mail!(holder, &match?({:"$gen_call", _, {:take, _, _, _}}, &1))
        Peer.tell(peers(), 1, [:close])
        await_mail!(holder, &match?({:ssl_closed, _}, &1))
        :ok = :sys.resume(holder)
      end

      raw = Task.await(ask, @t)

      if @listening do
        id = whole!(raw, "from 2")
        assert receipt!(g, id) == {"done", @done_events}
        assert requests(:a) == [{1, 1, "one"}, {2, 1, "two"}]
        untouched!(:b)
      else
        # The proof is the new connection's refusal, and the receipt says so.
        id = whole!(raw, "from b")
        assert receipt!(g, id) == {"done", @backup_events}
        assert requests(:a) == [{1, 1, "one"}]
        assert requests(:b) == [{1, 1, "two"}]
      end

      stopped!(g)
    end
  end

  # ── failure after the permission ────────────────────────────────────────

  for {name, step} <- [
        {"a close", :close},
        {"a 408", @timeout},
        {"a whole answer nobody asked for", :answer}
      ] do
    @step step
    test "after the permission, before the request, #{name}: 502, sent nowhere, no backup, exposure possible",
         ctx do
      g = gateway!(ctx, a: fn {n, _} -> ok("from #{n}") end)
      served!(g, "one", "from 1")
      kept!(g, 1)
      assert requests(:a) == [{1, 1, "one"}]
      {ask, owner, coordinator} = at_permission!(g, "two")
      Peer.tell(peers(), 1, [bytes(@step)])
      await_mail!(owner, &(is_tuple(&1) and elem(&1, 0) in [:ssl, :ssl_closed]))
      :ok = :sys.resume(coordinator)
      id = refused!(Task.await(ask, @t))
      assert receipt!(g, id) == {"failed", @failed_events}
      assert_receive {:a, {:closed, 1}}, @t
      assert requests(:a) == []
      assert conns(:a) == 1
      untouched!(:b)
      stopped!(g)
    end
  end

  # A known limit and not a wish: contract §2, "Bytes that nobody asked for". If one of
  # these fails because less gets through, change the contract with it.
  for {name, stray, ending} <- [
        {"the start of a stream: the client gets its text, then a cut", :start, :cut},
        {"a whole stream: the client gets it as a success", :answer, :whole},
        {"an error answer: the client gets that error", @timeout, :error}
      ] do
    @stray stray
    @ending ending
    test "KNOWN LIMIT, bytes of another request after the last look and before the request, #{name}",
         ctx do
      # The upstream answers the second request with a close, or not at all.
      late = if @ending == :cut, do: [:close], else: []
      g = gateway!(ctx, a: fn {n, k} -> if {n, k} == {1, 2}, do: late, else: ok("from #{n}") end)
      served!(g, "one", "from 1")
      kept!(g, 1)
      assert requests(:a) == [{1, 1, "one"}]

      # `ssl` sends through a process of its own, which the last look does not ask.
      %{idle: [%{lease: lease}]} = g.c.holder |> Holder.current() |> :sys.get_state()
      sender = lease.conn |> Mint.HTTP.get_socket() |> elem(3)
      true = :erlang.suspend_process(sender)
      ask = Task.async(fn -> chat(g, "two") end)
      sending? = &match?({:"$gen_call", _, {:application_data, _}}, &1)
      {_, {owner, _}, _} = await_mail!(sender, sending?)

      # The look is over and no byte has left.
      Peer.tell(peers(), 1, [bytes(@stray)])
      await_mail!(owner, &match?({:ssl, _, _}, &1))
      assert requests(:a) == []
      true = :erlang.resume_process(sender)
      raw = Task.await(ask, @t)

      case @ending do
        :cut ->
          assert raw =~ "of another request"
          assert {"incomplete", events} = receipt!(g, cut!(raw))
          assert {"commit", 1, "a", "none", "possible"} in events

        :whole ->
          assert receipt!(g, whole!(raw, "smuggled")) == {"done", @done_events}

        :error ->
          assert {:ok, %{status: 502} = response} = RawClient.parse(raw)
          assert %{"error" => %{"upstream_status" => 408}} = JSON.decode!(response.body)
          assert no_retry(response) == ["false"]
          assert receipt!(g, id!(response)) == {"failed", @failed_events}
      end

      assert_receive {:a, {:request, 1, 2, "two"}}, @t
      assert conns(:a) == 1
      untouched!(:b)
      stopped!(g)
    end
  end

  for {name, steps, ending} <- [
        {"before any answer", [:close], :refused},
        {"with a bare FIN", [:cut], :refused},
        {"inside the status line", ["HTTP/1.1 20", :close], :refused},
        {"after the headers", [@head, :close], :refused},
        {"inside the first event", [@head, :partial, :close], :refused},
        {"after an event", [@head, :event, :close], :cut},
        {"before the last chunk", [@head, :all, :close], :cut}
      ] do
    @steps steps
    @ending ending
    test "a kept connection that closes after the request, #{name}: sent once, no retry, no backup",
         ctx do
      steps = Enum.map(@steps, &bytes/1)
      g = gateway!(ctx, a: fn {n, k} -> if {n, k} == {1, 2}, do: steps, else: ok("from #{n}") end)
      served!(g, "one", "from 1")
      kept!(g, 1)
      raw = chat(g, "two")

      if @ending == :refused do
        assert receipt!(g, refused!(raw)) == {"failed", @failed_events}
      else
        id = cut!(raw)
        [_ | first] = Enum.reverse(@done_events)
        events = Enum.reverse(first) ++ [{"terminal", 0, nil, "incomplete", "possible"}]
        assert receipt!(g, id) == {"incomplete", events}
      end

      assert requests(:a) == [{1, 1, "one"}, {1, 2, "two"}]
      assert conns(:a) == 1
      kept!(g, 0)
      # The next one is not affected.
      served!(g, "three", "from 2")
      assert requests(:a) == [{2, 1, "three"}]
      untouched!(:b)
      stopped!(g)
    end
  end

  test "authority loss during a request on a kept connection: cut, the connection closed, no backup; the next is served",
       ctx do
    script = fn {n, k} ->
      if {n, k} == {1, 2}, do: [@head, bytes(:event), :hold], else: ok("from #{n}")
    end

    g = gateway!(ctx, a: script)
    served!(g, "one", "from 1")
    kept!(g, 1)
    ask = Task.async(fn -> chat(g, "two") end)
    assert_receive {:a, {:holding, 1}}, @t
    inst = g.c.http.primary.authority
    :ok = Instance.subscribe(inst)
    Process.exit(Instance.authority(inst), :kill)
    assert_receive {:telelem_admission, _, {:authority_up, _, 2}}, @t
    raw = Task.await(ask, @t)
    # The loss can come before the first event was passed on.
    if String.starts_with?(raw, "HTTP/1.1 502"), do: refused!(raw), else: cut!(raw)
    assert_receive {:a, {:closed, 1}}, @t
    kept!(g, 0)
    served!(g, "three", "from 2")
    assert requests(:a) == [{1, 1, "one"}, {1, 2, "two"}, {2, 1, "three"}]
    untouched!(:b)
    stopped!(g)
  end

  # ── x-should-retry: false ───────────────────────────────────────────────

  @error "content-length: 2\r\n\r\n{}"

  for {name, steps, status} <- [
        {"a 500", ["HTTP/1.1 500 Oops\r\n" <> @error], 502},
        {"a 503 that says not to retry",
         ["HTTP/1.1 503 Busy\r\nretry-after: 1\r\nx-should-retry: false\r\n" <> @error], 502},
        {"a 401", ["HTTP/1.1 401 No\r\n" <> @error], 502},
        {"a 200 that is no stream", ["HTTP/1.1 200 OK\r\n" <> @error], 502},
        {"a close and no answer", [:close], 502},
        {"a 429 that breaks off", ["HTTP/1.1 429 Slow\r\ncontent-length: 9\r\n\r\n{", :close],
         502},
        {"silence until the deadline", [], :timeout}
      ] do
    @steps steps
    @status status
    test "may have been sent, #{name}: the client is told not to retry", ctx do
      g = gateway!(ctx, [a: fn _ -> @steps end], if(@status == :timeout, do: 1_500, else: 30_000))
      raw = chat(g, "one")
      statuses = if @status == :timeout, do: [502, 504], else: [@status]
      assert {:ok, %{status: status} = response} = RawClient.parse(raw)
      assert status in statuses
      assert no_retry(response) == ["false"]
      assert receipt!(g, id!(response)) == {"failed", @failed_events}
      assert requests(:a) == [{1, 1, "one"}]
      untouched!(:b)
      stopped!(g)
    end
  end

  @limited "HTTP/1.1 429 Slow\r\nretry-after: 1\r\n" <> @error

  test "an upstream's 429 stays retryable, with its Retry-After, if the backup was not sent the request",
       ctx do
    g = gateway!(ctx, a: fn _ -> [@limited] end, b: :refusing)
    assert {:ok, %{status: 429} = response} = RawClient.parse(chat(g, "one"))
    assert {no_retry(response), RawClient.values(response, "retry-after")} == {[], ["1"]}
    assert {"failed", events} = receipt!(g, id!(response))

    assert for(e <- events, do: elem(e, 0)) ==
             ~w(ingress dispatch upstream_refused connect_refused terminal)

    assert requests(:a) == [{1, 1, "one"}]
    stopped!(g)
  end

  # Here the backup runs because nothing was sent to the primary. So its answer is about the
  # only request that was sent.
  test "the backup's 429 stays retryable, its 500 does not", ctx do
    failed = "HTTP/1.1 500 Oops\r\n" <> @error
    script = fn {n, _} -> if n == 1, do: [@limited], else: [failed] end
    g = gateway!(ctx, a: :refusing, b: script)

    for {n, status, want} <- [{1, 429, []}, {2, 502, ["false"]}] do
      assert {:ok, %{status: ^status} = response} = RawClient.parse(chat(g, "one"))
      assert no_retry(response) == want
      assert {"failed", events} = receipt!(g, id!(response))
      assert for(e <- events, do: elem(e, 0)) == ~w(ingress connect_refused dispatch terminal)
      assert requests(:b) == [{n, 1, "one"}]
    end

    stopped!(g)
  end

  for {name, lanes, deadline_ms} <- [
        {"both lanes refuse", [a: :refusing, b: :refusing], 30_000},
        {"the upstream's certificate is not trusted", [a: :untrusted], 30_000},
        {"the upstream's handshake never ends", [a: :mute], 1_500}
      ] do
    @lanes lanes
    @deadline_ms deadline_ms
    test "nothing was sent, #{name}: still retryable", ctx do
      g = gateway!(ctx, @lanes, @deadline_ms)
      unsent!(g, chat(g, "one"), [502, 504])
      assert requests(:a) == []
      untouched!(:b)
      stopped!(g)
    end
  end

  test "nothing was sent, a kept connection was dead and then both lanes refuse: still retryable",
       ctx do
    g = gateway!(ctx, a: fn _ -> ok("from a") end, b: :refusing)
    served!(g, "one", "from a")
    kept!(g, 1)
    Peer.stop(g.a)
    Peer.tell(peers(), 1, [:close])
    kept!(g, 0)
    unsent!(g, chat(g, "two"), [502])
    assert requests(:a) == [{1, 1, "one"}]
    stopped!(g)
  end

  test "nothing was sent, a wrong key or no free slot: still retryable by the client's own rules",
       ctx do
    g = gateway!(ctx, [])
    wrong = RawClient.post("/v1/chat/completions", "Bearer wrong", "x")
    assert {:ok, %{status: 401} = response} = RawClient.parse(ask(g, wrong))
    assert no_retry(response) == []

    authority = Instance.authority(g.c.http.primary.authority)
    for n <- 1..128, do: assert({:ok, _} = Authority.reserve(authority, {:held, n}, self(), 1))
    unsent!(g, chat(g, "one"), [503])
    untouched!(:a)
    untouched!(:b)
    stopped!(g)
  end

  for permitted? <- [false, true] do
    @permitted permitted?
    says = if permitted?, do: "after the permission: no retry", else: "before it: still retryable"

    test "authority loss #{says}", ctx do
      g = gateway!(ctx, a: fn _ -> [:hold] end)
      inst = g.c.http.primary.authority
      authority = Instance.authority(inst)
      :ok = Instance.subscribe(inst)

      ask =
        if @permitted do
          ask = Task.async(fn -> chat(g, "one") end)
          assert_receive {:a, {:holding, 1}}, @t
          ask
        else
          # With the coordinator active and the attempt's reservation unanswered.
          :ok = :sys.suspend(authority)
          ask = Task.async(fn -> chat(g, "one") end)
          await_mail!(authority, &match?({:"$gen_call", _, {:reserve, _, _, _}}, &1))
          ask
        end

      Process.exit(authority, :kill)
      raw = Task.await(ask, @t)
      assert_receive {:telelem_admission, _, {:authority_up, _, 2}}, @t

      if @permitted do
        refused!(raw)
        assert requests(:a) == [{1, 1, "one"}]
      else
        unsent!(g, raw, [502])
        untouched!(:a)
      end

      untouched!(:b)
      stopped!(g)
    end
  end

  # ── the holder's own life ───────────────────────────────────────────────

  test "the holder dies during a request: it completes and its connection closes; the next holder keeps the next one",
       ctx do
    script = fn {n, k} -> if {n, k} == {1, 2}, do: [@head, :hold], else: ok("from #{n}") end
    g = gateway!(ctx, a: script)
    served!(g, "one", "from 1")
    kept!(g, 1)
    ask = Task.async(fn -> chat(g, "two") end)
    assert_receive {:a, {:holding, 1}}, @t
    old = kill_holder!(g)
    Peer.tell(peers(), 1, [bytes(:all) <> @last])
    whole!(Task.await(ask, @t), "x")
    assert_receive {:a, {:closed, 1}}, @t

    assert Holder.current(g.c.holder) != old
    for body <- ["three", "four"], do: {served!(g, body, "from 2"), kept!(g, 1)}
    assert requests(:a) == [{1, 1, "one"}, {1, 2, "two"}, {2, 1, "three"}, {2, 2, "four"}]
    untouched!(:b)
    stopped!(g)
  end

  test "a dead holder closes its idle connection; without any holder each request has its own; the stop is orderly",
       ctx do
    g = gateway!(ctx, a: fn {n, _} -> ok("from #{n}") end)
    served!(g, "one", "from 1")
    kept!(g, 1)
    kill_holder!(g)
    assert_receive {:a, {:closed, 1}}, @t
    # The fourth crash in a row is one too many.
    sup = g.c.holder
    ref = Process.monitor(sup)
    for _ <- 2..3, do: kill_holder!(g)
    Process.exit(Holder.current(sup), :kill)
    assert_receive {:DOWN, ^ref, :process, ^sup, _}, @t

    for n <- 2..3 do
      id = served!(g, "x", "from #{n}")
      assert receipt!(g, id) == {"done", @done_events}
      assert_receive {:a, {:closed, ^n}}, @t
    end

    assert conns(:a) == 3
    untouched!(:b)
    # Not a loss of the gateway, and no fault of its stop.
    stopped!(g)
  end

  test "a stop closes every idle connection", ctx do
    g = gateway!(ctx, a: fn _ -> [@head, :hold] end)
    asks = for n <- 1..8, do: Task.async(fn -> chat(g, "#{n}") end)
    for _ <- asks, do: assert_receive({:a, {:holding, _}}, @t)
    conns = peers()
    for n <- 1..8, do: Peer.tell(conns, n, [bytes(:all) <> @last])
    for ask <- asks, do: whole!(Task.await(ask, @t), "x")
    kept!(g, 8)
    refute_received {:a, {:closed, _}}
    stopped!(g)
    for n <- 1..8, do: assert_receive({:a, {:closed, ^n}}, @t)
  end

  # ── requests ────────────────────────────────────────────────────────────

  # Everything the client gets for one request on a connection of its own.
  defp chat(g, body) do
    close = [{"connection", "close"}]
    ask(g, RawClient.post("/v1/chat/completions", "Bearer " <> @token, body, close))
  end

  defp ask(g, request) do
    sock = RawClient.connect!(g.port, [g.ca])
    RawClient.send!(sock, request)
    raw = RawClient.until_closed!(sock)
    :ssl.close(sock)
    raw
  end

  defp served!(g, body, text), do: g |> chat(body) |> whole!(text)

  # A complete stream with exactly this text's events. Returns its request id.
  defp whole!(raw, text) do
    assert {:ok, %{status: 200, rest: ""} = response} = RawClient.parse(raw)
    assert response.body == all(text)
    id!(response)
  end

  # The plain 502, which names no refusal and no upstream status. The request may have been
  # sent.
  defp refused!(raw) do
    assert {:ok, %{status: 502, rest: ""} = response} = RawClient.parse(raw)

    assert response.body ==
             ~s({"error":{"message":"The request failed before a response started.",) <>
               ~s("type":"gateway_error","param":null,"code":"bad_gateway"}})

    assert no_retry(response) == ["false"]
    id!(response)
  end

  # An error answer to a request that was sent nowhere, by its receipt too.
  defp unsent!(g, raw, statuses) do
    assert {:ok, %{status: status, rest: ""} = response} = RawClient.parse(raw)
    assert status in statuses
    assert no_retry(response) == []
    assert {"failed", events} = receipt!(g, id!(response))
    assert List.last(events) == {"terminal", 0, nil, "failed", "none"}
  end

  defp no_retry(response), do: RawClient.values(response, "x-should-retry")

  defp id!(response) do
    assert [id] = RawClient.values(response, "x-telelem-rid")
    id
  end

  # A stream that started and has no end.
  defp cut!(raw) do
    assert String.starts_with?(raw, "HTTP/1.1 200")
    assert RawClient.parse(raw) == :more
    refute raw =~ "[DONE]"
    assert [_, id] = Regex.run(~r/\r\nx-telelem-rid: ([A-Za-z0-9_-]+)\r\n/i, raw)
    id
  end

  # {outcome, events} of a complete receipt, read by its client.
  defp receipt!(g, id) do
    headers = [{"authorization", "Bearer " <> @token}]
    raw = ask(g, RawClient.request("GET", "/v1/receipts/" <> id, headers))
    assert {:ok, %{status: 200, body: body}} = RawClient.parse(raw)
    assert %{"completeness" => "complete", "observed_outcome" => outcome} = r = JSON.decode!(body)
    keys = ~w(kind attempt deployment_id outcome exposure)
    {outcome, for(e <- r["events"], do: keys |> Enum.map(&e[&1]) |> List.to_tuple())}
  end

  # A request whose attempt holds the kept connection and has asked for its permission; the
  # coordinator is suspended with that question. As in `wire_holder_test.exs`, but the
  # processes are found in the composition.
  defp at_permission!(g, body) do
    authority = Instance.authority(g.c.http.primary.authority)
    :ok = :sys.suspend(authority)
    ask = Task.async(fn -> chat(g, body) end)
    reserve? = &match?({:"$gen_call", _, {:reserve, _, _, _}}, &1)
    {:"$gen_call", _, {:reserve, _, owner, _}} = await_mail!(authority, reserve?)
    true = :erlang.suspend_process(owner)
    :ok = :sys.resume(authority)
    await_mail!(owner, &match?({_, :ok}, &1))
    [{_, coordinator, _, _}] = DynamicSupervisor.which_children(g.c.tree.coordinators)
    :ok = :sys.suspend(coordinator)
    true = :erlang.resume_process(owner)
    await_mail!(coordinator, &match?({:"$gen_call", _, {:begin_dispatch, _, _}}, &1))
    kept!(g, 0)
    {ask, owner, coordinator}
  end

  # ── what the upstreams saw ──────────────────────────────────────────────

  # New connections of this lane since the last call.
  defp conns(lane, n \\ 0) do
    receive do
      {^lane, {:conn, _, _}} -> conns(lane, n + 1)
    after
      0 -> n
    end
  end

  # `{connection, number on it, body}` of each request since the last call.
  defp requests(lane) do
    receive do
      {^lane, {:request, n, k, body}} -> [{n, k, body} | requests(lane)]
    after
      0 -> []
    end
  end

  defp conns_of(requests), do: for({n, _, _} <- requests, do: n)

  # Not even a handshake.
  defp untouched!(lane) do
    {:messages, ms} = Process.info(self(), :messages)
    assert for({^lane, m} <- ms, do: m) == []
  end

  # The connection processes of "a"; leaves their messages for conns/1.
  defp peers do
    {:messages, ms} = Process.info(self(), :messages)
    for {:a, {:conn, n, pid}} <- ms, into: %{}, do: {n, pid}
  end

  # ── the holder ──────────────────────────────────────────────────────────

  defp kept!(g, n) do
    until!(fn ->
      holder = Holder.current(g.c.holder)
      match?(%{idle: ^n, offered: 0, lent: 0}, Holder.counts(holder))
    end)
  end

  # One look, without a wait: the idle limit would empty the holder in the end.
  defp none_kept!(g) do
    counts = g.c.holder |> Holder.current() |> Holder.counts()
    assert counts == %{idle: 0, offered: 0, lent: 0, closing: 0}
  end

  # Returns the dead one, once there is another.
  defp kill_holder!(g) do
    old = Holder.current(g.c.holder)
    ref = Process.monitor(old)
    Process.exit(old, :kill)
    assert_receive {:DOWN, ^ref, :process, ^old, :killed}, @t
    until!(fn -> Holder.current(g.c.holder) not in [nil, old] end)
    old
  end

  # ── gateway ─────────────────────────────────────────────────────────────

  # `lanes`: a `Peer` script, or see lane!/3, for "a" and "b". Both answer by default.
  # `new:` lists the lanes whose target does not allow reuse.
  defp gateway!(%{tmp_dir: dir}, lanes, deadline_ms \\ 30_000) do
    {new, lanes} = Keyword.pop(lanes, :new, [])
    pki = pki()
    lanes = Keyword.merge([a: fn _ -> ok("from a") end, b: fn _ -> ok("from b") end], lanes)
    peers = for {lane, script} <- lanes, into: %{}, do: {lane, lane!(pki, lane, script)}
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
        deadline_ms: deadline_ms,
        max_attempts: 2
      )

    :ok = FileStore.provision(store_dir, @tenant, rev)

    {:ok, store} =
      FileStore.start(
        name: :telelem_upstream_reuse_store,
        dir: store_dir,
        tenant_id: @tenant,
        route_id: @route
      )

    on_exit(fn -> if Process.alive?(store), do: FileStore.stop(store) end)
    ca_pem = :public_key.pem_encode([{:Certificate, pki.ca, :not_encrypted}])

    doc = %{
      "version" => 2,
      "tenant_id" => @tenant,
      "mode" => "sandbox",
      "fixture_targets" =>
        for({lane, %{port: port}} <- peers, into: %{}) do
          {"#{lane}", %{"host" => "127.0.0.1", "port" => port, "ca_pem" => ca_pem}}
        end,
      "sandbox_store_root" => store_dir,
      "sandbox_signer_ref" => "sandbox:local-fixture"
    }

    {:ok, bindings} = Bootstrap.from_map(doc, fixture_root: fx, sandbox_root: sb)

    bindings =
      for lane <- new, reduce: bindings do
        b -> put_in(b.fixture_targets["#{lane}"].connections, :new)
      end

    auth = {:bearer_sha256, :crypto.hash(:sha256, @token)}
    spec = %{store: store, tenant: @tenant, route: @route, bindings: bindings, auth: auth}
    {:ok, c} = C.start(Map.put(spec, :limits, Telelem.Test.Serve.Box.limits()))
    on_exit(fn -> C.stop(c) end)
    Map.merge(peers, %{c: c, ca: pki.ca, port: listen!(pki, c.http)})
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
  defp lane!(_pki, _lane, :refusing) do
    {:ok, s} = :socket.open(:inet, :stream, :tcp)
    :ok = :socket.bind(s, %{family: :inet, addr: {127, 0, 0, 1}, port: 0})
    {:ok, %{port: port}} = :socket.sockname(s)
    on_exit(fn -> :socket.close(s) end)
    %{port: port}
  end

  # Takes the connection and never says anything.
  defp lane!(_pki, _lane, :mute) do
    {:ok, l} = :gen_tcp.listen(0, ip: {127, 0, 0, 1}, active: false)
    {:ok, port} = :inet.port(l)
    %{port: port}
  end

  # Its certificate is another CA's.
  defp lane!(_pki, lane, :untrusted), do: Peer.start(pki(), fn _ -> [] end, &{lane, &1})
  defp lane!(pki, lane, script), do: Peer.start(pki, script, &{lane, &1})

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

  # ── bytes ───────────────────────────────────────────────────────────────

  defp ok(text), do: [@head, chunk(all(text)), @last]
  defp all(text), do: event(text) <> sse(%{}, "stop") <> @done

  defp bytes(:all), do: chunk(all("x"))
  defp bytes(:event), do: chunk(event("x"))
  defp bytes(:partial), do: chunk("data: {\"cho")
  defp bytes(:answer), do: Enum.join(ok("smuggled"))
  defp bytes(:start), do: @head <> chunk(event("of another request"))
  defp bytes(step), do: step

  defp chunk(b), do: Integer.to_string(byte_size(b), 16) <> "\r\n" <> b <> "\r\n"
  defp event(text), do: sse(%{"content" => text}, nil)

  defp sse(delta, finish) do
    choice = %{"index" => 0, "delta" => delta, "finish_reason" => finish}
    "data: " <> JSON.encode!(%{"choices" => [choice]}) <> "\n\n"
  end

  # ── waiting, bounded, without a sleep ───────────────────────────────────

  # The first matching message in a live process's mailbox.
  defp await_mail!(pid, pred) do
    until!(fn -> pid |> Process.info(:messages) |> elem(1) |> Enum.find(pred) end)
  end

  defp until!(f, until \\ now() + @t) do
    cond do
      result = f.() -> result
      now() >= until -> flunk("not reached in time")
      true -> until!(f, until)
    end
  end

  defp now, do: System.monotonic_time(:millisecond)
end
