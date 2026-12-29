defmodule Telelem.Serve.KeepaliveTest do
  @moduledoc """
  Which client connections are kept, and that a kept one gives a request nothing of the one
  before it. Real sockets, offline:

      raw TLS client --> pinned Bandit with the `ListenerSpec` policy --> `Telelem.Serve.HTTP`

  The adapter, the server and the policy are the real ones; a test that shortens a limit says
  so. In place of `Requester.run/5` stands a script that the request names in its
  `authorization` value, so that every ending can be asked for. It reports each run to the
  test: a request that is not reported was never started.

  `fault_node_test.exs` has the same rules on the complete composition (receipts, slots,
  authority loss, output of the VM).

      scripts/mix test test/telelem/serve/keepalive_test.exs --seed 0
  """
  use ExUnit.Case, async: true

  import ExUnit.CaptureLog
  import Telelem.Test.Serve.RawClient

  alias Telelem.Serve.{HTTP, ListenerSpec, Requester}
  alias Telelem.Serve.HTTP.Opts
  alias Telelem.Serve.Primary.Handle

  @moduletag :capture_log
  @moduletag timeout: 60_000

  @path "/v1/chat/completions"
  @marker "data: [DONE]\n\n"
  @wait 10_000
  @san {:Extension, {2, 5, 29, 17}, false, [dNSName: ~c"localhost"]}

  setup_all do
    opts = [digest: :sha256, key: {:namedCurve, :secp256r1}]

    %{server_config: server, client_config: client} =
      :public_key.pkix_test_data(%{
        server_chain: %{root: opts, peer: [{:extensions, [@san]} | opts]},
        client_chain: %{root: opts, peer: opts}
      })

    %{tls: Keyword.take(server, [:cert, :key]), cacerts: client[:cacerts]}
  end

  describe "a complete stream" do
    test "keeps the connection; each request has its own answer, id and nothing more", ctx do
      gw = start(ctx)
      sock = connect!(gw.port, ctx.cacerts)

      handlers =
        for n <- 1..5 do
          send!(sock, post(@path, "ok", "body-#{n}"))
          assert_receive {:run, handler, "ok", id}, @wait
          response = response!(sock)
          assert complete?(response, "body-#{n}")
          assert values(response, "x-telelem-rid") == [id]
          # Kept is the HTTP/1.1 default, so no header says it.
          assert values(response, "connection") == []
          assert response.rest == ""
          handler
        end

      assert [_one] = Enum.uniq(handlers)
      assert open?(sock)
    end

    test "is the last one if the client asks to close", ctx do
      gw = start(ctx)
      sock = connect!(gw.port, ctx.cacerts)
      send!(sock, post(@path, "ok", "last", [{"connection", "close"}]))
      response = response!(sock)
      assert complete?(response, "last")
      assert values(response, "connection") == ["close"]
      assert until_closed!(sock, response.rest) == ""
    end

    test "whose last chunk cannot be written closes; a request behind it is not started", ctx do
      gw = start(ctx)
      sock = connect!(gw.port, ctx.cacerts)
      # The script closes the server's own socket after the marker, so only the last chunk fails.
      send!(sock, post(@path, "lose-socket", "x") <> post(@path, "ok", "behind"))
      assert_receive {:run, handler, "lose-socket", _}, @wait
      ref = Process.monitor(handler)
      raw = until_closed!(sock)
      assert raw =~ @marker
      # Not complete: the last chunk is missing.
      assert parse(raw) == :more
      # Well before the idle limit.
      assert_receive {:DOWN, ^ref, :process, _, _}, 5_000
      refute_received {:run, _, _, _}
    end
  end

  describe "everything else closes, also on a kept connection" do
    # {method, path, script, whether the script runs, status or :cut}
    for {method, path, script, runs?, status} <- [
          {"POST", @path, "abort", true, :cut},
          {"POST", @path, "raise-late", true, :cut},
          {"POST", @path, "fail", true, 502},
          {"POST", @path, "raise", true, 500},
          # The body is left unread, and holds a request.
          {"POST", @path, "refuse", true, 401},
          {"POST", "/v1/other", "ok", false, 404},
          {"GET", @path, "ok", false, 405}
        ] do
      test "#{method} #{path} #{script}: one ending, and a request behind it is not started",
           ctx do
        gw = start(ctx)
        sock = connect!(gw.port, ctx.cacerts)
        kept!(sock)
        behind = post(@path, "ok", "behind")
        length = {"content-length", Integer.to_string(byte_size(behind))}
        headers = [{"authorization", unquote(script)}, length]
        send!(sock, request(unquote(method), unquote(path), headers, behind) <> behind)
        raw = until_closed!(sock)
        assert_ending(raw, unquote(status))
        if unquote(runs?), do: assert_receive({:run, _, unquote(script), _}, @wait)
        refute_received {:run, _, _, _}
      end
    end

    defp assert_ending(raw, :cut) do
      assert raw =~ "HTTP/1.1 200" and raw =~ "partial"
      refute raw =~ "[DONE]"
      assert parse(raw) == :more
    end

    defp assert_ending(raw, status) do
      assert {:ok, %{status: ^status, rest: ""} = response} = parse(raw)
      assert values(response, "connection") == ["close"]
      refute raw =~ "behind"
    end
  end

  describe "request framing" do
    test "two requests sent at once are answered in order, the second only after the first",
         ctx do
      gw = start(ctx)
      sock = connect!(gw.port, ctx.cacerts)
      send!(sock, post(@path, "hold", "first") <> post(@path, "ok", "second"))
      assert_receive {:run, handler, "hold", first}, @wait
      refute_receive {:run, _, _, _}, 200
      send(handler, :go)
      one = response!(sock)
      two = response!(sock, one.rest)
      assert_receive {:run, ^handler, "ok", second}, @wait
      assert complete?(one, "first") and complete?(two, "second")
      assert values(one, "x-telelem-rid") == [first] and values(two, "x-telelem-rid") == [second]
      assert two.rest == "" and open?(sock)
    end

    test "a request inside an announced body is only body", ctx do
      gw = start(ctx)
      sock = connect!(gw.port, ctx.cacerts)
      inner = post(@path, "ok", "smuggled")
      send!(sock, post(@path, "ok", inner))
      response = response!(sock)
      assert complete?(response, inner)
      assert_receive {:run, _, "ok", _}, @wait
      assert response.rest == "" and open?(sock)
      refute_received {:run, _, _, _}
    end

    test "bytes past the announced body are the next request, with no credential of the first",
         ctx do
      gw = start(ctx)

      # A request of its own, without a credential.
      sock = connect!(gw.port, ctx.cacerts)
      bare = request("POST", @path, [{"content-length", "1"}], "x")
      send!(sock, post(@path, "ok", "first") <> bare)
      first = response!(sock)
      assert complete?(first, "first")
      assert {:ok, %{status: 401, rest: ""}} = parse(until_closed!(sock, first.rest))

      # No request at all.
      sock = connect!(gw.port, ctx.cacerts)
      send!(sock, post(@path, "ok", "first") <> "left over\r\n\r\n")
      first = response!(sock)
      assert complete?(first, "first")
      assert {:ok, %{status: 400, rest: ""}} = parse(until_closed!(sock, first.rest))

      assert_received {:run, _, "ok", _}
      assert_received {:run, _, "ok", _}
      refute_received {:run, _, _, _}
    end

    test "ambiguous lengths are refused and closed, with what they hide not started", ctx do
      gw = start(ctx)
      hidden = post(@path, "ok", "hidden")
      chunked = "0\r\n\r\n" <> hidden
      size = Integer.to_string(byte_size(chunked))
      cl = &{"content-length", &1}
      te = &{"transfer-encoding", &1}

      for headers <- [
            [cl.(size), te.("chunked")],
            [te.("chunked"), cl.("4")],
            [te.("chunked")],
            [te.("identity"), cl.(size)],
            [cl.("0"), cl.(size)],
            [cl.(size), cl.(size)],
            [cl.("0, 0")],
            [cl.("+0")],
            [cl.("-1")],
            [cl.("0x0")],
            [{"content-length ", "0"}],
            []
          ] do
        sock = connect!(gw.port, ctx.cacerts)
        kept!(sock)
        send!(sock, request("POST", @path, [{"authorization", "ok"} | headers], chunked))
        raw = until_closed!(sock)
        assert {:ok, %{status: status, rest: ""}} = parse(raw), inspect(headers)
        assert status in [400, 411], inspect({headers, status})
        refute raw =~ "hidden"
        refute_received {:run, _, _, _}
      end
    end
  end

  describe "what the first request leaves behind" do
    test "is gone before the next: messages, dictionary, monitors and links", ctx do
      gw = start(ctx)
      sock = connect!(gw.port, ctx.cacerts)

      for script <- ["report", "litter", "report"] do
        send!(sock, post(@path, script, script))
        assert complete?(response!(sock), script)
      end

      assert_received {:state, before}
      assert_received {:state, later}
      assert before.messages == []
      assert later == before
    end

    test "never reaches the answer of a request that was already waiting", ctx do
      gw = start(ctx)
      sock = connect!(gw.port, ctx.cacerts)
      # Sent at once, so the connection process handles the second before it can empty its
      # mailbox. The second runs the real requester protocol over that mailbox.
      send!(sock, post(@path, "litter", "first") <> post(@path, "requester", "second"))
      one = response!(sock)
      two = response!(sock, one.rest)
      assert complete?(one, "first") and complete?(two, "second")
      refute two.body =~ "STALE"
      assert two.rest == "" and open?(sock)

      # The litter was there while it ran.
      assert_received {:mailbox, messages}
      assert {:telelem_handoff, _, {:data, "STALE"}} = List.keyfind(messages, :telelem_handoff, 0)
      assert length(messages) == 8
    end

    test "a sentinel left by one request does not silence Bandit's own refusal of the next",
         ctx do
      gw = start(ctx)
      sock = connect!(gw.port, ctx.cacerts)
      send!(sock, post(@path, "litter", "first") <> "no request\r\n\r\n")
      one = response!(sock)
      assert {:ok, %{status: 400, rest: ""}} = parse(until_closed!(sock, one.rest))
    end
  end

  describe "limits" do
    test "the policy's own: request 1,000 is answered in full and announces the close", ctx do
      gw = start(ctx)
      sock = connect!(gw.port, ctx.cacerts)

      for n <- 1..999 do
        send!(sock, post(@path, "ok", "#{n}"))
        response = response!(sock)
        assert complete?(response, "#{n}") and values(response, "connection") == []
      end

      send!(sock, post(@path, "ok", "1000") <> post(@path, "ok", "behind"))
      last = response!(sock)
      assert complete?(last, "1000")
      assert values(last, "connection") == ["close"]
      assert until_closed!(sock, last.rest) == ""
    end

    test "idle (300 ms here): only the wait for a request counts, not the request", ctx do
      gw = start(ctx, read_timeout: 300)
      sock = connect!(gw.port, ctx.cacerts)
      kept!(sock)

      # Longer than the limit, on a connection whose idle timer already runs.
      send!(sock, post(@path, "hold", "slow"))
      assert_receive {:run, handler, "hold", _}, @wait
      refute_receive {:run, _, _, _}, 900
      send(handler, :go)
      assert complete?(response!(sock), "slow")

      # The limit still applies afterwards, and ends the connection with no bytes.
      ref = Process.monitor(handler)
      asked = now()
      assert until_closed!(sock) == ""
      assert_receive {:DOWN, ^ref, :process, _, _}, @wait
      assert (now() - asked) in 200..5_000
    end

    test "a next request whose head stalls (300 ms here) gets a 408 and a close", ctx do
      gw = start(ctx, read_timeout: 300)
      sock = connect!(gw.port, ctx.cacerts)
      kept!(sock)
      send!(sock, "POST #{@path} HTTP/1.1\r\nauthorization: ok\r\n")
      assert {:ok, %{status: 408, rest: ""}} = parse(until_closed!(sock))
      refute_received {:run, _, _, _}
    end

    test "connections: a full acceptor's client waits until there is room, others are served",
         ctx do
      # Two acceptors with room for one each.
      gw = start(ctx, num_acceptors: 2, num_connections: 1, max_connections_retry_wait: 20)
      [one, two] = for _ <- 1..2, do: kept!(connect!(gw.port, ctx.cacerts))
      :ssl.close(two)
      await(fn -> connections(gw) == 1 end)

      # One acceptor is full and one has room. Each takes one of these.
      clients = for _ <- 1..2, do: Task.async(fn -> served(gw, ctx) end)
      assert {[{_, {:ok, _}}], [waiting]} = split(Task.yield_many(clients, 1_000))
      assert open?(one)

      :ssl.close(one)
      assert {:ok, sock} = Task.await(waiting, @wait)
      assert open?(sock)
    end

    test "connections: clients beyond the limit cost no open socket once they have gone", ctx do
      gw = start(ctx, num_acceptors: 1, num_connections: 1, max_connections_retry_wait: 5)
      one = kept!(connect!(gw.port, ctx.cacerts))
      assert server_sockets(gw) == 1

      for _ <- 1..10 do
        {:ok, tcp} = :gen_tcp.connect({127, 0, 0, 1}, gw.port, [:binary, active: false])
        # Long enough for the acceptor to have given up on it, if it ever did.
        Process.sleep(50)
        :gen_tcp.close(tcp)
      end

      # The connection, and the one client that the acceptor still holds.
      assert server_sockets(gw) == 2
      :ssl.close(one)
      last = kept!(connect!(gw.port, ctx.cacerts))
      await(fn -> server_sockets(gw) == 1 end)
      assert open?(last)
    end

    test "a stop with 128 idle connections, as many as there are slots, takes under 1 s", ctx do
      gw = start(ctx)

      socks =
        1..128
        |> Task.async_stream(fn _ ->
          {:ok, sock} = served(gw, ctx)
          sock
        end)
        |> Enum.map(fn {:ok, sock} -> sock end)

      assert connections(gw) == 128

      # The very call of `Listener.stop/1`, with its bound.
      assert GenServer.stop(gw.server, :normal, 1_000) == :ok
      for sock <- socks, do: assert(until_closed!(sock) == "")
    end
  end

  test "control: a crash on request 2 does report its raw bytes, so containment is needed", ctx do
    gw = start(ctx)
    sock = connect!(gw.port, ctx.cacerts)
    kept!(sock)
    {:ok, [handler]} = ThousandIsland.connection_pids(gw.server)
    secret = "ok-secret-of-request-2"

    log =
      capture_log(fn ->
        ref = Process.monitor(handler)
        :sys.replace_state(handler, fn {socket, _state} -> {socket, :broken} end)
        send!(sock, post(@path, secret, "x"))
        assert_receive {:DOWN, ^ref, :process, _, _}, @wait
        Logger.flush()
      end)

    assert log =~ secret
  end

  # ── The listener and its scripts ────────────────────────────────────────

  defp start(ctx, limits \\ []) do
    test = self()

    runner = fn _cfg, script, {_, read}, writer, _opts ->
      id = "rid-#{System.unique_integer([:positive])}"
      send(test, {:run, self(), script, id})
      script(script, id, read, writer, test)
    end

    http = %Opts{primary: nil, path: @path, requester: [], max_body: 4_096}

    options =
      ListenerSpec.options(512)
      |> Keyword.update!(:thousand_island_options, fn policy ->
        policy |> Keyword.merge(limits) |> Keyword.put(:transport_options, ctx.tls)
      end)
      |> Keyword.merge(
        plug: {fn conn, opts -> HTTP.serve(conn, opts, runner) end, http},
        ip: {127, 0, 0, 1},
        port: 0
      )

    server =
      start_supervised!(%{id: :gw, start: {Bandit, :start_link, [options]}, restart: :temporary})

    {:ok, {_ip, port}} = ThousandIsland.listener_info(server)
    %{server: server, port: port, test: test}
  end

  # The accepted sockets that this VM holds for the listener, served or not.
  defp server_sockets(gw) do
    Enum.count(Port.list(), fn port ->
      match?({:ok, {_, p}} when p == gw.port, :inet.sockname(port)) and
        match?({:ok, _}, :inet.peername(port))
    end)
  end

  defp connections(gw) do
    {:ok, pids} = ThousandIsland.connection_pids(gw.server)
    length(pids)
  end

  defp script("ok" <> _, id, read, writer, _test), do: stream(id, read, writer)

  defp script("hold", id, read, writer, _test) do
    receive do: (:go -> stream(id, read, writer))
  end

  defp script("abort", id, read, {mod, st}, _test) do
    {:ok, _} = read.(4_096, 1_000)
    {:ok, st} = mod.header(st, id)
    {:ok, _} = mod.chunk(st, "data: partial\n\n")
    {:aborted, {:outcome, {:incomplete, :winner_closed}}, %{}, %{}}
  end

  defp script("fail", id, read, _writer, _test) do
    {:ok, _} = read.(4_096, 1_000)
    {:no_write, {:outcome, {:failed, :no_winner}}, %{request_id: id, upstream: :other}, %{}}
  end

  defp script("refuse", _id, _read, _writer, _test),
    do: {:no_write, {:start, {:ingress, :unauthenticated}}, %{}, %{}}

  defp script("raise", _id, _read, _writer, _test), do: raise("scripted")

  defp script("raise-late", id, read, writer, test) do
    script("abort", id, read, writer, test)
    raise "scripted"
  end

  defp script("lose-socket", id, read, {_mod, key} = writer, _test) do
    done = stream(id, read, writer)
    # The connection as the adapter holds it: this process is its owner.
    %{conn: %{adapter: {Bandit.Adapter, adapter}}} = Process.get(key)
    :ok = ThousandIsland.Socket.close(adapter.transport.socket)
    done
  end

  # Everything about the connection process that a request could leave something in.
  defp script("report", id, read, writer, test) do
    keys = [:messages, :monitors, :links, :monitored_by]
    state = self() |> Process.info(keys) |> Map.new()
    names = for {key, _} <- Process.get(), not match?({HTTP, _}, key), do: key
    send(test, {:state, Map.put(state, :dictionary, Enum.sort(names))})
    stream(id, read, writer)
  end

  # What a real request can leave: messages of its coordinator, owner, guard and witness, the
  # `DOWN` of something it watched, a late cancel's reply and Plug's own sentinel.
  defp script("litter", id, read, writer, _test) do
    done = stream(id, read, writer)
    old = spawn(fn -> :ok end)

    for message <- [
          {:telelem_handoff, old, {:data, "STALE"}},
          {:telelem_handoff, old, {:failed, :requester_cancelled}},
          {:telelem_handoff, old, {:closed, %{}}},
          {:telelem_wire, old, :primary, {:ended, :deadline, %{}}},
          {:telelem_owner_witness, make_ref(), :owner_down, old},
          {:DOWN, make_ref(), :process, old, :killed},
          {:EXIT, old, :killed},
          {make_ref(), {:error, :ended}},
          {:plug_conn, :sent}
        ],
        do: send(self(), message)

    Process.put(:left_by_a_request, "STALE")
    done
  end

  # The real requester protocol against a scripted coordinator.
  defp script("requester", id, read, writer, test) do
    {:ok, body} = read.(4_096, 1_000)
    send(test, {:mailbox, self() |> Process.info(:messages) |> elem(1)})
    deadline = now() + 5_000
    requester = self()

    coordinator =
      spawn(fn ->
        tell = &send(requester, {:telelem_handoff, self(), &1})
        tell.({:elected, :primary})
        tell.({:data, "data: #{body}\n\n"})
        tell.({:terminal, @marker, deadline})

        receive do
          {:"$gen_call", from, _written} ->
            tell.({:done, %{}})
            GenServer.reply(from, :ok)
        end
      end)

    owner = spawn(fn -> :ok end)

    handle = %Handle{
      request_id: id,
      handoff: coordinator,
      guard: owner,
      owner: owner,
      witness: owner,
      ref: make_ref(),
      deadline_ms: deadline
    }

    Requester.serve(handle, writer)
  end

  # A complete stream that carries the request's own body.
  defp stream(id, read, {mod, st}) do
    {:ok, body} = read.(4_096, 1_000)
    {:ok, st} = mod.header(st, id)
    {:ok, st} = mod.chunk(st, "data: #{body}\n\n")
    {:ok, _} = mod.chunk(st, @marker)
    {:complete, %{header: :ok, terminal: :written, chunks: 1}, %{}}
  end

  # ── Client side ─────────────────────────────────────────────────────────

  # One complete stream, after which the connection is open.
  defp kept!(sock, test \\ self()) do
    send!(sock, post(@path, "ok", "kept"))
    response = response!(sock)
    assert complete?(response, "kept") and response.rest == ""
    if test == self(), do: assert_receive({:run, _, "ok", _}, @wait)
    sock
  end

  # A client of its own that waits as long as it takes for one complete stream.
  defp served(gw, ctx) do
    sock = kept!(connect!(gw.port, ctx.cacerts), gw.test)
    :ok = :ssl.controlling_process(sock, gw.test)
    {:ok, sock}
  end

  # {finished with their results, still running}
  defp split(yielded) do
    {done, waiting} = Enum.split_with(yielded, fn {_task, result} -> result != nil end)

    {for({task, {:ok, result}} <- done, do: {task, result}),
     for({task, nil} <- waiting, do: task)}
  end

  defp complete?(response, body),
    do: response.status == 200 and response.body == "data: #{body}\n\n" <> @marker

  # Open, with no byte waiting. The next request on it is the stronger check.
  defp open?(sock), do: :ssl.recv(sock, 0, 100) == {:error, :timeout}

  defp await(done?, until \\ now() + @wait) do
    cond do
      done?.() -> :ok
      now() > until -> flunk("not reached in time")
      true -> receive(after: (5 -> await(done?, until)))
    end
  end

  defp now, do: System.monotonic_time(:millisecond)
end
