for f <- ~w(store_lock boot_check foreground),
    do: Code.require_file("../../scripts/route-store/#{f}.ex", __DIR__)

defmodule RouteStore.StoppedClientTest do
  @moduledoc """
  What the gateway takes in for a client that stops reading, through the shipped
  `RouteStore.Foreground.Composition` over real TLS on loopback:

      raw TLS client --> Bandit with the `ListenerSpec` policy and the listener's own TLS
      options, without its SNI callback --> the composition's HTTP options --> guarded
      attempt --> a scripted TLS upstream

  Two settings are checked by their effect on the real sockets, because both can be
  ignored without an error: `ssl`'s undocumented `internal_active_n`
  (`Telelem.Wire.Upstream.limit_read_ahead/0`) and the send buffer that accepted
  connections inherit from the listen socket. The control test does the same without them
  and must see the difference.

  Neither check depends on the host's socket limits or on how TCP cuts the stream:

    * **The read-ahead.** The upstream sends one small event at a time, and the next one
      only once the gateway's socket has read it. After each, the test asks the socket how
      many reads are left in `ssl`'s round. The most it ever sees shows the length of a
      round, which is the setting itself. No reads are counted against a limit: how many
      there are depends on the host's buffers and on timing. In the end an event stays
      unread, so `ssl` does stop between two rounds.
    * **The send buffer.** Compared with a socket of our own that got the same value on
      this host, whatever the kernel made of it. The kernel also says whether the size was
      set or is its own to change (`SO_BUF_LOCK`, Linux 5.14).

  If the first test fails after an OTP update, `ssl` probably reads ahead 100 times again:
  see `Telelem.Wire.Limits`, "Read ahead by TLS".

  Not covered: how much memory that is, the cost of the shorter rounds, and the one line
  that the listener owner passes its options through (`https_loopback_test.exs`).

      scripts/mix test test/route_store/stopped_client_test.exs --seed 0
  """
  use ExUnit.Case, async: false

  alias RouteStore.Foreground.Composition, as: C
  alias Telelem.Ops.FileStore
  alias Telelem.Route.Revision
  alias Telelem.Sandbox.Bootstrap
  alias Telelem.Serve.{HTTP, Listener, ListenerSpec}
  alias Telelem.Test.Serve.{RawClient, StreamProcesses}
  alias Telelem.Test.Wire.Peer
  alias Telelem.Wire.{BodyBudget, Limits, Upstream}

  @moduletag :tmp_dir
  @t 10_000
  @tenant "local"
  @route "chat"
  @token "synthetic-rehearsal-token-0001"
  @head "HTTP/1.1 200 OK\r\ncontent-type: text/event-stream\r\ntransfer-encoding: chunked\r\n\r\n"
  @last "0\r\n\r\n"
  @san {:Extension, {2, 5, 29, 17}, false, [dNSName: ~c"localhost", iPAddress: <<127, 0, 0, 1>>]}

  # The attempt stops asking only after `high_water` and `window`, so after more than 100
  # of these: `ssl` starts at least one whole round of its own 100 before that.
  @text String.duplicate(" w", 400)
  @most_events 20_000
  @unread_ms 500
  # SOL_SOCKET, SO_BUF_LOCK. Bit 0: the send buffer's size was set.
  @buf_lock {:raw, 1, 72, 4}

  setup do
    # Whatever ran before in this VM: the composition itself must set it.
    Application.delete_env(:ssl, :internal_active_n)
    on_exit(&Upstream.limit_read_ahead/0)
  end

  test "a stopped client: short read-ahead rounds, a pinned send buffer; it can read on to the end",
       ctx do
    g = gateway!(ctx, Keyword.delete(Listener.tls_options(), :sni_fun))
    s = stopped!(g)
    assert s.round in 1..Limits.tls_reads()
    assert send_buffer(s.client_port) == {reference_buffer(), :set}

    # Reading less ahead loses nothing.
    rest = Task.async(fn -> receive(do: (:go -> RawClient.response!(s.sock, s.first))) end)
    :ok = :ssl.controlling_process(s.sock, rest.pid)
    send(rest.pid, :go)
    Peer.tell(s.peer, 1, [chunk(finish()), @last])
    response = Task.await(rest, @t)
    assert response.status == 200
    assert response.body == String.duplicate(event(), s.events) <> finish()

    :ssl.close(s.sock)
    :ok = stop_supervised(:listener)
    assert C.stop(g.c) == :ok
  end

  # `Telelem.Wire.Upstream`, "Collecting". Seen at the body budget, which asks the processes
  # and gets their answers, so nothing here depends on when a process collects by itself.
  test "a stream's processes collect after the first output, and again while its client is stopped",
       ctx do
    g = gateway!(ctx, Keyword.delete(Listener.tls_options(), :sni_fun))
    :erlang.trace(g.c.bodies, true, [:receive])
    s = stopped!(g)

    # The attempt asked for the first, for the stall and for the next one, 5 s later.
    asked =
      for _ <- 1..3 do
        assert_receive {:trace, _, :receive, {:"$gen_cast", {:collect, ref, others}}}, @t
        {ref, others}
      end

    assert [{_ref, [coordinator]}] = Enum.uniq(asked)
    assert StreamProcesses.started(coordinator) == Telelem.Handoff

    # The answers of two of them can mix.
    answers =
      for _ <- 1..21 do
        assert_receive {:trace, _, :receive, {:garbage_collect, {:collected, pid}, true}}, @t
        pid
      end

    known = [coordinator | Map.values(s.client_tls) ++ Map.values(s.up_tls)]
    collected = Enum.frequencies(answers)
    assert Enum.all?(collected, fn {_, times} -> times == 3 end)
    assert Enum.all?(known, &is_map_key(collected, &1))
    own = Map.keys(collected) -- known

    assert Enum.sort(Enum.map(own, &StreamProcesses.started/1)) ==
             [Bandit.DelegatingHandler, Upstream]

    # The share is still the stream's.
    assert %{shares: 1} = BodyBudget.counts(g.c.bodies)
    :erlang.trace(g.c.bodies, false, [:receive])
    :ssl.close(s.sock)
  end

  # The client's own process is suspended, so it gives no credit back, and the events are made
  # to leave exactly one byte of it. Everything has then arrived, and only [DONE] waits.
  test "an answer of which only [DONE] waits for the client is a stall too, and ends well", ctx do
    g = gateway!(ctx, Keyword.delete(Listener.tls_options(), :sni_fun))
    :erlang.trace(g.c.bodies, true, [:receive])
    sock = RawClient.connect!(g.port, [g.ca])
    auth = "Bearer " <> @token
    RawClient.send!(sock, RawClient.post("/v1/chat/completions", auth, body()))
    {:ok, first} = :ssl.recv(sock, 0, @t)
    assert_receive {:conn, 1, peer}, @t
    assert_receive {:holding, 1}, @t

    assert [%{holders: holders}] = Map.values(:sys.get_state(g.c.bodies).shares)
    by_start = Map.new(Map.values(holders), &{StreamProcesses.started(&1), &1})
    %{Bandit.DelegatingHandler => handler, Upstream => attempt} = by_start
    mon = Process.monitor(attempt)
    true = :erlang.suspend_process(handler)

    stop = sse(%{}, "stop")
    done = "data: [DONE]\n\n"
    events = fill(settled(attempt).credit - 1 - byte_size(stop)) ++ [stop]
    Peer.tell(%{1 => peer}, 1, Enum.map(events ++ [done], &chunk/1) ++ [@last])
    waiting = until_waiting(attempt)
    assert {waiting.credit, waiting.pending} == {1, 0}

    # One can still be the first output's. The other is the stall's, whichever came first.
    asked = fn -> assert_receive {:trace, _, :receive, {:"$gen_cast", {:collect, _, _}}}, @t end
    flush_asked()
    for _ <- 1..2, do: asked.()
    refute_received {:DOWN, ^mon, _, _, _}

    true = :erlang.resume_process(handler)
    response = RawClient.response!(sock, first)
    assert response.status == 200
    assert response.body == event() <> Enum.join(events) <> done
    assert_receive {:DOWN, ^mon, :process, _, :normal}, @t
    :erlang.trace(g.c.bodies, false, [:receive])
    :ssl.close(sock)
  end

  # Events of exactly this many bytes in all, none larger than one write.
  defp fill(bytes) when bytes > 12_000, do: [filler(8_000) | fill(bytes - 8_000)]
  defp fill(bytes), do: [filler(bytes)]

  defp filler(size) do
    text = String.duplicate("w", size - byte_size(sse(%{"content" => ""}, nil)))
    event = sse(%{"content" => text}, nil)
    ^size = byte_size(event)
    event
  end

  defp flush_asked do
    receive do
      {:trace, _, :receive, {:"$gen_cast", {:collect, _, _}}} -> flush_asked()
    after
      0 -> :ok
    end
  end

  defp probe(attempt) do
    ref = make_ref()
    send(attempt, {:telelem_wire_probe, self(), ref})
    assert_receive {^ref, snapshot}, @t
    snapshot
  end

  # Credit that was given before the suspension can still be on its way.
  defp settled(attempt, last \\ nil) do
    now = probe(attempt)

    if last && now.credit == last.credit,
      do: now,
      else: Process.sleep(50) && settled(attempt, now)
  end

  defp until_waiting(attempt, tries \\ 500) do
    now = probe(attempt)

    cond do
      now.stats.credit_waits > 0 -> now
      tries == 0 -> flunk("nothing waits for credit: #{inspect(now)}")
      true -> Process.sleep(10) && until_waiting(attempt, tries - 1)
    end
  end

  test "a stream that is over within half a second asks for no collection", ctx do
    # All of it at once.
    answer = [@head <> chunk(event()) <> chunk(finish()) <> @last]
    g = gateway!(ctx, Keyword.delete(Listener.tls_options(), :sni_fun), answer)
    sock = RawClient.connect!(g.port, [g.ca])
    :erlang.trace(g.c.bodies, true, [:receive])
    auth = "Bearer " <> @token
    RawClient.send!(sock, RawClient.post("/v1/chat/completions", auth, body()))
    assert %{status: 200} = response = RawClient.response!(sock)
    assert response.body == event() <> finish()
    refute_receive {:trace, _, :receive, {:"$gen_cast", {:collect, _, _}}}, 1_000
    :erlang.trace(g.c.bodies, false, [:receive])
    :ssl.close(sock)
  end

  test "control: without the two settings, both checks see it", ctx do
    g = gateway!(ctx, [])
    Application.delete_env(:ssl, :internal_active_n)
    s = stopped!(g)
    assert s.round > Limits.tls_reads()
    assert {_, :not_set} = send_buffer(s.client_port)
    :ssl.close(s.sock)
  end

  # `Telelem.Wire.Limits`, "Early collection". The number that this VM has before is made
  # another one than Erlang's own, so that nothing here depends on it. This reads the setting
  # of each process, not when it collects. What starts after the composition gets it, however
  # long it lives: here the listener and its socket's owner. The shipped gateway's SNI holder
  # and fence start then too, but `Telelem.Serve.Listener` does not run here (`listen!/3`).
  test "a stream's processes and the listener get the early collection minimum, the components started before it do not",
       ctx do
    {:min_bin_vheap_size, default} = :erlang.system_info(:min_bin_vheap_size)
    :erlang.system_flag(:min_bin_vheap_size, 1_000_000)
    on_exit(fn -> :erlang.system_flag(:min_bin_vheap_size, default) end)

    g = gateway!(ctx, Keyword.delete(Listener.tls_options(), :sni_fun))
    :erlang.trace(g.c.bodies, true, [:receive])
    s = stopped!(g)
    assert_receive {:trace, _, :receive, {:"$gen_cast", {:collect, _, [coordinator]}}}, @t
    :erlang.trace(g.c.bodies, false, [:receive])
    assert StreamProcesses.started(coordinator) == Telelem.Handoff

    assert [%{holders: holders}] = Map.values(:sys.get_state(g.c.bodies).shares)

    stream =
      Enum.uniq([coordinator | Enum.flat_map([holders, s.client_tls, s.up_tls], &Map.values/1)])

    assert length(stream) == 7
    # 32 KiB, or what Erlang rounds it to.
    for pid <- stream, do: assert(vheap(pid) in 4_096..8_191)

    {:ok, tests} = ExUnit.fetch_test_supervisor()
    bandit = child(tests, :listener)
    for pid <- [bandit, child(bandit, :listener)], do: assert(vheap(pid) in 4_096..8_191)

    [_ | _] =
      parts = for {_, pid, _, _} <- Supervisor.which_children(g.c.instance), is_pid(pid), do: pid

    for pid <- [g.c.instance, g.c.receipts, g.c.bodies, g.c.holder, g.c.switch] ++ parts,
        do: assert(vheap(pid) >= 1_000_000)

    :ssl.close(s.sock)
  end

  defp child(supervisor, id) do
    {_, pid, _, _} = List.keyfind(Supervisor.which_children(supervisor), id, 0)
    pid
  end

  defp vheap(pid) do
    {:garbage_collection, gc} = Process.info(pid, :garbage_collection)
    gc[:min_bin_vheap_size]
  end

  # `Telelem.Wire.Limits`, "Full collection". The default of this VM is made another one than
  # its own, so that nothing here depends on it.
  test "four processes of a stream collect in full each time, and no other", ctx do
    {:fullsweep_after, default} = :erlang.system_info(:fullsweep_after)
    :erlang.system_flag(:fullsweep_after, 1_000)
    on_exit(fn -> :erlang.system_flag(:fullsweep_after, default) end)

    g = gateway!(ctx, Keyword.delete(Listener.tls_options(), :sni_fun))
    s = stopped!(g)

    # All that can hold a copy of the request: the two connections' TLS processes, and two more.
    %{shares: shares} = :sys.get_state(g.c.bodies)
    assert [%{holders: holders}] = Map.values(shares)
    [_, _] = own = Map.values(holders) -- (Map.values(s.client_tls) ++ Map.values(s.up_tls))

    assert Enum.sort(Enum.map(own, &{StreamProcesses.started(&1), sweep(&1)})) ==
             [{Bandit.DelegatingHandler, 0}, {Upstream, 0}]

    assert [sweep(s.client_tls.receiver), sweep(s.client_tls.sender)] == [1_000, 0]
    assert [sweep(s.up_tls.receiver), sweep(s.up_tls.sender)] == [0, 1_000]
    for pid <- [g.c.instance, g.c.receipts, g.c.bodies], do: assert(sweep(pid) == 1_000)

    :ssl.close(s.sock)
  end

  defp sweep(pid) do
    {:garbage_collection, gc} = Process.info(pid, :garbage_collection)
    gc[:fullsweep_after]
  end

  # ── a client that stops ─────────────────────────────────────────────────

  # Reads the head and the first event at most, then nothing. Returns once the upstream's
  # next event stays unread.
  defp stopped!(g) do
    sock = RawClient.connect!(g.port, [g.ca])
    auth = "Bearer " <> @token
    RawClient.send!(sock, RawClient.post("/v1/chat/completions", auth, body()))
    {:ok, first} = :ssl.recv(sock, 0, @t)
    assert String.starts_with?(first, "HTTP/1.1 200")
    assert_receive {:conn, 1, peer}, @t
    assert_receive {:holding, 1}, @t

    # The gateway's ends of its two connections.
    {:ok, {_, client}} = :ssl.sockname(sock)
    up = port!(nil, g.upstream)
    {:ok, {_, near}} = :inet.sockname(up)
    # So that each event leaves at once.
    :ok = :inet.setopts(port!(g.upstream, near), nodelay: true)

    fed = feed(%{up: up, peer: %{1 => peer}, events: 1, round: 0})
    client = port!(g.port, client)

    Map.merge(fed, %{
      sock: sock,
      first: first,
      client_port: client,
      client_tls: StreamProcesses.tls!(client),
      up_tls: StreamProcesses.tls!(up)
    })
  end

  # `round`: the most reads that were ever left in a round of `ssl`.
  defp feed(%{events: n}) when n > @most_events, do: flunk("the stream does not stop")

  defp feed(s) do
    before = reads(s.up)
    Peer.tell(s.peer, 1, [chunk(event())])
    s = %{s | events: s.events + 1}

    if read?(s.up, before, now(), now() + @t),
      do: feed(%{s | round: max(s.round, left(s.up))}),
      else: s
  end

  # False once `ssl` has left the socket passive for @unread_ms, with the event still in
  # the kernel. Between two rounds it is passive only for a moment.
  defp read?(port, before, active_at, until) do
    now = now()
    active_at = if left(port) > 0, do: now, else: active_at

    cond do
      reads(port) > before ->
        true

      now - active_at >= @unread_ms ->
        false

      now >= until ->
        flunk("the socket is active and does not read")

      true ->
        receive do
        after
          1 -> read?(port, before, active_at, until)
        end
    end
  end

  defp now, do: System.monotonic_time(:millisecond)

  # ── sockets ─────────────────────────────────────────────────────────────

  # The TCP port in this VM with these two ends; nil is any.
  defp port!(near, far) do
    ports =
      for p <- Port.list(),
          Port.info(p, :name) == {:name, ~c"tcp_inet"},
          {:ok, {_, ^far}} <- [:inet.peername(p)],
          {:ok, {_, own}} <- [:inet.sockname(p)],
          near in [nil, own],
          do: p

    assert [port] = ports
    port
  end

  defp reads(port) do
    {:ok, [recv_cnt: n]} = :inet.getstat(port, [:recv_cnt])
    n
  end

  # Of `{active, n}`: the reads left before the socket goes passive.
  defp left(port) do
    case :inet.getopts(port, [:active]) do
      {:ok, [active: n]} when is_integer(n) -> n
      {:ok, [active: false]} -> 0
    end
  end

  defp send_buffer(port) do
    {:ok, [{:sndbuf, size}, {:raw, _, _, <<lock::native-32>>}]} =
      :inet.getopts(port, [:sndbuf, @buf_lock])

    {size, if(Bitwise.band(lock, 1) == 1, do: :set, else: :not_set)}
  end

  # What this host makes of the declared size.
  defp reference_buffer do
    {:ok, l} = :gen_tcp.listen(0, ip: {127, 0, 0, 1}, sndbuf: %Limits{}.downstream_sndbuf)
    {size, :set} = send_buffer(l)
    :ok = :gen_tcp.close(l)
    size
  end

  # ── gateway ─────────────────────────────────────────────────────────────

  defp gateway!(%{tmp_dir: dir}, tls, answer \\ [@head, chunk(event()), :hold]) do
    pki = pki()
    peer = Peer.start(pki, fn {1, 1} -> answer end)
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
        fallback_on_refusal: false,
        deadline_ms: 30_000,
        max_attempts: 1
      )

    :ok = FileStore.provision(store_dir, @tenant, rev)

    {:ok, store} =
      FileStore.start(
        name: :telelem_stopped_client_store,
        dir: store_dir,
        tenant_id: @tenant,
        route_id: @route
      )

    on_exit(fn -> if Process.alive?(store), do: FileStore.stop(store) end)
    ca_pem = :public_key.pem_encode([{:Certificate, pki.ca, :not_encrypted}])
    # One attempt only, so nothing connects to "b".
    targets =
      for {lane, port} <- [{"a", peer.port}, {"b", 9}], into: %{} do
        {lane, %{"host" => "127.0.0.1", "port" => port, "ca_pem" => ca_pem}}
      end

    doc = %{
      "version" => 2,
      "tenant_id" => @tenant,
      "mode" => "sandbox",
      "fixture_targets" => targets,
      "sandbox_store_root" => store_dir,
      "sandbox_signer_ref" => "sandbox:local-fixture"
    }

    {:ok, bindings} = Bootstrap.from_map(doc, fixture_root: fx, sandbox_root: sb)
    auth = {:bearer_sha256, :crypto.hash(:sha256, @token)}
    spec = %{store: store, tenant: @tenant, route: @route, bindings: bindings, auth: auth}
    {:ok, c} = C.start(Map.put(spec, :limits, Telelem.Test.Serve.Box.limits()))
    on_exit(fn -> C.stop(c) end)
    %{c: c, ca: pki.ca, upstream: peer.port, port: listen!(pki, c.http, tls)}
  end

  # The gateway's own policy; the certificate comes from here and not from the SNI callback. `Telelem.Serve.Listener` is not started: its fence would halt
  # this VM with a failed test.
  defp listen!(pki, http, tls) do
    options =
      ListenerSpec.options(512)
      |> Keyword.update!(:thousand_island_options, fn policy ->
        Keyword.put(policy, :transport_options, Keyword.take(pki.server, [:cert, :key]) ++ tls)
      end)
      |> Keyword.merge(plug: {&HTTP.call/2, http}, ip: {127, 0, 0, 1}, port: 0)

    {:ok, {_, port}} =
      %{id: :listener, start: {Bandit, :start_link, [options]}, restart: :temporary}
      |> start_supervised!()
      |> ThousandIsland.listener_info()

    port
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

  # ── bytes ───────────────────────────────────────────────────────────────

  defp body do
    JSON.encode!(%{
      "model" => "m",
      "stream" => true,
      "messages" => [%{"role" => "user", "content" => "hi"}]
    })
  end

  defp event, do: sse(%{"content" => @text}, nil)
  defp finish, do: sse(%{}, "stop") <> "data: [DONE]\n\n"
  defp chunk(b), do: Integer.to_string(byte_size(b), 16) <> "\r\n" <> b <> "\r\n"

  defp sse(delta, finish) do
    choice = %{"index" => 0, "delta" => delta, "finish_reason" => finish}
    "data: " <> JSON.encode!(%{"choices" => [choice]}) <> "\n\n"
  end
end
