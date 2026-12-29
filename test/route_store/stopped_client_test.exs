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
      many reads are left in `ssl`'s round, and the attempt whether it wants more. So it
      gets the length of a round, and the number of reads after the attempt stopped
      asking. How much the buffers take before that does not matter.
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
  alias Telelem.Test.Serve.RawClient
  alias Telelem.Test.Wire.Peer
  alias Telelem.Wire.{Limits, Upstream}

  @moduletag :tmp_dir
  @t 10_000
  @tenant "local"
  @route "chat"
  @token "synthetic-rehearsal-token-0001"
  @head "HTTP/1.1 200 OK\r\ncontent-type: text/event-stream\r\ntransfer-encoding: chunked\r\n\r\n"
  @last "0\r\n\r\n"
  @san {:Extension, {2, 5, 29, 17}, false, [dNSName: ~c"localhost", iPAddress: <<127, 0, 0, 1>>]}
  @attempt {:initial_call, {Upstream, :guarded, 1}}

  # Small enough for one TCP segment. The attempt stops asking only after `high_water`
  # and `window`, so after more than 100 of them.
  @text String.duplicate(" w", 400)
  @most_events 20_000
  # An event that is not read within this time is taken as left in the kernel.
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
    assert s.unasked in 1..Limits.tls_reads()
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

  test "control: without the two settings, both checks see it", ctx do
    g = gateway!(ctx, [])
    Application.delete_env(:ssl, :internal_active_n)
    s = stopped!(g)
    assert s.round > Limits.tls_reads()
    assert {_, :not_set} = send_buffer(s.client_port)
    :ssl.close(s.sock)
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

    [attempt] = for p <- Process.list(), Process.info(p, :initial_call) == @attempt, do: p

    fed =
      feed(%{
        up: up,
        attempt: attempt,
        peer: %{1 => peer},
        events: 1,
        round: 0,
        arms: nil,
        asked: 0
      })

    Map.merge(fed, %{
      sock: sock,
      first: first,
      client_port: port!(g.port, client),
      unasked: reads(up) - fed.asked
    })
  end

  # `round`: the most reads that were left in a round of `ssl`. `asked`: the socket's read
  # count when the attempt last wanted more.
  defp feed(%{events: n}) when n > @most_events, do: flunk("the stream does not stop")

  defp feed(s) do
    before = reads(s.up)
    Peer.tell(s.peer, 1, [chunk(event())])
    s = %{s | events: s.events + 1}

    if read?(s.up, before, now() + @unread_ms) do
      s = %{s | round: max(s.round, left(s.up))}
      %{paused: paused, stats: %{arms: arms}} = snapshot!(s.attempt)
      if paused and arms == s.arms, do: feed(s), else: feed(%{s | arms: arms, asked: reads(s.up)})
    else
      # The attempt has not asked since, and `ssl` has let the socket go passive.
      assert %{paused: true, stats: %{arms: arms}} = snapshot!(s.attempt)
      assert arms == s.arms
      assert left(s.up) == 0
      s
    end
  end

  defp read?(port, before, until) do
    cond do
      reads(port) > before ->
        true

      now() >= until ->
        false

      true ->
        receive do
        after
          1 -> read?(port, before, until)
        end
    end
  end

  defp snapshot!(attempt) do
    ref = make_ref()
    send(attempt, {:telelem_wire_probe, self(), ref})
    assert_receive {^ref, snapshot}, @t
    snapshot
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

  defp gateway!(%{tmp_dir: dir}, tls) do
    pki = pki()
    peer = Peer.start(pki, fn {1, 1} -> [@head, chunk(event()), :hold] end)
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
    {:ok, c} = C.start(spec)
    on_exit(fn -> C.stop(c) end)
    %{c: c, ca: pki.ca, upstream: peer.port, port: listen!(pki, c.http, tls)}
  end

  # The gateway's own policy; the certificate comes from here and not from the SNI callback. `Telelem.Serve.Listener` is not started: its fence would halt
  # this VM with a failed test.
  defp listen!(pki, http, tls) do
    options =
      ListenerSpec.options()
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
