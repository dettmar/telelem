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
  connections inherit from the listen socket.

  The read count is the kernel socket's own (`recv_cnt`), so it includes what `ssl` read
  and nobody asked for. If this test fails after an OTP update, `ssl` probably reads
  ahead 100 times again: see `Telelem.Wire.Limits`, "Read ahead by TLS".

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
  alias Telelem.Wire.Limits

  @moduletag :tmp_dir
  @t 10_000
  @tenant "local"
  @route "chat"
  @token "synthetic-rehearsal-token-0001"
  @head "HTTP/1.1 200 OK\r\ncontent-type: text/event-stream\r\ntransfer-encoding: chunked\r\n\r\n"
  @last "0\r\n\r\n"
  @san {:Extension, {2, 5, 29, 17}, false, [dNSName: ~c"localhost", iPAddress: <<127, 0, 0, 1>>]}

  # 6 MB: far more than the gateway and the sockets take, with either number of reads.
  @events 400
  @text String.duplicate(" w", 7_500)
  # `ssl` always reads in whole rounds, so with its own 100 the count is at least that.
  @most_reads 80

  test "a stopped client: few reads from the upstream, a pinned send buffer; it can read on to the end",
       ctx do
    # Whatever ran before in this VM: the composition itself must set it.
    Application.delete_env(:ssl, :internal_active_n)
    g = gateway!(ctx)
    sock = RawClient.connect!(g.port, [g.ca])
    auth = "Bearer " <> @token
    RawClient.send!(sock, RawClient.post("/v1/chat/completions", auth, body()))
    # The head, and then nothing more is read.
    {:ok, first} = :ssl.recv(sock, 0, @t)
    assert String.starts_with?(first, "HTTP/1.1 200")

    {:ok, {_, client}} = :ssl.sockname(sock)
    # Linux doubles the value it is given.
    assert :inet.getopts(port_to!(client), [:sndbuf]) ==
             {:ok, [sndbuf: 2 * %Limits{}.downstream_sndbuf]}

    reads = stopped!(port_to!(g.upstream))
    # The stream has not ended: the upstream still has events to send and cannot.
    refute_received {:holding, 1}
    assert reads <= @most_reads, "#{reads} reads from the upstream for a stopped client"

    # Reading less ahead loses nothing.
    assert_receive {:conn, 1, peer}
    rest = Task.async(fn -> receive(do: (:go -> RawClient.response!(sock, first))) end)
    :ok = :ssl.controlling_process(sock, rest.pid)
    send(rest.pid, :go)
    assert_receive {:holding, 1}, @t
    Peer.tell(%{1 => peer}, 1, [chunk(finish()), @last])
    response = Task.await(rest, @t)
    assert response.status == 200
    assert response.body == String.duplicate(event(), @events) <> finish()

    :ssl.close(sock)
    :ok = stop_supervised(:listener)
    assert C.stop(g.c) == :ok
  end

  # ── sockets ─────────────────────────────────────────────────────────────

  # The gateway's end of its one TCP connection to this port.
  defp port_to!(peer) do
    ports =
      for p <- Port.list(),
          Port.info(p, :name) == {:name, ~c"tcp_inet"},
          {:ok, {{127, 0, 0, 1}, ^peer}} <- [:inet.peername(p)],
          do: p

    assert [port] = ports
    port
  end

  # The number of reads, once `ssl` has let the socket go passive and has left it so for
  # half a second. While anyone wants data it is passive only for a moment.
  defp stopped!(port, last \\ nil, since \\ now(), until \\ now() + @t) do
    {:ok, [active: active]} = :inet.getopts(port, [:active])
    {:ok, [recv_cnt: reads]} = :inet.getstat(port, [:recv_cnt])
    now = now()

    cond do
      now > until -> flunk("still reading from the upstream after #{reads} reads")
      active != false or reads != last -> again(port, reads, now, until)
      now - since >= 500 -> reads
      true -> again(port, last, since, until)
    end
  end

  defp again(port, last, since, until) do
    receive do
    after
      10 -> stopped!(port, last, since, until)
    end
  end

  defp now, do: System.monotonic_time(:millisecond)

  # ── gateway ─────────────────────────────────────────────────────────────

  defp gateway!(%{tmp_dir: dir}) do
    pki = pki()
    stream = [@head] ++ List.duplicate(chunk(event()), @events) ++ [:hold]
    peer = Peer.start(pki, fn {1, 1} -> stream end)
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
    %{c: c, ca: pki.ca, upstream: peer.port, port: listen!(pki, c.http)}
  end

  # The gateway's own policy and TLS options; only the certificate comes from here and not
  # from the SNI callback. `Telelem.Serve.Listener` is not started: its fence would halt
  # this VM with a failed test.
  defp listen!(pki, http) do
    tls = Keyword.delete(Listener.tls_options(), :sni_fun)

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
