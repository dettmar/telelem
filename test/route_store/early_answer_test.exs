for f <- ~w(store_lock boot_check foreground),
    do: Code.require_file("../../scripts/route-store/#{f}.ex", __DIR__)

defmodule RouteStore.EarlyAnswerTest do
  @moduledoc """
  On a route with `retry_failures`: when a send fails or times out, or its connection breaks,
  and an answer of any kind is there that the gateway has not read, the request is never sent to
  the backup. Without one it is, but for a break with a part of the request still queued. Through the shipped
  `RouteStore.Foreground.Composition`, over real TLS on loopback.

  The test itself plays the preferred deployment "a", so that it decides what has arrived when.
  "b" is a `Telelem.Test.Wire.Peer` that reports every body it gets.

  If the connect returns an error, nothing is sent to "a" and the request goes to the backup, also
  if "a" had answered by then. The error decides, not when "a" closed.

  Not covered: a kept connection that is found touched before the request (`wire_holder_test.exs`),
  and answers after the whole request (`refusal_retry_test.exs`).

      scripts/mix test test/route_store/early_answer_test.exs --seed 0
  """
  use ExUnit.Case, async: false

  alias RouteStore.Foreground.Composition, as: C
  alias Telelem.Ops.FileStore
  alias Telelem.Route.Revision
  alias Telelem.Sandbox.Bootstrap
  alias Telelem.Serve.{HTTP, ListenerSpec}
  alias Telelem.Test.Serve.{Box, RawClient, SwitchLog}
  alias Telelem.Test.Wire.Peer
  alias Telelem.Wire.Upstream

  @moduletag :tmp_dir
  @moduletag :capture_log
  @t 15_000
  @tenant "local"
  @route "chat"
  @token "synthetic-rehearsal-token-0001"
  @mib 1_048_576
  @stream "HTTP/1.1 200 OK\r\ncontent-type: text/event-stream\r\ntransfer-encoding: chunked\r\n\r\n"
  @san {:Extension, {2, 5, 29, 17}, false, [dNSName: ~c"localhost", iPAddress: <<127, 0, 0, 1>>]}

  # Never retried, also once they were read; and a 200 that is no stream.
  @never [200, 400, 404, 413, 422]
  # These are, but only if the gateway has read them.
  @failing [401, 429, 500, 503]

  # The writes fail: the answer and the end of the connection are there before the first one.
  # The coordinator is held until then, so the attempt cannot be faster. Nor can it be slower: "a"
  # answers only once the attempt asks for the permission to send. Before that the connect may still
  # return an error, and then the backup is right (the next test).
  for how <- [:reset, :close, :fin, :notify],
      {bytes, long} <- [{900_000, false}, {2 * @mib, true}] do
    @how how
    @bytes bytes
    @long long
    test "answered before the request is written, then #{how}, #{bytes} bytes: the write fails, and nothing is sent again",
         ctx do
      g = gateway!(ctx, long: @long)

      for status <- [nil | @never ++ @failing] do
        home!(g)
        {client, t} = accepted!(g, body(@bytes))
        [{_, coordinator, _, _}] = DynamicSupervisor.which_children(g.c.tree.coordinators)
        :ok = :sys.suspend(coordinator)
        up = handshake!(t)
        until!(fn -> asked?(coordinator) end)
        if status, do: answer!(up, status)
        ends!(up, @how)
        # The gateway's end has read all of it and is closed, or knows of the end.
        until!(fn -> :erlang.port_info(up.near) == :undefined end)
        :ok = :sys.resume(coordinator)
        # The control: no answer, so the backup.
        want = if status == nil, do: {200, [@bytes]}, else: {502, []}
        assert {status, result(client)} == {status, want}
      end

      stopped!(g)
    end
  end

  # The attempt is held in its connect until the answer and the end are there. OTP then refuses the
  # options that the connect still sets, so the connect returns an error, and the answer is lost.
  # The attempt never had the permission to send, so the backup's is the only send.
  for how <- [:reset, :close, :fin, :notify] do
    @how how
    test "answered before the connect is done, then #{how}: the connect returns an error, and only the backup is sent the request",
         ctx do
      g = gateway!(ctx, [])

      for status <- [nil | @never ++ @failing] do
        home!(g)
        {client, t} = accepted!(g, body(900_000))
        hello!(t)
        [attempt] = attempts()
        true = :erlang.suspend_process(attempt)
        up = handshake!(t)
        if status, do: answer!(up, status)
        ends!(up, @how)
        until!(fn -> :erlang.port_info(up.near) == :undefined end)
        true = :erlang.resume_process(attempt)
        raw = Task.await(client, @t)
        assert {status, status(raw), arrivals()} == {status, 200, [900_000]}

        assert [
                 {"ingress", 0, nil, "none"},
                 {"attempt_failed", 1, "a", "none"},
                 {"dispatch", 2, "b", "possible"} | _
               ] = events!(g, raw)
      end

      stopped!(g)
    end
  end

  # OTP drops an answer that the kernel has when a write fails, so here nobody can say whether
  # there was one. The first row is what the gateway then sees every time; in the second one
  # it reads the answer first in most rounds, and either way there must be no second send.
  for {name, statuses} <- [{"with no answer", [nil]}, {"right after an answer", @never}],
      {bytes, long} <- [{900_000, false}, {12 * @mib, true}] do
    @statuses statuses
    @bytes bytes
    @long long
    test "a reset #{name}, with a part of the #{bytes} bytes still queued: never the backup",
         ctx do
      g = gateway!(ctx, long: @long)

      for status <- @statuses, _ <- 1..5 do
        home!(g)
        {client, t} = accepted!(g, body(@bytes))
        up = handshake!(t)
        until!(fn -> pend(up.near) > 0 end)
        if status, do: answer!(up, status)
        ends!(up, :reset)
        assert {status, result(client)} == {status, {502, []}}
      end

      stopped!(g)
    end
  end

  for {bytes, long} <- [{900_000, false}, {12 * @mib, true}] do
    @bytes bytes
    @long long
    test "control: a reset once all of the #{bytes} bytes have left: the backup, as after any broken connection",
         ctx do
      g = gateway!(ctx, long: @long)
      {client, t} = accepted!(g, body(@bytes))
      up = handshake!(t)
      until!(fn -> pend(up.near) > 0 end)
      :ok = :inet.setopts(up.port, active: true)
      # The TLS process is still suspended and only collects.
      until!(fn -> pend(up.near) == 0 end)
      # The attempt looks at its queue every 20 ms.
      Process.sleep(500)
      ends!(up, :reset)
      assert result(client) == {200, [@bytes]}
      stopped!(g)
    end
  end

  # An interim answer and the final one wait in the attempt's mailbox when the time to send is
  # over: it reads the first, then looks at the clock.
  test "a send that times out with something delivered and not read yet: nothing is sent again",
       ctx do
    g = gateway!(ctx, limits: %{send_timeout_ms: 300})

    sse = "content-type: text/event-stream\r\ntransfer-encoding: chunked\r\n\r\n"

    for bytes <-
          Enum.map(@never ++ @failing, &answer/1) ++
            ["H", "busy", "HTTP/1.1 413 No\r\n", "HTTP/1.1 200 OK\r\n" <> sse, nil] do
      home!(g)
      {client, t} = accepted!(g, body(900_000))
      up = handshake!(t)
      until!(fn -> pend(up.near) > 0 end)
      [attempt] = attempts()
      true = :erlang.suspend_process(attempt)
      :ok = :ssl.send(up.s, "HTTP/1.1 103 Early\r\n\r\n")
      until!(fn -> delivered(attempt) == 1 end)
      if bytes, do: :ok = :ssl.send(up.s, bytes)
      until!(fn -> delivered(attempt) == if(bytes, do: 2, else: 1) end)
      Process.sleep(400)
      assert pend(up.near) > 0
      true = :erlang.resume_process(attempt)
      # The control: only the interim answer, so the backup.
      want = if bytes, do: {504, []}, else: {200, [900_000]}
      assert {bytes, result(client)} == {bytes, want}
      ends!(up, :reset)
    end

    stopped!(g)
  end

  # ── the preferred deployment, played by the test ────────────────────────

  # A client's request, and the connection that the gateway opens for it.
  defp accepted!(g, body) do
    client = Task.async(fn -> chat!(g, body) end)
    {:ok, t} = :ssl.transport_accept(g.listen, @t)
    {client, t}
  end

  # Waits until the gateway has sent its ClientHello. A connection can be accepted before the attempt
  # has started TLS on it; from here on the TLS process needs the attempt for nothing.
  defp hello!(t) do
    {:ok, here} = :inet.sockname(elem(t, 1))
    {:ok, peer} = :inet.peername(elem(t, 1))

    until!(fn ->
      Enum.any?(Port.list(), fn p ->
        :inet.sockname(p) == {:ok, peer} and :inet.peername(p) == {:ok, here} and
          match?({:ok, [send_oct: n]} when n > 0, :inet.getstat(p, [:send_oct]))
      end)
    end)
  end

  # Reads nothing after the handshake. `near` is the gateway's end, in the same VM.
  defp handshake!(t) do
    {:ok, s} = :ssl.handshake(t, @t)
    true = s |> elem(2) |> :erlang.suspend_process()
    port = elem(s, 1)
    :ok = :inet.setopts(port, active: false)
    {:ok, peer} = :inet.peername(port)
    [near] = for p <- Port.list(), :inet.sockname(p) == {:ok, peer}, do: p
    %{s: s, port: port, near: near}
  end

  defp answer!(up, status), do: :ok = :ssl.send(up.s, answer(status))

  defp answer(status),
    do: "HTTP/1.1 #{status} No\r\ncontent-type: application/json\r\ncontent-length: 2\r\n\r\n{}"

  defp ends!(up, :reset) do
    :ok = :inet.setopts(up.port, linger: {true, 0})
    Process.exit(up.port, :kill)
  end

  defp ends!(up, :close), do: :ok = :gen_tcp.close(up.port)
  defp ends!(up, :fin), do: :ok = :gen_tcp.shutdown(up.port, :write)

  defp ends!(up, :notify) do
    true = :erlang.resume_process(elem(up.s, 2))
    # It waits for the gateway to close too.
    spawn(fn -> :ssl.close(up.s) end)
  end

  defp attempts do
    for p <- Process.list(),
        Process.info(p, :initial_call) == {:initial_call, {Upstream, :guarded, 1}},
        do: p
  end

  # Whether the attempt waits for the permission to send: it is connected and armed by then. Only
  # while the coordinator is suspended, for the question stays in its mailbox.
  defp asked?(coordinator) do
    {:messages, ms} = Process.info(coordinator, :messages)
    Enum.any?(ms, &match?({:"$gen_call", _, {:begin_dispatch, :primary, _}}, &1))
  end

  defp delivered(attempt) do
    {:messages, ms} = Process.info(attempt, :messages)
    Enum.count(ms, &match?({:ssl, _, _}, &1))
  end

  defp pend(port) do
    case :inet.getstat(port, [:send_pend]) do
      {:ok, [send_pend: n]} -> n
      _ -> 0
    end
  end

  # ── the client and the backup ───────────────────────────────────────────

  # The client's status, and the size of each body that the backup got.
  defp result(client), do: {client |> Task.await(@t) |> status(), arrivals()}

  defp chat!(g, body) do
    sock = RawClient.connect!(g.port, [g.ca])
    close = [{"connection", "close"}]

    RawClient.send!(
      sock,
      RawClient.post("/v1/chat/completions", "Bearer " <> @token, body, close)
    )

    raw = RawClient.until_closed!(sock)
    :ssl.close(sock)
    raw
  end

  # The receipt of the request with this answer.
  defp events!(g, raw) do
    {:ok, %{headers: headers}} = RawClient.parse(raw)
    {_, id} = List.keyfind(headers, "x-telelem-rid", 0)
    sock = RawClient.connect!(g.port, [g.ca])
    auth = [{"authorization", "Bearer " <> @token}, {"connection", "close"}]
    RawClient.send!(sock, RawClient.request("GET", "/v1/receipts/" <> id, auth))
    {:ok, %{status: 200, body: body}} = sock |> RawClient.until_closed!() |> RawClient.parse()
    :ssl.close(sock)

    for e <- JSON.decode!(body)["events"],
        do: {e["kind"], e["attempt"], e["deployment_id"], e["exposure"]}
  end

  defp body(n), do: String.pad_trailing("marker-#{System.unique_integer([:positive])}", n, "x")
  defp status(raw), do: with({:ok, r} <- RawClient.parse(raw), do: r.status)

  defp arrivals do
    receive do
      {:b, {:request, _, _, body}} -> [byte_size(body) | arrivals()]
    after
      0 -> []
    end
  end

  # ── gateway ─────────────────────────────────────────────────────────────

  defp home!(g), do: SwitchLog.put(g.c.switch, 1, &SwitchLog.home/1)

  # TCP_MAXSEG: segments as on an ordinary network. With those of loopback, the gateway's kernel
  # takes a body of 1 MiB at once.
  defp listen(pki) do
    opts = [{:raw, 6, 2, <<1460::native-32>>}, ip: {127, 0, 0, 1}, mode: :binary, active: false]
    opts = opts ++ [recbuf: 4096, log_level: :none]
    {:ok, l} = :ssl.listen(0, opts ++ Keyword.take(pki.server, [:cert, :key]))
    on_exit(fn -> :ssl.close(l) end)
    {:ok, {_, port}} = :ssl.sockname(l)
    {l, port}
  end

  # Options: `long`, and `limits` to replace some of `Telelem.Wire.Limits`.
  defp gateway!(%{tmp_dir: dir}, opts) do
    dir = Path.join(dir, "#{System.unique_integer([:positive])}")
    pki = pki()
    b = Peer.start(pki, fn _ -> whole() end, &{:b, &1}).port
    {listen, a} = listen(pki)
    ports = %{"a" => a, "b" => b}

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
        deadline_ms: if(opts[:long], do: 600_000, else: 30_000),
        max_attempts: 2,
        retry_failures: true
      )

    :ok = FileStore.provision(store_dir, @tenant, rev)

    {:ok, store} =
      FileStore.start(
        name: :"telelem_early_answer_#{System.unique_integer([:positive])}",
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

    auth = {:bearer_sha256, :crypto.hash(:sha256, @token)}
    spec = %{store: store, tenant: @tenant, route: @route, bindings: bindings, auth: auth}
    {:ok, c} = C.start(Map.put(spec, :limits, Box.limits()))
    on_exit(fn -> C.stop(c) end)
    c = update_in(c.http.primary.limits, &struct!(&1, opts[:limits] || %{}))
    %{c: c, ca: pki.ca, listen: listen, port: listen!(pki, c.http)}
  end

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

  defp whole, do: [@stream, chunk(all("answer")), "0\r\n\r\n"]

  defp all(text), do: event(text) <> sse(%{}, "stop") <> "data: [DONE]\n\n"
  defp chunk(b), do: Integer.to_string(byte_size(b), 16) <> "\r\n" <> b <> "\r\n"
  defp event(text), do: sse(%{"content" => text}, nil)

  defp sse(delta, finish) do
    choice = %{"index" => 0, "delta" => delta, "finish_reason" => finish}
    "data: " <> JSON.encode!(%{"choices" => [choice]}) <> "\n\n"
  end

  # Bounded re-reads; no sleep.
  defp until!(f, until \\ System.monotonic_time(:millisecond) + @t) do
    cond do
      f.() -> :ok
      System.monotonic_time(:millisecond) >= until -> flunk("not reached in time")
      true -> until!(f, until)
    end
  end
end
