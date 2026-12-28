defmodule Telelem.WireH2FramingTest do
  @moduledoc """
  What the locked Mint does with HTTP/2 frames that nobody asked for, over real TLS on
  loopback. No code of telelem runs here, and telelem does not speak HTTP/2 yet. This is
  the property that keeping HTTP/2 connections would rest on, so that a Mint upgrade that
  breaks it fails here:

      a stray answer to a finished request never reaches the next one.

  Request A is complete. The upstream then sends the stray **in the gap**: after our last
  look at the kept connection and before it has request B. The order is forced, not timed:
  the stray is sent, then B, and Mint reads the stray only after it opened B.

  HTTP/1.1 has no numbers, so there the stray is B's answer (`docs/m2a-contracts.md`,
  "Bytes that nobody asked for"). The last tests show that control and the limit that
  HTTP/2 has too.

      scripts/mix test test/telelem/wire_h2_framing_test.exs --seed 0
  """
  use ExUnit.Case, async: false

  alias Telelem.Test.Wire.{H2Peer, Peer}

  @t 10_000
  # Each case runs a few times, on a new connection each.
  @repeats 3
  # Mint's first stream is 3. So A is 3, B is 5, and 7 is not open yet.
  @a 3
  @b 5
  @san {:Extension, {2, 5, 29, 17}, false, [dNSName: ~c"localhost", iPAddress: <<127, 0, 0, 1>>]}
  @text "STRAY"

  setup_all do
    opts = [digest: :sha256, key: {:namedCurve, :secp256r1}]

    %{server_config: server, client_config: client} =
      :public_key.pkix_test_data(%{
        server_chain: %{root: opts, peer: [{:extensions, [@san]} | opts]},
        client_chain: %{root: opts, peer: opts}
      })

    %{server: server, cas: client[:cacerts]}
  end

  # ── for the finished request ────────────────────────────────────────────

  for {name, stray} <- [
        {"a whole answer", H2Peer.answer(@a, @text)},
        {"data only", H2Peer.data(@a, @text)},
        {"data without an end", H2Peer.data(@a, @text, 0)},
        {"trailers", H2Peer.head(@a, "", 5)},
        {"a reset", H2Peer.reset(@a)}
      ] do
    @stray stray
    test "for the finished request, #{name}: dropped, B gets its own answer, the connection stays",
         ctx do
      for _ <- 1..@repeats do
        {conn, peer} = after_a!(ctx)
        {b, {:ok, conn, responses}} = gap(conn, peer, @stray)

        assert [{:status, ^b, 200}, {:headers, ^b, _}, {:data, ^b, "own 5"}, {:done, ^b}] =
                 responses

        assert Mint.HTTP.open?(conn)
      end
    end
  end

  test "for the finished request, a frame cut in two around B: dropped", ctx do
    answer = fn n -> if n == @a, do: own(n), else: "" end

    for _ <- 1..@repeats do
      {conn, peer} = after_a!(ctx, answer)
      <<first::binary-size(40), rest::binary>> = H2Peer.answer(@a, @text)
      # B is answered only behind the rest of the stray.
      {b, {:ok, _, responses}} = gap(conn, peer, first, rest <> own(@b))
      refute stray?(responses)
      assert body(responses, b) == "own 5"
    end
  end

  test "for the finished request, with a header that B's answer refers to: dropped, but read",
       ctx do
    # The stray adds entry 62 to the header table, and B's head uses it.
    answer = fn n ->
      if n == @a, do: own(n), else: H2Peer.head(n, <<0xBE>>) <> H2Peer.data(n, "own 5")
    end

    stray = H2Peer.head(@a, <<0x40, 6, "x-prov", 2, "p1">>) <> H2Peer.data(@a, @text)

    for _ <- 1..@repeats do
      {conn, peer} = after_a!(ctx, answer)
      {b, {:ok, _, responses}} = gap(conn, peer, stray)
      refute stray?(responses)
      assert body(responses, b) == "own 5"

      assert [[{"content-type", _}, {"x-prov", "p1"}]] =
               for({:headers, ^b, h} <- responses, do: h)
    end
  end

  # ── for a request that is not open ──────────────────────────────────────

  test "under the next number, read before B: the connection closes and B is not sent", ctx do
    for _ <- 1..@repeats do
      {conn, peer} = after_a!(ctx)
      :ok = H2Peer.tell(peer, H2Peer.answer(@b, @text))
      conn = protocol_error!(read(conn, make_ref()))
      assert {:error, _, _} = request(conn, "B")
      refute_received {:request, @b}
    end
  end

  for {name, stream} <- [{"a later number", 7}, {"a pushed number never promised", 2}] do
    @stream stream
    test "under #{name}, in the gap: the connection closes and B fails without stray bytes",
         ctx do
      for _ <- 1..@repeats do
        {conn, peer} = after_a!(ctx)
        {_, result} = gap(conn, peer, H2Peer.answer(@stream, @text))
        protocol_error!(result)
      end
    end
  end

  # ── what gets through ───────────────────────────────────────────────────

  # Not a wish. An upstream that answers early under exactly the next number gives a wrong
  # answer on purpose, and no protocol prevents that.
  test "KNOWN LIMIT, under B's own number, in the gap: it is B's answer", ctx do
    for _ <- 1..@repeats do
      {conn, peer} = after_a!(ctx)
      {b, {:ok, _, responses}} = gap(conn, peer, H2Peer.answer(@b, @text))
      assert body(responses, b) == @text
    end
  end

  test "control, HTTP/1.1 in the same gap: the stray is B's answer", ctx do
    for _ <- 1..@repeats do
      peer = Peer.start(ctx, fn {1, k} -> [http1("own #{k}")] end)
      {conn, a} = connect!(ctx, peer.port, [:http1]) |> request!("A")
      {:ok, conn, responses} = read(conn, a)
      assert body(responses, a) == "own 1"
      assert_receive {:conn, 1, pid}, @t
      conn = last_look!(conn)
      :ok = Peer.tell(%{1 => pid}, 1, [http1(@text)])
      {conn, b} = request!(conn, "B")
      {:ok, _, responses} = read(conn, b)
      assert body(responses, b) == @text
    end
  end

  # ── the choice of the protocol ──────────────────────────────────────────

  for {name, offer, module} <- [
        {"both: HTTP/2", [alpn_preferred_protocols: ["h2", "http/1.1"]], Mint.HTTP2},
        {"only HTTP/1.1: that", [alpn_preferred_protocols: ["http/1.1"]], Mint.HTTP1},
        {"nothing: HTTP/1.1", [], Mint.HTTP1}
      ] do
    @offer offer
    @module module
    test "one connect call offers both protocols, and the upstream takes #{name}", ctx do
      own = Keyword.take(ctx.server, [:cert, :key, :cacerts])
      {:ok, l} = :ssl.listen(0, [ip: {127, 0, 0, 1}, log_level: :none] ++ @offer ++ own)
      {:ok, {_, port}} = :ssl.sockname(l)

      pid =
        spawn(fn ->
          {:ok, t} = :ssl.transport_accept(l)
          {:ok, _} = :ssl.handshake(t, 5_000)
          receive do: (:never -> :ok)
        end)

      on_exit(fn -> Process.exit(pid, :kill) end)
      assert connect!(ctx, port, [:http1, :http2]).__struct__ == @module
    end
  end

  # ── the client: Mint in passive mode, armed by us, as telelem uses it ───

  defp connect!(ctx, port, protocols) do
    {:ok, conn} =
      Mint.HTTP.connect(:https, "127.0.0.1", port,
        mode: :passive,
        protocols: protocols,
        transport_opts: [
          cacerts: ctx.cas,
          verify: :verify_peer,
          versions: [:"tlsv1.3", :"tlsv1.2"],
          log_level: :none,
          nodelay: true,
          timeout: 5_000
        ]
      )

    conn
  end

  defp request(conn, body),
    do: Mint.HTTP.request(conn, "POST", "/", [{"content-type", "application/json"}], body)

  defp request!(conn, body) do
    {:ok, conn, ref} = request(conn, body)
    {conn, ref}
  end

  # Until `ref` ends or the connection fails. Keeps every response, whatever its ref.
  defp read(conn, ref, acc \\ []) do
    sock = Mint.HTTP.get_socket(conn)
    _ = :ssl.setopts(sock, active: :once)

    message =
      receive do
        {:ssl, ^sock, _} = m -> m
        {:ssl_closed, ^sock} = m -> m
        {:ssl_error, ^sock, _} = m -> m
      after
        @t -> flunk("nothing came; so far #{inspect(acc)}")
      end

    case Mint.HTTP.stream(conn, message) do
      {:ok, conn, responses} ->
        acc = acc ++ responses
        if {:done, ref} in responses, do: {:ok, conn, acc}, else: read(conn, ref, acc)

      {:error, conn, error, responses} ->
        {:error, conn, error, acc ++ responses}
    end
  end

  # A connection whose request A is complete, after the last look at it.
  defp after_a!(ctx, answer \\ &own/1) do
    peer = H2Peer.start(ctx, answer)
    {conn, a} = connect!(ctx, peer.port, [:http2]) |> request!("A")
    {:ok, conn, responses} = read(conn, a)
    assert body(responses, a) == "own 3"
    assert_receive {:request, @a}, @t
    {last_look!(conn), peer}
  end

  # Nothing but control frames is there. Leaves the socket passive.
  defp last_look!(conn) do
    sock = Mint.HTTP.get_socket(conn)
    :ok = :ssl.setopts(sock, active: :once)

    more =
      receive do
        {:ssl, ^sock, _} = m -> m
      after
        20 ->
          :ok = :ssl.setopts(sock, active: false)

          receive do
            {:ssl, ^sock, _} = m -> m
          after
            0 -> nil
          end
      end

    if more do
      {:ok, conn, []} = Mint.HTTP.stream(conn, more)
      last_look!(conn)
    else
      assert Mint.HTTP.open_request_count(conn) == 0
      conn
    end
  end

  # The stray leaves the upstream, then B is sent without another look.
  defp gap(conn, peer, stray, late \\ "") do
    :ok = H2Peer.tell(peer, stray)
    {conn, b} = request!(conn, "B")
    :ok = H2Peer.tell(peer, late)
    {b, read(conn, b)}
  end

  defp protocol_error!(result) do
    assert {:error, conn, %{reason: {:protocol_error, _}}, responses} = result
    refute stray?(responses)
    refute Mint.HTTP.open?(conn)
    assert_receive {:goaway, 1}, @t
    assert_receive :closed, @t
    conn
  end

  # ── bytes ───────────────────────────────────────────────────────────────

  defp own(n), do: H2Peer.answer(n, "own #{n}")

  defp http1(body) do
    "HTTP/1.1 200 OK\r\ntransfer-encoding: chunked\r\n\r\n" <>
      "#{Integer.to_string(byte_size(body), 16)}\r\n#{body}\r\n0\r\n\r\n"
  end

  defp body(responses, ref), do: for({:data, ^ref, d} <- responses, into: "", do: d)
  defp stray?(responses), do: inspect(responses, limit: :infinity) =~ @text
end
