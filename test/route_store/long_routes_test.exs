for f <- ~w(store_lock boot_check foreground),
    do: Code.require_file("../../scripts/route-store/#{f}.ex", __DIR__)

defmodule RouteStore.LongRoutesTest do
  @moduledoc """
  The time limits of the shipped `RouteStore.Foreground.Composition`, on long routes (a
  deadline above 60 s) and on others, end to end over real TLS on loopback:

      raw TLS client --> Bandit with the `ListenerSpec` policy --> the composition's own
      HTTP options --> guarded attempt --> scripted TLS upstreams "a" (preferred) and "b"

  The limits are minutes long. One test pins the shipped values; the others run the same
  composition with those numbers replaced by some hundred milliseconds, one at a time, and
  leave the rest as shipped. So what ends a request is the limit under test: the next one
  is 30 s or more away.

  Every body is unique, and the upstreams report each one that they get. No body may arrive
  twice, over both upstreams together.

  Not covered: a wait of minutes in real time, a real provider, and the real SDK.

      scripts/mix test test/route_store/long_routes_test.exs --seed 0
  """
  use ExUnit.Case, async: false

  alias RouteStore.Foreground.Composition, as: C
  alias Telelem.Ops.FileStore
  alias Telelem.Route.Revision
  alias Telelem.Sandbox.Bootstrap
  alias Telelem.Serve.{HTTP, ListenerSpec}
  alias Telelem.Test.Serve.{RawClient, SwitchLog}
  alias Telelem.Test.Wire.Peer

  @moduletag :tmp_dir
  @t 10_000
  @tenant "local"
  @route "chat"
  @token "synthetic-rehearsal-token-0001"
  @long 3_900_000
  # More than the kernel takes for an upstream that does not read. A body of the shipped
  # 1 MiB can fit into its buffers.
  @large 12 * 1024 * 1024
  # Far below the next limit, far above what a slow machine needs.
  @soon 8_000
  @head "HTTP/1.1 200 OK\r\ncontent-type: text/event-stream\r\ntransfer-encoding: chunked\r\n\r\n"
  @last "0\r\n\r\n"
  @comment ": still here\n\n"
  @san {:Extension, {2, 5, 29, 17}, false, [dNSName: ~c"localhost", iPAddress: <<127, 0, 0, 1>>]}

  test "the shipped numbers", ctx do
    g = gateway!(ctx, @long, %{})
    %{ingress: ingress, limits: limits} = g.c.http.primary
    assert ingress.deadline_ceiling_ms == 65 * 60_000
    assert ingress.body_ms == 60_000
    assert limits.send_timeout_ms == 30_000
    assert limits.first_output_ms == 10 * 60_000
    assert limits.silence_ms == 5 * 60_000
    assert limits.response_timeout_ms == 30_000
    stopped!(g)
  end

  # ── until the first output ──────────────────────────────────────────────

  test "long: heartbeats and events without output do not extend the wait for the first output",
       ctx do
    g = gateway!(ctx, @long, %{first_output_ms: 600})

    for beat <- [@comment, sse(%{"role" => "assistant"}, nil), sse(%{"content" => ""}, nil)] do
      script(g, [@head, :hold])
      {ms, raw} = timed(fn -> beaten!(g, beat) end)
      assert %{status: 504} = r = parsed(raw)
      assert RawClient.values(r, "x-should-retry") == ["false"]
      assert ms in 600..@soon
      assert {"failed", ["ingress", "dispatch", "terminal"]} = receipt!(g, raw)
    end

    once!(g)
    stopped!(g)
  end

  test "long: an upstream that says nothing, or never ends its error, meets the same limit",
       ctx do
    g = gateway!(ctx, @long, %{first_output_ms: 400, response_timeout_ms: 50})

    for steps <- [[:hold], ["HTTP/1.1 500 Oops\r\ncontent-length: 9\r\n\r\n{", :hold]] do
      script(g, steps)
      {ms, raw} = timed(fn -> chat!(g) end)
      assert %{status: 504} = parsed(raw)
      assert ms in 400..@soon
    end

    once!(g)
    stopped!(g)
  end

  test "long: held events that fill the attempt do not stop the wait for the first output",
       ctx do
    g = gateway!(ctx, @long, %{first_output_ms: 500})
    # More than high_water, without any output: the attempt stops reading.
    big = chunk(sse(%{"role" => String.duplicate("r", 40_000)}, nil))
    script(g, [@head] ++ List.duplicate(big, 8) ++ [:hold])
    {ms, raw} = timed(fn -> chat!(g) end)
    assert %{status: 504} = parsed(raw)
    assert ms in 500..@soon
    once!(g)
    stopped!(g)
  end

  # ── after it ────────────────────────────────────────────────────────────

  test "long: after the first output only output counts, and a silent stream is cut", ctx do
    g = gateway!(ctx, @long, %{silence_ms: 600})

    for beat <- [nil, @comment, sse(%{}, nil)] do
      script(g, [@head, chunk(event("one")), :hold])
      {ms, raw} = timed(fn -> if beat, do: beaten!(g, beat), else: chat!(g) end)
      assert raw =~ "one"
      refute raw =~ "[DONE]"
      assert RawClient.parse(raw) == :more
      assert ms in 600..@soon
      assert {"incomplete", _} = receipt!(g, raw)
    end

    once!(g)
    stopped!(g)
  end

  test "long: output now and then keeps the stream alive past both limits", ctx do
    g = gateway!(ctx, @long, %{first_output_ms: 900, silence_ms: 900, response_timeout_ms: 50})
    script(g, [@head, :hold])

    {ms, raw} =
      timed(fn ->
        with_peer!(g, fn conns, n ->
          for i <- 1..8 do
            pause(250)
            Peer.tell(conns, n, [chunk(event("t#{i}")), :hold])
          end

          Peer.tell(conns, n, [chunk(sse(%{}, "stop") <> "data: [DONE]\n\n"), @last])
        end)
      end)

    assert ms >= 2_000
    assert %{status: 200, body: body} = parsed(raw)
    for i <- 1..8, do: assert(body =~ "t#{i}")
    assert body =~ "[DONE]"
    assert {"done", _} = receipt!(g, raw)
    once!(g)
    stopped!(g)
  end

  test "long: time in which the client does not read is not the upstream's silence", ctx do
    g = gateway!(ctx, @long, %{silence_ms: 500})
    # More than every buffer on the way holds.
    text = String.duplicate("x", 30_000)
    events = List.duplicate(chunk(event(text)), 700)
    script(g, [@head] ++ events ++ [chunk(all("end")), @last])

    sock = RawClient.connect!(g.port, [g.ca])
    RawClient.send!(sock, post(unique()))
    assert {:ok, first} = :ssl.recv(sock, 0, @t)
    pause(2_000)
    raw = RawClient.until_closed!(sock, first)
    assert %{status: 200, body: body} = parsed(raw)
    assert byte_size(body) > 700 * 30_000
    assert String.ends_with?(body, "data: [DONE]\n\n")
    once!(g)
    stopped!(g)
  end

  # Bytes that are no part of an event yet. Over `high_water` of them, so the attempt stops
  # reading, and nothing waits for the client.
  for {part, start} <- [{"chunk header", "5;"}, {"trailer", "0\r\nx-part: "}] do
    test "long: an unfinished #{part} that fills the attempt after output does not stop the silence limit",
         ctx do
      g = gateway!(ctx, @long, %{silence_ms: 600})
      part = unquote(start) <> String.duplicate("e", 200_000)
      script(g, [@head, chunk(event("one")), part, :hold])
      {ms, raw} = timed(fn -> chat!(g) end)
      assert raw =~ "one"
      assert RawClient.parse(raw) == :more
      assert ms in 600..@soon
      assert {"incomplete", _} = receipt!(g, raw)
      once!(g)
      stopped!(g)
    end
  end

  # ── other routes ────────────────────────────────────────────────────────

  test "60 s is not a long route: any byte counts, silence is response_timeout_ms, and the switch is asked",
       ctx do
    limits = %{first_output_ms: 100, silence_ms: 100, response_timeout_ms: 700}
    g = gateway!(ctx, 60_000, limits)

    # Heartbeats for longer than each limit, before the first output and after it.
    script(g, [@head, :hold])

    raw =
      with_peer!(g, fn conns, n ->
        beat = fn -> for _ <- 1..6, do: beat!(conns, n, @comment, 200) end
        beat.()
        Peer.tell(conns, n, [chunk(event("one")), :hold])
        beat.()
        Peer.tell(conns, n, [chunk(all("two")), @last])
      end)

    assert %{status: 200, body: body} = parsed(raw)
    assert body =~ "one" and body =~ "two"
    assert SwitchLog.reports(g.log) == [:choose, :output, :complete]

    script(g, [@head, :hold])
    {ms, raw} = timed(fn -> chat!(g) end)
    assert %{status: 504} = parsed(raw)
    assert ms in 700..@soon
    once!(g)
    stopped!(g)
  end

  # ── sending and reading the request ─────────────────────────────────────

  for {name, deadline, lane} <- [
        {"long, silent", @long, :deaf},
        {"long, heartbeats", @long, :deaf_beating},
        {"other, heartbeats", 60_000, :deaf_beating}
      ] do
    test "#{name}: an upstream that does not read ends the request at send_timeout_ms",
         ctx do
      g = gateway!(ctx, unquote(deadline), %{send_timeout_ms: 500}, a: unquote(lane))
      body = unique() <> String.duplicate("x", @large - 100)
      {ms, raw} = timed(fn -> chat!(g, body) end)
      assert %{status: 504} = r = parsed(raw)
      assert RawClient.values(r, "x-should-retry") == ["false"]
      assert ms in 500..@soon
      assert {"failed", ["ingress", "dispatch", "terminal"]} = receipt!(g, raw)
      # One connection, and no backup.
      assert_received :deaf_connection
      refute_received :deaf_connection
      assert arrivals() == []
      stopped!(g)
    end
  end

  test "other, with retry_failures: an upstream that does not read: the backup has the whole request, once",
       ctx do
    g = gateway!(ctx, 60_000, %{send_timeout_ms: 500}, a: :deaf, retry: true)
    body = unique() <> String.duplicate("x", @large - 100)
    {ms, raw} = timed(fn -> chat!(g, body) end)
    assert %{status: 200} = parsed(raw)
    # What is still queued for the first one is given up at once, and not after 5 s.
    assert ms in 500..4_500

    assert {"done", ["ingress", "dispatch", "attempt_failed", "dispatch", "commit", "terminal"]} =
             receipt!(g, raw)

    assert_received :deaf_connection
    refute_received :deaf_connection
    assert [{^body, :b}] = arrivals()
    stopped!(g)
  end

  test "other: one heartbeat just before send_timeout_ms does not put the limit off", ctx do
    limits = %{send_timeout_ms: 800, response_timeout_ms: 5_000}
    g = gateway!(ctx, 60_000, limits, a: :deaf_one_beat)
    body = unique() <> String.duplicate("x", @large - 100)
    {ms, raw} = timed(fn -> chat!(g, body) end)
    assert %{status: 504} = parsed(raw)
    # The heartbeat comes after 500 ms or more, so the other limit is past 5.5 s.
    assert ms in 800..4_500
    assert {"failed", ["ingress", "dispatch", "terminal"]} = receipt!(g, raw)
    assert_received :deaf_connection
    refute_received :deaf_connection
    stopped!(g)
  end

  test "other: a look at the queue that finds it empty does not extend the wait for a byte",
       ctx do
    limits = %{send_timeout_ms: 2_500, response_timeout_ms: 3_000}
    g = gateway!(ctx, 60_000, limits, a: :late_reader)
    body = unique() <> String.duplicate("x", @large - 100)
    {ms, raw} = timed(fn -> chat!(g, body) end)
    assert %{status: 504} = parsed(raw)
    # A wait that began again at the look would end after 5.5 s.
    assert ms in 3_000..5_000
    assert_receive {:read, n} when n > @large - 100, @t
    stopped!(g)
  end

  test "a body that comes slowly ends at body_ms in all, not per receive, and nothing is sent",
       ctx do
    g = gateway!(ctx, @long, %{}, [], 600)
    sock = RawClient.connect!(g.port, [g.ca])
    request = post(unique() <> String.duplicate("y", 400))
    {start, rest} = :erlang.split_binary(request, byte_size(request) - 400)
    t0 = now()
    RawClient.send!(sock, start)

    dripper =
      Task.async(fn ->
        for <<b <- rest>>, reduce: :ok do
          :ok ->
            pause(50)
            :ssl.send(sock, <<b>>)

          closed ->
            closed
        end
      end)

    raw = RawClient.until_closed!(sock)
    assert %{status: 408} = parsed(raw)
    assert (now() - t0) in 600..@soon
    Task.shutdown(dripper, :brutal_kill)
    assert arrivals() == []
    stopped!(g)
  end

  # ── the switch and the backup ───────────────────────────────────────────

  test "long: the switch is never asked, however often the preferred deployment fails", ctx do
    g = gateway!(ctx, @long, %{})
    script(g, ["HTTP/1.1 500 Oops\r\ncontent-length: 2\r\n\r\n{}"])
    for _ <- 1..12, do: assert(%{status: 502} = parsed(chat!(g)))
    assert SwitchLog.take(g.log) == []
    assert Enum.frequencies_by(arrivals(), &elem(&1, 1)) == %{a: 12}
    once!(g)
    stopped!(g)
  end

  test "long, with retry_failures: a broken connection goes to the backup, a time limit does not",
       ctx do
    g = gateway!(ctx, @long, %{first_output_ms: 300}, retry: true)
    script(g, [:close])
    raw = chat!(g)
    assert %{status: 502} = r = parsed(raw)
    assert RawClient.values(r, "x-should-retry") == ["false"]
    assert {"failed", kinds} = receipt!(g, raw)
    assert kinds == ["ingress", "dispatch", "attempt_failed", "dispatch", "terminal"]
    assert [{body, :a}, {body, :b}] = Enum.sort_by(arrivals(), &elem(&1, 1))

    script(g, [@head, :hold])
    raw = chat!(g)
    assert %{status: 504} = parsed(raw)
    assert {"failed", ["ingress", "dispatch", "terminal"]} = receipt!(g, raw)
    assert length(arrivals()) == 3
    stopped!(g)
  end

  test "long: a refused connect still goes to the backup, once", ctx do
    g = gateway!(ctx, @long, %{}, a: :refusing)
    raw = chat!(g)
    assert %{status: 200} = parsed(raw)

    assert {"done", ["ingress", "connect_refused", "dispatch", "commit", "terminal"]} =
             receipt!(g, raw)

    assert [{_, :b}] = arrivals()
    assert SwitchLog.take(g.log) == []
    stopped!(g)
  end

  # ── stop ────────────────────────────────────────────────────────────────

  test "a stop does not wait for long answers: silent, streaming or still being sent", ctx do
    g = gateway!(ctx, @long, %{}, b: :deaf)
    script(g, [@head, chunk(event("one")), :hold])
    streaming = Task.async(fn -> chat!(g) end)
    assert_receive {:a, {:holding, _}}, @t
    script(g, [:hold])
    silent = Task.async(fn -> chat!(g) end)
    assert_receive {:a, {:holding, _}}, @t

    # Straight to the deaf one.
    only_b = put_in(g.c.http.primary.ingress.bindings.fixture_targets, only_b(g))
    port = listen!(g.pki, only_b.c.http, :only_b)
    body = unique() <> String.duplicate("x", @large - 100)
    sending = Task.async(fn -> chat!(%{g | port: port}, body) end)
    assert_receive :deaf_connection, @t
    pause(300)

    {ms, _} = timed(fn -> C.stop(g.c) end)
    # The store's close, at most 5 s, comes on top.
    assert ms < 5_000

    for task <- [streaming, silent, sending], do: Task.shutdown(task, :brutal_kill)
    once!(g)
  end

  # ── requests ────────────────────────────────────────────────────────────

  defp chat!(g, body \\ nil) do
    sock = RawClient.connect!(g.port, [g.ca])
    RawClient.send!(sock, post(body || unique()))
    raw = RawClient.until_closed!(sock)
    :ssl.close(sock)
    raw
  end

  # A request, while `fun` tells the upstream's connection what to send.
  defp with_peer!(g, fun) do
    client = Task.async(fn -> chat!(g) end)
    assert_receive {:a, {:holding, n}}, @t
    fun.(conns(), n)
    Task.await(client, 2 * @t)
  end

  # The same, with `beat` every 100 ms until the request has ended.
  defp beaten!(g, beat) do
    client = Task.async(fn -> chat!(g) end)
    assert_receive {:a, {:holding, n}}, @t
    beat_until_done(client, conns(), n, beat)
  end

  defp beat_until_done(client, conns, n, beat) do
    case Task.yield(client, 100) do
      {:ok, raw} ->
        raw

      nil ->
        send(Map.fetch!(conns, n), {:steps, self(), make_ref(), [chunk(beat), :hold]})
        beat_until_done(client, conns, n, beat)
    end
  end

  defp beat!(conns, n, beat, ms) do
    pause(ms)
    Peer.tell(conns, n, [chunk(beat), :hold])
  end

  defp post(body) do
    close = [{"connection", "close"}]
    RawClient.post("/v1/chat/completions", "Bearer " <> @token, body, close)
  end

  defp unique, do: "marker-#{System.unique_integer([:positive])}"

  defp parsed(raw) do
    assert {:ok, response} = RawClient.parse(raw)
    response
  end

  # {outcome, kinds} of the complete receipt.
  defp receipt!(g, raw) do
    assert [_, id] = Regex.run(~r/\r\nx-telelem-rid: ([A-Za-z0-9_-]+)\r\n/i, raw)
    sock = RawClient.connect!(g.port, [g.ca])
    auth = [{"authorization", "Bearer " <> @token}]
    RawClient.send!(sock, RawClient.request("GET", "/v1/receipts/" <> id, auth))
    assert %{status: 200, body: body} = parsed(RawClient.until_closed!(sock))
    r = JSON.decode!(body)
    assert r["completeness"] == "complete"
    {r["observed_outcome"], for(e <- r["events"], do: e["kind"])}
  end

  # ── what the upstreams saw ──────────────────────────────────────────────

  defp once!(_g) do
    bodies = for {body, _lane} <- arrivals(), do: body
    assert bodies != []
    assert bodies == Enum.uniq(bodies)
  end

  # Leaves the messages, so that a later call sees everything again.
  defp arrivals do
    {:messages, ms} = Process.info(self(), :messages)
    for {lane, {:request, _, _, body}} <- ms, do: {body, lane}
  end

  defp conns do
    {:messages, ms} = Process.info(self(), :messages)
    for {:a, {:conn, n, pid}} <- ms, into: %{}, do: {n, pid}
  end

  # ── gateway ─────────────────────────────────────────────────────────────

  # What both lanes do with their next requests.
  defp script(g, steps), do: true = :ets.insert(g.does, {:steps, steps})

  # `limits` replaces fields of `Telelem.Wire.Limits`. `lanes`: `:refusing` for one that
  # refuses every connect; the others are at `deaf_port/2`. `retry: true` in there is the
  # route's `retry_failures`.
  defp gateway!(%{tmp_dir: dir}, deadline_ms, limits, lanes \\ [], body_ms \\ nil) do
    {retry, lanes} = Keyword.pop(lanes, :retry, false)
    pki = pki()
    does = :ets.new(:does, [:public])
    :ets.insert(does, {:steps, [@head, chunk(all("answer")), @last]})

    ports =
      for lane <- [:a, :b], into: %{} do
        port =
          case lanes[lane] do
            :refusing ->
              refusing_port()

            deaf when deaf != nil ->
              deaf_port(pki, deaf)

            nil ->
              Peer.start(pki, fn _ -> :ets.lookup_element(does, :steps, 2) end, &{lane, &1}).port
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
        deadline_ms: deadline_ms,
        max_attempts: 2,
        retry_failures: retry
      )

    :ok = FileStore.provision(store_dir, @tenant, rev)

    {:ok, store} =
      FileStore.start(
        name: :telelem_long_routes_store,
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
        for(
          {lane, port} <- ports,
          into: %{},
          do: {lane, %{"host" => "127.0.0.1", "port" => port, "ca_pem" => ca_pem}}
        ),
      "sandbox_store_root" => store_dir,
      "sandbox_signer_ref" => "sandbox:local-fixture"
    }

    {:ok, bindings} = Bootstrap.from_map(doc, fixture_root: fx, sandbox_root: sb)
    auth = {:bearer_sha256, :crypto.hash(:sha256, @token)}
    spec = %{store: store, tenant: @tenant, route: @route, bindings: bindings, auth: auth}
    {:ok, c} = C.start(Map.put(spec, :limits, Telelem.Test.Serve.Box.limits()))
    on_exit(fn -> C.stop(c) end)

    c = update_in(c.http.primary.limits, &struct!(&1, limits))
    deaf? = Enum.any?(lanes, fn {_, does} -> does != :refusing end)
    c = if deaf?, do: large_bodies(c), else: c
    c = if body_ms, do: put_in(c.http.primary.ingress.body_ms, body_ms), else: c

    %{
      c: c,
      pki: pki,
      ca: pki.ca,
      does: does,
      log: SwitchLog.start(c.switch),
      port: listen!(pki, c.http, :listener)
    }
  end

  defp large_bodies(c) do
    c = put_in(c.http.primary.limits.max_request_body, @large)
    c = put_in(c.http.primary.ingress.max_body_bytes, @large)
    put_in(c.http.max_body, @large)
  end

  defp only_b(g), do: Map.take(g.c.http.primary.ingress.bindings.fixture_targets, ["b"])

  # The gateway's own policy. `Telelem.Serve.Listener` is not used: its fence would halt
  # this VM with a failed test.
  defp listen!(pki, http, id) do
    options =
      ListenerSpec.options(512)
      |> Keyword.update!(:thousand_island_options, fn policy ->
        Keyword.put(policy, :transport_options, Keyword.take(pki.server, [:cert, :key]))
      end)
      |> Keyword.merge(plug: {&HTTP.call/2, http}, ip: {127, 0, 0, 1}, port: 0)

    {:ok, {_, port}} =
      %{id: id, start: {Bandit, :start_link, [options]}, restart: :temporary}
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

  # Completes each handshake and reads nothing after it.
  #
  #   * `:deaf`: nor does it send anything.
  #   * `:deaf_beating`: it starts an answer all the same, and sends a comment every 100 ms.
  #   * `:deaf_one_beat`: the same with a single comment, after 500 ms.
  #   * `:late_reader`: after 400 ms it does read all of the request, and says nothing.
  defp deaf_port(pki, does) do
    test = self()
    opts = [ip: {127, 0, 0, 1}, mode: :binary, active: false, log_level: :none]
    opts = if does == :late_reader, do: opts, else: [recbuf: 4096] ++ opts
    {:ok, l} = :ssl.listen(0, opts ++ Keyword.take(pki.server, [:cert, :key]))
    {:ok, {_, port}} = :ssl.sockname(l)
    pid = spawn(fn -> deaf(l, test, does) end)

    on_exit(fn ->
      :ssl.close(l)
      Process.exit(pid, :kill)
    end)

    port
  end

  defp deaf(l, test, does) do
    with {:ok, t} <- :ssl.transport_accept(l), {:ok, s} <- :ssl.handshake(t, 5_000) do
      # The socket's first two fields are its TCP port and its TLS process, which would
      # read ahead.
      true = s |> elem(2) |> :erlang.suspend_process()
      if does != :late_reader, do: :ok = s |> elem(1) |> :inet.setopts(active: false)
      send(test, :deaf_connection)

      case does do
        :deaf ->
          :ok

        :deaf_beating ->
          spawn_link(fn -> beats(s, @head) end)

        :deaf_one_beat ->
          pause(500)
          :ok = :ssl.send(s, @head <> chunk(@comment))

        :late_reader ->
          pause(400)
          true = s |> elem(2) |> :erlang.resume_process()
          send(test, {:read, read_all(s, 0)})
      end

      deaf(l, test, does)
    end
  end

  defp read_all(s, n) do
    case :ssl.recv(s, 0, @t) do
      {:ok, bytes} -> read_all(s, n + byte_size(bytes))
      {:error, _} -> n
    end
  end

  defp beats(s, bytes) do
    pause(100)
    if :ssl.send(s, bytes) == :ok, do: beats(s, chunk(@comment))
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

  # What is tested here is the passing of time.
  defp pause(ms), do: Process.sleep(ms)

  defp timed(fun) do
    t0 = now()
    result = fun.()
    {now() - t0, result}
  end

  defp now, do: System.monotonic_time(:millisecond)
end
