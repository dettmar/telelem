for f <- ~w(store_lock boot_check foreground),
    do: Code.require_file("../../scripts/route-store/#{f}.ex", __DIR__)

defmodule RouteStore.UpstreamErrorTest.Upstream do
  @moduledoc false
  # Reports each request with its lane, then answers as the request's body says: with
  # that status and a body and headers full of markers, or never (`silent`).
  @behaviour Plug
  import Plug.Conn

  @impl true
  def init(opts), do: opts

  @impl true
  def call(conn, {lane, test}) do
    {:ok, body, conn} = read_body(conn)
    send(test, {:arrival, lane, body})

    case body do
      "silent" ->
        receive do: (:never -> conn)

      status ->
        conn
        |> put_resp_content_type("application/json")
        |> put_resp_header("retry-after", "7331")
        |> put_resp_header("www-authenticate", "Bearer realm=UPSTREAM-MARKER-realm")
        |> put_resp_header("x-request-id", "UPSTREAM-MARKER-id")
        |> send_resp(
          String.to_integer(status),
          ~s({"error":{"message":"UPSTREAM-MARKER-key","code":"UPSTREAM-MARKER-code"}})
        )
    end
  end
end

defmodule RouteStore.UpstreamErrorTest do
  @moduledoc """
  What a client gets when the upstream answers with an error or not at all, through one
  unmodified `RouteStore.Foreground.Composition`.

  Each request runs `Telelem.Serve.HTTP.call/2` in its own process on Plug's test adapter
  (no client socket, no listener). Its attempt is the real guarded
  `Telelem.Wire.Upstream`, which dials a synthetic Bandit upstream over TLS on loopback in
  this VM. The body of a request tells the upstream what to answer. Where the bytes or
  their timing matter, the upstream is a raw TLS socket instead.

  For each: the exact status and headers and the body (so nothing of the upstream's body
  or headers), at most one arrival, and the receipt under the answer's own request id.
  A dispatched unit is not given back.

  The deadline is seen by several processes. One case forces the order in which the
  attempt's guard acts first, with `:sys.suspend/1` on the authority and
  `:erlang.suspend_process/1` on the attempt's owner. Another repeats a short deadline,
  where any of them may be first.

  Not covered: the real SDK, a client socket.

      scripts/mix test test/route_store/upstream_error_test.exs
  """
  use ExUnit.Case, async: false

  alias RouteStore.Foreground.Composition, as: C
  alias RouteStore.UpstreamErrorTest.Upstream
  alias Telelem.Admission.Authority
  alias Telelem.Instance
  alias Telelem.Ops.FileStore
  alias Telelem.Route.Revision
  alias Telelem.Sandbox.Bootstrap
  alias Telelem.Serve.HTTP

  @moduletag :tmp_dir
  @moduletag :capture_log
  @io 15_000
  @tenant "local"
  @route "chat"
  @token "synthetic-rehearsal-token-0001"
  @san {:Extension, {2, 5, 29, 17}, false, [dNSName: ~c"localhost", iPAddress: <<127, 0, 0, 1>>]}
  # Written out here rather than read from the adapter.
  @headers [
    {"cache-control", "no-store, no-transform"},
    {"connection", "close"},
    {"content-type", "application/json"}
  ]
  @unusable "The upstream gave no usable stream. Its HTTP status was "
  @limited "The upstream is limiting requests. Its HTTP status was "
  @dispatched ~w(ingress dispatch terminal)

  test "an upstream error is named by its status only, with a request id; one arrival, no backup, no refund",
       %{tmp_dir: dir} do
    pki = pki()
    ports = %{"a" => upstream_port!(pki, "a"), "b" => upstream_port!(pki, "b")}
    c = composition!(dir, ports, pki.ca_pem, 10_000)

    ids =
      for {{n, status, code, message}, spent} <-
            Enum.with_index(
              [
                {401, 502, "upstream_error", @unusable},
                {429, 429, "upstream_rate_limited", @limited},
                {500, 502, "upstream_error", @unusable},
                # A complete answer with status 200 that is not a stream.
                {200, 502, "upstream_error", @unusable}
              ],
              1
            ) do
        {id, body} = refused!(c, "#{n}", status)

        assert body ==
                 ~s({"error":{"message":"#{message}#{n}.","type":"upstream_error",) <>
                   ~s("param":null,"code":"#{code}","upstream_status":#{n}}})

        assert arrivals() == [{:arrival, "a", "#{n}"}]
        assert kinds!(c, id, "possible") == @dispatched
        assert %{encumbered_units: ^spent, spent_units: 0} = snapshot(c)
        id
      end

    assert length(Enum.uniq(ids)) == 4
    assert C.stop(c) == :ok
  end

  test "the status is the backup's own after a proved refusal of the primary", %{tmp_dir: dir} do
    pki = pki()
    ports = %{"a" => refusing_port(), "b" => upstream_port!(pki, "b")}
    c = composition!(dir, ports, pki.ca_pem, 10_000)
    {id, body} = refused!(c, "429", 429)
    assert %{"error" => %{"upstream_status" => 429}} = JSON.decode!(body)
    assert arrivals() == [{:arrival, "b", "429"}]
    assert kinds!(c, id, "possible") == ~w(ingress connect_refused dispatch terminal)
    assert C.stop(c) == :ok
  end

  test "both lanes refuse: the plain 502, with a request id", %{tmp_dir: dir} do
    c = composition!(dir, %{"a" => refusing_port(), "b" => refusing_port()}, pki().ca_pem, 10_000)
    {id, body} = refused!(c, "500", 502)

    assert body ==
             ~s({"error":{"message":"The request failed before a response started.",) <>
               ~s("type":"gateway_error","param":null,"code":"bad_gateway"}})

    assert arrivals() == []
    assert kinds!(c, id, "none") == ~w(ingress connect_refused connect_refused terminal)
    assert C.stop(c) == :ok
  end

  test "a complete head decides, whatever the body does: it stalls inside a chunk, also after a 103, or breaks off",
       %{tmp_dir: dir} do
    pki = pki()
    json = "content-type: application/json\r\ntransfer-encoding: chunked\r\n\r\n"
    partial = ~s(80\r\n{"error":{"message":"UPSTREAM-MARKER)
    limited = "HTTP/1.1 429 Too Many Requests\r\nretry-after: 7331\r\n" <> json <> partial

    answers = %{
      "stall" => {limited, :hold},
      "hints" => {"HTTP/1.1 103 Early Hints\r\nlink: </x>\r\n\r\n" <> limited, :hold},
      "break" => {"HTTP/1.1 500 Internal Server Error\r\n" <> json <> partial, :close}
    }

    ports = %{"a" => raw_port!(pki, answers), "b" => upstream_port!(pki, "b")}
    c = composition!(dir, ports, pki.ca_pem, 10_000)

    for {body, status, upstream} <- [
          {"stall", 429, 429},
          {"hints", 429, 429},
          {"break", 502, 500}
        ] do
      {id, json} = refused!(c, body, status)
      assert %{"error" => %{"upstream_status" => ^upstream}} = JSON.decode!(json)
      # The gateway closed the connection; a lane that holds never does.
      assert_receive {:lane_closed, ^body}, @io
      assert arrivals() == [{:arrival, "raw", body}]
      assert kinds!(c, id, "possible") == @dispatched
    end

    assert C.stop(c) == :ok
  end

  test "boundary: a head still incomplete at the deadline is no answer yet: 504", %{tmp_dir: dir} do
    pki = pki()
    head = "HTTP/1.1 429 Too Many Requests\r\ncontent-type: application/json\r\n"
    ports = %{"a" => raw_port!(pki, %{"head" => {head, :hold}}), "b" => refusing_port()}
    c = composition!(dir, ports, pki.ca_pem, 1_500)
    {_id, body} = refused!(c, "head", 504)
    assert %{"error" => %{"code" => "gateway_timeout"} = error} = JSON.decode!(body)
    refute is_map_key(error, "upstream_status")
    assert arrivals() == [{:arrival, "raw", "head"}]
    assert C.stop(c) == :ok
  end

  test "the deadline seen first by the attempt's guard, forced: 504", %{tmp_dir: dir} do
    pki = pki()
    ports = %{"a" => raw_port!(pki, %{}, :held_handshake), "b" => refusing_port()}
    c = composition!(dir, ports, pki.ca_pem, 3_000)
    authority = Instance.authority(c.http.primary.authority)
    request = chat(c, "never sent")

    # The attempt is reserved and its connect waits for the lane's handshake.
    assert_receive {:accepted, lane}, @io
    assert [%{state: :reserved, owner: owner}] = Map.values(snapshot(c).grants)

    # Hold it with the send permission in its mailbox, before its last check.
    :ok = :sys.suspend(authority)
    send(lane, :shake)
    await_mail!(authority, &match?({:"$gen_call", _, {:authorize, _}}, &1))
    true = :erlang.suspend_process(owner)
    :ok = :sys.resume(authority)
    await_mail!(owner, &match?({_, :ok}, &1))

    # The guard's stop, sent at the deadline: that check takes it before the clock.
    await_mail!(owner, &match?({:telelem_owner_stop, _}, &1))
    true = :erlang.resume_process(owner)

    {id, body} = refusal!(c, request, 504)
    assert %{"error" => %{"code" => "gateway_timeout"}} = JSON.decode!(body)
    assert_receive {:lane_closed, nil}, @io
    assert arrivals() == []
    assert kinds!(c, id, "possible") == @dispatched
    assert C.stop(c) == :ok
  end

  test "a short deadline, repeated: always 504, whichever process sees it first", %{tmp_dir: dir} do
    pki = pki()
    ports = %{"a" => upstream_port!(pki, "a"), "b" => upstream_port!(pki, "b")}
    c = composition!(dir, ports, pki.ca_pem, 200)

    for n <- 1..10 do
      conn = Task.await(chat(c, "silent"), @io)
      # On a slow machine it can pass during the start: the same status, maybe with no id.
      assert {n, conn.status} == {n, 504}
      assert conn.resp_body =~ ~s("gateway_timeout")
      await_idle!(c, now() + @io)
    end

    refute Enum.any?(arrivals(), &match?({_, "b", _}, &1))
    assert C.stop(c) == :ok
  end

  test "a silent upstream until the deadline: 504, with a request id", %{tmp_dir: dir} do
    pki = pki()
    ports = %{"a" => upstream_port!(pki, "a"), "b" => upstream_port!(pki, "b")}
    c = composition!(dir, ports, pki.ca_pem, 1_500)
    {id, body} = refused!(c, "silent", 504)

    assert body ==
             ~s({"error":{"message":"The request ran out of time before a response started.",) <>
               ~s("type":"gateway_error","param":null,"code":"gateway_timeout"}})

    assert arrivals() == [{:arrival, "a", "silent"}]
    assert kinds!(c, id, "possible") == @dispatched
    assert C.stop(c) == :ok
  end

  # ── requests ────────────────────────────────────────────────────────────

  # One request in its own process, as a server runs it.
  defp chat(c, body) do
    Task.async(fn ->
      Plug.Test.conn(:post, "/v1/chat/completions", body)
      |> Plug.Conn.put_req_header("authorization", "Bearer " <> @token)
      |> Plug.Conn.put_req_header("content-length", "#{byte_size(body)}")
      |> HTTP.call(c.http)
    end)
  end

  defp refused!(c, body, status), do: refusal!(c, chat(c, body), status)

  # The request's answer, checked but for the body: `{request id, body}`. Returns once
  # the attempt's owner is gone, so that the one slot is free.
  defp refusal!(c, request, status) do
    conn = Task.await(request, @io)
    assert {conn.status, conn.resp_body} == {status, conn.resp_body}
    assert [id] = Plug.Conn.get_resp_header(conn, "x-telelem-rid")
    assert Enum.sort(conn.resp_headers) == @headers ++ [{"x-telelem-rid", id}]
    refute conn.resp_body =~ "MARKER"
    await_idle!(c, now() + @io)
    {id, conn.resp_body}
  end

  # Bounded re-read of the ledger; no sleep.
  defp await_idle!(c, until) do
    cond do
      snapshot(c).active == 0 -> :ok
      now() >= until -> flunk("the slot was not freed")
      true -> await_idle!(c, until)
    end
  end

  # The same for a live process's mailbox.
  defp await_mail!(pid, pred, until \\ nil) do
    until = until || now() + @io
    {:messages, messages} = Process.info(pid, :messages)

    cond do
      Enum.any?(messages, pred) -> :ok
      now() >= until -> flunk("no matching message in #{inspect(pid)}")
      true -> await_mail!(pid, pred, until)
    end
  end

  defp now, do: System.monotonic_time(:millisecond)

  defp snapshot(c), do: Authority.snapshot(Instance.authority(c.http.primary.authority))

  defp arrivals do
    receive do
      {:arrival, _, _} = a -> [a | arrivals()]
    after
      0 -> []
    end
  end

  # The event kinds of the request's complete, failed receipt.
  defp kinds!(c, id, exposure) do
    conn =
      Plug.Test.conn(:get, "/v1/receipts/" <> id)
      |> Plug.Conn.put_req_header("authorization", "Bearer " <> @token)
      |> HTTP.call(c.http)

    assert conn.status == 200

    assert %{
             "request_id" => ^id,
             "completeness" => "complete",
             "observed_outcome" => "failed",
             "exposure" => ^exposure,
             "events" => events
           } = JSON.decode!(conn.resp_body)

    Enum.map(events, & &1["kind"])
  end

  # ── composition ─────────────────────────────────────────────────────────

  defp composition!(dir, ports, ca_pem, deadline_ms) do
    sb = Path.join(dir, "sbx")
    store_dir = Path.join(sb, "store")
    fx = Path.join(dir, "fx")
    File.mkdir_p!(fx)
    File.mkdir_p!(store_dir)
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
        name: :telelem_upstream_error_store,
        dir: store_dir,
        tenant_id: @tenant,
        route_id: @route
      )

    on_exit(fn -> if Process.alive?(store), do: FileStore.stop(store) end)

    doc = %{
      "version" => 2,
      "tenant_id" => @tenant,
      "mode" => "sandbox",
      "fixture_targets" =>
        Map.new(ports, fn {id, port} ->
          {id, %{"host" => "127.0.0.1", "port" => port, "ca_pem" => ca_pem}}
        end),
      "sandbox_store_root" => store_dir,
      "sandbox_signer_ref" => "sandbox:local-fixture"
    }

    {:ok, bindings} = Bootstrap.from_map(doc, fixture_root: fx, sandbox_root: sb)

    {:ok, c} =
      C.start(%{
        store: store,
        tenant: @tenant,
        route: @route,
        bindings: bindings,
        auth: {:bearer_sha256, :crypto.hash(:sha256, @token)}
      })

    c
  end

  # ── synthetic upstreams ─────────────────────────────────────────────────

  # Bound and never listening: the kernel refuses every connect, and nothing else can take
  # the port. The on_exit closure keeps the socket referenced.
  defp refusing_port do
    {:ok, s} = :socket.open(:inet, :stream, :tcp)
    :ok = :socket.bind(s, %{family: :inet, addr: {127, 0, 0, 1}, port: 0})
    {:ok, %{port: port}} = :socket.sockname(s)
    on_exit(fn -> :socket.close(s) end)
    port
  end

  defp upstream_port!(%{server: server}, lane) do
    bandit =
      start_supervised!(
        {Bandit,
         plug: {Upstream, {lane, self()}},
         scheme: :https,
         ip: {127, 0, 0, 1},
         port: 0,
         startup_log: false,
         http_options: [compress: false, log_exceptions_with_status_codes: []],
         thousand_island_options: [
           shutdown_timeout: 200,
           transport_options: [cert: server[:cert], key: server[:key], cacerts: server[:cacerts]]
         ]},
        id: lane
      )

    {:ok, {_, port}} = ThousandIsland.listener_info(bandit)
    port
  end

  # A raw TLS upstream. It answers a request with the bytes for its body, then holds the
  # connection or closes it. `:held_handshake` waits for the test's `:shake` first.
  defp raw_port!(%{server: server}, answers, mode \\ :open) do
    tls = [cert: server[:cert], key: server[:key]]
    opts = [:binary, ip: {127, 0, 0, 1}, active: false, reuseaddr: true, log_level: :none]
    {:ok, listener} = :ssl.listen(0, opts ++ tls)
    {:ok, {_, port}} = :ssl.sockname(listener)
    test = self()
    start_supervised!({Task, fn -> raw_accept(listener, answers, mode, test) end})
    port
  end

  # The listener closes with the test, which ends this.
  defp raw_accept(listener, answers, mode, test) do
    with {:ok, sock} <- :ssl.transport_accept(listener) do
      raw_serve(sock, answers, mode, test)
      raw_accept(listener, answers, mode, test)
    end
  end

  defp raw_serve(sock, answers, mode, test) do
    send(test, {:accepted, self()})
    if mode == :held_handshake, do: receive(do: (:shake -> :ok))
    {:ok, sock} = :ssl.handshake(sock, @io)
    body = raw_request(sock, "")

    if body do
      send(test, {:arrival, "raw", body})
      {bytes, then} = Map.fetch!(answers, body)
      :ok = :ssl.send(sock, bytes)
      if then == :hold, do: {:error, _} = :ssl.recv(sock, 0, @io)
    end

    :ssl.close(sock)
    send(test, {:lane_closed, body})
  end

  # The one request's body, or nil if the connection ends without a whole request.
  defp raw_request(sock, seen) do
    with [head, body] <- String.split(seen, "\r\n\r\n", parts: 2),
         [_, n] <- Regex.run(~r/\r\ncontent-length: (\d+)/i, head),
         true <- byte_size(body) == String.to_integer(n) do
      body
    else
      _ ->
        case :ssl.recv(sock, 0, @io) do
          {:ok, bytes} -> raw_request(sock, seen <> bytes)
          {:error, _} -> nil
        end
    end
  end

  defp pki do
    opts = [digest: :sha256, key: {:namedCurve, :secp256r1}]

    %{server_config: server, client_config: client} =
      :public_key.pkix_test_data(%{
        server_chain: %{root: opts, peer: [{:extensions, [@san]} | opts]},
        client_chain: %{root: opts, peer: opts}
      })

    [root] = for c <- client[:cacerts], :public_key.pkix_is_issuer(server[:cert], c), do: c
    %{server: server, ca_pem: :public_key.pem_encode([{:Certificate, root, :not_encrypted}])}
  end
end
