for f <- ~w(store_lock boot_check foreground),
    do: Code.require_file("../../scripts/route-store/#{f}.ex", __DIR__)

defmodule RouteStore.RefusalRetryTest do
  @moduledoc """
  The one try at the backup after an upstream's explicit 429 or 503 (D-074, D-075), in the
  shipped `RouteStore.Foreground.Composition`, end to end over real TLS on loopback:

      raw TLS client --> Bandit with the `ListenerSpec` policy --> the composition's own
      HTTP options --> guarded attempt --> scripted TLS upstreams "a" (preferred) and "b"

  The upstreams are `Telelem.Test.Wire.Peer`. They report every request body they get, on
  their own, and each body here is unique. **So the sends are counted where they arrive, and
  not by the gateway.** A fixed table says for each fault which deployments get the request.
  Every request is also held against its receipt: the arrivals are exactly its dispatches,
  and a second dispatch follows exactly one event that allows it.

  Then what the client gets: after two sends, and after a backup that was opened and never
  got permission to send.

  Not covered: the coordinator's conditions in every order (`handoff_schedule_test.exs`,
  `handoff_fallback_test.exs`), large bodies (`large_bodies_test.exs`), the switch's reports
  and many clients at once (`route_switch_test.exs`), the real SDK (`integration/sdk`), and
  whether a refused request was really not carried out, which only the provider knows.

      scripts/mix test test/route_store/refusal_retry_test.exs --seed 0
  """
  use ExUnit.Case, async: false

  alias RouteStore.Foreground.Composition, as: C
  alias Telelem.Admission.Authority
  alias Telelem.Instance
  alias Telelem.Ops.FileStore
  alias Telelem.Route.{Health, Revision}
  alias Telelem.Sandbox.Bootstrap
  alias Telelem.Serve.{HTTP, ListenerSpec}
  alias Telelem.Test.Serve.{RawClient, SwitchLog}
  alias Telelem.Test.Wire.Peer
  alias Telelem.Wire.Upstream

  @moduletag :tmp_dir
  # A killed authority is reported by its supervisor.
  @moduletag :capture_log
  @t 10_000
  @tenant "local"
  @route "chat"
  @token "synthetic-rehearsal-token-0001"
  @stream "HTTP/1.1 200 OK\r\ncontent-type: text/event-stream\r\ntransfer-encoding: chunked\r\n\r\n"
  @last "0\r\n\r\n"
  @san {:Extension, {2, 5, 29, 17}, false, [dNSName: ~c"localhost", iPAddress: <<127, 0, 0, 1>>]}
  @envoy "upstream connect error or disconnect/reset before headers. reset reason: connection termination"
  @json ~s({"error":{"message":"UPSTREAM-MARKER"}})

  @opened ~w(connect_refused upstream_refused attempt_failed)

  # ── which answers get the one try ───────────────────────────────────────

  # name, what "a" does, whether the backup gets the request, and else the client's status.
  # Written out, and not asked of the code.
  defp faults do
    [
      {"429", [answer(429, @json)], true, 429},
      {"429, no body", [answer(429, "")], true, 429},
      {"429 marked false", [answer(429, @json, "x-should-retry: false\r\n")], true, 429},
      {"503, JSON", [answer(503, @json)], true, 502},
      {"503, a proxy's text", [answer(503, @envoy, "content-type: text/plain\r\n")], true, 502},
      {"503, HTML", [answer(503, "<html>busy</html>")], true, 502},
      {"503, broken JSON", [answer(503, ~s({"error":))], true, 502},
      {"503, no body", [answer(503, "")], true, 502},
      {"503 marked true", [answer(503, @json, "x-should-retry: true\r\n")], true, 502},
      {"503, an event stream", [answer(503, "x", "content-type: text/event-stream\r\n")], true,
       502},
      {"503, chunked", ["HTTP/1.1 503 Busy\r\ntransfer-encoding: chunked\r\n\r\n", "0\r\n\r\n"],
       true, 502},
      {"503 that ends with the connection", ["HTTP/1.1 503 Busy\r\n\r\nbusy", :close], true, 502},
      {"503 after a 1xx",
       ["HTTP/1.1 103 Early\r\nx-should-retry: false\r\n\r\n" <> answer(503, @json)], true, 502},
      {"503 marked false", [answer(503, @json, "x-should-retry: false\r\n")], false, 502},
      {"503 marked False", [answer(503, @envoy, "X-Should-Retry:  False \r\n")], false, 502},
      {"503 marked twice",
       [answer(503, @json, "x-should-retry: true\r\nx-should-retry: false\r\n")], false, 502},
      # Incomplete, so not known to be a refusal.
      {"429 that breaks off", ["HTTP/1.1 429 Slow\r\ncontent-length: 9\r\n\r\n{", :close], false,
       502},
      {"503 that breaks off", ["HTTP/1.1 503 Busy\r\ncontent-length: 9\r\n\r\n{", :close], false,
       502},
      {"503 without an end to its head", ["HTTP/1.1 503 Busy\r\n", :close], false, 502},
      {"500", [answer(500, @json)], false, 502},
      {"502", [answer(502, @envoy)], false, 502},
      {"504", [answer(504, @json)], false, 502},
      {"529", [answer(529, @json)], false, 502},
      {"408", [answer(408, @json)], false, 502},
      {"401", [answer(401, @json)], false, 502},
      {"400", [answer(400, @json)], false, 502},
      {"a 200 that is no stream", [answer(200, @json)], false, 502},
      {"a close and no answer", [:close], false, 502},
      {"no HTTP", ["busy\r\n\r\n", :close], false, 502},
      # The status is 200 by then: what an upstream says later is no refusal.
      {"a stream with only an error event", [@stream, chunk("data: " <> @json <> "\n\n"), @last],
       false, 502},
      {"a cut after the first output", [@stream, chunk(event("x")), :close], false, :cut}
    ]
  end

  test "each fault of the preferred deployment: the backup gets the request once after a complete 429 or 503, else never",
       ctx do
    g = gateway!(ctx)

    for {name, steps, retried?, status} <- faults() do
      home!(g)
      set(g, a: steps, b: whole())
      r = ask!(g)
      want = if retried?, do: {200, ["a", "b"]}, else: {status, ["a"]}
      assert {name, {r.status, r.lanes}} == {name, want}
      assert {name, "upstream_refused" in kinds(r)} == {name, retried?}
      refute r.raw =~ "UPSTREAM-MARKER"
    end

    stopped!(g)
  end

  test "the same faults with one attempt, or with traffic on the backup: one arrival each, always",
       ctx do
    for {opts, state, lane} <- [{[attempts: 1], &home!/1, "a"}, {[], &away!/1, "b"}] do
      g = gateway!(ctx, opts)

      for {name, steps, _, status} <- faults() do
        state.(g)
        set(g, a: steps, b: steps)
        r = ask!(g)
        assert {name, r.status, r.lanes} == {name, status, [lane]}
        # As without a retry: a 429 is the client's to repeat.
        assert {name, r.no_retry} == {name, if(status in [429, :cut], do: [], else: ["false"])}
      end

      stopped!(g)
    end
  end

  test "both deployments fail in every way: never a third send, and the second fault is not retried",
       ctx do
    g = gateway!(ctx)

    for {name, steps, _, _} <- faults(), first <- [429, 503] do
      home!(g)
      set(g, a: [answer(first, @json)], b: steps)
      r = ask!(g)
      assert {name, r.lanes} == {name, ["a", "b"]}
      assert {name, Enum.count(kinds(r), &(&1 in @opened))} == {name, 1}
      # Two sends: no answer leaves another round to the SDK.
      if r.status != :cut, do: assert({name, r.no_retry} == {name, ["false"]})
    end

    stopped!(g)
  end

  test "every refusal is a failure of the deployment for the switch too" do
    for status <- 100..599, marked? <- [false, true], Upstream.refused?(status, marked?) do
      assert Health.verdict({:failed, :no_winner}, {:status, status}, 0, 1) == :failed
      assert status in [429, 503]
    end
  end

  test "control: the count does see a second arrival at the same deployment", ctx do
    g = gateway!(ctx)
    for _ <- 1..2, do: send!(g, post("twice"))
    assert_raise ExUnit.AssertionError, fn -> lanes!("twice") end
    stopped!(g)
  end

  # ── what the client gets after two sends ────────────────────────────────

  test "two sends: the answer is the backup's, and no error leaves a retry to the SDK", ctx do
    g = gateway!(ctx)
    first = answer(429, @json, "retry-after: 7\r\n")

    r = ask!(g, a: [first], b: whole())
    assert {r.status, r.no_retry, r.retry_after} == {200, [], []}

    assert r.events == [
             {"ingress", 0, nil, "none", "none"},
             {"dispatch", 1, "a", "none", "possible"},
             {"upstream_refused", 1, "a", "none", "possible"},
             {"dispatch", 2, "b", "none", "possible"},
             {"commit", 2, "b", "none", "possible"},
             {"terminal", 0, nil, "done", "possible"}
           ]

    for {steps, status, upstream, retry_after} <- [
          {[answer(429, @json, "retry-after: 3\r\n")], 429, 429, ["3"]},
          # Its own, and not the first one's.
          {[answer(429, @json)], 429, 429, []},
          {[answer(503, @json, "retry-after: 4\r\n")], 502, 503, ["4"]},
          {[answer(500, @json)], 502, 500, []},
          {[:close], 502, nil, []}
        ] do
      home!(g)
      r = ask!(g, a: [first], b: steps)

      assert {r.status, r.no_retry, r.retry_after, r.upstream} ==
               {status, ["false"], retry_after, upstream}

      assert kinds(r) == ~w(ingress dispatch upstream_refused dispatch terminal)
      assert {"terminal", 0, nil, "failed", "possible"} = List.last(r.events)
    end

    home!(g)
    r = ask!(g, a: [first], b: [@stream, chunk(event("x")), :close])
    assert r.status == :cut and r.raw =~ ~s("x") and not (r.raw =~ "[DONE]")
    assert {"terminal", 0, nil, "incomplete", "possible"} = List.last(r.events)
    stopped!(g)
  end

  test "a backup that stays silent until the deadline: the usual timeout, and no retry", ctx do
    g = gateway!(ctx, deadline_ms: 1_200)
    r = ask!(g, a: [answer(429, @json)], b: [])
    assert r.status in [502, 504]
    assert {r.lanes, r.no_retry, r.upstream} == {["a", "b"], ["false"], nil}
    stopped!(g)
  end

  test "an upstream that refuses and then ignores the close does not hold up the backup", ctx do
    # `:ssl.close/1` would wait for it for 5 s, longer than this request has.
    g = gateway!(ctx, deadline_ms: 3_000)

    for status <- [429, 503] do
      home!(g)
      r = ask!(g, a: [answer(status, @json), :freeze], b: whole())
      assert {r.status, r.lanes} == {200, ["a", "b"]}
    end

    stopped!(g)
  end

  # ── the backup is opened and never sent the request ─────────────────────

  # What each first answer gives without a backup.
  @firsts [{429, 429, []}, {503, 502, ["false"]}]

  for {name, lane} <- [{"refuses the connection", :refusing}, {"is not trusted", :untrusted}] do
    @lane lane
    test "the backup #{name}: the first answer, as if there had been no second try", ctx do
      g = gateway!(ctx, b: @lane)

      for {upstream, status, no_retry} <- @firsts do
        home!(g)
        r = ask!(g, a: [answer(upstream, @json, "retry-after: 7\r\n")])
        assert first_answer(r) == {["a"], status, upstream, ["7"], no_retry}
        assert "upstream_refused" in kinds(r)
        assert Enum.count(kinds(r), &(&1 == "dispatch")) == 1
      end

      stopped!(g)
    end
  end

  test "between the attempts: no slot, no launch, no time, no authority: the first answer, and nothing is sent",
       ctx do
    for {name, between} <- [
          {"no slot", &take_slots!/2},
          {"no launch", fn _g, _resume -> :ok end},
          {"no time", fn _g, _resume -> :ok end},
          {"no authority", &kill_authority!/2}
        ],
        {upstream, status, no_retry} <- @firsts do
      # The launch gives up after its own limit, or at the request's deadline.
      opts =
        case name do
          "no launch" -> [activation_ms: 300]
          "no time" -> [deadline_ms: 1_200]
          _ -> []
        end

      g = gateway!(ctx, opts)
      {client, body, resume} = between!(g, answer(upstream, @json, "retry-after: 7\r\n"))
      between.(g, resume)
      raw = Task.await(client, @t)
      resume.()
      r = result!(g, body, raw)

      assert {name, first_answer(r)} == {name, {["a"], status, upstream, ["7"], no_retry}}
      assert {name, Enum.count(kinds(r), &(&1 == "dispatch"))} == {name, 1}
      stopped!(g)
    end
  end

  test "between the attempts: the client's process dies: nothing more is sent", ctx do
    g = gateway!(ctx)
    {client, body, resume} = between!(g, answer(429, @json))
    [{_, coordinator, _, _}] = DynamicSupervisor.which_children(g.c.tree.coordinators)
    {:monitors, monitors} = Process.info(coordinator, :monitors)
    down = Process.monitor(coordinator)

    # The coordinator watches its requester, which is the client's connection.
    [requester] =
      for {:process, p} <- monitors,
          :proc_lib.translate_initial_call(p) in [
            {Bandit.HTTP1.Handler, :init, 1},
            {Bandit.DelegatingHandler, :init, 1}
          ],
          do: p

    Process.exit(requester, :kill)
    assert_receive {:DOWN, ^down, :process, _, _}, @t
    resume.()
    assert Task.await(client, @t) == ""
    # The queued launch was handled before this request.
    set(g, a: whole())
    assert ask!(g).lanes == ["a"]
    assert lanes!(body) == ["a"]
    stopped!(g)
  end

  # ── kept connections ────────────────────────────────────────────────────

  test "a refusal on a kept connection is retried too; that connection is closed, and the backup's is kept",
       ctx do
    g = gateway!(ctx)
    assert ask!(g).lanes == ["a"]
    r = ask!(g, a: [answer(429, @json)])
    assert {r.status, r.lanes} == {200, ["a", "b"]}
    # Both requests came over one connection, which is gone.
    assert conns(:a) == 1
    assert_receive {:a, {:closed, 1}}, @t
    refute_received {:b, {:closed, _}}
    stopped!(g)
  end

  # ── requests ────────────────────────────────────────────────────────────

  # One request with a body of its own, and everything that is known about it.
  defp ask!(g, lanes \\ []) do
    set(g, lanes)
    body = unique()
    result!(g, body, send!(g, post(body)))
  end

  defp result!(g, body, raw) do
    {status, headers, answer} =
      case RawClient.parse(raw) do
        {:ok, %{rest: ""} = r} -> {r.status, r, r.body}
        :more -> {:cut, %{headers: []}, ""}
      end

    upstream =
      if status in [200, :cut], do: nil, else: JSON.decode!(answer)["error"]["upstream_status"]

    events = events!(g, raw)
    lanes = lanes!(body)
    checked!(events, lanes)

    %{
      raw: raw,
      status: status,
      no_retry: RawClient.values(headers, "x-should-retry"),
      retry_after: RawClient.values(headers, "retry-after"),
      upstream: upstream,
      events: events,
      lanes: lanes
    }
  end

  defp first_answer(r), do: {r.lanes, r.status, r.upstream, r.retry_after, r.no_retry}

  defp kinds(r), do: Enum.map(r.events, &elem(&1, 0))

  # The arrivals, counted at the upstreams, are the receipt's dispatches. A second one
  # follows exactly one event of the first attempt that allows it, and nothing else.
  defp checked!(events, lanes) do
    assert for({"dispatch", _, lane, _, _} <- events, do: lane) == lanes
    assert length(lanes) <= 2
    before = Enum.take_while(events, &(not match?({"dispatch", 2, _, _, _}, &1)))

    if length(before) < length(events),
      do: assert([{_, 1, "a", _, _}] = Enum.filter(before, &(elem(&1, 0) in @opened)))
  end

  # The deployments that got this body, "a" first. Each at most once.
  defp lanes!(body) do
    {:messages, ms} = Process.info(self(), :messages)
    lanes = for {lane, {:request, _, _, ^body}} <- ms, do: "#{lane}"
    assert lanes == Enum.uniq(lanes)
    Enum.sort(lanes)
  end

  defp conns(lane) do
    {:messages, ms} = Process.info(self(), :messages)
    length(for {^lane, {:conn, _, _}} <- ms, do: :conn)
  end

  defp post(body) do
    close = [{"connection", "close"}]
    RawClient.post("/v1/chat/completions", "Bearer " <> @token, body, close)
  end

  defp send!(g, request) do
    sock = RawClient.connect!(g.port, [g.ca])
    RawClient.send!(sock, request)
    raw = RawClient.until_closed!(sock)
    :ssl.close(sock)
    raw
  end

  defp unique, do: "marker-#{System.unique_integer([:positive])}"

  # The events of the complete receipt, read by its client.
  defp events!(g, raw) do
    assert [_, id] = Regex.run(~r/\r\nx-telelem-rid: ([A-Za-z0-9_-]+)\r\n/i, raw)
    headers = [{"authorization", "Bearer " <> @token}]
    raw = send!(g, RawClient.request("GET", "/v1/receipts/" <> id, headers))
    assert {:ok, %{status: 200, body: body}} = RawClient.parse(raw)
    assert %{"completeness" => "complete", "events" => events} = JSON.decode!(body)
    keys = ~w(kind attempt deployment_id outcome exposure)
    for e <- events, do: keys |> Enum.map(&e[&1]) |> List.to_tuple()
  end

  # ── between the attempts ────────────────────────────────────────────────

  # A request whose first attempt was refused with `refusal`, and whose backup the requester
  # is launching: that call waits at the suspended guards branch until `resume` is called.
  defp between!(g, refusal) do
    set(g, a: [:hold])
    body = unique()
    client = Task.async(fn -> quiet_send(g, post(body)) end)
    assert_receive {:a, {:holding, n}}, @t
    guards = g.c.tree.guards
    :ok = :sys.suspend(guards)
    {:messages, ms} = Process.info(self(), :messages)
    # The last one: an earlier gateway of the same test had its own upstreams.
    conn = List.last(for {:a, {:conn, ^n, pid}} <- ms, do: pid)
    :ok = Peer.tell(%{n => conn}, n, [refusal])

    until!(fn ->
      {:messages, ms} = Process.info(guards, :messages)
      Enum.any?(ms, &match?({:"$gen_call", _, {:start_child, _}}, &1))
    end)

    # At most once: the second call finds it running.
    {client, body, fn -> :sys.resume(guards) end}
  end

  # The gateway can close without an answer.
  defp quiet_send(g, request) do
    sock = RawClient.connect!(g.port, [g.ca])
    RawClient.send!(sock, request)
    RawClient.until_closed!(sock)
  end

  # The first attempt's slot is free by now, and others take all of them.
  defp take_slots!(g, resume) do
    authority = authority(g)
    until!(fn -> Authority.snapshot(authority).active == 0 end)
    for n <- 1..128, do: assert({:ok, _} = Authority.reserve(authority, {:held, n}, self(), 1))
    resume.()
  end

  defp kill_authority!(g, resume) do
    [{_, coordinator, _, _}] = DynamicSupervisor.which_children(g.c.tree.coordinators)
    down = Process.monitor(coordinator)
    Process.exit(authority(g), :kill)
    assert_receive {:DOWN, ^down, :process, _, _}, @t
    resume.()
  end

  defp authority(g), do: Instance.authority(g.c.http.primary.authority)

  # ── gateway ─────────────────────────────────────────────────────────────

  defp home!(g), do: SwitchLog.put(g.c.switch, 1, &SwitchLog.home/1)
  defp away!(g), do: SwitchLog.put(g.c.switch, 1, &SwitchLog.away/1)

  # What a lane does with its next requests.
  defp set(g, lanes),
    do: for({lane, steps} <- lanes, do: true = :ets.insert(g.does, {lane, steps}))

  # Options: `a` and `b` for a lane that is not scripted, `attempts`, `deadline_ms` and
  # `activation_ms`.
  defp gateway!(%{tmp_dir: dir}, opts \\ []) do
    dir = Path.join(dir, "#{System.unique_integer([:positive])}")
    pki = pki()
    does = :ets.new(:does, [:public])
    for lane <- [:a, :b], do: :ets.insert(does, {lane, whole()})
    ca_pem = :public_key.pem_encode([{:Certificate, pki.ca, :not_encrypted}])

    targets =
      for lane <- [:a, :b], into: %{} do
        port = lane!(opts[lane], pki, &{lane, &1}, fn _ -> :ets.lookup_element(does, lane, 2) end)
        {"#{lane}", %{"host" => "127.0.0.1", "port" => port, "ca_pem" => ca_pem}}
      end

    sb = Path.join(dir, "sbx")
    store_dir = Path.join(sb, "store")
    fx = Path.join(dir, "fx")
    for d <- [fx, store_dir], do: File.mkdir_p!(d)
    File.chmod!(store_dir, 0o700)
    attempts = opts[:attempts] || 2

    rev =
      Revision.new!(
        route_id: @route,
        rev: 1,
        deployments: ["a", "b"],
        preferred: "a",
        fallback_on_refusal: attempts == 2,
        deadline_ms: opts[:deadline_ms] || 30_000,
        max_attempts: attempts
      )

    :ok = FileStore.provision(store_dir, @tenant, rev)

    {:ok, store} =
      FileStore.start(
        name: :"telelem_refusal_retry_#{System.unique_integer([:positive])}",
        dir: store_dir,
        tenant_id: @tenant,
        route_id: @route
      )

    on_exit(fn -> if Process.alive?(store), do: FileStore.stop(store) end)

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
    c = if ms = opts[:activation_ms], do: put_in(c.http.primary.activation_ms, ms), else: c
    %{c: c, ca: pki.ca, does: does, port: listen!(pki, c.http)}
  end

  # Bound and never listening: the kernel refuses every connect. The on_exit closure keeps
  # the socket referenced.
  defp lane!(:refusing, _pki, _wrap, _script) do
    {:ok, s} = :socket.open(:inet, :stream, :tcp)
    :ok = :socket.bind(s, %{family: :inet, addr: {127, 0, 0, 1}, port: 0})
    {:ok, %{port: port}} = :socket.sockname(s)
    on_exit(fn -> :socket.close(s) end)
    port
  end

  # Its certificate is another CA's.
  defp lane!(:untrusted, _pki, wrap, script), do: Peer.start(pki(), script, wrap).port
  defp lane!(nil, pki, wrap, script), do: Peer.start(pki, script, wrap).port

  # The gateway's own policy. `Telelem.Serve.Listener` is not used: its fence would halt
  # this VM with a failed test.
  defp listen!(pki, http) do
    options =
      ListenerSpec.options()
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

  # ── bytes and time ──────────────────────────────────────────────────────

  defp answer(status, body, headers \\ ""),
    do: "HTTP/1.1 #{status} No\r\n#{headers}content-length: #{byte_size(body)}\r\n\r\n#{body}"

  defp whole,
    do: [@stream, chunk(event("answer") <> sse(%{}, "stop") <> "data: [DONE]\n\n"), @last]

  defp chunk(b), do: Integer.to_string(byte_size(b), 16) <> "\r\n" <> b <> "\r\n"
  defp event(text), do: sse(%{"content" => text}, nil)

  defp sse(delta, finish) do
    choice = %{"index" => 0, "delta" => delta, "finish_reason" => finish}
    "data: " <> JSON.encode!(%{"choices" => [choice]}) <> "\n\n"
  end

  # Bounded re-reads; no sleep.
  defp until!(f, until \\ now() + @t) do
    cond do
      f.() -> :ok
      now() >= until -> flunk("not reached in time")
      true -> until!(f, until)
    end
  end

  defp now, do: System.monotonic_time(:millisecond)
end
