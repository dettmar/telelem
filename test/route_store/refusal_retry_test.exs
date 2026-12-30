for f <- ~w(store_lock boot_check foreground),
    do: Code.require_file("../../scripts/route-store/#{f}.ex", __DIR__)

defmodule RouteStore.RefusalRetryTest do
  @moduledoc """
  The one try at the backup after an upstream's explicit 429 or 503, and on a route with
  `retry_failures` after any other failure before output (D-074, D-075), in the shipped `RouteStore.Foreground.Composition`, end to end over real TLS on loopback:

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
  alias Telelem.Serve.{HTTP, ListenerSpec, Requester}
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

  # How `Telelem.Wire.OwnerGuard` starts an attempt.
  @attempt {:initial_call, {Upstream, :guarded, 1}}

  @opened ~w(connect_refused upstream_refused attempt_failed)

  # ── which answers get the one try ───────────────────────────────────────

  # name, what "a" does, which routes send the request to the backup then, and else the
  # client's status. `:all`; `:opt_in`, only one with `retry_failures`; or `:none`.
  # Written out, and not asked of the code.
  defp faults do
    [
      {"429", [answer(429, @json)], :all, 429},
      {"429, no body", [answer(429, "")], :all, 429},
      {"429 marked false", [answer(429, @json, "x-should-retry: false\r\n")], :all, 429},
      {"503, JSON", [answer(503, @json)], :all, 502},
      {"503, a proxy's text", [answer(503, @envoy, "content-type: text/plain\r\n")], :all, 502},
      {"503, HTML", [answer(503, "<html>busy</html>")], :all, 502},
      {"503, broken JSON", [answer(503, ~s({"error":))], :all, 502},
      {"503, no body", [answer(503, "")], :all, 502},
      {"503 marked true", [answer(503, @json, "x-should-retry: true\r\n")], :all, 502},
      {"503, an event stream", [answer(503, "x", "content-type: text/event-stream\r\n")], :all,
       502},
      {"503, chunked", ["HTTP/1.1 503 Busy\r\ntransfer-encoding: chunked\r\n\r\n", "0\r\n\r\n"],
       :all, 502},
      {"503 that ends with the connection", ["HTTP/1.1 503 Busy\r\n\r\nbusy", :close], :all, 502},
      {"503 after a 1xx",
       ["HTTP/1.1 103 Early\r\nx-should-retry: false\r\n\r\n" <> answer(503, @json)], :all, 502},
      {"503 marked false", [answer(503, @json, "x-should-retry: false\r\n")], :opt_in, 502},
      {"503 marked False", [answer(503, @envoy, "X-Should-Retry:  False \r\n")], :opt_in, 502},
      {"503 marked twice",
       [answer(503, @json, "x-should-retry: true\r\nx-should-retry: false\r\n")], :opt_in, 502},
      # Incomplete, so not known to be a refusal.
      {"429 that breaks off", ["HTTP/1.1 429 Slow\r\ncontent-length: 9\r\n\r\n{", :close],
       :opt_in, 502},
      {"503 that breaks off", ["HTTP/1.1 503 Busy\r\ncontent-length: 9\r\n\r\n{", :close],
       :opt_in, 502},
      {"503 without an end to its head", ["HTTP/1.1 503 Busy\r\n", :close], :opt_in, 502},
      {"500", [answer(500, @json)], :opt_in, 502},
      {"500 marked false", [answer(500, @json, "x-should-retry: false\r\n")], :opt_in, 502},
      {"502", [answer(502, @envoy)], :opt_in, 502},
      {"504", [answer(504, @json)], :opt_in, 502},
      {"529", [answer(529, @json)], :opt_in, 502},
      {"408", [answer(408, @json)], :opt_in, 502},
      {"401", [answer(401, @json)], :opt_in, 502},
      # The request itself is the problem.
      {"400", [answer(400, @json)], :none, 502},
      {"403", [answer(403, @json)], :none, 502},
      {"404", [answer(404, @json)], :none, 502},
      {"413", [answer(413, @json)], :none, 502},
      # The status is known, so what becomes of the rest changes nothing.
      {"400 that breaks off", [cut_short(400), :close], :none, 502},
      {"400 that breaks off without a close_notify", [cut_short(400), :cut], :none, 502},
      {"400 without an end to its head", ["HTTP/1.1 400 No\r\n", :close], :none, 502},
      {"400 with a bad chunk", [chunked(400) <> "zz\r\n", :close], :none, 502},
      {"302 that breaks off", [cut_short(302), :close], :none, 502},
      {"404 that breaks off", [cut_short(404), :close], :none, 502},
      {"422 that breaks off", [chunked(422) <> "9\r\n{", :close], :none, 502},
      {"400 after a 1xx that breaks off",
       ["HTTP/1.1 103 Early\r\n\r\n" <> cut_short(400), :close], :none, 502},
      {"a 200 that is no stream and breaks off", [cut_short(200), :close], :none, 502},
      # Only an interim status is known here, or one of a failing deployment.
      {"a 1xx and a close", ["HTTP/1.1 103 Early\r\n\r\n", :close], :opt_in, 502},
      {"500 that breaks off", [cut_short(500), :close], :opt_in, 502},
      {"401 that breaks off", [cut_short(401), :close], :opt_in, 502},
      {"422", [answer(422, @json)], :none, 502},
      # A whole answer to a request that did not ask for a stream.
      {"a 200 that is no stream", [answer(200, @json)], :none, 502},
      {"a close and no answer", [:close], :opt_in, 502},
      # Neither can be told from an answer about the request.
      {"no HTTP", ["busy\r\n\r\n", :close], :none, 502},
      {"a part of a status line", ["HTTP/1.1 4", :close], :none, 502},
      {"a 200 without an end to its head",
       ["HTTP/1.1 200 OK\r\ncontent-type: application/json\r\n", :close], :none, 502},
      {"a stream with a length", [answer(200, event("x"), "content-type: text/event-stream\r\n")],
       :opt_in, 502},
      # The status is 200 by then: what an upstream says later is no refusal.
      {"a stream with only an error event", [@stream, chunk("data: " <> @json <> "\n\n"), @last],
       :opt_in, 502},
      {"a cut after a role", [@stream, chunk(role()), :close], :opt_in, 502},
      # The model may have written and billed "x". Nothing of it reaches the client (D-074).
      {"output without its blank line",
       [@stream, chunk(String.trim_trailing(event("x"), "\n") <> "\n"), :close], :opt_in, 502},
      {"a whole stream without output", [@stream, chunk(role() <> "data: [DONE]\n\n"), @last],
       :opt_in, 502},
      {"an event that cannot be read", [@stream, chunk("data: {\n\n"), @last], :opt_in, 502},
      # Never after output, whether or not the client got it.
      {"a cut after the first output", [@stream, chunk(event("x")), :close], :none, :cut},
      {"a cut after reasoning", [@stream, chunk(sse(%{"reasoning" => "x"}, nil)), :close], :none,
       :cut},
      {"an error event after output",
       [@stream, chunk(event("x") <> "data: " <> @json <> "\n\n"), @last], :none, :cut},
      {"output behind an event that cannot be read",
       [@stream, chunk("data: {\n\n" <> event("x")), @last], :none, 502},
      # Too large to look at, so it can have been output.
      {"an event that is too large",
       [@stream, chunk(event(String.duplicate("x", 70_000))), @last], :none, 502}
    ]
  end

  # On which event the backup is opened, if it is.
  defp opens(:all, _retry?), do: "upstream_refused"
  defp opens(:opt_in, true), do: "attempt_failed"
  defp opens(_when, _retry?), do: nil

  for {name, retry?} <- [
        {"the backup gets the request once after a complete 429 or 503, else never", false},
        {"with retry_failures: the backup gets it once after every failure without output", true}
      ] do
    @retry retry?
    test "each fault of the preferred deployment: #{name}", ctx do
      g = gateway!(ctx, retry: @retry)

      for {name, steps, on, status} <- faults() do
        home!(g)
        set(g, a: steps, b: whole())
        r = ask!(g)
        event = opens(on, @retry)
        want = if event, do: {200, ["a", "b"]}, else: {status, ["a"]}
        assert {name, {r.status, r.lanes}} == {name, want}
        assert {name, Enum.filter(kinds(r), &(&1 in @opened))} == {name, List.wrap(event)}
        # Two lanes: the backup's whole answer, and nothing of the first one.
        if event, do: assert({name, r.raw =~ "answer", r.no_retry} == {name, true, []})
        if name != "an error event after output", do: refute(r.raw =~ "UPSTREAM-MARKER")
      end

      stopped!(g)
    end
  end

  # One test each, so that none comes near ExUnit's limit on a slow machine.
  for {name, opts, state, lane} <- [
        {"with one attempt", [attempts: 1], :home, "a"},
        {"with traffic on the backup", [], :away, "b"},
        {"with traffic on the backup and retry_failures", [retry: true], :away, "b"}
      ] do
    @opts opts
    @state state
    @lane lane
    test "the same faults #{name}: one arrival each, always", ctx do
      g = gateway!(ctx, @opts)

      for {name, steps, _, status} <- faults() do
        if @state == :home, do: home!(g), else: away!(g)
        set(g, a: steps, b: steps)
        r = ask!(g)
        assert {name, r.status, r.lanes} == {name, status, [@lane]}
        # As without a retry: a 429 is the client's to repeat.
        assert {name, r.no_retry} == {name, if(status in [429, :cut], do: [], else: ["false"])}
      end

      stopped!(g)
    end
  end

  for {name, retry?, first} <- [
        {"after a 429", false, 429},
        {"after a 503", false, 503},
        {"with retry_failures, after a close", true, :close},
        {"with retry_failures, the same fault twice", true, :same}
      ] do
    @retry retry?
    @first first
    test "both deployments fail in every way, #{name}: never a third send", ctx do
      g = gateway!(ctx, retry: @retry)

      for {name, steps, on, _} <- faults(), @first != :same or on != :none do
        home!(g)

        first =
          case @first do
            :close -> [:close]
            :same -> steps
            status -> [answer(status, @json)]
          end

        twice!(g, name, first, steps)
      end

      stopped!(g)
    end
  end

  defp twice!(g, name, first, second) do
    set(g, a: first, b: second)
    r = ask!(g)
    assert {name, r.lanes} == {name, ["a", "b"]}
    assert {name, Enum.count(kinds(r), &(&1 in @opened))} == {name, 1}
    # Two sends: no answer leaves another round to the SDK.
    if r.status != :cut, do: assert({name, r.no_retry} == {name, ["false"]})
  end

  test "with retry_failures, an answer whose rest never comes or is reset: its status decides",
       ctx do
    g = gateway!(ctx, retry: true, limits: %{response_timeout_ms: 300})

    for {status, retried?} <- [
          {200, false},
          {400, false},
          {404, false},
          {422, false},
          {500, true}
        ] do
      want = if retried?, do: {200, ["a", "b"]}, else: {504, ["a"]}
      home!(g)
      r = ask!(g, a: [cut_short(status)], b: whole())
      assert {status, :silent, {r.status, r.lanes}} == {status, :silent, want}
    end

    stopped!(g)
    g = gateway!(ctx, retry: true)

    for {status, retried?} <- [{200, false}, {400, false}, {422, false}, {500, true}] do
      want = if retried?, do: {200, ["a", "b"]}, else: {502, ["a"]}
      home!(g)
      set(g, a: [cut_short(status), :hold], b: whole())
      body = unique()
      client = Task.async(fn -> quiet_send(g, post(body)) end)
      assert_receive {:a, {:holding, n}}, @t
      # A reset can overtake what was sent before it, so the attempt has read the head first.
      until!(fn -> Enum.any?(attempts(), &(deliveries(&1) > 0)) end)
      {:messages, ms} = Process.info(self(), :messages)
      conn = List.last(for {:a, {:conn, ^n, pid}} <- ms, do: pid)
      :ok = Peer.tell(%{n => conn}, n, [:reset])
      r = result!(g, body, Task.await(client, @t))
      assert {status, :reset, {r.status, r.lanes}} == {status, :reset, want}
    end

    stopped!(g)
  end

  defp attempts,
    do: for(p <- Process.list(), Process.info(p, :initial_call) == @attempt, do: p)

  defp deliveries(attempt) do
    ref = make_ref()
    send(attempt, {:telelem_wire_probe, self(), ref})

    receive do
      {^ref, snapshot} -> snapshot.stats.deliveries
    after
      100 -> 0
    end
  end

  # The one list of what is retried, against what the switch counts as a failure.
  test "what is retried is what the switch counts as a failure of the deployment, but for five listed ends" do
    state = %{output: false, no_retry: false, long: false, queued: false}

    state =
      Map.merge(state, %{
        status: nil,
        phase: :awaiting_status,
        wire: {:pending, ""},
        unread: false
      })

    counted? = fn reason ->
      upstream = Requester.owner_end({:ended, Upstream.public_reason(reason), %{}})
      Health.verdict({:failed, :no_winner}, upstream, 0, 1) == :failed
    end

    for status <- 100..599, marked? <- [false, true] do
      reason = {:upstream_status, status, ""}
      class = Upstream.failure(reason, %{state | no_retry: marked?})
      assert {status, class != nil} == {status, counted?.(reason)}
      refused? = status == 429 or (status == 503 and not marked?)
      assert {status, marked?, class == :upstream_refused} == {status, marked?, refused?}
    end

    others = [
      {:dispatch_error, :kept_connection},
      {:upstream_timeout, 1},
      {:upstream_broken, :closed, %{done_held: false}},
      {:upstream_error_event, "x"},
      {:done_without_finish_reason, :no_finish},
      {:protocol_violation, {:unsupported, 1}},
      :upstream_ended_without_done,
      :no_semantic_content
    ]

    for reason <- others do
      assert {reason, Upstream.failure(reason, state)} == {reason, :attempt_failed}
      assert {reason, counted?.(reason)} == {reason, true}
      assert {reason, Upstream.failure(reason, %{state | output: true})} == {reason, nil}
      long = if match?({:upstream_timeout, _}, reason), do: nil, else: :attempt_failed
      assert {reason, Upstream.failure(reason, %{state | long: true})} == {reason, long}
    end

    # Once the status is known, it decides, whatever becomes of the rest of that answer.
    for status <- 100..599, phase <- [:awaiting_status, :error_body], reason <- others do
      interim? = status in 100..199 and status != 101
      stream? = status == 200 and phase == :awaiting_status
      failed? = status in 500..599 or status in [401, 408, 429]
      want = if interim? or stream? or failed?, do: :attempt_failed
      got = Upstream.failure(reason, %{state | status: status, phase: phase})
      assert {status, phase, reason, got} == {status, phase, reason, want}
    end

    for phase <- [:streaming, :unsupported_framing],
        do:
          assert(
            Upstream.failure(hd(others), %{state | status: 200, phase: phase}) == :attempt_failed
          )

    # A break with a part of the request still queued, unless the final status is known.
    broken = {:upstream_broken, :closed, %{done_held: false}}

    for {status, want} <- [{nil, nil}, {103, nil}, {400, nil}, {500, :attempt_failed}] do
      assert {status, Upstream.failure(broken, %{state | queued: true, status: status})} ==
               {status, want}
    end

    # Something unread, or a head that does not say enough.
    for reason <- [{:dispatch_error, :closed}, {:upstream_timeout, 1}, broken] do
      for status <- [nil, 103, 200, 429, 500, 503], phase <- [:awaiting_status, :streaming] do
        s = %{state | unread: true, status: status, phase: phase}
        assert {reason, s, Upstream.failure(reason, s)} == {reason, s, nil}
      end

      for {wire, status, want} <- [
            {{:pending, ""}, nil, :attempt_failed},
            {{:pending, ""}, 103, :attempt_failed},
            {{:pending, "HTTP/1.1 4"}, nil, nil},
            {{:interim, "x"}, 103, nil},
            {:unparsed, nil, nil},
            {{:http, {1, 1}}, nil, nil},
            {{:http, {1, 1}}, 200, nil},
            {{:http, {1, 1}}, 500, :attempt_failed}
          ] do
        s = %{state | wire: wire, status: status}
        assert {reason, s, Upstream.failure(reason, s)} == {reason, s, want}
      end
    end

    # Of a complete answer that was read, only the status counts.
    for {status, want} <- [
          {429, :upstream_refused},
          {503, :upstream_refused},
          {500, :attempt_failed}
        ],
        do:
          assert(
            Upstream.failure({:upstream_status, status, ""}, %{state | unread: true}) == want
          )

    # The size limits.
    for kind <- [:max_event, :hard_cap] do
      assert Upstream.failure({:overflow, {kind, 1}}, state) == nil
      assert counted?.({:overflow, {kind, 1}})
    end

    # Ends by the gateway itself, the client or the deadline.
    for reason <- [
          :finished,
          :deadline,
          :guard_stop,
          :finish_unconfirmed,
          {:cancelled, :deadline},
          {:handoff_down, :killed},
          {:stopped, :after_connect, :deadline},
          {:attach, :cancel, :admission_refused},
          {:dispatch_refused, :closed},
          {:cancelled_before_dispatch, :closed},
          {:lost, :closed},
          {:ready_error, :timeout},
          {:transfer_refused, :closed},
          {:finish_refused, :closed}
        ],
        do: assert({reason, Upstream.failure(reason, state)} == {reason, nil})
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

  # ── retry_failures: time, failed connects and the switch ────────────────

  test "with retry_failures, a silent upstream: the backup after response_timeout_ms, once; without, a 504",
       ctx do
    for retry? <- [true, false] do
      g = gateway!(ctx, retry: retry?, limits: %{response_timeout_ms: 300})
      # It never answers a close either, for which an ordinary one waits 5 s.
      {ms, r} = timed(fn -> ask!(g, a: [:freeze], b: whole()) end)

      if retry? do
        assert {r.status, r.lanes} == {200, ["a", "b"]}
        assert kinds(r) == ~w(ingress dispatch attempt_failed dispatch commit terminal)
        assert {"attempt_failed", 1, "a", "none", "possible"} in r.events
        assert ms in 300..4_500
      else
        assert {r.status, r.lanes, r.no_retry} == {504, ["a"], ["false"]}
        assert kinds(r) == ~w(ingress dispatch terminal)
      end

      stopped!(g)
    end
  end

  test "with retry_failures: no second send once the deadline has passed", ctx do
    g = gateway!(ctx, retry: true, deadline_ms: 1_000)
    r = ask!(g, a: [], b: whole())
    assert r.status in [502, 504]
    assert {r.lanes, r.no_retry} == {["a"], ["false"]}
    refute "attempt_failed" in kinds(r)
    stopped!(g)
  end

  for {name, lane} <- [{"TLS fails", :untrusted}, {"TLS never answers", :mute}] do
    @lane lane
    test "a connect that is not refused, #{name}: the backup only with retry_failures, and nothing went to the first",
         ctx do
      for retry? <- [true, false] do
        g = gateway!(ctx, a: @lane, retry: retry?, limits: %{connect_timeout_ms: 300})
        r = ask!(g, b: whole())

        if retry? do
          assert {r.status, r.lanes} == {200, ["b"]}
          assert kinds(r) == ~w(ingress attempt_failed dispatch commit terminal)
          assert {"attempt_failed", 1, "a", "none", "none"} in r.events

          # Only one deployment was sent it: its 429 stays the client's to repeat.
          home!(g)
          r = ask!(g, b: [answer(429, @json)])
          assert {r.status, r.lanes, r.no_retry} == {429, ["b"], []}
        else
          assert {r.status, r.lanes, r.no_retry} == {502, [], []}
          assert kinds(r) == ~w(ingress terminal)
        end

        stopped!(g)
      end
    end
  end

  test "with retry_failures: one failure for the switch per request, so the sixth goes straight to the backup",
       ctx do
    g = gateway!(ctx, retry: true)
    set(g, a: [:close], b: whole())
    rs = for _ <- 1..6, do: ask!(g)
    assert Enum.map(rs, & &1.status) == List.duplicate(200, 6)
    assert Enum.map(rs, & &1.lanes) == List.duplicate(["a", "b"], 5) ++ [["b"]]
    stopped!(g)
  end

  test "with retry_failures and only one deployment bound: one send", ctx do
    g = gateway!(ctx, retry: true, bound: ["a"])
    r = ask!(g, a: [answer(500, @json)])
    assert {r.status, r.lanes, r.no_retry} == {502, ["a"], ["false"]}
    stopped!(g)
  end

  # ── the backup is opened and never sent the request ─────────────────────

  # What each first answer gives without a backup.
  @firsts [{429, 429, []}, {503, 502, ["false"]}]

  # With `retry_failures`: what ends the first attempt, and the same.
  @other_firsts [
    {[:answer_500], {["a"], 502, 500, ["7"], ["false"]}},
    {[:close], {["a"], 502, nil, [], ["false"]}},
    # Silent, until response_timeout_ms.
    {[], {["a"], 504, nil, [], ["false"]}}
  ]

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

    test "with retry_failures, and the backup #{name}: the first error too", ctx do
      g = gateway!(ctx, b: @lane, retry: true, limits: %{response_timeout_ms: 300})

      for {steps, want} <- @other_firsts do
        home!(g)
        r = ask!(g, a: steps(steps))
        assert {steps, first_answer(r)} == {steps, want}
        assert "attempt_failed" in kinds(r)
      end

      stopped!(g)

      # Neither was sent it, so the client may repeat it.
      g = gateway!(ctx, a: :untrusted, b: @lane, retry: true)
      r = ask!(g)
      assert first_answer(r) == {[], 502, nil, [], []}
      assert "attempt_failed" in kinds(r)
      stopped!(g)
    end
  end

  defp steps([:answer_500]), do: [answer(500, @json, "retry-after: 7\r\n")]
  defp steps(steps), do: steps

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
      {client, body, resume} = between!(g, [answer(upstream, @json, "retry-after: 7\r\n")])
      between.(g, resume)
      raw = Task.await(client, @t)
      resume.()
      r = result!(g, body, raw)

      assert {name, first_answer(r)} == {name, {["a"], status, upstream, ["7"], no_retry}}
      assert {name, Enum.count(kinds(r), &(&1 == "dispatch"))} == {name, 1}
      stopped!(g)
    end
  end

  test "between the attempts, with retry_failures: no slot or no launch: the first error, and nothing is sent",
       ctx do
    for {between, opts} <- [
          {&take_slots!/2, []},
          {fn _g, _resume -> :ok end, [activation_ms: 300]}
        ],
        {[_ | _] = steps, want} <- @other_firsts do
      g = gateway!(ctx, [retry: true] ++ opts)
      {client, body, resume} = between!(g, steps(steps))
      between.(g, resume)
      raw = Task.await(client, @t)
      resume.()
      r = result!(g, body, raw)
      assert {steps, first_answer(r)} == {steps, want}
      assert Enum.count(kinds(r), &(&1 == "dispatch")) == 1
      stopped!(g)
    end
  end

  test "between the attempts: the client's process dies: nothing more is sent", ctx do
    g = gateway!(ctx)
    {client, body, resume} = between!(g, [answer(429, @json)])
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

  test "with retry_failures, a kept connection that breaks after the request: the backup, once",
       ctx do
    g = gateway!(ctx, retry: true)
    assert ask!(g).lanes == ["a"]
    r = ask!(g, a: [:close])
    assert {r.status, r.lanes} == {200, ["a", "b"]}
    assert "attempt_failed" in kinds(r)
    assert conns(:a) == 1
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

  # A request whose first attempt ended after `ending` from its upstream, and whose backup the requester
  # is launching: that call waits at the suspended guards branch until `resume` is called.
  defp between!(g, ending) do
    set(g, a: [:hold])
    body = unique()
    client = Task.async(fn -> quiet_send(g, post(body)) end)
    assert_receive {:a, {:holding, n}}, @t
    guards = g.c.tree.guards
    :ok = :sys.suspend(guards)
    {:messages, ms} = Process.info(self(), :messages)
    # The last one: an earlier gateway of the same test had its own upstreams.
    conn = List.last(for {:a, {:conn, ^n, pid}} <- ms, do: pid)
    :ok = Peer.tell(%{n => conn}, n, ending)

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

  # Options: `a` and `b` for a lane that is not scripted, `attempts`, `deadline_ms`,
  # `activation_ms`, `retry` for `retry_failures`, `limits` to replace some of
  # `Telelem.Wire.Limits`, and `bound` for the lanes that have a target.
  defp gateway!(%{tmp_dir: dir}, opts \\ []) do
    dir = Path.join(dir, "#{System.unique_integer([:positive])}")
    pki = pki()
    does = :ets.new(:does, [:public])
    for lane <- [:a, :b], do: :ets.insert(does, {lane, whole()})
    ca_pem = :public_key.pem_encode([{:Certificate, pki.ca, :not_encrypted}])

    targets =
      for lane <- [:a, :b], "#{lane}" in (opts[:bound] || ["a", "b"]), into: %{} do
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
        max_attempts: attempts,
        retry_failures: opts[:retry] || false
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
    {:ok, c} = C.start(Map.put(spec, :limits, Telelem.Test.Serve.Box.limits()))
    on_exit(fn -> C.stop(c) end)
    c = if ms = opts[:activation_ms], do: put_in(c.http.primary.activation_ms, ms), else: c
    c = update_in(c.http.primary.limits, &struct!(&1, opts[:limits] || %{}))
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
  # The kernel completes the connection, and nobody answers on it.
  defp lane!(:mute, _pki, _wrap, _script) do
    {:ok, l} = :gen_tcp.listen(0, ip: {127, 0, 0, 1}, active: false)
    {:ok, port} = :inet.port(l)
    on_exit(fn -> :gen_tcp.close(l) end)
    port
  end

  defp lane!(nil, pki, wrap, script), do: Peer.start(pki, script, wrap).port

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

  # A head that promises more than follows.
  defp cut_short(status), do: "HTTP/1.1 #{status} No\r\ncontent-length: 9\r\n\r\n{"
  defp chunked(status), do: "HTTP/1.1 #{status} No\r\ntransfer-encoding: chunked\r\n\r\n"

  defp chunk(b), do: Integer.to_string(byte_size(b), 16) <> "\r\n" <> b <> "\r\n"
  defp event(text), do: sse(%{"content" => text}, nil)
  defp role, do: sse(%{"role" => "assistant", "content" => ""}, nil)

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

  defp timed(fun) do
    t0 = now()
    result = fun.()
    {now() - t0, result}
  end

  defp now, do: System.monotonic_time(:millisecond)
end
