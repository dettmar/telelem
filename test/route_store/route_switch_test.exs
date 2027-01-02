for f <- ~w(store_lock boot_check foreground),
    do: Code.require_file("../../scripts/route-store/#{f}.ex", __DIR__)

defmodule RouteStore.RouteSwitchTest do
  @moduledoc """
  The switch between the two deployments in the shipped
  `RouteStore.Foreground.Composition`, end to end over real TLS on loopback:

      raw TLS client --> Bandit with the `ListenerSpec` policy --> the composition's own
      HTTP options --> guarded attempt --> scripted TLS upstreams "a" (preferred) and "b"

  The upstreams are `Telelem.Test.Wire.Peer`. They report every request body they get, on
  their own, and each body here is unique. So the tests count arrivals where they happen:
  no body may arrive twice at one upstream, nor at both unless its receipt has
  `upstream_refused` (a 429 or 503, `refusal_retry_test.exs`), and each must have arrived
  exactly where its receipt's `dispatch` events say.

  A second listener serves the same composition without its switch: "today" below. What a
  client gets must not differ, but for the deployment.

  The switch's own traffic is read with `Telelem.Test.Serve.SwitchLog`. That module also
  stands in for the 60 s between two trials.

  Not covered: the rule itself (`route/health_test.exs`), what it gains, the real SDK, and a
  wait of 60 s in real time.

      scripts/mix test test/route_store/route_switch_test.exs --seed 0
  """
  use ExUnit.Case, async: false

  alias RouteStore.Foreground.Composition, as: C
  alias Telelem.Ops.{FileStore, Route}
  alias Telelem.Route.Revision
  alias Telelem.Sandbox.{Bootstrap, Principal}
  alias Telelem.Serve.{HTTP, ListenerSpec}
  alias Telelem.Test.Serve.{RawClient, SwitchLog}
  alias Telelem.Test.Wire.Peer

  @moduletag :tmp_dir
  @t 10_000
  @tenant "local"
  @route "chat"
  @token "synthetic-rehearsal-token-0001"
  @head "HTTP/1.1 200 OK\r\ncontent-type: text/event-stream\r\ntransfer-encoding: chunked\r\n\r\n"
  @last "0\r\n\r\n"
  @error "content-length: 2\r\n\r\n{}"
  @san {:Extension, {2, 5, 29, 17}, false, [dNSName: ~c"localhost", iPAddress: <<127, 0, 0, 1>>]}

  # What an upstream does with a request.
  @faults %{
    e500: ["HTTP/1.1 500 Oops\r\n" <> @error],
    e503: ["HTTP/1.1 503 Busy\r\nretry-after: 1\r\n" <> @error],
    e429: ["HTTP/1.1 429 Slow\r\nretry-after: 1\r\n" <> @error],
    e408: ["HTTP/1.1 408 Late\r\n" <> @error],
    e401: ["HTTP/1.1 401 No\r\n" <> @error],
    e400: ["HTTP/1.1 400 Bad\r\n" <> @error],
    no_stream: ["HTTP/1.1 200 OK\r\n" <> @error],
    close: [:close],
    silent: []
  }

  # ── the whole way, one request at a time ────────────────────────────────

  test "move, trials, return, a backup that never completes, and the way back to it: every body arrives once, where its receipt says",
       ctx do
    g = gateway!(ctx)

    # Five failures of the preferred deployment, each still a failure for its client.
    set(g, a: :e500)
    for _ <- 1..5, do: assert(ask!(g) == {502, "a"})
    assert on(g) == :backup
    for _ <- 1..12, do: assert(ask!(g) == {200, "b"})

    assert SwitchLog.reports(g.log) ==
             verdicts(5, [:failed]) ++ verdicts(12, [:output, :complete])

    # A failed trial costs that request, and only that one.
    due!(g)
    assert ask!(g) == {502, "a"}
    for _ <- 1..3, do: assert(ask!(g) == {200, "b"})
    assert on(g) == :backup

    # One complete trial answer moves back. The request after it is an ordinary one.
    set(g, a: :ok)
    due!(g)
    assert ask!(g) == {200, "a"}
    assert on(g) == :preferred
    assert ask!(g) == {200, "a"}

    # Cut answers move too. Then the backup starts answers and ends none: ten of them.
    set(g, a: :cut, b: :cut)
    for _ <- 1..5, do: assert(ask!(g) == {:cut, "a"})
    for _ <- 1..10, do: assert(ask!(g) == {:cut, "b"})
    assert %{on: :preferred, trusted: false} = health(g)

    # The next move needs a complete trial answer from the backup.
    for _ <- 1..5, do: ask!(g)
    assert %{on: :preferred, score: 25} = health(g)
    due!(g)
    assert ask!(g) == {:cut, "b"}
    assert ask!(g) == {:cut, "a"}
    set(g, b: :ok)
    due!(g)
    assert ask!(g) == {200, "b"}
    assert %{on: :backup, trusted: true} = health(g)
    assert ask!(g) == {200, "b"}

    each_once!(g)
    stopped!(g)
  end

  test "a trial that is refused and saved by the backup is a failed trial, and nothing is said about the backup",
       ctx do
    g = gateway!(ctx, a: :refusing)

    # The refusals themselves move the route. Every client is served.
    for _ <- 1..5, do: assert(ask!(g) == {200, "b"})
    assert SwitchLog.reports(g.log) == verdicts(5, [:failed])
    assert on(g) == :backup

    id = chat!(g, "direct") |> id!()
    assert [{"ingress", 0, nil}, {"dispatch", 1, "b"} | _] = short(receipt!(g, id))
    assert SwitchLog.reports(g.log) == [:choose, :output, :complete]

    due!(g)
    before = now()
    raw = chat!(g, "trial")
    assert %{status: 200} = parsed(raw)

    assert short(receipt!(g, id!(raw))) == [
             {"ingress", 0, nil},
             {"connect_refused", 1, "a"},
             {"dispatch", 2, "b"},
             {"commit", 2, "b"},
             {"terminal", 0, nil}
           ]

    assert [{:choose, {:trial, _} = trial}, {trial, :failed}] = SwitchLog.take(g.log)
    assert %{on: :backup, trial: nil, due: due} = health(g)
    assert due >= before + 60_000

    each_once!(g)
    stopped!(g)
  end

  test "requests that the preferred deployment answers with 429 or 503 are served by the backup, each with one verdict, until the route moves",
       ctx do
    g = gateway!(ctx)

    for {fault, n} <- Enum.with_index([:e429, :e503, :e429, :e503, :e429], 1) do
      set(g, a: fault)
      raw = chat!(g, unique())
      assert %{status: 200} = parsed(raw)
      assert for({"dispatch", _, l} <- short(receipt!(g, id!(raw))), do: l) == ["a", "b"]
      # Nothing about the backup, although it completed.
      assert SwitchLog.reports(g.log) == [:choose, :failed]
      assert on(g) == if(n < 5, do: :preferred, else: :backup)
    end

    # From here on it is one call again, but for a trial.
    assert ask!(g) == {200, "b"}
    assert SwitchLog.reports(g.log) == [:choose, :output, :complete]
    due!(g)
    assert %{status: 200} = parsed(chat!(g, unique()))
    assert [{:choose, {:trial, _} = trial}, {trial, :failed}] = SwitchLog.take(g.log)
    assert on(g) == :backup

    arrived = each_once!(g)
    assert arrived |> Map.values() |> Enum.frequencies() == %{["a", "b"] => 6, ["b"] => 1}
    stopped!(g)
  end

  test "away, a request that the backup refuses has no second deployment: 502, sent nowhere, still retryable",
       ctx do
    g = gateway!(ctx, b: :refusing)
    away!(g)
    raw = chat!(g, "x")
    assert %{status: 502} = response = parsed(raw)
    assert RawClient.values(response, "x-should-retry") == []

    assert short(receipt!(g, id!(raw))) == [
             {"ingress", 0, nil},
             {"connect_refused", 1, "b"},
             {"terminal", 0, nil}
           ]

    assert SwitchLog.reports(g.log) == [:choose, :failed]
    assert each_once!(g) == %{}
    stopped!(g)
  end

  test "control: the count does see a body that arrives twice", ctx do
    g = gateway!(ctx)
    for port <- [g.port, g.today], do: send!(g, post("twice"), port)
    assert_raise ExUnit.AssertionError, fn -> each_once!(g) end
    stopped!(g)
  end

  # ── what the client gets ────────────────────────────────────────────────

  test "for every fault the answer, its headers and the receipt are the same as without the switch, but for one send instead of two while away",
       ctx do
    g = gateway!(ctx)

    for {fault, reports} <- [
          ok: [:output, :complete],
          cut: [:output, :failed],
          e500: [:failed],
          e503: [:failed],
          e429: [:failed],
          e408: [:failed],
          e401: [:failed],
          close: [:failed],
          e400: [:none],
          no_stream: [:none]
        ] do
      set(g, a: fault, b: fault)
      today = seen(g, chat!(g, unique(), g.today))
      # Without the switch nothing is asked or reported.
      assert SwitchLog.take(g.log) == []

      home!(g)
      assert {fault, seen(g, chat!(g, unique()))} == {fault, today}
      assert {fault, SwitchLog.reports(g.log)} == {fault, [:choose | reports]}

      away!(g)
      raw = chat!(g, unique())

      if fault in [:e429, :e503] do
        # There is no second deployment then, so the answer is that of a single send.
        assert %{status: status} = r = parsed(raw)
        assert status == if(fault == :e429, do: 429, else: 502)
        want = if fault == :e429, do: [], else: ["false"]
        assert {fault, RawClient.values(r, "x-should-retry")} == {fault, want}

        assert short(receipt!(g, id!(raw))) ==
                 [{"ingress", 0, nil}, {"dispatch", 1, "b"}, {"terminal", 0, nil}]
      else
        assert {fault, seen(g, raw, %{"b" => "a"})} == {fault, today}
      end

      assert {fault, SwitchLog.reports(g.log)} == {fault, [:choose | reports]}
    end

    lanes = g |> each_once!() |> Map.values() |> Enum.frequencies()
    assert lanes == %{["a"] => 16, ["a", "b"] => 4, ["b"] => 10}
    stopped!(g)
  end

  # ── many at once ────────────────────────────────────────────────────────

  test "many clients, both upstreams failing at random, trials and a killed switch: every body arrives at most once at each upstream, and at both only after a 429 or 503",
       ctx do
    g = gateway!(ctx)
    set(g, a: {:random, 45}, b: {:random, 25})

    1..8
    |> Enum.map(fn client ->
      Task.async(fn ->
        for n <- 1..30 do
          if rem(n, 5) == 0, do: quietly(fn -> due!(g) end)
          if {client, n} == {1, 25}, do: kill_switch!(g)
          chat!(g, unique())
        end
      end)
    end)
    |> Task.await_many(60_000)

    arrived = each_once!(g)
    # No request was lost on the way, none was refused, and both deployments were used.
    assert map_size(arrived) == 240
    lanes = arrived |> Map.values() |> Enum.frequencies()
    # Each kind was there: once at either upstream, and at both.
    for kind <- [["a"], ["b"], ["a", "b"]], do: assert(lanes[kind] > 5, inspect(lanes))
    stopped!(g)
  end

  test "each ticket gets exactly one verdict, also with many clients at once", ctx do
    g = gateway!(ctx)
    set(g, a: {:random, 45}, b: {:random, 25})

    1..6
    |> Enum.map(fn _ -> Task.async(fn -> for _ <- 1..20, do: chat!(g, unique()) end) end)
    |> Task.await_many(60_000)

    log = SwitchLog.take(g.log)
    given = for {:choose, ticket} <- log, do: ticket
    assert length(given) == 120
    # Requests chosen under the same conditions have equal tickets, so count each kind. Over
    # the cap of ten there is no ticket, and so no verdict.
    final = for {ticket, what} <- log, what in [:complete, :failed, :none], do: ticket
    outputs = for {ticket, :output} <- log, do: ticket
    want = given |> Enum.reject(&is_nil/1) |> Enum.frequencies()
    assert Enum.frequencies(final) == want
    for {ticket, n} <- Enum.frequencies(outputs), do: assert(n <= want[ticket])
    each_once!(g)
    stopped!(g)
  end

  # ── the switch's own life ───────────────────────────────────────────────

  test "the switch dies during a request: it completes, and the next ones go on as without one",
       ctx do
    g = gateway!(ctx)
    away!(g)
    set(g, b: :hold)
    held = Task.async(fn -> chat!(g, unique()) end)
    assert_receive {:b, {:holding, n}}, @t
    kill_switch!(g)

    set(g, b: :ok)
    for _ <- 1..3, do: assert(ask!(g) == {200, "a"})
    Peer.tell(peers(:b), n, [chunk(all("late")) <> @last])
    raw = Task.await(held, @t)
    assert parsed(raw).body == all("late")
    assert {"done", _} = receipt!(g, id!(raw))

    set(g, a: :e500)
    for _ <- 1..8, do: assert(ask!(g) == {502, "a"})
    each_once!(g)
    stopped!(g)
  end

  test "a stuck switch, with 95 ms for the whole request: still served, by the rule, and nothing queues",
       ctx do
    g = gateway!(ctx, [], 95)
    true = :erlang.suspend_process(g.c.switch)

    for {state, lane} <- [{&home!/1, "a"}, {&away!/1, "b"}] do
      # A slow machine can miss 95 ms now and then. A wait for the switch would miss it always.
      answers =
        for _ <- 1..10 do
          state.(g)
          raw = chat!(g, unique())
          {parsed(raw).status, for({"dispatch", _, l} <- short(receipt!(g, id!(raw))), do: l)}
        end

      assert {200, [lane]} in answers
      assert for({200, lanes} <- answers, lanes != [lane], do: lanes) == []
    end

    assert Process.info(g.c.switch, :message_queue_len) == {:message_queue_len, 0}
    true = :erlang.resume_process(g.c.switch)
    each_once!(g)
    stopped!(g)
  end

  # ── bodies, deadlines and revisions ─────────────────────────────────────

  test "a body that is too large never reaches the switch: it takes no trial, and many do not end the use of a healthy backup",
       ctx do
    g = gateway!(ctx)
    %{max_body_bytes: own, long_body_bytes: long} = g.c.http.primary.ingress
    assert own < long

    # Only the head, so nothing can be read.
    refused! = fn ->
      for n <- [own + 1, long, long + 1] do
        sock = RawClient.connect!(g.port, [g.ca])
        RawClient.send!(sock, announced(n))
        assert %{status: 413} = parsed(RawClient.until_closed!(sock))
      end
    end

    away!(g)
    before = health(g)
    for _ <- 1..5, do: refused!.()
    assert SwitchLog.take(g.log) == []
    assert health(g) == before
    assert ask!(g) == {200, "b"}

    # A trial that is due is still there for the next request.
    away!(g)
    due!(g)
    SwitchLog.take(g.log)
    before = health(g)
    refused!.()
    assert SwitchLog.take(g.log) == []
    assert health(g) == before
    assert ask!(g) == {200, "a"}
    assert [{:choose, {:trial, _} = trial} | reports] = SwitchLog.take(g.log)
    assert {trial, :complete} in reports
    each_once!(g)
    stopped!(g)
  end

  test "bodies that break off never reach the switch: they take no trial, and many do not end the use of a healthy backup",
       ctx do
    g = gateway!(ctx)

    broken! = fn n ->
      before = health(g)

      for _ <- 1..n do
        sock = RawClient.connect!(g.port, [g.ca])
        RawClient.send!(sock, unfinished("y"))
        :ssl.close(sock)
      end

      # Each had its process since its handshake. So they are all over when none is left.
      until!(fn -> connections() == [] end)
      assert health(g) == before
    end

    # Ten would end the stay. The next client would then get the preferred one's failure.
    set(g, a: :e500)
    away!(g)
    broken!.(10)
    assert SwitchLog.take(g.log) == []
    assert ask!(g) == {200, "b"}

    # The trial is still there for the next request, and brings the traffic back.
    set(g, a: :ok)
    due!(g)
    SwitchLog.take(g.log)
    broken!.(1)
    assert SwitchLog.take(g.log) == []
    assert ask!(g) == {200, "a"}
    assert [{:choose, {:trial, _} = trial} | reports] = SwitchLog.take(g.log)
    assert {trial, :complete} in reports
    assert on(g) == :preferred
    each_once!(g)
    stopped!(g)
  end

  test "a silent trial ends at the route's deadline; a body that never arrives ends there too, and takes no trial",
       ctx do
    g = gateway!(ctx, [], 700)
    set(g, a: :silent)
    away!(g)
    due!(g)
    t0 = now()
    raw = chat!(g, unique())
    # The usual answers near a deadline.
    assert parsed(raw).status in [502, 504]
    assert RawClient.values(parsed(raw), "x-should-retry") == ["false"]
    assert [{:choose, {:trial, _} = trial}, {trial, verdict}] = SwitchLog.take(g.log)
    assert verdict in [:failed, :none]
    # Reported or not, the next trial waits. A choice settles one that said nothing.
    assert ask!(g) == {200, "b"}
    assert %{on: :backup, trial: nil} = state = health(g)
    if verdict == :failed, do: assert(state.due >= t0 + 700 + 60_000)
    SwitchLog.take(g.log)

    away!(g)
    due!(g)
    before = health(g)
    sock = RawClient.connect!(g.port, [g.ca])
    RawClient.send!(sock, unfinished("z"))
    assert %{status: 408} = parsed(RawClient.until_closed!(sock))
    assert SwitchLog.take(g.log) == []
    assert health(g) == before

    each_once!(g)
    stopped!(g)
  end

  test "a new route revision starts at home, on its own preferred deployment", ctx do
    g = gateway!(ctx)
    set(g, a: :e500)
    for _ <- 1..5, do: ask!(g)
    assert ask!(g) == {200, "b"}

    ops = g.c.http.primary.ingress.context
    {:ok, operator} = Principal.new(@tenant, "op", :sandbox, [:route_read, :route_write])
    change = [operator, ops, @route, 1, "a"]
    {:ok, %{plan_digest: digest}} = apply(Route, :plan, change)
    {:ok, _} = apply(Route, :apply, change ++ [digest])

    # Unchanged but for its number: the preferred deployment gets requests again.
    assert ask!(g) == {502, "a"}
    assert %{on: :preferred, score: 6} = health(g)

    each_once!(g)
    stopped!(g)
  end

  # ── requests ────────────────────────────────────────────────────────────

  # One request with a body of its own. `{status or :cut, lane it arrived at by the receipt}`.
  defp ask!(g) do
    raw = chat!(g, unique())
    {_, events} = receipt!(g, id!(raw))
    assert [lane] = for({"dispatch", _, lane, _, _} <- events, do: lane)

    case RawClient.parse(raw) do
      {:ok, %{status: status, rest: ""}} -> {status, lane}
      :more -> {:cut, lane}
    end
  end

  # Remembers each body with its request id, for each_once!/1.
  defp chat!(g, body, port \\ nil) do
    raw = send!(g, post(body), port || g.port)

    case Regex.run(~r/\r\nx-telelem-rid: ([A-Za-z0-9_-]+)\r\n/i, raw) do
      [_, id] -> true = :ets.insert_new(g.sent, {body, id})
      nil -> :ok
    end

    raw
  end

  defp post(body) do
    close = [{"connection", "close"}]
    RawClient.post("/v1/chat/completions", "Bearer " <> @token, body, close)
  end

  # The head of a request with a body of `bytes`.
  defp announced(bytes) do
    headers = [{"authorization", "Bearer " <> @token}, {"content-length", "#{bytes}"}]
    RawClient.request("POST", "/v1/chat/completions", headers)
  end

  # The open connections of the gateway with the switch.
  defp connections do
    {:ok, tests} = ExUnit.fetch_test_supervisor()
    [listener] = for {:listener, pid, _, _} <- Supervisor.which_children(tests), do: pid
    {:ok, pids} = ThousandIsland.connection_pids(listener)
    pids
  end

  # A request without the last 100 bytes of its body.
  defp unfinished(char) do
    request = post(String.duplicate(char, 400))
    binary_part(request, 0, byte_size(request) - 100)
  end

  defp send!(g, request, port) do
    sock = RawClient.connect!(port, [g.ca])
    RawClient.send!(sock, request)
    raw = RawClient.until_closed!(sock)
    :ssl.close(sock)
    raw
  end

  defp unique, do: "marker-#{System.unique_integer([:positive])}"

  defp parsed(raw) do
    assert {:ok, response} = RawClient.parse(raw)
    response
  end

  defp id!(raw) do
    assert [_, id] = Regex.run(~r/\r\nx-telelem-rid: ([A-Za-z0-9_-]+)\r\n/i, raw)
    id
  end

  # {outcome, events} of a complete receipt, read by its client.
  defp receipt!(g, id) do
    %{"completeness" => "complete", "observed_outcome" => outcome} = r = raw_receipt!(g, id)
    keys = ~w(kind attempt deployment_id outcome exposure)
    {outcome, for(e <- r["events"], do: keys |> Enum.map(&e[&1]) |> List.to_tuple())}
  end

  defp raw_receipt!(g, id) do
    headers = [{"authorization", "Bearer " <> @token}]
    raw = send!(g, RawClient.request("GET", "/v1/receipts/" <> id, headers), g.port)
    assert %{status: 200, body: body} = parsed(raw)
    JSON.decode!(body)
  end

  defp short({_outcome, events}), do: for({kind, n, lane, _, _} <- events, do: {kind, n, lane})

  # Everything that a client can see of one request, without what always differs: its id, the
  # date and the times. `lanes` renames deployments.
  defp seen(g, raw, lanes \\ %{}) do
    id = id!(raw)

    answer =
      case RawClient.parse(raw) do
        {:ok, r} -> {r.status, Enum.reject(r.headers, &varies?/1), r.body, r.rest}
        :more -> raw |> String.replace(id, "ID") |> String.replace(~r/\r\ndate: [^\r]+/, "")
      end

    receipt = g |> raw_receipt!(id) |> Map.delete("request_id")

    events =
      for e <- receipt["events"] do
        e |> Map.delete("at_ms") |> Map.update!("deployment_id", &Map.get(lanes, &1, &1))
      end

    {answer, %{receipt | "events" => events}}
  end

  defp varies?({name, _}), do: name in ["x-telelem-rid", "date"]

  # ── what the upstreams saw ──────────────────────────────────────────────

  # Body => its lanes, over both upstreams. No body arrived twice at one of them, and each
  # arrived exactly where its receipt's dispatches say: at both only if the receipt has the
  # one event that allows it. A dispatch that no upstream saw would be missing here.
  defp each_once!(g) do
    arrivals = arrivals("a", :a) ++ arrivals("b", :b)
    assert arrivals == Enum.uniq(arrivals)
    arrived = Enum.group_by(arrivals, &elem(&1, 0), &elem(&1, 1))

    named =
      for {body, id} <- :ets.tab2list(g.sent),
          events = short(receipt!(g, id)),
          lanes = for({"dispatch", _, lane} <- events, do: lane),
          lanes != [],
          into: %{} do
        refused = for {"upstream_refused", n, lane} <- events, do: {n, lane}
        assert refused == if(length(lanes) == 2, do: [{1, "a"}], else: [])
        {body, lanes}
      end

    assert named == arrived
    arrived
  end

  # Leaves the messages, so that a later call counts everything again.
  defp arrivals(name, lane) do
    {:messages, ms} = Process.info(self(), :messages)
    for {^lane, {:request, _, _, body}} <- ms, do: {body, name}
  end

  defp peers(lane) do
    {:messages, ms} = Process.info(self(), :messages)
    for {^lane, {:conn, n, pid}} <- ms, into: %{}, do: {n, pid}
  end

  # ── the switch ──────────────────────────────────────────────────────────

  defp health(g), do: SwitchLog.health(g.c.switch)
  defp on(g), do: health(g).on
  defp home!(g), do: SwitchLog.put(g.c.switch, 1, &SwitchLog.home/1)
  defp away!(g), do: SwitchLog.put(g.c.switch, 1, &SwitchLog.away/1)
  defp due!(g), do: SwitchLog.put(g.c.switch, 1, &SwitchLog.trial_due/1)

  defp kill_switch!(g) do
    pid = g.c.switch
    ref = Process.monitor(pid)
    Process.exit(pid, :kill)
    assert_receive {:DOWN, ^ref, :process, ^pid, :killed}, @t
  end

  defp verdicts(n, reports), do: List.flatten(for _ <- 1..n, do: [:choose | reports])

  # The switch can be gone.
  defp quietly(fun) do
    fun.()
  catch
    :exit, _ -> :ok
    :error, _ -> :ok
  end

  # ── gateway ─────────────────────────────────────────────────────────────

  # What a lane does with its next requests.
  defp set(g, lanes), do: for({lane, does} <- lanes, do: true = :ets.insert(g.does, {lane, does}))

  # Both answer the same: arrivals and receipts tell them apart.
  defp steps(does, lane, at) do
    case :ets.lookup_element(does, lane, 2) do
      :ok -> [@head, chunk(all("answer")), @last]
      :cut -> [@head, chunk(event("x")), :close]
      :hold -> [@head, :hold]
      {:random, percent} -> random(:erlang.phash2({lane, at}, 100), percent)
      fault -> Map.fetch!(@faults, fault)
    end
  end

  # The same mix for every run: refusals, errors, closes and cuts.
  defp random(n, percent) when n < percent do
    case rem(n, 5) do
      0 -> [@head, chunk(event("x")), :close]
      1 -> [:close]
      2 -> @faults.e500
      3 -> @faults.e429
      4 -> @faults.e503
    end
  end

  defp random(_n, _percent), do: [@head, chunk(all("answer")), @last]

  # `lanes`: `:refusing` for one that refuses every connect.
  defp gateway!(%{tmp_dir: dir}, lanes \\ [], deadline_ms \\ 30_000) do
    pki = pki()
    does = :ets.new(:does, [:public])
    sent = :ets.new(:sent, [:public])
    for lane <- [:a, :b], do: :ets.insert(does, {lane, :ok})

    ports =
      for lane <- [:a, :b], into: %{} do
        script = &steps(does, lane, &1)

        port =
          if lanes[lane] == :refusing,
            do: refusing_port(),
            else: Peer.start(pki, script, &{lane, &1}).port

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
        max_attempts: 2
      )

    :ok = FileStore.provision(store_dir, @tenant, rev)

    {:ok, store} =
      FileStore.start(
        name: :telelem_route_switch_store,
        dir: store_dir,
        tenant_id: @tenant,
        route_id: @route
      )

    on_exit(fn -> if Process.alive?(store), do: FileStore.stop(store) end)
    ca_pem = :public_key.pem_encode([{:Certificate, pki.ca, :not_encrypted}])

    targets =
      for {lane, port} <- ports, into: %{} do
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
    without = put_in(c.http.primary.ingress.switch, nil)

    %{
      c: c,
      ca: pki.ca,
      does: does,
      sent: sent,
      log: SwitchLog.start(c.switch),
      port: listen!(pki, c.http, :listener),
      today: listen!(pki, without.http, :today)
    }
  end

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
    for id <- [:listener, :today], do: :ok = stop_supervised(id)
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

  defp all(text), do: event(text) <> sse(%{}, "stop") <> "data: [DONE]\n\n"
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
