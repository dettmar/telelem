defmodule Telelem.Serve.FaultNodeTest do
  @moduledoc """
  Smoke test of the M2a fault process, `integration/m2a/faults/node.exs` (its README has
  the commands and limits), offline:

      TLS client (this VM) --> the fault node (child VM) --> upstreams "a" and "b" (this VM)

  The first test kills the authority once, in the middle of a stream, and checks:

    * a new authority pid, the dispatched grant unresolved with its unit still held and
      refused by the successor, a cut response, and a next call that completes;
    * a receipt of the other tenant and a missing one are the same 404 bytes (apart from
      the `date` line) in both directions, while each tenant can read its own.

  The second kills it while the upstream holds the request before its headers. The client's
  502 names the request by the one id that is new in the node's list of receipt ids, and the
  receipt is then read with the client's token over HTTP: failed, exposure possible.

  The third uses every other command once: an observer that is killed during a stream, a
  coordinator that is killed during one, a paused receipts store, the process list, and the
  holder of upstream connections, killed between two requests.

  The last ones are about kept client connections on the complete composition: receipts and
  credentials per request, authority loss, a client that leaves, slots, the connection limit
  with a stop, open files, and the output of a crash. `keepalive_test.exs` has the rules one by one.

  The client is a raw TLS socket, so a cut response is one without the last chunk. State
  that settles later is read again until it is as expected. No elapsed time is evidence:
  timeouts only end a hang.

  Not shown: the stock SDK, the artifact, the foreground loop, the file and network audit,
  a full pending buffer, or authority loss after the stream's end (the test A3 of
  `fallback_test.exs`).

      scripts/mix test test/telelem/serve/fault_node_test.exs --seed 0
  """
  use ExUnit.Case, async: false

  alias Telelem.Ops.FileStore
  alias Telelem.Route.Revision
  alias Telelem.Serve.Sizing
  alias Telelem.Test.Serve.RawClient

  @moduletag :tmp_dir
  @moduletag :capture_log
  @moduletag timeout: 180_000

  @node_script Path.expand("../../../integration/m2a/faults/node.exs", __DIR__)
  @fixture Path.expand("../../../integration/m2a/route-store/boot_fixture.exs", __DIR__)
  @sys_config Path.expand("../../../scripts/runtime/sys.config", __DIR__)
  @node_apps [
    :telelem,
    :elixir,
    :logger,
    :eex,
    :bandit,
    :thousand_island,
    :plug,
    :plug_crypto,
    :mime,
    :telemetry,
    :hpax,
    :websock,
    :mint
  ]
  # `-extra` arguments are read back as data, so no path is spliced into code.
  @eval "{ok,_}=application:ensure_all_started(elixir)," <>
          "[F,S,M,T]=[list_to_binary(A)||A<-init:get_plain_arguments()]," <>
          "'Elixir.Code':require_file(F)," <>
          "'Elixir.Telelem.Integration.FaultNode':main(S,M,T)."

  # The node is killed at @hard_limit_s; a wait for its next line ends a little later.
  @hard_limit_s 60
  @reply_ms 65_000
  @io_ms 15_000
  @last_chunk "0\r\n\r\n"

  defmodule Upstream do
    @moduledoc false
    # Reports each request, sends one event, and completes the stream. A request that says
    # "silent" waits for `:go` before the headers, one that says "hold" after that event. One
    # that says "flood" also waits there, then sends events until the gateway hangs up.
    @behaviour Plug
    import Plug.Conn

    @impl true
    def init(opts), do: opts

    @impl true
    def call(conn, {test, id}) do
      {:ok, body, conn} = read_body(conn)
      %{"messages" => [%{"content" => text}]} = JSON.decode!(body)
      send(test, {:upstream, id, text, self()})
      if text == "silent", do: receive(do: (:go -> :ok))
      conn = conn |> put_resp_content_type("text/event-stream") |> send_chunked(200)
      {:ok, conn} = chunk(conn, event(%{content: "from #{id}: #{text}"}, nil))
      if text in ["hold", "flood"], do: receive(do: (:go -> :ok))
      if text == "flood", do: flood(conn, test), else: complete(conn)
    end

    defp complete(conn) do
      {:ok, conn} = chunk(conn, event(%{}, "stop"))
      {:ok, conn} = chunk(conn, "data: [DONE]\n\n")
      conn
    end

    defp flood(conn, test) do
      case chunk(conn, event(%{content: String.duplicate("x", 10_000)}, nil)) do
        {:ok, conn} -> flood(conn, test)
        {:error, _} -> send(test, :hung_up)
      end

      conn
    end

    defp event(delta, finish) do
      choice = %{index: 0, delta: delta, finish_reason: finish}
      data = %{id: "synthetic", object: "chat.completion.chunk", choices: [choice]}
      "data: " <> JSON.encode!(data) <> "\n\n"
    end
  end

  test "authority loss and tenant isolation", %{tmp_dir: tmp} do
    node = start_node(tmp)

    assert %{"incarnation" => 1, "active" => 0, "grants" => [], "authority" => first} =
             before = ask(node, "grants")

    # Units are counted, and limit nothing.
    assert %{"encumbered_units" => 0, "available_units" => "infinity"} = before

    # One stream is under way: its first event has reached the client.
    {sock, _upstream, seen} = hold(node)

    assert %{"active" => 1, "encumbered_units" => 1, "authority" => ^first} =
             held = ask(node, "grants")

    assert [%{"grant" => "1.1", "state" => "dispatched"}] = held["grants"]

    assert %{"killed" => ^first, "down" => ":killed", "successor" => second, "incarnation" => 2} =
             ask(node, "kill-authority")

    assert is_binary(second) and second != first

    # Cut: the client got no marker and no last chunk.
    cut = seen <> rest(sock)
    refute cut =~ "[DONE]"
    refute String.ends_with?(cut, @last_chunk)

    # Nothing is given back.
    lost = settled(node)
    assert %{"authority" => ^second, "incarnation" => 2, "spent_units" => 0} = lost
    assert lost["encumbered_units"] == 1 and lost["available_units"] == "infinity"
    assert [%{"grant" => "1.1", "state" => "unresolved"}] = lost["grants"]

    assert ask(node, "old-grants") ==
             %{"old_grants" => [%{"grant" => "1.1", "refused" => ":stale_incarnation"}]}

    cut_receipt = json(receipt(node, node.client, rid(cut)))
    assert %{"completeness" => "complete", "observed_outcome" => "incomplete"} = cut_receipt
    assert cut_receipt["exposure"] == "possible"
    assert kinds(cut_receipt) == ~w(ingress dispatch commit authority_down terminal)

    # The next call completes, under the successor and its own grant.
    served = rest(chat(node, "serve"))
    assert complete?(served), served
    assert %{"authority" => ^second, "spent_units" => 0} = next = settled(node)
    assert next["encumbered_units"] == 2 and next["available_units"] == "infinity"

    assert for(g <- next["grants"], do: {g["grant"], g["state"]}) ==
             [{"1.1", "unresolved"}, {"2.2", "unresolved"}]

    assert %{"observed_outcome" => "done"} = json(receipt(node, node.client, rid(served)))

    # Tenant isolation, both ways. Control: each tenant reads its own receipt.
    ours = rid(served)
    assert %{"request_id" => theirs} = ask(node, "second-receipt")
    assert %{"request_id" => ^ours} = json(receipt(node, node.client, ours))
    assert %{"request_id" => ^theirs} = json(receipt(node, node.second, theirs))

    asked = [
      {node.client, theirs},
      {node.client, "missing"},
      {node.second, ours},
      {node.second, "missing"}
    ]

    refused = for {token, id} <- asked, do: without_date(receipt(node, token, id))
    assert [<<"HTTP/1.1 404", _::binary>>] = Enum.uniq(refused)

    stop_node(node)
    assert arrivals() == [{"a", "serve"}]
  end

  test "authority loss before the response headers", %{tmp_dir: tmp} do
    node = start_node(tmp)
    assert receipt_ids(node) == []

    # Control: the list has the id that an ordinary response carries.
    served = rest(chat(node, "serve"))
    assert complete?(served), served
    earlier = [{"local", rid(served)}]
    assert receipt_ids(node) == earlier
    settled(node)

    # The upstream has the one request and is silent, so its id is the one new entry.
    sock = chat(node, "silent")
    assert_receive {:upstream, "a", "silent", _upstream}, @io_ms
    assert [{"local", id}] = receipt_ids(node) -- earlier

    assert %{"down" => ":killed", "successor" => second} = ask(node, "kill-authority")
    assert is_binary(second)

    # A fixed answer whose only trace of the request is its id.
    refused = rest(sock)
    assert String.starts_with?(refused, "HTTP/1.1 502"), refused
    assert rid(refused) == id
    assert refused =~ ~s("code":"bad_gateway"}})
    assert receipt_ids(node) == earlier ++ [{"local", id}]

    # Its receipt, over the authenticated endpoint.
    failed = json(receipt(node, node.client, id))
    assert %{"request_id" => ^id, "completeness" => "complete"} = failed
    assert %{"observed_outcome" => "failed", "exposure" => "possible"} = failed
    assert kinds(failed) == ~w(ingress dispatch authority_down terminal)

    assert %{"authority" => ^second, "spent_units" => 0, "encumbered_units" => 2} =
             lost = settled(node)

    assert for(g <- lost["grants"], do: {g["grant"], g["state"]}) ==
             [{"1.1", "unresolved"}, {"1.2", "unresolved"}]

    stop_node(node)
    # The held request was taken above; "b" got none.
    assert arrivals() == [{"a", "serve"}]
  end

  test "observer and coordinator loss and a paused receipts store", %{tmp_dir: tmp} do
    node = start_node(tmp)

    assert %{"processes" => %{"Telelem.Receipts.Store.init/1" => 1}} = ask(node, "processes")

    # The observer really observes: it is told that the first request's owner is gone.
    assert %{"error" => "refused"} = ask(node, "observer")
    assert %{"observer" => observer} = ask(node, "attach-observer")
    assert complete?(rest(chat(node, "serve")))
    told = await(node, "observer", &(&1["seen"] == %{"owner_down" => 1}))
    assert told["observer"] == observer
    settled(node)

    # Its death during a stream changes nothing for that stream.
    {sock, upstream, seen} = hold(node)
    assert %{"killed" => ^observer, "down" => ":killed"} = ask(node, "kill-observer")
    send(upstream, :go)
    served = seen <> rest(sock)
    assert complete?(served), served

    assert %{"completeness" => "complete", "observed_outcome" => "done"} =
             json(receipt(node, node.client, rid(served)))

    settled(node)

    # With its only writer gone, the evidence has no terminal and says so. The held stream
    # has a coordinator, so a single one is that one.
    {sock, _upstream, seen} = hold(node)
    assert %{"down" => ":killed"} = await(node, "kill-coordinator", &is_binary(&1["killed"]))
    cut = seen <> rest(sock)
    refute String.ends_with?(cut, @last_chunk)
    orphan = json(receipt(node, node.client, rid(cut)))
    assert %{"completeness" => "incomplete", "observed_outcome" => "not_observed"} = orphan
    assert %{"gaps" => ["no_terminal"], "exposure" => "unknown"} = orphan
    assert kinds(orphan) == ~w(ingress dispatch commit)
    settled(node)

    # A paused store delays no request. Its evidence waits, and is all there afterwards.
    assert %{"store" => "paused"} = ask(node, "pause-store")
    paused = ask(node, "store")
    served = rest(chat(node, "serve"))
    assert complete?(served), served
    waiting = ask(node, "store")
    assert waiting["pending"] == paused["pending"] + 4
    assert %{"overflow" => 0, "loss?" => false} = waiting
    assert List.last(receipt_ids(node)) == {"local", rid(served)}
    assert %{"store" => "running"} = ask(node, "resume-store")

    assert %{"completeness" => "complete", "observed_outcome" => "done"} =
             json(receipt(node, node.client, rid(served)))

    settled(node)

    # Its upstream connection is kept. The holder's death closes it, and the next request
    # brings its own, which the next holder keeps.
    one_kept = &match?(%{"idle" => 1, "offered" => 0, "lent" => 0}, &1["holder"])
    await(node, "holder", one_kept)
    assert %{"down" => ":killed"} = ask(node, "kill-holder")
    assert complete?(rest(chat(node, "serve")))
    await(node, "holder", one_kept)
    settled(node)
    stop_node(node)
    # The two held requests were taken by hold/1.
    assert arrivals() == List.duplicate({"a", "serve"}, 3)
  end

  test "a kept connection: each request has its own receipt, credential and authority",
       %{tmp_dir: tmp} do
    node = start_node(tmp)
    sock = connect(node)

    ids =
      for text <- ["one", "two", "three"] do
        response = kept!(node, sock, text)
        [id] = RawClient.values(response, "x-telelem-rid")
        done = json(receipt(node, node.client, id))
        assert %{"completeness" => "complete", "observed_outcome" => "done"} = done
        assert kinds(done) == ~w(ingress dispatch commit terminal)
        id
      end

    assert length(Enum.uniq(ids)) == 3

    # The connection is still open, and nothing of the three requests is left but the
    # holder, with the upstream connection that all three used, and the body budget.
    assert %{"spent_units" => 0, "encumbered_units" => 3} = settled(node)
    idle = &(&1["processes"] |> Map.keys() |> Enum.filter(fn mfa -> mfa =~ ~r/Handoff|Wire/ end))
    left = ["Telelem.Wire.BodyBudget.init/1", "Telelem.Wire.Holder.init/1"]
    await(node, "processes", &(Enum.sort(idle.(&1)) == left))
    await(node, "holder", &match?(%{"idle" => 1}, &1["holder"]))
    assert %{"connections" => 1} = ask(node, "connections")

    # Its authority dies while it is idle: the next request on it has the successor.
    assert %{"incarnation" => 2} = ask(node, "kill-authority")
    kept!(node, sock, "four")
    assert %{"grants" => grants} = settled(node)
    assert List.last(grants)["grant"] =~ ~r/\A2\./

    # And during a request: that one is cut and the connection closed, so the request sent
    # behind it is never started.
    RawClient.send!(sock, bytes(node.client, "hold") <> bytes(node.client, "behind"))
    assert_receive {:upstream, "a", "hold", _upstream}, @io_ms
    seen = read_until(sock, "from a")
    assert %{"incarnation" => 3} = ask(node, "kill-authority")
    cut = RawClient.until_closed!(sock, seen)
    assert RawClient.parse(cut) == :more
    refute cut =~ "[DONE]"
    lost = json(receipt(node, node.client, rid(cut)))
    assert %{"observed_outcome" => "incomplete", "exposure" => "possible"} = lost
    settled(node)

    # A credential counts for its own request only: one that may not dispatch, then none.
    for {auth, status} <- [{["Bearer ", node.second], 403}, {nil, 401}] do
      sock = connect(node)
      kept!(node, sock, "mine")
      RawClient.send!(sock, bytes_as(auth, "theirs"))
      raw = RawClient.until_closed!(sock)
      assert {:ok, %{status: ^status, rest: ""}} = RawClient.parse(raw)
      settled(node)
    end

    stop_node(node)
    assert for({_, text} <- arrivals(), do: text) == ~w(one two three four mine mine)
  end

  test "a client that leaves during a later request: its attempt and slot end, others go on",
       %{tmp_dir: tmp} do
    node = start_node(tmp)
    [leaves, stays] = for _ <- 1..2, do: connect(node)
    for sock <- [leaves, stays], do: kept!(node, sock, "before")

    RawClient.send!(leaves, bytes(node.client, "flood"))
    assert_receive {:upstream, "a", "flood", upstream}, @io_ms
    cut = read_until(leaves, "from a")
    :ok = :ssl.close(leaves)
    assert %{"active" => 1} = ask(node, "grants")
    send(upstream, :go)
    assert_receive :hung_up, @io_ms
    settled(node)

    left = json(receipt(node, node.client, rid(cut)))
    assert %{"completeness" => "complete", "observed_outcome" => "incomplete"} = left

    after_it = kept!(node, stays, "after")
    refute after_it.body =~ "xxx"
    settled(node)
    await(node, "connections", &(&1["connections"] == 1))
    stop_node(node)
  end

  test "128 kept clients at full speed: each answer is its own, needless 503s are rare, every slot returns; then 32 share the upstream connections that are kept",
       %{tmp_dir: tmp} do
    node = start_node(tmp)
    results = busy_clients(node, "storm", 128, 20)

    # There are as many slots as clients. The gateway waits for the slot before it ends a
    # stream, but nothing guarantees the order, so a 503 is allowed. Without that wait they
    # were 6 to 7 % here.
    served = Enum.count(results, &(&1 == :served))
    assert length(results) - served <= div(length(results), 100)

    assert %{"active" => 0} = settled(node)
    kept!(node, connect(node), "after")
    counts = ask(node, "holder")["holder"]
    assert counts |> Map.values() |> Enum.sum() <= 32

    # As many clients as the same holder may keep connections, so it has room for each.
    assert Enum.uniq(busy_clients(node, "calm", 32, 20)) == [:served]
    settled(node)
    stop_node(node)

    # A request without a slot reached no upstream.
    arrivals = arrivals_with_handler()
    assert length(arrivals) == served + 1 + 32 * 20

    # An upstream's process has one connection. Requests share them, which is what these two
    # bounds protect: without it each request would open its own.
    opened = fn phase ->
      for({_, text, conn} <- arrivals, text =~ phase, do: conn) |> Enum.uniq() |> length()
    end

    # Among the 32 none is ever in the way of another, so the 32 connections do for all 640
    # requests, however the clients are scheduled. Twice that leaves room for one that is
    # replaced, as after 3 s without a request.
    assert opened.("calm") <= 64

    # With 128 clients it depends on how many end at once, since only 32 connections can wait
    # for the next request and the rest are closed. At worst all 128 go in step: then each
    # round after the first opens 96. On 4 CPUs it was 500 to 800 in all.
    assert opened.("storm") <= 128 + 19 * (128 - 32)
  end

  test "with 128 slots the limit is 320 kept connections, one open file each; an orderly stop with all of them idle",
       %{tmp_dir: tmp} do
    node = start_node(tmp)
    own = ask(node, "holder")["open_files"]
    test = self()

    # Each of the four acceptors serves 80 and holds one more before its handshake.
    for _ <- 1..324 do
      spawn_link(fn ->
        sock = RawClient.connect!(node.listener, node.cacerts, 60_000)
        :ok = :ssl.controlling_process(sock, test)
        send(test, {:connected, sock})
      end)
    end

    socks =
      for _ <- 1..320 do
        assert_receive {:connected, sock}, 30_000
        sock
      end

    socks
    |> Task.async_stream(&kept!(node, &1, "one of many"), max_concurrency: 32, timeout: 60_000)
    |> Enum.each(fn {:ok, _response} -> :ok end)

    assert %{"connections" => 320} = ask(node, "connections")
    refute_received {:connected, _}

    # The budget: 320 clients and 4 that wait, 128 upstream connections in use and 32 with
    # the holder. No attempt runs here, so only the holder's are there.
    assert %{"holder" => held, "open_files" => files} = ask(node, "holder")
    upstream = held |> Map.values() |> Enum.sum()
    assert_in_delta files, own + 324 + upstream, 4
    # What the limits were derived with. The VM's own files are fewer than the 64 set aside.
    assert own <= 64
    assert Sizing.files(128) == 64 + 324 + 128 + 32

    # Room for one: exactly one of those that wait gets it.
    :ok = :ssl.close(hd(socks))
    assert_receive {:connected, next}, @io_ms
    kept!(node, next, "next")
    refute_received {:connected, _}
    settled(node)

    # The node reports a stop only if its listener did so within its own 1,000 ms.
    stop_node(node)
    for sock <- [next | tl(socks)], do: assert(RawClient.until_closed!(sock) == "")
  end

  test "a crash on a later request of a kept connection prints nothing", %{tmp_dir: tmp} do
    node = start_node(tmp)
    sock = connect(node)
    kept!(node, sock, "first")
    settled(node)

    # From the second request on, the raw request is a message to the connection process, and
    # so part of its crash report. `keepalive_test.exs` has the control: in a VM without the
    # gateway's containment, this same crash does print the request.
    assert %{"broken" => _} = ask(node, "break-connection")
    RawClient.send!(sock, bytes(node.client, "crash"))
    assert RawClient.until_closed!(sock) == ""
    await(node, "connections", &(&1["connections"] == 0))

    # Another client is served. Each line of standard output was the answer to a command.
    kept!(node, connect(node), "next")
    settled(node)
    stop_node(node)
    assert File.read!(node.stderr) == ""
    refute_received {_port, {:data, _}}
    assert for({_, text} <- arrivals(), do: text) == ~w(first next)
  end

  # `clients` at once, each on a connection of its own. What became of every request.
  defp busy_clients(node, phase, clients, rounds) do
    1..clients
    |> Task.async_stream(&busy_client(node, "#{phase} #{&1}", rounds),
      max_concurrency: clients,
      timeout: 60_000
    )
    |> Enum.flat_map(fn {:ok, results} -> results end)
  end

  # `rounds` requests, each sent as soon as the answer before it is complete.
  defp busy_client(node, name, rounds) do
    {results, _sock} =
      Enum.map_reduce(1..rounds, connect(node), fn round, sock ->
        text = "client #{name} round #{round}"
        RawClient.send!(sock, bytes(node.client, text))

        case RawClient.response!(sock) do
          %{status: 200, rest: ""} = response ->
            assert own?(response, text)
            {:served, sock}

          %{status: 503, rest: ""} = refused ->
            assert RawClient.values(refused, "connection") == ["close"]
            :ssl.close(sock)
            {:no_slot, connect(node)}
        end
      end)

    results
  end

  # ── Commands ────────────────────────────────────────────────────────────

  defp ask(node, command) do
    Port.command(node.port, command <> "\n")
    reply(node)
  end

  # Asks again until the answer is as expected. The node's own time limit ends a hang.
  defp await(node, command, expected?) do
    answer = ask(node, command)
    if expected?.(answer), do: answer, else: await(node, command, expected?)
  end

  # The grants, once no attempt holds the slot any more.
  defp settled(node), do: await(node, "grants", &(&1["active"] == 0))

  # {tenant, request id} of every receipt the node's store knows, oldest first.
  defp receipt_ids(node) do
    %{"receipts" => receipts} = ask(node, "receipt-ids")
    for receipt <- receipts, do: {receipt["tenant"], receipt["request_id"]}
  end

  defp reply(%{port: port} = node) do
    receive do
      {^port, {:data, {:eol, line}}} ->
        JSON.decode!(line)

      {^port, {:exit_status, status}} ->
        flunk("the node exited with #{status}: #{File.read!(node.stderr)}")
    after
      @reply_ms -> flunk("no answer from the node")
    end
  end

  # ── Requests on a kept connection ───────────────────────────────────────

  defp connect(node), do: RawClient.connect!(node.listener, node.cacerts)

  # One complete stream that carries this request's own text, on a connection that stays open.
  defp kept!(node, sock, text) do
    RawClient.send!(sock, bytes(node.client, text))
    response = RawClient.response!(sock)
    assert response.status == 200 and response.rest == "" and own?(response, text)
    assert RawClient.values(response, "connection") == []
    response
  end

  defp own?(response, text) do
    [first | _] = String.split(response.body, "\n\n")
    first =~ ~s("from a: #{text}") and String.ends_with?(response.body, "data: [DONE]\n\n")
  end

  defp bytes(token, text), do: bytes_as(["Bearer ", token], text)

  defp bytes_as(auth, text) do
    body = chat_body(text)
    length = {"content-length", Integer.to_string(byte_size(body))}
    headers = if auth, do: [length, {"authorization", auth}], else: [length]
    RawClient.request("POST", "/v1/chat/completions", headers, body)
  end

  # ── Requests: one per connection, none retried ──────────────────────────

  # A stream held after its first event: {socket, upstream handler, bytes so far}.
  defp hold(node) do
    sock = chat(node, "hold")
    assert_receive {:upstream, "a", "hold", upstream}, @io_ms
    {sock, upstream, read_until(sock, "from a")}
  end

  defp chat_body(text) do
    messages = [%{role: "user", content: text}]
    JSON.encode!(%{model: "synthetic", stream: true, messages: messages})
  end

  defp chat(node, text) do
    body = chat_body(text)

    head = [
      "content-type: application/json\r\n",
      # `rest/1` reads to the end of the connection.
      "connection: close\r\n",
      "content-length: #{byte_size(body)}\r\n"
    ]

    open(node, "POST /v1/chat/completions", node.client, head, body)
  end

  # The complete raw response.
  defp receipt(node, token, id), do: rest(open(node, "GET /v1/receipts/" <> id, token, [], ""))

  defp open(node, request, token, head, body) do
    opts = [
      :binary,
      active: false,
      cacerts: node.cacerts,
      verify: :verify_peer,
      server_name_indication: ~c"localhost",
      versions: [:"tlsv1.3"],
      log_level: :none
    ]

    {:ok, sock} = :ssl.connect({127, 0, 0, 1}, node.listener, opts, @io_ms)

    head = [
      request <> " HTTP/1.1\r\n",
      "host: localhost:#{node.listener}\r\n",
      "authorization: Bearer #{token}\r\n",
      head,
      "\r\n"
    ]

    :ok = :ssl.send(sock, [head, body])
    sock
  end

  defp read_until(sock, text, acc \\ "") do
    if String.contains?(acc, text) do
      acc
    else
      {:ok, data} = :ssl.recv(sock, 0, @io_ms)
      read_until(sock, text, acc <> data)
    end
  end

  # Everything up to the end of the connection, however it ends. A timeout is no end.
  defp rest(sock, acc \\ "") do
    case :ssl.recv(sock, 0, @io_ms) do
      {:ok, data} ->
        rest(sock, acc <> data)

      {:error, reason} when reason != :timeout ->
        :ssl.close(sock)
        acc
    end
  end

  defp complete?(raw) do
    String.starts_with?(raw, "HTTP/1.1 200") and raw =~ "from a" and
      raw =~ "data: [DONE]\n\n" and String.ends_with?(raw, @last_chunk)
  end

  defp rid(raw) do
    assert [[_, id]] = Regex.scan(~r/\r\nx-telelem-rid: ([A-Za-z0-9_-]+)\r\n/i, raw)
    id
  end

  defp json(raw) do
    assert ["HTTP/1.1 200" <> _, body] = String.split(raw, "\r\n\r\n", parts: 2)
    JSON.decode!(body)
  end

  # Exactly one `date` line, taken out.
  defp without_date(raw) do
    assert [head, tail] = String.split(raw, ~r/\r\ndate: [^\r\n]*/i)
    head <> tail
  end

  defp kinds(receipt), do: for(event <- receipt["events"], do: event["kind"])

  # ── Boot directory, store, upstreams and the node ───────────────────────

  defp start_node(tmp) do
    # A node that dies early must become a failed assertion, not this process's exit.
    Process.flag(:trap_exit, true)
    sandbox = dir(tmp, "sbx")
    [boot, store] = for name <- ["boot", "store"], do: dir(sandbox, name)
    peer = dir(tmp, "peer")
    [client, second] = for kind <- ["client-", "second-"], do: token(kind)

    generate([boot, "local", "--peer-dir", peer, "--client-token-sha256", hex(client)])
    ports = Map.new(["a", "b"], &{&1, start_upstream(&1, peer)})
    manifest_sha256 = localize(boot, store, ports)
    :ok = FileStore.provision(store, "local", revision())

    stderr = Path.join(tmp, "node.stderr")
    port = spawn_node(stderr, [sandbox, manifest_sha256, hex(second)])
    node = %{port: port, stderr: stderr, client: client, second: second}
    assert %{"event" => "ready", "port" => listener} = reply(node)
    [{:Certificate, ca}] = pem(boot, "fixture-ca.pem")
    Map.merge(node, %{listener: listener, cacerts: [ca]})
  end

  # An orderly stop of the node, then of both upstreams.
  defp stop_node(%{port: port} = node) do
    assert ask(node, "stop") == %{"event" => "stopped"}
    assert_receive {^port, {:exit_status, 0}}, @reply_ms
    for id <- ["a", "b"], do: :ok = stop_supervised({:upstream, id})
  end

  # Handlers end with their listener, so after stop_node/1 every arrival is here.
  defp arrivals, do: for({id, text, _handler} <- arrivals_with_handler(), do: {id, text})

  # An upstream's handler process serves one connection.
  defp arrivals_with_handler do
    receive do
      {:upstream, id, text, handler} -> [{id, text, handler} | arrivals_with_handler()]
    after
      0 -> []
    end
  end

  defp dir(parent, name) do
    path = Path.join(parent, name)
    File.mkdir!(path)
    File.chmod!(path, 0o700)
    path
  end

  defp token(kind), do: kind <> Base.encode16(:crypto.strong_rand_bytes(16), case: :lower)
  defp hex(bin), do: Base.encode16(:crypto.hash(:sha256, bin), case: :lower)

  defp generate(args) do
    elixir = System.find_executable("elixir") || flunk("elixir not on PATH")
    env = [{"ERL_AFLAGS", nil}, {"ELIXIR_ERL_OPTIONS", nil}]
    {out, status} = System.cmd(elixir, [@fixture | args], stderr_to_stdout: true, env: env)
    assert status == 0, out
  end

  # The fixture writes the container's paths and fixed ports. Puts this test's in, and the
  # changed file's entry in the manifest. Returns the manifest's SHA-256.
  defp localize(boot, store, ports) do
    targets =
      Map.new(ports, fn {id, port} ->
        ca = Path.join(boot, "fixture-ca.pem")
        {id, %{"host" => "127.0.0.1", "port" => port, "ca_file" => ca}}
      end)

    edit = &Map.merge(&1, %{"fixture_targets" => targets, "sandbox_store_root" => store})
    bin = rewrite(boot, "bootstrap.json", edit)
    entry = %{"bytes" => byte_size(bin), "sha256" => hex(bin)}

    edit = &(&1 |> Map.put("store_root", store) |> put_in(["files", "bootstrap"], entry))
    boot |> rewrite("manifest.json", edit) |> hex()
  end

  defp rewrite(dir, name, edit) do
    path = Path.join(dir, name)
    bin = path |> File.read!() |> JSON.decode!() |> edit.() |> JSON.encode!()
    File.write!(path, bin)
    bin
  end

  # Fallback is on, so that "b" stays unused because of the rule and not for want of a
  # backup. The deadline is longer than any step here.
  defp revision do
    Revision.new!(
      route_id: "chat",
      rev: 1,
      deployments: ["a", "b"],
      preferred: "a",
      fallback_on_refusal: true,
      deadline_ms: 30_000,
      max_attempts: 2
    )
  end

  defp pem(dir, name) do
    entries = dir |> Path.join(name) |> File.read!() |> :public_key.pem_decode()
    for {type, der, :not_encrypted} <- entries, do: {type, der}
  end

  defp start_upstream(id, peer) do
    [{:Certificate, cert}] = pem(peer, "server.pem")
    [key] = pem(peer, "server.key")

    opts = [
      plug: {Upstream, {self(), id}},
      scheme: :https,
      ip: {127, 0, 0, 1},
      port: 0,
      startup_log: false,
      http_options: [compress: false, log_exceptions_with_status_codes: []],
      thousand_island_options: [
        shutdown_timeout: 200,
        transport_options: [cert: cert, key: key]
      ]
    ]

    pid = start_supervised!({Bandit, opts}, id: {:upstream, id})
    {:ok, {{127, 0, 0, 1}, port}} = ThousandIsland.listener_info(pid)
    port
  end

  # `sh` only redirects the node's fd 2 to a file and execs `timeout`, which kills the VM
  # it started (and nothing else) at @hard_limit_s.
  defp spawn_node(stderr, args) do
    [sh, timeout, erl] =
      for exe <- ~w(sh timeout erl),
          do: System.find_executable(exe) || flunk("#{exe} not on PATH")

    paths =
      Enum.flat_map(@node_apps, fn app ->
        dir = :code.lib_dir(app)
        assert is_list(dir), "no code path for #{app}"
        ["-pa", Path.join(List.to_string(dir), "ebin")]
      end)

    command =
      [timeout, "-s", "KILL", Integer.to_string(@hard_limit_s), erl] ++
        ["-noshell", "-boot", "no_dot_erlang", "-config", @sys_config] ++
        paths ++ ["-eval", @eval, "-extra", @node_script | args]

    # Unset VM flag variables the runner may forward; no crash dump file.
    env =
      for(v <- ~w(ERL_AFLAGS ERL_FLAGS ERL_ZFLAGS ELIXIR_ERL_OPTIONS), do: {~c"#{v}", false}) ++
        [{~c"ERL_CRASH_DUMP_SECONDS", ~c"0"}]

    script = ~S(err=$1; shift; exec "$@" 2>"$err")
    args = ["-c", script, "sh", stderr | command]

    Port.open(
      {:spawn_executable, sh},
      [:binary, :exit_status, :use_stdio, line: 65_536, args: args, env: env]
    )
  end
end
