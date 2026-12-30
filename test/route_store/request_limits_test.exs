for f <- ~w(store_lock boot_check foreground),
    do: Code.require_file("../../scripts/route-store/#{f}.ex", __DIR__)

defmodule RouteStore.RequestLimitsTest.Upstream do
  @moduledoc false
  # Reports each request by its body, its label, then streams two events that carry the
  # label. A "held" label waits for the test's :finish between the two, a "mute" one
  # before the response head; any other does not wait.
  @behaviour Plug
  import Plug.Conn

  @impl true
  def init(opts), do: opts

  @impl true
  def call(conn, {lane, test}) do
    {:ok, label, conn} = read_body(conn)
    send(test, {:arrival, lane, label, self()})
    if String.starts_with?(label, "mute"), do: finish!()
    conn = conn |> put_resp_content_type("text/event-stream") |> send_chunked(200)
    {:ok, conn} = chunk(conn, event("first " <> label))
    if String.starts_with?(label, "held"), do: finish!()

    Enum.reduce(tl(events(label)), conn, fn event, conn ->
      {:ok, conn} = chunk(conn, event)
      conn
    end)
  end

  def events(label),
    do: [event("first " <> label), event("last " <> label), sse(%{}, "stop"), "data: [DONE]\n\n"]

  # A request that the gateway gave up is ended by the server's own stop.
  defp finish!, do: receive(do: (:finish -> :ok))

  defp event(text), do: sse(%{"content" => text}, nil)

  defp sse(delta, finish) do
    choice = %{"index" => 0, "delta" => delta, "finish_reason" => finish}
    "data: " <> JSON.encode!(%{"choices" => [choice]}) <> "\n\n"
  end
end

defmodule RouteStore.RequestLimitsTest.Client do
  @moduledoc false
  # Plug's test adapter, which also tells the test when the response head (with its
  # request id) and each chunk were written.
  alias Plug.Adapters.Test.Conn, as: Inner

  def wrap(%{adapter: {Inner, state}} = conn, test, label),
    do: %{conn | adapter: {__MODULE__, {state, test, label}}}

  def get_http_protocol({state, _, _}), do: Inner.get_http_protocol(state)

  def read_req_body({state, test, label}, opts) do
    {tag, data, state} = Inner.read_req_body(state, opts)
    {tag, data, {state, test, label}}
  end

  def send_resp({state, test, label}, status, headers, body) do
    {:ok, body, state} = Inner.send_resp(state, status, headers, body)
    {:ok, body, {state, test, label}}
  end

  def send_chunked({state, test, label}, status, headers) do
    {:ok, body, state} = Inner.send_chunked(state, status, headers)
    {_, id} = List.keyfind(headers, "x-telelem-rid", 0)
    send(test, {:head, label, id})
    {:ok, body, {state, test, label}}
  end

  def chunk({state, test, label}, bytes) do
    {:ok, body, state} = Inner.chunk(state, bytes)
    send(test, {:chunk, label})
    {:ok, body, {state, test, label}}
  end
end

defmodule RouteStore.RequestLimitsTest do
  @moduledoc """
  Many requests at once through one real `RouteStore.Foreground.Composition`.

  Each request runs `Telelem.Serve.HTTP.call/2` in its own process on Plug's test
  adapter (no client socket, no listener). Its attempt is the real guarded
  `Telelem.Wire.Upstream`, which dials a synthetic Bandit upstream over TLS on loopback
  in this VM. An upstream holds a stream open until the test ends it, so that "at once"
  is a fact and not a matter of speed.

  L1 runs the composition unmodified, with the limits of a box that has 128 slots. The others replace only
  the instance's limits with small ones.

    * L1 128 open streams all complete, each with its own content, id and receipt.
      Request 129 gets 503 and reaches no upstream.
    * L2 the same edge with 4 slots: a fifth is refused, and one is served after one ends.
    * L3 8 requests race for the last 5 units: exactly 5 are sent.
    * L4 authority loss with 6 requests in progress: none is reported as done, the
      successor keeps all 6 units, and it serves the next request.
    * L5 a refused primary gives its slot back before its backup asks for one. In one
      order, forced with `:sys.suspend/1`, another holder takes that slot in between: 503,
      nothing sent. Without it the backup completes.
    * L6 the same unforced: 16 requests race for 4 slots with a refusing primary. Each is
      sent once and completes, or is not sent and gets 503.

  Units are limited in L2 to L6 only; the shipped gateway counts them and limits none
  (`dispatch_budget_test.exs`). Not covered: a client socket, the
  listener, the built artifact, speed and memory.

      scripts/mix test test/route_store/request_limits_test.exs
  """
  use ExUnit.Case, async: false

  alias RouteStore.Foreground.Composition, as: C
  alias RouteStore.RequestLimitsTest.{Client, Upstream}
  alias Telelem.Admission.Authority
  alias Telelem.Instance
  alias Telelem.Ops.FileStore
  alias Telelem.Receipts.Store
  alias Telelem.Route.Revision
  alias Telelem.Sandbox.Bootstrap
  alias Telelem.Serve.{AtLimit, HTTP}
  alias Telelem.Test.Serve.Box

  @moduletag :tmp_dir
  @moduletag :capture_log
  @io 15_000
  @tenant "local"
  @route "chat"
  @token "synthetic-rehearsal-token-0001"
  # Those of a made-up box whose open files allow no more. Its memory would.
  @slots 128
  @san {:Extension, {2, 5, 29, 17}, false, [dNSName: ~c"localhost", iPAddress: <<127, 0, 0, 1>>]}

  test "L1: 128 streams at once all complete, each its own; request 129 is refused and not sent",
       %{tmp_dir: dir} do
    c = composition!(dir, [:serving, :refusing], :shipped)
    labels = for n <- 1..@slots, do: "held #{n}"
    streams = Enum.map(labels, &chat(c, &1))
    upstreams = arrivals!("a", labels)
    ids = heads!(labels)
    assert length(Enum.uniq(Map.values(ids))) == @slots

    # All are open now: every one has its first event, and none can have its last.
    snap = snapshot(c)
    assert %{limits: %{slots: @slots, units: :infinity}, available_units: :infinity} = snap
    assert %{active: @slots, available_slots: 0, encumbered_units: @slots} = snap
    assert Enum.count(snap.grants, fn {_, g} -> g.state == :dispatched end) == @slots

    assert {503, _} = await(chat(c, "now 129"))
    assert snapshot(c) == snap
    assert %{refused: %{slots: 1, memory: 0, large_bodies: 0}} = AtLimit.take(c.http.at_limit)

    # Ended in the opposite order.
    for label <- Enum.reverse(labels), do: send(upstreams[label], :finish)

    for {label, stream} <- Enum.zip(labels, streams),
        do: assert({label, await(stream)} == {label, {200, whole(label)}})

    for {label, id} <- ids, do: assert({label, "done"} == {label, outcome!(c, id)})
    assert %{overflow: 0, rejected: 0, store_down: 0, evicted: 0} = Store.stats(c.receipts)

    await_active!(c, 0)
    assert %{encumbered_units: @slots, spent_units: 0} = snapshot(c)
    assert await(chat(c, "now 130")) == {200, whole("now 130")}
    assert %{"now 130" => _} = arrivals!("a", ["now 130"])
    refute_received {:arrival, _, _, _}
    stopped!(c)
  end

  test "L2: 4 streams open: a fifth is refused and not sent; after one ends the next is served",
       %{tmp_dir: dir} do
    c = composition!(dir, [:serving, :refusing], %{slots: 4, units: 100})
    labels = for n <- 1..4, do: "held #{n}"
    [first | others] = Enum.map(labels, &chat(c, &1))
    upstreams = arrivals!("a", labels)
    assert {503, _} = await(chat(c, "now 5"))

    send(upstreams["held 1"], :finish)
    assert await(first) == {200, whole("held 1")}
    # The slot is free once the attempt's owner is gone, shortly after the response.
    await_active!(c, 3)
    assert await(chat(c, "now 6")) == {200, whole("now 6")}
    assert %{"now 6" => _} = arrivals!("a", ["now 6"])

    for label <- tl(labels), do: send(upstreams[label], :finish)
    assert Enum.map(others, &await/1) == Enum.map(tl(labels), &{200, whole(&1)})
    refute_received {:arrival, _, _, _}
    await_active!(c, 0)
    assert %{encumbered_units: 5, available_units: 95} = snapshot(c)
    stopped!(c)
  end

  test "L3: 8 requests race for the last 5 units: exactly 5 are sent", %{tmp_dir: dir} do
    # A slot for each: only the units can refuse one.
    c = composition!(dir, [:serving, :refusing], %{slots: 8, units: 6})
    assert {200, _} = await(chat(c, "now 0"))
    assert %{"now 0" => _} = arrivals!("a", ["now 0"])
    await_active!(c, 0)
    assert %{available_units: 5} = snapshot(c)

    served = race!(c, for(n <- 1..8, do: "now #{n}"))
    assert length(served) == 5
    arrivals!("a", served)
    refute_received {:arrival, _, _, _}
    await_active!(c, 0)
    assert %{encumbered_units: 6, spent_units: 0, available_units: 0} = snapshot(c)
    stopped!(c)
  end

  test "L4: authority loss with 6 requests in progress: none is done, no unit comes back, the next is served",
       %{tmp_dir: dir} do
    c = composition!(dir, [:serving, :refusing], %{slots: 6, units: 10})
    open = for n <- 1..4, do: "held #{n}"
    mute = for n <- 5..6, do: "mute #{n}"
    streams = Enum.map(open, &chat(c, &1))
    waiting = Enum.map(mute, &chat(c, &1))
    arrivals!("a", open ++ mute)
    ids = heads!(open)
    before = snapshot(c)
    assert %{incarnation: 1, active: 6, encumbered_units: 6} = before

    :ok = Instance.subscribe(c.http.primary.authority)
    Process.exit(before.authority, :kill)
    assert_receive {:telelem_admission, _, {:fenced, 2, %{released: [], held: held}}}, @io
    assert Enum.sort(held) == Enum.sort(Map.keys(before.grants))

    # After commit the response is cut off; before it, it is an error.
    assert Enum.map(streams, &await/1) == List.duplicate(:aborted, 4)
    assert [{502, _}, {502, _}] = Enum.map(waiting, &await/1)
    for {_, id} <- ids, do: assert(outcome!(c, id) == "incomplete")

    await_active!(c, 0)
    after_loss = snapshot(c)
    assert %{incarnation: 2, encumbered_units: 6, available_units: 4} = after_loss
    assert Enum.all?(after_loss.grants, fn {_, g} -> g.state == :unresolved end)

    for gid <- held,
        do: assert(Authority.authorize(after_loss.authority, gid) == {:error, :stale_incarnation})

    assert await(chat(c, "now 7")) == {200, whole("now 7")}
    assert %{"now 7" => _} = arrivals!("a", ["now 7"])
    refute_received {:arrival, _, _, _}
    await_active!(c, 0)
    assert %{encumbered_units: 7} = snapshot(c)
    stopped!(c)
  end

  test "L5: a refused primary's slot, taken before its backup asks: 503 and nothing sent; if not, the backup completes",
       %{tmp_dir: dir} do
    c = composition!(dir, [:refusing, :serving], %{slots: 4, units: 100})
    guards = c.tree.guards
    on_exit(fn -> if Process.alive?(guards), do: :sys.resume(guards) end)
    authority = snapshot(c).authority
    labels = for n <- 1..3, do: "held #{n}"
    streams = Enum.map(labels, &chat(c, &1))
    upstreams = arrivals!("b", labels)

    for {taken?, label} <- [{true, "now taken"}, {false, "now free"}] do
      # Hold the request at its primary's reservation, then at its backup's launch.
      :ok = :sys.suspend(authority)
      request = chat(c, label)
      await_mail!(authority, &match?({:"$gen_call", _, {:reserve, _, _, _}}, &1))
      :ok = :sys.suspend(guards)
      :ok = :sys.resume(authority)
      await_mail!(guards, &match?({:"$gen_call", _, {:start_child, _}}, &1))
      # The primary's slot is free. This process stands for another request.
      assert %{active: 3, encumbered_units: 3} = snapshot(c)
      if taken?, do: {:ok, _} = Authority.reserve(authority, make_ref(), other(), 1)
      :ok = :sys.resume(guards)

      if taken? do
        assert {503, _} = await(request)
        assert %{active: 4, encumbered_units: 3, reserved_units: 1} = snapshot(c)
        send(:request_limits_other, :stop)
        await_active!(c, 3)
      else
        assert await(request) == {200, whole(label)}
        arrivals!("b", [label])
        await_active!(c, 3)
      end

      refute_received {:arrival, _, _, _}
    end

    for label <- labels, do: send(upstreams[label], :finish)
    assert Enum.map(streams, &await/1) == Enum.map(labels, &{200, whole(&1)})
    await_active!(c, 0)
    assert %{encumbered_units: 4, reserved_units: 0} = snapshot(c)
    stopped!(c)
  end

  test "L6: 16 requests race for 4 slots with a refusing primary: each is sent once and completes, or gets 503",
       %{tmp_dir: dir} do
    c = composition!(dir, [:refusing, :serving], %{slots: 4, units: 1_000})

    total =
      for round <- 1..5, reduce: 0 do
        total ->
          served = race!(c, for(n <- 1..16, do: "now #{round}.#{n}"))
          # The last one to ask can only be refused by backups that complete.
          assert served != []
          arrivals!("b", served)
          refute_received {:arrival, _, _, _}
          await_active!(c, 0)
          assert snapshot(c).encumbered_units == total + length(served)
          total + length(served)
      end

    assert %{spent_units: 0, reserved_units: 0} = snapshot(c)
    assert total in 5..80
    stopped!(c)
  end

  # ── requests ────────────────────────────────────────────────────────────

  # One request in its own process, as a server runs it. Its body is its label.
  defp chat(c, label, start \\ fn -> :ok end) do
    test = self()

    Task.async(fn ->
      start.()

      conn =
        Plug.Test.conn(:post, "/v1/chat/completions", label)
        |> Plug.Conn.put_req_header("authorization", "Bearer " <> @token)
        |> Plug.Conn.put_req_header("content-length", "#{byte_size(label)}")
        |> Client.wrap(test, label)

      try do
        conn = HTTP.call(conn, c.http)
        {conn.status, conn.resp_body}
      rescue
        # A response that was cut off after its first byte.
        e ->
          if Exception.message(e) == "telelem response aborted",
            do: :aborted,
            else: reraise(e, __STACKTRACE__)
      end
    end)
  end

  defp await(request), do: Task.await(request, @io)

  # Released together. Each is a whole 200 or a 503; returns the labels of the first.
  defp race!(c, labels) do
    tasks = Enum.map(labels, &chat(c, &1, fn -> receive(do: (:go -> :ok)) end))
    for t <- tasks, do: send(t.pid, :go)

    for {label, t} <- Enum.zip(labels, tasks), {status, body} = await(t), status != 503 do
      assert {status, body} == {200, whole(label)}
      label
    end
  end

  defp whole(label), do: Enum.join(Upstream.events(label))

  # Exactly one arrival at this lane for each label: `%{label => upstream process}`.
  defp arrivals!(lane, labels) do
    got =
      for _ <- labels do
        assert_receive {:arrival, ^lane, label, pid}, @io
        {label, pid}
      end

    assert Enum.sort(Enum.map(got, &elem(&1, 0))) == Enum.sort(labels)
    Map.new(got)
  end

  # Each label's client has the response head and the first event: `%{label => id}`.
  defp heads!(labels) do
    for label <- labels, into: %{} do
      assert_receive {:head, ^label, id}, @io
      assert_receive {:chunk, ^label}, @io
      {label, id}
    end
  end

  # The outcome in a complete receipt.
  defp outcome!(c, id) do
    conn =
      Plug.Test.conn(:get, "/v1/receipts/" <> id)
      |> Plug.Conn.put_req_header("authorization", "Bearer " <> @token)
      |> HTTP.call(c.http)

    assert conn.status == 200

    assert %{"request_id" => ^id, "completeness" => "complete", "observed_outcome" => outcome} =
             JSON.decode!(conn.resp_body)

    outcome
  end

  defp snapshot(c), do: Authority.snapshot(Instance.authority(c.http.primary.authority))

  # A process that can hold a grant until the test stops it.
  defp other do
    pid = spawn(fn -> receive(do: (:stop -> :ok)) end)
    Process.register(pid, :request_limits_other)
    pid
  end

  # Bounded re-reads; no sleep.
  defp await_active!(c, n), do: until!(fn -> snapshot(c).active == n end, "active is not #{n}")

  defp await_mail!(pid, pred) do
    until!(
      fn -> pid |> Process.info(:messages) |> elem(1) |> Enum.any?(pred) end,
      "no matching message"
    )
  end

  defp until!(done?, why, until \\ now() + @io) do
    cond do
      done?.() -> :ok
      now() >= until -> flunk(why)
      true -> until!(done?, why, until)
    end
  end

  defp now, do: System.monotonic_time(:millisecond)

  defp stopped!(c) do
    refute C.lost?(c)
    assert C.stop(c) == :ok
  end

  # ── composition ─────────────────────────────────────────────────────────

  # `lanes`: what deployments "a" (preferred) and "b" are. `limits`: `:shipped`, or the
  # small ones to put in place of the composition's.
  defp composition!(dir, lanes, limits) do
    pki = pki()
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
        deadline_ms: 30_000,
        max_attempts: 2
      )

    :ok = FileStore.provision(store_dir, @tenant, rev)

    {:ok, store} =
      FileStore.start(
        name: :telelem_request_limits_store,
        dir: store_dir,
        tenant_id: @tenant,
        route_id: @route
      )

    on_exit(fn -> if Process.alive?(store), do: FileStore.stop(store) end)

    targets =
      for {id, lane} <- Enum.zip(["a", "b"], lanes), into: %{} do
        port = if lane == :serving, do: serving_port!(pki, id), else: refusing_port()
        {id, %{"host" => "127.0.0.1", "port" => port, "ca_pem" => pki.ca_pem}}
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

    spec = %{
      store: store,
      tenant: @tenant,
      route: @route,
      bindings: bindings,
      auth: {:bearer_sha256, :crypto.hash(:sha256, @token)},
      limits: Box.limits(@slots)
    }

    {:ok, c} = C.start(spec, starters(limits))
    c
  end

  defp starters(:shipped), do: C.starters()

  defp starters(limits) do
    %{instance: start} = starters = C.starters()
    %{starters | instance: &start.(Keyword.replace!(&1, :limits, limits))}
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

  defp serving_port!(%{server: server}, lane) do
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
