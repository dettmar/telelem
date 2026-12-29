defmodule Telelem.Serve.HTTPTest.Transport do
  @moduledoc false
  # A no-I/O `ThousandIsland.Transport` stand-in for the pinned Bandit HTTP/1
  # stack: the "socket" is an Agent holding a receive script, a send script
  # and logs. Only `recv/3` and `send/2` are reached by `Bandit.Pipeline.run/5`
  # in these cases. No port, socket or network is used.
  #
  # recv script items: a binary (`{:ok, bin}`), `:timeout`, `:closed`; an
  # empty script answers `{:error, :timeout}`. send script items: `:ok` or
  # `{:error, reason}`; an empty script answers `:ok`.

  def new(recv \\ [], send \\ []) do
    {:ok, pid} =
      Agent.start(fn -> %{recv: recv, send: send, recvs: [], sends: [], out: []} end)

    pid
  end

  def recv(agent, length, timeout) do
    Agent.get_and_update(agent, fn s ->
      {item, rest} =
        case s.recv do
          [i | rest] -> {i, rest}
          [] -> {:timeout, []}
        end

      reply =
        case item do
          bin when is_binary(bin) -> {:ok, bin}
          :timeout -> {:error, :timeout}
          :closed -> {:error, :closed}
        end

      {reply, %{s | recv: rest, recvs: [{length, timeout} | s.recvs]}}
    end)
  end

  def send(agent, data) do
    Agent.get_and_update(agent, fn s ->
      {reply, rest} =
        case s.send do
          [r | rest] -> {r, rest}
          [] -> {:ok, []}
        end

      bin = IO.iodata_to_binary(data)
      out = if reply == :ok, do: [bin | s.out], else: s.out
      {reply, %{s | send: rest, sends: [{reply, byte_size(bin)} | s.sends], out: out}}
    end)
  end

  @doc "What was handed to the transport: written bytes, recv calls, send attempts."
  def log(agent) do
    s = Agent.get(agent, & &1)

    %{
      out: s.out |> Enum.reverse() |> IO.iodata_to_binary(),
      recvs: Enum.reverse(s.recvs),
      sends: Enum.reverse(s.sends)
    }
  end
end

defmodule Telelem.Serve.HTTPTest.Adapter do
  @moduledoc false
  # A no-I/O `Plug.Conn.Adapter`. Every payload carries a generation that each
  # returned payload increments, and every call is reported to the test with
  # the generation it was called with, so the test can see which conn was
  # used. `reads` scripts `read_req_body/2`.
  @behaviour Plug.Conn.Adapter

  def conn(test, reads, headers, opts \\ []) do
    payload = %{test: test, gen: 0, reads: reads}
    path = Keyword.get(opts, :path, "/v1/chat/completions")
    uri = %URI{scheme: "http", host: "h", port: 80, path: path, query: nil}
    method = Keyword.get(opts, :method, "POST")
    Plug.Conn.Adapter.conn({__MODULE__, payload}, method, uri, {127, 0, 0, 1}, headers)
  end

  defp next(p), do: %{p | gen: p.gen + 1}

  @impl true
  def read_req_body(%{reads: [r | rest]} = p, opts) do
    send(p.test, {:adapter, :read, p.gen, opts})
    p = next(%{p | reads: rest})

    case r do
      {:ok, body} -> {:ok, body, p}
      {:more, body} -> {:more, body, p}
      {:error, e} -> {:error, e}
      {:raise, e} -> raise e
    end
  end

  @impl true
  def send_resp(p, status, headers, body) do
    send(p.test, {:adapter, :send_resp, p.gen, status, headers, body})
    {:ok, nil, next(p)}
  end

  @impl true
  def send_chunked(p, status, headers) do
    send(p.test, {:adapter, :send_chunked, p.gen, status, headers})
    {:ok, nil, next(p)}
  end

  @impl true
  def chunk(p, body) do
    send(p.test, {:adapter, :chunk, p.gen, body})
    {:ok, nil, next(p)}
  end

  @impl true
  def get_http_protocol(_p), do: :"HTTP/1.1"

  @impl true
  def send_file(_p, _s, _h, _path, _o, _l), do: raise("unused")
  @impl true
  def inform(_p, _s, _h), do: {:error, :not_supported}
  @impl true
  def upgrade(_p, _proto, _opts), do: {:error, :not_supported}
  @impl true
  def push(_p, _path, _h), do: {:error, :not_supported}
  @impl true
  def get_peer_data(_p), do: %{address: {127, 0, 0, 1}, port: 1, ssl_cert: nil}
  @impl true
  def get_sock_data(_p), do: %{address: {127, 0, 0, 1}, port: 2}
  @impl true
  def get_ssl_data(_p), do: nil
end

defmodule Telelem.Serve.HTTPTest.ReadTimeout do
  @moduledoc false
  defexception message: "read timeout", plug_status: :request_timeout
end

defmodule Telelem.Serve.HTTPTest.OpsStore do
  @moduledoc false
  # Wraps a real `Telelem.Ops.RevisionStore`. The arg is `{module, server, test,
  # script}`: every call is reported to the test, with its tenant, before it is
  # made. `script` may hold `:fetch` / `:cas` functions that get a thunk for
  # the real call and decide what the caller sees.
  @behaviour Telelem.Ops.RevisionStore

  @impl true
  def fetch({mod, server, test, script}, tenant, route) do
    send(test, {:store, :fetch, tenant, route})
    Map.get(script, :fetch, & &1.()).(fn -> mod.fetch(server, tenant, route) end)
  end

  @impl true
  def compare_and_write({mod, server, test, script}, tenant, route, expected, new, digest) do
    send(test, {:store, :cas, tenant, route})

    Map.get(script, :cas, & &1.()).(fn ->
      mod.compare_and_write(server, tenant, route, expected, new, digest)
    end)
  end
end

defmodule Telelem.Serve.HTTPTest do
  @moduledoc """
  W2e `Telelem.Serve.HTTP`, listener-free and offline.

    * **Pinned pipeline.** `Bandit.Pipeline.run/5` (Bandit 1.14.1, Plug
      1.21.0) over the real `Bandit.HTTP1.Socket` with a no-I/O
      `ThousandIsland.Socket` whose transport is an Agent
      (`HTTPTest.Transport`): real request parsing, `Bandit.Adapter`,
      `commit_response!` and the error path, with every byte handed to the
      transport recorded. No port, listener or socket.
    * **Real pre-dial denial.** The real `Telelem.Serve.Primary` on a real
      `Telelem.Serve.Tree` (setup as in `RequesterTest`): the real authority
      denies the reservation before any dial, so the response is the fixed
      `:unavailable`; real Ingress authentication, routing and the body read
      through Bandit.
    * **Completion and abort.** The real `Telelem.Serve.Requester.serve/3`
      against a real `Telelem.Handoff` with a cooperative test attempt,
      through `Telelem.Serve.HTTP.serve/3` (the same code as `call/2` with
      the requester entry point injected), and scripted dispositions for
      the inconsistent cases.
    * **Correlation (partial write).** Real `Ingress.prepare/3` through the
      pipeline's body read, a real Handoff with the one-primary grant on
      the setup's real authority and receipts in the real
      `Telelem.Receipts.Store`, the handle carrying exactly the prepared
      gateway id. The one `x-telelem-rid` taken from the transport bytes
      reads that receipt after the winner's cancel notification (published
      before it). This is not a listener, `Telelem.Serve.Primary`, the
      guarded owner or a dial: the attempt is the cooperative test actor.
    * **Slot.** A no-I/O `Plug.Conn.Adapter` (`HTTPTest.Adapter`) whose
      payload generation shows which conn every call used.
    * **Receipt read (opt-in GET).** The partial-stream case reads its own
      `x-telelem-rid` back through `{HTTP, opts}` on the same options (the
      same pinned store), in a traced response owner: no `Store.lookup/3`
      before authentication and authorization, exactly one (pinned pid,
      original principal) per authorized read, no `Requester.run/5`, no
      `Plug.Conn.read_body/2`, no receive after the head. Foreign and
      missing ids under the same authorized foreign principal are
      byte-identical 404s. Separate cases cover the disabled default,
      framing, raw-path matching, stale/dead and suspended pins, replies the
      real store never gives (a fake reply process in hand-built options)
      and the closed JSON shape, events included; the partial-stream case
      also rebuilds each event's canonical encoding from the wire, and an
      evicting store shows its loss next to the events that remain.
    * **Route operations (opt-in POST).** `{HTTP, opts}` over the real
      `Telelem.Ops.CLI` and `Telelem.Ops.MemoryStore`, compared byte for byte
      with `CLI.run/3` on a twin store; a real `Telelem.Ops.FileStore` for the
      race. `HTTPTest.OpsStore` reports each store call and scripts lost
      replies. Only the "handler raises or returns an unknown shape" cases use
      a substitute handler, through `HTTP.serve/4`.
    * **MCP endpoint (opt-in POST).** The same setup and the same checks where the
      endpoint shares the operations' path. What `Telelem.Ops.MCP` makes of a
      message is in `mcp_test.exs`; no MCP client or SDK is used.
    * **Operator page (opt-in GET).** The same setup: who gets the page and what is
      never touched for it. The page itself is in `ui_test.exs`; no browser is used.

  The recorded bytes are what Bandit handed to the transport module, not
  evidence of TCP/TLS behaviour, framing on a real socket or peer receipt.
  Log assertions hold for the test's default formatter only.

      scripts/mix test test/telelem/serve/http_test.exs --seed 0
  """
  use ExUnit.Case, async: true

  import ExUnit.CaptureLog

  alias Telelem.{Handoff, Instance}
  alias Telelem.Ops.{CLI, Context, FileStore, MemoryStore, UI}
  alias Telelem.Receipts.{Event, Receipt, Store, Writer}
  alias Telelem.Route.Revision
  alias Telelem.Sandbox.{Bootstrap, Principal, VerifiedTarget}
  alias Telelem.Serve.{Bearer, HTTP, Ingress, Primary, Requester, Tree}
  alias Telelem.Serve.HTTP.Aborted
  alias Telelem.Serve.HTTPTest.{Adapter, OpsStore, ReadTimeout, Transport}
  alias Telelem.Serve.Ingress.Prepared
  alias Telelem.Serve.Primary.Handle
  alias Telelem.Wire.Limits

  @moduletag :tmp_dir
  @moduletag :capture_log
  @t 2_000
  @units 4
  @instance_units 2
  @auth "Bearer AUTH-MARKER-91c3"
  @body ~s({"m":"BODY"})
  @tenant "local"
  @path "/v1/chat/completions"
  @marker "data: [DONE]\n\n"
  @sentinel {:plug_conn, :sent}
  @no_retry [{"x-should-retry", "false"}]
  # The request id of `handoff_pipeline/2` and the scripted header calls.
  @rid "rq-http"
  @reader %{
    tenant_id: @tenant,
    subject_id: "operator",
    mode: :sandbox,
    permissions: [:receipt_read]
  }
  # The opt-in receipt route, and the auth inputs the setup's authentication
  # callback maps to principals (anything else is refused).
  @prefix "/v1/receipts"
  @read_auth "Bearer READ-MARKER-5d2e"
  @foreign_auth "Bearer FOREIGN-MARKER-0b7a"
  @serving_auth "Bearer SERVING-MARKER-e4f1"
  @seeded "rq-seeded"
  @seeded_dep "depMARKER77"
  # The opt-in operations route, its principals, and the status for each exit
  # code of `CLI.run/3`, written out here rather than read from the adapter.
  @ops "/v1/ops"
  @op_auth "Bearer OPERATOR-MARKER-7c1d"
  @op_read_auth "Bearer ROUTE-READ-MARKER-2f90"
  @op_write_auth "Bearer ROUTE-WRITE-MARKER-83aa"
  @op_foreign_auth "Bearer FOREIGN-OP-MARKER-c65b"
  @op_serving_auth "Bearer SERVING-OP-MARKER-19e4"
  @statuses %{0 => 200, 1 => 409, 2 => 400, 3 => 403, 4 => 404, 5 => 504, 69 => 503, 70 => 500}
  @mcp "/v1/mcp"
  @ui "/v1/ui"
  @mcp_meta ~s({"io.modelcontextprotocol/protocolVersion":"2026-07-28",) <>
              ~s("io.modelcontextprotocol/clientCapabilities":{}})
  @read_chat ~s({"route_id":"chat"})
  @plan_b ~s({"route_id":"chat","expected_rev":1,"preferred":"b"})

  setup %{tmp_dir: dir} do
    isup =
      start_supervised!({
        Instance,
        id: :serve_http_gw,
        limits: %{slots: 2, units: @instance_units},
        spool_dir: Path.join(dir, "spool"),
        reserve_ttl: nil
      })

    inst = Instance.handle(isup)
    auth = Instance.authority(inst)
    root = start_supervised!({Tree, []}, id: :tree, restart: :temporary)
    store = start_supervised!({Store, mode: :sandbox}, id: :receipts)
    routes = start_supervised!(MemoryStore, id: :routes)
    :ok = MemoryStore.seed(routes, @tenant, rev1())
    {bindings, target} = bindings!(dir)
    ctx = %{auth: auth, root: root, store: store, routes: routes, bindings: bindings}
    {:ok, cfg} = Primary.config(cfg_opts(ctx))

    Map.merge(ctx, %{
      target: target,
      cfg: cfg,
      opts: HTTP.init(primary: cfg, path: @path),
      ropts: HTTP.init(primary: cfg, path: @path, receipts: @prefix)
    })
  end

  # ── Real Primary through the pinned pipeline ────────────────────────────

  test "real pre-dial denial: one Requester.run, auth value passed unchanged, one body receive bounded by the remaining budget, fixed closed 503",
       ctx do
    o = owner!()
    tr = trace!(o, [{Requester, :run, 5}])
    sock = Transport.new([@body])

    {res, keys} =
      in_owner!(o, fn -> pipeline(sock, head(cl: byte_size(@body)), {HTTP, ctx.opts}) end)

    assert {:ok, _} = res
    assert keys == []
    assert_received {:authenticate, @auth}
    refute_received {:authenticate, _}
    assert calls(tr, o) == [{Requester, :run, 5}]

    log = Transport.log(sock)
    assert [{n, t}] = log.recvs
    assert n == byte_size(@body) and t > 0 and t <= 60_000
    # The coordinator was active, so the answer names its request; the receipt is there.
    rid = assert_failed!(log.out, :unavailable)
    assert {:ok, %Receipt{observed_outcome: :failed}} = Store.lookup(ctx.store, @reader, rid)
    for x <- [@auth, @body, ctx.target.host], do: refute(log.out =~ x)
  end

  test "n = 0: the one read needs no receive; then the same pre-dial denial", ctx do
    sock = Transport.new()
    assert {:ok, _} = pipeline(sock, head(cl: 0), {HTTP, ctx.opts})
    assert_received {:authenticate, @auth}
    log = Transport.log(sock)
    assert log.recvs == []
    assert_failed!(log.out, :unavailable)
  end

  test "authentication runs before the body callback: an unauthenticated request reads no body byte",
       ctx do
    {:ok, ingress} = Ingress.config(ingress_opts(ctx, authenticate: fn _ -> :denied end))
    opts = HTTP.init(primary: primary!(ctx, ingress: ingress), path: @path)
    sock = Transport.new([@body])
    assert {:ok, _} = pipeline(sock, head(cl: byte_size(@body)), {HTTP, opts})
    log = Transport.log(sock)
    assert log.recvs == []
    assert_fixed!(log.out, :unauthenticated)
    # The same challenge as a missing header: the credential is not judged here.
    assert count(log.out, "\r\nwww-authenticate: Bearer\r\n") == 1
    refute log.out =~ "AUTH-MARKER"
  end

  test "missing route, foreign tenant and an unknown path give byte-identical responses", ctx do
    foreign = fn _ -> Principal.new("other", "caller", :sandbox, [:dispatch]) end
    {:ok, i_foreign} = Ingress.config(ingress_opts(ctx, authenticate: foreign))
    {:ok, i_missing} = Ingress.config(ingress_opts(ctx, route_id: "nochat"))

    outs =
      for {ingress, path} <- [
            {i_foreign, @path},
            {i_missing, @path},
            {nil, @path <> "/"},
            {nil, "/v1/chat/%63ompletions"}
          ] do
        cfg = if ingress, do: primary!(ctx, ingress: ingress), else: ctx.cfg
        sock = Transport.new([@body])

        assert {:ok, _} =
                 pipeline(sock, head(cl: byte_size(@body), path: path), {HTTP, cfg_opts!(cfg)})

        log = Transport.log(sock)
        assert log.recvs == []
        assert_fixed!(log.out, :not_found)
        undate(log.out)
      end

    assert length(Enum.uniq(outs)) == 1
  end

  test "body receive timeout and close map to fixed 408 and 400; no retry", ctx do
    sock = Transport.new([:timeout, :timeout])
    assert {:ok, _} = pipeline(sock, head(cl: 5), {HTTP, ctx.opts})
    log = Transport.log(sock)
    # One body receive, then Bandit's own zero-timeout disconnect check.
    assert [{5, t}, {0, 0}] = log.recvs
    assert t > 0
    assert_fixed!(log.out, :request_timeout)

    sock = Transport.new([:closed])
    assert {:ok, _} = pipeline(sock, head(cl: 5), {HTTP, ctx.opts})
    assert [{5, _}] = Transport.log(sock).recvs
    assert_fixed!(Transport.log(sock).out, :bad_request)
  end

  test "request checks reject before Requester.run: no authentication, no read", ctx do
    o = owner!()
    tr = trace!(o, [{Requester, :run, 5}])

    cases = [
      {head(cl: 5, version: "HTTP/1.0"), :version_not_supported},
      {head(cl: 5, method: "GET"), :method_not_allowed},
      {head(cl: 5, method: "PUT", path: "/other"), :not_found},
      {head(cl: 5, extra: [{"expect", "100-continue"}]), :expectation_failed},
      {head(cl: nil, extra: [{"transfer-encoding", "chunked"}]), :bad_request},
      {head(cl: nil), :length_required},
      {head(cl: "5, 5"), :bad_request},
      {head(cl: 4097), :payload_too_large},
      {head(cl: 5, auth: nil), :unauthenticated},
      {head(cl: 5, extra: [{"authorization", "x"}]), :unauthenticated}
    ]

    socks = for {req, code} <- cases, do: {Transport.new([@body]), req, code}

    {results, keys} =
      in_owner!(o, fn ->
        for {sock, req, _} <- socks, do: pipeline(sock, req, {HTTP, ctx.opts})
      end)

    assert keys == []

    for {{sock, _, code}, res} <- Enum.zip(socks, results) do
      assert {:ok, _} = res, inspect(code)
      log = Transport.log(sock)
      assert log.recvs == [], inspect(code)
      assert_fixed!(log.out, code)
      # Literal wire lines, independent of `fixed_headers/1`.
      assert log.out =~ "\r\nallow: POST\r\n" == (code == :method_not_allowed), inspect(code)

      assert log.out =~ "\r\nwww-authenticate: Bearer\r\n" == (code == :unauthenticated),
             inspect(code)
    end

    refute_received {:authenticate, _}
    assert calls(tr, o) == []
  end

  # ── Real Requester protocol, real Handoff ───────────────────────────────

  test "completion: real Requester.serve, chunked 200 with owned headers and no content-length; the terminator is written once",
       ctx do
    c = handoff_pipeline(ctx, Transport.new([@body]))
    h = c.h
    elect!(c)
    # A whole portion of credit, so it comes back at once.
    c1 = String.pad_trailing("c1", Limits.credit_portion(), ".")
    credit = byte_size(c1)
    assert att!(c, fn -> Handoff.transfer(h, c1) end) == :ok
    assert_receive {:att, {:telelem_wire_credit, ^h, ^credit}}, @t
    finish(c, :term)
    assert_receive {:pipeline, res, keys}, @t
    assert {:ok, _} = res
    assert keys == []

    out = Transport.log(c.sock).out
    {status, headers, body} = split(out)
    assert status == "HTTP/1.1 200 OK"
    # Bandit adds only vary (compression negotiation; no-transform keeps the
    # body identity) and the chunked coding; no content-length. The handle's
    # request id is the one x-telelem-rid.
    assert headers -- [{"vary", "accept-encoding"}] ==
             Enum.sort(
               HTTP.stream_headers() ++
                 [{"x-telelem-rid", @rid}, {"transfer-encoding", "chunked"}]
             )

    assert count(out, "\r\nx-telelem-rid: ") == 1

    assert body == chunk(c1) <> chunk(@marker) <> "0\r\n\r\n"
    assert count(out, "0\r\n\r\n") == 1
    refute out =~ @auth
  end

  test "partial: a failed data write aborts with the sentinel; no terminator, no status, no write after the failure; the sole x-telelem-rid reads its receipt",
       ctx do
    sock = Transport.new([@body], [:ok, :ok, {:error, :closed}])
    c = receipt_pipeline(ctx, sock)
    h = c.h
    elect!(c)
    # A whole portion of credit, so it comes back at once.
    c1 = String.pad_trailing("c1", Limits.credit_portion(), ".")
    credit = byte_size(c1)
    assert att!(c, fn -> Handoff.transfer(h, c1) end) == :ok
    assert_receive {:att, {:telelem_wire_credit, ^h, ^credit}}, @t
    c2 = String.pad_trailing("c2", Limits.credit_portion(), ".")
    assert att!(c, fn -> Handoff.transfer(h, c2) end) == :ok

    # The failed write's one cancel ends the request. Handoff publishes the
    # terminal record before it tells the requester, and only then cancels
    # the winner, so once this notification is here the receipt is too.
    assert_receive {:att, {:telelem_handoff, ^h, {:cancel, :write_failed}}}, @t
    assert_receive {:pipeline, res, keys}, @t
    assert {:error, %Aborted{message: "telelem response aborted"} = e} = res
    assert Enum.sort(Map.keys(e)) == [:__exception__, :__struct__, :message]
    assert keys == []

    log = Transport.log(sock)
    assert [{:ok, _}, {:ok, _}, {{:error, :closed}, _}] = log.sends
    {"HTTP/1.1 200 OK", headers, body} = split(log.out)
    assert body == chunk(c1)
    refute log.out =~ @marker
    refute log.out =~ "0\r\n\r\n"
    # No credit for the failed write (a round trip flushes the actor first).
    assert att!(c, fn -> :ok end) == :ok
    refute_received {:att, {:telelem_wire_credit, _, _}}

    # The one x-telelem-rid on the wire is the prepared gateway id.
    assert [rid] = for({"x-telelem-rid", v} <- headers, do: v)
    assert count(log.out, "\r\nx-telelem-rid: ") == 1
    assert rid == c.rid

    # Read with it: one dispatch and one commit, complete evidence of an
    # incomplete outcome (completeness is not success).
    assert {:ok, %Receipt{} = r} = Store.lookup(ctx.store, @reader, rid)
    assert %{tenant_id: @tenant, request_id: ^rid} = r
    assert %{completeness: :complete, gaps: [], observed_outcome: :incomplete} = r
    assert Enum.map(r.events, & &1.kind) == [:ingress, :dispatch, :commit, :terminal]

    # A permitted reader of another tenant gets exactly what a missing id gets.
    foreign = %{@reader | tenant_id: "other"}
    assert Store.lookup(ctx.store, foreign, rid) == {:error, :not_found}
    assert Store.lookup(ctx.store, @reader, "never-issued") == {:error, :not_found}

    # The same id over the opt-in GET route of the very plug options the
    # stream ran under (`ctx.ropts`: the same Primary.Config, so the same
    # pinned store), in a traced response owner. Nothing reaches the store
    # before authorization: no header, a refused credential, a principal
    # without :receipt_read, a :serving principal.
    o = owner!()
    tr = trace!(o, [{Store, :lookup, 3}, {Requester, :run, 5}, {Plug.Conn, :read_body, 2}])

    for {auth, code} <- [
          {nil, :unauthenticated},
          {"Bearer nope", :unauthenticated},
          {@auth, :forbidden},
          {@serving_auth, :forbidden}
        ] do
      assert_fixed!(get!(o, ctx.ropts, get_head(rpath(rid), auth: auth)), code, :receipt)
    end

    assert traced(tr, o) == []

    # One lookup, on exactly the pinned store, with exactly the principal
    # the callback returned; no Requester, body read, slot or writer.
    out = get!(o, ctx.ropts, get_head(rpath(rid)))
    assert [{Store, :lookup, [store, principal, ^rid]}] = traced(tr, o)
    assert store === ctx.store and store === ctx.cfg.store
    assert principal === principal!(@read_auth)
    assert_received {:authenticate, @read_auth}

    {"HTTP/1.1 200 OK", headers, body} = split(out)
    want = HTTP.receipt_headers() ++ [{"content-length", "#{byte_size(body)}"}]
    assert headers -- [{"vary", "accept-encoding"}] == Enum.sort(want)
    refute Enum.any?(headers, fn {k, _} -> k =~ "request-id" or k == "x-telelem-rid" end)

    assert body ==
             ~s({"request_id":"#{rid}","completeness":"complete","gaps":[],) <>
               ~s("observed_outcome":"incomplete","exposure":"#{r.exposure}",) <>
               ~s("usage":"unknown","events":[#{Enum.map_join(r.events, ",", &wire/1)}]})

    decoded = JSON.decode!(body)

    assert decoded |> Map.keys() |> Enum.sort() ==
             ~w(completeness events exposure gaps observed_outcome request_id usage)

    assert for(e <- decoded["events"], do: {e["kind"], e["attempt"], e["deployment_id"]}) ==
             [{"ingress", 0, nil}, {"dispatch", 1, "a"}, {"commit", 1, "a"}, {"terminal", 0, nil}]

    # The reader's own tenant and the receipt's id complete each event: its
    # canonical encoding follows from the response alone, within the ceiling.
    rebuilt =
      for e <- decoded["events"] do
        JSON.encode!(
          [Event.version(), @tenant, decoded["request_id"]] ++
            for(k <- ~w(route_rev attempt deployment_id at_ms kind outcome exposure), do: e[k])
        )
      end

    assert rebuilt == Enum.map(r.events, &Event.encode/1)
    assert Enum.all?(rebuilt, &(byte_size(&1) <= 512))

    for x <- [~s("#{@tenant}"), "operator", "reader", "caller", "MARKER", @body, ctx.target.host],
        do: refute(out =~ x, x)

    # An authorized reader of another tenant: the stream's id and a missing
    # id give byte-identical 404s (each one lookup with that principal), the
    # same bytes as an unknown path on the disabled route.
    foreign = get!(o, ctx.ropts, get_head(rpath(rid), auth: @foreign_auth))
    missing = get!(o, ctx.ropts, get_head(rpath("never-issued"), auth: @foreign_auth))
    fp = principal!(@foreign_auth)

    assert [{Store, :lookup, [s1, ^fp, ^rid]}, {Store, :lookup, [s2, ^fp, "never-issued"]}] =
             traced(tr, o)

    assert s1 === ctx.store and s2 === ctx.store
    assert_fixed!(foreign, :not_found, :receipt)
    assert undate(foreign) == undate(missing)
    assert undate(foreign) == undate(get!(o, ctx.opts, get_head(rpath(rid))))
    assert traced(tr, o) == []
  end

  test "an invalid request id is a counted header call that sends nothing: abort, no status, no body, no replacement response",
       ctx do
    for bad <- [nil, "", "rq id", "rq\r\nx-injected: 1", String.duplicate("a", 65), :rq] do
      # `:no_write` after a writer call: only the count makes this an abort
      # (with no call counted it would be a fixed 502).
      runner = fn _cfg, _auth, {_, rd}, {w, st}, _o ->
        {:ok, _} = rd.(4096, 1_000)
        {:error, :request_id} = w.header(st, bad)
        # No header succeeded, so no chunk is written either.
        {:error, :state} = w.chunk(st, "x")
        {:no_write, :handoff_down, %{}, %{}}
      end

      sock = Transport.new([@body])
      res = pipeline(sock, head(cl: byte_size(@body)), plug(ctx, runner))
      assert {:error, %Aborted{message: "telelem response aborted"}} = res, inspect(bad)
      log = Transport.log(sock)
      assert log.sends == [], inspect(bad)
      assert log.out == ""
      assert slot_keys() == []
    end
  end

  test "ambiguous header: the header send fails; abort with no byte and no error status", ctx do
    sock = Transport.new([@body], [{:error, :closed}])
    c = handoff_pipeline(ctx, sock)
    h = c.h
    elect!(c)
    assert att!(c, fn -> Handoff.transfer(h, "c1") end) == :ok
    assert_receive {:pipeline, {:error, %Aborted{}}, []}, @t
    log = Transport.log(sock)
    assert [{{:error, :closed}, _}] = log.sends
    assert log.out == ""
  end

  # ── Scripted dispositions through the pinned pipeline ───────────────────

  test "inconsistent completion or a no_write after a writer call aborts with no status and no terminator",
       ctx do
    ev = %{header: :ok, terminal: :written, chunks: 0}
    complete = {:complete, ev, %{}}

    no_writer = fn _cfg, _auth, {_, rd}, _w, _o ->
      {:ok, _} = rd.(4096, 1_000)
      complete
    end

    header_only = fn _cfg, _auth, {_, rd}, {w, st}, _o ->
      {:ok, _} = rd.(4096, 1_000)
      {:ok, _} = w.header(st, @rid)
      complete
    end

    no_write_after = fn _cfg, _auth, {_, rd}, {w, st}, _o ->
      {:ok, _} = rd.(4096, 1_000)
      {:ok, _} = w.header(st, @rid)
      {:no_write, :handoff_down, %{}, %{}}
    end

    unread = fn _cfg, _auth, _rd, {w, st}, _o ->
      {:ok, st} = w.header(st, @rid)
      {:ok, _} = w.chunk(st, @marker)
      complete
    end

    for {runner, wrote_header} <- [
          {no_writer, false},
          {header_only, true},
          {no_write_after, true},
          {unread, true}
        ] do
      sock = Transport.new([@body])
      res = pipeline(sock, head(cl: byte_size(@body)), plug(ctx, runner))
      assert {:error, %Aborted{}} = res
      out = Transport.log(sock).out

      if wrote_header do
        assert {"HTTP/1.1 200 OK", _, body} = split(out)
        refute body =~ "0\r\n\r\n"
      else
        assert out == ""
      end

      assert slot_keys() == []
    end
  end

  test "a negative completion chunk count is rejected and aborts with no status and no terminator",
       ctx do
    # `chunks: -1` after only the header write satisfies `calls == chunks + 2`;
    # the nonnegative check rejects it. The header-plus-marker case is also
    # rejected by the call count alone.
    header_only = fn _cfg, _auth, {_, rd}, {w, st}, _o ->
      {:ok, _} = rd.(4096, 1_000)
      {:ok, _} = w.header(st, @rid)
      {:complete, %{header: :ok, terminal: :written, chunks: -1}, %{}}
    end

    header_marker = fn _cfg, _auth, {_, rd}, {w, st}, _o ->
      {:ok, _} = rd.(4096, 1_000)
      {:ok, st} = w.header(st, @rid)
      {:ok, _} = w.chunk(st, @marker)
      {:complete, %{header: :ok, terminal: :written, chunks: -1}, %{}}
    end

    for runner <- [header_only, header_marker] do
      sock = Transport.new([@body])
      res = pipeline(sock, head(cl: byte_size(@body)), plug(ctx, runner))
      assert {:error, %Aborted{message: "telelem response aborted"}} = res
      assert {"HTTP/1.1 200 OK", _, body} = split(Transport.log(sock).out)
      refute body =~ "0\r\n\r\n"
      refute body =~ "HTTP/1.1 5"
      assert slot_keys() == []
    end
  end

  test "marker written locally but no coordinator done: abort; header and marker once, no terminator, no second status",
       ctx do
    # The `:aborted` shapes `Requester` returns after a successful marker
    # write and `:ok` report when `{:done, _}` is not observed.
    ev = %{header: :ok, terminal: :written, chunks: 0, report: {:sent, :ok}}

    for why <- [
          :outcome_not_observed,
          :handoff_down,
          {:outcome, {:incomplete, :terminal_deadline}}
        ] do
      runner = fn _cfg, _auth, {_, rd}, {w, st}, _o ->
        {:ok, _} = rd.(4096, 1_000)
        {:ok, st} = w.header(st, @rid)
        {:ok, _} = w.chunk(st, @marker)
        {:aborted, why, ev, %{}}
      end

      sock = Transport.new([@body])
      res = pipeline(sock, head(cl: byte_size(@body)), plug(ctx, runner))
      assert {:error, %Aborted{message: "telelem response aborted"}} = res, inspect(why)
      log = Transport.log(sock)
      assert {"HTTP/1.1 200 OK", _, body} = split(log.out)
      assert body == chunk(@marker), inspect(why)
      assert count(log.out, "HTTP/1.") == 1
      refute body =~ "0\r\n\r\n"
      assert Enum.all?(log.sends, &match?({:ok, _}, &1))
      assert slot_keys() == []
    end
  end

  test "the installed sentinel suppresses the server's error status; control: a bare raise gets Bandit's 500",
       ctx do
    aborted = fn _cfg, _auth, _rd, _w, _o -> {:aborted, :x, %{}, %{}} end
    sock = Transport.new()
    assert {:error, %Aborted{}} = pipeline(sock, head(cl: 0), plug(ctx, aborted))
    assert Transport.log(sock).out == ""

    control = Transport.new()
    assert {:error, _} = pipeline(control, head(cl: 0), {fn _, _ -> raise "boom" end, []})
    assert Transport.log(control).out =~ "HTTP/1.1 500 Internal Server Error\r\n"
  end

  test "a failed fixed-response send aborts: one attempt, no second write", ctx do
    sock = Transport.new([], [{:error, :closed}])
    assert {:error, %Aborted{}} = pipeline(sock, head(cl: 5, auth: nil), {HTTP, ctx.opts})
    log = Transport.log(sock)
    assert [{{:error, :closed}, _}] = log.sends
    assert log.out == ""
  end

  test "a raising or unknown runner: fixed 500 before any writer call, abort after one", ctx do
    for {runner, expect} <- [
          {fn _, _, _, _, _ -> raise "runner boom" end, :internal},
          {fn _, _, _, _, _ -> exit(:runner_exit) end, :internal},
          {fn _, _, _, _, _ -> :unknown end, :internal},
          {fn _, _, {_, rd}, {w, st}, _ ->
             {:ok, _} = rd.(4096, 1_000)
             {:ok, _} = w.header(st, @rid)
             raise "after header"
           end, :abort}
        ] do
      sock = Transport.new([@body])
      res = pipeline(sock, head(cl: byte_size(@body)), plug(ctx, runner))
      out = Transport.log(sock).out

      case expect do
        # It may have sent the request before it failed.
        :internal ->
          assert {:ok, _} = res
          assert_fixed!(out, :internal, :primary, @no_retry)
          refute out =~ "boom"

        :abort ->
          assert {:error, %Aborted{}} = res
          assert {"HTTP/1.1 200 OK", _, ""} = split(out)
      end

      assert slot_keys() == []
    end
  end

  test "a failed backup launch: 504 if it ran out of time, 502 otherwise", ctx do
    # Every `Primary.launch_why()`, and the requester's own `:not_prepared`.
    for {why, code} <- [
          expired: :gateway_timeout,
          deadline_exceeded: :gateway_timeout,
          start_failed: :bad_gateway,
          guard_down: :bad_gateway,
          witness_down: :bad_gateway,
          unconfirmed: :bad_gateway,
          not_prepared: :bad_gateway
        ] do
      runner = fn _cfg, _auth, {_, rd}, _w, _o ->
        {:ok, _} = rd.(4096, 1_000)
        {:no_write, {:fallback, why}, %{}, %{}}
      end

      sock = Transport.new([@body])
      assert {:ok, _} = pipeline(sock, head(cl: byte_size(@body)), plug(ctx, runner))
      # No evidence is no proof that nothing was sent.
      assert_fixed!(Transport.log(sock).out, code, :primary, @no_retry)
      assert slot_keys() == []
    end
  end

  test "x-should-retry: false on every failed request but an upstream's 429 after one send and one that was provably not sent",
       ctx do
    lost = {:outcome, {:failed, :no_winner}}

    for {why, ev, want} <- [
          {lost, %{exposure: :possible, upstream: :other}, @no_retry},
          {lost, %{exposure: :none, upstream: :other}, []},
          {lost, %{upstream: :other}, @no_retry},
          {lost, %{exposure: :possible, upstream: {:status, 429}, sends: 1}, []},
          {lost, %{exposure: :possible, upstream: {:status, 429}, sends: 2}, @no_retry},
          {lost, %{exposure: :possible, upstream: {:status, 503}, sends: 1}, @no_retry},
          {{:start, {:launch, :expired}}, %{activation: :confirmed, go: :not_sent}, []},
          {{:start, {:launch, :unconfirmed}}, %{activation: :confirmed, go: :unconfirmed},
           @no_retry},
          {{:start, {:launch, :other}}, %{activation: :confirmed, go: :other}, @no_retry},
          {{:start, :authority_unavailable}, %{}, []}
        ],
        # With the error object, and with the fixed body.
        id <- [@rid, nil] do
      {_, headers, _} = split(no_write!(ctx, why, Map.put(ev, :request_id, id)))
      assert {why, ev, for({"x-should-retry", _} = h <- headers, do: h)} == {why, ev, want}
    end

    # The requester refused its arguments: nothing was started.
    sock = Transport.new([@body])
    refused = fn _cfg, _auth, _rd, _w, _o -> {:no_write, {:invalid, :opts}} end
    assert {:ok, _} = pipeline(sock, head(cl: byte_size(@body)), plug(ctx, refused))
    assert_fixed!(Transport.log(sock).out, :internal)
  end

  test "a failed request: status, id and error object from the closed evidence only", ctx do
    lost = {:outcome, {:failed, :no_winner}}
    refused = {:outcome, {:failed, :admission_refused}}

    for {why, upstream, code} <- [
          {lost, {:status, 401}, :upstream_error},
          {lost, {:status, 500}, :upstream_error},
          {lost, {:status, 200}, :upstream_error},
          {lost, {:status, 429}, :upstream_rate_limited},
          {lost, :deadline, :gateway_timeout},
          {lost, :timeout, :gateway_timeout},
          {lost, :other, :bad_gateway},
          {lost, :not_observed, :bad_gateway},
          {refused, :not_observed, :unavailable},
          {{:outcome, {:failed, :dispatch_deadline}}, :not_observed, :gateway_timeout},
          {{:outcome, {:failed, :authority_down}}, :not_observed, :bad_gateway},
          {:receive_timeout, :not_observed, :gateway_timeout},
          {{:fallback, :expired}, :not_observed, :gateway_timeout},
          # The primary's refusal, after a backup that was never sent the request.
          {refused, {:status, 429}, :upstream_rate_limited},
          {{:outcome, {:failed, :dispatch_deadline}}, {:status, 503}, :upstream_error},
          {{:outcome, {:failed, :authority_down}}, {:status, 429}, :upstream_rate_limited},
          {{:fallback, :expired}, {:status, 503}, :upstream_error},
          # Its failure, with `retry_failures`.
          {refused, :other, :bad_gateway},
          {refused, :timeout, :gateway_timeout},
          {{:fallback, :expired}, :other, :bad_gateway},
          {{:fallback, :start_failed}, :timeout, :gateway_timeout},
          {{:outcome, {:failed, :dispatch_deadline}}, :other, :bad_gateway}
        ] do
      out = no_write!(ctx, why, %{request_id: @rid, upstream: upstream, exposure: :none})
      assert assert_failed!(out, code, upstream) == @rid, inspect({why, upstream})
    end

    # A start names its request only if its coordinator may have been active.
    for {why, activation, code} <- [
          {{:launch, :deadline_exceeded}, :confirmed, :unavailable},
          {{:launch, :expired}, :confirmed, :unavailable},
          {{:coordinator, :unconfirmed}, :unconfirmed, :unavailable}
        ] do
      out = no_write!(ctx, {:start, why}, %{request_id: @rid, activation: activation})
      assert assert_failed!(out, code) == @rid, inspect(why)
    end

    for activation <- [:not_sent, :refused] do
      why = {:start, {:coordinator, {:not_sent, :expired}}}
      out = no_write!(ctx, why, %{request_id: @rid, activation: activation})
      assert_fixed!(out, :unavailable)
    end

    # An id that is not one is never sent.
    for bad <- [nil, "", "rq\r\nx-injected: 1", String.duplicate("a", 65)] do
      out = no_write!(ctx, lost, %{request_id: bad, upstream: {:status, 401}})
      assert_fixed!(out, :upstream_error, :primary, @no_retry)
    end
  end

  test "a retry-after is sent only with an upstream status, once, from an integer in bounds",
       ctx do
    lost = {:outcome, {:failed, :no_winner}}

    for {upstream, seconds, sent} <- [
          {{:status, 429}, 0, ["0"]},
          {{:status, 503}, 3600, ["3600"]},
          {{:status, 429}, nil, []},
          {{:status, 429}, 3601, []},
          {{:status, 429}, -1, []},
          {{:status, 429}, 5.0, []},
          {{:status, 429}, "5", []},
          {{:status, 429}, "5\r\nx-injected: MARKER", []},
          {:timeout, 5, []},
          {:other, 5, []}
        ] do
      ev = %{request_id: @rid, upstream: upstream}
      {line, plain, body} = split(no_write!(ctx, lost, ev))
      {^line, headers, ^body} = split(no_write!(ctx, lost, Map.put(ev, :retry_after, seconds)))
      assert headers == Enum.sort(plain ++ for(v <- sent, do: {"retry-after", v}))
    end
  end

  test "the abort log line is the fixed exception; the auth value is not in it (default formatter)",
       ctx do
    aborted = fn _cfg, _auth, _rd, _w, _o -> {:aborted, :x, %{}, %{}} end

    log =
      capture_log(fn ->
        assert {:error, %Aborted{}} =
                 pipeline(Transport.new(), head(cl: 0), plug(ctx, aborted))
      end)

    assert log =~ "telelem response aborted"
    refute log =~ "AUTH-MARKER"
  end

  # ── Slot: no-I/O Plug adapter ───────────────────────────────────────────

  test "body reader: one read_body with length n, read_length max(n, 1), read_timeout remaining; second call and bad arguments read nothing",
       ctx do
    test = self()

    runner = fn _cfg, auth, {announced, rd}, _w, _o ->
      send(test, {:auth_input, auth})
      send(test, {:announced, announced})
      first = rd.(4096, 777)
      second = rd.(4096, 777)
      send(test, {:reads, first, second})
      {:no_write, {:start, {:ingress, :body_unavailable}}, %{}, %{}}
    end

    for {n, body} <- [{0, ""}, {3, "abc"}] do
      conn = Adapter.conn(test, [{:ok, body}], hdrs(n))
      sent = HTTP.serve(conn, ctx.opts, runner)
      assert_receive {:auth_input, @auth}
      assert_receive {:announced, ^n}
      assert_receive {:adapter, :read, 0, opts}
      assert opts == [length: n, read_length: max(n, 1), read_timeout: 777]
      assert_receive {:reads, {:ok, ^body}, {:error, :unavailable}}
      refute_received {:adapter, :read, _, _}
      # The fixed response used the conn the read returned.
      assert_receive {:adapter, :send_resp, 1, 400, _, _}
      assert sent.state == :sent
    end

    for {max, rem, want} <- [{2, 777, :too_large}, {4096, 0, :unavailable}] do
      runner = fn _cfg, _auth, {_, rd}, _w, _o ->
        send(test, {:read, rd.(max, rem)})
        {:no_write, {:start, {:ingress, :body_unavailable}}, %{}, %{}}
      end

      HTTP.serve(Adapter.conn(test, [{:ok, "abc"}], hdrs(3)), ctx.opts, runner)
      assert_receive {:read, {:error, ^want}}
      refute_received {:adapter, :read, _, _}
      assert_receive {:adapter, :send_resp, 0, 400, _, _}
    end
  end

  test "the latest returned conn is carried, also from an unsuccessful shape; timeouts map, nothing is retried",
       ctx do
    test = self()

    for {script, want, gen} <- [
          {{:more, "ab"}, {:error, :length}, 1},
          {{:ok, "ab"}, {:error, :length}, 1},
          {{:error, :timeout}, {:error, :timeout}, 0},
          {{:raise, %ReadTimeout{}}, {:error, :timeout}, 0},
          {{:raise, %RuntimeError{message: "x"}}, {:error, :unavailable}, 0},
          {{:error, :closed}, {:error, :unavailable}, 0}
        ] do
      runner = fn _cfg, _auth, {_, rd}, _w, _o ->
        send(test, {:read, rd.(4096, 500)})
        {:no_write, {:start, {:ingress, :body_unavailable}}, %{}, %{}}
      end

      HTTP.serve(Adapter.conn(test, [script], hdrs(3)), ctx.opts, runner)
      assert_receive {:adapter, :read, 0, _}
      assert_receive {:read, ^want}
      refute_received {:adapter, :read, _, _}
      assert_receive {:adapter, :send_resp, ^gen, 400, _, _}
      assert slot_keys() == []
    end
  end

  test "owned headers: earlier plugs' headers, cookies and before_send hooks never reach a response",
       ctx do
    test = self()

    prior = fn conn ->
      conn
      |> Plug.Conn.put_resp_header("x-request-id", "rid-from-earlier-plug")
      |> Plug.Conn.put_resp_cookie("c", "v")
      |> Plug.Conn.register_before_send(fn c ->
        send(test, :hook_ran)
        Plug.Conn.put_resp_header(c, "x-hook", "1")
      end)
    end

    runner = fn _cfg, _auth, {_, rd}, {w, st}, _o ->
      {:ok, _} = rd.(4096, 500)
      {:ok, st} = w.header(st, @rid)
      {:ok, st} = w.chunk(st, "x")
      {:ok, _} = w.chunk(st, @marker)
      {:complete, %{header: :ok, terminal: :written, chunks: 1}, %{}}
    end

    conn = prior.(Adapter.conn(test, [{:ok, "abc"}], hdrs(3)))
    done = HTTP.serve(conn, ctx.opts, runner)
    # Ended here, so the server writes nothing more.
    assert %Plug.Conn{state: :sent, status: 200} = done
    assert_receive {:adapter, :send_chunked, 1, 200, headers}
    # The earlier plug's x-request-id is gone; the adapter's own id is added once.
    assert headers == HTTP.stream_headers() ++ [{"x-telelem-rid", @rid}]
    assert_receive {:adapter, :chunk, 2, "x"}
    assert_receive {:adapter, :chunk, 3, @marker}
    assert_receive {:adapter, :chunk, 4, ""}
    refute_received {:adapter, :chunk, _, _}
    refute_received :hook_ran

    conn = prior.(Adapter.conn(test, [], hdrs(3, auth: nil)))
    HTTP.serve(conn, ctx.opts, runner)
    assert_receive {:adapter, :send_resp, 0, 401, headers, body}
    assert headers == HTTP.fixed_headers(:unauthenticated)
    assert {"www-authenticate", "Bearer"} in headers
    assert {401, body} == HTTP.responses().unauthenticated
    refute_received :hook_ran
  end

  test "the fixed table is closed and pristine; init refuses unnormalized paths and unknown options",
       ctx do
    base = [
      {"content-type", "application/json"},
      {"cache-control", "no-store, no-transform"},
      {"connection", "close"}
    ]

    for {code, {status, body}} <- HTTP.responses() do
      assert is_atom(code) and status in 400..599
      assert body == ~s({"error":"#{code}"})

      extra =
        case code do
          :method_not_allowed -> [{"allow", "POST"}]
          :unauthenticated -> [{"www-authenticate", "Bearer"}]
          _ -> []
        end

      assert HTTP.fixed_headers(code) == base ++ extra, inspect(code)
      assert HTTP.fixed_headers(code, :primary) == base ++ extra, inspect(code)

      receipt_extra =
        if code == :method_not_allowed, do: [{"allow", "GET"}], else: extra

      assert HTTP.fixed_headers(code, :receipt) == base ++ receipt_extra, inspect(code)
    end

    assert HTTP.receipt_headers() == base
    assert_raise FunctionClauseError, fn -> HTTP.fixed_headers(:nope) end
    assert_raise FunctionClauseError, fn -> HTTP.fixed_headers(:nope, :receipt) end

    for p <- ["", "/", "v1", "/v1/", "//v1", "/v1//x", "/v1/./x", "/v1/../x", "/v1/%2e", "/v1 x"] do
      assert_raise ArgumentError, fn -> HTTP.init(primary: ctx.cfg, path: p) end
    end

    assert_raise ArgumentError, fn -> HTTP.init(primary: ctx.cfg, path: @path, x: 1) end
    assert_raise ArgumentError, fn -> HTTP.init(primary: :nope, path: @path) end

    assert_raise ArgumentError, fn ->
      HTTP.init(primary: ctx.cfg, path: @path, requester: [nope: 1])
    end

    refute inspect(ctx.opts) =~ "Primary"
  end

  test "a conn owned by another process, or already sent, is aborted without a status", ctx do
    conn = Adapter.conn(self(), [], hdrs(3))

    assert_raise Aborted, fn ->
      HTTP.serve(%{conn | owner: spawn(fn -> :ok end)}, ctx.opts, nil)
    end

    assert_received @sentinel
    assert_raise Aborted, fn -> HTTP.serve(%{conn | state: :sent}, ctx.opts, nil) end
    assert_received @sentinel
    refute_received {:adapter, _, _, _, _, _}
  end

  # ── Receipt read: opt-in GET route ──────────────────────────────────────

  test "receipt route disabled by default: an unknown path, no authentication, no store; control: the opted-in route reads it",
       ctx do
    seed!(ctx, @seeded)
    assert ctx.opts.receipts == nil
    o = owner!()
    tr = trace!(o, [{Store, :lookup, 3}, {Ingress, :authenticate, 2}])

    outs =
      for h <- [get_head(rpath(@seeded)), head(cl: 0, path: rpath(@seeded))] do
        out = get!(o, ctx.opts, h)
        assert_fixed!(out, :not_found)
        undate(out)
      end

    assert traced(tr, o) == []
    refute_received {:authenticate, _}

    # Control: the same request on the opted-in options. Query ignored.
    for path <- [rpath(@seeded), rpath(@seeded) <> "?request_id=other&x=1"] do
      out = get!(o, ctx.ropts, get_head(path))
      assert {"HTTP/1.1 200 OK", _, body} = split(out)

      assert body ==
               ~s({"request_id":"#{@seeded}","completeness":"complete","gaps":[],) <>
                 ~s("observed_outcome":"done","exposure":"none","usage":"unknown","events":[) <>
                 ~s({"route_rev":1,"attempt":0,"deployment_id":null,"at_ms":0,) <>
                 ~s("kind":"ingress","outcome":"none","exposure":"none"},) <>
                 ~s({"route_rev":1,"attempt":1,"deployment_id":"#{@seeded_dep}","at_ms":0,) <>
                 ~s("kind":"terminal","outcome":"done","exposure":"none"}]})
    end

    assert [
             {Ingress, :authenticate, [_, @read_auth]},
             {Store, :lookup, [_, _, @seeded]},
             {Ingress, :authenticate, [_, @read_auth]},
             {Store, :lookup, [_, _, @seeded]}
           ] = traced(tr, o)

    # The disabled route's 404 is the fixed one every 404 shares.
    foreign = get!(o, ctx.ropts, get_head(rpath(@seeded), auth: @foreign_auth))
    assert Enum.uniq([undate(foreign) | outs]) == [undate(foreign)]
  end

  test "receipt route framing: method, expect, transfer-encoding, any announced body and the authorization header are refused before authentication; no read, no store",
       ctx do
    seed!(ctx, @seeded)
    o = owner!()
    tr = trace!(o, [{Store, :lookup, 3}, {Ingress, :authenticate, 2}, {Requester, :run, 5}])
    p = rpath(@seeded)

    cases = [
      {get_head(p, version: "HTTP/1.0"), :version_not_supported},
      {get_head(p, method: "POST", cl: 0), :method_not_allowed},
      {get_head(p, method: "POST", cl: byte_size(@body)), :method_not_allowed},
      {get_head(p, method: "PUT"), :method_not_allowed},
      {get_head(p, method: "DELETE"), :method_not_allowed},
      {get_head(p, extra: [{"expect", "100-continue"}]), :expectation_failed},
      {get_head(p, extra: [{"transfer-encoding", "chunked"}]), :bad_request},
      {get_head(p, cl: 5), :bad_request},
      {get_head(p, cl: 1), :bad_request},
      # Bandit accepts a list of equal values; the plug does not.
      {get_head(p, cl: "0, 0"), :bad_request},
      {get_head(p, cl: String.duplicate("0", 17)), :bad_request},
      {get_head(p, auth: nil), :unauthenticated},
      {get_head(p, extra: [{"authorization", @read_auth}]), :unauthenticated}
    ]

    for {req, code} <- cases do
      out = get!(o, ctx.ropts, req)
      assert_fixed!(out, code, :receipt)
      # Literal wire lines, independent of `fixed_headers/2`.
      assert out =~ "\r\nallow: GET\r\n" == (code == :method_not_allowed), inspect(code)
      refute out =~ "\r\nallow: POST\r\n"
      assert out =~ "\r\nwww-authenticate: Bearer\r\n" == (code == :unauthenticated)
      refute out =~ "MARKER"
    end

    assert traced(tr, o) == []
    refute_received {:authenticate, _}

    # Controls: absent, "0" and a 16-digit zero content-length all reach
    # authentication and exactly one lookup each.
    for cl <- [nil, 0, String.duplicate("0", 16)] do
      out = get!(o, ctx.ropts, get_head(p, cl: cl))
      assert {"HTTP/1.1 200 OK", _, _} = split(out)
    end

    assert [
             {Ingress, :authenticate, _},
             {Store, :lookup, _},
             {Ingress, :authenticate, _},
             {Store, :lookup, _},
             {Ingress, :authenticate, _},
             {Store, :lookup, _}
           ] = traced(tr, o)

    for _ <- 1..3, do: assert_received({:authenticate, @read_auth})
    refute_received {:authenticate, _}

    # The primary route keeps its own 405 (allow: POST).
    out = get!(o, ctx.ropts, get_head(@path))
    assert_fixed!(out, :method_not_allowed)
    assert out =~ "\r\nallow: POST\r\n"

    # Two content-length headers never reach a plug under pinned Bandit (it
    # refuses them itself); the plug refuses them too (no-I/O adapter).
    test = self()
    runner = fn _, _, _, _, _ -> send(test, :runner_called) end

    for hs <- [[{"content-length", "0"}, {"content-length", "0"}], [{"content-length", ""}]] do
      headers = [{"host", "h"} | hs] ++ [{"authorization", @read_auth}]
      conn = Adapter.conn(test, [], headers, path: p, method: "GET")
      assert %Plug.Conn{state: :sent} = HTTP.serve(conn, ctx.ropts, runner)
      assert_receive {:adapter, :send_resp, 0, 400, sent_headers, body}

      assert {sent_headers, {400, body}} ==
               {HTTP.fixed_headers(:bad_request, :receipt), HTTP.responses().bad_request}
    end

    refute_received {:adapter, :read, _, _}
    refute_received :runner_called
    refute_received {:authenticate, _}
  end

  test "receipt route paths: raw request_path only; malformed paths are 404 before authentication, malformed ids 404 after authorization; never a lookup",
       ctx do
    seed!(ctx, @seeded)
    o = owner!()
    tr = trace!(o, [{Store, :lookup, 3}, {Ingress, :authenticate, 2}])

    # Not the receipt route: no authentication.
    unrouted = [
      @prefix,
      @prefix <> "/",
      @prefix <> "//" <> @seeded,
      rpath(@seeded) <> "/",
      rpath(@seeded) <> "/x",
      @prefix <> "x/" <> @seeded,
      "/v1/receipt/" <> @seeded,
      "/v1/%72eceipts/" <> @seeded,
      "/V1/receipts/" <> @seeded
    ]

    outs1 =
      for path <- unrouted do
        out = get!(o, ctx.ropts, get_head(path))
        assert_fixed!(out, :not_found)
        undate(out)
      end

    assert traced(tr, o) == []
    refute_received {:authenticate, _}

    # The receipt route with a segment that is not an id: authenticated and
    # authorized first, then 404, never decoded, never looked up. The query
    # is not a fallback.
    bad_ids = [
      "%72q-seeded",
      "rq%2Dseeded",
      "rq-seeded%00",
      "rq.seeded",
      "rq~seeded",
      String.duplicate("a", 65),
      "bad%20?request_id=" <> @seeded
    ]

    outs2 =
      for seg <- bad_ids do
        out = get!(o, ctx.ropts, get_head(rpath(seg)))
        assert_fixed!(out, :not_found, :receipt)
        undate(out)
      end

    calls = traced(tr, o)
    assert length(calls) == length(bad_ids)
    assert Enum.all?(calls, &match?({Ingress, :authenticate, [_, @read_auth]}, &1))
    assert length(Enum.uniq(outs1 ++ outs2)) == 1

    # A malformed id is still refused by authentication and authorization
    # first: the order holds for bad ids too.
    assert_fixed!(
      get!(o, ctx.ropts, get_head(rpath("rq.x"), auth: nil)),
      :unauthenticated,
      :receipt
    )

    assert_fixed!(get!(o, ctx.ropts, get_head(rpath("rq.x"), auth: @auth)), :forbidden, :receipt)
    refute Enum.any?(traced(tr, o), &match?({Store, :lookup, _}, &1))
  end

  test "stale pin: a stopped store is 503 with one lookup on the old pid, never the replacement; init refuses it",
       ctx do
    ropts = ctx.ropts
    old = ctx.store
    assert ropts.receipts.store === old
    :ok = stop_supervised(:receipts)
    refute Process.alive?(old)
    new = start_supervised!({Store, mode: :sandbox}, id: :receipts2)
    o = owner!()
    # `Store.lookup/3` makes one remote `GenServer.call/2`.
    tr = trace!(o, [{Store, :lookup, 3}, {GenServer, :call, 2}, {GenServer, :call, 3}])

    out = get!(o, ropts, get_head(rpath(@seeded)))
    assert_fixed!(out, :unavailable, :receipt)

    calls = traced(tr, o)
    assert [{Store, :lookup, [^old, _, @seeded]}] = for({Store, _, _} = c <- calls, do: c)
    # Every lookup call this process made: one, to the old pid.
    assert [^old] = for({GenServer, :call, [pid, {:lookup, _, @seeded} | _]} <- calls, do: pid)

    assert Store.stats(new).receipts == 0

    assert_raise ArgumentError, fn ->
      HTTP.init(primary: ctx.cfg, path: @path, receipts: @prefix)
    end
  end

  test "timed-out pin: a store that does not answer is 503 after the lookup's own timeout; one lookup, no late reply left behind",
       ctx do
    seed!(ctx, @seeded)
    o = owner!()
    tr = trace!(o, [{Store, :lookup, 3}])
    :ok = :sys.suspend(ctx.store)

    try do
      t0 = now()
      out = get!(o, ctx.ropts, get_head(rpath(@seeded)), 10_000)
      assert now() - t0 >= 5_000
      assert_fixed!(out, :unavailable, :receipt)
    after
      :sys.resume(ctx.store)
    end

    assert [{Store, :lookup, [_, _, @seeded]}] = traced(tr, o)
    # The store has now handled the abandoned call; its reply went nowhere.
    assert {:ok, _} = Store.lookup(ctx.store, @reader, @seeded)
    {:messages, msgs} = Process.info(o, :messages)
    refute Enum.any?(msgs, &match?({ref, _} when is_reference(ref), &1))
  end

  test "replies the real store never gives are never sent: wrong tenant, wrong id, out-of-range values or a denial are 500; an exit is 503; a failed send aborts",
       ctx do
    good = %Receipt{
      tenant_id: @tenant,
      request_id: @seeded,
      events: [],
      completeness: :complete,
      gaps: [],
      observed_outcome: :done,
      exposure: :none,
      usage: :unknown
    }

    o = owner!()

    for {reply, code} <- [
          {{:ok, %{good | tenant_id: "other"}}, :internal},
          {{:ok, %{good | request_id: "rq-other"}}, :internal},
          {{:ok, %{good | usage: 3}}, :internal},
          {{:ok, %{good | gaps: [:loss]}}, :internal},
          {{:ok, %{good | events: [event("rq-other")]}}, :internal},
          {{:ok, %{good | events: [event(@seeded, tenant_id: "other")]}}, :internal},
          {{:ok, Map.from_struct(good)}, :internal},
          {{:error, {:denied, :missing_permission}}, :internal},
          {:weird, :internal},
          {{:error, :not_found}, :not_found},
          {:exit, :unavailable}
        ] do
      opts = %{ctx.ropts | receipts: %{ctx.ropts.receipts | store: fake_store(reply)}}
      out = get!(o, opts, get_head(rpath(@seeded)))
      assert_fixed!(out, code, :receipt)
      refute out =~ "other"
    end

    # Control: the good reply is sent.
    opts = %{ctx.ropts | receipts: %{ctx.ropts.receipts | store: fake_store({:ok, good})}}
    assert {"HTTP/1.1 200 OK", _, _} = split(get!(o, opts, get_head(rpath(@seeded))))

    # A failed send of the 200 aborts: one attempt, no second write.
    seed!(ctx, @seeded)
    sock = Transport.new([], [{:error, :closed}])

    {res, []} =
      in_owner!(o, fn -> pipeline(sock, get_head(rpath(@seeded)), {HTTP, ctx.ropts}) end)

    assert {:error, %Aborted{message: "telelem response aborted"}} = res
    assert [{{:error, :closed}, _}] = Transport.log(sock).sends
    assert Transport.log(sock).out == ""
  end

  test "an evicted event: the read shows the events that remain and the gaps, never a complete receipt",
       ctx do
    small = start_supervised!({Store, mode: :sandbox, max_retained: 2}, id: :small_store)
    cfg = %{ctx.cfg | store: small, producer: Store.producer(small)}
    opts = HTTP.init(primary: cfg, path: @path, receipts: @prefix)

    record!(cfg.producer, @seeded, [
      [],
      [kind: :dispatch, attempt: 1, deployment_id: "a", exposure: :possible],
      [kind: :terminal, outcome: :done, exposure: :possible]
    ])

    out = get!(owner!(), opts, get_head(rpath(@seeded)))
    assert {"HTTP/1.1 200 OK", _, body} = split(out)

    assert %{
             "completeness" => "incomplete",
             "gaps" => ["missing_sequence", "no_ingress", "evicted"],
             "observed_outcome" => "done",
             "exposure" => "unknown",
             "events" => [%{"kind" => "dispatch"}, %{"kind" => "terminal"}]
           } = JSON.decode!(body)
  end

  test "receipt_json/1: exactly seven fields in order, only closed values, the receipt invariants and this receipt's own contract events; no tenant or payload",
       _ctx do
    ev = event("rq1", tenant_id: "tenantMARKER")
    named_none = %{ev | kind: :dispatch, attempt: 1, deployment_id: "none", at_ms: -7}

    base = %Receipt{
      tenant_id: "tenantMARKER",
      request_id: "rq1",
      events: [ev, named_none],
      completeness: :complete,
      gaps: [],
      observed_outcome: :done,
      exposure: :none,
      usage: :unknown
    }

    goods =
      for(
        o <- [:done, :incomplete, :failed, :not_observed],
        e <- [:none, :possible, :unknown],
        do: %{base | observed_outcome: o, exposure: e}
      ) ++
        for gaps <- [[:loss], [:no_terminal, :evicted], Receipt.gaps()] do
          %{base | completeness: :incomplete, gaps: gaps, exposure: :unknown}
        end

    for r <- goods do
      assert {:ok, json} = HTTP.receipt_json(r)
      assert String.starts_with?(json, ~s({"request_id":"rq1","completeness":"))
      refute json =~ " " or json =~ "\n"
      refute json =~ "MARKER"

      assert JSON.decode!(json) == %{
               "request_id" => "rq1",
               "completeness" => Atom.to_string(r.completeness),
               "gaps" => Enum.map(r.gaps, &Atom.to_string/1),
               "observed_outcome" => Atom.to_string(r.observed_outcome),
               "exposure" => Atom.to_string(r.exposure),
               "usage" => "unknown",
               "events" => [
                 %{
                   "route_rev" => 1,
                   "attempt" => 0,
                   "deployment_id" => nil,
                   "at_ms" => 0,
                   "kind" => "ingress",
                   "outcome" => "none",
                   "exposure" => "none"
                 },
                 %{
                   "route_rev" => 1,
                   "attempt" => 1,
                   "deployment_id" => "none",
                   "at_ms" => -7,
                   "kind" => "dispatch",
                   "outcome" => "none",
                   "exposure" => "none"
                 }
               ]
             }
    end

    # The events keep the receipt's order. Only the two ids the reader already
    # has are left out of the contract's field list.
    assert {:ok, json} = HTTP.receipt_json(%{base | events: [named_none, ev]})
    assert String.ends_with?(json, ~s("events":[#{wire(named_none)},#{wire(ev)}]}))

    assert Event.fields() ==
             ~w(tenant_id request_id route_rev attempt deployment_id at_ms kind outcome exposure)a

    inc = %{base | completeness: :incomplete, gaps: [:loss], exposure: :unknown}

    for bad <- [
          %{base | usage: :known},
          %{base | completeness: :partial},
          %{base | observed_outcome: :success},
          %{base | exposure: :high},
          %{base | gaps: [:loss]},
          %{base | completeness: :incomplete},
          %{inc | exposure: :none},
          %{inc | gaps: [:bogus]},
          %{inc | gaps: [:loss, :loss]},
          %{inc | gaps: [:evicted, :loss]},
          %{inc | gaps: :loss},
          %{base | request_id: "bad id"},
          %{base | request_id: nil},
          %{base | events: nil},
          %{base | events: [Map.from_struct(ev)]},
          %{base | events: [ev, %{ev | tenant_id: "other"}]},
          %{base | events: [ev, %{ev | request_id: "rq2"}]},
          %{base | events: [%{ev | kind: :note}]},
          %{base | events: [%{ev | deployment_id: "http://payload"}]},
          %{base | events: [%{ev | kind: :terminal}]},
          %{base | events: [Map.put(ev, :body, "payload")]},
          Map.from_struct(base),
          nil
        ] do
      assert HTTP.receipt_json(bad) == :error, inspect(bad)
    end
  end

  test "receipt init: opt-in prefix normalized and not overlapping the route; exactly the config's canonical sandbox store, checked once",
       ctx do
    for p <- ["", "/", "v1", "/v1/receipts/", "//v1", "/v1//r", "/v1/./r", "/v1/%2e", "/v1 r"] do
      assert_raise ArgumentError, fn -> HTTP.init(primary: ctx.cfg, path: @path, receipts: p) end
    end

    for p <- [@path, "/v1/chat", "/v1", @path <> "/receipts"] do
      assert_raise ArgumentError, fn -> HTTP.init(primary: ctx.cfg, path: @path, receipts: p) end
    end

    for v <- [nil, :yes, ~c"/v1/receipts", ["/v1/receipts"]] do
      assert_raise ArgumentError, fn -> HTTP.init(primary: ctx.cfg, path: @path, receipts: v) end
    end

    assert_raise ArgumentError, fn ->
      HTTP.init(primary: ctx.cfg, path: @path, receipts: @prefix, receipts: "/v1/r2")
    end

    # A sibling prefix is not an overlap.
    assert %HTTP.Opts{receipts: %{prefix: "/v1/chat/receipts", store: s}} =
             HTTP.init(primary: ctx.cfg, path: @path, receipts: "/v1/chat/receipts")

    assert s === ctx.store

    # The binding check: another store's handle, a handle of another store
    # than the pinned pid, a serving store. Control: a consistent other
    # sandbox store is retained exactly.
    other = start_supervised!({Store, mode: :sandbox}, id: :other_store)
    serving = start_supervised!({Store, mode: :serving}, id: :serving_store)

    for cfg <- [
          %{ctx.cfg | producer: Store.producer(other)},
          %{ctx.cfg | store: other},
          %{ctx.cfg | store: serving, producer: Store.producer(serving)},
          %{ctx.cfg | store: self()}
        ] do
      assert_raise ArgumentError, fn ->
        HTTP.init(primary: cfg, path: @path, receipts: @prefix)
      end
    end

    cfg = %{ctx.cfg | store: other, producer: Store.producer(other)}

    assert %HTTP.Opts{receipts: %{store: ^other}} =
             HTTP.init(primary: cfg, path: @path, receipts: @prefix)

    # Disabled options hold no store; neither shows a pid or the prefix.
    assert ctx.opts.receipts == nil
    refute inspect(ctx.ropts) =~ "PID"
    refute inspect(ctx.ropts) =~ "receipts"
  end

  # ── Route operations: opt-in POST route ─────────────────────────────────

  test "operations route disabled by default: unknown paths, no authentication, no handler; control: opted in, only the three exact paths exist",
       ctx do
    assert ctx.opts.ops == nil
    assert ctx.ropts.ops == nil
    oopts = ops_opts(ctx)
    o = owner!()
    tr = trace!(o, [{CLI, :run, 3}, {Ingress, :authenticate, 2}])

    unknown = undate(get!(o, ctx.opts, head(cl: 0, path: "/nowhere")))

    for opts <- [ctx.opts, ctx.ropts], verb <- ["plan", "apply", "read"] do
      out = get!(o, opts, ops_head(verb, cl: byte_size(@read_chat)))
      assert_fixed!(out, :not_found)
      assert undate(out) == unknown
    end

    for path <- [
          @ops,
          @ops <> "/",
          @ops <> "/delete",
          @ops <> "/PLAN",
          @ops <> "/plan/",
          @ops <> "//plan",
          @ops <> "/plan/x",
          @ops <> "/pl%61n",
          @ops <> "x/plan",
          "/V1/ops/plan"
        ] do
      out = get!(o, oopts, head(cl: byte_size(@read_chat), path: path, auth: @op_auth))
      assert undate(out) == unknown, path
    end

    assert traced(tr, o) == []
    refute_received {:authenticate, _}

    # Control: the same request on the opted-in options. Query ignored.
    for verb <- ["read", "read?route_id=other"] do
      assert {200, body} = post!(o, oopts, verb, @read_chat)
      assert %{"ok" => true, "effective_revision" => %{"rev" => 1}} = JSON.decode!(body)
    end

    p = principal!(@op_auth)

    assert [
             {Ingress, :authenticate, [_, @op_auth]},
             {CLI, :run, [["read", @read_chat], ^p, %Context{mode: :sandbox}]},
             {Ingress, :authenticate, [_, @op_auth]},
             {CLI, :run, [["read", @read_chat], ^p, %Context{mode: :sandbox}]}
           ] = traced(tr, o)

    # The other two routes of the same options are unchanged.
    seed!(ctx, @seeded)
    assert {"HTTP/1.1 200 OK", _, _} = split(get!(o, oopts, get_head(rpath(@seeded))))
    assert_fixed!(get!(o, oopts, get_head(@path)), :method_not_allowed)
  end

  test "plan, apply and read answer with exactly the bytes CLI.run/3 returns and the status for its exit code",
       ctx do
    twin = start_supervised!(MemoryStore, id: :twin_routes)
    :ok = MemoryStore.seed(twin, @tenant, rev1())
    oopts = ops_opts(ctx)
    o = owner!()
    zeros = String.duplicate("0", 64)

    # Runs one request on both: the route on the setup's store, the CLI on
    # its twin, which has seen exactly the same operations.
    both = fn verb, json, auth ->
      {exit, bytes} = CLI.run([verb, json], principal!(auth), ops_context(twin))
      assert {status, body} = post!(o, oopts, verb, json, auth)
      assert {status, body} == {Map.fetch!(@statuses, exit), bytes}
      {status, JSON.decode!(body)}
    end

    assert {200, %{"plan_digest" => d, "proposed" => %{"rev" => 2, "preferred" => "b"}}} =
             both.("plan", @plan_b, @op_auth)

    for {verb, json, auth, status, error} <- [
          {"apply", apply_b(zeros), @op_auth, 409, "conflict"},
          {"apply", apply_b("short"), @op_auth, 400, "invalid"},
          {"plan", ~s({"route_id":"chat","expected_rev":9,"preferred":"b"}), @op_auth, 409,
           "conflict"},
          {"plan", ~s({"route_id":"chat","expected_rev":1,"preferred":"z"}), @op_auth, 400,
           "invalid"},
          {"plan", ~s({"route_id":"chat","expected_rev":1,"preferred":"b","deadline_ms":1}),
           @op_auth, 400, "invalid"},
          {"read", ~s({"route_id":"chat","tenant_id":"other"}), @op_auth, 400, "invalid"},
          {"read", "{", @op_auth, 400, "invalid"},
          {"read", "", @op_auth, 400, "invalid"},
          {"read", ~s({"route_id":"nochat"}), @op_auth, 404, "not_found"},
          {"plan", @plan_b, @op_read_auth, 403, "denied"}
        ] do
      assert {^status, %{"ok" => false, "error" => ^error}} = both.(verb, json, auth), json
    end

    # Nothing above wrote; the matching digest does, once.
    assert {200, %{"last_plan_digest" => nil, "effective_revision" => %{"rev" => 1}}} =
             both.("read", @read_chat, @op_auth)

    assert {200, %{"plan_digest" => ^d, "effective_revision" => %{"rev" => 2}}} =
             both.("apply", apply_b(d), @op_auth)

    assert {409, %{"reason" => "stale_revision", "current_rev" => 2, "last_plan_digest" => ^d}} =
             both.("apply", apply_b(d), @op_auth)

    assert {200, %{"last_plan_digest" => ^d, "effective_revision" => %{"preferred" => "b"}}} =
             both.("read", @read_chat, @op_auth)
  end

  test "each operation needs its own permission in the context's mode; a denied one never reaches the store",
       ctx do
    oopts = ops_opts(ctx, watched(ctx))
    o = owner!()
    {:ok, %{plan_digest: d}} = plan_b!(ctx)
    bodies = [{"plan", @plan_b}, {"read", @read_chat}, {"apply", apply_b(d)}]

    for {auth, allowed, reason} <- [
          # Dispatch only, as the SDK client; receipt read only.
          {@auth, [], "missing_permission"},
          {@read_auth, [], "missing_permission"},
          {@op_serving_auth, [], "mode_mismatch"},
          {@op_read_auth, ["read"], "missing_permission"},
          # Last: this one applies.
          {@op_write_auth, ["plan", "apply"], "missing_permission"}
        ],
        {verb, json} <- bodies do
      {status, body} = post!(o, oopts, verb, json, auth)

      if verb in allowed do
        assert {200, %{"ok" => true}} = {status, JSON.decode!(body)}, inspect({auth, verb})
        assert [{:fetch, @tenant, "chat"} | _] = store_calls()
      else
        assert {status, JSON.decode!(body)} ==
                 {403, %{"ok" => false, "op" => verb, "error" => "denied", "reason" => reason}},
               inspect({auth, verb})

        assert store_calls() == []
      end
    end

    assert {:ok, %{revision: %{rev: 2, preferred: "b"}, last_plan_digest: ^d}} =
             MemoryStore.fetch(ctx.routes, @tenant, "chat")
  end

  test "tenant isolation: another tenant's operator gets the missing route's bytes, and the store is asked only about that operator's own tenant",
       ctx do
    oopts = ops_opts(ctx, watched(ctx))
    o = owner!()
    {:ok, %{plan_digest: d}} = plan_b!(ctx)

    for {verb, json} <- [{"read", @read_chat}, {"plan", @plan_b}, {"apply", apply_b(d)}] do
      foreign = post!(o, oopts, verb, json, @op_foreign_auth)
      assert store_calls() == [{:fetch, "other", "chat"}]
      missing = post!(o, oopts, verb, String.replace(json, "chat", "nochat"), @op_auth)
      assert store_calls() == [{:fetch, @tenant, "nochat"}]
      assert {404, body} = foreign
      assert foreign == missing
      assert JSON.decode!(body) == %{"ok" => false, "op" => verb, "error" => "not_found"}
    end

    # Naming the tenant in the request does not help.
    json = ~s({"route_id":"chat","tenant_id":"#{@tenant}"})
    assert {400, body} = post!(o, oopts, "read", json, @op_foreign_auth)
    assert %{"error" => "invalid", "field" => "tenant_id"} = JSON.decode!(body)
    assert store_calls() == []

    # Control: the same apply by the route's own operator lands.
    assert {200, _} = post!(o, oopts, "apply", apply_b(d))
    assert store_calls() == [{:fetch, @tenant, "chat"}, {:cas, @tenant, "chat"}]
  end

  test "operations framing: refused before authentication, a refused credential before any body byte; never the handler or the store",
       ctx do
    oopts = ops_opts(ctx, watched(ctx))
    o = owner!()
    tr = trace!(o, [{CLI, :run, 3}, {Ingress, :authenticate, 2}, {Plug.Conn, :read_body, 2}])
    n = byte_size(@read_chat)

    cases = [
      {[cl: n, version: "HTTP/1.0"], :version_not_supported},
      {[method: "GET"], :method_not_allowed},
      {[cl: n, method: "PUT"], :method_not_allowed},
      {[cl: n, extra: [{"expect", "100-continue"}]], :expectation_failed},
      {[extra: [{"transfer-encoding", "chunked"}]], :bad_request},
      {[], :length_required},
      {[cl: "#{n}, #{n}"], :bad_request},
      {[cl: 4097], :payload_too_large},
      {[cl: n, auth: nil], :unauthenticated},
      {[cl: n, extra: [{"authorization", @op_auth}]], :unauthenticated}
    ]

    for verb <- ["plan", "apply", "read"], {over, code} <- cases do
      out = get!(o, oopts, ops_head(verb, over))
      assert_fixed!(out, code)
      assert out =~ "\r\nallow: POST\r\n" == (code == :method_not_allowed), inspect(code)
      refute out =~ "MARKER"
    end

    assert traced(tr, o) == []
    refute_received {:authenticate, _}

    # A refused credential: one authentication, no read.
    for verb <- ["plan", "apply", "read"] do
      out = get!(o, oopts, ops_head(verb, cl: n, auth: "Bearer nope"))
      assert_fixed!(out, :unauthenticated)
      assert out =~ "\r\nwww-authenticate: Bearer\r\n"
      assert [{Ingress, :authenticate, [_, "Bearer nope"]}] = traced(tr, o)
    end

    assert store_calls() == []

    # Control: exactly 4096 bytes is accepted, read once and handled once.
    assert {200, _} = post!(o, oopts, "read", String.pad_trailing(@read_chat, 4096))

    assert [
             {Ingress, :authenticate, [_, @op_auth]},
             {Plug.Conn, :read_body, [_, [length: 4096, read_length: 4096, read_timeout: 5_000]]},
             {CLI, :run, [["read", <<_::binary-size(4096)>>], _, _]}
           ] = traced(tr, o)

    assert store_calls() == [{:fetch, @tenant, "chat"}]
  end

  test "the real Bearer callback decides: its configured token reads, any other token is 401 with no body read",
       ctx do
    token = "synthetic-operator-token-0001"
    digest = :crypto.hash(:sha256, token)
    {:ok, authenticate} = Bearer.new([{digest, @tenant, "operator", [:route_read]}], 22)
    oopts = ops_opts(ctx, watched(ctx), authenticate: authenticate)
    o = owner!()

    assert {200, body} = post!(o, oopts, "read", @read_chat, "Bearer " <> token)
    refute body =~ token
    assert store_calls() == [{:fetch, @tenant, "chat"}]
    assert {403, _} = post!(o, oopts, "plan", @plan_b, "Bearer " <> token)

    for auth <- ["Bearer " <> token <> "x", "Basic " <> token, token] do
      out = get!(o, oopts, ops_head("read", cl: byte_size(@read_chat), auth: auth))
      assert_fixed!(out, :unauthenticated)
    end

    assert store_calls() == []
  end

  test "a short, closed or timed-out body is a fixed 400 or 408 after one read; the handler never runs",
       ctx do
    oopts = ops_opts(ctx, watched(ctx))
    o = owner!()
    tr = trace!(o, [{CLI, :run, 3}, {Plug.Conn, :read_body, 2}])
    n = byte_size(@read_chat)
    <<part::binary-size(5), _::binary>> = @read_chat

    for {recv, code} <- [
          {[:timeout, :timeout], :request_timeout},
          {[part, :timeout, :timeout], :request_timeout},
          {[:closed], :bad_request},
          {[part, :closed], :bad_request}
        ] do
      sock = Transport.new(recv)
      head = ops_head("apply", cl: n)
      {res, []} = in_owner!(o, fn -> pipeline(sock, head, {HTTP, oopts}) end)
      assert {:ok, _} = res, inspect(recv)
      assert_fixed!(Transport.log(sock).out, code)
      assert [{Plug.Conn, :read_body, _}] = traced(tr, o)
    end

    # A read that returns another length than announced (no-I/O adapter): the
    # answer uses the conn the read returned.
    test = self()
    handler = fn _, _, _ -> send(test, :handler_called) end

    for script <- [{:ok, "ab"}, {:more, "ab"}] do
      headers = hdrs(3, auth: @op_auth)
      conn = Adapter.conn(test, [script], headers, path: @ops <> "/apply")
      assert %Plug.Conn{state: :sent} = HTTP.serve(conn, oopts, &Requester.run/5, handler)
      assert_receive {:adapter, :read, 0, [length: 3, read_length: 3, read_timeout: 5_000]}
      assert_receive {:adapter, :send_resp, 1, 400, _, body}
      assert {400, body} == HTTP.responses().bad_request
      refute_received {:adapter, :read, _, _}
    end

    refute_received :handler_called
    assert store_calls() == []
  end

  test "a lost compare-and-write reply is 504 outcome unknown after exactly one write attempt; read-back settles it",
       ctx do
    {:ok, %{plan_digest: d}} = plan_b!(ctx)

    lost = fn real ->
      real.()
      exit(:reply_lost)
    end

    oopts = ops_opts(ctx, watched(ctx, %{cas: lost}))
    o = owner!()
    tr = trace!(o, [{CLI, :run, 3}])

    assert {504, body} = post!(o, oopts, "apply", apply_b(d))

    assert JSON.decode!(body) == %{
             "ok" => false,
             "op" => "apply",
             "error" => "apply_outcome_unknown",
             "cause" => "store_unavailable",
             "expected_rev" => 1,
             "plan_digest" => d,
             "resolve" => "read_and_compare_last_plan_digest"
           }

    refute body =~ "reply_lost"
    # Not retried: one handler call, one fetch, one compare-and-write.
    assert [{CLI, :run, [["apply", _], _, _]}] = traced(tr, o)
    assert store_calls() == [{:fetch, @tenant, "chat"}, {:cas, @tenant, "chat"}]

    assert {200, body} = post!(o, oopts, "read", @read_chat)
    assert %{"last_plan_digest" => ^d, "effective_revision" => %{"rev" => 2}} = JSON.decode!(body)
  end

  test "a store that cannot be read is 503 and a malformed record 500, for every verb, with the CLI's own bytes and no write",
       ctx do
    o = owner!()
    zeros = String.duplicate("0", 64)

    for {fetch, status, exit, error} <- [
          {fn _real -> exit(:store_gone) end, 503, 69, "unavailable"},
          {fn _real -> {:ok, :garbage} end, 500, 70, "internal"}
        ],
        {verb, json} <- [{"plan", @plan_b}, {"apply", apply_b(zeros)}, {"read", @read_chat}] do
      store = watched(ctx, %{fetch: fetch})
      assert {^status, body} = post!(o, ops_opts(ctx, store), verb, json)
      assert store_calls() == [{:fetch, @tenant, "chat"}]
      assert %{"ok" => false, "error" => ^error} = JSON.decode!(body)
      context = %Context{mode: :sandbox, store: store, revisions: Revision}
      assert CLI.run([verb, json], principal!(@op_auth), context) == {exit, body}
      assert store_calls() == [{:fetch, @tenant, "chat"}]
    end

    assert {:ok, %{revision: %{rev: 1}}} = MemoryStore.fetch(ctx.routes, @tenant, "chat")
  end

  test "a handler that raises, exits, throws or returns an unknown shape aborts: no status, no byte, one call, even after its write landed",
       ctx do
    oopts = ops_opts(ctx)
    test = self()

    run = fn handler, json ->
      sock = Transport.new([json])

      counted = fn argv, principal, context ->
        send(test, :handler_called)
        handler.(argv, principal, context)
      end

      plug = {fn conn, opts -> HTTP.serve(conn, opts, &Requester.run/5, counted) end, oopts}
      res = pipeline(sock, ops_head("apply", cl: byte_size(json)), plug)
      assert_received :handler_called
      refute_received :handler_called
      {res, Transport.log(sock)}
    end

    for handler <- [
          fn _, _, _ -> raise "handler boom" end,
          fn _, _, _ -> exit(:handler_exit) end,
          fn _, _, _ -> throw(:handler_throw) end,
          fn _, _, _ -> :ok end,
          fn _, _, _ -> {99, "{}"} end,
          fn _, _, _ -> {"0", "{}"} end,
          fn _, _, _ -> {0, nil} end,
          fn _, _, _ -> {0, ["{}"]} end
        ] do
      assert {{:error, %Aborted{message: "telelem response aborted"}}, log} = run.(handler, "{}")
      assert log.sends == []
      assert log.out == ""
    end

    # The write landed and only then the handler raised.
    {:ok, %{plan_digest: d}} = plan_b!(ctx)

    late = fn argv, principal, context ->
      {0, _} = CLI.run(argv, principal, context)
      raise "after the write"
    end

    assert {{:error, %Aborted{}}, %{sends: [], out: ""}} = run.(late, apply_b(d))

    assert {:ok, %{revision: %{rev: 2}, last_plan_digest: ^d}} =
             MemoryStore.fetch(ctx.routes, @tenant, "chat")

    # Control: the same path with the real handler answers.
    assert {{:ok, _}, log} = run.(&CLI.run/3, apply_b(d))
    assert {409, _} = ops_reply!(log.out)
  end

  test "an apply whose answer cannot be sent aborts after one send attempt; the write stands and is not repeated",
       ctx do
    oopts = ops_opts(ctx, watched(ctx))
    {:ok, %{plan_digest: d}} = plan_b!(ctx)
    json = apply_b(d)
    sock = Transport.new([json], [{:error, :closed}])
    res = pipeline(sock, ops_head("apply", cl: byte_size(json)), {HTTP, oopts})
    assert {:error, %Aborted{message: "telelem response aborted"}} = res
    log = Transport.log(sock)
    assert [{{:error, :closed}, _}] = log.sends
    assert log.out == ""
    assert store_calls() == [{:fetch, @tenant, "chat"}, {:cas, @tenant, "chat"}]

    assert {200, body} = post!(owner!(), oopts, "read", @read_chat)
    assert %{"last_plan_digest" => ^d, "effective_revision" => %{"rev" => 2}} = JSON.decode!(body)
  end

  test "two concurrent applies on a real FileStore, both past their read: one 200, one 409, revision 2 on disk",
       %{tmp_dir: tmp} = ctx do
    dir = Path.join(tmp, "ops-store")
    File.mkdir!(dir)
    File.chmod!(dir, 0o700)
    :ok = FileStore.provision(dir, @tenant, rev1())
    name = :"http_ops_#{System.unique_integer([:positive])}"
    file_opts = [name: name, dir: dir, tenant_id: @tenant, route_id: "chat"]
    start_supervised!({FileStore, file_opts}, id: :ops_file_store)
    main = Path.join(dir, FileStore.main_name())
    assert File.read!(main) == FileStore.encode(@tenant, rev1(), nil)

    {test, gate} = {self(), make_ref()}

    # Holds each applier between its read and its compare-and-write.
    held = fn real ->
      send(test, {:at_write, gate, self()})
      receive do: ({:write, ^gate} -> real.())
    end

    oopts = ops_opts(ctx, {OpsStore, {FileStore, name, test, %{cas: held}}})
    owners = [owner!(), owner!()]
    assert {200, body} = post!(hd(owners), oopts, "plan", @plan_b)
    %{"plan_digest" => d} = JSON.decode!(body)
    json = apply_b(d)

    socks =
      for o <- owners do
        sock = Transport.new([json])
        req = ops_head("apply", cl: byte_size(json))
        send(o, {:go, fn -> pipeline(sock, req, {HTTP, oopts}) end})
        sock
      end

    # Both have read revision 1 before either may write.
    for o <- owners, do: assert_receive({:at_write, ^gate, ^o}, @t)
    assert File.read!(main) == FileStore.encode(@tenant, rev1(), nil)
    for o <- owners, do: send(o, {:write, gate})
    for o <- owners, do: assert_receive({:owner_result, ^o, {:ok, _}, []}, @t)

    replies = for sock <- socks, do: ops_reply!(Transport.log(sock).out)
    assert [{200, won}, {409, lost}] = Enum.sort(replies)
    assert %{"plan_digest" => ^d, "effective_revision" => %{"rev" => 2}} = JSON.decode!(won)

    assert %{"error" => "conflict", "reason" => "stale_revision", "current_rev" => 2} =
             JSON.decode!(lost)

    {:ok, rev2} = Revision.with_preferred(rev1(), "b")
    assert File.read!(main) == FileStore.encode(@tenant, rev2, d)
    refute File.exists?(Path.join(dir, FileStore.temp_name()))
  end

  test "an operation touches only the route store: no Requester, authority or receipts store; the next request serves the applied revision",
       ctx do
    oopts = ops_opts(ctx)
    o = owner!()
    read = fn _max, _remaining -> {:ok, @body} end

    assert {:ok, %Prepared{revision: %{rev: 1}, plan: %{primary: "a"}}} =
             Ingress.prepare(oopts.primary.ingress, @auth, read)

    tr =
      trace!(o, [
        {Requester, :run, 5},
        {Store, :lookup, 3},
        {GenServer, :call, 2},
        {GenServer, :call, 3}
      ])

    assert {200, body} = post!(o, oopts, "plan", @plan_b)
    %{"plan_digest" => d} = JSON.decode!(body)
    assert {200, _} = post!(o, oopts, "apply", apply_b(d))
    assert {200, _} = post!(o, oopts, "read", @read_chat)

    calls = traced(tr, o)
    assert for({m, _, _} = c <- calls, m != GenServer, do: c) == []
    called = for({GenServer, :call, [pid | _]} <- calls, do: pid)
    # Plan and read fetch once; apply fetches and writes.
    assert Enum.count(called, &(&1 === ctx.routes)) == 4
    refute ctx.auth in called
    refute ctx.store in called

    # Serving reads the same store: its next preparation picks the new lane.
    assert {:ok, %Prepared{revision: %{rev: 2}, plan: %{primary: "b"}}} =
             Ingress.prepare(oopts.primary.ingress, @auth, read)

    # Control for the trace: a primary request in this owner is seen.
    sock = Transport.new([@body])

    {res, []} = in_owner!(o, fn -> pipeline(sock, head(cl: byte_size(@body)), {HTTP, oopts}) end)

    assert {:ok, _} = res
    assert Enum.any?(traced(tr, o), &match?({Requester, :run, _}, &1))
  end

  test "operations init: opt-in prefix normalized, overlapping neither the primary path nor the receipt prefix",
       ctx do
    init = fn extra -> HTTP.init([primary: ctx.cfg, path: @path] ++ extra) end

    for p <- ["", "/", "v1", "/v1/ops/", "//v1", "/v1//o", "/v1/./o", "/v1/%2e", "/v1 o"] do
      assert_raise ArgumentError, fn -> init.(ops: p) end
    end

    for p <- [@path, "/v1/chat", "/v1", @path <> "/ops"] do
      assert_raise ArgumentError, fn -> init.(ops: p) end
    end

    for p <- [@prefix, @prefix <> "/ops", "/v1"] do
      assert_raise ArgumentError, fn -> init.(receipts: @prefix, ops: p) end
    end

    for v <- [nil, true, ~c"/v1/ops", ["/v1/ops"]] do
      assert_raise ArgumentError, fn -> init.(ops: v) end
    end

    assert_raise ArgumentError, fn -> init.(ops: @ops, ops: "/v1/o2") end

    # Controls: alone, next to the receipt prefix, and that prefix itself when
    # no receipt route is on.
    assert %HTTP.Opts{ops: @ops, receipts: nil} = init.(ops: @ops)
    assert %HTTP.Opts{ops: @ops, receipts: %{}} = opts = init.(receipts: @prefix, ops: @ops)
    assert %HTTP.Opts{ops: @prefix} = init.(ops: @prefix)
    refute inspect(opts) =~ "ops"
    assert HTTP.ops_headers() == HTTP.receipt_headers()
  end

  # ── MCP endpoint: opt-in POST route ─────────────────────────────────────

  test "MCP endpoint disabled by default: an unknown path; opted in, one exact path that overlaps no other",
       ctx do
    oopts = ops_opts(ctx)
    mopts = mcp_opts(ctx)
    assert oopts.mcp == nil
    o = owner!()
    tr = trace!(o, [{CLI, :run, 3}, {Ingress, :authenticate, 2}])
    unknown = undate(get!(o, ctx.opts, head(cl: 0, path: "/nowhere")))

    for {opts, path} <- [
          {ctx.opts, @mcp},
          {oopts, @mcp},
          {mopts, @mcp <> "/"},
          {mopts, @mcp <> "/read"},
          {mopts, "/v1/MCP"},
          {mopts, "/v1/%6dcp"}
        ] do
      out = get!(o, opts, mcp_head("read_route", cl: 1, path: path))
      assert undate(out) == unknown, path
    end

    assert traced(tr, o) == []

    # Control: the same request on the opted-in options, which keep the operations route.
    assert tool!(o, mopts, "read_route", @read_chat) =~ ~s("ok":true)
    assert {200, _} = post!(o, mopts, "read", @read_chat)
    # It needs no operations route.
    only = HTTP.init(primary: ctx.cfg, path: @path, mcp: @mcp)
    assert %HTTP.Opts{ops: nil, receipts: nil, mcp: @mcp} = only
    refute inspect(only) =~ "mcp"
    assert tool!(o, only, "read_route", @read_chat) =~ ~s("ok":true)

    init = fn mcp ->
      HTTP.init(primary: ctx.cfg, path: @path, receipts: @prefix, ops: @ops, mcp: mcp)
    end

    for p <- [@path, @path <> "/mcp", @prefix, @prefix <> "/mcp", @ops, @ops <> "/mcp", "/v1"] do
      assert_raise ArgumentError, fn -> init.(p) end
    end

    for p <- ["", "/", "mcp", "/mcp/", "/v1//mcp", "/v1/../mcp", nil, true, ~c"/v1/mcp"] do
      assert_raise ArgumentError, fn -> init.(p) end
    end
  end

  test "MCP framing: an origin, and what the operations route refuses, before authentication; a refused credential before any body byte",
       ctx do
    mopts = mcp_opts(ctx, watched(ctx))
    o = owner!()
    tr = trace!(o, [{CLI, :run, 3}, {Ingress, :authenticate, 2}, {Plug.Conn, :read_body, 2}])
    body = mcp_body("read_route", @read_chat)
    n = byte_size(body)

    for {over, code} <- [
          {[cl: n, version: "HTTP/1.0"], :version_not_supported},
          {[cl: n, extra: [{"origin", "https://localhost"}]], :forbidden},
          {[cl: n, extra: [{"origin", "null"}]], :forbidden},
          {[method: "GET"], :method_not_allowed},
          {[method: "DELETE"], :method_not_allowed},
          {[cl: n, extra: [{"expect", "100-continue"}]], :expectation_failed},
          {[extra: [{"transfer-encoding", "chunked"}]], :bad_request},
          {[], :length_required},
          {[cl: 4097], :payload_too_large},
          {[cl: n, auth: nil], :unauthenticated},
          {[cl: n, extra: [{"authorization", @op_auth}]], :unauthenticated}
        ] do
      out = get!(o, mopts, mcp_head("read_route", over))
      assert_fixed!(out, code)
      refute out =~ "MARKER"
    end

    assert traced(tr, o) == []

    out = get!(o, mopts, mcp_head("read_route", cl: n, auth: "Bearer nope"))
    assert_fixed!(out, :unauthenticated)
    assert [{Ingress, :authenticate, [_, "Bearer nope"]}] = traced(tr, o)

    # A short body never becomes a message.
    sock = Transport.new([binary_part(body, 0, 5), :closed])
    req = mcp_head("read_route", cl: n)
    {res, []} = in_owner!(o, fn -> pipeline(sock, req, {HTTP, mopts}) end)
    assert {:ok, _} = res
    assert_fixed!(Transport.log(sock).out, :bad_request)
    assert [{Ingress, :authenticate, _}, {Plug.Conn, :read_body, _}] = traced(tr, o)
    assert store_calls() == []

    # Control: exactly 4096 bytes, read once and handled once.
    assert {200, _} = mcp!(o, mopts, "read_route", String.pad_trailing(body, 4096))

    assert [
             {Ingress, :authenticate, [_, @op_auth]},
             {Plug.Conn, :read_body, [_, [length: 4096, read_length: 4096, read_timeout: 5_000]]},
             {CLI, :run, [["read", @read_chat], _, _]}
           ] = traced(tr, o)

    assert store_calls() == [{:fetch, @tenant, "chat"}]
  end

  test "an authenticated message that is no call of a tool gets a JSON-RPC error and never reaches the handler",
       ctx do
    mopts = mcp_opts(ctx, watched(ctx))
    o = owner!()
    tr = trace!(o, [{CLI, :run, 3}])

    # A client of an earlier revision opens like this, without the new headers.
    params = %{protocolVersion: "2025-11-25", capabilities: %{}}
    old = JSON.encode!(%{jsonrpc: "2.0", id: 0, method: "initialize", params: params})
    sock = Transport.new([old])
    req = head(path: @mcp, auth: @op_auth, cl: byte_size(old))
    {res, []} = in_owner!(o, fn -> pipeline(sock, req, {HTTP, mopts}) end)
    assert {:ok, _} = res
    assert {400, reply} = ops_reply!(Transport.log(sock).out)
    assert %{"id" => 0, "error" => error} = JSON.decode!(reply)
    assert error["code"] == -32020
    assert error["message"] =~ "2026-07-28"

    # The headers name one tool and the body another.
    assert {400, reply} = mcp!(o, mopts, "read_route", mcp_body("plan_route", @plan_b))
    assert %{"error" => %{"code" => -32020}} = JSON.decode!(reply)
    assert {400, reply} = mcp!(o, mopts, "nope", mcp_body("nope", "{}"))
    assert %{"error" => %{"code" => -32602}} = JSON.decode!(reply)

    # The headers name the tool, but its argument is there twice.
    twice = ~s({"route_id":"chat","route_id":"other"})
    assert {400, reply} = mcp!(o, mopts, "read_route", mcp_body("read_route", twice))
    assert %{"error" => %{"code" => -32600}} = JSON.decode!(reply)
    assert traced(tr, o) == []
    assert store_calls() == []
  end

  test "an MCP tool gives the same JSON as the operations route for each principal: same permissions, same tenant isolation",
       ctx do
    mopts = mcp_opts(ctx, watched(ctx))
    o = owner!()
    {:ok, %{plan_digest: d}} = plan_b!(ctx)
    zeros = String.duplicate("0", 64)

    # Nothing here writes, so both entries see the same store.
    for auth <- [
          @op_auth,
          @auth,
          @read_auth,
          @op_read_auth,
          @op_write_auth,
          @op_serving_auth,
          @op_foreign_auth
        ],
        {tool, verb, json} <- [
          {"plan_route", "plan", @plan_b},
          {"apply_route", "apply", apply_b(zeros)},
          {"read_route", "read", @read_chat},
          {"read_route", "read", ~s({"route_id":"chat","tenant_id":"local"})}
        ] do
      {_status, want} = post!(o, mopts, verb, json, auth)
      asked = store_calls()
      assert tool!(o, mopts, tool, json, auth) == want, inspect({auth, tool})
      assert store_calls() == asked
      if auth == @op_foreign_auth, do: refute({:fetch, @tenant, "chat"} in asked)
    end

    # The two that matter most, spelled out: the SDK client, and another tenant's operator.
    denied = tool!(o, mopts, "apply_route", apply_b(d), @auth)
    assert %{"error" => "denied", "reason" => "missing_permission"} = JSON.decode!(denied)
    assert store_calls() == []
    foreign = tool!(o, mopts, "apply_route", apply_b(d), @op_foreign_auth)
    assert %{"error" => "not_found"} = JSON.decode!(foreign)
    assert store_calls() == [{:fetch, "other", "chat"}]

    # Control: the route's own operator applies the same plan, once.
    assert %{"ok" => true, "effective_revision" => %{"rev" => 2}} =
             JSON.decode!(tool!(o, mopts, "apply_route", apply_b(d)))

    assert store_calls() == [{:fetch, @tenant, "chat"}, {:cas, @tenant, "chat"}]
  end

  test "a lost compare-and-write reply over MCP is a tool result that says unknown, after one write attempt; read-back settles it",
       ctx do
    {:ok, %{plan_digest: d}} = plan_b!(ctx)

    lost = fn real ->
      real.()
      exit(:reply_lost)
    end

    mopts = mcp_opts(ctx, watched(ctx, %{cas: lost}))
    o = owner!()

    assert %{
             "ok" => false,
             "error" => "apply_outcome_unknown",
             "plan_digest" => ^d,
             "resolve" => "read_and_compare_last_plan_digest"
           } = JSON.decode!(tool!(o, mopts, "apply_route", apply_b(d)))

    assert store_calls() == [{:fetch, @tenant, "chat"}, {:cas, @tenant, "chat"}]

    assert %{"last_plan_digest" => ^d, "effective_revision" => %{"rev" => 2}} =
             JSON.decode!(tool!(o, mopts, "read_route", @read_chat))
  end

  test "an MCP apply whose handler fails, even after its write, aborts: no status, no byte, no second call",
       ctx do
    mopts = mcp_opts(ctx)
    {:ok, %{plan_digest: d}} = plan_b!(ctx)
    test = self()
    body = mcp_body("apply_route", apply_b(d))
    req = mcp_head("apply_route", cl: byte_size(body))

    run = fn handler ->
      sock = Transport.new([body])

      counted = fn argv, principal, context ->
        send(test, :handler_called)
        handler.(argv, principal, context)
      end

      plug = {fn conn, opts -> HTTP.serve(conn, opts, &Requester.run/5, counted) end, mopts}
      res = pipeline(sock, req, plug)
      assert_received :handler_called
      refute_received :handler_called
      {res, Transport.log(sock)}
    end

    for handler <- [
          fn _, _, _ -> exit(:handler_exit) end,
          fn _, _, _ -> throw(:handler_throw) end,
          fn _, _, _ -> {99, ~s({"ok":false})} end,
          fn _, _, _ -> {0, "{}"} end
        ] do
      assert {{:error, %Aborted{}}, %{sends: [], out: ""}} = run.(handler)
    end

    late = fn argv, principal, context ->
      {0, _} = CLI.run(argv, principal, context)
      raise "after the write"
    end

    assert {{:error, %Aborted{}}, %{sends: [], out: ""}} = run.(late)

    assert {:ok, %{revision: %{rev: 2}, last_plan_digest: ^d}} =
             MemoryStore.fetch(ctx.routes, @tenant, "chat")

    # Control: the same path answers when the handler works. That plan is now stale.
    assert {{:ok, _}, log} = run.(&CLI.run/3)
    assert {200, reply} = ops_reply!(log.out)
    assert %{"result" => %{"isError" => true}} = JSON.decode!(reply)
  end

  test "an MCP apply that succeeds but whose answer cannot be sent aborts after one send attempt; the write stands and is not repeated",
       ctx do
    mopts = mcp_opts(ctx, watched(ctx))
    {:ok, %{plan_digest: d}} = plan_b!(ctx)
    body = mcp_body("apply_route", apply_b(d))
    sock = Transport.new([body], [{:error, :closed}])
    res = pipeline(sock, mcp_head("apply_route", cl: byte_size(body)), {HTTP, mopts})
    assert {:error, %Aborted{message: "telelem response aborted"}} = res
    log = Transport.log(sock)
    assert [{{:error, :closed}, _}] = log.sends
    assert log.out == ""
    assert store_calls() == [{:fetch, @tenant, "chat"}, {:cas, @tenant, "chat"}]

    # Revision 2 with this digest: the lost answer was a success, not a conflict.
    assert %{"last_plan_digest" => ^d, "effective_revision" => %{"rev" => 2}} =
             JSON.decode!(tool!(owner!(), mopts, "read_route", @read_chat))
  end

  # ── Operator page: opt-in GET route ─────────────────────────────────────

  test "operator page disabled by default: an unknown path; opted in, one exact path that needs the operations route",
       ctx do
    mopts = mcp_opts(ctx)
    uopts = ui_opts(ctx)
    assert {ctx.opts.ui, mopts.ui, uopts.ui} == {nil, nil, @ui}
    o = owner!()
    unknown = undate(get!(o, ctx.opts, ui_head(path: "/nowhere")))

    for {opts, path} <- [
          {ctx.opts, @ui},
          {ctx.ropts, @ui},
          {ops_opts(ctx), @ui},
          {mopts, @ui},
          {uopts, @ui <> "/"},
          {uopts, @ui <> "/read"},
          {uopts, "/v1/UI"},
          {uopts, "/v1/%75i"}
        ] do
      assert undate(get!(o, opts, ui_head(path: path))) == unknown, path
    end

    # Control: the opted-in path is the page, and the operations stay on beside it.
    assert_page!(get!(o, uopts, ui_head()))
    assert {200, _} = post!(o, uopts, "read", @read_chat)

    init = fn over -> HTTP.init(Keyword.merge([primary: ctx.cfg, path: @path], over)) end
    # It needs no MCP endpoint and no receipt route, but the operations that it calls.
    assert %HTTP.Opts{ops: @ops, mcp: nil, receipts: nil, ui: @ui} = init.(ops: @ops, ui: @ui)
    assert_raise ArgumentError, fn -> init.(ui: @ui) end
    assert_raise ArgumentError, fn -> init.(ops: "/v2/ops", ui: @ui) end

    all = [receipts: @prefix, ops: @ops, mcp: @mcp]
    taken = [@path, @prefix, @ops, @mcp]

    for p <- taken ++ Enum.map(taken, &(&1 <> "/ui")) ++ ["/v1"] do
      assert_raise ArgumentError, fn -> init.(all ++ [ui: p]) end
    end

    for p <- ["", "/", "ui", "/ui/", "/v1//ui", "/v1/../ui", nil, true, ~c"/v1/ui"] do
      assert_raise ArgumentError, fn -> init.(all ++ [ui: p]) end
    end
  end

  test "operator page: the same fixed bytes for every caller, nothing of the request in them, and nothing else called",
       ctx do
    uopts = ui_opts(ctx, watched(ctx))
    o = owner!()

    tr =
      trace!(o, [
        {CLI, :run, 3},
        {Ingress, :authenticate, 2},
        {Requester, :run, 5},
        {Plug.Conn, :read_body, 2}
      ])

    outs =
      for over <- [
            [],
            [auth: @op_auth],
            [auth: @auth],
            [auth: "Bearer nope", extra: [{"authorization", @op_auth}]],
            [path: @ui <> "?key=QUERY-MARKER&route=chat"],
            [extra: [{"cookie", "key=COOKIE-MARKER"}, {"origin", "https://ORIGIN-MARKER"}]],
            [extra: [{"accept-encoding", "gzip"}]],
            [cl: 0]
          ] do
        out = get!(o, uopts, ui_head(over))
        assert_page!(out)
        refute out =~ "MARKER"
        undate(out)
      end

    assert length(Enum.uniq(outs)) == 1
    assert traced(tr, o) == []
    refute_received {:authenticate, _}
    assert store_calls() == []

    # Control: the same trace and store see an operation.
    assert {200, _} = post!(o, uopts, "read", @read_chat)
    assert [{Ingress, _, _}, {Plug.Conn, _, _}, {CLI, _, _}] = traced(tr, o)
    assert store_calls() == [{:fetch, @tenant, "chat"}]
  end

  test "operator page: another method or an announced body is refused, with no authentication and no read",
       ctx do
    uopts = ui_opts(ctx, watched(ctx))
    o = owner!()
    tr = trace!(o, [{CLI, :run, 3}, {Ingress, :authenticate, 2}, {Plug.Conn, :read_body, 2}])

    for {over, code} <- [
          {[version: "HTTP/1.0"], :version_not_supported},
          {[method: "POST", cl: 5], :method_not_allowed},
          {[method: "PUT", cl: 5], :method_not_allowed},
          {[method: "DELETE"], :method_not_allowed},
          {[method: "OPTIONS"], :method_not_allowed},
          {[extra: [{"expect", "100-continue"}]], :expectation_failed},
          {[extra: [{"transfer-encoding", "chunked"}]], :bad_request},
          {[cl: 5], :bad_request}
        ] do
      out = get!(o, uopts, ui_head([auth: @op_auth] ++ over))
      assert_fixed!(out, code, :receipt)
      assert out =~ "\r\nallow: GET\r\n" == (code == :method_not_allowed), inspect(over)
      refute out =~ "MARKER"
    end

    # The answer to HEAD has no body to compare.
    assert get!(o, uopts, ui_head(method: "HEAD")) =~ ~r/\AHTTP\/1\.1 405 /
    assert traced(tr, o) == []
    assert store_calls() == []
  end

  # ── helpers: operator page ──────────────────────────────────────────────

  defp ui_opts(ctx, store \\ nil) do
    cfg = ops_opts(ctx, store).primary
    HTTP.init(primary: cfg, path: @path, receipts: @prefix, ops: @ops, mcp: @mcp, ui: @ui)
  end

  defp ui_head(o \\ []), do: head(Keyword.merge([method: "GET", path: @ui, auth: nil], o))

  # The page with its exact header set (the policy's value is checked in `ui_test.exs`).
  defp assert_page!(out) do
    {line, headers, body} = split(out)
    assert line =~ ~r/\AHTTP\/1\.1 200 /
    assert body == UI.page()
    want = UI.headers() ++ [{"content-length", "#{byte_size(body)}"}]
    assert headers -- [{"vary", "accept-encoding"}] == Enum.sort(want)
  end

  # ── helpers: MCP ────────────────────────────────────────────────────────

  defp mcp_opts(ctx, store \\ nil) do
    cfg = ops_opts(ctx, store).primary
    HTTP.init(primary: cfg, path: @path, receipts: @prefix, ops: @ops, mcp: @mcp)
  end

  # A `tools/call` with the arguments' JSON text as it is.
  defp mcp_body(tool, json) do
    ~s({"jsonrpc":"2.0","id":7,"method":"tools/call","params":) <>
      ~s({"name":"#{tool}","arguments":#{json},"_meta":#{@mcp_meta}}})
  end

  defp mcp_head(tool, o) do
    {extra, o} = Keyword.pop(o, :extra, [])

    mcp = [
      {"mcp-protocol-version", "2026-07-28"},
      {"mcp-method", "tools/call"},
      {"mcp-name", tool}
    ]

    head(Keyword.merge([path: @mcp, auth: @op_auth, extra: mcp ++ extra], o))
  end

  # One message through the production entry: its status and body, after one receive for
  # exactly the body.
  defp mcp!(o, opts, tool, body, auth \\ @op_auth) do
    sock = Transport.new([body])
    req = mcp_head(tool, cl: byte_size(body), auth: auth)
    {res, keys} = in_owner!(o, fn -> pipeline(sock, req, {HTTP, opts}) end)
    assert {:ok, _} = res
    assert keys == []
    log = Transport.log(sock)
    assert log.recvs == [{byte_size(body), 5_000}]
    ops_reply!(log.out)
  end

  # The one text item of a tool call's result: the CLI's JSON.
  defp tool!(o, opts, tool, json, auth \\ @op_auth) do
    assert {200, reply} = mcp!(o, opts, tool, mcp_body(tool, json), auth)
    assert %{"jsonrpc" => "2.0", "id" => 7, "result" => result} = JSON.decode!(reply)
    assert %{"content" => [%{"type" => "text", "text" => text}]} = result
    assert result["structuredContent"] == JSON.decode!(text)
    assert result["isError"] != result["structuredContent"]["ok"]
    text
  end

  # ── helpers: route operations ───────────────────────────────────────────

  # Plug options with both opt-in routes on, over `store` (default: the
  # setup's route store itself).
  defp ops_opts(ctx, store \\ nil, extra \\ []) do
    context = %{ops_context(ctx.routes) | store: store || {MemoryStore, ctx.routes}}
    {:ok, ingress} = Ingress.config(ingress_opts(ctx, [context: context] ++ extra))
    cfg = primary!(ctx, ingress: ingress)
    HTTP.init(primary: cfg, path: @path, receipts: @prefix, ops: @ops)
  end

  defp ops_context(routes),
    do: %Context{mode: :sandbox, store: {MemoryStore, routes}, revisions: Revision}

  # The setup's route store, with every call reported (`store_calls/0`).
  defp watched(ctx, script \\ %{}), do: {OpsStore, {MemoryStore, ctx.routes, self(), script}}

  defp store_calls do
    receive do
      {:store, call, tenant, route} -> [{call, tenant, route} | store_calls()]
    after
      0 -> []
    end
  end

  defp plan_b!(ctx) do
    p = principal!(@op_auth)
    Telelem.Ops.Route.plan(p, ops_context(ctx.routes), "chat", 1, "b")
  end

  defp apply_b(digest),
    do: ~s({"route_id":"chat","expected_rev":1,"preferred":"b","plan_digest":"#{digest}"})

  defp ops_head(verb, o), do: head(Keyword.merge([path: @ops <> "/" <> verb, auth: @op_auth], o))

  # One operation through the production entry in the response owner `o`:
  # returns its status and body. At most one receive, for exactly the body.
  defp post!(o, opts, verb, json, auth \\ @op_auth) do
    n = byte_size(json)
    sock = Transport.new([json])
    req = ops_head(verb, cl: n, auth: auth)
    {res, keys} = in_owner!(o, fn -> pipeline(sock, req, {HTTP, opts}) end)
    assert {:ok, _} = res
    assert keys == []
    log = Transport.log(sock)
    assert log.recvs == if(n == 0, do: [], else: [{n, 5_000}])
    ops_reply!(log.out)
  end

  # Status and body of an answer that carries the handler's JSON, after
  # checking its exact header set.
  defp ops_reply!(out) do
    {<<"HTTP/1.1 ", status::binary-size(3), " ", _::binary>>, headers, body} = split(out)

    assert headers -- [{"vary", "accept-encoding"}] == [
             {"cache-control", "no-store, no-transform"},
             {"connection", "close"},
             {"content-length", "#{byte_size(body)}"},
             {"content-type", "application/json"}
           ]

    refute out =~ "MARKER"
    {String.to_integer(status), body}
  end

  # ── helpers: pipeline ───────────────────────────────────────────────────

  defp pipeline(agent, head, plug) do
    span = %ThousandIsland.Telemetry{
      span_name: :connection,
      telemetry_span_context: make_ref(),
      start_time: System.monotonic_time(),
      start_metadata: %{},
      handler: Bandit.HTTP1.Handler,
      span_metadata: %{}
    }

    socket = %ThousandIsland.Socket{
      socket: agent,
      transport_module: Transport,
      read_timeout: 1_000,
      handshake_timeout: 1_000,
      silent_terminate_on_error: false,
      span: span,
      peername: {{127, 0, 0, 1}, 40_000}
    }

    transport = %Bandit.HTTP1.Socket{socket: socket, buffer: head, opts: %{http_1: []}}
    opts = %{http: [], http_1: [], http_2: [], websocket: []}
    Bandit.Pipeline.run(transport, plug, span, {false, {127, 0, 0, 1}}, opts)
  end

  defp plug(ctx, runner), do: {fn conn, o -> HTTP.serve(conn, o, runner) end, ctx.opts}

  # One request through the production entry (`{HTTP, opts}`, i.e. `call/2`)
  # in the response owner `o`, on a fresh transport with nothing to receive.
  # Asserts that it returned normally, left no slot and received no byte
  # after the head; returns the bytes handed to the transport.
  defp get!(o, opts, head, timeout \\ @t) do
    sock = Transport.new()
    {res, keys} = in_owner!(o, fn -> pipeline(sock, head, {HTTP, opts}) end, timeout)
    assert {:ok, _} = res
    assert keys == []
    log = Transport.log(sock)
    assert log.recvs == []
    log.out
  end

  defp get_head(path, o \\ []),
    do: head(Keyword.merge([method: "GET", path: path, cl: nil, auth: @read_auth], o))

  defp rpath(id), do: @prefix <> "/" <> id

  # A complete receipt (ingress, terminal :done) for `@tenant` in the
  # setup's store, written through the canonical producer as its owner.
  defp seed!(ctx, request_id) do
    record!(ctx.cfg.producer, request_id, [
      [],
      [kind: :terminal, attempt: 1, deployment_id: @seeded_dep, outcome: :done]
    ])
  end

  # Publishes one event per list of overrides (see `event/2`), in order,
  # through one writer owned by the calling process.
  defp record!(producer, request_id, overrides) do
    {:ok, w} = Writer.open(producer, @tenant, request_id)

    Enum.reduce(overrides, w, fn over, w ->
      assert {:ok, w} = Writer.record(w, event(request_id, over))
      w
    end)

    :ok
  end

  # An ingress event of `@tenant`, with any field replaced.
  defp event(request_id, over \\ []) do
    struct!(
      %Event{
        tenant_id: @tenant,
        request_id: request_id,
        route_rev: 1,
        attempt: 0,
        deployment_id: :none,
        at_ms: 0,
        kind: :ingress,
        outcome: :none,
        exposure: :none
      },
      over
    )
  end

  # The exact bytes of one event in a receipt read.
  defp wire(%Event{} = e) do
    dep = if e.deployment_id == :none, do: "null", else: ~s("#{e.deployment_id}")

    ~s({"route_rev":#{e.route_rev},"attempt":#{e.attempt},"deployment_id":#{dep},) <>
      ~s("at_ms":#{e.at_ms},"kind":"#{e.kind}","outcome":"#{e.outcome}",) <>
      ~s("exposure":"#{e.exposure}"})
  end

  # A process that answers exactly one `Store.lookup/3` call with `reply`
  # (or exits instead, for `:exit`), then idles. Not a store: used only in
  # hand-built options to classify replies the real store never gives.
  defp fake_store(reply) do
    pid =
      spawn(fn ->
        receive do
          {:"$gen_call", from, {:lookup, _, _}} ->
            if reply == :exit, do: exit(:boom), else: GenServer.reply(from, reply)
        end

        receive do: (:never -> :ok)
      end)

    on_exit(fn -> Process.exit(pid, :kill) end)
    pid
  end

  defp head(o) do
    method = Keyword.get(o, :method, "POST")
    path = Keyword.get(o, :path, @path)
    version = Keyword.get(o, :version, "HTTP/1.1")
    auth = Keyword.get(o, :auth, @auth)
    cl = Keyword.get(o, :cl)

    hs =
      [{"host", "localhost"}, {"content-type", "application/json"}] ++
        if(auth, do: [{"authorization", auth}], else: []) ++
        if(cl, do: [{"content-length", to_string(cl)}], else: []) ++
        Keyword.get(o, :extra, [])

    IO.iodata_to_binary([
      method,
      " ",
      path,
      " ",
      version,
      "\r\n",
      Enum.map(hs, fn {k, v} -> [k, ": ", v, "\r\n"] end),
      "\r\n"
    ])
  end

  defp hdrs(n, o \\ []) do
    auth = Keyword.get(o, :auth, @auth)

    [{"host", "h"}, {"content-length", to_string(n)}] ++
      if(auth, do: [{"authorization", auth}], else: [])
  end

  defp split(out) do
    [head, body] = :binary.split(out, "\r\n\r\n")
    [status | lines] = String.split(head, "\r\n")

    headers =
      for l <- lines, [k, v] = String.split(l, ": ", parts: 2), k != "date", do: {k, v}

    {status, Enum.sort(headers), body}
  end

  # `more`: headers beyond the code's own.
  defp assert_fixed!(out, code, route \\ :primary, more \\ []) do
    {status, body} = Map.fetch!(HTTP.responses(), code)
    {line, headers, got} = split(out)
    assert line =~ ~r/\AHTTP\/1\.[01] #{status} /
    assert got == body
    # Bandit adds content-length and vary (compression negotiation) to a
    # send_resp; nothing else is added and no request id is sent.
    want = HTTP.fixed_headers(code, route) ++ [{"content-length", "#{byte_size(body)}"} | more]
    assert headers -- [{"vary", "accept-encoding"}] == Enum.sort(want)
    refute Enum.any?(headers, fn {k, _} -> k =~ "request-id" or k == "x-telelem-rid" end)
  end

  # A failed request: the table's status and headers, one request id (returned) and
  # exactly the error object, its values written out here for the upstream's codes.
  defp assert_failed!(out, code, upstream \\ nil) do
    {status, _} = Map.fetch!(HTTP.responses(), code)
    {line, headers, body} = split(out)
    assert line =~ ~r/\AHTTP\/1\.1 #{status} /
    assert [rid] = for({"x-telelem-rid", v} <- headers, do: v)
    assert rid =~ ~r/\A[A-Za-z0-9_-]{1,64}\z/

    own = [{"x-telelem-rid", rid}, {"content-length", "#{byte_size(body)}"}]
    want = HTTP.fixed_headers(code) ++ own
    assert headers -- [{"vary", "accept-encoding"}] == Enum.sort(want)

    assert %{"error" => error} = decoded = JSON.decode!(body)
    assert map_size(decoded) == 1
    {message, error} = Map.pop!(error, "message")
    assert is_binary(message)
    common = %{"param" => nil, "code" => Atom.to_string(code)}

    case upstream do
      {:status, n} ->
        assert message =~ " #{n}."
        assert error == Map.merge(common, %{"type" => "upstream_error", "upstream_status" => n})

      _ ->
        assert error == Map.put(common, "type", "gateway_error")
    end

    rid
  end

  # The bytes sent for one scripted `:no_write` disposition.
  defp no_write!(ctx, why, ev) do
    runner = fn _cfg, _auth, {_, rd}, _w, _o ->
      {:ok, _} = rd.(4096, 1_000)
      {:no_write, why, ev, %{secret: "PRIVATE-MARKER"}}
    end

    sock = Transport.new([@body])
    assert {:ok, _} = pipeline(sock, head(cl: byte_size(@body)), plug(ctx, runner))
    assert slot_keys() == []
    out = Transport.log(sock).out
    refute out =~ "MARKER"
    out
  end

  defp undate(out) do
    out |> String.split("\r\n") |> Enum.reject(&String.starts_with?(&1, "date: ")) |> Enum.join()
  end

  defp chunk(b), do: Integer.to_string(byte_size(b), 16) <> "\r\n" <> b <> "\r\n"
  defp count(s, sub), do: length(:binary.matches(s, sub))

  defp slot_keys, do: Enum.filter(Process.get_keys(), &match?({HTTP, _}, &1))

  # A pipeline process whose runner starts a real Handoff (requester: that
  # process), reads the body once and runs the real `Requester.serve/3`.
  defp handoff_pipeline(ctx, sock) do
    d = now() + 5_000

    start_pipeline!(ctx.opts, sock, fn _cfg, _auth, {_, rd} ->
      {:ok, @body} = rd.(4096, 1_000)

      {:ok, h} =
        Handoff.start(
          requester: self(),
          attempts: [:primary],
          admission_authority: ctx.auth,
          terminal_deadline: d,
          terminal_ack: true
        )

      {h, @rid, d}
    end)
  end

  # The same, with the serving evidence path: real `Ingress.prepare/3`
  # (authentication, route, the body through this adapter's reader), a
  # real Handoff with the one-primary grant on the setup's real authority
  # (`@instance_units`, which it can admit; Primary's `@units` it denies)
  # and receipts in the setup's real Store, and a handle whose `request_id`
  # is exactly the prepared gateway id the receipts are keyed by.
  # It runs under the receipt-enabled plug options, the ones the GET reads
  # back through (the same `Primary.Config`, so the same pinned store).
  defp receipt_pipeline(ctx, sock) do
    start_pipeline!(ctx.ropts, sock, fn cfg, auth, rd ->
      {:ok, %Prepared{} = p} = Ingress.prepare(cfg.ingress, auth, rd)
      {:ok, meta} = Handoff.receipt_meta(p)

      {:ok, h} =
        Handoff.start(
          requester: self(),
          attempts: [:primary],
          admission_authority: cfg.authority,
          terminal_deadline: p.deadline_ms,
          terminal_ack: true,
          coordinator_grant: {:one_primary, @instance_units},
          receipts: [store: cfg.store, producer: cfg.producer, store_mode: :sandbox, meta: meta]
        )

      {h, p.gateway_id, p.deadline_ms}
    end)
  end

  # Runs the pinned pipeline in its own process. `start` runs there (after
  # the HTTP checks, as the requester) and returns the coordinator, the
  # request id and D; then the real `Requester.serve/3` runs with a handle
  # of exactly those. The attempt actor is the credit owner.
  defp start_pipeline!(opts, sock, start) do
    test = self()
    att = actor()
    {guard, witness} = {idle(), idle()}

    runner = fn cfg, auth, rd, writer, ropts ->
      {h, rid, d} = start.(cfg, auth, rd)

      handle = %Handle{
        request_id: rid,
        handoff: h,
        guard: guard,
        owner: att,
        witness: witness,
        ref: make_ref(),
        deadline_ms: d
      }

      send(test, {:handle, h, rid, d})
      Requester.serve(handle, writer, ropts)
    end

    plug = {fn conn, o -> HTTP.serve(conn, o, runner) end, opts}
    req = head(cl: byte_size(@body))

    pid =
      spawn(fn ->
        res = pipeline(sock, req, plug)
        send(test, {:pipeline, res, slot_keys()})
        receive do: (:never -> :ok)
      end)

    on_exit(fn -> Process.exit(pid, :kill) end)
    assert_receive {:handle, h, rid, d}, @t
    on_exit(fn -> Process.exit(h, :kill) end)
    %{h: h, att: att, d: d, rid: rid, sock: sock}
  end

  # A response-owner process: runs each function it is handed, in order,
  # reports its result and its leftover slot keys, and stays alive (the
  # coordinator monitors its requester) without reading any other message.
  defp owner! do
    test = self()

    loop = fn loop ->
      receive do: ({:go, f} -> send(test, {:owner_result, self(), f.(), slot_keys()}))
      loop.(loop)
    end

    pid = spawn(fn -> loop.(loop) end)

    on_exit(fn -> Process.exit(pid, :kill) end)
    pid
  end

  defp in_owner!(pid, f, timeout \\ @t) do
    send(pid, {:go, f})
    assert_receive {:owner_result, ^pid, res, keys}, timeout
    {res, keys}
  end

  # `deadline:` is required with a coordinator grant (it reserves on attach
  # and authorizes on begin_dispatch) and only bounds the waits without one.
  defp elect!(c) do
    h = c.h
    d = c.d
    assert {:ok, _} = att!(c, fn -> Handoff.attach(h, :primary, deadline: d) end)
    assert att!(c, fn -> Handoff.begin_dispatch(h, :primary, deadline: d) end) == :ok
    assert att!(c, fn -> Handoff.ready(h, :primary) end) == :release
  end

  defp finish(c, term) do
    h = c.h
    d = c.d
    send(c.att, {:call, fn -> Handoff.finish(h, term, @marker, deadline: d) end})
  end

  defp att!(c, f) do
    send(c.att, {:call, f, self()})
    assert_receive {:res, att, r} when att == c.att, @t
    r
  end

  defp actor do
    test = self()

    pid =
      spawn(fn ->
        Stream.repeatedly(fn ->
          receive do
            {:call, f, from} -> send(from, {:res, self(), f.()})
            {:call, f} -> f.()
            msg -> send(test, {:att, msg})
          end
        end)
        |> Stream.run()
      end)

    on_exit(fn -> Process.exit(pid, :kill) end)
    pid
  end

  defp idle do
    pid = spawn(fn -> receive do: (:never -> :ok) end)
    on_exit(fn -> Process.exit(pid, :kill) end)
    pid
  end

  # ── helpers: tracing ────────────────────────────────────────────────────

  defp trace!(pid, mfas) do
    # A module that is not loaded yet would match no function.
    for {m, _, _} <- mfas, do: Code.ensure_loaded!(m)
    session = :trace.session_create(:serve_http, self(), [])
    on_exit(fn -> :trace.session_destroy(session) end)
    for mfa <- mfas, do: 1 = :trace.function(session, mfa, true, [])
    1 = :trace.process(session, pid, true, [:call])
    session
  end

  defp calls(session, pid),
    do: for({m, f, args} <- traced(session, pid), do: {m, f, length(args)})

  # The traced calls so far, with their arguments, oldest first.
  defp traced(session, pid) do
    ref = :trace.delivered(session, pid)
    assert_receive {:trace_delivered, ^pid, ^ref}, @t
    drain_calls(pid, [])
  end

  defp drain_calls(pid, acc) do
    receive do
      {:trace, ^pid, :call, mfa} -> drain_calls(pid, [mfa | acc])
    after
      0 -> Enum.reverse(acc)
    end
  end

  # ── helpers: Primary setup (as in RequesterTest) ────────────────────────

  defp primary!(ctx, extra) do
    {:ok, cfg} = Primary.config(Keyword.merge(cfg_opts(ctx), extra))
    cfg
  end

  defp cfg_opts!(cfg), do: HTTP.init(primary: cfg, path: @path)

  defp cfg_opts(ctx) do
    {:ok, ingress} = Ingress.config(ingress_opts(ctx))

    [
      ingress: ingress,
      authority: ctx.auth,
      store: ctx.store,
      tree: ctx.root,
      units: @units,
      limits: Limits.new(),
      coordinator_ms: 5_000,
      grace_ms: 5_000,
      activation_ms: 5_000
    ]
  end

  defp ingress_opts(ctx, extra \\ []) do
    me = self()

    Keyword.merge(
      [
        authenticate: fn input ->
          send(me, {:authenticate, input})
          principal_for(input)
        end,
        context: %Context{mode: :sandbox, store: {MemoryStore, ctx.routes}, revisions: Revision},
        bindings: ctx.bindings,
        route_id: "chat",
        max_attempts: 1,
        deadline_ceiling_ms: 60_000,
        max_body_bytes: 4096,
        clock: {Telelem.Instance.SystemClock, nil}
      ],
      extra
    )
  end

  # `@auth` is the dispatch-only caller (no `:receipt_read`).
  defp principal_for(@auth), do: Principal.new(@tenant, "caller", :sandbox, [:dispatch])
  defp principal_for(@read_auth), do: Principal.new(@tenant, "reader", :sandbox, [:receipt_read])

  defp principal_for(@foreign_auth),
    do: Principal.new("other", "reader", :sandbox, [:receipt_read])

  defp principal_for(@serving_auth),
    do: Principal.new(@tenant, "reader", :serving, [:receipt_read])

  defp principal_for(@op_auth),
    do: Principal.new(@tenant, "operator", :sandbox, [:route_read, :route_write])

  defp principal_for(@op_read_auth), do: Principal.new(@tenant, "viewer", :sandbox, [:route_read])

  defp principal_for(@op_write_auth),
    do: Principal.new(@tenant, "writer", :sandbox, [:route_write])

  defp principal_for(@op_foreign_auth),
    do: Principal.new("other", "operator", :sandbox, [:route_read, :route_write])

  defp principal_for(@op_serving_auth),
    do: Principal.new(@tenant, "operator", :serving, [:route_read, :route_write])

  defp principal_for(_), do: :denied

  defp principal!(auth) do
    {:ok, p} = principal_for(auth)
    p
  end

  defp rev1 do
    Revision.new!(
      route_id: "chat",
      rev: 1,
      deployments: ["a", "b"],
      preferred: "a",
      fallback_on_refusal: false,
      deadline_ms: 30_000,
      max_attempts: 1
    )
  end

  defp bindings!(dir) do
    %{cert: der} = :public_key.pkix_test_root_cert(~c"telelem http test CA", [])
    pem = :public_key.pem_encode([{:Certificate, der, :not_encrypted}])
    fx = Path.join(dir, "fx")
    sb = Path.join(dir, "sbx")
    store_dir = Path.join(sb, "store")
    File.mkdir_p!(fx)
    File.mkdir_p!(store_dir)
    File.chmod!(store_dir, 0o700)

    doc = %{
      "version" => 2,
      "tenant_id" => @tenant,
      "mode" => "sandbox",
      "fixture_targets" => %{
        "a" => %{"host" => "127.0.0.1", "port" => 1, "ca_pem" => pem},
        "b" => %{"host" => "127.0.0.1", "port" => 2, "ca_pem" => pem}
      },
      "sandbox_store_root" => store_dir,
      "sandbox_signer_ref" => "sandbox:local-fixture"
    }

    {:ok, b} = Bootstrap.from_map(doc, fixture_root: fx, sandbox_root: sb)
    {:ok, p} = Principal.new(@tenant, "caller", :sandbox, [:dispatch])
    {:ok, %VerifiedTarget{} = t} = Telelem.Sandbox.resolve(p, b, "a")
    {b, t}
  end

  defp now, do: System.monotonic_time(:millisecond)
end
