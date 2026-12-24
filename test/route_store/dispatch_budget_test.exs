for f <- ~w(store_lock boot_check foreground),
    do: Code.require_file("../../scripts/route-store/#{f}.ex", __DIR__)

defmodule RouteStore.DispatchBudgetTest.Upstream do
  @moduledoc false
  # Counts each request, then answers it with the same complete valid stream.
  @behaviour Plug
  import Plug.Conn

  @impl true
  def init(opts), do: opts

  @impl true
  def call(conn, {arrivals, events}) do
    :counters.add(arrivals, 1, 1)
    {:ok, _body, conn} = read_body(conn)
    conn = conn |> put_resp_content_type("text/event-stream") |> send_chunked(200)

    Enum.reduce(events, conn, fn event, conn ->
      {:ok, conn} = chunk(conn, event)
      conn
    end)
  end
end

defmodule RouteStore.DispatchBudgetTest do
  @moduledoc """
  A dispatch budget of `RouteStore.Foreground.Composition`, spent in full by serial
  requests: complete streams, then clean refusals. The composition is the real one but
  for the instance's limits: 70 units and one slot in place of the shipped 1,000,000 and
  128. 70 is a few more than the 64 finished grants that the ledger keeps.

  Each request runs `Telelem.Serve.HTTP.call/2` in its own process on Plug's test
  adapter (no client socket, no listener). Its attempt is the real guarded
  `Telelem.Wire.Upstream`, which has no fake transport, so it dials a synthetic
  Bandit upstream over TLS on loopback in this VM.

  The next request is sent only after the authority has reported the last attempt's
  owner gone. The one slot is held until then, which can be after the response is
  complete, so a client that does not wait may be refused. Requests at the same time are in
  `request_limits_test.exs`.

    * Every request of the budget is a complete 200 under its own grant.
    * Each dispatched grant ends unresolved with its unit encumbered. Nothing is
      settled, spent or refunded. The ledger keeps the last 64 grants; the others are
      in its `folded` totals, with their units.
    * The receipts store keeps all 280 events (four per request; it has room for
      32,768): the first receipt is as complete as the last. No event was dropped.
    * Past the budget: the fixed 503, an unchanged ledger, no upstream request. The
      composition lost nothing, still answers a receipt read and stops `:ok`.

      scripts/mix test test/route_store/dispatch_budget_test.exs
  """
  use ExUnit.Case, async: false

  alias RouteStore.DispatchBudgetTest.Upstream
  alias RouteStore.Foreground.Composition, as: C
  alias Telelem.Admission.Authority
  alias Telelem.Instance
  alias Telelem.Ops.FileStore
  alias Telelem.Receipts.Store
  alias Telelem.Route.Revision
  alias Telelem.Sandbox.Bootstrap
  alias Telelem.Serve.HTTP

  @moduletag :tmp_dir
  @moduletag :capture_log
  @io 15_000
  @tenant "local"
  @route "chat"
  @token "synthetic-rehearsal-token-0001"
  @budget 70
  # Written out here rather than read from the composition or the store.
  @kept_grants 64
  @events_per_request 4
  @marker "data: [DONE]\n\n"
  @san {:Extension, {2, 5, 29, 17}, false, [dNSName: ~c"localhost", iPAddress: <<127, 0, 0, 1>>]}

  test "70 serial requests are served in one composition, each keeps its unit, and the next ones are refused cleanly",
       %{tmp_dir: dir} do
    arrivals = :counters.new(1, [])
    events = [sse(%{"content" => "synthetic"}, nil), sse(%{}, "stop"), @marker]
    stream = Enum.join(events)
    pki = pki()
    c = composition!(dir, serving_port!(pki, {arrivals, events}), pki.ca_pem)
    :ok = Instance.subscribe(c.http.primary.authority)
    authority = Instance.authority(c.http.primary.authority)

    served =
      for n <- 1..@budget do
        conn = chat(c.http)
        assert {n, conn.status, conn.resp_body} == {n, 200, stream}
        assert [id] = Plug.Conn.get_resp_header(conn, "x-telelem-rid")

        # The slot is free again; the unit is not.
        assert_receive {:telelem_admission, _, {:owner_down, _, [{gid, {:ok, _}}]}}, @io
        {id, gid}
      end

    {ids, gids} = Enum.unzip(served)
    assert length(Enum.uniq(ids)) == @budget
    assert :counters.get(arrivals, 1) == @budget

    snap = Authority.snapshot(authority)
    assert %{incarnation: 1, limits: %{slots: 1, units: @budget}} = snap
    assert %{active: 0, reserved_units: 0, spent_units: 0} = snap
    assert %{encumbered_units: @budget, available_units: 0} = snap
    assert length(Enum.uniq(gids)) == @budget
    assert Enum.sort(Map.keys(snap.grants)) == Enum.sort(Enum.take(gids, -@kept_grants))
    assert Enum.all?(Map.values(snap.grants), &match?(%{state: :unresolved, units: 1}, &1))
    folded = @budget - @kept_grants
    assert %{unresolved: ^folded, unresolved_units: ^folded} = snap.folded
    assert %{released: 0, settled: 0, settled_units: 0} = snap.folded

    retained = @budget * @events_per_request
    assert %{retained: ^retained, receipts: @budget, evicted: 0} = Store.stats(c.receipts)
    assert %{overflow: 0, rejected: 0, store_down: 0} = Store.stats(c.receipts)

    for id <- [hd(ids), List.last(ids)] do
      assert {200, json} = receipt(c.http, id)

      assert %{"completeness" => "complete", "observed_outcome" => "done", "events" => evs} =
               JSON.decode!(json)

      assert length(evs) == @events_per_request
    end

    for _ <- 1..2 do
      conn = chat(c.http)
      assert conn.status == 503
      assert %{"error" => %{"code" => "unavailable"}} = JSON.decode!(conn.resp_body)
      assert [id] = Plug.Conn.get_resp_header(conn, "x-telelem-rid")
      assert {200, json} = receipt(c.http, id)
      assert %{"observed_outcome" => "failed", "exposure" => "none"} = JSON.decode!(json)
      assert Authority.snapshot(authority) == snap
    end

    assert :counters.get(arrivals, 1) == @budget
    assert {200, _} = receipt(c.http, List.last(ids))
    refute C.lost?(c)
    assert C.stop(c) == :ok
  end

  # ── requests ────────────────────────────────────────────────────────────

  # In its own process, as a server runs it: what a request leaves queued goes with it.
  defp chat(http) do
    Task.async(fn ->
      Plug.Test.conn(:post, "/v1/chat/completions", "{}")
      |> Plug.Conn.put_req_header("authorization", "Bearer " <> @token)
      |> Plug.Conn.put_req_header("content-length", "2")
      |> HTTP.call(http)
    end)
    |> Task.await(@io)
  end

  defp receipt(http, id) do
    conn =
      Plug.Test.conn(:get, "/v1/receipts/" <> id)
      |> Plug.Conn.put_req_header("authorization", "Bearer " <> @token)
      |> HTTP.call(http)

    {conn.status, conn.resp_body}
  end

  # ── composition ─────────────────────────────────────────────────────────

  defp composition!(dir, port, ca_pem) do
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
        deadline_ms: 10_000,
        max_attempts: 2
      )

    :ok = FileStore.provision(store_dir, @tenant, rev)

    {:ok, store} =
      FileStore.start(
        name: :telelem_dispatch_budget_store,
        dir: store_dir,
        tenant_id: @tenant,
        route_id: @route
      )

    on_exit(fn -> if Process.alive?(store), do: FileStore.stop(store) end)

    doc = %{
      "version" => 2,
      "tenant_id" => @tenant,
      "mode" => "sandbox",
      # "b" is never dialed: "a" never refuses.
      "fixture_targets" => %{
        "a" => %{"host" => "127.0.0.1", "port" => port, "ca_pem" => ca_pem},
        "b" => %{"host" => "127.0.0.1", "port" => 1, "ca_pem" => ca_pem}
      },
      "sandbox_store_root" => store_dir,
      "sandbox_signer_ref" => "sandbox:local-fixture"
    }

    {:ok, bindings} = Bootstrap.from_map(doc, fixture_root: fx, sandbox_root: sb)

    spec = %{
      store: store,
      tenant: @tenant,
      route: @route,
      bindings: bindings,
      auth: {:bearer_sha256, :crypto.hash(:sha256, @token)}
    }

    %{instance: start} = starters = C.starters()
    small = &start.(Keyword.replace!(&1, :limits, %{slots: 1, units: @budget}))
    {:ok, c} = C.start(spec, %{starters | instance: small})
    c
  end

  # ── synthetic upstream ──────────────────────────────────────────────────

  defp serving_port!(%{server: server}, plug_opts) do
    bandit =
      start_supervised!(
        {Bandit,
         plug: {Upstream, plug_opts},
         scheme: :https,
         ip: {127, 0, 0, 1},
         port: 0,
         startup_log: false,
         http_options: [compress: false, log_exceptions_with_status_codes: []],
         thousand_island_options: [
           shutdown_timeout: 200,
           transport_options: [cert: server[:cert], key: server[:key], cacerts: server[:cacerts]]
         ]}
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

  defp sse(delta, finish) do
    choice = %{"index" => 0, "delta" => delta, "finish_reason" => finish}
    "data: " <> JSON.encode!(%{"choices" => [choice]}) <> "\n\n"
  end
end
