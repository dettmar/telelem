defmodule Telelem.WireUpstreamTest do
  # TEL-005 transport-logic tests for Telelem.Wire.Upstream over real loopback
  # TLS sockets: Mint (attempt) -> Bandit (an in-BEAM upstream scripted by the test).
  # The test process is the Handoff requester and grants credit by hand.
  #
  # These are NOT the M1 wire evidence (no independent fixture, no SDK): they pin
  # the reader's credit/arming, bounds, partial-frame and ownership rules offline.
  # The M1 evidence is test/telelem/wire_m1_test.exs via integration/m1/run.
  use ExUnit.Case, async: true

  alias Telelem.Handoff
  alias Telelem.Wire.{Limits, Upstream}

  @tag_h :telelem_handoff

  defmodule ScriptedUpstream do
    @moduledoc false
    import Plug.Conn

    def init(test_pid), do: test_pid

    def call(conn, test_pid) do
      {:ok, body, conn} = read_body(conn)
      send(test_pid, {:upstream_request, self(), body})

      receive do
        {:respond, :sse} ->
          conn
          |> put_resp_content_type("text/event-stream")
          |> send_chunked(200)
          |> serve(test_pid)

        {:respond, code} when is_integer(code) ->
          send_resp(conn, code, ~s({"error":{"message":"scripted"}}))
      end
    end

    defp serve(conn, test_pid) do
      receive do
        {:send, bin} ->
          case chunk(conn, bin) do
            {:ok, conn} ->
              send(test_pid, {:sent, byte_size(bin)})
              serve(conn, test_pid)

            {:error, reason} ->
              # The attempt already closed the connection: answer every later
              # step instead of crashing silently.
              send(test_pid, {:send_failed, reason})
              closed(conn, test_pid, reason)
          end

        :finish ->
          conn

        :abort ->
          # Bandit closes the socket without the chunked terminator.
          raise "scripted abort"
      end
    end

    defp closed(conn, test_pid, reason) do
      receive do
        {:send, _} ->
          send(test_pid, {:send_failed, reason})
          closed(conn, test_pid, reason)

        ctl when ctl in [:finish, :abort] ->
          conn
      end
    end
  end

  @san {:Extension, {2, 5, 29, 17}, false, [dNSName: ~c"localhost", iPAddress: <<127, 0, 0, 1>>]}

  setup do
    opts = [digest: :sha256, key: {:namedCurve, :secp256r1}]

    %{server_config: server, client_config: client} =
      :public_key.pkix_test_data(%{
        server_chain: %{root: opts, peer: [{:extensions, [@san]} | opts]},
        client_chain: %{root: opts, peer: opts}
      })

    bandit =
      start_supervised!(
        {Bandit,
         plug: {ScriptedUpstream, self()},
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
    sup = start_supervised!(DynamicSupervisor)
    %{port: port, cacerts: client[:cacerts], sup: sup, server: server}
  end

  @small [
    window: 1_024,
    max_event: 512,
    high_water: 2_048,
    hard_cap: 65_536,
    cleanup_timeout_ms: 300
  ]

  defp start(ctx, limits_kw \\ @small, lane_kw \\ [], handoff_kw \\ [], upstream_kw \\ []) do
    limits = Limits.new(limits_kw)

    {:ok, h} =
      DynamicSupervisor.start_child(
        ctx.sup,
        {Handoff,
         [requester: self(), attempts: [:primary], cleanup_timeout: limits.cleanup_timeout_ms] ++
           handoff_kw}
      )

    lane =
      Map.merge(
        %{name: "t", host: "127.0.0.1", port: ctx.port, cacerts: ctx.cacerts},
        Map.new(lane_kw)
      )

    {:ok, pid} =
      DynamicSupervisor.start_child(
        ctx.sup,
        {Upstream,
         [
           handoff: h,
           id: :primary,
           controller: self(),
           lane: lane,
           body: ~s({"stream":true}),
           limits: limits
         ] ++ upstream_kw}
      )

    %{h: h, pid: pid, limits: limits, mon: Process.monitor(pid)}
  end

  defp upstream! do
    assert_receive {:upstream_request, up, _body}, 5_000
    send(up, {:respond, :sse})
    up
  end

  @stop "data: " <>
          JSON.encode!(%{
            "choices" => [%{"index" => 0, "delta" => %{}, "finish_reason" => "stop"}]
          }) <>
          "\n\n"
  @done "data: [DONE]\n\n"

  defp finish_ev(reason),
    do:
      "data: " <>
        JSON.encode!(%{"choices" => [%{"index" => 0, "delta" => %{}, "finish_reason" => reason}]}) <>
        "\n\n"

  defp delta_ev(delta),
    do: "data: " <> JSON.encode!(%{"choices" => [%{"index" => 0, "delta" => delta}]}) <> "\n\n"

  defp event(i, pad \\ 300) do
    payload = %{
      "choices" => [
        %{"index" => 0, "delta" => %{"content" => "#{i}:" <> String.duplicate("x", pad)}}
      ]
    }

    "data: " <> JSON.encode!(payload) <> "\n\n"
  end

  defp push(up, bin) do
    send(up, {:send, bin})
    assert_receive {:sent, _}, 5_000
  end

  # For bytes sent after the attempt has already ended the stream (violation,
  # error event): it closes the connection at once, so the write may land or
  # fail. Either is a definite answer from the fixture.
  defp push_after_end(up, bin) do
    send(up, {:send, bin})
    assert_receive {k, _} when k in [:sent, :send_failed], 5_000
  end

  defp probe(pid) do
    ref = make_ref()
    send(pid, {:telelem_wire_probe, self(), ref})
    assert_receive {^ref, snap}, 2_000
    snap
  end

  # The events of one transfer: whole ones only, and [DONE] never with others. One
  # transfer may carry several; how many depends on what was waiting.
  defp events_in(transfer) do
    {events, [rest]} = transfer |> String.split("\n\n") |> Enum.split(-1)
    assert rest == "" and events != [], "not whole events: #{inspect(transfer)}"
    if String.contains?(transfer, "[DONE]"), do: assert(transfer == @done)
    Enum.map(events, &(&1 <> "\n\n"))
  end

  # Exactly these events come next, in this order, in however many transfers.
  defp assert_events(_h, []), do: :ok

  defp assert_events(h, events) do
    assert_receive {@tag_h, ^h, {:data, transfer}}, 2_000
    got = events_in(transfer)
    assert got == Enum.take(events, length(got))
    assert_events(h, Enum.drop(events, length(got)))
  end

  # Every transfer until the attempt has ended, as it was made.
  defp transfers(h, acc \\ []) do
    receive do
      {@tag_h, ^h, {:closed, _}} -> Enum.reverse(acc)
      {@tag_h, ^h, {:data, t}} -> transfers(h, [t | acc])
      {@tag_h, ^h, _} -> transfers(h, acc)
    after
      3_000 -> flunk("no close; got #{inspect(Enum.reverse(acc))}")
    end
  end

  defp data_bytes(h, acc) do
    receive do
      {@tag_h, ^h, {:data, c}} -> data_bytes(h, acc + byte_size(c))
    after
      100 -> acc
    end
  end

  # Waits until at least `least` bytes have arrived; returns how many.
  defp await_data(h, least, acc \\ 0)
  defp await_data(_h, least, acc) when acc >= least, do: acc

  defp await_data(h, least, acc) do
    assert_receive {@tag_h, ^h, {:data, c}}, 5_000
    await_data(h, least, acc + byte_size(c))
  end

  defp sockets_to(port) do
    for p <- Port.list(),
        Port.info(p, :name) == {:name, ~c"tcp_inet"},
        match?({:ok, {_, ^port}}, :inet.peername(p)),
        do: p
  end

  defp eventually(fun, ms \\ 2_000) do
    cond do
      fun.() -> true
      ms <= 0 -> false
      true -> Process.sleep(10) && eventually(fun, ms - 10)
    end
  end

  test "credit gates transfer, reader stops arming at high_water and stops reading", ctx do
    a = start(ctx)
    up = upstream!()
    for i <- 1..20, do: push(up, event(i))
    ev_size = byte_size(event(1))

    # No credit returned: the window fills, then the attempt's own buffer, and it pauses.
    got = await_data(a.h, a.limits.window - ev_size)

    assert eventually(fn ->
             s = probe(a.pid)
             s.paused and s.retained >= a.limits.high_water
           end)

    # From here on nothing more is read or transferred.
    s1 = probe(a.pid)
    Process.sleep(200)
    s2 = probe(a.pid)
    assert data_bytes(a.h, got) <= a.limits.window
    assert s1.paused and not s1.armed
    assert s1.retained >= a.limits.high_water and s1.retained <= a.limits.hard_cap
    assert s1.in_flight <= a.limits.window
    assert s2.stats.deliveries == s1.stats.deliveries

    # Return credit: everything flows, in order, and finishes only on [DONE] + end.
    send(a.pid, {:telelem_wire_credit, a.h, 1_000_000})
    push(up, @stop)
    push(up, @done)
    send(up, :finish)
    assert_receive {@tag_h, _, {:done, {:upstream_done, "stop"}}}, 5_000
    assert_receive {@tag_h, _, {:closed, report}}, 5_000
    assert report.attempts.primary.cleanup == :ack
    assert eventually(fn -> sockets_to(ctx.port) == [] end)
  end

  # The option itself, not a timing: without it Linux can hold the request until
  # the upstream acknowledges the last handshake message (about 40 ms).
  test "the ungated upstream socket is opened with nodelay", ctx do
    start(ctx)
    upstream!()
    assert [sock] = sockets_to(ctx.port)
    assert :inet.getopts(sock, [:nodelay]) == {:ok, [nodelay: true]}
  end

  test "reasoning is forwarded as it arrives, before any text, within the same bounds", ctx do
    for {field, value} <- [
          {"reasoning_content", &"#{&1}"},
          {"reasoning", &"#{&1}"},
          {"reasoning_details", &[%{"type" => "reasoning.text", "text" => &1}]}
        ] do
      a = start(ctx)
      h = a.h
      up = upstream!()
      ev = &delta_ev(%{field => value.("#{&1}:" <> String.duplicate("r", 300))})

      # The first one reaches the requester while the upstream has sent nothing else.
      first = ev.(1)
      push(up, first)
      assert_receive {@tag_h, ^h, {:data, ^first}}, 2_000, field

      # Without credit the reader stops at high_water, as it does for text.
      rest = for i <- 2..20, do: ev.(i)
      for e <- rest, do: push(up, e)
      assert eventually(fn -> probe(a.pid).paused end), field
      s = probe(a.pid)
      assert s.retained >= a.limits.high_water and s.retained <= a.limits.hard_cap
      assert s.in_flight <= a.limits.window

      # With credit: all of it, in order, still before any text.
      send(a.pid, {:telelem_wire_credit, h, 1_000_000})
      assert_events(h, rest)

      for e <- [event(1), @stop, @done], do: push(up, e)
      send(up, :finish)
      {msgs, _} = collect(h)
      assert {:done, {:upstream_done, "stop"}} in msgs
    end
  end

  # ── events in one write ──

  test "events that already wait go out in one transfer, and [DONE] in its own", ctx do
    a = start(ctx)
    up = upstream!()
    events = [event(1), ": c\n\n", event(2), @stop]
    # Room for all of them, so credit does not split them.
    send(a.pid, {:telelem_wire_credit, a.h, 1_000_000})
    push(up, Enum.join(events) <> @done)
    send(up, :finish)

    # The comment came before the response had started, so it is dropped.
    assert transfers(a.h) == [Enum.join(events -- [": c\n\n"]), @done]
    assert_receive {:telelem_wire, _, :primary, {:ended, :finished, stats}}, 2_000
    assert stats.events_forwarded == 4
  end

  test "an event with nothing behind it goes out at once, alone", ctx do
    a = start(ctx)
    h = a.h
    up = upstream!()
    send(a.pid, {:telelem_wire_credit, h, 1_000_000})

    # The upstream sends the next one only after this one has arrived.
    for i <- 1..5 do
      ev = event(i)
      push(up, ev)
      assert_receive {@tag_h, ^h, {:data, ^ev}}, 2_000
    end
  end

  test "one transfer holds the whole events that fit the credit, and no more", ctx do
    a = start(ctx)
    h = a.h
    up = upstream!()
    [e1, e2, e3, e4, e5] = events = for i <- 1..5, do: event(i)
    size = byte_size(e1)
    assert div(a.limits.window, size) == 2
    push(up, Enum.join(events))

    first = e1 <> e2
    assert_receive {@tag_h, ^h, {:data, ^first}}, 2_000
    s = probe(a.pid)
    assert s.credit == a.limits.window - 2 * size and s.pending == 3 * size
    refute_received {@tag_h, ^h, {:data, _}}

    # One byte short of two events: one goes out.
    send(a.pid, {:telelem_wire_credit, h, 2 * size - s.credit - 1})
    assert_receive {@tag_h, ^h, {:data, ^e3}}, 2_000
    assert probe(a.pid).credit == size - 1
    refute_received {@tag_h, ^h, {:data, _}}

    send(a.pid, {:telelem_wire_credit, h, size + 1})
    last = e4 <> e5
    assert_receive {@tag_h, ^h, {:data, ^last}}, 2_000
    assert %{credit: 0, pending: 0} = probe(a.pid)
  end

  # Taking an event can rebuild the whole queue; with a slow reader that would be
  # repeated for every delivery.
  test "without credit for the next event, nothing is taken off the queue", ctx do
    a = start(ctx, Keyword.merge(@small, high_water: 32_768))
    h = a.h
    pid = a.pid
    up = upstream!()
    events = for i <- 1..20, do: event(i)
    {sent, waiting} = Enum.split(events, 2)
    for e <- sent, do: push(up, e)
    assert_events(h, sent)
    assert probe(pid).credit < byte_size(hd(waiting))

    session = :trace.session_create(:wire_upstream_queue, self(), [])
    on_exit(fn -> :trace.session_destroy(session) end)
    for f <- [:in, :out, :drop], do: :trace.function(session, {:queue, f, :_}, true, [])
    1 = :trace.process(session, pid, true, [:call])

    size = waiting |> Enum.map(&byte_size/1) |> Enum.sum()
    for e <- waiting, do: push(up, e)
    assert eventually(fn -> probe(pid).pending == size end)
    ref = :trace.delivered(session, pid)
    assert_receive {:trace_delivered, ^pid, ^ref}, 2_000
    # Every event was queued, and the trace saw it.
    assert queue_calls(pid) == List.duplicate(:in, length(waiting))

    send(pid, {:telelem_wire_credit, h, 1_000_000})
    assert_events(h, waiting)
  end

  defp queue_calls(pid, acc \\ []) do
    receive do
      {:trace, ^pid, :call, {:queue, f, _}} -> queue_calls(pid, [f | acc])
    after
      0 -> Enum.reverse(acc)
    end
  end

  test "however much waits, a transfer stays within the write limit; a larger event goes alone",
       ctx do
    limit = Upstream.write_limit()

    a =
      start(ctx,
        window: 32_768,
        max_event: 32_768,
        high_water: 200_000,
        hard_cap: 400_000,
        cleanup_timeout_ms: 300
      )

    up = upstream!()
    # The first one uses up the credit; everything else then waits.
    first = event(0, 32_768 - byte_size(event(0, 0)))
    assert byte_size(first) == a.limits.window
    big = event(100, limit)
    small = for i <- 1..120, do: event(i)
    events = [first] ++ small ++ [big] ++ small ++ [@stop]
    for e <- Enum.chunk_every(events, 20), do: push(up, Enum.join(e))
    waiting = events |> tl() |> Enum.map(&byte_size/1) |> Enum.sum()
    assert waiting > 4 * limit
    assert eventually(fn -> probe(a.pid).pending == waiting end)

    send(a.pid, {:telelem_wire_credit, a.h, 1_000_000})
    push(up, @done)
    send(up, :finish)
    [^first | rest] = all = transfers(a.h)
    assert Enum.flat_map(all, &events_in/1) == events ++ [@done]
    assert big in rest

    for t <- rest -- [big], do: assert(byte_size(t) <= limit)

    # And each as full as that allows: the next event would not have fitted.
    for [t, next] <- Enum.chunk_every(rest -- [@done], 2, 1, :discard),
        do: assert(byte_size(t) + byte_size(hd(events_in(next))) > limit)
  end

  test "cancel while paused for credit closes the TLS socket within the cleanup timeout", ctx do
    a = start(ctx)
    up = upstream!()
    for i <- 1..20, do: push(up, event(i))
    Process.sleep(100)
    assert probe(a.pid).paused
    assert [_] = sockets_to(ctx.port)

    t0 = System.monotonic_time(:millisecond)
    :ok = Handoff.cancel(a.h, :test_cancel)
    assert_receive {@tag_h, _, {:incomplete, :test_cancel}}, 1_000
    assert_receive {@tag_h, _, {:closed, report}}, 1_000
    assert report.attempts.primary.cleanup == :ack
    assert System.monotonic_time(:millisecond) - t0 < a.limits.cleanup_timeout_ms
    assert_receive {:DOWN, _, :process, _, :normal}, 1_000
    assert eventually(fn -> sockets_to(ctx.port) == [] end)
  end

  test "killing the attempt (owner) closes its TLS socket; the coordinator records the death",
       ctx do
    a = start(ctx)
    up = upstream!()
    push(up, event(1))
    assert_receive {@tag_h, _, {:data, _}}, 2_000
    assert [_] = sockets_to(ctx.port)

    Process.exit(a.pid, :kill)
    assert_receive {@tag_h, _, {:incomplete, {:winner_down, :killed}}}, 1_000
    assert_receive {@tag_h, _, {:closed, report}}, 1_000
    assert report.attempts.primary == %{cleanup: {:down, :killed}, charge: :possible, ready: true}
    assert eventually(fn -> sockets_to(ctx.port) == [] end)
  end

  test "a clean HTTP end without [DONE] after commit is incomplete, never done", ctx do
    _a = start(ctx)
    up = upstream!()
    push(up, event(1))
    send(up, :finish)
    assert_receive {@tag_h, _, {:data, _}}, 2_000
    assert_receive {@tag_h, _, {:incomplete, :winner_closed}}, 2_000
    refute_received {@tag_h, _, {:done, _}}
  end

  test "an abrupt close mid-event forwards complete events only and discards the partial frame",
       ctx do
    a = start(ctx)
    up = upstream!()
    full = event(1)
    push(up, full)
    push(up, "data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"tru")
    Process.sleep(50)
    send(up, :abort)

    assert_receive {@tag_h, _, {:data, ^full}}, 2_000
    assert_receive {@tag_h, _, {:incomplete, :winner_closed}}, 2_000
    refute_received {@tag_h, _, {:data, _}}

    assert_receive {:telelem_wire, _, :primary,
                    {:ended, {:upstream_broken, _, %{done_held: false}}, stats}},
                   2_000

    assert stats.partial_discarded > 0
    assert_receive {:DOWN, ref, :process, _, :normal} when ref == a.mon, 1_000
  end

  test "an event larger than max_event aborts (declared overflow action), before commit", ctx do
    _a = start(ctx)
    up = upstream!()
    push(up, event(1, 2_000))
    assert_receive {:telelem_wire, _, :primary, {:ended, {:overflow, {:max_event, _}}, _}}, 2_000
    assert_receive {@tag_h, _, {:failed, _}}, 2_000
    refute_received {@tag_h, _, {:data, _}}
  end

  test "a non-200 upstream status fails before commit; nothing is forwarded", ctx do
    _a = start(ctx)
    assert_receive {:upstream_request, up, _}, 5_000
    send(up, {:respond, 503})

    assert_receive {:telelem_wire, _, :primary,
                    {:ended, {:upstream_status, 503, _}, %{claim: :possible}}},
                   2_000

    assert_receive {@tag_h, _, {:failed, _}}, 2_000
    refute_received {@tag_h, _, {:data, _}}
  end

  @tag :capture_log
  test "an untrusted upstream certificate is an ambiguous connect failure, not a refusal", ctx do
    %{client_config: other} =
      :public_key.pkix_test_data(%{
        server_chain: %{
          root: [key: {:namedCurve, :secp256r1}],
          peer: [key: {:namedCurve, :secp256r1}]
        },
        client_chain: %{
          root: [key: {:namedCurve, :secp256r1}],
          peer: [key: {:namedCurve, :secp256r1}]
        }
      })

    _a = start(ctx, @small, cacerts: other[:cacerts])

    assert_receive {:telelem_wire, _, :primary,
                    {:connect_failed, :ambiguous, {:tls_alert, {:unknown_ca, _}}}},
                   5_000

    refute_received {:upstream_request, _, _}
  end

  test "a refused port is classified :refused with charge :none", ctx do
    {:ok, l} = :gen_tcp.listen(0, ip: {127, 0, 0, 1})
    {:ok, port} = :inet.port(l)
    :ok = :gen_tcp.close(l)

    _a = start(ctx, @small, port: port)
    assert_receive {:telelem_wire, _, :primary, {:connect_failed, :refused, :econnrefused}}, 5_000
    assert_receive {@tag_h, _, {:failed, :no_winner}}, 2_000
    assert_receive {@tag_h, _, {:closed, report}}, 2_000
    assert report.attempts.primary.charge == :none
  end

  # ── terminal grammar (offline; the M1 file repeats these through the real SDK) ──

  # Collects everything the requester receives until {:closed, _}, with one
  # {:data, event} for each event of a transfer.
  defp collect(h, acc \\ []) do
    receive do
      {@tag_h, ^h, {:closed, report}} ->
        {Enum.reverse(acc), report}

      {@tag_h, ^h, {:data, t}} ->
        collect(h, Enum.reverse(for(e <- events_in(t), do: {:data, e}), acc))

      {@tag_h, ^h, msg} ->
        collect(h, [msg | acc])
    after
      3_000 -> flunk("no close; got #{inspect(Enum.reverse(acc))}")
    end
  end

  defp run_script(ctx, steps) do
    a = start(ctx)
    up = upstream!()
    send(a.pid, {:telelem_wire_credit, a.h, 1_000_000})

    for step <- steps do
      case step do
        {:sleep, ms} -> Process.sleep(ms)
        bin when is_binary(bin) -> push(up, bin)
        {:after_end, bin} -> push_after_end(up, bin)
        ctl when ctl in [:finish, :abort] -> send(up, ctl)
      end
    end

    {msgs, report} = collect(a.h)
    assert_receive {:telelem_wire, _, :primary, {:ended, reason, stats}}, 2_000
    data = for {:data, d} <- msgs, do: d
    outcome = Enum.find(msgs, &match?({k, _} when k in [:done, :incomplete, :failed], &1))
    %{data: data, outcome: outcome, reason: reason, stats: stats, report: report}
  end

  test "[DONE] is held until the body completes: [DONE] then abort forwards no [DONE]", ctx do
    r = run_script(ctx, [event(1), @stop, @done, {:sleep, 30}, :abort])
    assert {:incomplete, _} = r.outcome
    assert {:upstream_broken, _, %{done_held: true}} = r.reason
    assert List.last(r.data) == @stop
    refute @done in r.data
  end

  test "only exact [DONE] after a supported finish_reason, with a complete body, is done", ctx do
    r = run_script(ctx, [event(1), @stop, @done, :finish])
    assert r.outcome == {:done, {:upstream_done, "stop"}}
    assert List.last(r.data) == @done

    for reason <- ["tool_calls", "length", "content_filter", "function_call"] do
      r = run_script(ctx, [event(1), finish_ev(reason), @done, :finish])
      assert r.outcome == {:done, {:upstream_done, reason}}
      assert r.data == [event(1), finish_ev(reason), @done]
    end
  end

  test "`length` without [DONE], or with a body that never completes, is not done", ctx do
    length = finish_ev("length")

    r = run_script(ctx, [event(1), length, :finish])
    assert {:incomplete, _} = r.outcome
    assert r.reason == :upstream_ended_without_done
    assert r.data == [event(1), length]

    for {steps, held} <- [{[], false}, {[@done], true}] do
      r = run_script(ctx, [event(1), length] ++ steps ++ [{:sleep, 30}, :abort])
      assert {:incomplete, _} = r.outcome
      assert {:upstream_broken, _, %{done_held: ^held}} = r.reason
      assert r.data == [event(1), length]
    end
  end

  test "non-exact sentinels, unsupported finish reasons and missing finish never become done",
       ctx do
    for {steps, reason} <- [
          {[event(1), @stop, "data: [DONE] \n\n", :finish],
           {:protocol_violation, {:bad_sentinel, 15}}},
          {[event(1), @stop, "data:[DONE]x\n\n", :finish],
           {:protocol_violation, {:bad_sentinel, 14}}},
          {[event(1), finish_ev("max_tokens"), @done, :finish],
           {:unsupported_finish_reason, "max_tokens"}},
          # One supported reason does not cover for another that is not.
          {[event(1), finish_ev("other"), finish_ev("length"), @done, :finish],
           {:unsupported_finish_reason, "other"}},
          {[event(1), finish_ev("length"), finish_ev("other"), @done, :finish],
           {:unsupported_finish_reason, "other"}},
          {[event(1), @done, :finish], {:done_without_finish_reason, :no_finish}},
          {[event(1), @stop, @done, event(2), :finish],
           {:protocol_violation, {:event_after_done, :semantic}}},
          {[
             event(1),
             "event: x\ndata: {}\n\n",
             {:after_end, @stop},
             {:after_end, @done},
             :finish
           ], {:protocol_violation, {:unsupported, 19}}},
          # In one write with the event before it, which the client still gets.
          {[event(1) <> ~s(data: {"choices":[{"delta":1}]}\n\n), {:after_end, @done}, :finish],
           {:protocol_violation, {:unsupported, 33}}},
          # A comment next to data is refused. Skipped, this one would join two events
          # of broken JSON into a valid `stop`.
          {[
             event(1),
             "data: {\n\r\n: c\ndata: " <> String.replace_prefix(@stop, "data: {", ""),
             {:after_end, @done},
             :finish
           ], {:protocol_violation, {:unsupported, byte_size(@stop) + 13}}}
        ] do
      r = run_script(ctx, steps)
      assert {:incomplete, _} = r.outcome, inspect(steps)
      assert r.reason == reason
      assert hd(r.data) == event(1)
      refute Enum.any?(r.data, &String.starts_with?(&1, "data: [DONE]")), inspect(steps)
      refute Enum.any?(r.data, &String.starts_with?(&1, "data:[DONE]"))
    end
  end

  test "after [DONE] only blank lines and whole comment lines may be left when the body ends",
       ctx do
    late = "data: " <> JSON.encode!(%{"error" => %{"message" => "late"}})

    # Bytes that never became an event here. A client may well read one in them.
    refused =
      for(end_ <- ["\n\r\n", "\n\r", "\r\n\r", "\n", "\r\n", "\r", ""], do: late <> end_) ++
        [
          String.trim(event(2)) <> "\n\r\n",
          "data: [DONE]\n",
          ": c\n" <> late <> "\n",
          late <> "\n: c\n",
          ": c\n\r\n" <> late <> "\n\r\n",
          "event: x\n",
          "id: 1\n",
          "d",
          " \n",
          ": c",
          ": c\n: d",
          "\uFEFF",
          <<0>>,
          <<255, 10>>
        ]

    allowed =
      ["", "\n", "\r\n", "\r", ":\n", ": c\n", ": c\r\n", ": c\r"] ++
        ["\n: c\n", ": c\n: d\r", ": c\n\r\n: d\n", <<": ", 255, 10>>]

    seen =
      for tail <- refused ++ allowed do
        # One write, so that nothing is left to send when the attempt ends.
        r = run_script(ctx, [event(1), @stop, @done <> tail, :finish])
        {tail, elem(r.outcome, 0), r.reason, r.data}
      end

    left = &{:protocol_violation, {:unparsed_after_done, byte_size(&1)}}

    assert seen ==
             for(t <- refused, do: {t, :incomplete, left.(t), [event(1), @stop]}) ++
               for(t <- allowed, do: {t, :done, :finished, [event(1), @stop, @done]})
  end

  test "after reasoning, an error or a cut ends as after text: incomplete, not failed", ctx do
    think = delta_ev(%{"reasoning_content" => "hm"})
    err = "data: " <> JSON.encode!(%{"error" => %{"message" => "boom"}}) <> "\n\n"

    r = run_script(ctx, [think, err, {:after_end, @done}, :finish])
    assert {:incomplete, _} = r.outcome
    assert r.reason == {:upstream_error_event, "boom"}
    assert r.data == [think, err]

    r = run_script(ctx, [think, {:sleep, 30}, :abort])
    assert {:incomplete, _} = r.outcome
    assert r.data == [think]

    r = run_script(ctx, [think, @done, :finish])
    assert {:incomplete, _} = r.outcome
    assert r.reason == {:done_without_finish_reason, :no_finish}
    assert r.data == [think]
  end

  test "an error event ends the stream: forwarded after content (incomplete), failed before content",
       ctx do
    err = "data: " <> JSON.encode!(%{"error" => %{"message" => "boom"}}) <> "\n\n"

    r = run_script(ctx, [event(1), err, {:after_end, @done}, :finish])
    assert {:incomplete, _} = r.outcome
    assert r.reason == {:upstream_error_event, "boom"}
    assert List.last(r.data) == err

    r = run_script(ctx, [err, {:after_end, @done}, :finish])
    assert {:failed, _} = r.outcome
    assert r.reason == {:upstream_error_event, "boom"}
    assert r.data == []
  end

  # ── terminal authorization through the pinned admission authority (M2a) ──
  #
  # A real Telelem.Admission.Authority grants the terminal. Orders are forced
  # by suspending the authority while the attempt's grant request is queued;
  # the only wait is a bounded spin on message_queue_len.

  defp wait_q(p, n, until \\ System.monotonic_time(:millisecond) + 5_000) do
    cond do
      elem(Process.info(p, :message_queue_len), 1) >= n ->
        :ok

      System.monotonic_time(:millisecond) > until ->
        flunk("queue of #{inspect(p)} never reached #{n}")

      true ->
        wait_q(p, n, until)
    end
  end

  defp kill!(p) do
    m = Process.monitor(p)
    Process.exit(p, :kill)
    assert_receive {:DOWN, ^m, _, _, _}, 1_000
  end

  defp authority!(tmp_dir) do
    sup =
      start_supervised!(
        {Telelem.Instance,
         id: :wire_upstream_authority,
         limits: %{slots: 4, units: 20},
         spool_dir: Path.join(tmp_dir, "spool"),
         transport: {Telelem.Test.Admission.TcpTransport, %{port: 1, label: "unused"}},
         reserve_ttl: nil}
      )

    Telelem.Instance.authority(Telelem.Instance.handle(sup))
  end

  # Released, everything before [DONE] transferred; returns the live pieces.
  defp streaming_to_done(ctx, handoff_kw, upstream_kw \\ []) do
    auth = authority!(ctx.tmp_dir)

    a =
      start(
        ctx,
        @small,
        [],
        Keyword.merge(
          [
            admission_authority: auth,
            terminal_deadline: System.monotonic_time(:millisecond) + 10_000
          ],
          handoff_kw
        ),
        upstream_kw
      )

    up = upstream!()
    send(a.pid, {:telelem_wire_credit, a.h, 1_000_000})
    ev = event(1)
    push(up, ev)
    push(up, @stop)
    h = a.h
    assert_receive {@tag_h, ^h, {:elected, :primary}}, 2_000
    assert_events(h, [ev, @stop])
    Map.merge(a, %{auth: auth, up: up})
  end

  @tag :tmp_dir
  test "authority dies with the attempt's grant request unanswered: no [DONE] reaches the requester, incomplete",
       ctx do
    a = streaming_to_done(ctx, [])
    :sys.suspend(a.auth)
    push(a.up, @done)
    send(a.up, :finish)
    # The attempt's terminal request is now queued at the suspended authority...
    wait_q(a.auth, 1)
    # ...and the authority dies without answering it.
    kill!(a.auth)

    {msgs, report} = collect(a.h)

    refute {:data, @done} in msgs,
           "marker delivered although the authority died first: #{inspect(msgs)}"

    assert {:incomplete, {:authority_down, :killed}} in msgs
    refute Enum.any?(msgs, &match?({:done, _}, &1))
    assert report.authority == :lost and report.committed and report.authorization == :admission
    assert_receive {:telelem_wire, _, :primary, {:ended, {:finish_refused, :cancelled}, _}}, 2_000
  end

  @tag :tmp_dir
  test "admission default mode: the granted [DONE] and done are adjacent", ctx do
    a = streaming_to_done(ctx, [])
    push(a.up, @done)
    send(a.up, :finish)
    {msgs, report} = collect(a.h)
    assert Enum.take(msgs, -2) == [{:data, @done}, {:done, {:upstream_done, "stop"}}]
    assert report.authorization == :admission and report.authority == :up
  end

  @tag :tmp_dir
  test "authority killed before the body completes: winner cancelled, [DONE] never forwarded",
       ctx do
    a = streaming_to_done(ctx, [])
    kill!(a.auth)
    {msgs, report} = collect(a.h)
    assert msgs == [{:incomplete, {:authority_down, :killed}}]
    assert report.authority == :lost

    assert_receive {:telelem_wire, _, :primary,
                    {:ended, {:cancelled, {:authority_down, :killed}}, _}},
                   2_000
  end

  @tag :tmp_dir
  test "terminal_ack: [DONE] handed over as {:terminal, _, deadline}; done only after the confirmed write, even if the authority dies first",
       ctx do
    a = streaming_to_done(ctx, terminal_ack: true)
    h = a.h
    push(a.up, @done)
    send(a.up, :finish)
    assert_receive {@tag_h, ^h, {:terminal, @done, d}} when is_integer(d), 2_000
    assert_receive {:telelem_wire, _, :primary, {:ended, :finished, stats}}, 2_000
    assert stats.events_forwarded == 3
    # Upstream complete and the attempt closed; still no outcome.
    assert Handoff.status(h).outcome == nil
    kill!(a.auth)
    assert Handoff.status(h).authority == :lost
    refute_received {@tag_h, ^h, {_, _}}
    assert :ok = Handoff.terminal_written(h, :ok)
    {msgs, report} = collect(h)
    assert msgs == [{:done, {:upstream_done, "stop"}}]
    assert report.terminal == %{upstream: :complete, downstream: :written}
  end

  @tag :tmp_dir
  test "terminal_ack: a failed downstream write of [DONE] is incomplete, never done", ctx do
    a = streaming_to_done(ctx, terminal_ack: true)
    h = a.h
    push(a.up, @done)
    send(a.up, :finish)
    assert_receive {@tag_h, ^h, {:terminal, @done, _}}, 2_000
    assert :ok = Handoff.terminal_written(h, {:error, :closed})
    {msgs, report} = collect(h)
    assert msgs == [{:incomplete, {:downstream_write, :closed}}]
    assert report.terminal.downstream == {:error, :closed}
  end

  # ── timed terminal authorization: the attempt supplies the shared deadline ──
  #
  # The exact arguments of the attempt's Handoff.finish call are captured with
  # an isolated call-trace session on the attempt process (OTP 27+ `:trace`),
  # so the deadline it passes is asserted by value, not inferred from timing.
  # The coordinator is then wedged (:sys.suspend) with the finish call queued,
  # and the effect is observed end to end: when the attempt gives up.

  @grace 1_000

  defp trace_finish_calls(pid) do
    session = :trace.session_create(:wire_upstream_finish, self(), [])
    on_exit(fn -> :trace.session_destroy(session) end)
    # :local also catches finish/3 -> finish/4 inside Handoff.
    :trace.function(session, {Handoff, :finish, :_}, true, [:local])
    1 = :trace.process(session, pid, true, [:call])
    session
  end

  # Releases [DONE] with the coordinator wedged; returns once the attempt's
  # finish call is queued at the coordinator, with that call's arguments.
  defp finish_into_wedged_coordinator(a) do
    pid = a.pid
    h = a.h
    trace_finish_calls(pid)
    :sys.suspend(h)
    push(a.up, @done)
    send(a.up, :finish)
    assert_receive {:trace, ^pid, :call, {Handoff, :finish, args}}, 2_000
    wait_q(h, 1)
    args
  end

  @tag :tmp_dir
  test "timed attempt passes the coordinator's exact terminal_deadline to finish/4 and is fenced at deadline + grace, not the 5s call timeout",
       ctx do
    d = System.monotonic_time(:millisecond) + 2_000
    a = streaming_to_done(ctx, [terminal_deadline: d], terminal_deadline: d)
    h = a.h
    hm = Process.monitor(h)

    args = finish_into_wedged_coordinator(a)
    assert args == [h, {:upstream_done, "stop"}, @done, [deadline: d]]
    # finish/4 is entered directly: no legacy finish/3 frame.
    pid = a.pid
    refute_received {:trace, ^pid, :call, {Handoff, :finish, [_, _, _]}}
    called = System.monotonic_time(:millisecond)
    assert called < d, "finish reached the coordinator only after d; test proves nothing"

    assert_receive {:telelem_wire, _, :primary, {:ended, :finish_unconfirmed, stats}}, 4_000
    t = System.monotonic_time(:millisecond)
    assert t >= d + @grace
    # Legacy would wait the 5s call timeout from `called` (>= d + 3_000 here).
    assert t < d + @grace + 500, "fenced #{t - d}ms after d"
    assert stats.cleaned_ack == {:error, :handoff_down}
    assert_receive {:DOWN, ^hm, :process, ^h, :killed}, 1_000
    refute_received {@tag_h, ^h, {:data, @done}}
    refute_received {@tag_h, ^h, {:terminal, _, _}}
    refute_received {@tag_h, ^h, {:done, _}}
  end

  @tag :tmp_dir
  test "control: without :terminal_deadline the attempt calls legacy finish/3 and keeps waiting past deadline + grace",
       ctx do
    d = System.monotonic_time(:millisecond) + 1_500
    a = streaming_to_done(ctx, terminal_deadline: d)
    h = a.h

    args = finish_into_wedged_coordinator(a)
    assert args == [h, {:upstream_done, "stop"}, @done]
    pid = a.pid
    assert_receive {:trace, ^pid, :call, {Handoff, :finish, [^h, _, _, []]}}, 1_000
    assert System.monotonic_time(:millisecond) < d

    # Well past deadline + grace the legacy attempt is still waiting...
    refute_receive {:telelem_wire, _, :primary, {:ended, _, _}},
                   max(d + @grace + 300 - System.monotonic_time(:millisecond), 0)

    # ...so the coordinator's reply still reaches it: refused at the deadline.
    :sys.resume(h)

    assert_receive {:telelem_wire, _, :primary, {:ended, {:finish_refused, :cancelled}, _}},
                   2_000

    refute_received {@tag_h, ^h, {:data, @done}}
  end

  test "a non-integer :terminal_deadline is rejected before the attempt is spawned" do
    assert_raise ArgumentError, ~r/terminal_deadline/, fn ->
      Upstream.start_link(handoff: self(), terminal_deadline: :soon)
    end
  end

  # ── supported framing only: raw loopback TLS upstream (no Bandit) ──
  #
  # A hand-written HTTP/1.1 server on 127.0.0.1 sends exactly the bytes below.
  # Mint reports {:done, ref} for a close-delimited body (shown directly by the
  # first test), so :done alone must not count as completion.

  defp chunked(events),
    do:
      Enum.map_join(events, &(Integer.to_string(byte_size(&1), 16) <> "\r\n" <> &1 <> "\r\n")) <>
        "0\r\n\r\n"

  defp sse_events, do: [event(1), @stop, @done]

  @sse_head "content-type: text/event-stream\r\n"

  defp raw_response(:close_delimited),
    do: "HTTP/1.1 200 OK\r\n" <> @sse_head <> "\r\n" <> Enum.join(sse_events())

  defp raw_response(:content_length) do
    body = Enum.join(sse_events())
    "HTTP/1.1 200 OK\r\n" <> @sse_head <> "content-length: #{byte_size(body)}\r\n\r\n" <> body
  end

  defp raw_response(:http10_chunked),
    do:
      "HTTP/1.0 200 OK\r\n" <>
        @sse_head <> "transfer-encoding: chunked\r\n\r\n" <> chunked(sse_events())

  defp raw_response(:gzip_chunked),
    do:
      "HTTP/1.1 200 OK\r\n" <>
        @sse_head <> "transfer-encoding: gzip, chunked\r\n\r\n" <> chunked(sse_events())

  defp raw_response(:chunked),
    do:
      "HTTP/1.1 200 OK\r\n" <>
        @sse_head <> "transfer-encoding: chunked\r\n\r\n" <> chunked(sse_events())

  # One-shot TLS server: reads the request, writes `parts` (pausing between
  # them, so the status line can straddle deliveries) and closes cleanly.
  defp raw_server(ctx, parts) do
    {:ok, l} =
      :ssl.listen(0,
        ip: {127, 0, 0, 1},
        cert: ctx.server[:cert],
        key: ctx.server[:key],
        cacerts: ctx.server[:cacerts],
        active: false,
        mode: :binary,
        reuseaddr: true
      )

    {:ok, {_, port}} = :ssl.sockname(l)
    test = self()

    pid =
      spawn(fn ->
        {:ok, t} = :ssl.transport_accept(l, 5_000)
        {:ok, s} = :ssl.handshake(t, 5_000)
        send(test, {:raw_request, recv_request(s, "")})

        for {p, i} <- Enum.with_index(parts) do
          if i > 0, do: Process.sleep(if(length(parts) > 2, do: 5, else: 30))
          _ = :ssl.send(s, p)
        end

        send(test, :raw_sent)
        _ = :ssl.close(s)
        :ssl.close(l)
      end)

    on_exit(fn -> Process.exit(pid, :kill) end)
    port
  end

  defp recv_request(s, acc) do
    if String.ends_with?(acc, ~s({"stream":true})) do
      acc
    else
      {:ok, d} = :ssl.recv(s, 0, 5_000)
      recv_request(s, acc <> d)
    end
  end

  defp run_raw(ctx, parts) do
    a = start(ctx, @small, port: raw_server(ctx, parts))
    send(a.pid, {:telelem_wire_credit, a.h, 1_000_000})
    assert_receive {:raw_request, "POST /v1/chat/completions HTTP/1.1\r\n" <> _}, 5_000
    {msgs, report} = collect(a.h)
    assert_receive {:telelem_wire, _, :primary, {:ended, reason, _}}, 2_000
    %{msgs: msgs, report: report, reason: reason}
  end

  test "control: Mint itself reports {:done, ref} for a close-delimited SSE body", ctx do
    port = raw_server(ctx, [raw_response(:close_delimited)])

    {:ok, conn} =
      Mint.HTTP.connect(:https, "127.0.0.1", port,
        protocols: [:http1],
        transport_opts: [cacerts: ctx.cacerts]
      )

    {:ok, conn, ref} =
      Mint.HTTP.request(conn, "POST", "/v1/chat/completions", [], ~s({"stream":true}))

    assert_receive :raw_sent, 5_000
    {responses, _conn} = mint_until_done(conn, ref, [])
    assert {:done, ref} in responses
    body = for({:data, ^ref, d} <- responses, do: d) |> IO.iodata_to_binary()
    assert String.ends_with?(body, @done)
  end

  defp mint_until_done(conn, ref, acc) do
    receive do
      msg ->
        case Mint.HTTP.stream(conn, msg) do
          {:ok, conn, rs} ->
            acc = acc ++ rs
            if {:done, ref} in rs, do: {acc, conn}, else: mint_until_done(conn, ref, acc)

          {:error, conn, _e, rs} ->
            {acc ++ rs, conn}

          :unknown ->
            mint_until_done(conn, ref, acc)
        end
    after
      3_000 -> flunk("Mint never finished: #{inspect(acc)}")
    end
  end

  test "close-delimited, content-length, HTTP/1.0 and non-plain chunked bodies never complete; nothing is forwarded",
       ctx do
    for {kind, framing} <- [
          close_delimited: :close_delimited,
          content_length: :content_length,
          http10_chunked: {:http_version, {:http, {1, 0}}},
          gzip_chunked: {:transfer_encoding, ["gzip", "chunked"]}
        ] do
      r = run_raw(ctx, [raw_response(kind)])
      assert r.reason == {:protocol_violation, {:unsupported_framing, framing}}, inspect(kind)
      assert r.msgs == [{:failed, :no_winner}], inspect({kind, r.msgs})
      refute r.report.committed
    end
  end

  test "valid control: the same raw server with HTTP/1.1 chunked framing completes with the exact [DONE]",
       ctx do
    resp = raw_response(:chunked)
    # Also split inside the status line, so it straddles two TLS deliveries.
    for parts <- [[resp], [binary_part(resp, 0, 5), binary_part(resp, 5, byte_size(resp) - 5)]] do
      r = run_raw(ctx, parts)
      assert r.reason == :finished
      assert List.last(for {:data, d} <- r.msgs, do: d) == @done
      assert {:done, {:upstream_done, "stop"}} in r.msgs
    end
  end

  # ── interim (1xx) responses: only the final response decides ──

  @early "HTTP/1.1 103 Early Hints\r\nlink: </x>\r\n\r\n"

  test "a stream after one or two interim responses completes, however the bytes are split",
       ctx do
    final = raw_response(:chunked)
    # Cuts inside the interim status line, its empty line and the final status line.
    whole = @early <> final
    n = byte_size(@early)

    cut = fn at ->
      [binary_part(whole, 0, at), binary_part(whole, at, byte_size(whole) - at)]
    end

    for parts <-
          [
            [whole],
            [@early, final],
            [@early <> @early <> final],
            [@early, @early, final],
            ["HTTP/1.1 100 Continue\r\n\r\n" <> final],
            # Mint also ends lines at a bare LF.
            ["HTTP/1.1 103 Early Hints\nlink: </x>\n\n" <> final]
          ] ++ Enum.map([5, n - 3, n - 2, n - 1, n + 5], cut) do
      r = run_raw(ctx, parts)
      assert r.reason == :finished, inspect({parts, r.reason})
      assert for({:data, d} <- r.msgs, do: d) == sse_events()
      assert {:done, {:upstream_done, "stop"}} in r.msgs
      assert r.report.attempts.primary.charge == :possible
    end
  end

  # `bytes` whole, then cut in two at each offset, then in pieces of 100 bytes.
  defp splits(bytes, cuts) do
    pieces = for <<piece::binary-size(100) <- bytes>>, do: piece
    left = rem(byte_size(bytes), 100)

    [[bytes], pieces ++ [binary_part(bytes, byte_size(bytes), -left)]] ++
      for at <- cuts,
          do: [binary_part(bytes, 0, at), binary_part(bytes, at, byte_size(bytes) - at)]
  end

  test "a long interim status line or header does not make the outcome depend on the split",
       ctx do
    x = String.duplicate("x", 300)
    lf = &String.replace(&1, "\r\n", "\n")
    reason = "HTTP/1.1 103 " <> x <> "\r\n\r\n"
    link = "HTTP/1.1 103 Early Hints\nlink: <" <> x <> ">\n\n"
    [head, _] = String.split(raw_response(:chunked), "\r\n\r\n", parts: 2)
    lf_stream = lf.(head <> "\r\n\r\n") <> chunked(sse_events())

    for early <- [reason, link],
        n = byte_size(early),
        {final, expected} <- [
          {raw_response(:chunked), :finished},
          # Every line of the final head ends in a bare LF too.
          {lf_stream, :finished},
          {raw_response(:http10_chunked),
           {:protocol_violation, {:unsupported_framing, {:http_version, {:http, {1, 0}}}}}}
        ],
        # Before, inside and after the line ends, and around the 12-byte starts.
        parts <- splits(early <> final, [11, 12, 290, n - 4, n - 3, n - 2, n - 1, n, n + 11]) do
      r = run_raw(ctx, parts)
      assert r.reason == expected, inspect({Enum.map(parts, &byte_size/1), r.reason})
      data = for {:data, d} <- r.msgs, do: d
      assert data == if(expected == :finished, do: sse_events(), else: [])
    end
  end

  test "an interim response vouches for nothing in the final one", ctx do
    # The interim head claims what a stream needs; the final response lacks it.
    early =
      "HTTP/1.1 103 Early Hints\r\n" <> @sse_head <> "transfer-encoding: chunked\r\n\r\n"

    lf = "HTTP/1.1 103 Early Hints\n\n"
    http10 = {:unsupported_framing, {:http_version, {:http, {1, 0}}}}

    for {parts, reason} <- [
          {[early <> raw_response(:http10_chunked)], {:protocol_violation, http10}},
          {[early, raw_response(:http10_chunked)], {:protocol_violation, http10}},
          {[lf <> raw_response(:http10_chunked)], {:protocol_violation, http10}},
          {[early <> raw_response(:close_delimited)],
           {:protocol_violation, {:unsupported_framing, :close_delimited}}},
          {[early <> "HTTP/1.1 429 Busy\r\ncontent-length: 2\r\n\r\n{}"],
           {:upstream_status, 429, "{}"}},
          # No final response at all.
          {[early], {:upstream_broken, :closed, %{done_held: false}}}
        ] do
      r = run_raw(ctx, parts)
      assert r.reason == reason, inspect({parts, r.reason})
      assert r.msgs == [{:failed, :no_winner}]
      assert r.report.attempts.primary.charge == :possible
    end
  end

  test "a 101 is final: a stream after it is another protocol's bytes, never forwarded", ctx do
    switch = "HTTP/1.1 101 Switching Protocols\r\nconnection: upgrade\r\nupgrade: x\r\n"

    for parts <- [
          [switch <> "\r\n" <> raw_response(:chunked)],
          [switch <> "\r\n", raw_response(:chunked)],
          [@early <> switch <> "\r\n" <> raw_response(:chunked)],
          # Even one that calls itself a stream.
          [switch <> @sse_head <> "transfer-encoding: chunked\r\n\r\n" <> chunked(sse_events())]
        ] do
      r = run_raw(ctx, parts)
      assert {:upstream_status, 101, _} = r.reason
      assert r.msgs == [{:failed, :no_winner}]
      assert r.report.attempts.primary.charge == :possible
    end
  end
end
