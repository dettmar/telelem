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
        # Above the bound, so not passed on.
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

defmodule RouteStore.UpstreamErrorTest.Client do
  @moduledoc false
  # Plug's test adapter, which also tells the test a stream's request id and, after each
  # write, all of its bytes so far: what a client has of a stream that is then cut off.
  alias Plug.Adapters.Test.Conn, as: Inner

  def wrap(%{adapter: {Inner, state}} = conn, test),
    do: %{conn | adapter: {__MODULE__, {state, test}}}

  def get_http_protocol({state, _}), do: Inner.get_http_protocol(state)

  def read_req_body({state, test}, opts) do
    {tag, data, state} = Inner.read_req_body(state, opts)
    {tag, data, {state, test}}
  end

  def send_resp({state, test}, status, headers, body) do
    {:ok, body, state} = Inner.send_resp(state, status, headers, body)
    {:ok, body, {state, test}}
  end

  def send_chunked({state, test}, status, headers) do
    {:ok, body, state} = Inner.send_chunked(state, status, headers)
    {_, id} = List.keyfind(headers, "x-telelem-rid", 0)
    send(test, {:head, id})
    {:ok, body, {state, test}}
  end

  def chunk({state, test}, bytes) do
    {:ok, body, state} = Inner.chunk(state, bytes)
    send(test, {:written, body})
    {:ok, body, {state, test}}
  end
end

defmodule RouteStore.UpstreamErrorTest do
  @moduledoc """
  What a client gets when the upstream answers with an error or not at all, through one
  unmodified `RouteStore.Foreground.Composition`.

  Each request runs `Telelem.Serve.HTTP.call/2` in its own process on Plug's test adapter
  (no client socket, no listener). Its attempt is the real guarded
  `Telelem.Wire.Upstream`, which dials a synthetic Bandit upstream over TLS on loopback in
  this VM. The body of a request tells the upstream what to answer.

  For each: the exact status and headers and the body (so nothing of the upstream's body
  or headers but a bounded `Retry-After`), the arrivals, and the receipt under the answer's
  own request id. A dispatched unit is not given back. `refusal_retry_test.exs` is about the
  second send after a 429 or 503.

  An upstream that never completes its response ends at the deadline. Which process sees
  that first is not ordered, so those answers may be a 504 or a 502.

  A stream that ends with `finish_reason` `length`, `content_filter` or `function_call` is
  a completed answer only with its `[DONE]` and its whole body, as with `stop`. An unknown
  reason is not one. Reasoning starts the response, as text does.

  Each request starts with the switch cleared, so that many failures in a row do not move
  the later ones to the backup (`route_switch_test.exs` is about that).

  Not covered: the real SDK, a client socket.

      scripts/mix test test/route_store/upstream_error_test.exs
  """
  use ExUnit.Case, async: false

  alias RouteStore.Foreground.Composition, as: C
  alias RouteStore.UpstreamErrorTest.{Client, Upstream}
  alias Telelem.Admission.Authority
  alias Telelem.Instance
  alias Telelem.Ops.FileStore
  alias Telelem.Route.Revision
  alias Telelem.Sandbox.Bootstrap
  alias Telelem.Serve.HTTP
  alias Telelem.Test.Serve.SwitchLog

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

  test "an upstream error is named by its status only, with a request id; one arrival, or one at each deployment after a 429; no refund",
       %{tmp_dir: dir} do
    pki = pki()
    ports = %{"a" => upstream_port!(pki, "a"), "b" => upstream_port!(pki, "b")}
    c = composition!(dir, ports, pki.ca_pem, 10_000)
    retried = ~w(ingress dispatch upstream_refused dispatch terminal)

    ids =
      for {n, status, code, message, lanes, kinds, spent} <- [
            {401, 502, "upstream_error", @unusable, ["a"], @dispatched, 1},
            {429, 429, "upstream_rate_limited", @limited, ["a", "b"], retried, 3},
            {500, 502, "upstream_error", @unusable, ["a"], @dispatched, 4},
            # A complete answer with status 200 that is not a stream.
            {200, 502, "upstream_error", @unusable, ["a"], @dispatched, 5}
          ] do
        {id, body} = refused!(c, "#{n}", status)

        assert body ==
                 ~s({"error":{"message":"#{message}#{n}.","type":"upstream_error",) <>
                   ~s("param":null,"code":"#{code}","upstream_status":#{n}}})

        assert arrivals() == for(lane <- lanes, do: {:arrival, lane, "#{n}"})
        assert kinds!(c, id, "possible") == kinds
        assert %{encumbered_units: ^spent, spent_units: 0} = snapshot(c)
        id
      end

    assert length(Enum.uniq(ids)) == 4
    assert C.stop(c) == :ok
  end

  test "a Retry-After is passed on as whole seconds, and no other header", %{tmp_dir: dir} do
    pki = pki()
    tail = "x-upstream: MARKER\r\ncontent-length: 2\r\n\r\n{}"
    limited = "HTTP/1.1 429 Too Many Requests\r\n"
    early = "HTTP/1.1 103 Early Hints\r\nretry-after: 9\r\n\r\n"
    chunked = "transfer-encoding: chunked\r\n\r\n2\r\n{}\r\n0\r\n"
    trailer = "retry-after: 9\r\n\r\n"

    rows = [
      {"seconds", limited <> "Retry-After: 0030\r\n" <> tail, 429, ["30"]},
      {"other-status", "HTTP/1.1 503 Busy\r\nretry-after: 3600\r\n" <> tail, 502, ["3600"]},
      {"none", limited <> tail, 429, []},
      {"large", limited <> "retry-after: 3601\r\n" <> tail, 429, []},
      {"negative", limited <> "retry-after: -1\r\n" <> tail, 429, []},
      {"date", limited <> "retry-after: Wed, 21 Oct 2026 07:28:00 GMT\r\n" <> tail, 429, []},
      {"twice", limited <> "retry-after: 5\r\nretry-after: 5\r\n" <> tail, 429, []},
      {"folded", limited <> "retry-after: 5\r\n x-injected: MARKER\r\n" <> tail, 429, []},
      {"trailer", limited <> chunked <> trailer, 429, []},
      # After interim responses only the final head counts.
      {"early", early <> limited <> tail, 429, []},
      {"final", early <> limited <> "Retry-After: 31\r\n" <> tail, 429, ["31"]},
      {"only-trailer", early <> limited <> chunked <> trailer, 429, []},
      {"every", early <> early <> limited <> "retry-after: 31\r\n" <> chunked <> trailer, 429,
       ["31"]}
    ]

    answers = for {name, bytes, _, _} <- rows, into: %{}, do: {name, bytes}
    # No backup to be had, so each answer is the preferred deployment's.
    ports = %{"a" => stalling_port!(pki, answers), "b" => refusing_port()}
    c = composition!(dir, ports, pki.ca_pem, 10_000)

    for {name, _, status, seconds} <- rows do
      {_id, body} = refused!(c, name, status, seconds)
      assert %{"error" => %{"type" => "upstream_error"}} = JSON.decode!(body)
      assert arrivals() == [{:arrival, "a", name}]
    end

    assert C.stop(c) == :ok
  end

  test "interim responses before a stream are skipped; a 101 is an error; one arrival, one unit each",
       %{tmp_dir: dir} do
    pki = pki()
    early = "HTTP/1.1 103 Early Hints\r\nlink: </x>\r\n\r\n"
    event = &("data: " <> JSON.encode!(%{"choices" => [&1]}) <> "\n\n")

    events = [
      event.(%{"index" => 0, "delta" => %{"content" => "hi"}, "finish_reason" => nil}),
      event.(%{"index" => 0, "delta" => %{}, "finish_reason" => "stop"}),
      "data: [DONE]\n\n"
    ]

    stream =
      "HTTP/1.1 200 OK\r\ncontent-type: text/event-stream\r\ntransfer-encoding: chunked\r\n\r\n" <>
        Enum.map_join(events, &"#{Integer.to_string(byte_size(&1), 16)}\r\n#{&1}\r\n") <>
        "0\r\n\r\n"

    answers = %{
      "once" => early <> stream,
      "twice" => early <> early <> stream,
      # A line of many TLS records.
      "long" => "HTTP/1.1 103 #{String.duplicate("x", 100_000)}\r\n\r\n" <> stream,
      "switch" => "HTTP/1.1 101 Switching Protocols\r\nupgrade: x\r\n\r\n" <> stream
    }

    ports = %{"a" => stalling_port!(pki, answers), "b" => upstream_port!(pki, "b")}
    c = composition!(dir, ports, pki.ca_pem, 10_000)

    for {name, spent} <- [{"once", 1}, {"twice", 2}, {"long", 3}] do
      conn = chat!(c, name)
      assert {conn.status, conn.resp_body} == {200, Enum.join(events)}
      assert [id] = Plug.Conn.get_resp_header(conn, "x-telelem-rid")
      assert "dispatch" in kinds!(c, id, "possible", "done")
      assert arrivals() == [{:arrival, "a", name}]
      assert %{encumbered_units: ^spent, spent_units: 0} = snapshot(c)
    end

    {id, body} = refused!(c, "switch", 502)
    assert %{"error" => %{"upstream_status" => 101}} = JSON.decode!(body)
    assert kinds!(c, id, "possible") == @dispatched
    assert arrivals() == [{:arrival, "a", "switch"}]
    assert %{encumbered_units: 4, spent_units: 0} = snapshot(c)
    assert C.stop(c) == :ok
  end

  test "a stream ending with a documented reason is done; without [DONE] or its whole body, or with an unknown one, it is cut off",
       %{tmp_dir: dir} do
    pki = pki()

    head =
      "HTTP/1.1 200 OK\r\ncontent-type: text/event-stream\r\ntransfer-encoding: chunked\r\n\r\n"

    chunk = &"#{Integer.to_string(byte_size(&1), 16)}\r\n#{&1}\r\n"

    event = fn delta, finish ->
      choice = %{"index" => 0, "delta" => delta, "finish_reason" => finish}
      "data: " <> JSON.encode!(%{"choices" => [choice]}) <> "\n\n"
    end

    hi = event.(%{"content" => "hi"}, nil)
    think = &event.(%{"reasoning_content" => String.duplicate(&1, 16_000)}, nil)
    # Twice `high_water`, and all of it before the first text.
    long = Enum.map_join(1..17, fn _ -> think.("r") end)

    [length, filter, call, unknown] =
      for r <- ~w(length content_filter function_call other), do: event.(%{}, r)

    error = "data: " <> JSON.encode!(%{"error" => %{"message" => "boom"}}) <> "\n\n"
    done = "data: [DONE]\n\n"
    body = &(head <> Enum.map_join(&1, chunk))

    answers = %{
      "whole" => body.([hi, length, done]) <> "0\r\n\r\n",
      "no-done" => body.([hi, length]) <> "0\r\n\r\n",
      "cut" => {:close, body.([hi, length, done])},
      "filter" => body.([hi, filter, done]) <> "0\r\n\r\n",
      "call" => body.([hi, call, done]) <> "0\r\n\r\n",
      "reasoning" => body.([long, hi, length, done]) <> "0\r\n\r\n",
      "reasoning-cut" => {:close, body.([think.("r")])},
      "reasoning-error" => body.([think.("r"), error, done]) <> "0\r\n\r\n",
      "unknown" => body.([hi, unknown, done]) <> "0\r\n\r\n"
    }

    ports = %{"a" => stalling_port!(pki, answers), "b" => upstream_port!(pki, "b")}
    c = composition!(dir, ports, pki.ca_pem, 10_000)

    for {name, sent} <- [
          {"reasoning", long <> hi <> length},
          {"whole", hi <> length},
          {"filter", hi <> filter},
          {"call", hi <> call}
        ] do
      conn = chat!(c, name)
      assert conn != :aborted, name
      assert {name, conn.status, conn.resp_body} == {name, 200, sent <> done}
      assert [id] = Plug.Conn.get_resp_header(conn, "x-telelem-rid")
      assert stream() == {id, conn.resp_body}
      assert kinds!(c, id, "possible", "done") == ~w(ingress dispatch commit terminal)
      assert arrivals() == [{:arrival, "a", name}]
    end

    # The client has every event but no `[DONE]`, also when the upstream had sent one.
    for {name, sent} <- [
          {"no-done", hi <> length},
          {"cut", hi <> length},
          {"unknown", hi <> unknown},
          {"reasoning-cut", think.("r")},
          {"reasoning-error", think.("r") <> error}
        ] do
      assert {name, chat!(c, name)} == {name, :aborted}
      assert {id, bytes} = stream()
      assert {name, bytes} == {name, sent}
      assert kinds!(c, id, "possible", "incomplete") == ~w(ingress dispatch commit terminal)
      assert arrivals() == [{:arrival, "a", name}]
    end

    assert %{encumbered_units: 9, spent_units: 0} = snapshot(c)
    assert C.stop(c) == :ok
  end

  test "a blank line inside an event is never read past, whatever its line endings", %{
    tmp_dir: dir
  } do
    pki = pki()

    head =
      "HTTP/1.1 200 OK\r\ncontent-type: text/event-stream\r\ntransfer-encoding: chunked\r\n\r\n"

    body = &(head <> "#{Integer.to_string(byte_size(&1), 16)}\r\n#{&1}\r\n0\r\n\r\n")
    data = &("data: " <> JSON.encode!(%{"choices" => [&1]}))
    hi = data.(%{"index" => 0, "delta" => %{"content" => "hi"}})
    "data: {" <> tail = stop = data.(%{"index" => 0, "delta" => %{}, "finish_reason" => "stop"})
    done = "data: [DONE]\n\n"

    # A client ends an event at each of these: it has two events of broken JSON, which
    # joined would be a valid `stop`.
    cut =
      for {name, blank} <- [{"lf-crlf", "\n\r\n"}, {"lf-cr", "\n\r"}, {"crlf-cr", "\r\n\r"}],
          do: {name, hi <> "\n\ndata: {" <> blank <> "data: " <> tail <> "\n\n" <> done}

    # Whole streams: one kind of line ending, and more than one blank line between events.
    whole =
      for {name, sep} <- [
            {"lf", "\n\n"},
            {"crlf", "\r\n\r\n"},
            {"cr", "\r\r"},
            {"lf-more", "\n\n\n"},
            {"crlf-more", "\r\n\r\n\r\n"}
          ],
          do: {name, hi <> sep <> stop <> sep <> done}

    # A late error after `[DONE]`: a client ends an event at its blank line.
    late = "data: " <> JSON.encode!(%{"error" => %{"message" => "late"}}) <> "\n\r\n"

    late =
      for name <- ["late", "late-more"], do: {name, Enum.join([hi, stop, done], "\n\n") <> late}

    all = cut ++ whole ++ late
    answers = for {name, bytes} <- all, into: %{}, do: {name, body.(bytes)}
    # Bytes past the end of the body break the connection; the body stays judged.
    answers = Map.update!(answers, "late-more", &(&1 <> "x"))
    ports = %{"a" => stalling_port!(pki, answers), "b" => upstream_port!(pki, "b")}
    c = composition!(dir, ports, pki.ca_pem, 10_000)

    seen =
      for {name, _} <- all do
        ended = if chat!(c, name) == :aborted, do: "incomplete", else: "done"
        {id, bytes} = stream()
        assert receipt!(c, id)["observed_outcome"] == ended
        assert arrivals() == [{:arrival, "a", name}]
        {name, ended, bytes}
      end

    assert seen ==
             for({name, _} <- cut, do: {name, "incomplete", hi <> "\n\n"}) ++
               for({name, bytes} <- whole, do: {name, "done", bytes}) ++
               for({name, _} <- late, do: {name, "incomplete", hi <> "\n\n" <> stop <> "\n\n"})

    assert C.stop(c) == :ok
  end

  test "a delta that is no object: the events before it, then a cut, and no content in the log",
       %{tmp_dir: dir} do
    pki = pki()

    head =
      "HTTP/1.1 200 OK\r\ncontent-type: text/event-stream\r\ntransfer-encoding: chunked\r\n\r\n"

    event = &("data: " <> JSON.encode!(%{"choices" => [%{"delta" => &1}]}) <> "\n\n")
    hi = event.(%{"content" => "MARKER-before"})

    # All of it in one chunk, sent at once.
    answers =
      for {name, delta} <- [{"text", "MARKER-delta"}, {"list", ["MARKER-delta"]}, {"number", 1}],
          {when_, before} <- [{"after", hi}, {"first", ""}],
          into: %{} do
        body = before <> event.(delta) <> "data: [DONE]\n\n"
        size = Integer.to_string(byte_size(body), 16)
        {"MARKER-#{when_}-#{name}", head <> "#{size}\r\n#{body}\r\n0\r\n\r\n"}
      end

    ports = %{"a" => stalling_port!(pki, answers), "b" => upstream_port!(pki, "b")}
    c = composition!(dir, ports, pki.ca_pem, 10_000)

    log =
      ExUnit.CaptureLog.capture_log(fn ->
        for name <- Map.keys(answers) do
          if name =~ "after" do
            assert chat!(c, name) == :aborted
            assert {id, ^hi} = stream()
            assert "commit" in kinds!(c, id, "possible", "incomplete")
          else
            {id, _} = refused!(c, name, 502)
            assert kinds!(c, id, "possible") == @dispatched
          end

          assert arrivals() == [{:arrival, "a", name}]
        end

        assert C.stop(c) == :ok
      end)

    refute log =~ "MARKER"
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

  test "a 429 unfinished in its head, after a 103, or in its body: never a 429", %{tmp_dir: dir} do
    pki = pki()
    head = "HTTP/1.1 429 Too Many Requests\r\ncontent-type: application/json\r\n"

    answers = %{
      "head" => "HTTP/1.1 103 Early Hints\r\nlink: </x>\r\n\r\n" <> head,
      "body" => head <> "transfer-encoding: chunked\r\n\r\n80\r\n{\"error\":"
    }

    ports = %{"a" => stalling_port!(pki, answers), "b" => upstream_port!(pki, "b")}
    c = composition!(dir, ports, pki.ca_pem, 1_500)

    for body <- ["head", "body"] do
      unfinished!(c, body)
      assert arrivals() == [{:arrival, "a", body}]
    end

    assert C.stop(c) == :ok
  end

  test "a silent upstream: 504 or 502, with a request id and its receipt", %{tmp_dir: dir} do
    pki = pki()
    ports = %{"a" => upstream_port!(pki, "a"), "b" => upstream_port!(pki, "b")}
    c = composition!(dir, ports, pki.ca_pem, 1_500)
    unfinished!(c, "silent")
    assert arrivals() == [{:arrival, "a", "silent"}]
    assert C.stop(c) == :ok
  end

  # ── requests ────────────────────────────────────────────────────────────

  # A dispatched request whose upstream never completed a response.
  defp unfinished!(c, body) do
    {id, json} = refused!(c, body, [502, 504])
    assert %{"error" => %{"type" => "gateway_error", "code" => code} = error} = JSON.decode!(json)
    assert code in ["bad_gateway", "gateway_timeout"]
    refute is_map_key(error, "upstream_status")
    assert kinds!(c, id, "possible") == @dispatched
  end

  # One request in its own process, as a server runs it. Returns once the attempt's owner
  # is gone, so that its slot is free. `:aborted` is a response cut off after its first
  # byte.
  defp chat!(c, body) do
    test = self()
    :ok = SwitchLog.put(c.switch, 1, &SwitchLog.home/1)

    conn =
      Task.async(fn ->
        conn =
          Plug.Test.conn(:post, "/v1/chat/completions", body)
          |> Plug.Conn.put_req_header("authorization", "Bearer " <> @token)
          |> Plug.Conn.put_req_header("content-length", "#{byte_size(body)}")
          |> Client.wrap(test)

        try do
          HTTP.call(conn, c.http)
        rescue
          HTTP.Aborted -> :aborted
        end
      end)
      |> Task.await(@io)

    await_idle!(c, System.monotonic_time(:millisecond) + @io)
    conn
  end

  # The last request's stream: `{request id, every byte written}`.
  defp stream do
    assert_received {:head, id}
    {id, written("")}
  end

  defp written(bytes) do
    receive do
      {:written, bytes} -> written(bytes)
    after
      0 -> bytes
    end
  end

  # A refused request, its answer checked but for the body: `{request id, body}`.
  defp refused!(c, body, status, retry_after \\ []) do
    conn = chat!(c, body)
    assert conn.status in List.wrap(status), "#{body}: #{conn.status}"
    assert [id] = Plug.Conn.get_resp_header(conn, "x-telelem-rid")
    retry_after = for v <- retry_after, do: {"retry-after", v}
    own = [{"x-telelem-rid", id}] ++ no_retry(receipt!(c, id), conn.status)
    assert Enum.sort(conn.resp_headers) == Enum.sort(@headers ++ retry_after ++ own)
    refute conn.resp_body =~ "MARKER"
    {id, conn.resp_body}
  end

  # Unless its receipt says that nothing was sent, or it is a 429 after one send.
  defp no_retry(receipt, status) do
    sends = Enum.count(receipt["events"], &(&1["kind"] == "dispatch"))
    if sends == 0 or (status == 429 and sends == 1), do: [], else: [{"x-should-retry", "false"}]
  end

  # Bounded re-read of the ledger; no sleep.
  defp await_idle!(c, until) do
    cond do
      snapshot(c).active == 0 -> :ok
      System.monotonic_time(:millisecond) >= until -> flunk("the slot was not freed")
      true -> await_idle!(c, until)
    end
  end

  defp snapshot(c), do: Authority.snapshot(Instance.authority(c.http.primary.authority))

  defp arrivals do
    receive do
      {:arrival, _, _} = a -> [a | arrivals()]
    after
      0 -> []
    end
  end

  # The event kinds of the request's complete receipt with this outcome.
  defp kinds!(c, id, exposure, outcome \\ "failed") do
    assert %{
             "request_id" => ^id,
             "completeness" => "complete",
             "observed_outcome" => ^outcome,
             "exposure" => ^exposure,
             "events" => events
           } = receipt!(c, id)

    Enum.map(events, & &1["kind"])
  end

  defp receipt!(c, id) do
    conn =
      Plug.Test.conn(:get, "/v1/receipts/" <> id)
      |> Plug.Conn.put_req_header("authorization", "Bearer " <> @token)
      |> HTTP.call(c.http)

    assert conn.status == 200
    JSON.decode!(conn.resp_body)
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
        auth: {:bearer_sha256, :crypto.hash(:sha256, @token)},
        limits: Telelem.Test.Serve.Box.limits()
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

  # Raw TLS: sends the bytes for the request's body, then nothing until the next request on
  # that connection (the gateway keeps it only after a completed answer) or its close.
  # `{:close, bytes}`: closes right after them. One connection at a time.
  defp stalling_port!(%{server: server}, answers) do
    opts = [:binary, ip: {127, 0, 0, 1}, active: false, cert: server[:cert], key: server[:key]]
    {:ok, listener} = :ssl.listen(0, opts)
    {:ok, {_, port}} = :ssl.sockname(listener)
    test = self()
    start_supervised!({Task, fn -> stall(listener, answers, test) end})
    port
  end

  # The listener closes with the test, which ends this.
  defp stall(listener, answers, test) do
    with {:ok, sock} <- :ssl.transport_accept(listener) do
      {:ok, sock} = :ssl.handshake(sock, @io)
      answer(sock, answers, test)
      stall(listener, answers, test)
    end
  end

  defp answer(sock, answers, test) do
    with {:ok, body} <- stalled_request(sock, Map.keys(answers), "") do
      send(test, {:arrival, "a", body})

      case answers[body] do
        {:close, bytes} ->
          :ok = :ssl.send(sock, bytes)
          :ssl.close(sock)

        bytes ->
          :ok = :ssl.send(sock, bytes)
          answer(sock, answers, test)
      end
    end
  end

  # Nothing at all, or a whole request: never a part of one.
  defp stalled_request(sock, bodies, seen) do
    case :ssl.recv(sock, 0, @io) do
      {:ok, bytes} ->
        seen = seen <> bytes
        body = Enum.find(bodies, &String.ends_with?(seen, "\r\n\r\n" <> &1))
        if body, do: {:ok, body}, else: stalled_request(sock, bodies, seen)

      {:error, _} when seen == "" ->
        :closed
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
