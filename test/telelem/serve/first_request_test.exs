defmodule Telelem.Serve.FirstRequestTest do
  @moduledoc """
  One authenticated request, end to end, offline:

      Mint client (this VM) --TLS--> Bandit + Telelem.Serve.HTTP (child VM)
                                       --TLS--> synthetic Bandit upstream (this VM)

  The child (`test/support/serve/first_request_child.exs`, see its header) runs the
  production `RouteStore.Foreground.Composition`, unmodified, with the authentication
  choice of a v2 boot manifest (the token's SHA-256), behind the entry's own v2 bind
  step, `RouteStore.Foreground.rehearsal_bind/4`. The client is Elixir (Mint), not the
  OpenAI SDK. One child per route:

    * one attempt, no fallback, only "a" bound;
    * two attempts with fallback, "a" refuses the connect and "b" serves;
    * two attempts with fallback, "a" serves. The gateway then holds the prepared
      backup, which contains the request body, for the whole request.

  A refusing deployment is a loopback port that is bound and never listens.

  The token, the request body and the response each carry their own random marker.
  The child is given only the token's SHA-256, so a marker can reach it only through
  the one request. Its raw stdout (port) and raw stderr (file) are kept in full, up
  to its exit, and searched for every marker.

  Pass, for each: a complete chunked 200 with exactly the upstream's events (finish chunk
  and `[DONE]` included), exactly one upstream request with exactly the client's body, a
  complete `done` receipt with exactly the route's events under the response's own
  `x-telelem-rid` (the only receipt in the store), and no marker in either output. A
  failure starts with `MARKER LEAK`, `REQUEST DID NOT COMPLETE` or `HARNESS FAILED`.

  Not shown: ordinary serving (a v1 manifest still denies every credential and binds
  nothing), the entry's order around the bind step, the artifact VM and its full
  `RuntimeGate` (the final check here is `Diagnostics.check/0`), the stock SDK,
  concurrency, errors, aborts or load; core or crash dumps, memory, files, tracing or
  any output but this child's stdout and stderr; a marker that is
  hashed, compressed, Base64-encoded or otherwise transformed.

      scripts/mix test test/telelem/serve/first_request_test.exs --seed 0
  """
  use ExUnit.Case, async: false

  @moduletag :tmp_dir

  @child Path.expand("../../support/serve/first_request_child.exs", __DIR__)
  @sys_config Path.expand("../../../scripts/runtime/sys.config", __DIR__)
  @child_apps [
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
          "[F,T]=init:get_plain_arguments()," <>
          "'Elixir.Code':require_file(list_to_binary(F))," <>
          "'Elixir.Telelem.Test.Serve.FirstRequestChild':main(list_to_binary(T))."

  # The child is killed at @hard_limit_s; this test waits a little longer for its end.
  @hard_limit_s 40
  @child_wait_ms 45_000
  @io_ms 15_000
  @prefix "telelem-first-request "
  @path "/v1/chat/completions"
  @receipt "receipt total 1 complete done possible "
  @one_attempt "ingress:0,dispatch:1,commit:1,terminal:0"
  @backup_served "ingress:0,connect_refused:1,dispatch:2,commit:2,terminal:0"
  @window 12
  @san {:Extension, {2, 5, 29, 17}, false, [dNSName: ~c"localhost", iPAddress: <<127, 0, 0, 1>>]}

  defmodule Upstream do
    @moduledoc false
    # Reports each request to the test, then answers it with the scripted events.
    @behaviour Plug
    import Plug.Conn

    @impl true
    def init(opts), do: opts

    @impl true
    def call(conn, {test, events}) do
      send(test, {:upstream_arrival, conn.method, conn.request_path})
      {:ok, body, conn} = read_body(conn)
      send(test, {:upstream_body, body})
      conn = conn |> put_resp_content_type("text/event-stream") |> send_chunked(200)

      Enum.reduce(events, conn, fn event, conn ->
        {:ok, conn} = chunk(conn, event)
        conn
      end)
    end
  end

  @tag timeout: 120_000
  @tag :capture_log
  test "one Bearer request through the real composition completes once and leaves no marker in the child's stdout or stderr",
       %{tmp_dir: tmp} do
    one_request!(tmp, 1, &%{"a" => &1}, @one_attempt)
  end

  @tag timeout: 120_000
  @tag :capture_log
  test "two attempts, the primary refuses: the backup serves the one request, same marker checks",
       %{tmp_dir: tmp} do
    refusing = refusing_port()
    one_request!(tmp, 2, &%{"a" => refusing, "b" => &1}, @backup_served)
  end

  @tag timeout: 120_000
  @tag :capture_log
  test "two attempts, the primary serves: the retained backup is not used, same marker checks",
       %{tmp_dir: tmp} do
    refusing = refusing_port()
    one_request!(tmp, 2, &%{"a" => &1, "b" => refusing}, @one_attempt)
  end

  # `ports` maps the serving upstream's port to the bound deployments.
  defp one_request!(tmp, attempts, ports, receipt_events) do
    # A child that dies early must become a reported failure, not this process's exit.
    Process.flag(:trap_exit, true)

    markers = [token: marker("tok-"), request: marker("req-"), response: marker("res-")]

    body =
      JSON.encode!(%{
        model: "synthetic",
        stream: true,
        messages: [%{role: "user", content: markers[:request]}]
      })

    events = [
      event(%{index: 0, delta: %{content: markers[:response]}, finish_reason: nil}),
      event(%{index: 0, delta: %{}, finish_reason: "stop"}),
      "data: [DONE]\n\n"
    ]

    upstream = pki()
    listener = pki()
    upstream_port = start_upstream(upstream, events)

    config =
      {:crypto.hash(:sha256, markers[:token]), {attempts, ports.(upstream_port)},
       pem(upstream.cacerts), listener.cert, listener.key}

    child =
      start_child(tmp)
      |> tell(config |> :erlang.term_to_binary() |> Base.encode64())
      |> pump(&(ready_port(&1) != nil or exited?(&1)))

    # The one request. Nothing here or in the child retries it.
    response =
      case ready_port(child) do
        nil -> {:error, :not_sent}
        port -> request(port, listener.cacerts, markers[:token], body)
      end

    child = child |> tell("receipt " <> request_id(response)) |> pump(&exited?/1)
    close_port(child.port)
    stderr = read_stderr(child.stderr)

    # Handlers end with their listener, so every arrival is in the mailbox after this.
    :ok = stop_supervised(:upstream)
    arrivals = drain(:upstream_arrival)

    leaks = leaks([stdout: child.out, stderr: stderr], markers)

    request_failed =
      failed(
        client_response: complete?(response, events),
        one_upstream_arrival:
          arrivals == [{:upstream_arrival, "POST", @path}] and
            drain(:upstream_body) == [{:upstream_body, body}],
        correlated_receipt: (@prefix <> @receipt <> receipt_events) in lines(child.out)
      )

    harness_failed =
      failed(
        child_ready: ready_port(child) != nil,
        # `pump/2` also returns at its deadline: without `eof` the scan saw partial output.
        stdout_complete: exited?(child),
        child_stopped: child.status == 0 and (@prefix <> "stopped") in lines(child.out),
        stderr_captured: (@prefix <> "stderr open") in lines(stderr)
      )

    # Fixed terms and sizes only; the child's own lines only when nothing leaked.
    seen = %{
      response: summary(response),
      upstream_arrivals: length(arrivals),
      child_status: child.status,
      stdout_bytes: byte_size(child.out),
      stderr_bytes: byte_size(stderr),
      child_lines:
        if(leaks == [], do: Enum.filter(lines(child.out), &String.starts_with?(&1, @prefix)))
    }

    detail =
      "leaks: #{inspect(leaks)}; request checks failed: #{inspect(request_failed)}; " <>
        "harness checks failed: #{inspect(harness_failed)}; seen: #{inspect(seen)}"

    cond do
      leaks != [] -> flunk("MARKER LEAK in the child's output. " <> detail)
      request_failed != [] -> flunk("REQUEST DID NOT COMPLETE, no marker seen. " <> detail)
      harness_failed != [] -> flunk("HARNESS FAILED, no marker seen. " <> detail)
      true -> :ok
    end
  end

  test "control: the marker scan finds a marker verbatim, split across lines and as a byte list, per output" do
    markers = [token: marker("tok-"), request: marker("req-")]
    token = markers[:token]
    {head, tail} = String.split_at(token, 16)
    bytes = token |> :binary.bin_to_list() |> Enum.join(", ")

    for text <- [token, ~s(<<"#{head}"\n   "#{tail}">>), "<<0, #{bytes}, 255>>"] do
      noise = <<255, 0>> <> "x " <> text <> " y"
      assert leaks([stdout: noise, stderr: ""], markers) == [stdout: :token]
      assert leaks([stdout: "", stderr: noise], markers) == [stderr: :token]
    end

    assert leaks([stdout: @prefix <> "ready 4242\n", stderr: ""], markers) == []
  end

  # ── Markers ─────────────────────────────────────────────────────────────

  # A valid token68, id-safe and JSON-safe: a kind prefix and 128 random bits in hex.
  defp marker(kind), do: kind <> Base.encode16(:crypto.strong_rand_bytes(16), case: :lower)

  # Any @window consecutive marker bytes, as text or as a decimal byte list, with
  # whitespace ignored (Erlang and Elixir wrap long terms).
  defp leaks(outputs, markers) do
    for {where, out} <- outputs,
        squeezed = for(<<c <- out>>, c not in ~c" \t\r\n", into: "", do: <<c>>),
        {name, marker} <- markers,
        :binary.match(squeezed, forms(marker)) != :nomatch,
        do: {where, name}
  end

  defp forms(marker) do
    Enum.flat_map(0..(byte_size(marker) - @window), fn at ->
      window = binary_part(marker, at, @window)
      [window, window |> :binary.bin_to_list() |> Enum.join(",")]
    end)
  end

  # ── Synthetic upstream and disposable PKI ───────────────────────────────

  defp event(choice) do
    data = %{id: "synthetic", object: "chat.completion.chunk", choices: [choice]}
    "data: " <> JSON.encode!(data) <> "\n\n"
  end

  defp start_upstream(pki, events) do
    opts = [
      plug: {Upstream, {self(), events}},
      scheme: :https,
      ip: {127, 0, 0, 1},
      port: 0,
      startup_log: false,
      http_options: [compress: false, log_exceptions_with_status_codes: []],
      thousand_island_options: [
        shutdown_timeout: 200,
        transport_options: [cert: pki.cert, key: pki.key]
      ]
    ]

    pid = start_supervised!({Bandit, opts}, id: :upstream)
    {:ok, {{127, 0, 0, 1}, port}} = ThousandIsland.listener_info(pid)
    port
  end

  # Bound and never listening: the kernel refuses every connect, and nothing else can
  # take the port. The on_exit closure keeps the socket referenced.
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

    %{cert: server[:cert], key: server[:key], cacerts: client[:cacerts]}
  end

  defp pem(ders),
    do: :public_key.pem_encode(for der <- ders, do: {:Certificate, der, :not_encrypted})

  # ── Client: one request on one connection ───────────────────────────────

  defp request(port, cacerts, token, body) do
    opts = [
      hostname: "localhost",
      mode: :passive,
      protocols: [:http1],
      transport_opts: [
        cacerts: cacerts,
        verify: :verify_peer,
        versions: [:"tlsv1.3"],
        log_level: :none,
        timeout: 5_000
      ]
    ]

    headers = [
      {"authorization", "Bearer " <> token},
      {"content-type", "application/json"},
      {"accept", "text/event-stream"}
    ]

    with {:ok, conn} <- Mint.HTTP.connect(:https, {127, 0, 0, 1}, port, opts),
         {:ok, conn, ref} <- Mint.HTTP.request(conn, "POST", @path, headers, body) do
      recv(conn, ref, now() + @io_ms, [])
    else
      {:error, _reason} -> {:error, :connect}
      {:error, _conn, _reason} -> {:error, :send}
    end
  end

  # Until the end of the response, an error or the deadline; a partial response is kept.
  defp recv(conn, ref, deadline, acc) do
    {next, conn, responses} =
      case Mint.HTTP.recv(conn, 0, max(deadline - now(), 1)) do
        {:ok, conn, responses} -> {:more, conn, responses}
        {:error, conn, _reason, responses} -> {:halt, conn, responses}
      end

    acc = acc ++ responses
    done = {:done, ref} in acc

    if done or next == :halt do
      Mint.HTTP.close(conn)

      %{
        done: done,
        status: List.first(for({:status, ^ref, status} <- acc, do: status)),
        headers: Enum.concat(for({:headers, ^ref, headers} <- acc, do: headers)),
        body: for({:data, ^ref, data} <- acc, into: "", do: data)
      }
    else
      recv(conn, ref, deadline, acc)
    end
  end

  # Mint reports `done` for a chunked body only at its terminating chunk.
  defp complete?(%{done: true, status: 200} = r, events) do
    {"transfer-encoding", "chunked"} in r.headers and r.body == Enum.join(events) and
      request_id(r) != "none"
  end

  defp complete?(_response, _events), do: false

  # The response's one gateway request id, else "none" (which no receipt has).
  defp request_id(%{headers: headers}) do
    with [id] <- for({"x-telelem-rid", v} <- headers, do: v),
         true <- id =~ ~r/\A[A-Za-z0-9_-]{1,64}\z/ do
      id
    else
      _ -> "none"
    end
  end

  defp request_id({:error, _stage}), do: "none"

  defp summary({:error, stage}), do: {:error, stage}
  defp summary(r), do: %{status: r.status, done: r.done, body_bytes: byte_size(r.body)}

  # ── Child VM ────────────────────────────────────────────────────────────

  # `sh` only redirects the child's fd 2 to a file and execs `timeout`, which kills the
  # VM it started (and nothing else) at @hard_limit_s. Stdout stays on the port, raw.
  defp start_child(tmp) do
    [sh, timeout, erl] =
      for exe <- ~w(sh timeout erl),
          do: System.find_executable(exe) || flunk("#{exe} not on PATH")

    paths =
      Enum.flat_map(@child_apps, fn app ->
        dir = :code.lib_dir(app)
        assert is_list(dir), "no code path for #{app}"
        ["-pa", Path.join(List.to_string(dir), "ebin")]
      end)

    command =
      [timeout, "-s", "KILL", Integer.to_string(@hard_limit_s), erl] ++
        ["-noshell", "-boot", "no_dot_erlang", "-config", @sys_config] ++
        paths ++ ["-eval", @eval, "-extra", @child, tmp]

    # Unset VM flag variables the runner may forward; no crash dump file.
    env =
      for(v <- ~w(ERL_AFLAGS ERL_FLAGS ERL_ZFLAGS ELIXIR_ERL_OPTIONS), do: {~c"#{v}", false}) ++
        [{~c"ERL_CRASH_DUMP_SECONDS", ~c"0"}]

    stderr = Path.join(tmp, "child.stderr")
    script = ~S(err=$1; shift; exec "$@" 2>"$err")

    port =
      Port.open(
        {:spawn_executable, sh},
        [:binary, :exit_status, :eof, :use_stdio, args: ["-c", script, "sh", stderr | command]] ++
          [env: env]
      )

    %{port: port, stderr: stderr, until: now() + @child_wait_ms, out: "", status: nil, eof: false}
  end

  defp tell(child, line) do
    Port.command(child.port, line <> "\n")
    child
  rescue
    # Already closed: the exit status or its absence is reported at the end.
    ArgumentError -> child
  end

  # Collects raw stdout, the exit status and end of output until `stop?` or the deadline.
  defp pump(%{port: port} = child, stop?) do
    if stop?.(child) do
      child
    else
      receive do
        {^port, {:data, data}} -> pump(%{child | out: child.out <> data}, stop?)
        {^port, {:exit_status, status}} -> pump(%{child | status: status}, stop?)
        {^port, :eof} -> pump(%{child | eof: true}, stop?)
      after
        max(child.until - now(), 0) -> child
      end
    end
  end

  # The status can arrive before the last output; `eof` comes after all of it.
  defp exited?(child), do: child.status != nil and child.eof

  defp ready_port(child) do
    case Regex.run(~r/^telelem-first-request ready ([1-9][0-9]{0,4})\n/m, child.out) do
      [_, port] -> String.to_integer(port)
      nil -> nil
    end
  end

  defp close_port(port) do
    Port.close(port)
  rescue
    ArgumentError -> :ok
  end

  # No file means that `sh` never ran; `stderr_captured` then fails.
  defp read_stderr(path) do
    case File.read(path) do
      {:ok, bytes} -> bytes
      {:error, _} -> ""
    end
  end

  # ── Helpers ─────────────────────────────────────────────────────────────

  defp lines(out), do: :binary.split(out, "\n", [:global])

  defp failed(checks), do: for({name, ok} <- checks, not ok, do: name)

  defp drain(tag) do
    receive do
      message when is_tuple(message) and elem(message, 0) == tag -> [message | drain(tag)]
    after
      0 -> []
    end
  end

  defp now, do: System.monotonic_time(:millisecond)
end
