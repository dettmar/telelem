defmodule Telelem.Serve.OpsRequestTest do
  @moduledoc """
  The operator credential and the route operations of a v3 boot manifest, end to end,
  offline:

      Mint client (this VM) --TLS--> the foreground's composition and listener (child VM)
                                       --TLS--> synthetic upstreams "a" and "b" (this VM)

  `integration/m2a/route-store/boot_fixture.exs` makes the boot directory; only its paths
  and ports are changed here. The child (`test/support/serve/ops_request_child.exs`, see
  its header) takes it through `BootCheck`, a real `FileStore`, `Composition` and
  `rehearsal_bind/4`. The route has one attempt and no fallback, so the deployment that
  serves is the one that the current revision prefers.

  Checked here by HTTP status, JSON and the bytes of `route.rec`, read from this VM:

    * the operator reads revision 1, plans and applies `b`, and reads revision 2 with the
      same plan digest; one client request then reaches `b` only, and its receipt says
      revision 2 for every event;
    * a tampered digest and a stale apply get 409, and leave `route.rec` byte-identical;
    * the plan made as an MCP tool has the digest that the operations route applies, and
      an MCP read after it shows the same revision; the client token is denied there too;
    * the client token is denied plan, apply and read, and the operator token is refused a
      chat request (which reaches no upstream) and a receipt;
    * the operator page and its headers, for a credential that nothing accepts;
    * with a v2 manifest the operations, MCP and the page are a 404, also for its own
      client token;
    * no token and no digest, as hex, as raw bytes or as a decimal byte list, is in the
      child's complete stdout or stderr.

  Not shown: the artifact VM, its full `RuntimeGate`, `main/1`, the store lock, the
  container's network, `scripts/telelem-ops`, a lost reply or a failed write, concurrency
  (`http_test.exs` has two concurrent applies), a second dispatch, or the page in a browser.

      scripts/mix test test/telelem/serve/ops_request_test.exs --seed 0
  """
  use ExUnit.Case, async: false

  alias Telelem.Ops.{FileStore, UI}
  alias Telelem.Route.Revision

  @moduletag :tmp_dir
  @moduletag :capture_log
  @moduletag timeout: 120_000

  @fixture Path.expand("../../../integration/m2a/route-store/boot_fixture.exs", __DIR__)
  @child Path.expand("../../support/serve/ops_request_child.exs", __DIR__)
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
          "[F,S,M]=[list_to_binary(A)||A<-init:get_plain_arguments()]," <>
          "'Elixir.Code':require_file(F)," <>
          "'Elixir.Telelem.Test.Serve.OpsRequestChild':main(S,M)."

  # The child is killed at @hard_limit_s; this test waits a little longer for its end.
  @hard_limit_s 40
  @child_wait_ms 45_000
  @io_ms 15_000
  @prefix "telelem-ops-request "
  @chat "/v1/chat/completions"
  @window 12

  defmodule Upstream do
    @moduledoc false
    # Reports each request and its deployment to the test, then answers with its events.
    @behaviour Plug
    import Plug.Conn

    @impl true
    def init(opts), do: opts

    @impl true
    def call(conn, {test, id, events}) do
      {:ok, body, conn} = read_body(conn)
      send(test, {:upstream, id, conn.method, conn.request_path, body})
      conn = conn |> put_resp_content_type("text/event-stream") |> send_chunked(200)

      Enum.reduce(events, conn, fn event, conn ->
        {:ok, conn} = chunk(conn, event)
        conn
      end)
    end
  end

  test "v3: the operator moves the route to b and the next request goes there",
       %{tmp_dir: tmp} do
    client = token("client-")
    operator = token("operator-")
    gw = start_gateway(tmp, client: client, operator: operator)
    provisioned = File.read!(gw.record)

    assert {200, headers, page} = request(gw, "GET", "/v1/ui", "nobody")
    assert page == UI.page()
    assert UI.headers() -- headers == []

    assert {200, %{"effective_revision" => rev1, "last_plan_digest" => nil}} =
             ops(gw, "read", operator, %{})

    assert %{"rev" => 1, "preferred" => "a"} = rev1

    edit = %{expected_rev: 1, preferred: "b"}
    assert {200, %{"ok" => true, "plan_digest" => digest}} = ops(gw, "plan", operator, edit)
    apply = Map.put(edit, :plan_digest, digest)
    assert {200, %{"plan_digest" => ^digest}} = mcp(gw, "plan_route", operator, edit)
    assert {200, %{"error" => "denied"}} = mcp(gw, "plan_route", client, edit)

    # The client's token, with the same valid requests.
    for {verb, fields} <- [{"read", %{}}, {"plan", edit}, {"apply", apply}] do
      assert {403, %{"ok" => false, "op" => ^verb, "error" => "denied"}} =
               ops(gw, verb, client, fields)
    end

    tampered = %{apply | plan_digest: tamper(digest)}
    assert {409, %{"error" => "conflict"}} = ops(gw, "apply", operator, tampered)

    # The operator's token gets no request served.
    assert {403, _, ~s({"error":"forbidden"})} = chat(gw, operator, "refused")
    assert File.read!(gw.record) == provisioned

    assert {200, %{"ok" => true, "plan_digest" => ^digest, "effective_revision" => rev2}} =
             ops(gw, "apply", operator, apply)

    assert rev2 == %{rev1 | "rev" => 2, "preferred" => "b", "digest" => rev2["digest"]}
    assert rev2["digest"] != rev1["digest"]
    applied = File.read!(gw.record)
    assert applied != provisioned

    assert {200, %{"effective_revision" => ^rev2, "last_plan_digest" => ^digest}} =
             ops(gw, "read", operator, %{})

    assert {200, %{"effective_revision" => ^rev2, "last_plan_digest" => ^digest}} =
             mcp(gw, "read_route", operator, %{})

    # Stale: the very apply that succeeded.
    assert {409, %{"error" => "conflict"}} = ops(gw, "apply", operator, apply)
    assert {200, %{"error" => "conflict"}} = mcp(gw, "apply_route", operator, apply)
    assert File.read!(gw.record) == applied

    # One client request, served under revision 2.
    assert {200, headers, body} = chat(gw, client, "served")
    assert body == Enum.join(events("b"))
    assert [rid] = for({"x-telelem-rid", v} <- headers, do: v)

    assert {200, _, receipt} = request(gw, "GET", "/v1/receipts/" <> rid, client)
    receipt = JSON.decode!(receipt)
    assert %{"completeness" => "complete", "observed_outcome" => "done"} = receipt

    assert for(e <- receipt["events"], do: {e["kind"], e["route_rev"]}) ==
             [{"ingress", 2}, {"dispatch", 2}, {"commit", 2}, {"terminal", 2}]

    assert %{"deployment_id" => "b"} = Enum.at(receipt["events"], 1)
    assert {403, _, _} = request(gw, "GET", "/v1/receipts/" <> rid, operator)

    stop_gateway(gw, [client, operator])

    # Handlers end with their listener, so every arrival is in the mailbox by now: none for
    # the operator's request, and none at "a".
    assert arrivals() == [{:upstream, "b", "POST", @chat, chat_body("served")}]
  end

  test "v2: the operations are off for its client token as for any other", %{tmp_dir: tmp} do
    client = token("client-")
    gw = start_gateway(tmp, client: client)
    provisioned = File.read!(gw.record)

    for verb <- ~w(read plan apply), token <- [client, token("operator-")] do
      assert ops(gw, verb, token, %{}) == {404, %{"error" => "not_found"}}
    end

    assert mcp(gw, "read_route", client, %{}) == {404, %{"error" => "not_found"}}
    assert {404, _, ~s({"error":"not_found"})} = request(gw, "GET", "/v1/ui", client)

    # Control: this listener does admit the client, for a receipt that does not exist.
    path = "/v1/receipts/missing"
    assert {404, _, _} = request(gw, "GET", path, client)
    assert {401, _, _} = request(gw, "GET", path, token("operator-"))

    stop_gateway(gw, [client])
    assert File.read!(gw.record) == provisioned
    assert arrivals() == []
  end

  # ── Requests: one per connection, none retried ──────────────────────────

  # {status, decoded JSON} of one route operation on "chat".
  defp ops(gw, verb, token, fields) do
    body = fields |> Map.put(:route_id, "chat") |> JSON.encode!()
    {status, _headers, json} = request(gw, "POST", "/v1/ops/" <> verb, token, body)
    {status, JSON.decode!(json)}
  end

  # The same as an MCP tool call: {status, the tool's structured answer}, or the decoded
  # JSON of a reply that is no tool result.
  defp mcp(gw, tool, token, fields) do
    version = "2026-07-28"

    meta = %{
      "io.modelcontextprotocol/protocolVersion" => version,
      "io.modelcontextprotocol/clientCapabilities" => %{}
    }

    params = %{name: tool, arguments: Map.put(fields, :route_id, "chat"), _meta: meta}
    body = JSON.encode!(%{jsonrpc: "2.0", id: 1, method: "tools/call", params: params})

    extra = [
      {"accept", "application/json, text/event-stream"},
      {"MCP-Protocol-Version", version},
      {"Mcp-Method", "tools/call"},
      {"Mcp-Name", tool}
    ]

    {status, _headers, json} = request(gw, "POST", "/v1/mcp", token, body, extra)

    case JSON.decode!(json) do
      %{"id" => 1, "result" => %{"structuredContent" => answer}} -> {status, answer}
      other -> {status, other}
    end
  end

  defp chat(gw, token, text), do: request(gw, "POST", @chat, token, chat_body(text))

  defp chat_body(text) do
    messages = [%{role: "user", content: text}]
    JSON.encode!(%{model: "synthetic", stream: true, messages: messages})
  end

  # {status, headers, body} of a complete response; anything else fails the test.
  defp request(gw, method, path, token, body \\ nil, extra \\ []) do
    opts = [
      hostname: "localhost",
      mode: :passive,
      protocols: [:http1],
      transport_opts: [
        cacerts: gw.cacerts,
        verify: :verify_peer,
        versions: [:"tlsv1.3"],
        log_level: :none,
        timeout: 5_000
      ]
    ]

    headers = [
      {"authorization", "Bearer " <> token},
      {"content-type", "application/json"} | extra
    ]

    {:ok, conn} = Mint.HTTP.connect(:https, {127, 0, 0, 1}, gw.port, opts)
    {:ok, conn, ref} = Mint.HTTP.request(conn, method, path, headers, body)
    recv(conn, ref, now() + @io_ms, [])
  end

  # Mint reports `done` for a chunked body only at its terminating chunk.
  defp recv(conn, ref, deadline, acc) do
    {:ok, conn, responses} = Mint.HTTP.recv(conn, 0, max(deadline - now(), 1))
    acc = acc ++ responses

    if {:done, ref} in acc do
      Mint.HTTP.close(conn)
      [status] = for {:status, ^ref, status} <- acc, do: status
      headers = Enum.concat(for({:headers, ^ref, headers} <- acc, do: headers))
      {status, headers, for({:data, ^ref, data} <- acc, into: "", do: data)}
    else
      recv(conn, ref, deadline, acc)
    end
  end

  # Another digest of the valid form.
  defp tamper(<<first, rest::binary>>), do: <<if(first == ?0, do: ?1, else: ?0), rest::binary>>

  # A token68 of a kind prefix and 128 random bits in hex.
  defp token(kind), do: kind <> Base.encode16(:crypto.strong_rand_bytes(16), case: :lower)
  defp hex(bin), do: Base.encode16(:crypto.hash(:sha256, bin), case: :lower)

  # ── Boot directory, store, upstreams and child VM ───────────────────────

  defp start_gateway(tmp, tokens) do
    # A child that dies early must become a failed assertion, not this process's exit.
    Process.flag(:trap_exit, true)
    sandbox = dir(tmp, "sbx")
    [boot, store] = for name <- ["boot", "store"], do: dir(sandbox, name)
    peer = dir(tmp, "peer")

    digests = Enum.flat_map(tokens, fn {who, t} -> ["--#{who}-token-sha256", hex(t)] end)
    generate([boot, "local", "--peer-dir", peer | digests])
    ports = Map.new(["a", "b"], &{&1, start_upstream(&1, peer)})
    manifest_sha256 = localize(boot, store, ports)

    :ok = FileStore.provision(store, "local", revision())
    child = start_child(tmp, sandbox, manifest_sha256)
    child = pump(child, &(ready_port(&1) != nil or exited?(&1)))
    port = ready_port(child) || flunk("not ready: #{child.out} #{File.read!(child.stderr)}")
    [{:Certificate, ca}] = pem(boot, "fixture-ca.pem")

    %{child: child, port: port, cacerts: [ca], record: Path.join(store, FileStore.main_name())}
  end

  # Ends the child and both upstreams, then searches the child's complete output for each
  # token and its digest, in hex and as the 32 raw bytes that the authenticator holds.
  defp stop_gateway(gw, tokens) do
    Port.command(gw.child.port, "stop\n")
    child = pump(gw.child, &exited?/1)
    Port.close(child.port)
    stderr = File.read!(child.stderr)
    for id <- ["a", "b"], do: :ok = stop_supervised({:upstream, id})

    raw = Enum.map(tokens, &:crypto.hash(:sha256, &1))

    for text <- tokens ++ Enum.map(tokens, &hex/1) do
      # Control: the scan finds text that is split across lines.
      {head, tail} = String.split_at(text, 16)
      assert leaked?("x" <> head <> "\n  " <> tail, text)
    end

    for secret <- tokens ++ Enum.map(tokens, &hex/1) ++ raw do
      # Controls: it finds the bytes as they are, an inspected binary, the same wrapped, and
      # Erlang's and Elixir's byte lists.
      shown = inspect(secret, binaries: :as_binaries, limit: :infinity)
      list = inspect(:binary.bin_to_list(secret), charlists: :as_lists, limit: :infinity)
      erlang = IO.iodata_to_binary(:io_lib.format("~w", [secret]))

      for form <- [secret, shown, String.replace(shown, ", ", ",\n  "), list, erlang],
          do: assert(leaked?(<<255, 0>> <> "x " <> form <> " y", secret))

      refute leaked?(child.out, secret)
      refute leaked?(stderr, secret)
    end

    # `pump/2` also returns at its deadline: without `eof` the scan saw partial output.
    assert exited?(child)
    assert child.status == 0, child.out
    assert String.ends_with?(child.out, @prefix <> "stopped\n"), child.out
    assert String.contains?(stderr, @prefix <> "stderr open\n")
  end

  defp dir(parent, name) do
    path = Path.join(parent, name)
    File.mkdir!(path)
    File.chmod!(path, 0o700)
    path
  end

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

  defp revision do
    Revision.new!(
      route_id: "chat",
      rev: 1,
      deployments: ["a", "b"],
      preferred: "a",
      fallback_on_refusal: false,
      deadline_ms: 10_000,
      max_attempts: 1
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
      plug: {Upstream, {self(), id, events(id)}},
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

  # The deployment's own complete answer.
  defp events(id) do
    choices = [
      %{index: 0, delta: %{content: "from " <> id}, finish_reason: nil},
      %{index: 0, delta: %{}, finish_reason: "stop"}
    ]

    chunks =
      for choice <- choices do
        data = %{id: "synthetic", object: "chat.completion.chunk", choices: [choice]}
        "data: " <> JSON.encode!(data) <> "\n\n"
      end

    chunks ++ ["data: [DONE]\n\n"]
  end

  defp arrivals do
    receive do
      message when elem(message, 0) == :upstream -> [message | arrivals()]
    after
      0 -> []
    end
  end

  # `sh` only redirects the child's fd 2 to a file and execs `timeout`, which kills the
  # VM it started (and nothing else) at @hard_limit_s. Stdout stays on the port, raw.
  defp start_child(tmp, sandbox, manifest_sha256) do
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
        paths ++ ["-eval", @eval, "-extra", @child, sandbox, manifest_sha256]

    # Unset VM flag variables the runner may forward; no crash dump file.
    env =
      for(v <- ~w(ERL_AFLAGS ERL_FLAGS ERL_ZFLAGS ELIXIR_ERL_OPTIONS), do: {~c"#{v}", false}) ++
        [{~c"ERL_CRASH_DUMP_SECONDS", ~c"0"}]

    stderr = Path.join(tmp, "child.stderr")
    script = ~S(err=$1; shift; exec "$@" 2>"$err")
    args = ["-c", script, "sh", stderr | command]

    port =
      Port.open(
        {:spawn_executable, sh},
        [:binary, :exit_status, :eof, :use_stdio, args: args, env: env]
      )

    %{port: port, stderr: stderr, until: now() + @child_wait_ms, out: "", status: nil, eof: false}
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
    case Regex.run(~r/^telelem-ops-request ready ([1-9][0-9]{0,4})\n/m, child.out) do
      [_, port] -> String.to_integer(port)
      nil -> nil
    end
  end

  # Any @window consecutive bytes of the secret: as they are, or, with whitespace ignored
  # (Erlang and Elixir wrap long terms), as text or as a decimal byte list. A raw digest may
  # hold whitespace bytes, so the output is also searched unsqueezed.
  defp leaked?(out, secret) do
    squeezed = for <<c <- out>>, c not in ~c" \t\r\n", into: "", do: <<c>>

    windows = for at <- 0..(byte_size(secret) - @window), do: binary_part(secret, at, @window)
    lists = for window <- windows, do: window |> :binary.bin_to_list() |> Enum.join(",")

    :binary.match(out, windows) != :nomatch or
      :binary.match(squeezed, windows ++ lists) != :nomatch
  end

  defp now, do: System.monotonic_time(:millisecond)
end
