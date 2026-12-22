defmodule Telelem.Ops.MCPTest do
  @moduledoc """
  `Telelem.Ops.MCP.handle/3` alone: no conn, no socket, no credential. The endpoint around
  it (origin, authentication, the body read, aborts) is in `http_test.exs`.

  Messages are written as an MCP client of revision 2026-07-28 would send them, with the
  revision, header names and error codes spelled out here rather than read from the module.
  No MCP client or SDK is used, so this is not evidence of interoperability with one.

      scripts/mix test test/telelem/ops/mcp_test.exs --seed 0
  """
  use ExUnit.Case, async: true

  alias Telelem.Ops.{CLI, Context, MCP, MemoryStore}
  alias Telelem.Route.Revision
  alias Telelem.Sandbox.Principal

  @version "2026-07-28"
  @meta %{
    "io.modelcontextprotocol/protocolVersion" => @version,
    "io.modelcontextprotocol/clientCapabilities" => %{},
    "io.modelcontextprotocol/clientInfo" => %{"name" => "test", "version" => "1"}
  }
  @read %{"route_id" => "chat"}

  test "discover and list: one revision, tools only, three tools in a fixed order" do
    assert MCP.version() == @version
    assert {200, reply} = request("server/discover", %{})
    assert %{"jsonrpc" => "2.0", "id" => 1, "result" => found} = reply
    assert %{"supportedVersions" => [@version], "capabilities" => caps} = found
    assert caps == %{"tools" => %{}}
    assert is_binary(found["instructions"])

    assert {200, %{"result" => %{"tools" => tools} = listed}} = request("tools/list", %{})
    assert Enum.map(tools, & &1["name"]) == ["plan_route", "apply_route", "read_route"]
    hints = for t <- tools, do: t["annotations"]["readOnlyHint"]
    assert hints == [true, false, true]
    refute Map.has_key?(listed, "nextCursor")

    vsn = List.to_string(Application.spec(:telelem, :vsn))

    for result <- [found, listed] do
      assert %{"resultType" => "complete", "ttlMs" => 0, "cacheScope" => "private"} = result
      info = result["_meta"]["io.modelcontextprotocol/serverInfo"]
      assert info == %{"name" => "telelem", "version" => vsn}
    end

    refute_received {:run, _}
  end

  test "each tool schema names exactly the fields its CLI verb requires" do
    {:ok, store} = start_supervised(MemoryStore)
    {200, %{"result" => %{"tools" => tools}}} = request("tools/list", %{})
    values = %{"route_id" => "x", "expected_rev" => 1, "preferred" => "b", "plan_digest" => "d"}

    for %{"name" => name, "inputSchema" => schema} <- tools do
      fields = schema["required"]
      assert %{"type" => "object", "additionalProperties" => false} = schema
      assert Enum.sort(fields) == Enum.sort(Map.keys(schema["properties"]))
      full = Map.take(values, fields)

      for field <- fields do
        answer = tool!(name, Map.delete(full, field), cli(store))
        assert %{"error" => "invalid", "field" => ^field, "reason" => "missing_field"} = answer
      end

      answer = tool!(name, Map.put(full, "tenant_id", "local"), cli(store))
      assert %{"error" => "invalid", "reason" => "unknown_field"} = answer
      # Control: with exactly those fields the request is understood.
      answer = tool!(name, full, cli(store))
      refute answer["reason"] in ["missing_field", "unknown_field"]
    end
  end

  test "a message that is not one request is refused; the handler is not called" do
    good = message("tools/call", %{"name" => "read_route", "arguments" => @read})

    for {body, code, id} <- [
          {"", -32700, nil},
          {"{", -32700, nil},
          {<<?", 255, ?">>, -32700, nil},
          {"[]", -32600, nil},
          {JSON.encode!([good]), -32600, nil},
          {"1", -32600, nil},
          {JSON.encode!(Map.delete(good, "jsonrpc")), -32600, 1},
          {JSON.encode!(%{good | "jsonrpc" => "1.0"}), -32600, 1},
          {JSON.encode!(%{good | "method" => 7}), -32600, 1},
          # A notification, a null or fractional id, and a response.
          {JSON.encode!(Map.delete(good, "id")), -32600, nil},
          {JSON.encode!(%{good | "id" => nil}), -32600, nil},
          {JSON.encode!(%{good | "id" => 1.5}), -32600, nil},
          {~s({"jsonrpc":"2.0","id":1,"result":{}}), -32600, 1}
        ] do
      assert {400, reply} = handle(headers("tools/call", "read_route"), body)
      assert %{"jsonrpc" => "2.0", "error" => %{"code" => ^code}} = reply, inspect(body)
      assert Map.fetch(reply, "id") == if(id, do: {:ok, id}, else: :error), inspect(body)
    end

    refute_received {:run, _}

    # Control: the message they are made from, with either kind of id.
    for id <- [1, "a-1", 0, -5] do
      body = JSON.encode!(%{good | "id" => id})
      assert {200, %{"id" => ^id}} = handle(headers("tools/call", "read_route"), body)
      assert_received {:run, ["read", _]}
    end
  end

  test "a repeated member name at any depth is refused before the headers are compared" do
    call = %{"name" => "read_route", "arguments" => @read}
    good = JSON.encode!(message("tools/call", call))
    ok = headers("tools/call", "read_route")
    version = ~s("io.modelcontextprotocol/protocolVersion":"#{@version}")

    for {member, other} <- [
          {~s("jsonrpc":"2.0"), ~s("jsonrpc":"2.0")},
          {~s("id":1), ~s("id":2)},
          {~s("method":"tools/call"), ~s("method":"tools/list")},
          {~s("name":"read_route"), ~s("name":"apply_route")},
          # The same name, written with an escape.
          {~s("name":"read_route"), ~S("n\u0061me":"apply_route")},
          {version, version},
          {~s("route_id":"chat"), ~s("route_id":"other")}
        ],
        pair <- [member <> "," <> other, other <> "," <> member],
        # Headers that match one reading of the body, and headers that match none.
        headers <- [ok, headers("tools/list"), []] do
      assert [before, rest] = String.split(good, member)
      assert {400, reply} = handle(headers, before <> pair <> rest)
      assert %{"error" => %{"code" => -32600, "message" => message}} = reply, pair
      assert message =~ "repeats a member name"
      refute Map.has_key?(reply, "id")
    end

    refute_received {:run, _}

    # Control: the unchanged message, where two different objects each have a "name".
    assert length(String.split(good, ~s("name":))) == 3
    assert {200, _} = handle(ok, good)
    assert_received {:run, ["read", ~s({"route_id":"chat"})]}
  end

  test "version, metadata, headers, method and tool are checked before the handler" do
    call = %{"name" => "read_route", "arguments" => @read}
    ok = headers("tools/call", "read_route")
    version = "io.modelcontextprotocol/protocolVersion"
    caps = "io.modelcontextprotocol/clientCapabilities"
    put = fn name, value -> List.keystore(ok, name, 0, {name, value}) end
    drop = fn name -> List.keydelete(ok, name, 0) end
    meta = fn meta -> Map.put(call, "_meta", meta) end
    old = "2025-11-25"
    encoded = "=?base64?" <> Base.encode64("plan_route") <> "?="

    for {headers, method, params, status, code} <- [
          # The version header: absent, repeated, not the body's.
          {drop.("mcp-protocol-version"), "tools/call", call, 400, -32020},
          {[{"mcp-protocol-version", @version} | ok], "tools/call", call, 400, -32020},
          {put.("mcp-protocol-version", old), "tools/call", call, 400, -32020},
          {ok, "tools/call", meta.(%{@meta | version => old}), 400, -32020},
          {put.("mcp-protocol-version", <<255>>), "tools/call", meta.(%{}), 400, -32020},
          # Metadata that the revision requires.
          {ok, "tools/call", meta.(Map.delete(@meta, version)), 400, -32602},
          {ok, "tools/call", meta.(Map.delete(@meta, caps)), 400, -32602},
          {ok, "tools/call", meta.(%{@meta | caps => []}), 400, -32602},
          {ok, "tools/call", meta.([]), 400, -32602},
          # The mirrored method and name.
          {drop.("mcp-method"), "tools/call", call, 400, -32020},
          {put.("mcp-method", "tools/list"), "tools/call", call, 400, -32020},
          {[{"mcp-method", "tools/call"} | ok], "tools/call", call, 400, -32020},
          {drop.("mcp-name"), "tools/call", call, 400, -32020},
          {put.("mcp-name", "plan_route"), "tools/call", call, 400, -32020},
          {put.("mcp-name", encoded), "tools/call", call, 400, -32020},
          {put.("mcp-name", "=?base64?*?="), "tools/call", call, 400, -32020},
          {put.("mcp-name", "=?base64?="), "tools/call", call, 400, -32020},
          # Methods that are not offered, those of other revisions included.
          {headers("initialize"), "initialize", %{}, 404, -32601},
          {headers("ping"), "ping", %{}, 404, -32601},
          {headers("resources/list"), "resources/list", %{}, 404, -32601},
          # Parameters.
          {headers("tools/list"), "tools/list", %{"cursor" => "x"}, 400, -32602},
          {ok, "tools/call", %{"arguments" => @read}, 400, -32602},
          {ok, "tools/call", %{call | "name" => 1}, 400, -32602},
          {ok, "tools/call", %{call | "arguments" => [1]}, 400, -32602},
          {ok, "tools/call", %{call | "arguments" => nil}, 400, -32602},
          {put.("mcp-name", "nope"), "tools/call", %{call | "name" => "nope"}, 400, -32602}
        ] do
      assert {^status, reply} = handle(headers, JSON.encode!(message(method, params)))
      assert %{"id" => 1, "error" => error} = reply
      assert error["code"] == code, inspect({headers, params})
      assert error["message"] =~ @version
      refute Map.has_key?(reply, "result")
    end

    # Params that are no object, or none at all.
    for params <- [nil, [], "x"] do
      body = JSON.encode!(%{message("tools/call", call) | "params" => params})
      assert {400, %{"error" => %{"code" => -32602}}} = handle(ok, body)
    end

    # Another revision, named alike in both places or in the header alone.
    for meta <- [%{@meta | version => old}, %{}] do
      body = JSON.encode!(message("tools/call", Map.put(call, "_meta", meta)))
      assert {400, %{"error" => error}} = handle(put.("mcp-protocol-version", old), body)
      assert %{"code" => -32022, "data" => data} = error
      assert data == %{"supported" => [@version], "requested" => old}
    end

    refute_received {:run, _}

    # Controls: the unchanged call, and the name in its Base64 form.
    for name <- ["read_route", "=?base64?" <> Base.encode64("read_route") <> "?="] do
      assert {200, _} = handle(put.("mcp-name", name), JSON.encode!(message("tools/call", call)))
      assert_received {:run, ["read", ~s({"route_id":"chat"})]}
    end
  end

  test "a tool call runs its verb once and carries the answer unchanged for every exit status" do
    for {tool, verb} <- [
          {"plan_route", "plan"},
          {"apply_route", "apply"},
          {"read_route", "read"}
        ],
        exit <- [0, 1, 2, 3, 4, 5, 69, 70] do
      json = ~s({"z":1, "ok":#{exit == 0},"a":"é"})
      params = %{"name" => tool, "arguments" => @read, "tenant_id" => "other"}
      run = fn _argv -> {exit, json} end
      assert {200, %{"result" => result}} = request("tools/call", params, run)
      assert_received {:run, [^verb, ~s({"route_id":"chat"})]}
      refute_received {:run, _}
      assert result["content"] == [%{"type" => "text", "text" => json}]
      assert result["structuredContent"] == %{"z" => 1, "ok" => exit == 0, "a" => "é"}
      assert result["isError"] == (exit != 0)
      assert result["resultType"] == "complete"
    end

    # No arguments at all are an empty object: the CLI says what is missing.
    assert {200, _} = request("tools/call", %{"name" => "read_route"})
    assert_received {:run, ["read", "{}"]}
  end

  test "an undocumented handler answer is unusable; a raise is not contained" do
    params = %{"name" => "apply_route", "arguments" => @read}

    for answer <- [
          :ok,
          {99, ~s({"ok":false})},
          {"0", ~s({"ok":true})},
          {0, nil},
          {0, ""},
          {0, "[]"},
          {0, "{}"},
          {0, ~s({"ok":false})},
          {5, ~s({"ok":true})}
        ] do
      body = JSON.encode!(message("tools/call", params))
      headers = headers("tools/call", "apply_route")
      assert MCP.handle(headers, body, fn _ -> answer end) == :unusable, inspect(answer)
      assert_raise RuntimeError, fn -> MCP.handle(headers, body, fn _ -> raise "boom" end) end
    end
  end

  test "real CLI: plan over MCP, apply through the CLI, read over MCP; bad applies conflict" do
    {:ok, store} = start_supervised(MemoryStore)
    :ok = MemoryStore.seed(store, "local", revision())
    run = cli(store)
    edit = %{"route_id" => "chat", "expected_rev" => 1, "preferred" => "b"}

    assert %{"ok" => true, "plan_digest" => digest} = tool!("plan_route", edit, run)
    apply = Map.put(edit, "plan_digest", digest)
    tampered = %{apply | "plan_digest" => String.duplicate("0", 64)}
    assert %{"error" => "conflict"} = tool!("apply_route", tampered, run)
    assert %{"effective_revision" => %{"rev" => 1}} = tool!("read_route", @read, run)

    assert {0, _} = run.(["apply", JSON.encode!(apply)])
    {0, json} = run.(["read", JSON.encode!(@read)])
    read = tool!("read_route", @read, run)
    assert read == JSON.decode!(json)
    assert %{"effective_revision" => %{"rev" => 2, "preferred" => "b"}} = read
    assert read["last_plan_digest"] == digest

    assert %{"error" => "conflict", "reason" => "stale_revision"} =
             tool!("apply_route", apply, run)

    assert tool!("read_route", @read, run) == read

    # Applying over MCP too.
    back = %{edit | "expected_rev" => 2, "preferred" => "a"}
    assert %{"plan_digest" => digest} = tool!("plan_route", back, run)

    assert %{"ok" => true, "effective_revision" => %{"rev" => 3}} =
             tool!("apply_route", Map.put(back, "plan_digest", digest), run)
  end

  # ── helpers ─────────────────────────────────────────────────────────────

  defp headers(method, name \\ nil) do
    [
      {"authorization", "Bearer unused"},
      {"mcp-protocol-version", @version},
      {"mcp-method", method}
    ] ++ if(name, do: [{"mcp-name", name}], else: [])
  end

  defp message(method, params) do
    params = Map.put_new(params, "_meta", @meta)
    %{"jsonrpc" => "2.0", "id" => 1, "method" => method, "params" => params}
  end

  defp request(method, params, run \\ &ok/1),
    do: handle(headers(method, params["name"]), JSON.encode!(message(method, params)), run)

  # Reports each handler call, then answers with `run`.
  defp handle(headers, body, run \\ &ok/1) do
    test = self()

    counted = fn argv ->
      send(test, {:run, argv})
      run.(argv)
    end

    {status, json} = MCP.handle(headers, body, counted)
    {status, JSON.decode!(json)}
  end

  defp ok(_argv), do: {0, ~s({"ok":true})}

  # The structured answer of one tool call.
  defp tool!(name, arguments, run) do
    params = %{"name" => name, "arguments" => arguments}
    assert {200, %{"result" => result}} = request("tools/call", params, run)
    assert result["isError"] != result["structuredContent"]["ok"]
    result["structuredContent"]
  end

  defp cli(store) do
    {:ok, principal} = Principal.new("local", "operator", :sandbox, [:route_read, :route_write])
    context = %Context{mode: :sandbox, store: {MemoryStore, store}, revisions: Revision}
    fn argv -> CLI.run(argv, principal, context) end
  end

  defp revision do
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
end
