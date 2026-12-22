defmodule Telelem.Ops.MCP do
  @moduledoc """
  Thin MCP adapter over the route operations: three tools, `plan_route`,
  `apply_route` and `read_route`, each one call of the JSON CLI adapter
  (`Telelem.Ops.CLI.run/3`) and so of the same `Telelem.Ops.Route` handler as
  every other entry point. It holds no route logic and makes no permission
  decision.

  It implements exactly one protocol revision, `version/0` (`2026-07-28`, the
  current one when this was written), as a stateless subset of its Streamable
  HTTP transport. Sources, under https://modelcontextprotocol.io/specification/2026-07-28/:
  `basic/index`, `basic/versioning`, `basic/transports/streamable-http`,
  `server/discover` and `server/tools`; the error codes are those of its
  `schema.ts`.

      handle(headers, body, run) -> {http_status, json} | :unusable

  `headers` are the request's, names in lower case. `run` takes the CLI's argv
  and returns its `{exit_status, json}`; the caller binds the authenticated
  principal and the context into it. This module never sees a credential and
  reads no socket: `Telelem.Serve.HTTP` (its `mcp:` option) owns the endpoint,
  `Origin`, authentication, the bounded body read and the reply.

  ## Request

  The body is one JSON-RPC 2.0 request with a string or integer `id`. In this
  order, the first failure answers, and `run` has not been called:

  | Check | HTTP | Code |
  | --- | --- | --- |
  | the body is JSON | 400 | -32700 |
  | no object in it, at any depth, repeats a member name (no `id` in the answer) | 400 | -32600 |
  | one request object (no batch, notification or response) | 400 | -32600 |
  | one `MCP-Protocol-Version` header, equal to `_meta`'s `io.modelcontextprotocol/protocolVersion` if that is there | 400 | -32020 |
  | that version is `version/0` (`data` has `supported` and `requested`) | 400 | -32022 |
  | `_meta` has that version, and `io.modelcontextprotocol/clientCapabilities` as an object | 400 | -32602 |
  | one `Mcp-Method` header, equal to `method` | 400 | -32020 |
  | `method` is `server/discover`, `tools/list` or `tools/call` | 404 | -32601 |
  | `tools/list` has no `cursor` (none is ever given out) | 400 | -32602 |
  | `tools/call` has a string `name`, and an object if it has `arguments` | 400 | -32602 |
  | one `Mcp-Name` header, equal to `name` (its Base64 form is decoded) | 400 | -32020 |
  | `name` is one of the three tools | 400 | -32602 |

  Every error message names the supported version, so that a client of an
  earlier revision, whose `initialize` fails here, can show why. Other members
  of `params` and `_meta`, `clientInfo` included, are ignored.

  ## Result

  `server/discover` and `tools/list` are the same for every caller. A tool call
  runs `run` once with `arguments` as the CLI's request JSON, so an unknown or
  missing argument (`tenant_id`, say) is the CLI's `invalid`. Whatever its exit
  status, the answer is HTTP 200 with a tool result: the CLI's JSON unchanged as
  the one text item, the same object as `structuredContent`, and `isError` true
  unless the exit status is 0. A denial, a conflict and an unknown apply outcome
  are therefore results to read, not HTTP errors.

  If `run` returns anything but a documented exit status with a JSON object whose
  `ok` agrees with it, the answer is `:unusable`. An apply may have committed by
  then, so the caller must abort the response, not report a failure; the same
  holds if `run` raises, which is not contained here. Nothing is retried.

  ## Not implemented

  Earlier revisions (`initialize`, sessions, GET streams), SSE responses,
  notifications, subscriptions, pagination, output schemas, the OAuth
  authorization framework (the endpoint takes the listener's bearer tokens) and
  the rate limit that the revision asks of servers. `Accept` and `Content-Type`
  are not checked; the answer is always `application/json`.
  """

  @version "2026-07-28"
  # The version is `mix.exs`'s; a test compares them.
  @server_info %{name: "telelem", version: "0.1.0"}

  @meta_version "io.modelcontextprotocol/protocolVersion"
  @meta_capabilities "io.modelcontextprotocol/clientCapabilities"
  @meta_server_info "io.modelcontextprotocol/serverInfo"

  @parse_error -32700
  @invalid_request -32600
  @method_not_found -32601
  @invalid_params -32602
  @header_mismatch -32020
  @unsupported_version -32022

  # Tool name to CLI verb, and the CLI's documented exit statuses.
  @verbs %{"plan_route" => "plan", "apply_route" => "apply", "read_route" => "read"}
  @exits [0, 1, 2, 3, 4, 5, 69, 70]

  @instructions """
  Changes which deployment a route prefers. Read the route, plan the change against \
  the revision you read, then apply it with the same arguments and the plan's digest. \
  If the outcome of an apply is unknown, or no complete reply came back, do not apply \
  again: read the route and compare last_plan_digest with the plan's digest.\
  """

  # The tools' arguments: the CLI's request fields.
  @route_id %{type: "string", description: "The route's ID."}
  @expected_rev %{
    type: "integer",
    minimum: 1,
    description: "The revision this change is based on, as read."
  }
  @preferred %{
    type: "string",
    description: "The deployment to prefer, one of the route's own."
  }
  @plan_digest %{
    type: "string",
    description: "The plan_digest that plan_route returned for these arguments."
  }

  # In a fixed order, as the specification asks.
  @tools [
    %{
      name: "plan_route",
      title: "Plan a route change",
      description:
        "Proposes preferring another deployment and returns the proposed revision and its " <>
          "plan_digest. Writes nothing.",
      inputSchema: %{
        type: "object",
        properties: %{
          route_id: @route_id,
          expected_rev: @expected_rev,
          preferred: @preferred
        },
        required: ["route_id", "expected_rev", "preferred"],
        additionalProperties: false
      },
      annotations: %{readOnlyHint: true, openWorldHint: false}
    },
    %{
      name: "apply_route",
      title: "Apply a planned route change",
      description:
        "Applies a plan if the route is still at expected_rev. Later requests use the new " <>
          "revision. On apply_outcome_unknown, or without a complete reply, the change may " <>
          "have been made: call read_route and compare last_plan_digest; do not repeat it.",
      inputSchema: %{
        type: "object",
        properties: %{
          route_id: @route_id,
          expected_rev: @expected_rev,
          preferred: @preferred,
          plan_digest: @plan_digest
        },
        required: ["route_id", "expected_rev", "preferred", "plan_digest"],
        additionalProperties: false
      },
      annotations: %{
        readOnlyHint: false,
        destructiveHint: true,
        idempotentHint: false,
        openWorldHint: false
      }
    },
    %{
      name: "read_route",
      title: "Read a route",
      description: "Returns the route's effective revision and last_plan_digest.",
      inputSchema: %{
        type: "object",
        properties: %{route_id: @route_id},
        required: ["route_id"],
        additionalProperties: false
      },
      annotations: %{readOnlyHint: true, openWorldHint: false}
    }
  ]

  @type run :: ([String.t()] -> {non_neg_integer(), String.t()})

  @doc "The one MCP protocol revision this adapter speaks."
  @spec version() :: String.t()
  def version, do: @version

  @doc "Answers one message of an authenticated caller. See the moduledoc."
  @spec handle([{binary(), binary()}], binary(), run()) ::
          {200 | 400 | 404, String.t()} | :unusable
  def handle(headers, body, run)
      when is_list(headers) and is_binary(body) and is_function(run, 1) do
    case decode(body) do
      {:ok, %{"jsonrpc" => "2.0", "id" => id, "method" => method} = message}
      when (is_binary(id) or is_integer(id)) and is_binary(method) ->
        headers |> answer(method, message["params"], run) |> reply(id)

      {:ok, message} ->
        reply(error(400, @invalid_request, "Not one JSON-RPC 2.0 request"), id(message))

      {:error, :repeated_name} ->
        reply(error(400, @invalid_request, "An object repeats a member name"), nil)

      {:error, _reason} ->
        reply(error(400, @parse_error, "Not valid JSON"), nil)
    end
  end

  # `JSON.decode/1` silently keeps one of any repeated members. Another reader of the same
  # bytes may keep the other one, and so see another method, tool or argument than the
  # headers were compared with. Names are compared decoded, before anything else is.
  defp decode(body) do
    push = fn name, value, acc ->
      if List.keymember?(acc, name, 0), do: throw(:repeated_name), else: [{name, value} | acc]
    end

    with {:ok, _message} = decoded <- JSON.decode(body) do
      _ = JSON.decode(body, :ok, object_push: push)
      decoded
    end
  catch
    :throw, :repeated_name -> {:error, :repeated_name}
  end

  defp id(%{"id" => id}) when is_binary(id) or is_integer(id), do: id
  defp id(_message), do: nil

  # `params` is a map from here on: only a map has the `_meta` that passes.
  defp answer(headers, method, params, run) do
    with :ok <- version(headers, meta(params)),
         :ok <- mirrored(headers, "mcp-method", method),
         do: call(method, params, headers, run)
  end

  defp meta(%{"_meta" => %{} = meta}), do: meta
  defp meta(_params), do: %{}

  # ── Request metadata ────────────────────────────────────────────────────

  defp version(headers, meta) do
    declared = Map.get(meta, @meta_version)

    case values(headers, "mcp-protocol-version") do
      [@version] when declared == @version -> capabilities(meta)
      [@version] when declared == nil -> error(400, @invalid_params, "No version in _meta")
      [other] when declared in [nil, other] -> unsupported(other)
      _ -> mismatch("mcp-protocol-version")
    end
  end

  defp capabilities(meta) do
    if is_map(Map.get(meta, @meta_capabilities)),
      do: :ok,
      else: error(400, @invalid_params, "No clientCapabilities object in _meta")
  end

  # The specification requires `requested`; bytes that JSON cannot carry are a
  # malformed header.
  defp unsupported(requested) do
    if String.valid?(requested) do
      data = %{supported: [@version], requested: requested}
      {:error, status, error} = error(400, @unsupported_version, "Unsupported protocol version")
      {:error, status, Map.put(error, :data, data)}
    else
      mismatch("mcp-protocol-version")
    end
  end

  defp mirrored(headers, name, want) do
    case values(headers, name) do
      [value] -> if decoded(name, value) == want, do: :ok, else: mismatch(name)
      _ -> mismatch(name)
    end
  end

  # Of the headers read here, only `Mcp-Name` may carry the Base64 form.
  defp decoded("mcp-name", "=?base64?" <> rest = value) do
    size = byte_size(rest) - 2

    with <<encoded::binary-size(^size), "?=">> <- rest,
         {:ok, plain} <- Base.decode64(encoded) do
      plain
    else
      _ -> value
    end
  end

  defp decoded(_name, value), do: value

  defp values(headers, name), do: for({^name, value} <- headers, do: value)

  # ── Methods ─────────────────────────────────────────────────────────────

  defp call("server/discover", _params, _headers, _run) do
    cacheable(%{
      supportedVersions: [@version],
      capabilities: %{tools: %{}},
      instructions: @instructions
    })
  end

  defp call("tools/list", params, _headers, _run) do
    if Map.has_key?(params, "cursor"),
      do: error(400, @invalid_params, "Unknown cursor"),
      else: cacheable(%{tools: @tools})
  end

  defp call("tools/call", params, headers, run) do
    name = Map.get(params, "name")
    arguments = Map.get(params, "arguments", %{})

    with true <- is_binary(name) and is_map(arguments),
         :ok <- mirrored(headers, "mcp-name", name),
         {:ok, verb} <- Map.fetch(@verbs, name) do
      tool(run.([verb, JSON.encode!(arguments)]))
    else
      false -> error(400, @invalid_params, "Not a tool name with an arguments object")
      :error -> error(400, @invalid_params, "Unknown tool")
      {:error, _status, _error} = error -> error
    end
  end

  defp call(_method, _params, _headers, _run),
    do: error(404, @method_not_found, "Method not found")

  defp tool({exit, json}) when exit in @exits and is_binary(json) do
    case JSON.decode(json) do
      {:ok, %{"ok" => ok} = answer} when ok == (exit == 0) ->
        content = [%{type: "text", text: json}]
        result(%{content: content, structuredContent: answer, isError: exit != 0})

      _ ->
        :unusable
    end
  end

  defp tool(_other), do: :unusable

  # ── Messages ────────────────────────────────────────────────────────────

  # Never fresh, never shared: nothing here is worth a stale answer.
  defp cacheable(fields), do: result(Map.merge(fields, %{ttlMs: 0, cacheScope: "private"}))

  defp result(fields) do
    meta = %{@meta_server_info => @server_info}
    {:result, Map.merge(fields, %{resultType: "complete", _meta: meta})}
  end

  defp mismatch(header),
    do: error(400, @header_mismatch, "Header mismatch: #{header} is not once there and equal")

  defp error(status, code, what) do
    {:error, status, %{code: code, message: "#{what}. This server speaks MCP #{@version} only."}}
  end

  defp reply({:result, result}, id),
    do: {200, JSON.encode!(%{jsonrpc: "2.0", id: id, result: result})}

  defp reply({:error, status, error}, nil),
    do: {status, JSON.encode!(%{jsonrpc: "2.0", error: error})}

  defp reply({:error, status, error}, id),
    do: {status, JSON.encode!(%{jsonrpc: "2.0", id: id, error: error})}

  defp reply(:unusable, _id), do: :unusable
end
