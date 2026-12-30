defmodule Telelem.Serve.HTTP.Aborted do
  @moduledoc """
  Raised by `Telelem.Serve.HTTP` to end a response that must not be
  completed and must not get a status or any second write. Always a fresh
  struct with this fixed message; it carries no request, conn, reason or
  disposition data.
  """
  defexception message: "telelem response aborted"
end

defmodule Telelem.Serve.HTTP.Opts do
  @moduledoc """
  Validated `Telelem.Serve.HTTP` plug options (from `Telelem.Serve.HTTP.init/1`).
  `Inspect` shows only the path: these options can appear in a host's
  diagnostics (for example Bandit's error-log metadata names the plug and its
  options).

  `max_body` is the larger of the ingress's two bounds, for a check before the route is
  known. `bodies` is the `Primary.Config`'s `Telelem.Wire.BodyBudget`, or `nil`, which only
  tests have: then no request's memory is counted.

  `at_limit` is `nil` (the default) or, when given at `init/1`, the
  `Telelem.Serve.AtLimit` in which requests are counted that are refused because the
  gateway is full.

  `receipts` is `nil` (the default: no receipt read) or, when opted in at
  `init/1`, `%{prefix: prefix, store: pid}` with the exact `store` pid of
  the `Primary.Config`, confirmed once by `Producer.binding/2`.

  `ops` is `nil` (the default: no route operations) or, when opted in at
  `init/1`, the path prefix of the three operations. It names no store and no
  credential: both are the `Primary.Config`'s own ingress.

  `mcp` is `nil` (the default: no MCP endpoint) or, when opted in at `init/1`,
  the endpoint's exact path. It names no store or credential either.

  `ui` is `nil` (the default: no page) or, when opted in at `init/1`, the exact
  path of the static operator page.
  """
  @enforce_keys [:primary, :path, :requester, :max_body]
  @derive {Inspect, only: [:path]}
  defstruct @enforce_keys ++
              [bodies: nil, at_limit: nil, receipts: nil, ops: nil, mcp: nil, ui: nil]

  @type t :: %__MODULE__{
          primary: Telelem.Serve.Primary.Config.t(),
          path: String.t(),
          requester: keyword(),
          max_body: pos_integer(),
          bodies: nil | pid(),
          at_limit: nil | Telelem.Serve.AtLimit.t(),
          receipts: nil | %{prefix: String.t(), store: pid()},
          ops: nil | String.t(),
          mcp: nil | String.t(),
          ui: nil | String.t()
        }
end

defmodule Telelem.Serve.HTTP.Writer do
  @moduledoc """
  The `Telelem.Serve.Requester.Writer` that `Telelem.Serve.HTTP` hands to
  `Telelem.Serve.Requester.run/5`. Its state is only the request's slot key;
  the conn it writes with is always the latest one in that slot (the body
  read may have replaced the conn the request started with), and every conn
  it gets back is put there. See `Telelem.Serve.HTTP`.

    * `header/2`: once. The call is counted first; then the request id must
      be a `Telelem.Sandbox.Id` (`[A-Za-z0-9_-]{1,64}`), else
      `{:error, :request_id}` with nothing sent (the counted call makes the
      adapter abort; no status, body or replacement response follows).
      Then a fresh header set owned by the adapter (the stream headers plus
      exactly one `x-telelem-rid: <request id>`), no `before_send` hooks and
      no response cookies, and `Plug.Conn.send_chunked(conn, 200)`.
      `{:ok, key}` only for a returned conn in state `:chunked` with status
      200.
    * `chunk/2`: only after a successful header and no failed call, only a
      non-empty binary (never the empty terminator chunk), one
      `Plug.Conn.chunk/2`. `{:ok, key}` only for a returned conn still in
      state `:chunked`.

  A raise, throw or exit from Plug or the server adapter is not caught here:
  `Telelem.Serve.Requester` treats it as unconfirmed. Every call is counted
  in the slot *before* its effect, so the adapter can tell an invoked call
  from a successful one whatever the call did.
  """
  @behaviour Telelem.Serve.Requester.Writer

  alias Telelem.Sandbox.Id
  alias Telelem.Serve.HTTP

  @impl true
  def header(key, request_id) do
    case HTTP.slot_begin(key) do
      # Already counted, so an invalid id is an invoked call that sent nothing.
      {:ok, %{header: :not_called, calls: 1} = slot} ->
        if Id.valid?(request_id),
          do: send_header(key, slot, request_id),
          else: {:error, :request_id}

      _ ->
        {:error, :state}
    end
  end

  defp send_header(key, slot, request_id) do
    HTTP.slot_put(key, %{slot | header: :called})
    conn = Plug.Conn.send_chunked(HTTP.stream_conn(slot, request_id), 200)

    # Pinned Plug 1.21.0: `send_chunked/2` returns a conn or raises (also for any
    # adapter reply but `{:ok, _, _}`), which Requester treats as unconfirmed.
    case conn do
      %Plug.Conn{state: :chunked, status: 200} ->
        HTTP.slot_put(key, %{slot | conn: conn, header: :ok, ok_calls: 1})
        {:ok, key}

      %Plug.Conn{} ->
        HTTP.slot_put(key, %{slot | conn: conn, header: :called})
        {:error, :not_chunked}
    end
  end

  @impl true
  def chunk(key, bytes) do
    case HTTP.slot_begin(key) do
      # `calls` was just incremented: every earlier call succeeded.
      {:ok, %{header: :ok, calls: c, ok_calls: ok} = slot}
      when c == ok + 1 and is_binary(bytes) and byte_size(bytes) > 0 ->
        # Pinned Plug 1.21.0: `{:ok, conn}` keeps state `:chunked`; an adapter
        # reply of another shape raises (CaseClauseError), which Requester
        # treats as unconfirmed.
        case Plug.Conn.chunk(slot.conn, bytes) do
          {:ok, %Plug.Conn{state: :chunked} = conn} ->
            HTTP.slot_put(key, %{slot | conn: conn, ok_calls: ok + 1})
            {:ok, key}

          {:error, _} ->
            {:error, :write}
        end

      _ ->
        {:error, :state}
    end
  end
end

defmodule Telelem.Serve.HTTP do
  @moduledoc """
  W2e: listener-free Plug adapter for the one primary route. It turns one
  `Plug.Conn` into **one** `Telelem.Serve.Requester.run/5` in the calling
  process (the response owner: the process that owns the conn) and ends the
  response from the returned disposition. It opens no socket and starts no
  listener; the server (Bandit in production, a fake in tests) owns those.

      init(primary: %Primary.Config{}, path: "/v1/chat/completions", requester: [])
      init(..., receipts: "/v1/receipts")   # opt-in receipt read; see below
      init(..., ops: "/v1/ops")             # opt-in route operations; see below
      init(..., mcp: "/v1/mcp")             # opt-in MCP endpoint; see below
      init(..., ops: "/v1/ops", ui: "/v1/ui")   # opt-in page; see below
      call(conn, opts) -> conn   # or raises Telelem.Serve.HTTP.Aborted

  `path` must be normalized: `/`-separated segments of `A-Z a-z 0-9 - . _ ~`,
  no empty, `.` or `..` segment, no trailing slash. `requester` is passed to
  `Requester.run/5` as its options (`:controller`, `:observer`,
  `:stream_grace_ms`, `:observe_ms`; Requester validates the values).

  ## Receipt read (opt-in, disabled by default)

  Without `:receipts` there is no receipt route: its paths are `:not_found`
  like any unknown path. With `receipts: prefix` (normalized like `path`, and not
  overlapping it: not equal, and neither under the other) `init/1` also
  confirms, once, with `Telelem.Receipts.Producer.binding/2` (ETS reads, no
  message) that the config's producer is the canonical handle of exactly the
  config's `store` pid in mode `:sandbox`, else `ArgumentError`. Only that pid
  is retained; it is never re-resolved, rediscovered or retried.

  A request whose raw `request_path` is byte-for-byte `prefix <> "/" <>
  segment`, with one non-empty segment and no further `/` (never decoded;
  `path_info`, path params and the query are not used), is the receipt
  route. After the HTTP/1.1 check, in this order (the first failing check
  answers; `Requester.run/5`, the body reader and the writer are never used;
  no body byte is read):

    1. `conn.method` is exactly `"GET"`, else `:method_not_allowed` with
       `allow: GET` (`fixed_headers(code, :receipt)`).
    2. No `expect` header, else `:expectation_failed`; no
       `transfer-encoding` header, else `:bad_request`.
    3. `content-length` absent, or exactly one value of 1 to 16 ASCII digits
       that is zero; anything else (nonzero, repeated, longer) `:bad_request`.
    4. Exactly one `authorization` header, else `:unauthenticated`.
    5. `Telelem.Serve.Ingress.authenticate/2` (the same contained callback
       and `Principal.check/1` as Ingress): `:unauthenticated` on refusal,
       `:internal` for an Ingress config that is not intact.
    6. Principal mode `:sandbox` and `:receipt_read`, else `:forbidden`.
    7. The segment is a `Telelem.Sandbox.Id`, else `:not_found`.
    8. **One** `Telelem.Receipts.Store.lookup/3` on the pinned pid with the
       original principal. `{:error, :not_found}` (another tenant's request
       or a missing one: the store decides by `{tenant, request_id}`) is
       `:not_found`; an exit (dead or replaced pin, or the call's own 5 s
       timeout) is `:unavailable`; any other reply, or a receipt not for
       exactly this tenant and id or outside the closed values, `:internal`.

  A receipt is answered with status 200, `receipt_headers/0` (the same
  content-type, `cache-control: no-store, no-transform` and `connection:
  close` as every fixed response) and `receipt_json/1`: compact JSON of
  exactly `request_id`, `completeness`, `gaps`, `observed_outcome`,
  `exposure`, `usage` and `events`, in that order. `events` holds the
  receipt's retained events in the order the store reports them (sequence
  order), each an object of exactly the contract `Event` fields `route_rev`,
  `attempt`, `deployment_id` (`null` for `none`), `at_ms`, `kind`, `outcome`
  and `exposure`, in that order. An event's other two fields are left out:
  its `request_id` is the receipt's own, and its tenant is the reader's own.
  Its length is bounded by the store's retained-event ceiling. A missing
  event is shown only by `completeness` and `gaps`, never inferred. No
  tenant, subject, sequence number, payload or any id but the requested
  `request_id` and the events' deployment ids. Every 404 of the primary and
  the receipt route is byte-identical apart from the server's `date`.

  ## Route operations (opt-in, disabled by default)

  Without `:ops` there is no operations route: its paths are `:not_found` like
  any unknown path. `ops: prefix` is normalized like `path` and must overlap
  neither it nor the receipt prefix, else `ArgumentError`.

  A request whose raw `request_path` is byte-for-byte `prefix <> "/" <> verb`,
  with `verb` one of `plan`, `apply` and `read`, is an operation. It is a thin
  way in to `Telelem.Ops.CLI.run/3` and holds no route logic. After the
  HTTP/1.1 check, in this order (the first failing check answers;
  `Requester.run/5`, the slot and the writer are never used):

    1. The primary route's checks 3 to 7 below, except that the body bound is
       always 4096 bytes: `POST`, no `expect`, no `transfer-encoding`, one
       `content-length`, one `authorization`.
    2. `Telelem.Serve.Ingress.authenticate/2`: `:unauthenticated` on refusal,
       `:internal` for an Ingress config that is not intact. No body byte has
       been read yet.
    3. One body read, as in "The body reader" below, with a fixed 5 s receive
       timeout: `:request_timeout` for a timeout, `:bad_request` for a body of
       another length or any other failure.
    4. **One** `CLI.run([verb, body], principal, context)` with the original
       principal and the ingress's own `Telelem.Ops.Context`, so the
       operations use the store that serving reads its route from.

  The permission checks are the handler's (`:route_read` to read,
  `:route_write` to plan or apply, principal mode equal to the context's);
  this module makes none. The tenant is the principal's, and a request field
  that names one is refused as invalid. Another tenant's route and a missing
  one get the same answer.

  The handler's JSON is sent unchanged with `ops_headers/0` and the status for
  its exit code:

  | Exit | Meaning | Status |
  | --- | --- | --- |
  | 0 | ok | 200 |
  | 1 | conflict | 409 |
  | 2 | invalid | 400 |
  | 3 | denied | 403 |
  | 4 | not found | 404 |
  | 5 | apply outcome unknown | 504 |
  | 69 | unavailable, nothing written | 503 |
  | 70 | internal, nothing written | 500 |

  An operation is never retried. If the handler raises, throws, exits or
  returns anything else, or the send fails, the response is **aborted** (see
  below): an apply may have committed by then, and a 500 would say that nothing
  was written. A client that gets a 504, or no complete response, to an apply
  must read back and compare `last_plan_digest` (m2a-contracts §4).

  ## MCP endpoint (opt-in, disabled by default)

  Without `:mcp` there is no MCP endpoint: its path is `:not_found` like any
  unknown path. `mcp: path` is normalized like `path` and must overlap none of
  the other configured paths, else `ArgumentError`. It does not need `:ops`.

  A request whose raw `request_path` is byte-for-byte that path is an MCP
  message for `Telelem.Ops.MCP`, whose three tools are the route operations
  above. After the HTTP/1.1 check, any `origin` header is `:forbidden`: no
  browser page is a client of this endpoint, so every origin is an invalid one.
  Steps 1 to 3 above follow unchanged, the 4096-byte bound included, which here
  covers the whole message. Then one `Telelem.Ops.MCP.handle/3` calls
  `CLI.run/3` at most once, with the original principal and the ingress's own
  context, and its JSON is sent with `ops_headers/0`. The status is 200 for
  every tool result, a denial or an unknown apply outcome included, and 400 or
  404 only for a message that never reached the handler. The rules for a handler
  or a send that fails, and for a missing reply to an apply, are those above.

  ## Operator page (opt-in, disabled by default)

  Without `:ui` there is no page: its path is `:not_found` like any unknown path.
  `ui: path` is normalized like `path`, must overlap none of the other configured
  paths, and needs `ops: "/v1/ops"`, the operations that the page's script calls
  (`Telelem.Ops.UI.ops_prefix/0`), else `ArgumentError`.

  A request whose raw `request_path` is byte-for-byte that path gets the fixed
  bytes of `Telelem.Ops.UI.page/0` with status 200 and `Telelem.Ops.UI.headers/0`.
  After the HTTP/1.1 check, only checks 1 to 3 of the receipt read apply: `GET`,
  no `expect` or `transfer-encoding`, and no announced body. **Nothing is
  authenticated:** an `authorization` header, a cookie or a query is neither read
  nor echoed, no body byte is read, and no store or handler is called. The page
  holds no route data; all of that comes from the operations above, with the
  credential that the user types in.

  ## Before `Requester.run/5` (no read, no start; a fixed response)

  In this order; the first failing check answers from the table below and
  `Requester.run/5` is not called:

    1. `Plug.Conn.get_http_protocol/1` is exactly `:"HTTP/1.1"`, else
       `:version_not_supported`.
    2. `conn.request_path` is byte-for-byte the configured path, else
       `:not_found` (the same answer as a missing or foreign route), unless
       it is an opt-in receipt, operations, MCP or page route (above). The query
       string is neither checked nor used.
    3. `conn.method` is exactly `"POST"`, else `:method_not_allowed`.
    4. No `expect` request header (any value, any count), else
       `:expectation_failed`. No `100 Continue` is ever sent.
    5. No `transfer-encoding` request header (any value, any count), else
       `:bad_request`.
    6. Exactly one `content-length` header whose value is 1 to 16 ASCII
       digits (`n`): missing is `:length_required`, anything else
       `:bad_request`; `n` above both of the ingress's bounds (`max_body_bytes`,
       `long_body_bytes`) is `:payload_too_large`. Ingress checks `n` against the
       bound of the request's own route, after authentication, with the same answer.
    7. Exactly one `authorization` header, else `:unauthenticated`. Its value
       is the `auth_input`, passed unchanged and never inspected or kept.

  A conn that is not in state `:unset`, or whose `owner` is set to another
  process, is aborted (see below) without a status. (Bandit leaves
  `conn.owner` nil; its adapter itself refuses calls from any process but the
  one that owns the connection.)

  ## The slot (process-dictionary handback)

  `Requester.run/5` hands the conn to neither the body reader nor the writer
  and returns no conn, so the latest conn travels in a process-dictionary
  entry keyed by `{Telelem.Serve.HTTP, make_ref()}`, written only by this
  module and deleted in an `after` once `run/5` returns, raises, throws or
  exits. It records the latest conn any call returned, whether the body was
  read, and how many writer calls were invoked and succeeded.

  ## The body reader

  Ingress calls it only after authentication and route preparation (never
  for an unauthenticated, unauthorized or unrouted request). It reads at
  most once (a second call is refused without reading) and only for
  `n <= max` and a positive integer `remaining`; then **one**
  `Plug.Conn.read_body(conn, length: n, read_length: max(n, 1),
  read_timeout: remaining)` (also for `n = 0`). No retry, no second read.

    * `{:ok, body, conn}` with `byte_size(body) == n`: `{:ok, body}`.
    * `{:ok, _, conn}` of another length or `{:more, _, conn}`: the conn is
      kept in the slot; `{:error, :length}` (Ingress: `:body_unavailable`).
    * `{:error, :timeout}`, or a raised exception whose
      `Plug.Exception.status/1` is 408 (Bandit's read timeout):
      `{:error, :timeout}` (Ingress: `:body_timeout`).
    * Anything else returned, raised, thrown or exited:
      `{:error, :unavailable}`.

  **The request's memory (D-065, D-082).** With a `Telelem.Wire.BodyBudget` in the config,
  the reader first takes a share there for the stream and its `n` bytes. Without one (no
  room, no answer, or a Bandit conn that is not the pinned one's over `:ssl`) it reads
  nothing: `{:error, :no_room}` (Ingress: `:body_no_room`), which is `:unavailable`, with
  nothing sent upstream. With one it returns `{:ok, body, share}`. After a complete stream
  on a connection that is kept, the connection lets go of the share before the last chunk
  is written; every other ending closes the connection, and that returns it.

  **Full.** With `at_limit` in the options, each request that is refused for want of room is
  counted there (`Telelem.Serve.AtLimit`), by the limit that it met: here before its body,
  or at admission, which finds no free slot. Not one that gets another answer than that 503,
  as when the backup finds no slot after a first attempt whose error the client gets.

  Without a budget in the config, a large body (`BodyBudget.large?/1`, above 1 MiB) is
  refused in the same way, and any other is read without a share. The ordinary composition
  always has one. After a large body the client's connection is closed, also after a
  complete stream.

  **Actual limits are per receive, not total.** `read_timeout` bounds each
  server-side receive. With pinned Bandit 1.14.1 over HTTP/1.1 and a
  `content-length` body, the read asks the transport once for all body bytes
  not already buffered (`read_length` is at least that), with `remaining`
  as that receive's timeout, plus Bandit's own zero-timeout receive after a
  timeout. A transport that returns fewer bytes than asked makes Bandit
  receive again with a fresh `remaining`, so the total is not bounded by
  `remaining`. Time to receive the request head is the server's, before
  this module runs.

  ## Response

  Every response this module starts has its own exact header list
  (replacing whatever earlier plugs set), no `before_send` hooks and no
  response cookies. All but the stream have `connection: close` ("Connection
  reuse" below). Only the stream response and a
  failed request (both below) carry a request id header; no fixed response
  carries a request id, and a receipt read carries only the requested one, in
  its body.

    * **Fixed responses** (`responses/0`): one of a closed table of statuses
      and fixed JSON bodies, with `content-type: application/json`,
      `cache-control: no-store, no-transform` and `connection: close`, sent
      with `Plug.Conn.send_resp/3`. The 405 also carries `allow: POST`
      (`allow: GET` on the receipt route and the page);
      every 401 (a missing or repeated `authorization` header, or Ingress's
      `:unauthenticated`) carries the same `www-authenticate: Bearer`
      (`fixed_headers/1`). No header or body carries diagnostics, a
      disposition's private part, the auth input or request data. A missing
      route and a foreign tenant (`{:ingress, :no_route}`) get the same
      `:not_found` as an unknown path.
    * **Failed request**: the answer to a request whose coordinator was, or may
      have been, active, so that it can have a receipt. It has a status and the
      headers of the fixed table, exactly one `x-telelem-rid` as on the stream,
      and the error object that OpenAI SDKs read:

          {"error":{"message":"...","type":"...","param":null,"code":"..."}}

      `code` is the table's code. `type` is `upstream_error` if the gateway
      recorded a complete upstream response, else `gateway_error`. `message` is
      fixed text for the code. An `upstream_error` also has `upstream_status`, an
      integer, and the message names it. It also has one `retry-after` header if the
      upstream sent exactly one that is a whole number of seconds, `0..3600`; it is
      written from the integer. Nothing else of the upstream's answer is kept or
      sent: no body, other header or reason phrase.
    * **No automatic retry**: an answer to a request that may have been sent
      upstream also has `x-should-retry: false`, which the OpenAI SDKs obey. That is
      every error answer after `run/5` was called, but for two: an upstream's 429 to a
      request that only one deployment can have got, whose retry is left to the client,
      and an answer with proof that nothing was sent. After two sends (`sends: 2`) a 429
      has the header too (D-075): else the SDK's two retries could make six sends of one
      call. The proof is Requester's `exposure: :none`; for a failed start, that no GO
      was sent; or that Requester refused its arguments. Missing evidence is no proof,
      so the fixed `:internal` response after an unknown result has the header too.
    * **Stream**: status 200, `content-type: text/event-stream;
      charset=utf-8`, `cache-control: no-cache, no-transform` (so the server
      does not compress it) and exactly one
      `x-telelem-rid` whose value is the `request_id` Requester hands the
      writer (the `Telelem.Serve.Primary.Handle`'s gateway-generated id, the
      receipt lookup key), checked with `Telelem.Sandbox.Id.valid?/1` before
      anything is sent (an invalid id: abort, no status). No
      `content-length`, so Bandit uses chunked transfer coding. The header
      only correlates this response with its receipt: it says nothing about
      completion, and a reader must still pass `Telelem.Receipts.Store`'s
      tenant check.

  From the disposition:

    * `{:complete, evidence, _}` ends the body and returns the slot's latest
      conn normally, and only if it is consistent: evidence `header: :ok` and `terminal:
      :written`; `evidence.chunks` a nonnegative integer; the body was read
      once; every invoked writer call succeeded, exactly `evidence.chunks +
      2` of them (header, data chunks, marker); the latest conn is in state
      `:chunked` with status 200, with the request's adapter module and
      owner. This module then writes the last (empty) chunk itself, once, and
      returns the conn as `:sent`, so the server writes nothing more. Left to
      Bandit, a failed last chunk would be ignored and the connection kept. Here
      it is an **abort**.
    * `{:no_write, why, evidence, _}` with no writer call invoked: one answer
      chosen from the log-safe `why` and `evidence` only. It is a failed request
      (above) if the evidence has a request id, unless the coordinator was
      certainly never active (`activation: :not_sent | :refused`); else a fixed
      response.
        * `upstream: {:status, n}`: `:upstream_rate_limited` (429) for 429, else
          `:upstream_error` (502). A 401 is not passed on as one: it is about the
          gateway's credential, not the client's. This comes before everything below:
          the status can be the primary's answer after a backup that was never sent
          the request, for whatever reason (`Telelem.Serve.Requester`).
        * Any other `upstream` is about that same attempt, and also comes first: `:deadline`
          or `:timeout` is `:gateway_timeout`, and `:other` is `:bad_gateway`.
        * A recorded timeout: `:gateway_timeout`. That is one that the
          coordinator or the requester reported, or a backup launch that ran out of time
          (`{:fallback, :expired | :deadline_exceeded}`).
        * A failed launch of the primary, for whatever reason, is `:unavailable`.
        * Anything else after the start is `:bad_gateway`, also when the attempt's
          guard stopped it or its owner's report was not observed.

      The answer states what the gateway recorded, not everything that happened.
      429 and `upstream_status`: only if the gateway read the upstream's complete
      response, body included, and recorded it before answering. 504: only if the
      gateway recorded a timeout. 502 `bad_gateway`: no more specific cause was
      recorded; it does not rule out a timeout or an unfinished upstream error.
      Near the deadline a silent upstream can give either 504 or 502.
    * `{:aborted, ...}`, an inconsistent `:complete`, a `:no_write` after a
      writer call, an unknown result or a raise/throw/exit from `run/5`
      after a writer call, or a fixed response whose send raises, throws or
      exits: **abort**. (An unknown result or a raise before any writer
      call gets the fixed `:internal` response.)

  **Abort** sends the calling process one `{:plug_conn, :sent}` (Plug's
  already-sent sentinel; existing ones are never consumed), then raises a
  fresh `Telelem.Serve.HTTP.Aborted`. With pinned Bandit 1.14.1 its error
  path then finds the sentinel and writes no status, writes no chunked
  terminator, and `Bandit.Pipeline.run/5` returns `{:error, _}` (exercised
  in the tests); per its source the HTTP/1 handler then closes the
  connection (not exercised: no socket here). Nothing is retried or written
  a second time.

  ## Connection reuse

  The client's connection is kept only after a complete stream: the `:complete`
  case above, last chunk included, and not after a large body ("The body reader"),
  whose stream has `connection: close`. Any other stream's headers then say nothing about
  the connection, which in HTTP/1.1 means that it stays open. Every other ending
  closes it: `connection: close` on every other response, and an abort. The
  server closes it too if the client asked for that, and at its own limits
  (`Telelem.Serve.ListenerSpec`).

    * **Framing.** On a kept connection exactly the announced `content-length`
      was read, so the next byte is the first of the next request. An early
      refusal may leave body bytes unread; closing is what keeps them from
      being read as a request.
    * **Requests sent ahead** wait and are answered in order, one at a time. If
      the one before them does not end as above, they are never started.
    * **Nothing carries over.** Every request on the connection passes all of
      the checks above again, its own `authorization` included, and gets its own
      id, coordinator and authority. The slot is deleted before the response
      ends. Messages that a request left in the connection process name its own
      processes and references, so a later request's receives do not match them.
      Bandit drops them when it next waits for a request, and clears the process
      dictionary after each one.
    * **The attempt's slot** is freed when its owner process has exited.
      `Telelem.Serve.Requester` waits for that, at most 100 ms, before it returns
      `:complete`, so before the last chunk. A client that sends its next request
      at once then normally finds the slot free. If it does not, and all others
      are taken, that request gets the usual 503 and a close.

  ## Not covered

  Diagnostics are not contained here, and must be before binding any
  listener: Bandit logs the `Aborted` exception (with a stack trace) at
  error level with metadata that includes the original `Plug.Conn` (request
  headers, the `authorization` value included) and the plug options, and
  logs its own protocol errors. Bandit's `[:bandit, :request, ...]`
  telemetry metadata carries the `Plug.Conn` too, and Thousand Island's
  `:recv`/`:send` (and `:send_error`) telemetry carries the raw bytes read
  and written (request headers and body, response bytes). Messages left in
  the owner's mailbox by Requester's protocol are left for the server
  process. Nothing here claims real chunked framing on a socket, peer
  receipt of any byte, TLS, or anything beyond the pinned Bandit/Plug
  behaviour cited above.
  """

  @behaviour Plug

  alias Telelem.Ops.{CLI, MCP, UI}
  alias Telelem.Receipts.{Event, Producer, Receipt, Store}
  alias Telelem.Sandbox.{Id, Principal}
  alias Telelem.Serve.HTTP.{Aborted, Opts, Writer}
  alias Telelem.Serve.{AtLimit, Ingress, Primary, Requester}
  alias Telelem.Wire.BodyBudget

  @sentinel {:plug_conn, :sent}
  @init_keys [:primary, :path, :requester, :at_limit, :receipts, :ops, :mcp, :ui]
  @requester_opt_keys [:controller, :observer, :stream_grace_ms, :observe_ms]
  @max_length_digits 16

  # Route operations: the verbs, the body bound (the handler's own request
  # bound), the receive timeout of the one body read, and the status for each
  # exit code of `Telelem.Ops.CLI.run/3`. An exit code outside the table is
  # aborted, never guessed. The MCP endpoint has the same two bounds.
  @ops_verbs ["plan", "apply", "read"]
  @ops_max_body 4096
  @ops_read_ms 5_000
  @ops_statuses %{
    0 => 200,
    1 => 409,
    2 => 400,
    3 => 403,
    4 => 404,
    5 => 504,
    69 => 503,
    70 => 500
  }

  # The closed value sets a receipt read may report (`Telelem.Receipts.Receipt`).
  @completeness [:complete, :incomplete]
  @outcomes [:done, :incomplete, :failed, :not_observed]
  @exposures [:none, :possible, :unknown]

  # The contract `Event` fields a receipt read reports, in contract order:
  # all but `tenant_id` and `request_id`. Listed here, not derived from
  # `Event.fields/0`, so a new event field is never sent by default.
  @event_fields [:route_rev, :attempt, :deployment_id, :at_ms, :kind, :outcome, :exposure]

  @responses %{
    bad_request: {400, ~s({"error":"bad_request"})},
    unauthenticated: {401, ~s({"error":"unauthenticated"})},
    forbidden: {403, ~s({"error":"forbidden"})},
    not_found: {404, ~s({"error":"not_found"})},
    method_not_allowed: {405, ~s({"error":"method_not_allowed"})},
    request_timeout: {408, ~s({"error":"request_timeout"})},
    length_required: {411, ~s({"error":"length_required"})},
    payload_too_large: {413, ~s({"error":"payload_too_large"})},
    expectation_failed: {417, ~s({"error":"expectation_failed"})},
    internal: {500, ~s({"error":"internal"})},
    upstream_rate_limited: {429, ~s({"error":"upstream_rate_limited"})},
    bad_gateway: {502, ~s({"error":"bad_gateway"})},
    upstream_error: {502, ~s({"error":"upstream_error"})},
    unavailable: {503, ~s({"error":"unavailable"})},
    gateway_timeout: {504, ~s({"error":"gateway_timeout"})},
    version_not_supported: {505, ~s({"error":"version_not_supported"})}
  }

  # The fixed text of a failed request, for every code one can have.
  @failed_messages %{
    bad_gateway: "The request failed before a response started.",
    gateway_timeout: "The request ran out of time before a response started.",
    unavailable: "The gateway cannot serve this request now.",
    upstream_error: "The upstream gave no usable stream. Its HTTP status was ",
    upstream_rate_limited: "The upstream is limiting requests. Its HTTP status was "
  }

  @fixed_headers [
    {"content-type", "application/json"},
    {"cache-control", "no-store, no-transform"},
    {"connection", "close"}
  ]

  # Fixed, request-independent protocol headers some fixed statuses require
  # (RFC 9110 §15.5.6 `allow` on 405; §11.6.1 a challenge on 401). The
  # challenge names only the scheme the stock SDK sends (`Authorization:
  # Bearer <key>`): no realm, no `error` parameter, because this adapter
  # never inspects `auth_input` and Ingress's opaque authentication callback
  # decides, so a missing header and a refused credential answer the same.
  @extra_headers %{
    method_not_allowed: [{"allow", "POST"}],
    unauthenticated: [{"www-authenticate", "Bearer"}]
  }

  # The receipt route's only difference, and the page's: the one method is GET.
  @receipt_extra_headers %{@extra_headers | method_not_allowed: [{"allow", "GET"}]}

  if Map.keys(@extra_headers) -- Map.keys(@responses) != [] do
    raise CompileError, description: "extra headers for a code outside the fixed table"
  end

  @stream_headers [
    {"content-type", "text/event-stream; charset=utf-8"},
    {"cache-control", "no-cache, no-transform"}
  ]

  # The OpenAI SDKs obey it whatever the status. See "No automatic retry".
  @no_retry [{"x-should-retry", "false"}]

  @forbidden [:permission_denied, :mode_mismatch, :target_denied]
  @timeouts [:terminal_deadline, :dispatch_deadline, :receive_timeout, :deadline]
  # A backup launch that ran out of time (`Primary.launch_backup/1`).
  @launch_timeouts [:expired, :deadline_exceeded]

  @doc "The closed status/body table of fixed responses."
  @spec responses() :: %{atom() => {100..599, binary()}}
  def responses, do: @responses

  @doc """
  The exact header list of the fixed response for `code` (a key of
  `responses/0`): the common content-type, cache-control and connection
  headers, then `allow: POST` for `:method_not_allowed` and
  `www-authenticate: Bearer` for `:unauthenticated`, nothing more.
  """
  @spec fixed_headers(atom()) :: [{binary(), binary()}]
  def fixed_headers(code), do: fixed_headers(code, :primary)

  @doc """
  The exact header list of the fixed response for `code` on `route`
  (`:primary` or `:receipt`). They differ only in the 405's `allow`: `POST`
  on the primary route, `GET` on the receipt route. The operations and MCP
  routes take `POST` too and use `:primary`; the page takes `GET` and uses
  `:receipt`.
  """
  @spec fixed_headers(atom(), :primary | :receipt) :: [{binary(), binary()}]
  def fixed_headers(code, :primary) when is_map_key(@responses, code),
    do: @fixed_headers ++ Map.get(@extra_headers, code, [])

  def fixed_headers(code, :receipt) when is_map_key(@responses, code),
    do: @fixed_headers ++ Map.get(@receipt_extra_headers, code, [])

  @doc """
  The exact header list of a successful receipt read (status 200): the
  common fixed-response headers, nothing more.
  """
  def receipt_headers, do: @fixed_headers

  @doc """
  The exact header list of every answer that carries a route operation's or an
  MCP message's JSON, whatever its status: the common fixed-response headers,
  nothing more.
  """
  def ops_headers, do: @fixed_headers

  @doc """
  The fixed header list of the stream response; the writer appends exactly
  one `{"x-telelem-rid", request_id}` after it.
  """
  def stream_headers, do: @stream_headers

  # ── Plug ────────────────────────────────────────────────────────────────

  @impl Plug
  def init(opts) do
    with true <- Keyword.keyword?(opts),
         [] <- Keyword.keys(opts) -- @init_keys,
         true <- length(Enum.uniq(Keyword.keys(opts))) == length(opts),
         %Primary.Config{ingress: %Ingress.Config{max_body_bytes: max}} = cfg
         when is_integer(max) and max > 0 <- Keyword.get(opts, :primary),
         path when is_binary(path) <- Keyword.get(opts, :path),
         true <- normalized_path?(path),
         req = Keyword.get(opts, :requester, []),
         true <- requester_opts?(req),
         at_limit = Keyword.get(opts, :at_limit),
         true <- at_limit == nil or AtLimit.counts?(at_limit),
         {:ok, receipts} <- receipts_opt(opts, cfg, path),
         taken = if(receipts, do: [path, receipts.prefix], else: [path]),
         {:ok, ops} <- path_opt(opts, :ops, taken),
         taken = if(ops, do: [ops | taken], else: taken),
         {:ok, mcp} <- path_opt(opts, :mcp, taken),
         {:ok, ui} <- ui_opt(opts, ops, if(mcp, do: [mcp | taken], else: taken)) do
      %Opts{
        primary: cfg,
        path: path,
        requester: req,
        max_body: max(max, cfg.ingress.long_body_bytes || max),
        bodies: cfg.bodies,
        at_limit: at_limit,
        receipts: receipts,
        ops: ops,
        mcp: mcp,
        ui: ui
      }
    else
      _ -> raise ArgumentError, "invalid Telelem.Serve.HTTP options"
    end
  end

  # Opt-in only. The prefix is normalized like `path` and must not overlap
  # it (equal, or either one under the other). The store is exactly the
  # config's pinned pid, accepted only if the existing binding check (ETS
  # reads, no message) confirms the config's producer is that store's
  # canonical handle in mode `:sandbox`. Once, here: nothing is rediscovered.
  defp receipts_opt(opts, cfg, path) do
    case Keyword.fetch(opts, :receipts) do
      :error ->
        {:ok, nil}

      {:ok, prefix} when is_binary(prefix) ->
        with true <- normalized_path?(prefix),
             true <- not overlap?(prefix, path),
             {:ok, store} <- receipt_store(cfg) do
          {:ok, %{prefix: prefix, store: store}}
        end

      _ ->
        :error
    end
  end

  # Opt-in only. The operations prefix, the MCP path or the page's: normalized
  # like `path`, and overlapping none of the paths already `taken`.
  defp path_opt(opts, key, taken) do
    case Keyword.fetch(opts, key) do
      :error ->
        {:ok, nil}

      {:ok, path} when is_binary(path) ->
        if normalized_path?(path) and not Enum.any?(taken, &overlap?(path, &1)),
          do: {:ok, path},
          else: :error

      _ ->
        :error
    end
  end

  # The page's script calls one fixed operations prefix, so that one must be on.
  defp ui_opt(opts, ops, taken) do
    with {:ok, ui} when is_binary(ui) <- path_opt(opts, :ui, taken),
         do: if(ops == UI.ops_prefix(), do: {:ok, ui}, else: :error)
  end

  defp overlap?(a, b),
    do: a == b or String.starts_with?(a, b <> "/") or String.starts_with?(b, a <> "/")

  defp receipt_store(%Primary.Config{store: store, producer: producer})
       when is_pid(store) and node(store) == node() do
    case contained(fn -> Producer.binding(producer, store) end) do
      {:returned, {:ok, %{mode: :sandbox}}} -> {:ok, store}
      _ -> :error
    end
  end

  defp receipt_store(_cfg), do: :error

  @impl Plug
  def call(conn, opts), do: serve(conn, opts, &Requester.run/5)

  @doc """
  Answers with the fixed `:unavailable` response (503) and checks, authenticates and reads
  nothing of the request. For a listener that must not serve yet, or no longer.
  """
  def unavailable(%Plug.Conn{} = conn), do: respond(conn, :unavailable)

  @doc false
  # `call/2` with the requester entry point as an argument, so listener-free
  # tests can drive the real `Requester.serve/3` protocol (or a scripted
  # disposition) through this module. `ops_handler` is the same for the route
  # operations and MCP: tests use it for a handler that raises or returns a shape
  # `CLI.run/3` never does. Production uses `call/2`.
  def serve(conn, opts, runner, ops_handler \\ &CLI.run/3)

  def serve(%Plug.Conn{} = conn, opts, runner, ops_handler) do
    cond do
      conn.owner not in [nil, self()] or conn.state != :unset -> abort!()
      not match?(%Opts{}, opts) -> respond(conn, :internal)
      not is_function(runner, 5) or not is_function(ops_handler, 3) -> respond(conn, :internal)
      true -> checked(conn, opts, runner, ops_handler)
    end
  end

  def serve(_conn, _opts, _runner, _ops_handler), do: abort!()

  defp checked(conn, opts, runner, ops_handler) do
    case check(conn, opts) do
      {:ok, n, auth} -> dispatch(conn, opts, n, auth, runner)
      {:receipt, segment, auth} -> receipt(conn, opts, segment, auth)
      {:operation, entry, n, auth} -> operation(conn, opts, entry, n, auth, ops_handler)
      :ui -> send_fixed(conn, 200, UI.headers(), UI.page())
      {:reject, code} -> respond(conn, code)
      {:reject, code, route} -> respond(conn, code, route)
    end
  end

  # ── Request checks (pure; no read) ──────────────────────────────────────

  defp check(conn, opts) do
    with :ok <- version(conn) do
      case route(conn.request_path, opts) do
        :primary -> post_check(conn, opts.max_body)
        {:receipt, segment} -> receipt_check(conn, segment)
        {:ops, _verb} = entry -> operation_check(conn, entry)
        :mcp -> mcp_check(conn)
        :ui -> ui_check(conn)
        :none -> {:reject, :not_found}
      end
    end
  end

  # The raw `request_path`, never decoded, never `path_info`, `path_params`
  # or the query. The receipt route is `prefix <> "/" <> segment` with one
  # non-empty segment; the segment is validated as an id only after
  # authorization (`receipt/4`). An operations route's segment is exactly one
  # of the three verbs. The MCP endpoint and the page are one exact path each.
  defp route(path, %Opts{path: primary}) when path === primary, do: :primary
  defp route(path, %Opts{mcp: mcp}) when is_binary(mcp) and path === mcp, do: :mcp

  defp route(path, %Opts{ui: ui}) when is_binary(ui) and path === ui, do: :ui

  defp route(path, %Opts{receipts: receipts, ops: ops}) when is_binary(path) do
    with :none <- receipt_route(path, receipts), do: ops_route(path, ops)
  end

  defp route(_path, _opts), do: :none

  defp receipt_route(_path, nil), do: :none

  defp receipt_route(path, %{prefix: prefix}) do
    with {:ok, segment} <- segment(path, prefix), do: {:receipt, segment}
  end

  defp ops_route(_path, nil), do: :none

  defp ops_route(path, prefix) do
    case segment(path, prefix) do
      {:ok, verb} when verb in @ops_verbs -> {:ops, verb}
      _ -> :none
    end
  end

  # The one non-empty segment after `prefix <> "/"`, or `:none`.
  defp segment(path, prefix) do
    size = byte_size(prefix)

    case path do
      <<^prefix::binary-size(^size), "/", segment::binary>> when segment != "" ->
        if :binary.match(segment, "/") == :nomatch, do: {:ok, segment}, else: :none

      _ ->
        :none
    end
  end

  defp operation_check(conn, entry) do
    with {:ok, n, auth} <- post_check(conn, @ops_max_body), do: {:operation, entry, n, auth}
  end

  # MCP requires a refusal of every invalid `origin`; here none is valid.
  defp mcp_check(conn) do
    with :ok <- absent(conn, "origin", :forbidden), do: operation_check(conn, :mcp)
  end

  # A POST with one announced body of at most `max` bytes.
  defp post_check(conn, max) do
    with :ok <- if(conn.method === "POST", do: :ok, else: {:reject, :method_not_allowed}),
         :ok <- absent(conn, "expect", :expectation_failed),
         :ok <- absent(conn, "transfer-encoding", :bad_request),
         {:ok, n} <- content_length(conn, max),
         {:ok, auth} <- authorization(conn) do
      {:ok, n, auth}
    end
  end

  defp receipt_check(conn, segment) do
    with :ok <- get_check(conn),
         {:ok, auth} <- authorization(conn) do
      {:receipt, segment, auth}
    else
      {:reject, code} -> {:reject, code, :receipt}
    end
  end

  # The page is the same for everyone: no credential is looked for.
  defp ui_check(conn) do
    case get_check(conn) do
      :ok -> :ui
      {:reject, code} -> {:reject, code, :receipt}
    end
  end

  # GET only; no body is ever read, so none may be announced: no `expect`,
  # no `transfer-encoding`, and `content-length` absent or exactly one value
  # of 1 to 16 ASCII digits that is zero.
  defp get_check(conn) do
    with :ok <- if(conn.method === "GET", do: :ok, else: {:reject, :method_not_allowed}),
         :ok <- absent(conn, "expect", :expectation_failed),
         :ok <- absent(conn, "transfer-encoding", :bad_request),
         do: no_body(conn)
  end

  defp no_body(conn) do
    case values(conn, "content-length") do
      [] ->
        :ok

      [v] when is_binary(v) and byte_size(v) in 1..@max_length_digits ->
        if zeros?(v), do: :ok, else: {:reject, :bad_request}

      _ ->
        {:reject, :bad_request}
    end
  end

  defp version(conn) do
    case contained(fn -> Plug.Conn.get_http_protocol(conn) end) do
      {:returned, :"HTTP/1.1"} -> :ok
      _ -> {:reject, :version_not_supported}
    end
  end

  defp absent(conn, name, code) do
    if Enum.any?(conn.req_headers, &match?({^name, _}, &1)), do: {:reject, code}, else: :ok
  end

  defp content_length(conn, max) do
    case values(conn, "content-length") do
      [] ->
        {:reject, :length_required}

      [v] when is_binary(v) and byte_size(v) in 1..@max_length_digits ->
        if digits?(v) do
          n = String.to_integer(v)
          if n <= max, do: {:ok, n}, else: {:reject, :payload_too_large}
        else
          {:reject, :bad_request}
        end

      _ ->
        {:reject, :bad_request}
    end
  end

  defp authorization(conn) do
    case values(conn, "authorization") do
      [v] when is_binary(v) -> {:ok, v}
      _ -> {:reject, :unauthenticated}
    end
  end

  defp values(conn, name), do: for({^name, v} <- conn.req_headers, do: v)

  defp digits?(<<>>), do: true
  defp digits?(<<c, rest::binary>>) when c in ?0..?9, do: digits?(rest)
  defp digits?(_), do: false

  defp zeros?(<<>>), do: true
  defp zeros?(<<?0, rest::binary>>), do: zeros?(rest)
  defp zeros?(_), do: false

  # ── Receipt read (opt-in GET) ───────────────────────────────────────────

  # Authentication (shared with Ingress), then sandbox mode and
  # `:receipt_read`, then the id, then one lookup on the pinned store with
  # the original principal. No body read, no Requester, no slot, no writer.
  defp receipt(conn, %Opts{receipts: %{store: store}} = opts, segment, auth) do
    with {:ok, principal} <- receipt_reader(opts.primary.ingress, auth),
         :ok <- if(Id.valid?(segment), do: :ok, else: {:reject, :not_found}) do
      lookup(conn, store, principal, segment)
    else
      {:reject, code} -> respond(conn, code, :receipt)
    end
  end

  defp receipt_reader(ingress, auth) do
    with {:ok, p} <- authenticated(ingress, auth) do
      if p.mode === :sandbox and Principal.permitted?(p, :receipt_read),
        do: {:ok, p},
        else: {:reject, :forbidden}
    end
  end

  # The principal only, for the receipt read and the route operations.
  defp authenticated(ingress, auth) do
    case contained(fn -> Ingress.authenticate(ingress, auth) end) do
      {:returned, {:ok, %Principal{} = p}} -> {:ok, p}
      {:returned, {:error, :unauthenticated}} -> {:reject, :unauthenticated}
      _ -> {:reject, :internal}
    end
  end

  # One `Store.lookup/3` (its own 5 s call timeout); no retry, no other
  # store. A dead, replaced (stale) or unresponsive pin exits: 503. Another
  # tenant's request and a missing one are the store's `:not_found`: the
  # same 404 as any unknown path. A receipt that is not exactly for this
  # tenant and id, or not within the closed values, is never sent: 500.
  defp lookup(conn, store, principal, id) do
    tenant = principal.tenant_id

    case contained(fn -> Store.lookup(store, principal, id) end) do
      {:returned, {:ok, %Receipt{tenant_id: ^tenant, request_id: ^id} = r}} ->
        case receipt_json(r) do
          {:ok, body} -> send_fixed(conn, 200, @fixed_headers, body)
          :error -> respond(conn, :internal, :receipt)
        end

      {:returned, {:error, :not_found}} ->
        respond(conn, :not_found, :receipt)

      {:returned, _} ->
        respond(conn, :internal, :receipt)

      :failed ->
        respond(conn, :unavailable, :receipt)
    end
  end

  @doc false
  # The receipt read body: compact JSON of exactly these seven fields, in this
  # order, each key and value encoded by `JSON.encode!/1`. Only the closed
  # values (and the `Receipt` invariants: complete iff no gap, gaps distinct
  # and in report order, exposure unknown unless complete, usage unknown) and
  # only valid contract events of exactly this tenant and request id; anything
  # else is `:error`. No tenant, subject or payload.
  def receipt_json(%Receipt{
        tenant_id: tenant,
        request_id: id,
        events: events,
        completeness: c,
        gaps: gaps,
        observed_outcome: o,
        exposure: e,
        usage: :unknown
      })
      when c in @completeness and o in @outcomes and e in @exposures and is_list(gaps) and
             is_list(events) do
    complete? = c == :complete
    no_gaps? = gaps == []

    ok =
      Id.valid?(id) and gaps == Enum.filter(Receipt.gaps(), &(&1 in gaps)) and
        complete? == no_gaps? and (complete? or e == :unknown) and
        Enum.all?(events, &event_of?(&1, tenant, id))

    if ok do
      fields = [
        request_id: id,
        completeness: c,
        gaps: gaps,
        observed_outcome: o,
        exposure: e,
        usage: :unknown
      ]

      list = [?[, events |> Enum.map(&event_json/1) |> Enum.intersperse(?,), ?]]
      pairs = Enum.map(fields, &pair/1) ++ [[~s("events":), list]]
      {:ok, IO.iodata_to_binary(object(pairs))}
    else
      :error
    end
  end

  def receipt_json(_), do: :error

  # `Event.new/1` accepts exactly the contract fields and closed values.
  defp event_of?(%Event{tenant_id: tenant, request_id: id} = e, tenant, id),
    do: Event.new(e) === {:ok, e}

  defp event_of?(_event, _tenant, _id), do: false

  # `deployment_id: :none` is `null`, as in `Event.encode/1`: a deployment may
  # legally be named "none".
  defp event_json(%Event{} = e) do
    @event_fields
    |> Enum.map(fn
      :deployment_id when e.deployment_id == :none -> pair({:deployment_id, nil})
      k -> pair({k, Map.fetch!(e, k)})
    end)
    |> object()
  end

  defp pair({k, v}), do: [JSON.encode!(Atom.to_string(k)), ?:, JSON.encode!(v)]
  defp object(pairs), do: [?{, Enum.intersperse(pairs, ?,), ?}]

  # ── Route operations and MCP (opt-in POST) ──────────────────────────────

  # Authentication, then the one body read, then at most one handler call with
  # the original principal and the ingress's own context. Permission, mode and
  # tenant are the handler's to check.
  defp operation(conn, %Opts{primary: %{ingress: ingress}}, entry, n, auth, handler) do
    with {:ok, principal} <- authenticated(ingress, auth),
         {:ok, body, conn} <- read_exact(conn, n, @ops_read_ms) do
      run = fn argv -> handler.(argv, principal, ingress.context) end
      operate(conn, fn -> answer(entry, conn.req_headers, body, run) end)
    else
      {:reject, code} -> respond(conn, code)
      {:error, :timeout, conn} -> respond(conn, :request_timeout)
      {:error, _reason, conn} -> respond(conn, :bad_request)
    end
  end

  # Once called, the handler may have written: whatever is not one of its
  # documented results is aborted, never answered with a status and never
  # tried again.
  defp operate(conn, run) do
    case contained(run) do
      {:returned, {status, json}} when is_integer(status) and is_binary(json) ->
        send_fixed(conn, status, @fixed_headers, json)

      _ ->
        abort!()
    end
  end

  # `{status, json}`; anything else is aborted.
  defp answer({:ops, verb}, _headers, body, run) do
    case run.([verb, body]) do
      {code, json} when is_map_key(@ops_statuses, code) -> {Map.fetch!(@ops_statuses, code), json}
      _ -> :unusable
    end
  end

  defp answer(:mcp, headers, body, run), do: MCP.handle(headers, body, run)

  # ── One Requester.run ───────────────────────────────────────────────────

  defp dispatch(conn, opts, n, auth, runner) do
    key = {__MODULE__, make_ref()}
    Process.put(key, new_slot(conn, n))

    {result, slot} =
      try do
        result =
          contained(fn ->
            reader = {n, reader(key, n, opts)}
            runner.(opts.primary, auth, reader, {Writer, key}, opts.requester)
          end)

        {result, Process.get(key)}
      after
        Process.delete(key)
      end

    _ = count_no_slot(result, opts.at_limit)
    finish(result, slot)
  end

  # Admission refuses a request only for want of a slot, since units have no limit here. An
  # answer about an attempt that had failed before is not that 503 (`code/2`).
  defp count_no_slot({:returned, {:no_write, {:outcome, {_, :admission_refused}}, ev, _}}, counts)
       when not is_map_key(ev, :upstream) or :erlang.map_get(:upstream, ev) == :not_observed,
       do: AtLimit.count(counts, :slots)

  defp count_no_slot(_result, _counts), do: :ok

  defp finish(_result, slot) when not is_map(slot), do: abort!()

  defp finish({:returned, {:complete, ev, _private}}, slot) do
    if complete?(ev, slot) do
      unless BodyBudget.large?(slot.bytes),
        do: BodyBudget.kept(slot.share, client_socket(slot.conn), slot.bytes, [self()])

      end_stream(slot.conn)
    else
      abort!()
    end
  end

  defp finish({:returned, {:aborted, _why, _ev, _private}}, _slot), do: abort!()

  defp finish({:returned, {:no_write, why, ev, _private}}, %{calls: 0} = slot),
    do: failed(slot.conn, why, ev)

  defp finish({:returned, {:no_write, {:invalid, _}}}, %{calls: 0} = slot),
    do: respond(slot.conn, :internal)

  # Unknown, so the request may have been sent.
  defp finish(_other, %{calls: 0} = slot),
    do: respond(slot.conn, :internal, :primary, @no_retry)

  defp finish(_other, _slot), do: abort!()

  defp complete?(%{header: :ok, terminal: :written, chunks: c}, slot)
       when is_integer(c) and c >= 0 do
    slot.read == :ok and slot.header == :ok and slot.calls == slot.ok_calls and
      slot.ok_calls == c + 2 and
      chunked_conn?(slot.conn, slot.adapter, slot.owner)
  end

  defp complete?(_ev, _slot), do: false

  defp chunked_conn?(%Plug.Conn{state: :chunked, status: 200, adapter: {mod, _}} = c, mod, owner),
    do: c.owner === owner

  defp chunked_conn?(_conn, _mod, _owner), do: false

  # The last chunk, through the adapter itself: `Plug.Conn.chunk/2` never passes an
  # empty one on, and Bandit keeps the connection even if its own write of it fails.
  defp end_stream(%Plug.Conn{adapter: {mod, payload}} = conn) do
    case contained(fn -> mod.chunk(payload, "") end) do
      {:returned, {:ok, _body, payload}} -> %{conn | adapter: {mod, payload}, state: :sent}
      _ -> abort!()
    end
  end

  # See "Failed request" in the moduledoc.
  defp failed(conn, why, ev) do
    upstream = if is_map(ev), do: Map.get(ev, :upstream)
    code = code(why, upstream)
    limited? = code == :upstream_rate_limited and not match?(%{sends: 2}, ev)
    no_retry = if limited? or unsent?(why, ev), do: [], else: @no_retry

    with id when is_binary(id) <- failed_id(why, ev),
         {:ok, message} <- Map.fetch(@failed_messages, code) do
      {status, _} = Map.fetch!(@responses, code)
      headers = fixed_headers(code) ++ [{"x-telelem-rid", id}] ++ retry_after(upstream, ev)
      send_fixed(conn, status, headers ++ no_retry, failed_json(code, message, upstream))
    else
      _ -> respond(conn, code, :primary, no_retry)
    end
  end

  # Proof that nothing was sent upstream ("No automatic retry" in the moduledoc).
  # Only an attempt that got its GO can send.
  defp unsent?({:start, _}, %{} = ev), do: Map.get(ev, :go, :not_sent) == :not_sent
  defp unsent?(_why, ev), do: match?(%{exposure: :none}, ev)

  defp retry_after({:status, _}, %{retry_after: n}) when n in 0..3600,
    do: [{"retry-after", Integer.to_string(n)}]

  defp retry_after(_upstream, _ev), do: []

  # No id for a start whose coordinator was certainly never active: there is no
  # receipt to look up.
  defp failed_id({:start, _}, %{activation: a}) when a not in [:confirmed, :unconfirmed], do: nil
  defp failed_id(_why, %{request_id: id}), do: if(Id.valid?(id), do: id)
  defp failed_id(_why, _ev), do: nil

  defp failed_json(code, message, {:status, n}) do
    fields = [message: "#{message}#{n}.", type: :upstream_error, param: nil]
    error_json(fields ++ [code: code, upstream_status: n])
  end

  defp failed_json(code, message, _upstream),
    do: error_json(message: message, type: :gateway_error, param: nil, code: code)

  defp error_json(fields) do
    error = fields |> Enum.map(&pair/1) |> object()
    IO.iodata_to_binary(object([[~s("error":), error]]))
  end

  # Response codes from the log-safe `why` and the owner's report only.
  # The report is there only if the answer is about that attempt, whatever ended the request.
  defp code(_why, {:status, 429}), do: :upstream_rate_limited
  defp code(_why, {:status, _}), do: :upstream_error

  defp code(_why, r) when r in [:deadline, :timeout], do: :gateway_timeout
  defp code(_why, :other), do: :bad_gateway
  defp code(why, _upstream), do: code(why)

  defp code({:start, {:ingress, :unauthenticated}}), do: :unauthenticated
  defp code({:start, {:ingress, r}}) when r in @forbidden, do: :forbidden
  defp code({:start, {:ingress, :no_route}}), do: :not_found
  defp code({:start, {:ingress, :body_too_large}}), do: :payload_too_large
  defp code({:start, {:ingress, :body_timeout}}), do: :request_timeout
  defp code({:start, {:ingress, :body_unavailable}}), do: :bad_request
  defp code({:start, {:ingress, :deadline_exceeded}}), do: :gateway_timeout
  defp code({:start, {:deadline_exceeded, :before_coordinator}}), do: :gateway_timeout
  defp code({:start, {:invalid, :opts}}), do: :internal
  defp code({:start, :invalid_config}), do: :internal
  defp code({:start, _}), do: :unavailable
  defp code({:outcome, {_, :admission_refused}}), do: :unavailable
  defp code({:outcome, {_, r}}) when r in @timeouts, do: :gateway_timeout
  defp code(:receive_timeout), do: :gateway_timeout
  defp code({:fallback, r}) when r in @launch_timeouts, do: :gateway_timeout
  defp code({stage, :deadline}) when stage in [:data, :terminal], do: :gateway_timeout
  defp code(_), do: :bad_gateway

  # ── Body reader ─────────────────────────────────────────────────────────

  defp reader(key, n, opts),
    do: fn max, remaining -> read(key, n, opts, max, remaining) end

  defp read(key, n, %Opts{bodies: bodies} = opts, max, remaining) do
    case Process.get(key) do
      %{read: :not_called} = slot ->
        slot = %{slot | read: :called}
        Process.put(key, slot)

        cond do
          not (is_integer(max) and n <= max) -> read_failed(key, slot, :too_large)
          not (is_integer(remaining) and remaining > 0) -> read_failed(key, slot, :unavailable)
          bodies == nil and not BodyBudget.large?(n) -> read_once(key, slot, n, remaining)
          true -> read_with_share(key, slot, n, opts, remaining)
        end

      _ ->
        {:error, :unavailable}
    end
  end

  # Nothing of the body is read without a share.
  defp read_with_share(key, slot, n, opts, remaining) do
    case BodyBudget.take(opts.bodies, n, client_socket(slot.conn)) do
      {:ok, share} ->
        read_once(key, %{slot | share: share}, n, remaining)

      {:full, limit} ->
        AtLimit.count(opts.at_limit, limit)
        read_failed(key, slot, :no_room)

      :error ->
        read_failed(key, slot, :no_room)
    end
  end

  # The `:ssl` socket inside the pinned Bandit's and Thousand Island's own structs, or nil if
  # they look different. `:none` for another server's conn, as in tests without a listener.
  defp client_socket(%Plug.Conn{adapter: {_, %{transport: %{socket: %{socket: sock}}}}}),
    do: sock

  defp client_socket(%Plug.Conn{adapter: {Bandit.Adapter, _}}), do: nil
  defp client_socket(_conn), do: :none

  defp read_once(key, slot, n, remaining) do
    case read_exact(slot.conn, n, remaining) do
      {:ok, body, conn} ->
        Process.put(key, %{slot | conn: conn, read: :ok})
        if slot.share, do: {:ok, body, slot.share}, else: {:ok, body}

      {:error, reason, conn} ->
        read_failed(key, %{slot | conn: conn}, reason)
    end
  end

  # One `read_body` of exactly `n` bytes, with the latest conn either way: the
  # returned one, or `conn` itself if the read returned none.
  defp read_exact(conn, n, timeout) do
    result =
      try do
        Plug.Conn.read_body(conn, length: n, read_length: max(n, 1), read_timeout: timeout)
      rescue
        e -> if timeout_exception?(e), do: {:error, :timeout}, else: :failed
      catch
        _kind, _reason -> :failed
      end

    case result do
      {:ok, body, %Plug.Conn{} = read} when is_binary(body) and byte_size(body) == n ->
        {:ok, body, read}

      {tag, _body, %Plug.Conn{} = read} when tag in [:ok, :more] ->
        {:error, :length, read}

      {:error, :timeout} ->
        {:error, :timeout, conn}

      _ ->
        {:error, :unavailable, conn}
    end
  end

  defp read_failed(key, slot, reason) do
    Process.put(key, %{slot | read: :failed})
    {:error, reason}
  end

  defp timeout_exception?(e) do
    contained(fn -> Plug.Exception.status(e) end) == {:returned, 408}
  end

  # ── Slot ────────────────────────────────────────────────────────────────

  defp new_slot(%Plug.Conn{adapter: {mod, _}, owner: owner} = conn, bytes) do
    %{
      conn: conn,
      adapter: mod,
      owner: owner,
      read: :not_called,
      # The announced length, and the share of the BodyBudget for it.
      bytes: bytes,
      share: nil,
      header: :not_called,
      calls: 0,
      ok_calls: 0
    }
  end

  @doc false
  # Counts one writer call before its effect; returns the updated slot.
  def slot_begin({__MODULE__, ref} = key) when is_reference(ref) do
    case Process.get(key) do
      %{calls: c} = slot ->
        slot = %{slot | calls: c + 1}
        Process.put(key, slot)
        {:ok, slot}

      _ ->
        :error
    end
  end

  def slot_begin(_key), do: :error

  @doc false
  def slot_put({__MODULE__, ref} = key, slot) when is_reference(ref) and is_map(slot) do
    Process.put(key, slot)
    :ok
  end

  @doc false
  # The conn the stream header is sent from: adapter-owned headers only, the
  # request id (already checked by the writer) exactly once, and the close after a large
  # body ("The body reader" in the moduledoc).
  def stream_conn(%{conn: conn, bytes: bytes}, request_id) do
    close = if BodyBudget.large?(bytes), do: [{"connection", "close"}], else: []
    owned(conn, @stream_headers ++ [{"x-telelem-rid", request_id} | close])
  end

  defp owned(%Plug.Conn{} = conn, headers) do
    %{
      conn
      | resp_headers: headers,
        resp_cookies: %{},
        resp_body: nil,
        private: Map.delete(conn.private, :before_send)
    }
  end

  # ── Endings ─────────────────────────────────────────────────────────────

  defp respond(conn, code, route \\ :primary, extra \\ []) do
    {status, body} = Map.fetch!(@responses, code)
    send_fixed(conn, status, fixed_headers(code, route) ++ extra, body)
  end

  defp send_fixed(conn, status, headers, body) do
    case contained(fn -> Plug.Conn.send_resp(owned(conn, headers), status, body) end) do
      {:returned, %Plug.Conn{state: :sent} = sent} -> sent
      _ -> abort!()
    end
  end

  # Plug's sentinel tells the server a response is already under way, so its
  # error path writes no status; the fresh fixed exception ends the request.
  defp abort! do
    send(self(), @sentinel)
    raise Aborted
  end

  # ── Helpers ─────────────────────────────────────────────────────────────

  defp contained(fun) do
    {:returned, fun.()}
  catch
    _kind, _reason -> :failed
  end

  defp normalized_path?("/" <> rest) when byte_size(rest) > 0 do
    rest
    |> :binary.split("/", [:global])
    |> Enum.all?(&segment?/1)
  end

  defp normalized_path?(_), do: false

  defp segment?(s) when s in ["", ".", ".."], do: false
  defp segment?(s), do: path_chars?(s)

  defp path_chars?(<<>>), do: true

  defp path_chars?(<<c, rest::binary>>)
       when c in ?a..?z or c in ?A..?Z or c in ?0..?9 or c in ~c"-._~",
       do: path_chars?(rest)

  defp path_chars?(_), do: false

  defp requester_opts?(req) do
    Keyword.keyword?(req) and Keyword.keys(req) -- @requester_opt_keys == [] and
      length(Enum.uniq(Keyword.keys(req))) == length(req)
  end
end
