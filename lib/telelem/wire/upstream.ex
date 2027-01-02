defmodule Telelem.Wire.Upstream do
  @moduledoc """
  One upstream attempt for `Telelem.Handoff` over a real Mint TLS connection
  (TEL-005). One process owns the Mint connection and its TLS socket while its
  request runs; nothing else reads, writes or closes it. Without `:reuse` that is
  the socket's whole life ("Kept connections").

  ## Reader: credit-driven, a fixed number of deliveries at a time

  (Bounds: `high_water` decides whether to arm. `max_event` and `hard_cap` are
  abort thresholds checked *after* a delivery has been appended and parsed.
  They are not a ceiling on memory already held: transiently the attempt
  holds up to its previous retained bytes plus one delivery, whose size the
  gateway does not control; see `Telelem.Wire.Limits`.)

  Mint runs in `:passive` mode, so `Mint.HTTP.stream/2` never re-arms the
  socket. The attempt itself arms it with `:ssl.setopts(sock, active: :once)`
  **only** while its retained bytes are below `Limits.high_water`, and it does
  so from a `receive` loop. (A gated attempt may ask for more than one delivery:
  "Several deliveries".) So:

    * it is never blocked in `recv` and sees `{:cancel, _}`, credit and the
      coordinator's `:DOWN` as soon as they arrive;
    * at most one TLS delivery is in flight to its mailbox (gated: `deliveries/2`);
    * when it stops arming, it stops reading. TCP flow control then holds
      the upstream sender (outside the gateway's measurement).

  Downstream, it calls `Handoff.transfer/2` only while it holds byte credit. It
  starts with `Limits.window` and the requester returns credit with
  `{:telelem_wire_credit, handoff, n}` after a downstream write of `n` bytes
  succeeded. A gated attempt starts with `Limits.credit_portion/0` more, because
  `Telelem.Serve.Requester` may hold back less than that much of what it wrote.

  One transfer is one downstream write. It carries the first pending event and
  the ones behind it that are already complete, as they are and in order, up to
  the credit and `write_limit/0` bytes. Always whole events; one that is larger
  than `write_limit/0` goes alone. It never waits for another event: one that
  finds nothing behind it goes out at once.

  ## Dispatch boundary

  After `connect` succeeds the attempt calls `Handoff.begin_dispatch/2` and
  writes the request only on `:ok`. A refused `connect` is therefore provably
  pre-send (`charge: :none`); anything after the grant is `:possible`.

  ## Truthful termination (narrow M1 grammar, see `Telelem.Wire.SSE`)

  The pinned SDK ends iteration *cleanly* at the first event whose data starts
  with `[DONE]`, whatever follows on the wire. Whoever forwards that event
  therefore declares success to the client. So:

    * Only complete SSE events are forwarded, byte for byte. A partial frame
      left when the stream ends or breaks is discarded and counted.
    * **Supported framing only.** A `200 text/event-stream` response is read
      only if its status line on the wire is `HTTP/1.1` and its body is
      framed by exactly `transfer-encoding: chunked` with no
      `content-length`. Mint reports `{:done, ref}` for a close-delimited (or
      length-delimited) body too; such a response, an HTTP/1.0 status line or
      any other coding is a protocol violation
      (`{:unsupported_framing, framing}`) before anything is forwarded.
      Interim (1xx) responses before it are skipped: only the final response's
      status line and headers count. A 101 is final, and so not a stream.
    * The exact `data: [DONE]` event is **held**, not forwarded, until Mint
      reports the chunked body complete (`{:done, ref}` with chunked framing:
      the zero-length terminator chunk arrived). It is never `transfer/2`ed.
      It goes downstream only as the marker of `Handoff.finish/3`, or
      `Handoff.finish/4` with `deadline:` when the attempt was started with
      `:terminal_deadline` (terminal
      authorization; if it is refused the marker is dropped; if it is
      `{:error, :unconfirmed}` the attempt ends `:finish_unconfirmed` and
      never retries), and only if:
      the attempt was released, every earlier event was transferred, a
      `finish_reason` that OpenAI documents for chat completions (`stop`, `length`,
      `tool_calls`, `content_filter`, `function_call`) was seen (and no other), no
      error event and no protocol violation. Otherwise the held `[DONE]` is
      dropped and the attempt ends without `finish`: the coordinator reports
      `incomplete` (after commit) or `failed`. The upstream's own finish
      chunk is forwarded unchanged when it arrives. The gateway never
      synthesizes or rewrites a terminal.
    * A `[DONE]`-prefixed but non-exact sentinel, any event outside the M1
      grammar, any non-comment event after `[DONE]`, or anything but blank
      lines and whole comment lines left there when the body ends is a protocol
      violation. It is not forwarded, reading stops, and earlier complete
      events are still flushed.
    * **The first output starts the response**: text, reasoning, a tool call, a
      refusal, a finish reason or usage (`:semantic`). The attempt then becomes
      `ready` and forwards what it holds. Reasoning must count: a model can send
      more of it before its text than `high_water`, and a reader that holds all
      of that stops reading for good. After it there is no second request
      ("Other failures" says what else can come before one).
    * A top-level error event stops reading. If the attempt already holds
      output it is released and the error event is forwarded (the SDK raises
      `APIError`), then it ends `incomplete`. An error before any output
      fails the attempt before commit and nothing is forwarded.
    * A clean HTTP end without `[DONE]`, a reset or an overflow ends the
      attempt without `finish`.
    * No retry, no reconnect, no fallback inside an attempt.

  ## Classification for the controller

  The attempt sends `{:telelem_wire, self(), id, event}` to its controller:

    * `{:connect_failed, :refused, reason}`: `:econnrefused` from `connect`,
      before any request byte was written. The only failure a controller may
      treat as "provably not dispatched, safe to fail over". (A backup after an
      upstream's refusal is the coordinator's decision, not a controller's.)
    * `{:connect_failed, :ambiguous, reason}`: any other connect/TLS failure.
      Still no request bytes were written, but it is not a refusal (timeout,
      untrusted certificate, ...); the controller must not fail over.
    * `{:ended, reason, stats}`: final, after the socket is closed and
      `Handoff.cleaned/3` was acknowledged. For a complete response that was
      not a usable stream (`:upstream_status`), `stats.retry_after` is its
      `Retry-After` as `retry_after/1` reads it, or nil.

  A `{:telelem_wire_probe, from, ref}` message is answered with
  `{ref, snapshot}`: a live view of retained bytes, credit and arming, for
  evidence.

  ## Gated attempt (opt-in: `gate: [target:, deadline:]`)

  Off by default; without `:gate` (or with exactly one `gate: nil`) nothing
  below applies and every shape above is unchanged. More than one `:gate`
  entry (a leading `gate: nil` included) raises `ArgumentError` before either
  mode is chosen.

  **Supported launch only.** A gated attempt runs only as a guarded owner
  started by `Telelem.Wire.OwnerGuard` (see "Guarded owner" below).
  `start_link/1` (and so `child_spec/1`) raises `ArgumentError`
  (`"Upstream gate: a gated attempt starts only through
  Telelem.Wire.OwnerGuard"`) for any single non-nil `:gate`, valid or not,
  and spawns nothing; `init/1` given a gated payload exits
  `{:shutdown, :guarded_only}` before any call. The interface below is
  validated by `validate_guarded!/1` (the launcher's check, separately
  testable) and once more in the owner after its GO.

  It requires a coordinator started with `coordinator_grant`
  (see `Telelem.Handoff`): the attempt attaches with
  `Handoff.attach_grant/3`, which any other coordinator refuses with
  `{:error, :grant_required}` before registering it, so the attempt ends
  without dialing.

  **Interface, validated by `validate_guarded!/1` in the launcher before
  anything is spawned (`ArgumentError`, naming only the offending field) and
  again in the owner.** Exactly the keys `:handoff` (pid), `:id`, `:controller` (pid),
  `:body` (binary, at most `limits.max_request_body` bytes), `:limits` (a
  `Telelem.Wire.Limits` whose every numeric field is an integer in `1..max`,
  `max` being `2^32 - 1` for the `*_ms` timeouts and `2^31 - 1` for the byte
  counts and socket buffer sizes, and whose relations `Limits.new/1`
  accepts), `:gate`, and optionally `:terminal_deadline` equal to the gate's
  deadline, `:reuse` ("Kept connections"), `:long`, a boolean ("Long routes"), and
  `:share` ("The request's share"), without which a body above `BodyBudget.free_bytes/0` is
  refused; each once. Legacy attempts and
  the `Limits` defaults are not affected by these checks. `:lane`, `:path` and
  any other key are refused: the destination, trust and transport options
  come only from the target and the limits (plus a fixed `nodelay: true`).
  `:gate` is exactly `[target: t, deadline: d]`:

    * `t` is a `Telelem.Sandbox.VerifiedTarget` that
      `VerifiedTarget.check(t, t.deployment_id)` accepts **and** whose
      `address` is IPv4 (`::1` is refused in this slice). The attempt dials
      `t.host` (proved equal to the canonical text of `t.address`, so no
      name resolution) on `t.port`, with `VerifiedTarget.connect_opts(t)` only
      (fixture CA, `verify_peer`, `ssl` `log_level: :none`; no OS trust
      store fallback).
    * `d` is the coordinator's absolute `:terminal_deadline`
      (`System.monotonic_time(:millisecond)`). The same integer is passed as
      `deadline:` to `Handoff.attach_grant/3`, `Handoff.begin_dispatch/3` and
      `Handoff.finish/4`. It may be past, but at most
      `Handoff.max_deadline_ahead_ms/0` (4_294_966_295 ms, `2^32 - 1` minus
      the coordinator's 1000 ms grace) ahead of now; a later one is refused
      before spawn, since no Handoff wait could cover `d + grace`.

  **Order.**

    1. `attach_grant(h, id, deadline: d)`. Its `:ok` comes only from a
       `coordinator_grant` coordinator, after the authority reserved the
       grant for this pid, so nothing is dialed before the reservation. A
       coordinator without `coordinator_grant` replies
       `{:error, :grant_required}` (controller:
       `{:ended, {:attach, :error, :grant_required}, stats}`).
    2. Check, without waiting: a coordinator `{:cancel, _}`, the
       coordinator's `:DOWN` (the attach monitor) and `now < d`. Any of them
       stops the attempt before dialing.
    3. Connect and TLS (clamped, see below), then the same check.
       A connect that fails with exactly `:econnrefused` is reported with
       `Handoff.refused/2`; every other connect or TLS failure with
       `Handoff.failed(h, id, :attempt_failed)` ("Other failures").
    4. `begin_dispatch(h, id, deadline: d)`. From its `:ok` the attempt's
       claim is `:possible`, whether or not it then sends.
    5. The same check, directly before the one `Mint.HTTP.request/5` call.
       There is exactly one request call site, reached at most once.
    6. While streaming: the clock is checked at the top of every loop turn
       and before every `transfer/2`, and every wait (for the upstream or
       for downstream credit) is bounded by the time left to `d`. Reaching
       `d` stops the attempt (`:deadline`); no `finish` is attempted.

  Every end closes the Mint connection (and so its socket), or gives it to the
  holder ("Kept connections"), before the voluntary `Handoff.cleaned/3` (or
  `failed/3`, "A refusal" and "Other failures"). After
  the attach, `cleaned/3` is sent only on its `:ok` or `{:cancel, _}`. `attach_grant/3` cancels only a caller it
  registered, so the coordinator then knows this pid. It is never sent
  after an `{:error, _}` attach: a refusal before registration (for example
  `{:error, :dispatch_deadline}` when the coordinator handles the attach at
  or after `d`; controller: `{:ended, {:attach, :error, :dispatch_deadline},
  stats}`, `cleaned_ack: :not_sent`) or a call with no answer
  (`:unconfirmed`, `:handoff_down`). Another process must not acknowledge
  the attempt id.

  **Controller messages are sanitized** to a fixed vocabulary: the controller
  gets `{:connect_failed, :refused | :ambiguous, kind}` or exactly one
  `{:ended, reason, stats}`, also when attach is refused (legacy sends
  nothing then). `kind`, `reason` and every nested term are atoms from fixed
  lists, an HTTP status integer, or `:other`. No upstream body, error
  message, TLS alert text, coordinator or requester reason term, socket,
  pid, host or certificate is copied. `stats` carry counters, `claim`, a
  `cleaned_ack` of `:ok | :error` and, as above, `retry_after`.

  **Timeout clamps applied (the only ones this slice can apply):**

    * Connect: OTP `ssl` applies the one `timeout` given to the TCP connect
      and again to the TLS handshake, so the attempt passes
      `min(connect_timeout_ms, div(d - now, 2))` and does not dial when that
      is below 1 ms.
    * Sending the request: `send_timeout_ms`, see "Sending the request".
    * Waits for upstream data: `min(response_timeout_ms, d - now)` (but see "Long
      routes"); for downstream credit (legacy: unbounded): `d - now`.

  **Limits, not solved here (no hard expiry).** The deadline is cooperative.
  Not clamped: the request write (`Mint.HTTP.request/5` -> `:ssl.send/2` has
  no per-call timeout; but see "Sending the request"), `ready/2`,
  `transfer/2` and `cleaned/3` (the coordinator's 5 s call timeout),
  `attach_grant/3`, `begin_dispatch/3` and `finish/4` (`d` plus the coordinator's
  grace), `Mint.HTTP.close/1` (OTP's own close behaviour), parsing of one
  delivery, and scheduling. A blocked call delays the next check; nothing
  here proves socket teardown timing or slot quiescence.

  **Several deliveries.** Every arming is a call to the `ssl` process. A gated
  attempt that holds little asks for four deliveries at once (`active: 4`), else for
  one. `deliveries/2` decides: four only if three deliveries of twice
  `upstream_recbuf` (what Linux makes of that option) on top of what is retained
  stay below `high_water`. So with deliveries of up to that size, each still
  arrives on top of less than `high_water`, as with one at a time. The memory bound
  is in `Telelem.Wire.Limits`. What follows from it:

    * Once the read side has ended, a delivery asked for earlier can still come. It
      is dropped unread, and the connection is not kept.
    * Waiting for credit is not waiting for the upstream, also while deliveries are
      still due. The upstream's idle timeout does not run then.
    * A cancel, stop or loss of the coordinator can have up to four deliveries ahead
      of it in the mailbox, where it was one.

  ## Sending the request

  `:ssl.send/2` returns once the runtime has queued the request, not once it has left:
  what the kernel does not take waits in the socket's own queue. So the write does not
  block the attempt, and its return says nothing about an upstream that does not read.
  The attempt looks at that queue (`:ssl.getstat/2`, `send_pend`) directly after the
  write, and usually finds it empty. If not, it looks again `send_timeout_ms` after it
  began to send. If anything is still queued then, the attempt ends with
  `:upstream_timeout` and the claim `:possible`.

    * What the kernel has taken counts as sent, also if the upstream never reads it.
      The limits on waiting for an answer cover that.
    * The second look has its own time, on every route. Nothing that arrives puts it
      off, and it does not extend the wait for a byte or for output.
    * An ordinary close waits for the queue, for minutes if the upstream does not
      read. So an attempt that ends with a queue that is not empty first has the socket
      give it up. Such a connection is never kept.

  ## An answer that is too early

  An upstream can send a complete answer before it has the whole request. That answer
  cannot be one to the whole request, and the close that follows would cut the rest off. So
  with a body above 1 MiB the attempt then ends with `{:protocol_violation, :too_early}` and
  the claim `:possible`, and not as a success: the `[DONE]` is not passed on.

    * This is asked only for a request with such a body. Directly after the write the
      attempt notes how much the connection was given to send so far (`BodyBudget.sent/1`),
      and `BodyBudget.arrived?/2` says whether all of that is acknowledged. It asks every
      20 ms and with each delivery until the answer is yes, and a last time before the
      success.
    * Only an acknowledgement is a yes. No answer, a reset, or a count that cannot be read is
      none, and without one there is no success.
    * After a yes it does not ask again. An acknowledgement cannot be taken back, and once
      both sides close in an orderly way, the kernel's state is that of a dead connection.
    * An upstream that has read the whole request before it ends its answer has
      acknowledged it with that answer, at the latest. So it gets its success, but for
      the next point.
    * Once the connection is closed here, because the upstream closed or reset it, nobody can
      tell any more. Without a yes by then it is no success. That takes an upstream that
      sends its whole answer and closes in one burst, within about 20 ms after the end of the
      request.
    * Every other end stays what it was: a 413 or 429 that comes early counts as it is
      ("A refusal").
    * A body up to 1 MiB is not asked about, so an early whole answer to it is a success. What
      is still queued in this VM then is given up at the close ("Sending the request"). What
      the kernel has taken is still sent after that close.

  ## A refusal (gated attempts, D-074, D-075)

  An upstream refuses the request with a **complete** final answer, body included, that has

    * status 429; or
    * status 503, unless that answer has `x-should-retry: false`. Its body does not matter:
      a proxy's plain-text 503 counts too, also one that it sends after the model server
      behind it already had the request. **So a refused request may have been carried out.**

  The attempt closes its connection first, whatever is still queued for it, and then calls
  `Handoff.failed(h, id, :upstream_refused)` instead of `cleaned/3`. This close does not wait
  for the upstream's own, which `:ssl.close/1` does for up to 5 s: the answer has been read,
  and the backup shares the request's deadline. (If the upstream said `Connection: close`,
  Mint has closed already, with that wait. Such an upstream normally closes at once.)

  The coordinator decides whether that opens the backup; the attempt is not told and reports
  the same end either way. Only a stream has output, and such an answer is none, so nothing
  was elected.

  Interim responses do not count, only the final head. On a kept connection, a 429 or 503
  that nobody asked for is taken for the answer ("What this cannot exclude" below), and so
  for a refusal.

  ## Other failures (gated attempts, D-074)

  An attempt that fails in one of the ways below, before any output reaches the client, closes
  in the same fast way and calls `Handoff.failed(h, id, :attempt_failed)`. **Only on a route with `retry_failures`
  does the coordinator open the backup for it** (`Telelem.Serve.Primary`); on any other it is
  what `cleaned/3` is. The attempt does not know which. `failure/2` decides, from the end alone:

    * a connect that failed in another way than by a refusal, TLS included. Nothing was sent;
    * a complete answer that is no refusal, with a status that `Telelem.Route.Health` counts
      as a failure of the deployment: 5xx, 408 or 401. **A 503 with `x-should-retry: false` is
      one of them**: that header keeps it from being a refusal, and so from the default. The
      owner of a route with `retry_failures` has accepted a second execution, and the header
      is about asking this upstream again;
    * a connection that broke, also a kept one that was dead after the permission, but not
      while a part of the request was still queued here (below);
    * a stream without a whole output event that ends, has an error event or breaks a rule;
    * a time limit, but not on a long route.

  Everything else is `cleaned/3`, with an ordinary close, which can wait 5 s for an upstream
  that ignores it: other statuses, a 200 that is no stream among them; an end by the
  coordinator, the client or the deadline; and an answer over a size limit.

  **The status decides as soon as it is known.** If it is one of those other statuses, nothing
  that then happens to the rest of the answer (a cut, a reset, a time limit, bad framing) makes
  the end one of the ways above.

  **An answer can come before the upstream has the whole request**, and the send then fails,
  times out or breaks off before the attempt has read it:

    * A new connection is armed before the request, so what its TLS process has is delivered
      also if the write fails.
    * **A time limit, a failed write or a break is retried only if nothing is left to
      interpret.** After the close, the attempt looks whether anything was delivered and not
      read yet. If so there is no retry, whatever it says, a 429 or 500 too: to say what it is
      would take a second reader of answers. Nor is there one if the attempt has read a part of
      a final head and no failing status, or something that is no HTTP. What a kept connection
      had before the request is still no answer to it ("Kept connections").
    * If the connection breaks while a part of the request is still queued in this VM, OTP can
      throw away an answer that the kernel already had, and nobody can tell. So without a
      final status that end is not retried. The attempt looks at the queue every 20 ms until it is
      empty, so for up to that long after the last byte has left it still counts as queued.

  Not seen: an answer that nobody asked for on a new connection, if a reset follows and the
  write fails before the TLS process has read it. Nothing of the request has left then.

  Not seen either: an answer that had come when the connect returned an error. That is a failed
  connect, whatever the upstream sent, and the attempt never had the permission to send. **The
  error decides, not when the upstream closed.** It can close early and the connect still
  succeeds; then all of the above applies. For an error it is enough that the connection is gone
  while the connect still does TLS or sets socket options.

  **No output reached the client, but the upstream may have written and billed some.** Only a
  whole `:semantic` event is known to be output, and it rules out a second send, whether or not
  it was forwarded or even kept. An event that is cut short, if only by its blank line, or that
  this module cannot read, is thrown away, and the attempt can still be one of the above. An
  answer over a size limit could be treated in the same way; it is not retried as a
  precaution, because so much unread data is most likely output.

  This is what the switch counts as a failure of the deployment, but for five ends that it
  counts and that are not retried: a size limit, a long route's time limits, a rest that
  fails after one of the other statuses, a connection that broke with a part of the
  request still queued, and an answer that was not read or not understood by then.

  ## Long routes (`long: true`, D-062)

  `Telelem.Serve.Primary` sets it for a route with a deadline above 60 s. Then
  `response_timeout_ms` does not apply. Instead, the attempt ends with
  `:upstream_timeout` when there was no **output** (a `:semantic` event)

    * for `first_output_ms` since it began to send the request, also if it stopped
      reading because it holds too much without any output; or
    * after the first output, for `silence_ms` since the last one.

  Nothing else extends either limit: no comment, no event without output, no part of
  an event, no `[DONE]`. A model that is working can be silent for minutes; an
  upstream that sends only heartbeats must not hold a slot until the deadline.

  While the attempt does not read because it holds whole events that the client has yet
  to take, `silence_ms` stands still. If it stopped reading for another reason, such as
  an unfinished chunk header that fills it, the limit goes on. Once the read side has
  ended neither limit applies: the upstream has nothing more to say.

  ## The request's share (`share:`, D-065, D-082)

  In the ordinary composition every request comes with its share of
  `Telelem.Wire.BodyBudget`. `Telelem.Wire.OwnerGuard` names this process there before the
  GO. The attempt itself names its connection's TLS processes directly before it sends. If
  that fails, nothing is sent and the attempt ends, with the claim `:possible`. Once the
  holder has the connection, those processes let go of the share (`BodyBudget.kept/4`).

  **A body above `BodyBudget.free_bytes/0` (1 MiB)** needs a share. Its connection's port is
  named too, which also makes every close of that socket throw away what is still queued,
  until the upstream has the whole request ("An answer that is too early"). Such a connection
  can come from the holder and go back to it. Before it goes back, `BodyBudget.passed_on/1`
  takes the port's name away again: the end of this attempt must not end a connection that
  another one may have by then.

  ## Collecting (`BodyBudget.collect/2`)

  With a share, the attempt asks for a collection in the processes that have the share and in
  the coordinator, which otherwise keep garbage while they wait:

    * **500 ms after the first output** was passed on, once. What is left of the request goes
      then. A stream that is over by then never pays for it.
    * **When the client has stalled:** an event, or the final `[DONE]`, has waited for credit
      for 300 ms without a break. Again every 5 s while that lasts, since the upstream can still deliver. Never
      more often than that, so a client that is only slow costs little.

  Neither is a limit, and neither ends or releases anything.

  ## Kept connections (opt-in: `reuse: [holder:, tenant:]`, D-034)

  `Telelem.Serve.Primary` sets it in the ordinary composition; without it (or with
  `reuse: nil`) nothing below applies. Gated attempts only, and only for a target whose
  `connections` is `:keep_http1`: for any other, `:reuse` is refused. `:holder` is the
  local pid of a `Telelem.Wire.Holder`, `:tenant` the tenant ID of the
  authenticated request, which is part of the key a connection is kept under.

  **Take**, after the attach and its check (step 2), before any dial. The
  attempt asks the holder once. No untouched connection within two times
  `Holder.call_ms/0`: it connects as above.

  **Give back**, instead of the close, before `cleaned/3`. Only after
  `:finished` (so the end of the chunked body was read and `finish` accepted),
  with a body above 1 MiB only once the upstream's TCP has acknowledged all of it, and only
  if Mint has the connection open (`Connection: close` closes it) with
  no request and nothing buffered in either direction, no partial event is left, the socket is
  passive (made so first, if deliveries were still due) with nothing delivered since
  the end of the body, and no cancel, stop, coordinator loss or
  deadline has arrived. After every other end the connection is closed.

  **Cancellation.** Every step of both that can block is bounded and followed by
  the check of step 2, before anything is sent or given away. So a cancel, stop,
  coordinator loss or deadline that arrives during such a step ends the attempt
  and closes the connection. What cannot be recalled is the request write once
  begun, and the connection once the holder was told that it is free.

  **Failure.** A kept connection proves nothing about what was sent:

    * Found dead, or with any byte on it, when it is taken: nothing was sent and
      no permission asked. The holder closes it and the attempt connects anew.
      Only that new connect can be reported with `Handoff.refused/2`.
    * After that, so also after `begin_dispatch` returned `:ok`: the attempt
      ends, with the claim `:possible`. No second connection here, and a backup
      only as "Other failures" says. This includes the last look directly before the request: whatever
      the upstream sent by then is not an answer to it.

  **What this cannot exclude.** Between that last look and the request's
  arrival, the upstream can close (the request then ends as above) or send
  bytes nobody asked for. HTTP/1.1 has no way to tell such bytes from the
  answer, so they are read as one. **Valid events are forwarded as they arrive,
  before anything is known about the end.** So the client can get part of an
  answer to another request of the same tenant and deployment. A complete stream
  decides only whether the request also ends as a success: without one there is
  no `[DONE]` and the outcome is `incomplete`, but what was forwarded stays with
  the client.

  ## Guarded owner (TEL-012, `Telelem.Wire.OwnerGuard` only)

  `guarded/1` is the fixed entry the guard spawns (linked and monitored, not
  trapping exits). It takes only metadata (token, activation limit `A`,
  deadline `D`, pinned coordinator; `A <= D`) and waits for one GO with the
  exact token until `A` (at `A` it has expired; a stop before GO exits
  `{:shutdown, :stopped}`). On GO, in this order:

    1. the payload is validated once: a valid gated attempt pinned to the
       same coordinator and to the same `D`, else `{:shutdown, :refused}`;
    2. directly before the one `attach_grant/3` call, with nothing in
       between: a pending scoped stop (`{:shutdown, :stopped}`), then `A`
       (`now >= A`: `{:shutdown, :expired}`).

  Each of these exits sends nothing anywhere and attaches nothing. `D` stays
  the independent request deadline of every later step.

  The guard's scoped stop (`{:telelem_owner_stop, token}`) is consumed,
  without waiting, only at these checkpoints:

    * before the attach (above);
    * after attach, after connect and before the request (step 2, 3 and 5
      above, as `{:stopped, stage, :guard_stop}`);
    * while streaming: in the receive, before each credit-driven
      `Handoff.transfer/2`, and before the terminal `Handoff.finish/3,4`
      (the held `[DONE]` is then dropped); all as `:guard_stop`.

  It is cooperative and not an atomic revocation: a stop that arrives after a
  checkpoint does not undo or interrupt the call that follows it (a
  `transfer/2` or `finish` already begun may complete), and a call that
  blocks (for example `attach_grant/3` waiting for a reservation) does not
  see it; the guard then kills the exact pid at its fence. Legacy attempts
  never receive or match it.

  Not covered by listener-free tests: the streaming checkpoints (they need a
  TLS handshake to reach).
  """

  import Telelem.Route.Health, only: [is_failed_status: 1]

  alias Telelem.Handoff
  alias Telelem.Sandbox.{Id, VerifiedTarget}
  alias Telelem.Wire.{BodyBudget, Holder, Limits, SSE}

  @tag :telelem_handoff
  # How often an attempt asks whether the request has arrived ("An answer that is too early").
  @look :telelem_wire_look
  @look_ms 20
  # See "Collecting" in the moduledoc.
  @collect :telelem_wire_collect
  @first_collect_ms 500
  @stall_collect_ms 300
  @stall_again_ms 5_000
  # The most TLS deliveries asked for at once ("Several deliveries").
  @deliveries 4

  def child_spec(opts) do
    %{
      id: {__MODULE__, Keyword.fetch!(opts, :id)},
      start: {__MODULE__, :start_link, [opts]},
      restart: :temporary
    }
  end

  @doc """
  Starts an attempt. Options: `:handoff`, `:id`, `:controller` (PID),
  `:lane` (`%{name:, host:, port:, cacerts: | cacertfile:}`), `:path`,
  `:body`, `:limits` (`Telelem.Wire.Limits`), and optionally
  `:terminal_deadline`.

  `:terminal_deadline` is the coordinator's absolute `:terminal_deadline`
  (`System.monotonic_time(:millisecond)`), the same integer the coordinator
  was started with. When given, the attempt passes it to
  `Handoff.finish/4` as `deadline:`, so terminal authorization waits at most
  until that deadline plus the coordinator's grace across both of finish's
  waits. When absent or `nil` (legacy M1), the attempt calls
  `Handoff.finish/3` exactly as before. Any other value raises
  `ArgumentError` in the caller, before the attempt is spawned.

  A single non-nil `:gate` raises `ArgumentError` here and spawns nothing:
  gated attempts start only through `Telelem.Wire.OwnerGuard` ("Gated
  attempt" above). A duplicate `:gate` raises before either mode is chosen.
  """
  def start_link(opts) do
    case mode!(opts) do
      :legacy ->
        case Keyword.get(opts, :terminal_deadline) do
          d when is_nil(d) or is_integer(d) ->
            :ok

          other ->
            raise ArgumentError,
                  "Upstream :terminal_deadline must be an integer or nil, got: #{inspect(other)}"
        end

      :gated ->
        # Ordinary startup never spawns gated work, valid payload or not.
        gate_error("a gated attempt starts only through Telelem.Wire.OwnerGuard")
    end

    {:ok, :proc_lib.spawn_link(__MODULE__, :init, [opts])}
  end

  # Mode selection. Every `:gate` entry is counted first, so a duplicate
  # (`[gate: nil, gate: [...]]` included) is refused before either mode is
  # chosen; no `:gate`, or exactly one `gate: nil`, is legacy.
  defp mode!(opts) do
    gates = if is_list(opts), do: for({:gate, g} <- opts, do: g), else: []

    case gates do
      [] -> :legacy
      [nil] -> :legacy
      [_] -> :gated
      _ -> gate_error(":gate must be given at most once")
    end
  end

  @gate_optional [:terminal_deadline, :reuse, :long, :share]
  @gate_required [:handoff, :id, :controller, :body, :limits, :gate]
  @gate_keys @gate_required ++ @gate_optional

  # Gated attempts only: every numeric field of `Limits`, an integer in
  # 1..max. Timeouts fit an Erlang `receive ... after` / timer (2^32 - 1 ms);
  # byte counts and socket buffer sizes fit a signed 32-bit int. Checked
  # before `Limits.new/1`, whose relations compare terms of any type.
  @max_timeout_ms 4_294_967_295
  @max_bytes 2_147_483_647
  @gate_limit_ranges [
    window: @max_bytes,
    max_event: @max_bytes,
    high_water: @max_bytes,
    hard_cap: @max_bytes,
    cleanup_timeout_ms: @max_timeout_ms,
    cleanup_deadline_ms: @max_timeout_ms,
    connect_timeout_ms: @max_timeout_ms,
    register_timeout_ms: @max_timeout_ms,
    response_timeout_ms: @max_timeout_ms,
    send_timeout_ms: @max_timeout_ms,
    first_output_ms: @max_timeout_ms,
    silence_ms: @max_timeout_ms,
    max_request_body: @max_bytes,
    upstream_recbuf: @max_bytes,
    upstream_read_buffer: @max_bytes,
    downstream_sndbuf: @max_bytes
  ]

  @doc false
  # The gated numeric limit ranges, `[{field, max}]` (min is always 1).
  def gate_limit_ranges, do: @gate_limit_ranges

  # The gated interface: a closed key set, each key once, and a target that
  # VerifiedTarget re-validates. Messages name the field, never its value.
  defp gate!(opts) do
    unless is_list(opts) and Enum.all?(opts, &match?({k, _} when is_atom(k), &1)),
      do: gate_error("options must be a keyword list")

    keys = Keyword.keys(opts)
    unless length(Enum.uniq(keys)) == length(keys), do: gate_error("each option at most once")

    case keys -- @gate_keys do
      [] -> :ok
      [k | _] -> gate_error("option #{inspect(k)} is not accepted")
    end

    case @gate_required -- keys do
      [] -> :ok
      [k | _] -> gate_error("option #{inspect(k)} is required")
    end

    {target, deadline} =
      case opts[:gate] do
        [target: t, deadline: d] when is_integer(d) -> {t, d}
        [deadline: d, target: t] when is_integer(d) -> {t, d}
        _ -> gate_error(":gate must be exactly [target: _, deadline: integer]")
      end

    # Handoff's shared bound: every Handoff wait on `d` is `d + grace`, which
    # must fit one wait. Checked before spawn and again in the attempt (later,
    # so never looser). A past deadline passes and stops the attempt as before.
    unless Handoff.deadline_in_range?(deadline),
      do: gate_error(":gate deadline must be at most #{Handoff.max_deadline_ahead_ms()} ms ahead")

    case target do
      %VerifiedTarget{deployment_id: id} = t ->
        case VerifiedTarget.check(t, id) do
          :ok -> :ok
          {:error, why} -> gate_error(":gate target rejected (#{inspect(why)})")
        end

        unless match?({_, _, _, _}, t.address), do: gate_error(":gate target must be IPv4")

      _ ->
        gate_error(":gate target must be a verified target")
    end

    case Keyword.fetch(opts, :terminal_deadline) do
      :error -> :ok
      {:ok, ^deadline} -> :ok
      {:ok, _} -> gate_error(":terminal_deadline must equal the gate deadline")
    end

    unless is_pid(opts[:handoff]), do: gate_error(":handoff must be a pid")
    unless is_pid(opts[:controller]), do: gate_error(":controller must be a pid")

    unless reuse?(opts[:reuse]),
      do: gate_error(":reuse must be exactly [holder: local pid, tenant: id]")

    unless opts[:reuse] == nil or target.connections == :keep_http1,
      do: gate_error(":reuse is not allowed for this target")

    unless is_boolean(Keyword.get(opts, :long, false)),
      do: gate_error(":long must be a boolean")

    limits =
      case opts[:limits] do
        %Limits{} = l -> l
        _ -> gate_error(":limits must be a Telelem.Wire.Limits")
      end

    for {k, max} <- @gate_limit_ranges do
      v = Map.get(limits, k)

      unless is_integer(v) and v >= 1 and v <= max,
        do: gate_error(":limits #{k} must be an integer in 1..#{max}")
    end

    limits =
      try do
        Limits.new(limits |> Map.from_struct() |> Map.to_list())
      rescue
        _ -> gate_error(":limits are inconsistent")
      end

    body = opts[:body]

    unless is_binary(body) and byte_size(body) <= limits.max_request_body,
      do: gate_error(":body must be a binary of at most max_request_body bytes")

    unless BodyBudget.share?(opts[:share]) or
             (opts[:share] == nil and not BodyBudget.large?(byte_size(body))),
           do: gate_error(":share must be a BodyBudget share, and a large body needs one")

    %{target: target, deadline: deadline}
  end

  defp reuse?(nil), do: true

  defp reuse?([{_, _}, {_, _}] = r) do
    h = r[:holder]
    is_pid(h) and node(h) == node() and Id.valid?(r[:tenant])
  end

  defp reuse?(_), do: false

  defp gate_error(msg), do: raise(ArgumentError, "Upstream gate: " <> msg)

  # ── guarded owner entry (TEL-012, `Telelem.Wire.OwnerGuard`) ────────────

  @go_tag :telelem_owner_go
  @stop_tag :telelem_owner_stop

  @doc false
  # Launcher-side check of a guarded payload: gated mode only (one non-nil
  # `:gate`), the full gated interface. Raises `ArgumentError` naming the
  # field. Returns the pinned coordinator and the gate deadline.
  def validate_guarded!(opts) do
    unless mode!(opts) == :gated, do: gate_error(":gate is required")
    %{deadline: d} = gate!(opts)
    %{handoff: Keyword.fetch!(opts, :handoff), deadline: d}
  end

  @doc false
  # The fixed owner entry, spawned only by `Telelem.Wire.OwnerGuard` (linked
  # and monitored by the guard, not trapping exits). Waits for one GO carrying
  # the exact token until the activation limit `until` (equality expires),
  # validates the payload once against the pinned coordinator and gate
  # deadline, then rechecks a pending stop and the limit directly before the
  # gated attach. A scoped stop or no GO ends it without attaching. No result
  # is sent anywhere before the attach.
  def guarded(%{ref: ref, until: a, deadline: d, handoff: h} = meta)
      when is_reference(ref) and is_integer(a) and is_integer(d) and a <= d and is_pid(h) and
             map_size(meta) == 4 do
    left = a - System.monotonic_time(:millisecond)

    if left <= 0 do
      exit({:shutdown, :expired})
    else
      receive do
        {@go_tag, ^ref, opts} -> go(opts, meta)
        {@stop_tag, ^ref} -> exit({:shutdown, :stopped})
      after
        min(left, @max_timeout_ms) -> guarded(meta)
      end
    end
  end

  def guarded(_), do: exit({:shutdown, :invalid_meta})

  # One validation of the payload, pinned to this owner's coordinator and
  # request deadline D. The pending stop and A are rechecked later, directly
  # before the attach (`gated_attach/1`), so validation time cannot pass A.
  defp go(opts, %{ref: ref, until: a, deadline: d, handoff: h}) do
    gate =
      try do
        if mode!(opts) == :gated, do: gate!(opts)
      rescue
        ArgumentError -> nil
      end

    case gate do
      %{deadline: ^d} ->
        if Keyword.fetch!(opts, :handoff) === h,
          do: run(opts, gate, %{token: ref, until: a}),
          else: exit({:shutdown, :refused})

      _ ->
        exit({:shutdown, :refused})
    end
  end

  @doc false
  # Ordinary (legacy M1) startup only. A gated payload never runs from here:
  # gated work is reachable only through `guarded/1`.
  def init(opts) do
    if mode!(opts) == :gated, do: exit({:shutdown, :guarded_only})
    run(opts, nil, nil)
  end

  # `gate` and `guard` are both nil (legacy) or both set (guarded owner).
  defp run(opts, gate, guard) do
    %Limits{} = limits = Keyword.fetch!(opts, :limits)

    s = %{
      h: Keyword.fetch!(opts, :handoff),
      id: Keyword.fetch!(opts, :id),
      ctl: Keyword.fetch!(opts, :controller),
      lane: if(gate, do: gate_lane(gate.target), else: Keyword.fetch!(opts, :lane)),
      path:
        if(gate,
          do: "/v1/chat/completions",
          else: Keyword.get(opts, :path, "/v1/chat/completions")
        ),
      body: Keyword.fetch!(opts, :body),
      limits: limits,
      # Absolute, shared with the coordinator; nil = legacy finish/3.
      terminal_deadline: if(gate, do: gate.deadline, else: Keyword.get(opts, :terminal_deadline)),
      # nil = legacy; else %{target:, deadline:} (see "Gated attempt").
      gate: gate,
      # nil, or the OwnerGuard token of a guarded owner's scoped stop.
      stop_token: if(guard, do: guard.token),
      # nil, or the guarded owner's activation limit A.
      until: if(guard, do: guard.until),
      # nil, or a share of the BodyBudget (see "The request's share").
      share: if(gate, do: opts[:share]),
      # nil, or %{holder:, key:} (see "Kept connections").
      reuse: if(gate, do: reuse(opts[:reuse], gate.target, limits)),
      # See "Long routes". `since_ms`: when sending began, then the last output.
      # `stalled_ms`: since when the attempt does not read because of the client, or nil.
      long: gate != nil and Keyword.get(opts, :long, false),
      # When the queued rest of the request must have left, or nil if none is known.
      send_by: nil,
      # See "An answer that is too early". `sent`: what the upstream must have acknowledged
      # before a success, or nil if that is not asked. `arrived`: whether it once had.
      sent: nil,
      arrived: false,
      # Whether a part of the request may still be queued in this VM ("Other failures").
      queued: false,
      # When the wait for a byte began, if a look at that queue interrupted it, else nil.
      idle_from: nil,
      since_ms: nil,
      stalled_ms: nil,
      # Of `conn`: whether it came from the holder, when it was opened, and how
      # many requests it carried before this one.
      kept: false,
      opened_ms: nil,
      uses: 0,
      hmon: nil,
      conn: nil,
      ref: nil,
      sock: nil,
      # Whether deliveries are due, and how many (`active: n`).
      armed: false,
      left: 0,
      # Whether anything came from the socket after the read side had ended.
      late: false,
      dispatched: false,
      status: nil,
      phase: :awaiting_status,
      # {:pending, first_bytes} until a status line's 12-byte start is seen,
      # {:interim, last_bytes} inside the head of a 1xx, then, for the final
      # response, {:http, {major, minor}} or :unparsed.
      wire: {:pending, ""},
      # Whether something from the upstream was left unread at the end ("Other failures").
      unread: false,
      framing: nil,
      role: :candidate,
      err_body: "",
      retry_after: nil,
      no_retry: false,
      # Whether any output was read, forwarded or not.
      output: false,
      rest: "",
      pending: :queue.new(),
      pending_bytes: 0,
      credit: initial_credit(gate, limits),
      ended: nil,
      held_done: nil,
      terminal: nil,
      paused: false,
      # Since when the next event, or [DONE], has waited for credit, or nil if none does.
      starved_ms: nil,
      # See "Collecting". What the one timer is for, :first or :stall, or nil without one;
      # and when a stall last had a collection.
      collect: nil,
      collected_ms: nil,
      stats: %{
        deliveries: 0,
        delivery_bytes: 0,
        max_delivery: 0,
        arms: 0,
        peak_retained: 0,
        events_in: 0,
        events_forwarded: 0,
        bytes_forwarded: 0,
        comments_discarded: 0,
        partial_discarded: 0,
        events_dropped_after_end: 0,
        pauses: 0,
        credit_waits: 0
      }
    }

    if s.gate, do: gated_attach(s), else: legacy_attach(s)
  end

  defp initial_credit(nil, limits), do: limits.window
  defp initial_credit(_gate, limits), do: limits.window + Limits.credit_portion()

  defp reuse(nil, _target, _limits), do: nil

  defp reuse(r, target, limits),
    do: %{holder: r[:holder], key: Holder.key(r[:tenant], target, limits)}

  defp legacy_attach(s) do
    case Handoff.attach(s.h, s.id) do
      {:ok, hmon} ->
        connect(%{s | hmon: hmon})

      _refused ->
        exit(:normal)
    end
  end

  # ── gated: attach, checks, clamps ───────────────────────────────────────

  defp gate_lane(%VerifiedTarget{} = t),
    do: %{name: t.deployment_id, host: t.host, port: t.port}

  # Grant-specific attach: a coordinator without `coordinator_grant` answers
  # {:error, :grant_required} before registering anything, so the attempt
  # ends here, before any dial, and does not acknowledge.
  #
  # Guarded owners only. Directly before the real attach, after the one
  # payload validation: a pending scoped stop, then the activation limit A
  # (equality expires). D was pinned in go/2 and is checked on its own from
  # here on; A <= D holds at the entry.
  defp gated_attach(%{stop_token: tok, until: a} = s) when tok != nil and is_integer(a) do
    if guard_stop?(s), do: exit({:shutdown, :stopped})
    if System.monotonic_time(:millisecond) >= a, do: exit({:shutdown, :expired})

    case Handoff.attach_grant(s.h, s.id, deadline: s.gate.deadline) do
      {:ok, hmon} ->
        s = %{s | hmon: hmon}

        case check(s) do
          :ok -> take(s)
          {:stop, cause} -> stop(s, {:stopped, :after_attach, cause})
        end

      {:cancel, reason} ->
        # attach_grant/3 cancels only a caller it registered: registered (and
        # maybe reserved) under this pid, so acknowledge :none.
        stop(s, {:attach, :cancel, reason})

      {:error, reason} ->
        # Refused before registering this pid (the deadline included): not
        # ours to acknowledge, since the id may belong to another process,
        # and an acknowledgement could close it and rewrite the outcome.
        report_end(s, {:attach, :error, reason}, :not_sent)
    end
  end

  defp gated_attach(_), do: exit({:shutdown, :guarded_only})

  # Non-blocking: a cancel or the coordinator's :DOWN already delivered, then
  # the clock. Consumed messages end the attempt, so nothing is lost.
  defp check(s) do
    h = s.h
    hmon = s.hmon

    receive do
      {@tag, ^h, {:cancel, reason}} -> {:stop, {:cancelled, reason}}
    after
      0 ->
        receive do
          {:DOWN, ^hmon, :process, _, _} -> {:stop, :handoff_down}
        after
          0 -> if guard_stop?(s), do: {:stop, :guard_stop}, else: clock(s)
        end
    end
  end

  defp clock(s), do: if(expired?(s), do: {:stop, :deadline}, else: :ok)

  # A guarded owner's scoped cooperative stop, consumed without waiting.
  defp guard_stop?(%{stop_token: nil}), do: false

  defp guard_stop?(%{stop_token: tok}) do
    receive do
      {@stop_tag, ^tok} -> true
    after
      0 -> false
    end
  end

  defp expired?(%{gate: nil}), do: false
  defp expired?(%{gate: %{deadline: d}}), do: System.monotonic_time(:millisecond) >= d

  @doc false
  # OTP ssl applies one timeout to the TCP connect and again to the
  # handshake: half the time left keeps both within the deadline.
  def connect_clamp(limit_ms, deadline, now_ms),
    do: min(limit_ms, div(max(deadline - now_ms, 0), 2))

  @doc false
  # A wait for upstream data (`base` ms) or for credit (`:infinity`).
  def wait_clamp(base, deadline, now_ms) do
    left = max(deadline - now_ms, 0)
    if base == :infinity, do: left, else: min(base, left)
  end

  # ── kept connections ────────────────────────────────────────────────────

  defp take(%{reuse: nil} = s), do: connect(s)

  defp take(%{reuse: r, gate: %{deadline: d}} = s) do
    wait = min(Holder.call_ms(), d - System.monotonic_time(:millisecond))

    case Holder.take(r.holder, r.key, wait) do
      {:ok, %{conn: conn} = lease} ->
        s = %{s | conn: conn, sock: Mint.HTTP.get_socket(conn), kept: true}
        # The holder armed it, for one delivery.
        s = %{s | armed: true, left: 1}
        connected(%{s | opened_ms: lease.opened_ms, uses: lease.uses})

      :none ->
        # That may have taken a while.
        case check(s) do
          :ok -> connect(s)
          {:stop, cause} -> stop(s, {:stopped, :after_attach, cause})
        end
    end
  end

  # Only after a clean exchange; true once the holder has the connection.
  defp given_back?(%{reuse: r} = s, :finished) when r != nil do
    # Passive last: `touched?/1` below then sees everything that was delivered.
    clean? =
      arrived?(s) and not s.late and s.rest == "" and
        Mint.HTTP.open?(s.conn) and
        Mint.HTTP.open_request_count(s.conn) == 0 and mint_buffer(s.conn) == 0 and
        not unsent?(s) and (not s.armed or Holder.passive?(s.sock))

    lease = %{conn: s.conn, opened_ms: s.opened_ms, uses: s.uses + 1}
    go? = fn -> check(s) == :ok end

    # `passed_on/1` before the holder can lend it: the end of this attempt must not end a port
    # that another request has by then.
    given? =
      clean? and not Holder.touched?(s.sock) and go?.() and
        BodyBudget.passed_on(s.share) == :ok and
        Holder.give(r.holder, r.key, lease, go?) == :ok

    if given?, do: BodyBudget.kept(s.share, s.sock, byte_size(s.body))
    given?
  end

  defp given_back?(_, _), do: false

  # ── connect / dispatch ──────────────────────────────────────────────────

  # Both connects set `nodelay`: without it the kernel can hold the request until
  # the upstream acknowledges the client's last handshake message, which a
  # server with nothing to send delays by about 40 ms.
  defp connect(%{gate: %{target: t, deadline: d}} = s) do
    timeout = connect_clamp(s.limits.connect_timeout_ms, d, System.monotonic_time(:millisecond))

    if timeout < 1 do
      stop(s, {:stopped, :after_attach, :deadline})
    else
      opts = [
        mode: :passive,
        protocols: [:http1],
        transport_opts:
          VerifiedTarget.connect_opts(t) ++
            [
              ciphers: ciphers(VerifiedTarget.tls_opts(t)[:versions]),
              timeout: timeout,
              nodelay: true,
              recbuf: s.limits.upstream_recbuf,
              buffer: s.limits.upstream_read_buffer,
              receiver_spawn_opts: Limits.full_sweep()
            ]
      ]

      case Mint.HTTP.connect(:https, t.host, t.port, opts) do
        {:ok, conn} ->
          opened = System.monotonic_time(:millisecond)
          s = %{s | conn: conn, sock: Mint.HTTP.get_socket(conn), opened_ms: opened}
          # Armed before the request: an answer that comes before it, or during it, is then
          # delivered also if the write fails ("Other failures").
          s |> maybe_arm() |> connected()

        {:error, %Mint.TransportError{reason: reason}} ->
          connect_failed(s, reason)

        {:error, other} ->
          connect_failed(s, other)
      end
    end
  end

  defp connect(s) do
    %{host: host, port: port} = s.lane

    trust =
      cond do
        s.lane[:cacerts] -> [cacerts: s.lane.cacerts]
        s.lane[:cacertfile] -> [cacertfile: s.lane.cacertfile]
      end

    opts = [
      mode: :passive,
      protocols: [:http1],
      transport_opts:
        trust ++
          [
            verify: :verify_peer,
            versions: [:"tlsv1.3", :"tlsv1.2"],
            timeout: s.limits.connect_timeout_ms,
            nodelay: true,
            recbuf: s.limits.upstream_recbuf,
            # Only until the handshake is done: Mint then raises it (`Limits`,
            # "Socket buffers"). It does not cap a read or a delivery.
            buffer: s.limits.upstream_read_buffer
          ]
    ]

    case Mint.HTTP.connect(:https, host, port, opts) do
      {:ok, conn} ->
        dispatch(%{s | conn: conn, sock: Mint.HTTP.get_socket(conn)})

      {:error, %Mint.TransportError{reason: reason}} ->
        connect_failed(s, reason)

      {:error, other} ->
        connect_failed(s, other)
    end
  end

  @doc """
  Makes OTP `ssl` look after every `Limits.tls_reads/0` network reads whether anyone wants
  more, instead of every 100. The attempt's own `active: n` only limits what `ssl` hands
  over, so without this a stream whose client has stopped can hold about 100 reads. It
  makes that less and is not a bound in bytes (`Limits`, "Read ahead by TLS").

  It is for the whole VM and both directions, and each connection takes it up when it
  starts: call it before the first one. `internal_active_n` is an undocumented setting
  that an OTP update may drop without an error;
  `test/route_store/stopped_client_test.exs` fails then.
  """
  @spec limit_read_ahead() :: :ok
  def limit_read_ahead, do: Application.put_env(:ssl, :internal_active_n, Limits.tls_reads())

  @doc """
  Sets the minimum binary virtual heap (`min_bin_vheap_size`) of every process that starts
  from now on, short-lived or not, to `Limits.early_sweep/0` words, instead of about 360 KiB.
  They then tend to collect earlier; it does not fix when (`Limits`, "Early collection").
  It is for the whole VM: call it once the processes with large heaps have started, and
  before the first stream.
  """
  @spec collect_early() :: :ok
  def collect_early do
    _ = :erlang.system_flag(:min_bin_vheap_size, Limits.early_sweep())
    :ok
  end

  @doc false
  # The list that Mint would build for `versions` at every connection, built by Mint
  # from the running OTP, once per VM. It depends on the loaded code and on what
  # `crypto` supports, which only the FIPS mode can change in a running VM.
  def ciphers(versions) do
    key = {__MODULE__, :ciphers, versions, :crypto.info_fips()}

    with nil <- :persistent_term.get(key, nil) do
      list = Mint.Core.Transport.SSL.get_ciphers_for_versions(versions)
      :persistent_term.put(key, list)
      list
    end
  end

  # Gated: a connection is there, new or kept.
  defp connected(s) do
    case check(s) do
      :ok -> dispatch(s)
      {:stop, cause} -> stop(s, {:stopped, :after_connect, cause})
    end
  end

  defp connect_failed(s, reason) do
    class = if reason == :econnrefused, do: :refused, else: :ambiguous

    # No request byte was written: the attempt's own claim is :none. Gated:
    # only the exact refusal is reported as one; the coordinator decides from
    # its own state whether that proves anything, and whether any other failure
    # opens the backup.
    _ =
      cond do
        s.gate == nil -> Handoff.cleaned(s.h, s.id, :none)
        class == :refused -> Handoff.refused(s.h, s.id)
        true -> Handoff.failed(s.h, s.id, :attempt_failed)
      end

    reason = if s.gate, do: public_connect_reason(reason), else: reason
    send(s.ctl, {:telelem_wire, self(), s.id, {:connect_failed, class, reason}})
    exit(:normal)
  end

  defp dispatch(%{gate: %{deadline: d}} = s) do
    # The check in connected/1 already consumed any earlier cancel/:DOWN.
    case Handoff.begin_dispatch(s.h, s.id, deadline: d) do
      :ok ->
        # Permission released: exposure is possible from here, sent or not.
        s = %{s | dispatched: true}

        case check(s) do
          :ok -> if s.kept, do: last_look(s), else: request(s)
          {:stop, cause} -> stop(s, {:stopped, :before_request, cause})
        end

      {:cancel, reason} ->
        stop(s, {:cancelled_before_dispatch, reason})

      {:error, reason} ->
        stop(s, {:dispatch_refused, reason})
    end
  end

  defp dispatch(s) do
    # The may-have-dispatched boundary, granted by the coordinator immediately
    # before the first request byte. A cancel that arrived while connecting (in
    # the mailbox or already recorded by the coordinator) forbids dispatch.
    receive do
      {@tag, h, {:cancel, reason}} when h == s.h -> stop(s, {:cancelled_before_dispatch, reason})
    after
      0 -> :ok
    end

    case Handoff.begin_dispatch(s.h, s.id) do
      :ok -> :ok
      {:cancel, reason} -> stop(s, {:cancelled_before_dispatch, reason})
      {:error, reason} -> stop(s, {:dispatch_refused, reason})
    end

    request(s)
  end

  # A kept connection, directly before the request. Asking `ssl` can block, so
  # what arrived meanwhile is checked after it; nothing after that check waits.
  # Not sent, but the permission is used: no other connection.
  defp last_look(s) do
    untouched? = Holder.untouched?(s.sock)

    case check(s) do
      :ok ->
        if untouched? and not Holder.touched?(s.sock),
          do: request(s),
          else: stop(s, {:dispatch_error, :kept_connection})

      {:stop, cause} ->
        stop(s, {:stopped, :before_request, cause})
    end
  end

  # The one request call site, reached at most once per attempt (`ref` is
  # set only here, and nothing returns to the dispatch path afterwards).
  defp request(%{ref: nil} = s) do
    headers = [
      {"content-type", "application/json"},
      {"accept", "text/event-stream"},
      {"user-agent", "telelem-wire-gateway/0 (TEL-005 test gateway)"}
    ]

    # Not sent, but the permission is used, as in last_look/1.
    bytes = byte_size(s.body)

    if BodyBudget.sending(s.share, s.sock, bytes) == :error,
      do: stop(s, {:dispatch_error, :closed})

    s = %{s | since_ms: now_ms()}

    case Mint.HTTP.request(s.conn, "POST", s.path, headers, s.body) do
      {:ok, conn, ref} ->
        s = %{s | conn: conn, ref: ref, dispatched: true}
        sending? = s.gate != nil and unsent?(s)
        by = if sending?, do: s.since_ms + s.limits.send_timeout_ms
        ask? = s.share != nil and BodyBudget.large?(bytes)
        s = queued(%{s | queued: s.gate != nil})
        if ask? or s.queued, do: Process.send_after(self(), @look, @look_ms)
        loop(%{s | send_by: by, sent: if(ask?, do: BodyBudget.sent(s.sock))})

      {:error, conn, reason} ->
        # Bytes may or may not have left: possible arrival, never fail over.
        stop(%{s | conn: conn, dispatched: true}, {:dispatch_error, err(reason)})
    end
  end

  # ── main loop ───────────────────────────────────────────────────────────

  defp loop(s) do
    # Gated: the deadline ends the attempt even while deliveries keep coming.
    if expired?(s), do: stop(s, :deadline)
    s = s |> sending() |> forward() |> maybe_end() |> maybe_arm() |> stalled()
    # Not only when nothing arrives: heartbeats do not count.
    if s.long and output_left(s) == 0, do: stop(s, {:upstream_timeout, output_limit(s)})
    sock = s.sock
    h = s.h
    hmon = s.hmon
    # nil outside a guarded owner: the clause below never matches then.
    stop_tok = s.stop_token
    ended? = s.ended != nil
    now = now_ms()
    idle_from = s.idle_from || now
    s = if s.idle_from, do: %{s | idle_from: nil}, else: s

    receive do
      {@stop_tag, t} when t === stop_tok and stop_tok != nil ->
        stop(s, :guard_stop)

      # The read side has ended, so this was asked for earlier. Neither parsed nor kept.
      {tag, ^sock, _} when ended? and tag in [:ssl, :ssl_error] ->
        loop(%{s | late: true})

      {:ssl_closed, ^sock} when ended? ->
        loop(%{s | late: true})

      {:ssl, ^sock, data} = msg ->
        st = s.stats
        n = byte_size(data)

        st = %{
          st
          | deliveries: st.deliveries + 1,
            delivery_bytes: st.delivery_bytes + n,
            max_delivery: max(st.max_delivery, n)
        }

        left = s.left - 1
        # First: the upstream's close may be next, and then nobody can tell any more.
        s = arrived(s)
        on_socket(%{s | stats: st, left: left, armed: left > 0} |> sniff_version(data), msg)

      # Follows the last of several deliveries; `left` knows that already.
      {:ssl_passive, ^sock} ->
        loop(s)

      {:ssl_closed, ^sock} = msg ->
        on_socket(%{s | armed: false}, msg)

      {:ssl_error, ^sock, _} = msg ->
        on_socket(%{s | armed: false}, msg)

      {@tag, ^h, {:cancel, reason}} ->
        stop(s, {:cancelled, reason})

      {:telelem_wire_credit, ^h, n} when is_integer(n) and n > 0 ->
        loop(%{s | credit: s.credit + n})

      {:DOWN, ^hmon, :process, _, reason} ->
        stop(s, {:handoff_down, reason})

      {:telelem_wire_probe, from, ref} ->
        send(from, {ref, snapshot(s)})
        loop(s)

      @look ->
        s = s |> arrived() |> queued()
        again? = s.queued or (s.sent != nil and not s.arrived)
        if again?, do: Process.send_after(self(), @look, @look_ms)
        # The wait for a byte goes on.
        loop(%{s | idle_from: idle_from})

      @collect ->
        # So it does here.
        loop(%{collect(s) | idle_from: idle_from})
    after
      idle_timeout(s, now, idle_from) ->
        cond do
          expired?(s) -> stop(s, :deadline)
          # The next turn decides.
          s.long -> loop(s)
          # So does it here, and the wait for a byte goes on as if it had not ended.
          s.send_by != nil and now_ms() >= s.send_by -> loop(%{s | idle_from: idle_from})
          true -> stop(s, {:upstream_timeout, s.limits.response_timeout_ms})
        end
    end
  end

  # Only time out while waiting for the upstream; waiting for credit is the
  # downstream's business (its send timeout ends it). Gated: both waits are
  # also bounded by the time left to the deadline, and to the look at the send queue.
  defp idle_timeout(%{gate: %{deadline: d}} = s, now, idle_from) do
    base = if s.long, do: output_left(s), else: idle_left(legacy_idle_timeout(s), now - idle_from)
    # :infinity, an atom, is more than any integer.
    base = if s.send_by, do: min(base, max(s.send_by - now, 0)), else: base
    wait_clamp(base, d, now)
  end

  defp idle_timeout(s, _now, _idle_from), do: legacy_idle_timeout(s)

  defp idle_left(:infinity, _waited), do: :infinity
  defp idle_left(ms, waited), do: max(ms - waited, 0)

  # Deliveries can still be due when the attempt would no longer ask for one.
  defp legacy_idle_timeout(s),
    do: if(waiting?(s), do: s.limits.response_timeout_ms, else: :infinity)

  # Whether the attempt waits for the upstream, and not only for credit.
  defp waiting?(%{armed: true, ended: nil} = s), do: retained(s) < s.limits.high_water
  defp waiting?(_), do: false

  # ── sending ─────────────────────────────────────────────────────────────

  # See "Sending the request" in the moduledoc.
  defp sending(%{send_by: nil} = s), do: s

  defp sending(%{send_by: by} = s) do
    cond do
      now_ms() < by -> s
      unsent?(s) -> stop(s, {:upstream_timeout, s.limits.send_timeout_ms})
      true -> %{s | send_by: nil}
    end
  end

  # Whether a part of the request is still queued in this VM. No process is asked.
  defp unsent?(s) do
    case :ssl.getstat(s.sock, [:send_pend]) do
      {:ok, [send_pend: n]} -> n > 0
      _ -> false
    end
  end

  # Only an empty queue is a no: a closed port cannot say what it still had.
  defp queued(%{queued: false} = s), do: s
  defp queued(s), do: %{s | queued: :ssl.getstat(s.sock, [:send_pend]) != {:ok, [send_pend: 0]}}

  # See "An answer that is too early" in the moduledoc.
  defp arrived(%{sent: nil} = s), do: s
  defp arrived(%{arrived: true} = s), do: s
  defp arrived(s), do: %{s | arrived: BodyBudget.arrived?(s.sock, s.sent)}

  # The last question, directly before a success.
  defp arrived?(%{sent: nil}), do: true
  defp arrived?(s), do: arrived(s).arrived

  # An ordinary close waits until the queue is empty, and then up to 5 s for the upstream to
  # close too (`:ssl.close/2` with 0 does the same in OTP 28). After a failure that can be
  # retried the backup may be waiting for this. After a shutdown both ways the close does not wait.
  defp close(s, failed?) do
    if unsent?(s), do: :ssl.setopts(s.sock, send_timeout: 1, send_timeout_close: true)
    if failed?, do: :ssl.shutdown(s.sock, :read_write)
    Mint.HTTP.close(s.conn)
  end

  # ── long routes ─────────────────────────────────────────────────────────

  # Milliseconds until the attempt has waited too long for output, or :infinity.
  defp output_left(%{ended: e}) when e != nil, do: :infinity
  defp output_left(%{role: :winner, stalled_ms: t}) when t != nil, do: :infinity
  defp output_left(s), do: max(s.since_ms + output_limit(s) - now_ms(), 0)

  defp output_limit(%{role: :candidate, limits: l}), do: l.first_output_ms
  defp output_limit(%{limits: l}), do: l.silence_ms

  # Time in which the attempt does not read because the client has yet to take events is no
  # silence: `since_ms` moves by it. This runs after `forward/1`, so events still pending
  # lack credit. Without any, what fills the attempt is an unfinished part of the
  # upstream's answer, which only the upstream can end: that time counts.
  defp stalled(%{long: true, role: :winner, ended: nil} = s) do
    case {waiting?(s) or :queue.is_empty(s.pending), s.stalled_ms} do
      {false, nil} ->
        %{s | stalled_ms: now_ms()}

      {true, t} when t != nil ->
        # Output can still have arrived after `t`.
        %{s | stalled_ms: nil, since_ms: s.since_ms + now_ms() - max(t, s.since_ms)}

      _ ->
        s
    end
  end

  defp stalled(s), do: s

  defp output(%{long: true} = s), do: %{s | since_ms: now_ms()}
  defp output(s), do: s

  defp on_socket(s, msg) do
    case Mint.HTTP.stream(s.conn, msg) do
      {:ok, conn, responses} ->
        s = %{s | conn: conn} |> handle(responses) |> check_bounds()
        s |> maybe_ready() |> loop()

      {:error, conn, error, responses} ->
        s = %{s | conn: conn} |> handle(responses) |> check_bounds() |> maybe_ready()
        broken(s, err(error))

      :unknown ->
        loop(s)
    end
  end

  # ── responses ───────────────────────────────────────────────────────────

  defp handle(s, responses), do: Enum.reduce(responses, s, &response/2)

  # An interim (1xx) response decides nothing: Mint reads on for the final one, whose
  # status replaces this one. A 101 is final: no HTTP response follows it.
  defguardp is_interim(code) when code in 100..199 and code != 101

  defp response({:status, ref, code}, %{ref: ref} = s), do: %{s | status: code}

  defp response({:headers, ref, _}, %{ref: ref, phase: :awaiting_status, status: code} = s)
       when is_interim(code),
       do: s

  defp response({:headers, ref, hs}, %{ref: ref, phase: :awaiting_status} = s) do
    ct = for({"content-type", v} <- hs, do: v) |> List.first()
    framing = framing(s.wire, hs)

    cond do
      not (s.status == 200 and is_binary(ct) and String.starts_with?(ct, "text/event-stream")) ->
        s = %{s | phase: :error_body, framing: framing}
        %{s | retry_after: retry_after(hs), no_retry: no_retry?(hs)}

      framing == :chunked ->
        %{s | phase: :streaming, framing: :chunked}

      true ->
        # Mint also reports {:done, ref} for a close-delimited (or
        # content-length) body; neither is the chunked terminator this slice
        # accepts as completion. Nothing of this response is forwarded.
        violation(
          %{s | phase: :unsupported_framing, framing: framing},
          {:unsupported_framing, framing}
        )
    end
  end

  defp response({:headers, ref, _trailers}, %{ref: ref} = s), do: s

  defp response({:data, ref, bin}, %{ref: ref, phase: :streaming} = s) do
    case SSE.feed(s.rest, bin, s.limits.max_event) do
      {:ok, events, rest} -> Enum.reduce(events, %{s | rest: rest}, &enqueue/2)
      {:overflow, n} -> throw_overflow(s, {:max_event, n})
    end
  end

  defp response({:data, ref, bin}, %{ref: ref} = s) do
    keep = binary_part(bin, 0, min(byte_size(bin), max(0, 4096 - byte_size(s.err_body))))
    %{s | err_body: s.err_body <> keep}
  end

  # A violation or error event already ended the read side; keep that reason. What is
  # left after a held [DONE] is judged here, once: `broken/2` clears `rest`.
  defp response({:done, ref}, %{ref: ref, ended: nil} = s) do
    if s.held_done == nil or SSE.nothing_left?(s.rest),
      do: %{s | ended: :done},
      else: violation(s, {:unparsed_after_done, byte_size(s.rest)})
  end

  defp response(_other, s), do: s

  # Every value OpenAI documents. Each says why the model stopped, not that the
  # stream is damaged; it is passed on unchanged.
  @supported_finish ["stop", "length", "tool_calls", "content_filter", "function_call"]

  defp enqueue({kind, ev, finish}, s) do
    s = %{s | stats: %{s.stats | events_in: s.stats.events_in + 1}}
    s = if kind == :semantic and not s.output, do: %{s | output: true}, else: s

    cond do
      s.ended != nil ->
        # Read side already ended (violation / error event): never forwarded.
        bump(s, :events_dropped_after_end)

      kind == :comment and (s.role == :candidate or s.held_done != nil) ->
        # Pre-election and post-[DONE] heartbeats are discardable.
        bump(s, :comments_discarded)

      s.held_done != nil ->
        violation(s, {:event_after_done, kind})

      kind == :done ->
        %{s | held_done: ev}

      kind in [:bad_sentinel, :unsupported] ->
        violation(s, {kind, byte_size(ev)})

      kind == :error_event ->
        %{push(s, kind, ev) | ended: {:error_event, error_message(ev)}}

      kind == :semantic ->
        s |> output() |> track_finish(finish) |> push(kind, ev)

      true ->
        push(s, kind, ev)
    end
  end

  defp push(s, kind, ev) do
    %{
      s
      | pending: :queue.in({kind, ev}, s.pending),
        pending_bytes: s.pending_bytes + byte_size(ev)
    }
  end

  defp bump(s, key), do: put_in(s.stats[key], s.stats[key] + 1)

  defp violation(s, what), do: %{s | ended: {:violation, what}}

  defp track_finish(s, []), do: s

  defp track_finish(s, reasons) do
    case {s.terminal, Enum.reject(reasons, &(&1 in @supported_finish))} do
      {{:bad, _}, _} -> s
      {_, []} -> %{s | terminal: {:ok, hd(reasons)}}
      {_, [bad | _]} -> %{s | terminal: {:bad, bad}}
    end
  end

  defp error_message(ev) do
    ev
    |> String.replace_prefix("data: ", "")
    |> String.trim()
    |> JSON.decode()
    |> case do
      {:ok, %{"error" => %{"message" => m}}} when is_binary(m) -> String.slice(m, 0, 200)
      _ -> :unparsed
    end
  end

  defp retained(s) do
    held = if is_binary(s.held_done), do: byte_size(s.held_done), else: 0
    mint_buffer(s.conn) + byte_size(s.rest) + s.pending_bytes + held
  end

  defp mint_buffer(%{buffer: b}) when is_binary(b), do: byte_size(b)
  defp mint_buffer(_), do: 0

  defp check_bounds(s) do
    r = retained(s)
    s = put_in(s.stats.peak_retained, max(s.stats.peak_retained, r))
    if r > s.limits.hard_cap, do: throw_overflow(s, {:hard_cap, r}), else: s
  end

  defp throw_overflow(s, what), do: stop(s, {:overflow, what})

  # ── election ────────────────────────────────────────────────────────────

  defp maybe_ready(%{role: :candidate} = s) do
    if Enum.any?(:queue.to_list(s.pending), fn {k, _} -> k == :semantic end) do
      case Handoff.ready(s.h, s.id) do
        :release ->
          %{s | role: :winner}

        {:cancel, reason} ->
          stop(s, {:lost, reason})

        {:error, reason} ->
          stop(s, {:ready_error, reason})
      end
    else
      s
    end
  end

  defp maybe_ready(s), do: s

  # ── downstream transfer (credit) ────────────────────────────────────────

  # One TLS record. A downstream write has 30 s to drain (`send_timeout`), so a
  # larger one would cut off slow clients that kept up with single events. It is
  # also the most that joining copies at a time.
  @write_limit 16_384

  @doc false
  def write_limit, do: @write_limit

  defp forward(%{role: :winner} = s) do
    if expired?(s), do: stop(s, :deadline)

    case next_write(s.pending, s.credit) do
      {bin, count, rest} ->
        # Guarded owners: a scoped stop already delivered prevents this
        # transfer (legacy: never matches, no receive). One arriving after
        # this check is seen only at the next checkpoint.
        if guard_stop?(s), do: stop(s, :guard_stop)

        case Handoff.transfer(s.h, bin) do
          :ok ->
            st = s.stats
            s = if st.events_forwarded == 0, do: collect_in(s, :first, @first_collect_ms), else: s

            s = %{
              s
              | pending: rest,
                pending_bytes: s.pending_bytes - byte_size(bin),
                credit: s.credit - byte_size(bin),
                starved_ms: nil,
                stats: %{
                  st
                  | events_forwarded: st.events_forwarded + count,
                    bytes_forwarded: st.bytes_forwarded + byte_size(bin)
                }
            }

            forward(s)

          {:error, reason} ->
            stop(s, {:transfer_refused, reason})
        end

      :no_credit ->
        starved(s)

      :empty ->
        s
    end
  end

  defp forward(s), do: s

  # The next event, or [DONE], waits for credit. Counted, and timed, from when that began.
  defp starved(%{starved_ms: nil} = s) do
    stats = %{s.stats | credit_waits: s.stats.credit_waits + 1}
    collect_stalled(%{s | starved_ms: now_ms(), stats: stats})
  end

  defp starved(s), do: s

  # ── collecting ──────────────────────────────────────────────────────────

  # See "Collecting" in the moduledoc. One timer at a time, which is never cancelled: when it
  # comes, collect/1 looks at what is true then.
  defp collect_in(%{share: share, collect: nil} = s, what, ms) when share != nil do
    Process.send_after(self(), @collect, ms)
    %{s | collect: what}
  end

  defp collect_in(s, _what, _ms), do: s

  defp collect_stalled(%{starved_ms: nil} = s), do: s
  defp collect_stalled(s), do: collect_in(s, :stall, max(stall_due(s) - now_ms(), 0))

  defp stall_due(%{starved_ms: since, collected_ms: nil}), do: since + @stall_collect_ms

  defp stall_due(%{starved_ms: since, collected_ms: last}),
    do: max(since + @stall_collect_ms, last + @stall_again_ms)

  defp collect(%{collect: :first} = s) do
    BodyBudget.collect(s.share, [s.h])
    collect_stalled(%{s | collect: nil})
  end

  defp collect(%{collect: :stall} = s) do
    s = %{s | collect: nil}
    now = now_ms()

    if s.starved_ms != nil and now >= stall_due(s) do
      BodyBudget.collect(s.share, [s.h])
      collect_stalled(%{s | collected_ms: now})
    else
      collect_stalled(s)
    end
  end

  # The bytes of the next downstream write, the number of events in it and the
  # queue without them. Only from what is queued now. It looks before it takes:
  # taking can rebuild the whole queue, and without credit that would be thrown
  # away and done again on every delivery.
  defp next_write(q, credit) do
    case :queue.peek(q) do
      {:value, {_kind, ev}} when byte_size(ev) <= credit ->
        join(:queue.drop(q), min(credit, @write_limit), [ev], byte_size(ev), 1)

      {:value, _event} ->
        :no_credit

      :empty ->
        :empty
    end
  end

  # `evs` is newest first.
  defp join(q, limit, evs, size, count) do
    case :queue.peek(q) do
      {:value, {_kind, ev}} when size + byte_size(ev) <= limit ->
        join(:queue.drop(q), limit, [ev | evs], size + byte_size(ev), count + 1)

      _ ->
        {joined(evs), count, q}
    end
  end

  defp joined([ev]), do: ev
  defp joined(evs), do: evs |> Enum.reverse() |> IO.iodata_to_binary()

  defp maybe_end(%{ended: nil} = s), do: s

  defp maybe_end(%{role: :winner} = s) do
    cond do
      # Flush complete events already received (credit permitting) first.
      not :queue.is_empty(s.pending) ->
        s

      success?(s) ->
        if arrived?(s), do: authorize_done(s), else: stop(s, {:protocol_violation, :too_early})

      # End without finish: the coordinator reports incomplete.
      true ->
        stop(s, end_reason(s))
    end
  end

  defp maybe_end(%{phase: :error_body, ended: :done} = s) do
    s = %{s | stats: Map.put(s.stats, :retry_after, s.retry_after)}
    stop(s, {:upstream_status, s.status, s.err_body})
  end

  defp maybe_end(s), do: stop(s, end_reason(s))

  # Complete HTTP evidence is in. The held [DONE] is never transferred as
  # ordinary data: it travels only inside the coordinator's terminal
  # authorization (Handoff.finish/3), which checks the pinned authority and
  # hands it downstream in the same serialized step. Refused => never sent.
  defp authorize_done(%{held_done: done, credit: credit} = s) when byte_size(done) > credit,
    do: starved(s)

  defp authorize_done(%{held_done: done, terminal: {:ok, reason}} = s) do
    # Guarded owners: a scoped stop already delivered prevents the terminal
    # finish; the held [DONE] is then dropped (legacy: never matches).
    if guard_stop?(s), do: stop(s, :guard_stop)

    case finish(s, {:upstream_done, reason}, done) do
      :ok ->
        st = s.stats

        stop(
          %{
            s
            | held_done: :released,
              credit: s.credit - byte_size(done),
              stats: %{
                st
                | events_forwarded: st.events_forwarded + 1,
                  bytes_forwarded: st.bytes_forwarded + byte_size(done)
              }
          },
          :finished
        )

      {:error, :unconfirmed} ->
        # The coordinator is gone (or was fenced by us): the marker may have
        # been handed out. Not a refusal; never retried.
        stop(%{s | held_done: :unconfirmed}, :finish_unconfirmed)

      {:error, r} ->
        stop(%{s | held_done: :refused}, {:finish_refused, r})
    end
  end

  # Timed: one absolute bound (deadline + grace) across both of finish's
  # waits. Legacy (no deadline): finish/3, unchanged.
  defp finish(%{terminal_deadline: nil} = s, terminal, done),
    do: Handoff.finish(s.h, terminal, done)

  defp finish(%{terminal_deadline: d} = s, terminal, done),
    do: Handoff.finish(s.h, terminal, done, deadline: d)

  defp success?(s),
    do:
      s.ended == :done and s.framing == :chunked and is_binary(s.held_done) and
        match?({:ok, _}, s.terminal)

  # The final response's HTTP version, read from the plaintext we hand to Mint (which
  # does not report it). It depends on the bytes only, never on how they were split:
  # like Mint, it is decided by the fixed 12-byte start of a status line, and the head
  # of an interim response ends at the first empty line, CRLF or bare LF. At most 11
  # bytes are kept between deliveries. Mint validates the lines themselves.
  defp sniff_version(%{wire: {:pending, buf}} = s, data),
    do: %{s | wire: status_line(buf <> data)}

  defp sniff_version(%{wire: {:interim, tail}} = s, data),
    do: %{s | wire: skip_head(tail <> data)}

  defp sniff_version(s, _data), do: s

  defp status_line(buf) when byte_size(buf) < 12, do: {:pending, buf}

  defp status_line(<<"HTTP/1.", _, " 1", b, c, rest::binary>>) when {b, c} != {?0, ?1},
    do: skip_head(rest)

  defp status_line(<<"HTTP/", ma, ".", mi, " ", _::binary>>)
       when ma in ?0..?9 and mi in ?0..?9,
       do: {:http, {ma - ?0, mi - ?0}}

  defp status_line(_), do: :unparsed

  # The empty line may straddle two deliveries: keep the last two bytes.
  defp skip_head(buf) do
    size = byte_size(buf)

    case :binary.match(buf, ["\n\r\n", "\n\n"]) do
      {pos, len} -> status_line(binary_part(buf, pos + len, size - pos - len))
      :nomatch -> {:interim, binary_part(buf, size, -min(size, 2))}
    end
  end

  # Supported framing in this slice: HTTP/1.1, exactly `transfer-encoding:
  # chunked`, no content-length. Everything else is named, never accepted.
  defp framing(wire, hs) do
    te =
      for({"transfer-encoding", v} <- hs, t <- String.split(v, ","), do: t)
      |> Enum.map(&(&1 |> String.trim() |> String.downcase()))
      |> Enum.reject(&(&1 == ""))

    cond do
      wire != {:http, {1, 1}} -> {:http_version, wire}
      Enum.any?(hs, &match?({"content-length", _}, &1)) -> :content_length
      te == ["chunked"] -> :chunked
      te == [] -> :close_delimited
      true -> {:transfer_encoding, te}
    end
  end

  @max_retry_after 3600

  @doc false
  # The one `Retry-After` of a response head as whole seconds, `0..3600`, else
  # nil: a repeated header, a date, a sign, any other byte, more than four digits
  # or a larger number. It is dropped, not clamped: a shorter wait is not what the
  # upstream asked for. Only the integer leaves here, never the header's bytes.
  def retry_after(headers) do
    with [v] <- for({"retry-after", v} <- headers, do: v),
         true <- v =~ ~r/\A[0-9]{1,4}\z/,
         n when n <= @max_retry_after <- String.to_integer(v) do
      n
    else
      _ -> nil
    end
  end

  @doc false
  # Whether a response head has `x-should-retry: false`. One such header is enough.
  def no_retry?(headers) do
    Enum.any?(headers, fn {name, value} ->
      name == "x-should-retry" and value |> String.trim() |> String.downcase() == "false"
    end)
  end

  defp end_reason(%{ended: :done, held_done: nil}), do: :upstream_ended_without_done
  defp end_reason(%{ended: :done, terminal: nil}), do: {:done_without_finish_reason, :no_finish}
  defp end_reason(%{ended: :done, terminal: {:bad, r}}), do: {:unsupported_finish_reason, r}
  defp end_reason(%{ended: :done, role: :candidate}), do: :no_semantic_content

  defp end_reason(%{ended: {:broken, r}} = s),
    do: {:upstream_broken, r, %{done_held: is_binary(s.held_done)}}

  defp end_reason(%{ended: {:violation, what}}), do: {:protocol_violation, what}
  defp end_reason(%{ended: {:error_event, m}}), do: {:upstream_error_event, m}

  defp broken(s, reason) do
    s = put_in(s.stats.partial_discarded, s.stats.partial_discarded + byte_size(s.rest))
    # An earlier end (complete body, violation, error event) keeps its reason.
    loop(%{s | rest: "", ended: s.ended || {:broken, reason}})
  end

  # ── arming ──────────────────────────────────────────────────────────────

  defp maybe_arm(%{armed: false, ended: nil, sock: sock} = s) when sock != nil do
    r = retained(s)

    if r < s.limits.high_water do
      n = if s.gate, do: deliveries(r, s.limits), else: 1

      case :ssl.setopts(sock, active: if(n == 1, do: :once, else: n)) do
        :ok ->
          %{s | paused: false, armed: true, left: n, stats: %{s.stats | arms: s.stats.arms + 1}}

        {:error, reason} ->
          broken(s, {:setopts, reason})
      end
    else
      if s.paused do
        s
      else
        %{s | paused: true, stats: %{s.stats | pauses: s.stats.pauses + 1}}
      end
    end
  end

  defp maybe_arm(s), do: s

  @doc false
  # How many deliveries a gated attempt that retains `r` bytes (below `high_water`)
  # asks for. If none is larger than twice `upstream_recbuf`, each of them arrives on
  # top of less than `high_water`, whether it was asked for alone or not.
  def deliveries(r, %Limits{high_water: high, upstream_recbuf: recbuf}),
    do: if(r + (@deliveries - 1) * 2 * recbuf < high, do: @deliveries, else: 1)

  # ── end ─────────────────────────────────────────────────────────────────

  defp stop(%{gate: g} = s, reason) when g != nil do
    # First: the voluntary acknowledgement follows a transport that is closed or
    # that the holder owns. After a failure the coordinator may send the request to
    # the backup from then on.
    failure = failure(reason, s)
    if s.conn && not given_back?(s, reason), do: close(s, failure != nil)
    # After the close, which the TLS process answers behind all that it delivered.
    failure = failure && failure(reason, %{s | unread: unread?(s)})

    ack =
      if failure,
        do: Handoff.failed(s.h, s.id, failure),
        else: Handoff.cleaned(s.h, s.id, claim(s))

    report_end(s, reason, ack)
  end

  defp stop(s, reason) do
    if s.conn, do: Mint.HTTP.close(s.conn)

    s =
      if s.rest != "",
        do: put_in(s.stats.partial_discarded, s.stats.partial_discarded + byte_size(s.rest)),
        else: s

    charge = if s.dispatched, do: :possible, else: :none
    ack = Handoff.cleaned(s.h, s.id, charge)

    stats =
      Map.merge(s.stats, %{claim: charge, cleaned_ack: ack, unsent_pending: s.pending_bytes})

    send(s.ctl, {:telelem_wire, self(), s.id, {:ended, reason, stats}})
    exit(:normal)
  end

  # Whether anything was delivered and not read.
  defp unread?(%{sock: sock}) do
    receive do
      {:ssl, ^sock, _data} -> true
    after
      0 -> false
    end
  end

  defp claim(s), do: if(s.dispatched, do: :possible, else: :none)

  @failures [
    :dispatch_error,
    :upstream_timeout,
    :upstream_broken,
    :upstream_error_event,
    :done_without_finish_reason,
    :protocol_violation
  ]

  @doc false
  # The class of `Handoff.failed/3` for this end of an attempt, or nil if it is none ("A
  # refusal", "Other failures"). Of the state: `output`, `status`, `phase`, `no_retry`,
  # `long`, `queued`, `wire` and `unread`.
  def failure(_reason, %{output: true}), do: nil

  # The status is known, and it is about the request. How the rest of that answer ends
  # changes nothing. A 200 is one only once its head says that it is no event stream.
  def failure(_reason, %{status: code, phase: phase})
      when is_integer(code) and not is_interim(code) and not is_failed_status(code) and
             (code != 200 or phase == :error_body),
      do: nil

  # The end only of a complete answer that was no stream.
  def failure({:upstream_status, code, _body}, s) do
    cond do
      refused?(code, s.no_retry) -> :upstream_refused
      is_failed_status(code) -> :attempt_failed
      true -> nil
    end
  end

  # OTP throws away what the kernel has received when a write fails. So with a part of the
  # request still queued, an answer can have come that nobody will ever see.
  def failure({:upstream_broken, _why, _held}, %{queued: true, status: code})
      when code == nil or is_interim(code),
      do: nil

  # Nothing was sent, and what this connection had by then is no answer to the request.
  def failure({:dispatch_error, :kept_connection}, _s), do: :attempt_failed

  # An end that the answer itself did not decide: no guess at what is left of that answer.
  def failure(reason, %{unread: true})
      when elem(reason, 0) in [:dispatch_error, :upstream_timeout, :upstream_broken],
      do: nil

  def failure(reason, %{phase: :awaiting_status, wire: wire, status: code})
      when elem(reason, 0) in [:dispatch_error, :upstream_timeout, :upstream_broken] and
             wire != {:pending, ""} and not is_failed_status(code),
      do: nil

  def failure({:upstream_timeout, _ms}, %{long: true}), do: nil

  def failure(reason, _s) when reason in [:upstream_ended_without_done, :no_semantic_content],
    do: :attempt_failed

  def failure(reason, _s) when is_tuple(reason) and elem(reason, 0) in @failures,
    do: :attempt_failed

  def failure(_reason, _s), do: nil

  @doc false
  # Whether a complete answer with this status is an explicit refusal ("A refusal").
  # `no_retry`: whether it had `x-should-retry: false`.
  def refused?(429, _no_retry), do: true
  def refused?(503, no_retry), do: not no_retry
  def refused?(_code, _no_retry), do: false

  # Gated end: exactly one sanitized {:ended, _, _} to the controller.
  defp report_end(s, reason, ack) do
    st = s.stats

    st =
      if s.rest != "",
        do: %{st | partial_discarded: st.partial_discarded + byte_size(s.rest)},
        else: st

    ack =
      case ack do
        :ok -> :ok
        :not_sent -> :not_sent
        _ -> :error
      end

    stats = Map.merge(st, %{claim: claim(s), cleaned_ack: ack, unsent_pending: s.pending_bytes})
    send(s.ctl, {:telelem_wire, self(), s.id, {:ended, public_reason(reason), stats}})
    exit(:normal)
  end

  # ── gated: the controller's fixed vocabulary ────────────────────────────

  @kinds [
    # coordinator / Handoff replies and cancel reasons
    :dispatch_deadline,
    :admission_refused,
    :ended,
    :closed,
    :cancelled,
    :unconfirmed,
    :handoff_down,
    :timeout,
    :pending,
    :duplicate,
    :deadline_required,
    :grant_required,
    :already_attached,
    :not_attached,
    :unknown_attempt,
    :linked_to_handoff,
    :not_permitted,
    :not_winner,
    :invalid_marker,
    :authority_down,
    :requester_down,
    :lost_to,
    :winner_down,
    :cleanup_timeout,
    :never_registered,
    # gated checks
    :deadline
  ]

  # An allowed atom, or the allowed atom heading a tuple; anything else is
  # :other. Nothing nested is copied.
  defp kind(k) when is_atom(k), do: if(k in @kinds, do: k, else: :other)
  defp kind(t) when is_tuple(t) and tuple_size(t) > 0, do: t |> elem(0) |> kind()
  defp kind(_), do: :other

  @connect_kinds [
    :econnrefused,
    :timeout,
    :closed,
    :econnreset,
    :econnaborted,
    :ehostunreach,
    :enetunreach,
    :eaddrnotavail,
    :eaddrinuse
  ]

  defp public_connect_reason(r) when is_atom(r), do: if(r in @connect_kinds, do: r, else: :other)
  defp public_connect_reason({:tls_alert, _}), do: :tls_alert
  defp public_connect_reason(_), do: :other

  @same [
    :finished,
    :finish_unconfirmed,
    :deadline,
    :guard_stop,
    :upstream_ended_without_done,
    :no_semantic_content
  ]

  @first [
    :handoff_down,
    :dispatch_error,
    :upstream_timeout,
    :upstream_error_event,
    :upstream_broken,
    :done_without_finish_reason,
    :unsupported_finish_reason
  ]

  @with_kind [
    :finish_refused,
    :cancelled_before_dispatch,
    :dispatch_refused,
    :cancelled,
    :lost,
    :ready_error,
    :transfer_refused
  ]

  @violations [
    :unsupported_framing,
    :event_after_done,
    :unparsed_after_done,
    :bad_sentinel,
    :unsupported,
    :too_early
  ]
  @stages [:after_attach, :after_connect, :before_request]

  @doc false
  def public_reason(r) when r in @same, do: r
  def public_reason(t) when is_tuple(t) and elem(t, 0) in @first, do: elem(t, 0)
  def public_reason({tag, r}) when tag in @with_kind, do: {tag, kind(r)}

  def public_reason({:attach, how, r}) when how in [:cancel, :error], do: {:attach, how, kind(r)}

  def public_reason({:stopped, stage, cause}) when stage in @stages,
    do: {:stopped, stage, public_cause(cause)}

  def public_reason({:upstream_status, code, _}) when is_integer(code) and code in 100..599,
    do: {:upstream_status, code}

  def public_reason({:upstream_status, _, _}), do: {:upstream_status, :other}

  def public_reason({:protocol_violation, w}) do
    k = if is_tuple(w) and tuple_size(w) > 0, do: elem(w, 0), else: w
    {:protocol_violation, if(k in @violations, do: k, else: :other)}
  end

  def public_reason({:overflow, {k, _}}) when k in [:max_event, :hard_cap], do: {:overflow, k}
  def public_reason({:overflow, _}), do: {:overflow, :other}
  def public_reason(_), do: :other

  defp public_cause({:cancelled, r}), do: {:cancelled, kind(r)}
  defp public_cause(c) when c in [:handoff_down, :deadline, :guard_stop], do: c
  defp public_cause(_), do: :other

  defp snapshot(s) do
    %{
      role: s.role,
      armed: s.armed,
      due: if(s.armed, do: s.left, else: 0),
      paused: s.paused,
      retained: if(s.conn, do: retained(s), else: 0),
      pending: s.pending_bytes,
      partial: byte_size(s.rest),
      credit: s.credit,
      in_flight: initial_credit(s.gate, s.limits) - s.credit,
      stats: s.stats
    }
  end

  defp err(%{reason: r}), do: r
  defp err(other), do: other

  defp now_ms, do: System.monotonic_time(:millisecond)
end
