defmodule Telelem.Handoff do
  @moduledoc """
  One coordinator process per downstream request that elects **at most one**
  upstream attempt as the winner and relays its stream to the requester
  (TEL-003). Explicit PID API; no registry or application env.

  ## Roles

    * **requester**: the process that owns the downstream response (for
      example a Bandit handler). It is monitored.
    * **attempts**: a fixed set of attempt ids given at start. An attempt
      process calls `attach/2`, then `begin_dispatch/2` *before* any upstream
      bytes can leave, `ready/2` once it holds semantic content, then
      `transfer/2` / `finish/3` if released, and always `cleaned/3` after its
      transport is closed, or was given away after a complete exchange
      (`Telelem.Wire.Upstream`, "Kept connections").
    * **authority**: the instance's foundational admission authority, pinned
      as a PID at start and never re-resolved (no replacement). It is
      monitored. Its successor fences the grants that it gave, so the handoff
      treats its death as fatal to the request (see below). Two explicit, mutually exclusive options:
        - `:admission_authority`: a live local `Telelem.Admission.Authority`
          (checked at start). Terminal authorization is a grant issued by
          it ("Terminal authorization"). This is the serving mode.
        - `:authority` (legacy, TEL-003/M1): any PID, **fence-only**. It is
          monitored and receives no messages. Generic test fakes use it, and
          it never becomes a terminal authority: terminal authorization is the
          coordinator's own decision in mailbox order (an authority `:DOWN`
          handled before `finish/3` refuses it, one handled after does not),
          which is not serialized against the authority's death. It cannot be
          combined with `terminal_ack: true`.
    * **observer**: an optional best-effort audit PID that receives events
      (`{:telelem_handoff, handoff_pid, event}`, or through `:on_event`).
      It is monitored. Losing it never affects the request; later events are
      only listed as `unreported`.

  ## Supported topology

  The coordinator traps exits and monitors everyone else, so it has no links
  except to its parent (`start_link/1`). The parent should be a supervisor.
  `init/1` refuses a requester, authority or observer that is linked to the
  coordinator (`{:linked, role}`), and `attach/2` refuses the parent
  (`{:error, :linked_to_handoff}`). If the parent exits anyway, `terminate/2`
  still sends the requester a truthful outcome
  (`{:failed | :incomplete, {:handoff_down, reason}}`) and cancels every
  unclosed attempt. Cleanup acknowledgements can't be collected after that,
  so no `{:closed, _}` follows.

  ## Semantics

    * **Election.** The first `ready/2` processed while the selection is open
      gets `:release`. Every other attempt is cancelled at that moment. The
      selection **never reopens**: if the winner then fails, dies, a
      downstream write fails, or the authority dies, the handoff ends
      `{:failed, _}` (nothing committed) or `{:incomplete, _}` (after commit).
      No other attempt is ever released.
    * **Commit** is the first `transfer/2` or `finish/3` that the coordinator
      accepts. The coordinator marks the handoff committed *before* it forwards
      the bytes. Whether the downstream write then succeeds has no effect on
      selection. Data goes winner → coordinator → requester, so the requester
      sees every accepted chunk before any later outcome message.
    * **Authority death** (observed `:DOWN`) while the stream is open ends it:
      `{:failed, {:authority_down, r}}` before commit,
      `{:incomplete, {:authority_down, r}}` after commit. The winner is
      cancelled; later `transfer/2`/`finish/3` get `{:error, :cancelled}`.
      No completion is synthesized. An authorized terminal or an outcome
      already reached (for example `{:done, _}`) is never changed afterwards.
    * **Terminal authorization** (`finish/3`, `:admission_authority` mode).
      The coordinator asks the pinned authority for a grant
      (`Telelem.Admission.Authority.request_terminal_grant/2`) and waits for
      it without blocking. The authority issuing the grant is the
      linearization point against the fence: the authority's messages and
      its exit reach the coordinator in order, so either the grant arrives
      before the authority's `:DOWN` (authorized; a later death, a slow
      `:on_event` callback or the local write that follows change nothing)
      or the `:DOWN` arrives with no grant (refused: death won). Only on the
      grant does the coordinator commit, record **upstream completion** and
      hand the `marker` (the bytes that declare success to the client, e.g.
      `data: [DONE]`) to the requester, all in that one step, and only then
      answer the winner. Refused, the marker is handed to no one. Every
      other outcome reached while the grant is pending (requester
      cancel/death, winner death, deadline) also refuses it, and a grant
      arriving later is ignored. In this mode, and with `terminal_ack: true`,
      the marker must be a non-empty binary.
    * **Terminal deadline.** `:terminal_deadline` is one absolute instant of
      `System.monotonic_time(:millisecond)`, shared by the coordinator, the
      winner (`finish/4` takes it as `deadline:` before its first wait;
      legacy `finish/3` learns it from the coordinator) and the requester
      (`{:terminal, marker, deadline}`). The coordinator enforces it with one
      timer of its own, independent of the requester: a `finish/3` at or
      after it, or a grant still pending at it, is refused; a write result
      still pending at it ends `{:incomplete, {:terminal_unconfirmed,
      :deadline}}` with `downstream: :unconfirmed`. It does not end an open
      stream that has not finished yet (no finish can succeed after it).
    * **No late side effect after a caller gives up.** `finish/4` and
      `terminal_written/2` never return a local timeout while the coordinator
      can still act on the call: when their bound expires (`finish/4` with
      `deadline:`: one absolute `deadline + grace` across its initial reply
      and the decision; legacy `finish/3`: the call timeout for the reply,
      then the reported deadline plus a grace; otherwise the call timeout)
      they kill the coordinator, wait for its `:DOWN` and only then return.
      A decision
      already sent before the kill is returned; otherwise the result is
      `{:error, :unconfirmed}` (the marker may or may not have been handed
      out). Coordinator loss is never a refusal: no retry, replay or refund.
    * **Upstream completion is not downstream success**:
        - `terminal_ack: true` (requires `:admission_authority` and a
          deadline): the requester gets `{:terminal, marker, deadline}` and
          **no outcome yet**. Only `terminal_written(h, :ok)` (the local
          downstream write returned success) processed before the deadline
          gives `{:done, terminal}`. `terminal_written(h, {:error, r})` gives
          `{:incomplete, {:downstream_write, r}}`; requester cancel/death,
          coordinator exit or the deadline before the ack give
          `{:incomplete, _}`. Authority death after authorization changes
          nothing (the terminal was granted before it); it is only reported
          (`authority: :lost`). The winner's cleanup after authorization does
          not end the stream. See "Requester terminal protocol".
        - default (M1 compatibility): `{:data, marker}` (if any) and
          `{:done, terminal}` are sent back to back in the authorizing step.
          `{:done, _}` then means "upstream complete, marker handed to the
          requester", not "written".
    * **Legacy terminal** (`:authority` fence-only, or no authority): the
      same step runs synchronously when the coordinator handles `finish/3`;
      only an authority `:DOWN` handled earlier refuses it.
    * **Cleanup.** Each expected attempt is closed exactly once, by whichever
      happens first: an explicit `cleaned/3` acknowledgement, the attempt's
      `:DOWN`, a forced kill after `:cleanup_timeout` from its cancel or
      finish, or `:never_registered` (it never attached; later attaches are
      refused so it must not dispatch). Stale timers and duplicate
      acknowledgements are ignored (`{:error, :duplicate}`).

  ## Coordinator grant (opt-in: `coordinator_grant: {:one_primary, units}`)

  Off by default; without it nothing below applies and every shape above is
  unchanged. It requires `:admission_authority` (the pinned local
  authority), `:terminal_deadline` and `attempts: [:primary]` exactly (one
  attempt, the primary, no successor; any other id or list is refused; see
  "Refusal backup" for the one two-attempt mode). `units` is a trusted
  positive integer. The coordinator then
  owns the admission calls for that attempt, through
  `Telelem.Admission.Authority.send_reserve/4` / `send_authorize/2` to the
  pinned pid (never re-resolved), so it never blocks on the authority:

    1. `attach(h, id, deadline: d)` registers the caller, then reserves
       `units` with **exactly that pid** as owner (the authority monitors it).
       The reply is deferred: `{:ok, mref}` only on `{:ok, grant}`. The
       attempt connects only after that. An attempt that must not run
       without this reservation calls `attach_grant(h, id, deadline: d)`
       instead: the same step here, but `{:error, :grant_required}` (no
       change at all) from a coordinator without `coordinator_grant`, and
       `{:error, _}` instead of `{:cancel, _}` for any refusal before the
       caller is registered. An attach handled at or after the deadline
       registers nothing and ends the request `{:failed, :dispatch_deadline}`
       in that step.
    2. After connect, `begin_dispatch(h, id, deadline: d)` sends one authorize
       for that grant. Its deferred reply `:ok` is the only send permission,
       given at most once and only for a fresh `{:ok, same_grant}` reply to
       that request. Anything else ends the request
       (`{:failed, :admission_refused}`): no retry, refund, settle or
       successor attempt. After that reply the requester gets
       `{:permitted, id}`.
    3. `ready/2` (and so `transfer/2`/`finish/3`) before that permission is
       refused with `{:error, :not_permitted}` and changes nothing; it does not
       imply the dispatch boundary in this mode.

  At most one request is outstanding and at most one reply is owed. Replies
  and the request monitor's `:DOWN` are matched with
  `:gen_server.check_response/2`; a request is abandoned with
  `:gen_server.receive_response(id, 0)`. Abandoning discards the reply only:
  the authority may still apply it, so the ledger (owner monitor, TTL) is what
  releases or encumbers the grant. Any outcome reached while a request is
  outstanding (requester cancel/death, attempt death, authority `:DOWN` seen
  by either monitor, the deadline) abandons it and answers the owed call with
  `{:cancel, reason}`. At the deadline, a request with no permission
  released yet (reserving, reserved/connecting or authorizing) ends
  `{:failed, :dispatch_deadline}`.

  Release order: the clock is checked (`now < deadline`) immediately before
  the permission reply and before the terminal marker; nothing, in
  particular no observer callback, runs between the check and the release.
  The attempt's own last check before sending is its own (see the test
  fake). Both deferred waits are bounded by `deadline + grace`; on expiry
  the caller kills the coordinator and waits for its `:DOWN`, so no
  permission can follow the caller's timeout.

  Status, report and trace carry only the phase (`:idle`, `:reserving`,
  `:reserved`, `:authorizing`, `:authorized`, `:refused`, `:abandoned`),
  never the grant token, op id or a raw authority reply.

  ## Refusal report (`refused/2`) and refusal backup

  `refused/2` is how a registered attempt says that its connect was refused.
  It closes the attempt exactly as `cleaned(h, id, :none)` does. The
  coordinator accepts it as a **proved pre-send refusal** only if its own
  state agrees, in the same step: this attempt holds the current grant, that
  grant is `:reserved` (no authorize was ever requested for it, so no send
  permission exists or can follow), nothing was elected, and no cancel or
  outcome came first. Then, and only then, it records `connect_refused`
  ("Receipts"). In every other case the call is only the cleanup.

  Refusal backup is opt-in: `coordinator_grant: {:refusal_backup, units}`
  with `attempts: [:primary, :backup]` exactly. All of "Coordinator grant"
  applies to one current attempt at a time, first `:primary`:

    * Until the backup is opened, attaching `:backup` is
      `{:error, :not_permitted}` and changes nothing.
    * An accepted refusal of the primary before the deadline opens the
      backup, once. In that one step the coordinator asks the pinned
      authority to cancel the primary's never-authorized grant, makes
      `:backup` the current attempt and sends the requester
      `{:fallback, :backup}`. The backup's reservation is a later request
      from the same process, so the authority handles the cancel first and
      one slot is enough for both. Another request may take that slot in
      between: the backup's reservation is then refused and the request ends.
    * Any other end of the current attempt before an election (`cleaned/3`,
      `failed/3` without a retry, its `:DOWN`, a refused reservation or
      authorize, the deadline, authority loss, a cancel) ends the request. No
      backup is opened: a timeout, a TLS failure or a lost process is not a
      refusal. A refused backup ends it
      too; there is no third attempt.
    * The deadline is shared and never extended. A backup nobody attaches is
      ended by it (`:dispatch_deadline`). A `:register_timeout` that fires
      earlier closes the unopened or unattached backup: no fallback after it.

  The coordinator trusts the attempt for one fact only: that the failure was
  a refusal and not another connect failure. That nothing was sent does not
  rest on that claim, as long as attempts send only after `begin_dispatch/3`.

  ## Retry after another failure (opt-in: `retry_on: classes`)

  Off by default. `Telelem.Serve.Primary` sets it to `[:upstream_refused]` for a plan
  with a backup, and to both classes if the route's revision has `retry_failures`.
  `Telelem.Wire.Upstream` calls `failed/3` with either class on every route. It needs
  `{:refusal_backup, _}`. The primary may have sent its request by then, so **the
  upstreams can get the request twice**, once each.

  `failed/3` closes the attempt as `cleaned/3` does. In the same step it opens the
  backup as an accepted refusal does (`{:fallback, :backup}`), but only if all of
  this holds:

    1. The caller is the registered attempt, which had not closed.
    2. Nothing was elected, and there is no outcome, so no cancel.
    3. The backup was never opened, nor closed by `:register_timeout`. So the
       reporting attempt is the primary, and opening it uses it up. An election
       and an outcome close an unopened backup, so one check covers 2 and 3.
    4. The deadline has not passed, checked after the close and its observer
       callback.
    5. The class is in `:retry_on`, and fits what the coordinator permitted:
       `:upstream_refused` needs the primary's send permission, and
       `:attempt_failed` a reserved or permitted grant.

  Otherwise the call is only the cleanup, and the request ends as it does without a
  retry. So a request has at most two send permissions, one per attempt. Every
  other rule of "Refusal backup" holds, but for this:

    * The cancel of a permitted primary frees its slot only. Its units stay
      encumbered, so such a request costs two.
    * Its charge stays `:possible`, and so does the request's exposure, whatever
      becomes of the backup.

  ## Receipts (opt-in: `receipts: [store:, producer:, store_mode:, meta:]`)

  Off by default; without it nothing is published and every shape above is
  unchanged. It requires `coordinator_grant` and `terminal_ack: true`.

    * `store`: the local pid of the `Telelem.Receipts.Store` the trusted
      setup chose for this request (from its start or supervisor), pinned
      independently of `producer`. The expected store is never derived from
      the handle.
    * `producer`: the handle resolved beforehand with
      `Telelem.Receipts.Store.producer/1`. The coordinator never calls,
      monitors or waits on the store. As the last step of `init/1`, right
      before it opens its writer, it checks once with
      `Telelem.Receipts.Producer.binding/2` (ETS reads only) that the handle
      is exactly the canonical handle in the pinned store's binding
      descriptor, and that the store's **actual** mode equals `meta.mode` and
      its actual limits are within the §2 ceilings
      (`Telelem.Receipts.Producer.within_ceilings?/1`). Any other handle (another
      store's, even of the same mode; an altered copy; one whose store has
      exited) is `{:bad_option, :receipts}`. If the store exits after this
      check, the coordinator keeps the same writer, its later records drop as
      `:store_down`, and the request is unaffected; it never rebinds to
      another store. The pin is trusted: the check does not identify the code
      of the pinned process.
    * `store_mode`: the trusted configuration's statement of the store's
      mode; it must equal `meta.mode` (and so the store's actual mode).
    * `meta`: exactly `receipt_meta/1` of the trusted `Prepared` value
      (`tenant_id`, gateway `request_id`, `route_rev`, `deployment_id` of the
      primary, `mode`), plus `backup_deployment_id` exactly when
      `coordinator_grant` is `{:refusal_backup, _}` (required there, refused
      otherwise).

  The coordinator opens exactly one `Telelem.Receipts.Writer` (it is the only
  owner) at the end of `init/1` and keeps the advanced writer after every
  publication result, so a failed publication leaves a sequence gap that
  later records declare. Publication is one synchronous ETS insert that never
  waits on the store; its result never changes the request. Events, in
  sequence order (attempt `1` with the primary's deployment, or `2` with the
  backup's, for `dispatch`, `connect_refused`, `upstream_refused`,
  `attempt_failed` and `commit`; attempt `0`, deployment `none` for the others):

    1. `ingress` (exposure `none`) at start.
    2. `connect_refused` (`none`) at an accepted `refused/2`, at most once per
       attempt and never with that attempt's `dispatch`; recorded before the
       requester learns of the fallback or the outcome.
    3. `dispatch` (`possible`) immediately after an attempt's one permission
       reply, before any trace or observer work; the deadline check stays right
       before the reply. With a retry, one of `upstream_refused` (`possible`) and
       `attempt_failed` (`possible`, or `none` if the primary had no permission)
       comes after the primary's: recorded only when `failed/3` opens the backup,
       before the requester learns of it. So the backup's `dispatch` always
       follows exactly one `connect_refused`, `upstream_refused` or
       `attempt_failed`, of attempt `1`.
    4. `commit` (`possible`) once, when the stream commits: before the first
       chunk is forwarded, or, for a finish-first commit, after the marker and
       the winner's decision were sent.
    5. `authority_down` only while no outcome is reached, including an
       authorized terminal that still awaits its write acknowledgement.
    6. `terminal` once, immediately before the outcome is sent to the
       requester, with that outcome's kind. `done` therefore means only a
       local marker-write acknowledgement processed before the deadline.

  Exposure of `authority_down` and `terminal` is `possible` exactly when a
  dispatch permission was released, else `none`; it is not taken from the
  ledger or from what was published. `connect_refused` is never inferred from
  a cleanup, an exit or a missing dispatch, and usage stays unknown
  (`Telelem.Receipts.Receipt`). An exception raised
  while publishing disables this request's evidence for good (no later
  record, in particular no terminal), so its receipt can never read
  complete. `terminate/2` publishes nothing. Status and report carry only
  `receipts: :recording | :disabled`; the trace carries `{:receipt, kind,
  :ok | :dropped | :rejected | :fault}`.

  Known gap: a coordinator killed between a release (the permission reply,
  or the marker) and the record that follows it leaves that record missing
  and no terminal: the receipt is incomplete, never false-complete.

  ## Activation (opt-in: `activation_limit: s`)

  Off by default; without it nothing below applies and every shape above is
  unchanged. `s` is an absolute `System.monotonic_time(:millisecond)`
  instant with `now < s <= terminal_deadline` at `init/1`, and it requires
  `coordinator_grant`, `terminal_ack: true` and `receipts`; anything else is
  `{:bad_option, :activation_limit}` (a malformed `register_timeout` is
  `{:bad_option, :register_timeout}`). The coordinator then starts
  **inactive**:

    * `init/1` checks the store binding exactly as above but opens no
      writer and publishes nothing (no `ingress`). It arms none of the
      request's timers (registration, terminal deadline, cleanup), sends no
      message, emits no event or trace, and registers or reserves nothing.
      It monitors the requester, the authority and the observer, and arms
      one private **lifecycle expiry**: an absolute timer at `s` carrying
      its own token (distinct from the request timers' token).
    * Expiry: the expiry message with exactly that token, handled while
      inactive, stops the coordinator `:normal`, silently (as below), with
      the requester, authority and parent still alive. Activation cancels
      the timer; an expiry message handled after activation (already
      queued, or any copy) is ignored and never ends the request. A delayed
      expiry changes nothing either: activation itself refuses at
      `now >= s`.
    * Every call is answered `{:error, :inactive}` and changes nothing,
      except `status/1` (the usual map plus `activation: :inactive`) and
      `{:activate, s}` from the exact requester pid. Every other message is
      ignored, except the exact expiry, the requester's or the authority's
      `:DOWN` (the coordinator then stops `:normal`) and the observer's `:DOWN`
      (recorded as `:lost`, silently). Every cast (the API sends none) is
      ignored the same way: no change, no crash, nothing sent; once active,
      or without the option, a cast is unchanged (`GenServer`'s default
      raises). `terminate/2` while inactive sends,
      emits and publishes nothing, whatever the reason (a parent exit
      included). The requester learns of these stops only from its monitor.
    * Activation is one step in the coordinator, from the requester only and
      with exactly its `s` (else `{:error, :not_requester}` /
      `{:error, :activation_limit_mismatch}`, no change): re-check the
      pinned store's binding, prepare the writer without publishing, then
      check the clock. Only if `now < s` does it become active, publish
      `ingress` (once, sequence one), cancel the expiry, arm the
      registration timer (`register_timeout` from now) and the
      terminal-deadline timer, and reply `:ok`. From then on it behaves exactly as without the option
      (status adds `activation: :active`). A failed binding replies
      `{:error, :receipts_unbound}`, a late check replies
      `{:error, :activation_expired}`; both publish nothing and stop the
      coordinator `:normal`.
    * The decision does not depend on the reply being delivered: an
      activation whose reply is late or lost (the caller timed out, gave up
      or died) stays active and continues as any active request; nothing is
      rolled back. A repeated activation of an active coordinator is
      `{:error, :duplicate}` (the requester) or `{:error, :not_requester}`.
      A coordinator without the option answers `{:error, :no_activation}`.

  `activate/2` is the requester's wait. It takes the coordinator's exact
  local pid only (no name or registry is resolved, so no callback runs
  before the bounded wait). It is bounded by the absolute `s`
  (`:gen_server.receive_response/2` with `{:abs, s}`, then a clock check
  after the reply: a reply observed at `now >= s` is not used), never kills
  the coordinator, never waits for a `:DOWN` and never retries. Before
  submission it returns `{:error, :activation_expired}` (`now >= s`) or
  `{:error, :handoff_down}` (the pid not alive); neither sent anything.
  After submission, anything but a reply checked before `s` (a timeout, the
  coordinator's exit for any reason, `:noproc` included, or a reply
  observed at or after `s`) is `{:error, :unconfirmed}`: ingress may or may
  not have been published, and the caller must not treat it as "not
  activated". The bound is a clock check, not real-time scheduling.

  Known limits: an activation check that passes just before `s` with a reply
  the caller observes at or after `s` is reported as `:unconfirmed` while
  the coordinator is active. A coordinator that exits between the caller's
  liveness check and the send was not submitted to, but is reported
  `:unconfirmed` (conservative).

  ## Charges: a local, conservative hint

  The handoff never refunds anything. The **admission authority's ledger is
  the source of truth for spend**: a grant it recorded as dispatched stays
  encumbered (`:dispatched`/`:unresolved`) whatever the handoff reports. The
  handoff's per-attempt `charge` is only an upper-bound hint for the requester
  and observer:

    * `:possible` if the attempt crossed the **may-have-dispatched boundary**
      (`begin_dispatch/2` returned `:ok`), reached `ready/2`, claimed
      `:possible`, exited without acknowledging, or was force-killed.
    * `:none` only if the coordinator never granted that boundary and the
      attempt acknowledged `:none`, or it never registered. The protocol makes
      this a proof of no dispatch: a cooperating attempt sends nothing upstream
      without `begin_dispatch/2 == :ok`.

  ## Messages to the requester (`{:telelem_handoff, handoff_pid, msg}`)

      {:fallback, :backup}                   # refusal backup only (or a retry): start :backup, once
      {:permitted, attempt_id}               # coordinator grant only: this attempt's send permission is out
      {:elected, attempt_id}                 # informational; write nothing yet
      {:data, chunk}                         # committed semantic bytes, in order
      {:terminal, marker, deadline}          # terminal_ack only: see below
      {:done, terminal} | {:incomplete, reason} | {:failed, reason}   # exactly one
      {:closed, report}                      # after every attempt is closed

  With a coordinator grant, `{:permitted, _}` comes before every outcome of a
  request whose permission was released, because both come from this process. For the
  same reason the primary's comes before `{:fallback, :backup}`. So an
  outcome without one proves that nothing was sent, as long as attempts send only
  after `begin_dispatch/3`. Two endings prove nothing, because the coordinator may
  have stopped between the permission and the message: a `:DOWN` without an outcome,
  and the outcome `{:handoff_down, _}`.

  The report's `terminal` is `nil` or `%{upstream: :complete, downstream:
  :unconfirmed | :written | {:error, r} | :not_tracked}`. `authorization` is
  `:admission` | `:fence_only` | `:none` (the configured mode).

  The requester must not write anything downstream (including status and
  headers) before the first `{:data, _}`, `{:terminal, _, _}` or `{:done, _}`.

  ## Requester terminal protocol (`terminal_ack: true`)

    1. On `{:terminal, marker, deadline}`: if
       `System.monotonic_time(:millisecond) >= deadline`, do not start the
       write; call `terminal_written(h, {:error, :deadline})` and end the
       response without the transport terminator.
    2. Otherwise write exactly `marker`, once, and call `terminal_written/2`
       with the local result.
    3. Decide the transport ending only from the outcome message that follows
       (`{:done, _}`: complete the response; anything else, or the
       coordinator's `:DOWN`: end without the terminator). The return value of
       `terminal_written/2` is not the outcome; `{:error, :unconfirmed}` means
       the coordinator is gone.

  Limits, stated rather than solved: a locally acknowledged write means the
  bytes were accepted by the local socket stack, not that the client SDK
  received or parsed them. A write already in progress cannot be revoked:
  if it completes after the deadline, the client may see the marker (and the
  SDK may report success) while the outcome is `{:incomplete,
  {:terminal_unconfirmed, :deadline}}`. The reverse cannot happen: `{:done,
  _}` always follows a local write success reported before the deadline.

  ## Messages to attempts

      {:telelem_handoff, handoff_pid, {:cancel, reason}}

  An attempt should also monitor the coordinator; `attach/2` returns that
  monitor ref.

  ## Observer events

      {:elected, id} | {:committed, id} | {:upstream_complete, id} | {:outcome, outcome}
      {:attempt_closed, id, %{cleanup: cleanup, charge: :none | :possible}}
      {:closed, report}
      {:terminated, reason, unclosed_ids}    # coordinator stopped abnormally

  Events are at-most-once and carry no authority. `{:upstream_complete, _}`
  (`terminal_ack: true` only) is not a success: `{:outcome, {:done, _}}` is
  emitted only after the requester's confirmed write.

  ## Diagnostics (`format_status/1`)

  OTP's `format_status/1` projection covers exactly the status map OTP
  hands it: `:sys.get_status/1`'s formatted `"State"` and `"Logged events"`,
  and the `state`, `last_message`, `reason` (without its stacktrace) and
  `log` fields of the `{gen_server, terminate}` error report. It is a total
  allowlist that keeps the map's keys: `state` becomes fixed categories
  (phase, outcome kind, terminal/downstream kind, authority, authorization,
  observer, grant phase, receipts state and, only with `activation_limit`,
  `activation: :inactive | :active`), booleans and counts (attempts by
  flag, unreported events); `message` only its kind (`{:call, :finish}`,
  `:down`, `:exit`, ...); `reason` a fixed atom, `{tag, :redacted}` or
  `:exception`/`:other`; each `log` entry only its sys tag. No id, pid,
  reason, marker, chunk, terminal, deadline or receipt metadata is copied.
  `status/1` and the closing report are unchanged.

  Not covered (outside this callback): `:sys.get_state/1`; the raw `Debug`
  (including the sys log with raw messages and states) and process
  dictionary in `:sys.get_status/1`'s outer list; the error report's
  stacktrace and `client_info`; proc_lib crash reports, supervisor reports
  and the exit reason seen by links and monitors, all raw.

  ## Limits

  Transfer is synchronous to the coordinator and passive (unbounded) to the
  requester. Buffer caps, overflow handling and credit-driven readers belong to
  TEL-005. The coordinator decides policy order only: it says nothing about
  socket/TLS ownership or about delivery over a real wire.
  """

  use GenServer, restart: :temporary

  @tag :telelem_handoff
  @trace_tag :telelem_handoff_trace
  @call_timeout 5_000
  # The classes of failed/3. Each is also the receipt event it records.
  @retry_classes [:upstream_refused, :attempt_failed]
  # How long past the shared deadline finish/3 waits for the decision before
  # fencing the coordinator (scheduling slack, not policy).
  @decision_grace 1_000
  # The longest wait `receive ... after` / `GenServer.call/3` accept is
  # 2^32 - 1 ms. A caller's bound is `deadline + grace`, so a deadline is
  # usable only while at most this far ahead of now; every later wait for it
  # is shorter.
  @max_deadline_ahead 4_294_967_295 - @decision_grace

  @doc false
  # The shared safe bound (ms): a deadline more than this far ahead of
  # `System.monotonic_time(:millisecond)` is refused. Past deadlines are not.
  def max_deadline_ahead_ms, do: @max_deadline_ahead

  @doc false
  def deadline_in_range?(d, now \\ System.monotonic_time(:millisecond)) when is_integer(d),
    do: d - now <= @max_deadline_ahead

  @type attempt_id :: term()
  @type charge :: :none | :possible
  @type cleanup ::
          :ack | {:down, term()} | {:killed, :cleanup_timeout} | :never_registered
  @type outcome :: {:done, term()} | {:incomplete, term()} | {:failed, term()}

  # ── Owner / requester API ────────────────────────────────────────────────

  @doc """
  Starts a coordinator.

  Options:

    * `:requester` (required). Downstream owner PID.
    * `:attempts` (required). Non-empty list of unique attempt ids.
    * `:admission_authority`. The pinned, live, local
      `Telelem.Admission.Authority` PID that grants terminal authorization
      (serving mode). Requires `:terminal_deadline`.
    * `:authority`. Legacy fence-only PID (any process, only monitored), or
      `nil`. Mutually exclusive with `:admission_authority`.
    * `:terminal_deadline`. Absolute `System.monotonic_time(:millisecond)`
      bound for terminal authorization and its confirmed write, or `nil`.
      Required with `:admission_authority` or `terminal_ack: true`.
    * `:observer`. Best-effort audit PID that receives events, or `nil`.
    * `:on_event`. A 1-arity function called in the coordinator for each event,
      instead of sending to `:observer`. Keep it non-blocking.
    * `:trace`. A PID that receives `{:telelem_handoff_trace, pid, event}` for
      each internal transition, including when a `:DOWN` is noticed. Use it
      for tests and evidence.
    * `:cleanup_timeout`. Default 5000 ms. The time from a cancel or finish
      until the coordinator force-kills an attempt that has not closed.
    * `:terminal_ack`. Default `false`. When `true` the requester must
      confirm the terminal write with `terminal_written/2` before `{:done, _}`.
      Requires `:admission_authority`.
    * `:register_timeout`. Default 5000 ms. While the selection is open,
      attempts that have not attached by then are closed as
      `:never_registered`.
    * `:coordinator_grant`. Default `nil`. `{:one_primary, units}` opts in to
      "Coordinator grant". Requires `:admission_authority`,
      `:terminal_deadline` and `attempts: [:primary]` exactly.
      `{:refusal_backup, units}` opts in to "Refusal backup" as well and
      requires `attempts: [:primary, :backup]` exactly. A
      `:terminal_deadline` more than `2^32 - 1 - 1000` ms (4_294_966_295)
      ahead of now stops with `{:bad_option, :terminal_deadline}` before
      any timer is armed; a past one is accepted.
    * `:retry_on`. Default `[]`. The classes of `failed/3` that open the backup
      ("Retry after another failure"): any of `:upstream_refused` and
      `:attempt_failed`. Requires `{:refusal_backup, _}` unless empty.
    * `:receipts`. Default `nil`. `[store:, producer:, store_mode:, meta:]` opts in
      to "Receipts". Requires `:coordinator_grant` and `terminal_ack: true`.
    * `:activation_limit`. Default `nil`. An absolute instant `s` with
      `now < s <= :terminal_deadline` opts in to "Activation" (the
      coordinator starts inactive and, unless activated before `s`, stops
      silently at `s`). Requires `:coordinator_grant`,
      `terminal_ack: true` and `:receipts`. `:register_timeout` then counts
      from the activation and must be an integer in `0..4_294_967_295`.
  """
  def start_link(opts), do: GenServer.start_link(__MODULE__, opts)

  @doc "Like `start_link/1` but unlinked."
  def start(opts), do: GenServer.start(__MODULE__, opts)

  @doc "Requester-initiated end, such as a downstream disconnect or write failure."
  def cancel(h, reason), do: call(h, {:cancel, reason})

  @doc """
  Requester only: submits the same request as `cancel/2` to the pid `h`
  **without waiting**. It is sent once with `:gen_server.send_request/2` and
  abandoned at once with `:gen_server.receive_response(req, 0)`, which
  removes its monitor and deactivates its reply alias, so a later reply is
  discarded by the runtime (a reply or `:DOWN` already delivered is consumed
  and discarded too). Nothing else in the caller's mailbox is touched.

  Returns `:submitted`: the request was sent, nothing more. It says nothing
  about whether `h` was alive, handled it or what it decided; any outcome
  reaches the requester as the usual `{:telelem_handoff, h, msg}` messages.
  Never retries, kills or waits.
  """
  def submit_cancel(h, reason) when is_pid(h), do: submit(h, {:cancel, reason})

  @doc """
  The process launched as `id` is gone. Submits `cleaned(h, id, :none)` **without
  waiting**, exactly as `submit_cancel/2` submits its request.

  It closes `id` only if nothing ever attached as `id`: nobody else would report that end,
  and the request would wait for its deadline. For an attempt that did attach, the
  coordinator's own monitor decides, and this changes nothing (`{:error, :not_owner}` or
  `{:error, :duplicate}`, discarded).
  """
  def submit_unattached(h, id) when is_pid(h), do: submit(h, {:cleaned, id, :none})

  defp submit(h, msg) do
    req = :gen_server.send_request(h, msg)
    _ = :gen_server.receive_response(req, 0)
    :submitted
  end

  @doc "Snapshot of the coordinator state for tests and diagnostics."
  def status(h), do: call(h, :status)

  @doc """
  Requester only, `activation_limit` only: activates an inactive coordinator
  (see "Activation"). `h` must be the coordinator's exact local pid: a name
  (atom, `{:global, _}`, `{:via, _, _}`, `{name, node}`), a remote pid or any
  other term raises `ArgumentError` before anything is resolved or sent.
  `limit` is exactly the coordinator's `:activation_limit`; a non-integer,
  or one more than 4_294_966_295 ms ahead of now, raises `ArgumentError`
  before any message is sent.

  Results:

    * `:ok`: active; `ingress` was published (or its publication failed and
      is recorded as a loss, as for any record).
    * `{:error, :activation_expired}`: `now >= limit`, either here before
      sending (nothing was sent) or at the coordinator's check (it stopped).
      Not active, nothing published.
    * `{:error, :handoff_down}`: before sending, the pid `h` was not alive;
      nothing was submitted.
    * `{:error, :unconfirmed}`: submitted, and no reply was received and
      checked before `limit`: a timeout, the coordinator's exit for any
      reason (`:noproc` included), or a reply observed at or after `limit`.
      It may be active with `ingress` published. Never retry or treat it as
      "not activated".
    * Other `{:error, _}` replies (`:not_requester`,
      `:activation_limit_mismatch`, `:duplicate`, `:no_activation`,
      `:receipts_unbound`), received before `limit`, are the coordinator's
      decision; only `:duplicate` means it is (still) active.

  The request is sent with `:gen_server.send_request/2` and awaited with
  `:gen_server.receive_response/2` and the absolute timeout `{:abs, limit}`;
  a reply is returned only if a clock read after receiving it is still
  `< limit`. On a timeout the request is abandoned (OTP deactivates its
  reply alias, so a late reply is discarded). The coordinator is not killed
  and no `:DOWN` is awaited. This is a monotonic-clock check, not a
  real-time guarantee: the caller may be scheduled after `limit`, and is
  then told `:unconfirmed`, never a decision.
  """
  def activate(h, limit) when is_pid(h) and node(h) == node() and is_integer(limit) do
    in_range!(limit, "activate/2")

    cond do
      # Known non-submission only: nothing has been sent in either branch.
      # A dead local pid stays dead, so `false` proves non-submission; a
      # coordinator dying after this check is reported :unconfirmed
      # (conservative). No name is resolved: nothing runs before the wait.
      System.monotonic_time(:millisecond) >= limit -> {:error, :activation_expired}
      not Process.alive?(h) -> {:error, :handoff_down}
      true -> await_activation(:gen_server.send_request(h, {:activate, limit}), limit)
    end
  end

  def activate(_h, limit) when is_integer(limit),
    do: raise(ArgumentError, "activate/2 handoff must be a local pid")

  def activate(_h, other),
    do: raise(ArgumentError, "activate/2 limit must be an integer, got: #{inspect(other)}")

  # After submission. The bound is the absolute `limit`, handed to OTP as
  # `{:abs, limit}` so the remaining time is computed at the wait, after the
  # request was sent. A reply counts only if a clock read after receiving it
  # is still `< limit` (equality is expired). Everything else, `:noproc`
  # included, is unconfirmed. On a timeout `receive_response/2` deactivates
  # the reply alias (so a later reply is discarded by the runtime) and
  # nothing waits for a :DOWN.
  defp await_activation(req, limit) do
    case :gen_server.receive_response(req, {:abs, limit}) do
      {:reply, reply} ->
        if System.monotonic_time(:millisecond) < limit, do: reply, else: {:error, :unconfirmed}

      {:error, {_reason, _server}} ->
        {:error, :unconfirmed}

      :timeout ->
        {:error, :unconfirmed}
    end
  end

  # ── Attempt API (call from the attempt process itself) ───────────────────

  @doc """
  Registers the calling process as attempt `id` and monitors it. Returns
  `{:ok, monitor_ref_on_handoff}`. On `{:cancel, reason}` or `{:error, _}`
  the attempt must not dispatch. A repeated attach by an attempt that has
  since been cancelled returns that cancellation, and any attach after the
  outcome returns `{:cancel, :ended}`.

  `deadline:` (the shared absolute `:terminal_deadline`) bounds the wait by
  `deadline + grace` instead of the call timeout; when that bound expires the
  coordinator is killed and `{:error, :unconfirmed}` is returned. With
  `coordinator_grant` it is required, and `{:ok, _}` comes only after the
  authority reserved this attempt's grant (see "Coordinator grant").
  """
  def attach(h, id, opts \\ []) when is_list(opts) do
    case deadline_opt(opts, "attach/3") do
      nil -> attach_result(h, &call(&1, {:attach, id}))
      d -> attach_result(h, &bounded_call(&1, {:attach, id, d}, d))
    end
  end

  @doc """
  The grant-specific attach: `attach/3` that succeeds **only** on a
  coordinator started with `coordinator_grant` (see "Coordinator grant").
  `deadline:` (an integer, the shared `:terminal_deadline`) is required;
  anything else, or a deadline more than 4_294_966_295 ms ahead of now
  (`2^32 - 1` ms, the longest wait, minus the grace), raises
  `ArgumentError` in the caller before any call. The same bound applies to
  `deadline:` on `attach/3`, `begin_dispatch/3` and `finish/4`; a past
  deadline is not refused here.

  The coordinator checks its mode in the same step that would register the
  caller, before anything else: a coordinator without `coordinator_grant`
  (whatever its attempt ids, `[:primary]` included) replies
  `{:error, :grant_required}` and changes nothing (no registration, monitor,
  trace or reservation). With `coordinator_grant` it behaves as
  `attach(h, id, deadline: d)`: `{:ok, mref}` only after the authority
  reserved this attempt's grant for the calling pid. One difference:
  `{:cancel, reason}` is returned only to a caller registered under `id`
  (now or by an earlier attach). A refusal before the caller is registered
  is `{:error, reason}`, where `attach/3` would return `{:cancel, reason}`
  (the attempt already closed: `{:error, :closed}`; the deadline reached:
  `{:error, :dispatch_deadline}`). So the caller acknowledges with
  `cleaned/3` only after a `{:cancel, _}`. A deadline refusal before
  registration (on either attach) records `{:failed, :dispatch_deadline}`
  in the same step.
  """
  def attach_grant(h, id, opts) when is_list(opts) do
    case deadline_opt(opts, "attach_grant/3") do
      d when is_integer(d) -> attach_result(h, &bounded_call(&1, {:attach, id, d, :grant}, d))
      nil -> raise ArgumentError, "attach_grant/3 requires an integer :deadline"
    end
  end

  defp attach_result(h, fun) do
    mref = Process.monitor(h)

    case fun.(h) do
      :ok ->
        {:ok, mref}

      other ->
        Process.demonitor(mref, [:flush])
        other
    end
  end

  @doc """
  The may-have-dispatched boundary. Call it immediately before the first
  upstream byte can leave (before the admission authorize/dispatch call).
  `:ok` grants permission, and from then on the attempt is recorded as
  `:possible`. On `{:cancel, reason}` or `{:error, _}` it must not dispatch.

  With `coordinator_grant` (see "Coordinator grant"), call it after connect
  and with `deadline:`; `:ok` then also means the coordinator saw the
  authority dispatch this attempt's grant. `deadline:` bounds the wait as in
  `attach/3`.
  """
  def begin_dispatch(h, id, opts \\ []) when is_list(opts) do
    case deadline_opt(opts, "begin_dispatch/3") do
      nil -> call(h, {:begin_dispatch, id})
      d -> bounded_call(h, {:begin_dispatch, id, d}, d)
    end
  end

  defp deadline_opt(opts, fun) do
    case Keyword.get(opts, :deadline) do
      nil -> nil
      d when is_integer(d) -> in_range!(d, fun)
      other -> raise ArgumentError, "#{fun} :deadline must be an integer, got: #{inspect(other)}"
    end
  end

  # Before any monitor or message: a deadline whose `+ grace` bound cannot be
  # waited for is refused in the caller, so the coordinator never sees the
  # call. A past deadline passes (its expiry handling is unchanged).
  defp in_range!(d, fun) do
    if deadline_in_range?(d),
      do: d,
      else:
        raise(
          ArgumentError,
          "#{fun} :deadline must be at most #{@max_deadline_ahead} ms ahead of now"
        )
  end

  # One deferred reply, bounded by the shared absolute deadline plus the
  # grace. On expiry the coordinator is fenced (killed, :DOWN awaited) before
  # returning, so it cannot act on this call afterwards. A late reply can't
  # arrive either: GenServer.call deactivates its alias on timeout.
  defp bounded_call(h, msg, deadline) do
    bound = deadline + @decision_grace
    mref = Process.monitor(h)

    try do
      GenServer.call(h, msg, remaining(bound))
    catch
      :exit, {:noproc, _} -> {:error, :handoff_down}
      :exit, {:timeout, _} -> fence_coordinator(h, mref, nil)
      :exit, _ -> {:error, :unconfirmed}
    after
      Process.demonitor(mref, [:flush])
    end
  end

  @doc """
  The barrier. Reports that this attempt holds semantic content, and returns
  the decision: `:release` (you are the winner), `{:cancel, reason}` or
  `{:error, _}`. Implies the dispatch boundary.
  """
  def ready(h, id), do: call(h, {:ready, id})

  @doc "Winner only. Forwards one semantic chunk. The first accepted chunk commits."
  def transfer(h, chunk), do: call(h, {:transfer, chunk})

  @doc """
  Winner only. **Terminal authorization**: the upstream is complete. `marker`
  (for example the exact `data: [DONE]` event) is the last downstream bytes,
  or `nil`. Commits if nothing was sent yet. See "Terminal authorization".

  Results:

    * `:ok`: authorized; `marker` was handed to the requester.
    * `{:error, :cancelled}`: refused (outcome already reached, winner
      cancelled, authority died before granting, deadline): `marker` was
      **not** handed to anyone and must never be forwarded.
    * `{:error, :invalid_marker}`: `nil`/empty marker in admission or
      `terminal_ack` mode; nothing changed.
    * `{:error, :handoff_down}`: the coordinator was already gone; this call
      handed nothing out.
    * `{:error, :unconfirmed}`: the coordinator was lost, or did not decide
      within the bound (then it was killed first, see "No late side effect").
      The marker may have been handed out. Never retry or replay.

  Options:

    * `:deadline`. The shared absolute `:terminal_deadline`
      (`System.monotonic_time(:millisecond)`), when the caller knows it.
      Then one absolute bound, `deadline + grace`, covers both waits: the
      coordinator's initial reply and the decision that follows. Neither wait
      restarts a timeout or adds its own grace; if the coordinator reports a
      different deadline, the earlier bound wins. A caller that only arrives
      after `deadline + grace` fences the coordinator at once (it could not
      have released the marker anyway: a finish at or after the deadline is
      refused).
    * Without `:deadline` (legacy): the initial reply is bounded by the call
      timeout (5000 ms), then the decision by the deadline the coordinator
      reports plus the grace (or the call timeout if it reports none).

  Never returns while the coordinator could still release the marker
  afterwards.
  """
  def finish(h, terminal, marker \\ nil, opts \\ [])
      when (is_nil(marker) or is_binary(marker)) and is_list(opts) do
    bound =
      case Keyword.get(opts, :deadline) do
        nil ->
          nil

        d when is_integer(d) ->
          in_range!(d, "finish/4") + @decision_grace

        other ->
          raise ArgumentError, "finish/4 :deadline must be an integer, got: #{inspect(other)}"
      end

    tag = make_ref()
    mref = Process.monitor(h)

    try do
      first_wait = if bound, do: remaining(bound), else: @call_timeout

      case GenServer.call(h, {:finish, terminal, marker, tag}, first_wait) do
        {:pending, deadline} -> await_decision(h, mref, tag, decision_bound(bound, deadline))
        other -> other
      end
    catch
      :exit, {:noproc, _} -> {:error, :handoff_down}
      :exit, {:timeout, _} -> fence_coordinator(h, mref, tag)
      :exit, _ -> recover_decision(h, tag)
    after
      Process.demonitor(mref, [:flush])
    end
  end

  @doc """
  Requester only, `terminal_ack: true` only. The local result of writing the
  `{:terminal, marker, deadline}` downstream: `:ok` once the write returned
  success, or `{:error, reason}`. Ends the handoff `{:done, terminal}` (only
  before the deadline), `{:incomplete, {:downstream_write, reason}}`, or
  (after it) `{:incomplete, {:terminal_unconfirmed, :deadline}}`. The outcome
  message is authoritative; see "Requester terminal protocol". On a call
  timeout the coordinator is killed before `{:error, :unconfirmed}` returns,
  so no outcome can follow a timeout.
  """
  def terminal_written(h, result)
      when result == :ok or
             (is_tuple(result) and tuple_size(result) == 2 and elem(result, 0) == :error) do
    mref = Process.monitor(h)

    try do
      GenServer.call(h, {:terminal_written, result}, @call_timeout)
    catch
      :exit, {:noproc, _} -> {:error, :handoff_down}
      :exit, {:timeout, _} -> fence_coordinator(h, mref, nil)
      :exit, _ -> {:error, :unconfirmed}
    after
      Process.demonitor(mref, [:flush])
    end
  end

  # The absolute instant finish/4 stops waiting for the decision. A bound the
  # caller already holds (its deadline + grace) is never extended; the
  # coordinator's reported deadline can only tighten it.
  # Legacy (no caller deadline), unchanged: the grace counts from the later of
  # the reported deadline and the pending reply's arrival.
  defp decision_bound(nil, deadline) when is_integer(deadline),
    do: max(deadline, System.monotonic_time(:millisecond)) + @decision_grace

  defp decision_bound(nil, _), do: System.monotonic_time(:millisecond) + @call_timeout

  defp decision_bound(bound, deadline) when is_integer(deadline),
    do: min(bound, deadline + @decision_grace)

  defp decision_bound(bound, _), do: bound

  defp remaining(bound), do: max(bound - System.monotonic_time(:millisecond), 0)

  # Client side of finish/4 in admission mode. The coordinator decides by its
  # deadline; at the absolute bound the caller fences it instead of guessing.
  defp await_decision(h, mref, tag, bound) do
    receive do
      {@tag, ^h, {:terminal_decision, ^tag, decision}} -> decision
      # A decision sent before the exit would have been matched first.
      {:DOWN, ^mref, :process, _, _} -> {:error, :unconfirmed}
    after
      remaining(bound) -> fence_coordinator(h, mref, tag)
    end
  end

  # Kill, then wait for :DOWN (always delivered to a monitor), so the
  # coordinator can't act on our call after we return. A decision it sent
  # before dying precedes the :DOWN in our mailbox.
  defp fence_coordinator(h, mref, tag) do
    Process.exit(h, :kill)
    receive do: ({:DOWN, ^mref, :process, _, _} -> :ok)
    recover_decision(h, tag)
  end

  defp recover_decision(_h, nil), do: {:error, :unconfirmed}

  defp recover_decision(h, tag) do
    receive do
      {@tag, ^h, {:terminal_decision, ^tag, decision}} -> decision
    after
      0 -> {:error, :unconfirmed}
    end
  end

  @doc """
  Explicit cleanup acknowledgement: `id` has closed its transport, or no longer
  owns it (`Telelem.Wire.Upstream`, "Kept connections"). `charge`
  is the attempt's own claim. It can raise the recorded charge to `:possible`
  but never lower it: `:none` is recorded only if the attempt never crossed
  the dispatch boundary. Another process may acknowledge an attempt that
  never attached, for example the spawner when a spawn failed.
  """
  def cleaned(h, id, charge) when charge in [:none, :possible],
    do: call(h, {:cleaned, id, charge})

  @doc """
  Attempt only: its connect was refused (`:econnrefused`) and it holds no
  transport. Closes the attempt like `cleaned(h, id, :none)`, instead of it;
  call one of the two, once. Only the process registered as `id` may call it.

  If the coordinator's own state proves that no send permission was requested
  for this attempt, it also records `connect_refused` and, with
  `{:refusal_backup, _}`, opens the backup (see "Refusal report"). The caller
  is not told which: `:ok` means only that the attempt is closed.

  Never use it for any other failure (timeout, reset, TLS, unreachable).
  """
  def refused(h, id), do: call(h, {:refused, id})

  @doc """
  Attempt only: it failed before any output reached the client, and it has closed its connection. Closes
  the attempt like `cleaned/3`, instead of it; call one of the three, once. Only the
  process registered as `id` may call it.

  `class` is what the attempt saw:

    * `:upstream_refused`: the whole answer of an upstream that refused the request;
    * `:attempt_failed`: any other failure, also one before the send permission.

  If the request's `:retry_on` has the class and the coordinator's own state allows a
  second attempt, it records the class as a receipt event and opens the backup (see
  "Retry after another failure"). The caller is not told which: `:ok` means only that
  the attempt is closed.
  """
  def failed(h, id, class) when class in @retry_classes, do: call(h, {:failed, id, class})

  defp call(h, msg) do
    GenServer.call(h, msg, @call_timeout)
  catch
    :exit, {:timeout, _} -> {:error, :timeout}
    :exit, _ -> {:error, :handoff_down}
  end

  # ── Server ───────────────────────────────────────────────────────────────

  @impl true
  def init(opts) do
    requester = Keyword.fetch!(opts, :requester)
    ids = Keyword.fetch!(opts, :attempts)
    fence_only = Keyword.get(opts, :authority)
    admission = Keyword.get(opts, :admission_authority)
    authority = admission || fence_only
    observer = Keyword.get(opts, :observer)
    deadline = Keyword.get(opts, :terminal_deadline)
    terminal_ack = Keyword.get(opts, :terminal_ack, false) == true
    grant_opt = Keyword.get(opts, :coordinator_grant)
    retry_on = Keyword.get(opts, :retry_on, [])
    # Parsed once: nil (off), :error, or the checked configuration.
    receipts_cfg =
      case Keyword.get(opts, :receipts) do
        nil -> nil
        r -> receipts_config(r)
      end

    activation_limit = Keyword.get(opts, :activation_limit)
    register_timeout = Keyword.get(opts, :register_timeout, 5_000)

    {:links, links} = Process.info(self(), :links)

    linked =
      Enum.find([requester: requester, authority: authority, observer: observer], fn {_, p} ->
        p in links
      end)

    cond do
      not is_pid(requester) ->
        {:stop, {:bad_option, :requester}}

      not (is_list(ids) and ids != [] and length(Enum.uniq(ids)) == length(ids)) ->
        {:stop, {:bad_option, :attempts}}

      not (is_nil(fence_only) or is_pid(fence_only)) or (fence_only != nil and admission != nil) ->
        {:stop, {:bad_option, :authority}}

      not (is_nil(admission) or admission_authority?(admission)) ->
        # Only a live local Telelem.Admission.Authority can grant terminals;
        # a generic PID must be passed as the fence-only :authority.
        {:stop, {:bad_option, :admission_authority}}

      terminal_ack and admission == nil ->
        {:stop, {:bad_option, {:terminal_ack, :requires_admission_authority}}}

      not (is_nil(deadline) or is_integer(deadline)) or
          (deadline == nil and (terminal_ack or admission != nil)) ->
        {:stop, {:bad_option, :terminal_deadline}}

      not (is_nil(observer) or is_pid(observer)) ->
        {:stop, {:bad_option, :observer}}

      not valid_grant_opt?(grant_opt, admission, ids, deadline) ->
        {:stop, {:bad_option, :coordinator_grant}}

      not valid_retry_opt?(retry_on, grant_opt) ->
        {:stop, {:bad_option, :retry_on}}

      grant_opt != nil and not deadline_in_range?(deadline) ->
        # Grant mode: every attempt wait is `deadline + grace`; refuse a
        # deadline no wait can cover, before any timer or registration.
        {:stop, {:bad_option, :terminal_deadline}}

      not receipts_allowed?(receipts_cfg, grant_opt, terminal_ack) ->
        {:stop, {:bad_option, :receipts}}

      not valid_activation?(activation_limit, grant_opt, terminal_ack, receipts_cfg, deadline) ->
        {:stop, {:bad_option, :activation_limit}}

      activation_limit != nil and
          not (is_integer(register_timeout) and register_timeout in 0..4_294_967_295) ->
        # Armed only at activation: refuse here what send_after/3 would raise on.
        {:stop, {:bad_option, :register_timeout}}

      linked != nil ->
        # A linked role's exit (as our parent) would stop us before its
        # :DOWN could be handled.
        {:stop, {:linked, elem(linked, 0)}}

      true ->
        Process.flag(:trap_exit, true)
        me = self()

        on_event =
          case Keyword.fetch(opts, :on_event) do
            {:ok, fun} when is_function(fun, 1) -> fun
            :error when is_pid(observer) -> fn ev -> send(observer, {@tag, me, ev}) end
            :error -> fn _ -> :ok end
          end

        token = make_ref()

        # Inactive (activation_limit): no request timer until the activation,
        # only the private lifecycle expiry at s (its own token).
        if activation_limit == nil,
          do: arm_request_timers(me, token, register_timeout, deadline)

        expiry =
          if activation_limit != nil do
            etoken = make_ref()

            {Process.send_after(me, {:activation_expiry, etoken}, activation_limit, abs: true),
             etoken}
          end

        blank = %{
          pid: nil,
          mon: nil,
          dispatched: false,
          ready: false,
          cancelled: nil,
          cleanup: nil,
          charge: nil,
          deadline: nil,
          forced: false
        }

        s = %{
          parent: List.first(links),
          requester: requester,
          requester_mon: Process.monitor(requester),
          authority: authority,
          authority_mon: authority && Process.monitor(authority),
          authority_state: if(authority, do: :up, else: :none),
          authorization:
            cond do
              admission -> :admission
              fence_only -> :fence_only
              true -> :none
            end,
          terminal_deadline: deadline,
          # nil | %{id, caller, tag, nonce, terminal, marker}: grant requested
          pending: nil,
          # nil (default) | coordinator-owned admission grant, see new_grant/2
          grant: new_grant(grant_opt, ids),
          # The classes of failed/3 that open the backup, see retry?/2
          retry_on: retry_on,
          observer_mon: observer && Process.monitor(observer),
          observer_state: if(observer || Keyword.has_key?(opts, :on_event), do: :up, else: :none),
          on_event: on_event,
          trace: Keyword.get(opts, :trace),
          cleanup_timeout: Keyword.get(opts, :cleanup_timeout, 5_000),
          register_token: token,
          order: ids,
          attempts: Map.new(ids, &{&1, blank}),
          phase: :open,
          winner: nil,
          terminal_ack: terminal_ack,
          # nil | {:authorized, terminal}: upstream complete, downstream unconfirmed
          terminal: nil,
          downstream: nil,
          outcome: nil,
          unreported: [],
          # nil (default) | coordinator-owned receipt writer, see open_receipts/2
          receipts: nil,
          # nil (default) | %{state: :inactive, limit, receipts_cfg,
          # register_timeout} | %{state: :active, limit}, see "Activation"
          activation:
            activation_limit &&
              %{
                state: :inactive,
                limit: activation_limit,
                receipts_cfg: receipts_cfg,
                register_timeout: register_timeout,
                expiry: expiry
              }
        }

        cond do
          activation_limit != nil ->
            # Inactive: the binding is checked now (and again at activation),
            # but no writer is opened and nothing is published.
            if receipts_bound?(receipts_cfg.producer, receipts_cfg.store, receipts_cfg.meta.mode),
              do: {:ok, s},
              else: {:stop, {:bad_option, :receipts}}

          true ->
            # Last step of a successful init: check the store binding, then
            # open the one writer and record ingress.
            case open_receipts(s, receipts_cfg) do
              {:ok, s} -> {:ok, s}
              :error -> {:stop, {:bad_option, :receipts}}
            end
        end
    end
  end

  # The registration timer (relative) and the one timer at the shared
  # absolute deadline, which bounds both the pending grant and the pending
  # write result, independent of the requester. Same order as before
  # activation existed.
  defp arm_request_timers(me, token, register_timeout, deadline) do
    Process.send_after(me, {:register_deadline, token}, register_timeout)
    if deadline, do: Process.send_after(me, {:terminal_deadline, token}, deadline, abs: true)
    :ok
  end

  defp valid_activation?(nil, _grant, _ack, _cfg, _deadline), do: true

  defp valid_activation?(limit, grant, ack, cfg, deadline),
    do:
      is_integer(limit) and grant != nil and ack and is_map(cfg) and is_integer(deadline) and
        limit <= deadline and System.monotonic_time(:millisecond) < limit

  # ── Activation (opt-in, see moduledoc) ───────────────────────────────────

  # The one gate while inactive: only the safe status and the exact
  # requester's activation are handled; every other call changes nothing.
  defp inactive_call(:status, _from, s), do: {:reply, status_map(s), s}

  defp inactive_call({:activate, limit}, {pid, _}, s) do
    cond do
      pid != s.requester -> {:reply, {:error, :not_requester}, s}
      limit !== s.activation.limit -> {:reply, {:error, :activation_limit_mismatch}, s}
      true -> activate_now(s)
    end
  end

  defp inactive_call(_msg, _from, s), do: {:reply, {:error, :inactive}, s}

  # The single decision. Re-check the pinned binding and prepare the writer
  # (no publication), then the clock; nothing runs between a passing check
  # and the ingress publication. The reply is not awaited: a lost or late
  # reply leaves the coordinator active (no rollback).
  defp activate_now(%{activation: %{limit: limit, receipts_cfg: cfg} = a} = s) do
    if receipts_bound?(cfg.producer, cfg.store, cfg.meta.mode) do
      r = prepare_receipts(cfg)

      if System.monotonic_time(:millisecond) < limit do
        s = %{s | activation: %{state: :active, limit: limit}, receipts: r} |> receipt(:ingress)
        # The expiry is over: a copy already queued is ignored once active.
        _ = Process.cancel_timer(elem(a.expiry, 0))
        arm_request_timers(self(), s.register_token, a.register_timeout, s.terminal_deadline)
        {:reply, :ok, trace(s, :activated)}
      else
        # Still inactive: terminate/2 is silent.
        {:stop, :normal, {:error, :activation_expired}, s}
      end
    else
      {:stop, :normal, {:error, :receipts_unbound}, s}
    end
  end

  # Only real lifecycle exits act while inactive, silently: the exact
  # expiry, and the requester's or authority's :DOWN. Everything else
  # (other tokens, grants, attempt traffic, EXITs of non-parents) is
  # ignored: nothing of the request exists yet.
  defp inactive_info({:activation_expiry, token}, %{activation: %{expiry: {_, token}}} = s),
    do: {:stop, :normal, s}

  defp inactive_info({:DOWN, ref, :process, _, _}, %{requester_mon: ref} = s),
    do: {:stop, :normal, s}

  defp inactive_info({:DOWN, ref, :process, _, _}, %{authority_mon: ref} = s),
    do: {:stop, :normal, s}

  defp inactive_info({:DOWN, ref, :process, _, _}, %{observer_mon: ref} = s),
    do: {:noreply, %{s | observer_state: :lost}}

  defp inactive_info(_msg, s), do: {:noreply, s}

  defp with_activation(map, %{activation: nil}), do: map
  defp with_activation(map, %{activation: a}), do: Map.put(map, :activation, a.state)

  @impl true
  # While inactive every call goes through the one gate (see "Activation").
  def handle_call(msg, from, %{activation: %{state: :inactive}} = s),
    do: inactive_call(msg, from, s)

  def handle_call({:attach, id}, from, s), do: handle_call({:attach, id, nil}, from, s)

  # attach_grant/3: the mode is checked first, in this one step, so a
  # coordinator without a grant refuses before any registration or trace.
  def handle_call({:attach, _id, _deadline, :grant}, _from, %{grant: nil} = s),
    do: {:reply, {:error, :grant_required}, s}

  # Otherwise the attach/3 step, except that a cancellation answered in this
  # step to a caller not already registered under `id` (a refusal before
  # registering it: the attempt already closed, or the deadline reached) is
  # `{:error, reason}`. So attach_grant/3's `{:cancel, _}` always means the
  # caller is (or was) registered under `id`. Deferred replies follow a
  # registration and are unchanged.
  def handle_call({:attach, id, deadline, :grant}, {pid, _} = from, s) do
    registered = match?(%{pid: ^pid}, s.attempts[id])

    case handle_call({:attach, id, deadline}, from, s) do
      {:reply, {:cancel, r}, s} when not registered -> {:reply, {:error, r}, s}
      {:stop, why, {:cancel, r}, s} when not registered -> {:stop, why, {:error, r}, s}
      other -> other
    end
  end

  def handle_call({:attach, id, deadline}, {pid, _} = from, s) do
    case Map.fetch(s.attempts, id) do
      :error ->
        {:reply, {:error, :unknown_attempt}, s}

      _ when pid == s.parent ->
        {:reply, {:error, :linked_to_handoff}, s}

      {:ok, %{cleanup: c}} when c != nil ->
        {:reply, {:cancel, :closed}, s}

      {:ok, %{pid: ^pid, cancelled: reason}} when reason != nil ->
        {:reply, {:cancel, reason}, s}

      {:ok, %{pid: ^pid}} when s.outcome != nil or s.terminal != nil ->
        {:reply, {:cancel, :ended}, s}

      {:ok, %{pid: ^pid}} when s.grant != nil and s.grant.phase == :reserving ->
        # The first attach's reply is still owed; no second reservation.
        {:reply, {:error, :pending}, s}

      {:ok, %{pid: ^pid}} ->
        {:reply, :ok, s}

      {:ok, %{pid: p}} when is_pid(p) ->
        {:reply, {:error, :already_attached}, s}

      {:ok, _} when s.grant != nil and s.grant.id != id ->
        # Refusal backup: not opened (yet). Nothing is registered.
        {:reply, {:error, :not_permitted}, s}

      {:ok, a} when s.grant != nil ->
        grant_attach(s, id, a, from, deadline)

      {:ok, a} ->
        # Invariant: an unregistered, unclosed attempt exists only while the
        # selection is open (election and outcome close them all).
        s = put(s, id, %{a | pid: pid, mon: Process.monitor(pid)})
        {:reply, :ok, trace(s, {:attached, id})}
    end
  end

  def handle_call({:begin_dispatch, id}, from, s),
    do: handle_call({:begin_dispatch, id, nil}, from, s)

  def handle_call({:begin_dispatch, id, deadline}, {pid, _} = from, s) do
    case owned(s, id, pid) do
      {:error, _} = e ->
        {:reply, e, s}

      {:ok, %{cleanup: c}} when c != nil ->
        {:reply, {:cancel, :closed}, s}

      {:ok, %{cancelled: reason}} when reason != nil ->
        {:reply, {:cancel, reason}, s}

      {:ok, _} when s.outcome != nil or s.terminal != nil ->
        # Even the winner of a finished stream gets no new dispatch permission.
        {:reply, {:cancel, :ended}, s}

      {:ok, _} when s.grant != nil ->
        grant_dispatch(s, id, from, deadline)

      {:ok, a} ->
        s = put(s, id, %{a | dispatched: true})
        {:reply, :ok, trace(s, {:dispatch_boundary, id})}
    end
  end

  def handle_call({:ready, id}, {pid, _}, s) do
    case owned(s, id, pid) do
      {:error, _} = e ->
        {:reply, e, s}

      {:ok, %{cleanup: c}} when c != nil ->
        {:reply, {:cancel, :closed}, s}

      {:ok, a} when s.grant != nil and s.grant.phase != :authorized ->
        # No implied dispatch boundary: only the authority's dispatch of this
        # attempt's grant (begin_dispatch/3 == :ok) permits content.
        cond do
          a.cancelled != nil -> {:reply, {:cancel, a.cancelled}, s}
          s.outcome != nil -> {:reply, {:cancel, :ended}, s}
          true -> {:reply, {:error, :not_permitted}, trace(s, {:not_permitted, id, :ready})}
        end

      {:ok, a} ->
        s = put(s, id, %{a | ready: true, dispatched: true})

        cond do
          a.cancelled != nil -> {:reply, {:cancel, a.cancelled}, s}
          s.outcome != nil or s.terminal != nil -> {:reply, {:cancel, :ended}, s}
          s.winner == id -> {:reply, :release, s}
          s.phase == :open -> {:reply, :release, elect(s, id)}
          true -> {:reply, {:cancel, {:lost_to, s.winner}}, s}
        end
    end
  end

  def handle_call({:transfer, chunk}, {pid, _}, s) do
    with {:ok, id} <- accepting_winner(s, pid) do
      s = commit(s, id)
      send(s.requester, {@tag, self(), {:data, chunk}})
      {:reply, :ok, s}
    else
      e -> {:reply, e, s}
    end
  end

  def handle_call({:finish, terminal, marker, tag}, {pid, _}, s) do
    with {:ok, id} <- accepting_winner(s, pid),
         :ok <- valid_marker(s, marker) do
      cond do
        past_deadline?(s) ->
          s
          |> trace({:terminal_refused, id, :deadline})
          |> set_outcome(ended(s, :terminal_deadline))
          |> then(&reply_finalize({:error, :cancelled}, &1))

        s.authorization == :admission ->
          # Ask the pinned authority; decide only on its grant or its :DOWN.
          nonce = make_ref()
          :ok = Telelem.Admission.Authority.request_terminal_grant(s.authority, nonce)
          p = %{id: id, caller: pid, tag: tag, nonce: nonce, terminal: terminal, marker: marker}
          s = %{s | pending: p} |> trace({:terminal_requested, id})
          {:reply, {:pending, s.terminal_deadline}, s}

        true ->
          # Legacy: the coordinator's own decision, in mailbox order.
          s
          |> commit(id)
          |> authorize_terminal(id, terminal, marker)
          |> then(&reply_finalize(:ok, &1))
      end
    else
      e -> {:reply, e, s}
    end
  end

  def handle_call({:terminal_written, result}, {pid, _}, s) do
    cond do
      pid != s.requester ->
        {:reply, {:error, :not_requester}, s}

      not s.terminal_ack or s.terminal == nil ->
        {:reply, {:error, :no_terminal}, s}

      s.outcome != nil ->
        {:reply, {:error, :ended}, s}

      past_deadline?(s) ->
        # The timer is still queued; a late result can't make it done.
        s
        |> trace({:terminal_written_late, result})
        |> set_outcome({:incomplete, {:terminal_unconfirmed, :deadline}})
        |> then(&reply_finalize({:error, :deadline}, &1))

      true ->
        {:authorized, terminal} = s.terminal

        s =
          case result do
            :ok ->
              %{s | downstream: :written}
              |> trace({:terminal_written, :ok})
              |> set_outcome({:done, terminal})

            {:error, reason} ->
              %{s | downstream: {:error, reason}}
              |> trace({:terminal_written, {:error, reason}})
              |> set_outcome({:incomplete, {:downstream_write, reason}})
          end

        reply_finalize(:ok, s)
    end
  end

  def handle_call({:cleaned, id, claim}, {pid, _}, s) do
    case Map.fetch(s.attempts, id) do
      :error ->
        {:reply, {:error, :unknown_attempt}, s}

      {:ok, %{cleanup: c}} when c != nil ->
        {:reply, {:error, :duplicate}, trace(s, {:duplicate_cleanup, id})}

      {:ok, %{pid: p}} when is_pid(p) and p != pid ->
        {:reply, {:error, :not_owner}, s}

      {:ok, a} ->
        if a.mon, do: Process.demonitor(a.mon, [:flush])

        s
        |> close(id, :ack, claim)
        |> after_close(id, :winner_closed)
        |> then(&reply_finalize(:ok, &1))
    end
  end

  def handle_call({:refused, id}, {pid, _}, s) do
    attempt_reports(s, id, pid, fn a ->
      if refusal_proved?(s, id, a), do: accept_refusal(s, id), else: report_closes(s, id)
    end)
  end

  def handle_call({:failed, id, class}, {pid, _}, s) do
    attempt_reports(s, id, pid, fn _a ->
      # The close runs the observer callback, which can take any time. So it comes
      # first, and nothing but the evidence is between the decision and the opening.
      s = close(s, id, :ack, :none)
      if retry?(s, class), do: retry(s, id, class), else: after_close(s, id, :winner_closed)
    end)
  end

  def handle_call({:cancel, reason}, {pid, _}, s) do
    if pid == s.requester do
      s = set_outcome(s, ended(s, reason))
      reply_finalize(:ok, s)
    else
      {:reply, {:error, :not_requester}, s}
    end
  end

  # Active (or never inactive): activation is over or was never configured.
  def handle_call({:activate, _limit}, {pid, _}, s) do
    cond do
      s.activation == nil -> {:reply, {:error, :no_activation}, s}
      pid != s.requester -> {:reply, {:error, :not_requester}, s}
      true -> {:reply, {:error, :duplicate}, s}
    end
  end

  def handle_call(:status, _from, s), do: {:reply, status_map(s), s}

  @impl true
  # While inactive a cast is ignored like every other message: no state
  # change, no crash, nothing sent or published. Otherwise unchanged: the
  # body of GenServer's default handle_cast/2 (it raises), copied because
  # calling `super` for a GenServer callback is deprecated.
  def handle_cast(_msg, %{activation: %{state: :inactive}} = s), do: {:noreply, s}

  def handle_cast(msg, s) do
    proc =
      case Process.info(self(), :registered_name) do
        {_, []} -> self()
        {_, name} -> name
      end

    # As in the default: keeps Dialyzer from flagging a non-local return.
    case :erlang.phash2(1, 1) do
      0 ->
        raise "attempted to cast GenServer #{inspect(proc)} but no handle_cast/2 clause was provided"

      1 ->
        {:stop, {:bad_cast, msg}, s}
    end
  end

  @impl true
  # While inactive every message goes through the one gate first.
  def handle_info(msg, %{activation: %{state: :inactive}} = s), do: inactive_info(msg, s)

  # With a coordinator grant request outstanding, its reply or its request
  # monitor's :DOWN is matched first, with the documented gen_server API.
  def handle_info(msg, %{grant: %{req: req}} = s) when req != nil do
    case :gen_server.check_response(msg, req) do
      :no_reply -> info(msg, s)
      {:reply, reply} -> grant_reply(reply, s)
      {:error, {reason, _server}} -> grant_authority_down(reason, s)
    end
  end

  def handle_info(msg, s), do: info(msg, s)

  defp status_map(s) do
    %{
      phase: s.phase,
      winner: s.winner,
      outcome: s.outcome,
      terminal: terminal_state(s),
      authority: s.authority_state,
      authorization: s.authorization,
      terminal_pending: s.pending != nil,
      observer: s.observer_state,
      attempts:
        Map.new(s.attempts, fn {id, a} ->
          {id, Map.take(a, [:pid, :dispatched, :ready, :cancelled, :cleanup, :charge])}
        end)
    }
    |> with_grant_phase(s)
    |> with_receipts(s)
    |> with_activation(s)
  end

  # The grant was issued while the pinned authority was alive; it reaches us
  # before that authority's :DOWN. This is the authorization point.
  defp info(
         {:telelem_terminal_grant, auth, nonce, incarnation},
         %{authority: auth, pending: %{nonce: nonce} = p} = s
       ) do
    s = trace(s, {:terminal_granted, p.id, incarnation})

    cond do
      past_deadline?(s) ->
        s |> set_outcome(ended(s, :terminal_deadline)) |> finalize()

      s.grant != nil ->
        # Coordinator grant: nothing (no observer callback) between the clock
        # check and the marker.
        finalize(release_terminal(s, p))

      true ->
        s = %{s | pending: nil} |> commit(p.id) |> authorize_terminal(p.id, p.terminal, p.marker)
        # Only after the marker was handed over: a kill in between leaves the
        # winner with no decision, i.e. unconfirmed, never a false refusal.
        send(p.caller, {@tag, self(), {:terminal_decision, p.tag, :ok}})
        finalize(s)
    end
  end

  defp info({:telelem_terminal_grant, _auth, _nonce, _inc}, s),
    do: {:noreply, trace(s, :stale_terminal_grant)}

  defp info({:terminal_deadline, token}, %{register_token: token} = s) do
    cond do
      s.outcome != nil ->
        {:noreply, s}

      s.grant != nil and s.grant.phase != :authorized ->
        # Coordinator grant: no dispatch permission was released before the
        # deadline (reserving, reserved/connecting or authorizing), and none can
        # be now. Abandons an outstanding request; never refunds.
        s
        |> trace({:grant_deadline, s.grant.id, s.grant.phase})
        |> then(&set_outcome(&1, ended(&1, :dispatch_deadline)))
        |> finalize()

      s.pending != nil ->
        s
        |> trace({:terminal_deadline, :pending_grant})
        |> then(&set_outcome(&1, ended(&1, :terminal_deadline)))
        |> finalize()

      s.terminal != nil and s.terminal_ack ->
        s
        |> trace({:terminal_deadline, :pending_write})
        |> set_outcome({:incomplete, {:terminal_unconfirmed, :deadline}})
        |> finalize()

      true ->
        # Still streaming: left to the upstream/requester; finish will refuse.
        {:noreply, trace(s, {:terminal_deadline, :no_terminal})}
    end
  end

  defp info({:DOWN, ref, :process, _pid, reason}, %{requester_mon: ref} = s) do
    s = trace(s, {:requester_down, reason})
    finalize(set_outcome(s, ended(s, {:requester_down, reason})))
  end

  defp info({:DOWN, ref, :process, _pid, reason}, %{authority_mon: ref} = s) do
    finalize(authority_lost(s, reason, s.phase))
  end

  defp info({:DOWN, ref, :process, _pid, reason}, %{observer_mon: ref} = s) do
    {:noreply, trace(%{s | observer_state: :lost}, {:observer_down, s.phase, reason})}
  end

  defp info({:DOWN, ref, :process, _pid, reason}, s) do
    case Enum.find(s.attempts, fn {_, a} -> a.mon == ref end) do
      {id, a} ->
        cleanup = if a.forced, do: {:killed, :cleanup_timeout}, else: {:down, reason}

        s
        |> trace({:attempt_down, id, reason})
        |> close(id, cleanup, :possible)
        |> after_close(id, {:winner_down, reason})
        |> finalize()

      nil ->
        {:noreply, s}
    end
  end

  defp info({:cleanup_deadline, id, token}, s) do
    case s.attempts[id] do
      %{cleanup: nil, deadline: {_, ^token}, pid: pid} = a ->
        # The :DOWN that follows closes the attempt; an ack racing ahead of it wins.
        Process.exit(pid, :kill)

        {:noreply,
         s |> put(id, %{a | forced: true, deadline: nil}) |> trace({:cleanup_deadline, id})}

      _stale ->
        {:noreply, s}
    end
  end

  defp info({:register_deadline, token}, %{register_token: token} = s) do
    if s.phase == :open and s.outcome == nil do
      s |> close_unregistered() |> check_no_winner() |> finalize()
    else
      {:noreply, s}
    end
  end

  # Non-parent links (none are supported) are trapped and ignored; the
  # parent's EXIT is handled by gen_server and lands in terminate/2. A stale
  # activation expiry (once active) lands here too and is ignored.
  defp info(_other, s), do: {:noreply, s}

  @impl true
  # Inactive: nothing of the request exists (no outcome owed, no attempt, no
  # evidence), so nothing is sent, emitted or published, whatever the reason.
  def terminate(_reason, %{activation: %{state: :inactive}}), do: :ok

  def terminate(reason, s) do
    # Nothing is published from here: an abnormal stop leaves no terminal, so
    # the receipt can never read complete.
    s = stop_receipts(s)

    unclosed = for id <- s.order, s.attempts[id].cleanup == nil, do: id

    if s.outcome == nil or unclosed != [] do
      # Never leave the requester without an outcome. Acks can't be collected.
      s = if s.outcome == nil, do: set_outcome(s, ended(s, {:handoff_down, reason})), else: s

      # set_outcome/2 already cancelled the rest; this reaches a winner that
      # finished but had not acknowledged cleanup yet.
      for id <- unclosed, is_pid(s.attempts[id].pid), s.attempts[id].cancelled == nil do
        send(s.attempts[id].pid, {@tag, self(), {:cancel, {:handoff_down, reason}}})
      end

      emit(s, {:terminated, reason, unclosed})
    end

    :ok
  end

  # ── Transitions ──────────────────────────────────────────────────────────

  defp elect(s, id) do
    s = %{s | phase: :elected, winner: id}
    s = s |> emit({:elected, id}) |> trace({:elected, id})
    send(s.requester, {@tag, self(), {:elected, id}})
    s |> close_unregistered() |> cancel_others({:lost_to, id})
  end

  # Commit evidence is recorded once, here, before observer work. For a
  # finish-first commit (coordinator grant) the marker and the winner's
  # decision were already sent by release_terminal/2.
  defp commit(%{phase: :elected} = s, id) do
    %{s | phase: :committed}
    |> receipt(:commit)
    |> emit({:committed, id})
    |> trace({:committed, id})
  end

  defp commit(s, _id), do: s

  # One step: record the upstream terminal and hand the marker over. Callers
  # reach it only on an admission grant, or (legacy) in mailbox order.
  defp authorize_terminal(s, id, terminal, marker) do
    s = %{s | terminal: {:authorized, terminal}} |> trace({:terminal_authorized, id, terminal})

    if s.terminal_ack do
      # Upstream complete only. {:done, _} waits for the local write result.
      send(s.requester, {@tag, self(), {:terminal, marker, s.terminal_deadline}})
      %{s | downstream: :unconfirmed} |> emit({:upstream_complete, id}) |> arm_deadline(id)
    else
      # M1 compatibility: marker and outcome are adjacent, nothing in between.
      if marker, do: send(s.requester, {@tag, self(), {:data, marker}})
      %{s | downstream: :not_tracked} |> set_outcome({:done, terminal})
    end
  end

  # The instance is fenced: end an open stream, never extend or reselect. An
  # authorized terminal (or any reached outcome) is never rewritten.
  defp authority_lost(s, reason, at) do
    s = trace(%{s | authority_state: :lost}, {:authority_down, at, reason})
    # Evidence only while no outcome is reached, including an authorized
    # terminal still awaiting its write acknowledgement.
    s = if s.outcome == nil, do: receipt(s, :authority_down), else: s
    if s.terminal == nil, do: set_outcome(s, ended(s, {:authority_down, reason})), else: s
  end

  defp past_deadline?(%{terminal_deadline: nil}), do: false
  defp past_deadline?(%{terminal_deadline: d}), do: System.monotonic_time(:millisecond) >= d

  # Serving modes hand over real bytes; nil/empty would be a terminal with no
  # client-visible evidence.
  defp valid_marker(s, marker) do
    if (s.authorization == :admission or s.terminal_ack) and
         not (is_binary(marker) and byte_size(marker) > 0),
       do: {:error, :invalid_marker},
       else: :ok
  end

  # Only a live, local Telelem.Admission.Authority implements the grant.
  defp admission_authority?(pid) do
    is_pid(pid) and node(pid) == node() and
      :proc_lib.translate_initial_call(pid) == {Telelem.Admission.Authority, :init, 1}
  end

  defp terminal_state(%{terminal: nil}), do: nil

  defp terminal_state(%{terminal: {:authorized, _}, downstream: d}),
    do: %{upstream: :complete, downstream: d}

  defp set_outcome(%{outcome: o} = s, _) when o != nil, do: s

  defp set_outcome(s, outcome) do
    # Terminal evidence before the requester can learn the outcome, so a
    # lookup made after the notification sees it (unless publication failed).
    s = receipt(s, :terminal, elem(outcome, 0))
    send(s.requester, {@tag, self(), outcome})
    record_outcome(s, outcome)
  end

  # set_outcome/2 without the requester message, for a release path that has
  # already sent it.
  defp record_outcome(s, outcome) do
    s = %{s | outcome: outcome}

    # An outstanding coordinator grant request is abandoned: its owed reply
    # refuses, and nothing for it is ever handled again.
    s = drop_grant_request(s, {:cancel, elem(outcome, 1)})

    # Any outcome reached while a grant is pending refuses it; a grant that
    # arrives later is stale.
    s =
      case s.pending do
        nil ->
          s

        p ->
          send(p.caller, {@tag, self(), {:terminal_decision, p.tag, {:error, :cancelled}}})
          trace(%{s | pending: nil}, {:terminal_refused, p.id, outcome})
      end

    s = s |> emit({:outcome, outcome}) |> trace({:outcome, outcome}) |> close_unregistered()

    case outcome do
      {:done, _} -> arm_deadline(s, s.winner)
      {_, reason} -> cancel_others(s, reason, nil)
    end
  end

  # Cancels every registered, unclosed, not-yet-cancelled attempt except `keep`.
  defp cancel_others(s, reason, keep \\ :winner) do
    keep = if keep == :winner, do: s.winner, else: keep

    Enum.reduce(s.order, s, fn id, s ->
      a = s.attempts[id]

      if id != keep and a.pid != nil and a.cleanup == nil and a.cancelled == nil do
        send(a.pid, {@tag, self(), {:cancel, reason}})
        s |> put(id, %{a | cancelled: reason}) |> arm_deadline(id)
      else
        s
      end
    end)
  end

  defp arm_deadline(s, id) do
    a = s.attempts[id]

    if a.pid != nil and a.cleanup == nil and a.deadline == nil and not a.forced do
      token = make_ref()
      tref = Process.send_after(self(), {:cleanup_deadline, id, token}, s.cleanup_timeout)
      put(s, id, %{a | deadline: {tref, token}})
    else
      s
    end
  end

  defp close_unregistered(s) do
    Enum.reduce(s.order, s, fn id, s ->
      a = s.attempts[id]
      if a.pid == nil and a.cleanup == nil, do: close(s, id, :never_registered, :none), else: s
    end)
  end

  defp close(s, id, cleanup, claim) do
    # Only the current attempt's own request: closing an unopened backup must
    # not abandon the primary's reservation or authorize.
    s =
      if match?(%{id: ^id}, s.grant),
        do: drop_grant_request(s, {:cancel, :closed}),
        else: s

    a = s.attempts[id]
    if a.deadline, do: Process.cancel_timer(elem(a.deadline, 0))

    charge =
      cond do
        cleanup == :never_registered -> :none
        cleanup == :ack and not a.dispatched -> claim
        true -> :possible
      end

    s
    |> put(id, %{a | cleanup: cleanup, charge: charge, deadline: nil, mon: nil})
    |> emit({:attempt_closed, id, %{cleanup: cleanup, charge: charge}})
    |> trace({:attempt_closed, id, cleanup, charge})
  end

  defp after_close(s, id, winner_reason) do
    # After terminal authorization the winner is expected to close; only the
    # requester's write result (or its loss) decides the outcome then.
    s =
      if id == s.winner and s.terminal == nil,
        do: set_outcome(s, ended(s, winner_reason)),
        else: s

    check_no_winner(s)
  end

  defp check_no_winner(s) do
    if s.phase == :open and (all_closed?(s) or grant_attempt_closed?(s)),
      do: set_outcome(s, {:failed, :no_winner}),
      else: s
  end

  # Coordinator grant: only the current attempt can win. An accepted refusal
  # moves the grant to the backup before this is asked, so a backup that was
  # not opened never keeps the request alive.
  defp grant_attempt_closed?(%{grant: %{id: id}} = s), do: s.attempts[id].cleanup != nil
  defp grant_attempt_closed?(_), do: false

  defp ended(%{phase: :committed}, reason), do: {:incomplete, reason}
  defp ended(_s, reason), do: {:failed, reason}

  defp all_closed?(s), do: Enum.all?(s.attempts, fn {_, a} -> a.cleanup != nil end)

  defp finalize(s) do
    if s.outcome != nil and all_closed?(s),
      do: {:stop, :normal, close_report(s)},
      else: {:noreply, s}
  end

  defp reply_finalize(reply, s) do
    if s.outcome != nil and all_closed?(s),
      do: {:stop, :normal, reply, close_report(s)},
      else: {:reply, reply, s}
  end

  defp close_report(s) do
    report = report(s)
    send(s.requester, {@tag, self(), {:closed, report}})
    s |> emit({:closed, report}) |> trace({:closed, report})
  end

  defp report(s) do
    %{
      outcome: s.outcome,
      winner: s.winner,
      committed: s.phase == :committed,
      terminal: terminal_state(s),
      authority: s.authority_state,
      authorization: s.authorization,
      observer: s.observer_state,
      attempts:
        Map.new(s.attempts, fn {id, a} ->
          {id, %{cleanup: a.cleanup, charge: a.charge, ready: a.ready}}
        end),
      possible_charges: for(id <- s.order, s.attempts[id].charge == :possible, do: id),
      unreported: Enum.reverse(s.unreported)
    }
    |> with_grant_phase(s)
    |> with_receipts(s)
  end

  # Outward views carry only the grant phase: never the token, the op id or
  # a raw authority reply. Absent by default, so default shapes are unchanged.
  defp with_grant_phase(map, %{grant: nil}), do: map
  defp with_grant_phase(map, %{grant: g}), do: Map.put(map, :grant, g.phase)

  # ── Coordinator grant (opt-in, see moduledoc) ────────────────────────────

  defp valid_grant_opt?(nil, _admission, _ids, _deadline), do: true

  defp valid_grant_opt?({:one_primary, units}, admission, ids, deadline),
    do:
      is_integer(units) and units > 0 and admission != nil and is_integer(deadline) and
        ids == [:primary]

  defp valid_grant_opt?({:refusal_backup, units}, admission, ids, deadline),
    do:
      is_integer(units) and units > 0 and admission != nil and is_integer(deadline) and
        ids == [:primary, :backup]

  defp valid_grant_opt?(_, _, _, _), do: false

  defp valid_retry_opt?([], _grant), do: true

  defp valid_retry_opt?(classes, {:refusal_backup, _units}) when is_list(classes),
    do: classes -- @retry_classes == []

  defp valid_retry_opt?(_, _), do: false

  defp new_grant(nil, _ids), do: nil

  # id is the current attempt (the first one; an accepted refusal or a retry
  # moves it to the backup). gid is the private token; req/from the one
  # outstanding request and the one reply owed for it. Only `phase` is ever
  # shown outside.
  defp new_grant({_mode, units}, [id | _]),
    do: %{id: id, units: units, phase: :idle, gid: nil, req: nil, from: nil}

  defp put_grant(s, kv), do: %{s | grant: Map.merge(s.grant, Map.new(kv))}

  # First attach of the primary: register it, then reserve with exactly its
  # pid as owner. The attach reply waits for the authority's reply.
  defp grant_attach(s, id, a, {pid, _} = from, deadline) do
    cond do
      deadline != s.terminal_deadline ->
        {:reply, {:error, :deadline_required}, s}

      past_deadline?(s) ->
        # Not registered. The outcome the deadline timer would record is
        # recorded now (closing the attempt :never_registered), so no later
        # acknowledgement of the unregistered id can turn it into :no_winner.
        s
        |> trace({:grant_deadline, id, s.grant.phase})
        |> then(&set_outcome(&1, ended(&1, :dispatch_deadline)))
        |> then(&reply_finalize({:cancel, :dispatch_deadline}, &1))

      true ->
        s = put(s, id, %{a | pid: pid, mon: Process.monitor(pid)})
        op = {__MODULE__, make_ref()}
        req = Telelem.Admission.Authority.send_reserve(s.authority, op, pid, s.grant.units)
        s = put_grant(s, phase: :reserving, req: req, from: from)
        {:noreply, s |> trace({:attached, id}) |> trace({:grant, id, :reserving})}
    end
  end

  # After the attempt's connect: authorize the reserved grant, once.
  defp grant_dispatch(%{grant: g} = s, id, from, deadline) do
    case g.phase do
      :reserved when deadline != s.terminal_deadline ->
        {:reply, {:error, :deadline_required}, s}

      :reserved ->
        if past_deadline?(s) do
          s
          |> trace({:grant_deadline, id, :reserved})
          |> set_outcome(ended(s, :dispatch_deadline))
          |> then(&reply_finalize({:cancel, :dispatch_deadline}, &1))
        else
          req = Telelem.Admission.Authority.send_authorize(s.authority, g.gid)
          s = put_grant(s, phase: :authorizing, req: req, from: from)
          {:noreply, trace(s, {:grant, id, :authorizing})}
        end

      :authorized ->
        # At most one permission per attempt.
        {:reply, {:error, :duplicate}, s}

      phase when phase in [:reserving, :authorizing] ->
        {:reply, {:error, :pending}, s}

      _ ->
        {:reply, {:cancel, :ended}, s}
    end
  end

  # The fresh reply to the one outstanding request. Release is the reply
  # itself, sent right after the clock check; trace and events follow it.
  defp grant_reply(reply, %{grant: g} = s) do
    s = put_grant(s, req: nil, from: nil)
    a = s.attempts[g.id]
    live = s.outcome == nil and a.cancelled == nil and a.cleanup == nil

    case {g.phase, reply} do
      {:reserving, {:ok, gid}} when live ->
        if past_deadline?(s) do
          grant_refused(s, g, :dispatch_deadline)
        else
          GenServer.reply(g.from, :ok)

          {:noreply,
           s |> put_grant(phase: :reserved, gid: gid) |> trace({:grant, g.id, :reserved})}
        end

      {:authorizing, {:ok, gid}} when live and gid == g.gid ->
        if past_deadline?(s) do
          grant_refused(s, g, :dispatch_deadline)
        else
          GenServer.reply(g.from, :ok)
          # Dispatch evidence right after the one permission, before anything
          # else (the permission bit is set first; publication never gates it).
          s = s |> receipt_permitted() |> receipt(:dispatch)
          send(s.requester, {@tag, self(), {:permitted, g.id}})

          {:noreply,
           s
           |> put(g.id, %{a | dispatched: true})
           |> put_grant(phase: :authorized)
           |> trace({:dispatch_boundary, g.id})
           |> trace({:grant, g.id, :authorized})}
        end

      _ ->
        # Not a permission (refusal, duplicate, other token). No retry,
        # refund or successor: the request ends.
        grant_refused(s, g, :admission_refused)
    end
  end

  # ── The attempt's own report of its end (refused/2, failed/3) ────────────

  # Only the registered process, and once: the report closes the attempt.
  defp attempt_reports(s, id, pid, accept) do
    case owned(s, id, pid) do
      {:error, _} = e ->
        {:reply, e, s}

      {:ok, %{cleanup: c}} when c != nil ->
        {:reply, {:error, :duplicate}, trace(s, {:duplicate_cleanup, id})}

      {:ok, a} ->
        Process.demonitor(a.mon, [:flush])
        reply_finalize(:ok, accept.(a))
    end
  end

  defp report_closes(s, id), do: s |> close(id, :ack, :none) |> after_close(id, :winner_closed)

  # ── Retry (see "Retry after another failure" in the moduledoc) ───────────

  # The whole decision about a second send, asked once the reporting attempt is closed.
  # attempt_reports/4 has already checked that the report comes from the registered
  # attempt, which had not closed before.
  defp retry?(s, class) do
    # In this order: the request allows this class. The one backup is still free. The
    # claim fits what the coordinator permitted. The deadline has not passed.
    # An election (the first output), an outcome and so a cancel each close a backup
    # that nobody attached, so the second check stands for those too.
    class in s.retry_on and
      backup_waiting?(s) and
      permission_fits?(s.grant.phase, class) and
      not past_deadline?(s)
  end

  # An upstream can refuse only a request that it may have got. While a request to the
  # authority is out, no attempt can report: it is waiting for that reply.
  defp permission_fits?(:authorized, _class), do: true
  defp permission_fits?(:reserved, class), do: class == :attempt_failed
  defp permission_fits?(_phase, _class), do: false

  # Evidence first, then the backup, in the step that decided it. No callback runs here.
  defp retry(s, id, class) do
    s
    |> receipt(class)
    |> trace({:attempt_retried, id, class})
    |> open_backup()
  end

  # ── Refusal (see "Refusal report" in the moduledoc) ──────────────────────

  # The coordinator's own proof that this attempt sent nothing: its grant is
  # the current one and still only reserved. The phase leaves :reserved in the
  # step that sends the authorize, and never returns to it for this attempt,
  # so no permission was released and none can be. The rest keeps a refusal
  # that lost to a cancel or an outcome from recording anything after it.
  defp refusal_proved?(%{grant: %{id: id, phase: :reserved, req: nil}} = s, id, a),
    do: s.phase == :open and s.outcome == nil and a.cancelled == nil and not a.dispatched

  defp refusal_proved?(_s, _id, _a), do: false

  # Evidence first, then the close, then at most one backup.
  defp accept_refusal(s, id) do
    s =
      s
      |> receipt(:connect_refused)
      |> trace({:attempt_refused, id})
      |> close(id, :ack, :none)

    cond do
      # No backup configured, this was the backup, or it is already closed.
      not backup_waiting?(s) -> after_close(s, id, :winner_closed)
      past_deadline?(s) -> set_outcome(s, ended(s, :dispatch_deadline))
      true -> open_backup(s)
    end
  end

  # Asked only for a report of an attempt that was still open. The backup is opened by
  # the end of the primary, so then an opened one has attached: it is what reports.
  defp backup_waiting?(s), do: match?(%{pid: nil, cleanup: nil}, s.attempts[:backup])

  # The cancel is sent before the backup can attach, so before its reserve:
  # one sender, so the authority handles them in that order. The ledger refunds
  # a grant that was never authorized; of an authorized one it frees only the
  # slot. The reply is abandoned: if the authority is gone its :DOWN ends the
  # request.
  defp open_backup(%{grant: g} = s) do
    req = Telelem.Admission.Authority.send_cancel(s.authority, g.gid)
    _ = :gen_server.receive_response(req, 0)
    s = put_grant(s, id: :backup, phase: :idle, gid: nil)
    send(s.requester, {@tag, self(), {:fallback, :backup}})
    trace(s, {:fallback, :backup})
  end

  defp grant_refused(s, g, reason) do
    GenServer.reply(g.from, {:cancel, reason})

    s
    |> put_grant(phase: :refused)
    |> trace({:grant, g.id, {:refused, reason}})
    |> set_outcome(ended(s, reason))
    |> finalize()
  end

  # The request monitor saw the pinned authority exit with no reply. The
  # authority's own monitor is flushed so the loss is handled exactly once.
  defp grant_authority_down(reason, %{grant: g} = s) do
    Process.demonitor(s.authority_mon, [:flush])
    GenServer.reply(g.from, {:cancel, {:authority_down, reason}})

    s =
      %{s | authority_mon: nil}
      |> put_grant(req: nil, from: nil, phase: :abandoned)
      |> trace({:grant, g.id, {:abandoned, g.phase}})

    finalize(authority_lost(s, reason, s.phase))
  end

  # Documented abandonment: receive_response/2 with timeout 0 demonitors
  # (flushing a queued :DOWN, deactivating the reply alias) and takes a reply
  # already queued. Whatever it returns is discarded: the authority may still
  # apply the request, and the ledger, not this coordinator, says what it holds.
  defp drop_grant_request(%{grant: %{req: req} = g} = s, reply) when req != nil do
    _ = :gen_server.receive_response(req, 0)
    GenServer.reply(g.from, reply)

    s
    |> put_grant(req: nil, from: nil, phase: :abandoned)
    |> trace({:grant, g.id, {:abandoned, g.phase}})
  end

  defp drop_grant_request(s, _reply), do: s

  # Coordinator grant: hand the marker (and, by default, the outcome) to the
  # requester first, then answer the winner; events only after both.
  defp release_terminal(s, p) do
    me = self()

    if s.terminal_ack do
      send(s.requester, {@tag, me, {:terminal, p.marker, s.terminal_deadline}})
    else
      send(s.requester, {@tag, me, {:data, p.marker}})
      send(s.requester, {@tag, me, {:done, p.terminal}})
    end

    send(p.caller, {@tag, me, {:terminal_decision, p.tag, :ok}})

    s =
      %{s | pending: nil, terminal: {:authorized, p.terminal}}
      |> commit(p.id)
      |> trace({:terminal_authorized, p.id, p.terminal})

    if s.terminal_ack do
      %{s | downstream: :unconfirmed} |> emit({:upstream_complete, p.id}) |> arm_deadline(p.id)
    else
      %{s | downstream: :not_tracked} |> record_outcome({:done, p.terminal})
    end
  end

  # ── Receipts (opt-in, see moduledoc) ─────────────────────────────────────

  @doc """
  Projects the receipt metadata the coordinator may hold from one prepared
  request: `%{tenant_id, request_id, route_rev, deployment_id, mode}`, with
  `request_id` the gateway-generated id and `deployment_id` the plan's
  primary; plus `backup_deployment_id` only if the plan has a backup. The
  body, target, principal subject and deadlines are not part of it. Returns
  `{:error, :invalid_prepared}` if the plan does not belong to the pinned
  revision, or has a backup the revision does not allow.
  """
  @spec receipt_meta(Telelem.Serve.Ingress.Prepared.t()) ::
          {:ok, map()} | {:error, :invalid_prepared}
  def receipt_meta(%Telelem.Serve.Ingress.Prepared{} = p) do
    with %Telelem.Route.Revision{} = rev <- p.revision,
         %Telelem.Route.Plan{} = plan <- p.plan,
         true <-
           plan.rev == rev.rev and plan.digest == rev.digest and p.route_id == rev.route_id and
             plan.primary in rev.deployments,
         true <- plan_backup?(plan, rev),
         meta =
           with_backup(
             %{
               tenant_id: p.tenant_id,
               request_id: p.gateway_id,
               route_rev: rev.rev,
               deployment_id: plan.primary,
               mode: p.mode
             },
             plan.backup
           ),
         true <- valid_meta?(meta) do
      {:ok, meta}
    else
      _ -> {:error, :invalid_prepared}
    end
  end

  def receipt_meta(_), do: {:error, :invalid_prepared}

  defp plan_backup?(%{backup: :none}, _rev), do: true

  defp plan_backup?(plan, rev),
    do:
      plan.backup in rev.deployments and plan.max_attempts == 2 and rev.max_attempts == 2 and
        rev.fallback_on_refusal

  defp with_backup(meta, :none), do: meta
  defp with_backup(meta, id), do: Map.put(meta, :backup_deployment_id, id)

  @int64_max 0x7FFFFFFFFFFFFFFF

  # `[store:, producer:, store_mode:, meta:]` (keyword list or map, exactly
  # these keys). Shape only; the binding is checked once, in open_receipts/2.
  # Every check is contained: a malformed option is :error, never a crash.
  defp receipts_config(opt) do
    opt = if is_list(opt) and Keyword.keyword?(opt), do: Map.new(opt), else: opt

    with %{} <- opt,
         false <- is_struct(opt),
         [:meta, :producer, :store, :store_mode] <- opt |> Map.keys() |> Enum.sort(),
         %{store: store, producer: %Telelem.Receipts.Producer{} = p, store_mode: mode, meta: meta} <-
           opt,
         true <- is_pid(store) and node(store) == node(),
         true <- mode in [:sandbox, :serving] and valid_meta?(meta) and meta.mode == mode do
      %{store: store, producer: p, meta: meta}
    else
      _ -> :error
    end
  catch
    _, _ -> :error
  end

  defp valid_meta?(%{} = m) when not is_struct(m) do
    {backup, base} = Map.pop(m, :backup_deployment_id)

    Enum.sort(Map.keys(base)) == [:deployment_id, :mode, :request_id, :route_rev, :tenant_id] and
      (not is_map_key(m, :backup_deployment_id) or
         (Telelem.Receipts.Event.valid_id?(backup) and backup != m.deployment_id)) and
      Telelem.Receipts.Event.valid_id?(m.tenant_id) and
      Telelem.Receipts.Event.valid_id?(m.request_id) and
      Telelem.Receipts.Event.valid_id?(m.deployment_id) and is_integer(m.route_rev) and
      m.route_rev > 0 and m.route_rev <= @int64_max and m.mode in [:sandbox, :serving]
  end

  defp valid_meta?(_), do: false

  # Asked after the grant option was validated. The backup's deployment is
  # named exactly when a backup is possible.
  defp receipts_allowed?(nil, _grant, _ack), do: true

  defp receipts_allowed?(%{meta: meta}, {mode, _units}, true),
    do: is_map_key(meta, :backup_deployment_id) == (mode == :refusal_backup)

  defp receipts_allowed?(_cfg, _grant, _ack), do: false

  # The handle must be exactly the canonical producer of the pinned store
  # (ETS reads only, see Producer.binding/2), and that store's actual mode
  # and limits (not the handle's fields) must be the request's mode and
  # within the contract §2 ceilings.
  # The expected store is the trusted `store:` pin, never the handle.
  defp receipts_bound?(p, store, mode) do
    case Telelem.Receipts.Producer.binding(p, store) do
      {:ok, %{mode: ^mode, limits: l}} -> Telelem.Receipts.Producer.within_ceilings?(l)
      _ -> false
    end
  end

  defp open_receipts(s, nil), do: {:ok, s}

  # Checks the binding once, then opens exactly one writer per coordinator,
  # owned by this process; ingress is its sequence one. Nothing waits on or
  # calls the store in between. A failed binding is :error (init stops).
  defp open_receipts(s, %{producer: p, store: store, meta: m} = cfg) do
    if receipts_bound?(p, store, m.mode) do
      {:ok, %{s | receipts: prepare_receipts(cfg)} |> receipt(:ingress)}
    else
      :error
    end
  end

  # Opens the writer (owned by this process; a pure struct, nothing is
  # published or sent). The caller publishes ingress.
  defp prepare_receipts(%{producer: p, meta: m}) do
    r =
      case Telelem.Receipts.Writer.open(p, m.tenant_id, m.request_id) do
        {:ok, w} ->
          %{
            writer: w,
            route_rev: m.route_rev,
            deployment_id: m.deployment_id,
            backup_deployment_id: Map.get(m, :backup_deployment_id),
            state: :recording
          }

        {:error, _} ->
          %{
            writer: nil,
            route_rev: nil,
            deployment_id: nil,
            backup_deployment_id: nil,
            state: :disabled
          }
      end

    Map.merge(r, %{permitted: false, terminal: false})
  end

  # The permission bit: set when an attempt's dispatch permission is released,
  # never cleared. It alone decides exposure of later request-level events, and
  # of the primary's upstream_refused or attempt_failed (it is then the primary's).
  defp receipt_permitted(%{receipts: nil} = s), do: s
  defp receipt_permitted(%{receipts: r} = s), do: %{s | receipts: %{r | permitted: true}}

  defp stop_receipts(%{receipts: nil} = s), do: s

  defp stop_receipts(%{receipts: r} = s),
    do: %{s | receipts: %{r | state: :disabled, writer: nil}}

  defp receipt(s, kind, outcome \\ :none)

  defp receipt(%{receipts: %{state: :recording} = r} = s, kind, outcome) do
    if kind == :terminal and r.terminal do
      s
    else
      publish_receipt(s, r, kind, outcome)
    end
  end

  defp receipt(s, _kind, _outcome), do: s

  # One synchronous, non-waiting publication. Every normal result (ok,
  # dropped, rejected) keeps the advanced writer, so a lost record leaves a
  # sequence gap and is declared by later records. Anything raised disables
  # this request's evidence for good: no later record, in particular no
  # terminal, so the receipt cannot read complete. Never affects the request.
  defp publish_receipt(s, r, kind, outcome) do
    {tenant, request} = r.writer.key

    {attempt, deployment} =
      if kind in [:dispatch, :connect_refused, :commit | @retry_classes],
        do: receipt_lane(s, r),
        else: {0, :none}

    exposure =
      cond do
        kind in [:dispatch, :commit] -> :possible
        kind in [:ingress, :connect_refused] -> :none
        r.permitted -> :possible
        true -> :none
      end

    event = %{
      tenant_id: tenant,
      request_id: request,
      route_rev: r.route_rev,
      attempt: attempt,
      deployment_id: deployment,
      at_ms: System.monotonic_time(:millisecond),
      kind: kind,
      outcome: outcome,
      exposure: exposure
    }

    r = if kind == :terminal, do: %{r | terminal: true}, else: r

    {r, result} =
      try do
        {result, w} = Telelem.Receipts.Writer.record(r.writer, event)
        {%{r | writer: w}, receipt_result(result)}
      catch
        _, _ -> {%{r | writer: nil, state: :disabled}, :fault}
      end

    trace(%{s | receipts: r}, {:receipt, kind, result})
  end

  # The current attempt: only it can be refused, fail, dispatch or commit.
  defp receipt_lane(%{grant: %{id: :backup}}, r), do: {2, r.backup_deployment_id}
  defp receipt_lane(_s, r), do: {1, r.deployment_id}

  # Fixed terms only; nothing from the event or the store. Any other result
  # raises inside publish_receipt/4's try and disables evidence as a fault.
  defp receipt_result(:ok), do: :ok
  defp receipt_result({:dropped, reason}) when reason in [:overflow, :store_down], do: :dropped
  defp receipt_result({:rejected, _}), do: :rejected

  defp with_receipts(map, %{receipts: nil}), do: map
  defp with_receipts(map, %{receipts: r}), do: Map.put(map, :receipts, r.state)

  # ── Diagnostics (OTP format_status/1, see moduledoc) ─────────────────────

  @calls [
    :attach,
    :begin_dispatch,
    :ready,
    :transfer,
    :finish,
    :terminal_written,
    :cleaned,
    :refused,
    :failed,
    :cancel,
    :status,
    :activate
  ]
  @phases [:open, :elected, :committed]
  @grant_phases [:idle, :reserving, :reserved, :authorizing, :authorized, :refused, :abandoned]
  @reason_atoms [
    :normal,
    :shutdown,
    :kill,
    :killed,
    :noproc,
    :noconnection,
    :timeout,
    :function_clause,
    :undef,
    :badarg,
    :badarith,
    :system_limit
  ]
  @reason_tags [
    :shutdown,
    :timeout,
    :noproc,
    :badmatch,
    :case_clause,
    :try_clause,
    :with_clause,
    :badkey,
    :badmap,
    :bad_return_value,
    :nocatch
  ]
  @log_tags [:in, :out, :noreply, :continue, :code_change, :postpone, :consume, :enter]

  @impl true
  # Total allowlist projection with exactly the keys OTP passed (gen merges
  # the result over the raw map, so an omitted key would stay raw, and an
  # extra key or a crash leaves message/reason/log raw). Unknown keys and
  # unknown values become fixed atoms; nothing from the state, a message or
  # a reason is copied, only fixed categories, booleans and counts.
  def format_status(status) when is_map(status) do
    Map.new(status, fn {k, v} -> {k, status_view(k, v)} end)
  catch
    _, _ -> Map.new(status, fn {k, _} -> {k, if(k == :log, do: [], else: :redacted)} end)
  end

  def format_status(_status), do: %{}

  defp status_view(:state, s), do: state_view(s)
  defp status_view(:message, m), do: message_view(m)
  defp status_view(:reason, r), do: reason_view(r)
  defp status_view(:log, l), do: log_view(l)
  defp status_view(_key, _v), do: :redacted

  defp state_view(%{attempts: attempts} = s) when is_map(attempts) do
    as = Map.values(attempts)

    %{
      phase: pick(Map.get(s, :phase), @phases),
      winner?: Map.get(s, :winner) != nil,
      outcome: outcome_kind(Map.get(s, :outcome)),
      terminal: terminal_view(Map.get(s, :terminal), Map.get(s, :downstream)),
      terminal_ack?: Map.get(s, :terminal_ack) == true,
      terminal_deadline?: is_integer(Map.get(s, :terminal_deadline)),
      terminal_pending?: Map.get(s, :pending) != nil,
      authority: pick(Map.get(s, :authority_state), [:up, :lost, :none]),
      authorization: pick(Map.get(s, :authorization), [:admission, :fence_only, :none]),
      observer: pick(Map.get(s, :observer_state), [:up, :lost, :none]),
      unreported: count_list(Map.get(s, :unreported)),
      attempts: %{
        total: length(as),
        attached: Enum.count(as, &match?(%{pid: p} when is_pid(p), &1)),
        dispatched: Enum.count(as, &match?(%{dispatched: true}, &1)),
        ready: Enum.count(as, &match?(%{ready: true}, &1)),
        cancelled: Enum.count(as, &match?(%{cancelled: c} when c != nil, &1)),
        closed: Enum.count(as, &match?(%{cleanup: c} when c != nil, &1)),
        possible: Enum.count(as, &match?(%{charge: :possible}, &1))
      },
      grant: grant_view(Map.get(s, :grant)),
      receipts: receipts_view(Map.get(s, :receipts))
    }
    |> activation_view(Map.get(s, :activation))
  end

  defp state_view(_), do: :redacted

  defp pick(v, allowed), do: if(v in allowed, do: v, else: :other)

  defp count_list(l) when is_list(l), do: length(l)
  defp count_list(_), do: 0

  defp outcome_kind(nil), do: nil
  defp outcome_kind({k, _}) when k in [:done, :incomplete, :failed], do: k
  defp outcome_kind(_), do: :other

  defp terminal_view(nil, _), do: nil

  defp terminal_view({:authorized, _}, d),
    do: %{upstream: :complete, downstream: downstream_kind(d)}

  defp terminal_view(_, _), do: :other

  defp downstream_kind(d) when d in [nil, :unconfirmed, :written, :not_tracked], do: d
  defp downstream_kind({:error, _}), do: :error
  defp downstream_kind(_), do: :other

  defp grant_view(nil), do: nil

  defp grant_view(%{} = g),
    do: %{phase: pick(Map.get(g, :phase), @grant_phases), request?: Map.get(g, :req) != nil}

  defp grant_view(_), do: :other

  defp receipts_view(nil), do: nil

  defp receipts_view(%{} = r),
    do: %{
      state: pick(Map.get(r, :state), [:recording, :disabled]),
      permitted?: Map.get(r, :permitted) == true,
      terminal?: Map.get(r, :terminal) == true
    }

  defp receipts_view(_), do: :other

  # Only with activation_limit (absent otherwise, so default views keep their
  # exact keys): its category, never the limit or the receipt configuration.
  defp activation_view(map, nil), do: map

  defp activation_view(map, %{} = a),
    do: Map.put(map, :activation, pick(Map.get(a, :state), [:inactive, :active]))

  defp activation_view(map, _), do: Map.put(map, :activation, :other)

  defp message_view({:"$gen_call", _from, req}), do: {:call, request_kind(req)}
  defp message_view({:"$gen_cast", _}), do: {:cast, :other}
  defp message_view({:system, _from, _req}), do: :system
  defp message_view({:EXIT, _, _}), do: :exit
  defp message_view({:DOWN, _, _, _, _}), do: :down
  defp message_view({:telelem_terminal_grant, _, _, _}), do: :terminal_grant
  defp message_view({:terminal_deadline, _}), do: :terminal_deadline
  defp message_view({:register_deadline, _}), do: :register_deadline
  defp message_view({:cleanup_deadline, _, _}), do: :cleanup_deadline
  defp message_view({:activation_expiry, _}), do: :activation_expiry
  defp message_view(_), do: :other

  defp request_kind(req) when req in @calls, do: req

  defp request_kind(req) when is_tuple(req) and tuple_size(req) > 0 and elem(req, 0) in @calls,
    do: elem(req, 0)

  defp request_kind(_), do: :other

  defp reason_view(r) when r in @reason_atoms, do: r
  defp reason_view(%{__exception__: true}), do: :exception
  defp reason_view({tag, _}) when tag in @reason_tags, do: {tag, :redacted}
  defp reason_view(_), do: :other

  # Keeps the number of logged events and their sys tag only.
  defp log_view(log) when is_list(log), do: Enum.map(log, &log_event/1)
  defp log_view(_), do: []

  defp log_event(e) when is_tuple(e) and tuple_size(e) > 0 and elem(e, 0) in @log_tags,
    do: {elem(e, 0), :redacted}

  defp log_event(_), do: :redacted

  # ── Helpers ──────────────────────────────────────────────────────────────

  defp owned(s, id, pid) do
    case Map.fetch(s.attempts, id) do
      :error -> {:error, :unknown_attempt}
      {:ok, %{pid: ^pid} = a} -> {:ok, a}
      {:ok, _} -> {:error, :not_attached}
    end
  end

  defp accepting_winner(s, pid) do
    w = s.winner && s.attempts[s.winner]

    cond do
      w == nil or w.pid != pid ->
        {:error, :not_winner}

      s.outcome != nil or s.terminal != nil or w.cancelled != nil or w.cleanup != nil ->
        {:error, :cancelled}

      s.grant != nil and s.grant.phase != :authorized ->
        # Unreachable through ready/2; kept so no path can skip the grant.
        {:error, :not_permitted}

      s.pending != nil ->
        # Nothing may follow a requested terminal, not even another finish.
        {:error, :terminal_pending}

      true ->
        {:ok, s.winner}
    end
  end

  defp put(s, id, a), do: %{s | attempts: Map.put(s.attempts, id, a)}

  defp emit(%{observer_state: :none} = s, _ev), do: s
  defp emit(%{observer_state: :lost} = s, ev), do: %{s | unreported: [ev | s.unreported]}

  defp emit(s, ev) do
    s.on_event.(ev)
    s
  catch
    kind, reason -> %{s | unreported: [{ev, {:on_event_failed, kind, reason}} | s.unreported]}
  end

  defp trace(%{trace: nil} = s, _ev), do: s

  defp trace(s, ev) do
    send(s.trace, {@trace_tag, self(), ev})
    s
  end
end
