defmodule Telelem.Serve.Primary.Config do
  @moduledoc """
  Trusted, validated primary composition configuration. Build only with
  `Telelem.Serve.Primary.config/1`; `start/4` re-checks the struct's shape
  only. `Inspect` shows only the numeric policy fields.
  """

  @enforce_keys [
    :ingress,
    :authority,
    :store,
    :producer,
    :tree,
    :units,
    :limits,
    :coordinator_ms,
    :grace_ms,
    :activation_ms
  ]
  @derive {Inspect, only: [:units, :coordinator_ms, :grace_ms, :activation_ms]}
  defstruct @enforce_keys ++ [holder: nil, bodies: nil]

  @type t :: %__MODULE__{
          ingress: Telelem.Serve.Ingress.Config.t(),
          authority: pid() | Telelem.Instance.t(),
          store: pid(),
          producer: Telelem.Receipts.Producer.t(),
          tree: Telelem.Serve.Tree.Pins.t(),
          units: pos_integer(),
          limits: Telelem.Wire.Limits.t(),
          coordinator_ms: pos_integer(),
          grace_ms: pos_integer(),
          activation_ms: pos_integer(),
          holder: pid() | nil,
          bodies: pid() | nil
        }
end

defmodule Telelem.Serve.Primary.Backup do
  @moduledoc """
  The one prepared, not started backup attempt of a request whose plan has a
  backup. Opaque: only `Telelem.Serve.Primary.launch_backup/1` uses it, in the
  requester process, after the coordinator's `{:fallback, :backup}`.

  Built and validated by `Telelem.Serve.Primary.start/4` before any process
  exists. `guard_opts` holds the exact launch, so (unlike the rest of the
  handle) it contains the request body and the backup target pinned by
  Ingress; `Inspect` shows only the deployment id.
  """
  @enforce_keys [:deployment_id, :guards, :deadline_ms, :guard_opts]
  @derive {Inspect, only: [:deployment_id]}
  defstruct @enforce_keys

  @type t :: %__MODULE__{
          deployment_id: String.t(),
          guards: pid(),
          deadline_ms: integer(),
          guard_opts: keyword()
        }
end

defmodule Telelem.Serve.Primary.Handle do
  @moduledoc """
  What a successful `Telelem.Serve.Primary.start/4` returns: identities only.

    * `request_id`: the gateway-generated opaque id (receipt lookup key).
    * `handoff`: the active coordinator pid (a child of the pinned
      `:coordinators` branch); the caller is its requester.
    * `guard`, `owner`, `witness`, `ref`: exactly the `Telelem.Wire.OwnerGuard`
      handle (the guard is a child of the pinned `:guards` branch). Observer
      reports carry `ref`; controller messages carry `owner`.
    * `deadline_ms`: the one pinned system deadline `D`.
    * `backup`: `nil`, or the prepared `Telelem.Serve.Primary.Backup` when the
      plan has a backup. Nothing of it is started.
    * `ticket`: the request's `Telelem.Serve.Switch` ticket, or `nil`. From here on
      its one verdict is the caller's to report.

  No body, authentication input, principal or target, except inside `backup`
  (see there; not shown by `Inspect`). Success means only
  that the coordinator's activation was confirmed and the one GO was sent to
  `owner`, never that anything was admitted, dialed or served.
  """
  @enforce_keys [:request_id, :handoff, :guard, :owner, :witness, :ref, :deadline_ms]
  defstruct @enforce_keys ++ [backup: nil, ticket: nil]

  @type t :: %__MODULE__{
          request_id: String.t(),
          handoff: pid(),
          guard: pid(),
          owner: pid(),
          witness: pid(),
          ref: reference(),
          deadline_ms: integer(),
          backup: Telelem.Serve.Primary.Backup.t() | nil,
          ticket: Telelem.Serve.Switch.ticket() | nil
        }
end

defmodule Telelem.Serve.Primary do
  @moduledoc """
  W2c: listener-free composition of one primary attempt on a
  `Telelem.Serve.Tree`. One `Telelem.Serve.Ingress` preparation, one
  coordinator started and activated by `Telelem.Serve.CoordinatorStart` on
  the pinned `:coordinators` branch (`coordinator_grant`, `terminal_ack`,
  receipts), and one guarded `Telelem.Wire.Upstream` owner launched by
  `Telelem.Wire.OwnerGuard` on the pinned `:guards` branch. It opens no
  socket itself, starts no listener, retries nothing, kills nothing and never
  selects or decides a second attempt (see "Backup").

      config(opts) -> {:ok, Config} | {:error, {:invalid, field}}
      start(config, auth_input, body_reader, opts \\\\ []) -> {:ok, Handle} | {:error, reason}
      launch_backup(handle.backup) -> {:ok, owner} | {:error, launch_why}

  `start/4` must run in the **requester** process (the downstream owner): it
  becomes the coordinator's requester and the guard monitors it. After
  `{:ok, handle}` the caller runs the requester side of the `Telelem.Handoff`
  protocol (`{:telelem_handoff, handle.handoff, msg}`, `terminal_written/2`,
  credit to the elected attempt's owner); nothing here does that.

  ## Backup (only for a plan with one)

  Ingress returns a plan with a backup only when its trusted configuration
  accepts two-attempt revisions (`max_attempts: 2`). `start/4` then:

    * starts the coordinator with `coordinator_grant: {:refusal_backup,
      units}`, `retry_on: [:upstream_refused]` and the receipt metadata naming
      both deployments. So the backup opens after a refused connect, and after a
      complete 429 or 503 (`Telelem.Wire.Upstream`, "A refusal"). For a revision with
      `retry_failures`, `:attempt_failed` is in that list too, so also after any other
      failure before any output reaches the client (the same module, "Other failures"). **In all cases but the
      refused connect both deployments can get the request**, once each;
    * preflights a second payload, `id: :backup`, equal to the primary's
      except for its target: Ingress's pinned `backup_target`. Each payload is
      built only if its target's `deployment_id` is exactly the one the
      receipt metadata names for that attempt, else `{:preflight,
      :upstream}`, with nothing started. So the backup dials the same plan's
      `backup_deployment_id`, and nothing is resolved again later;
    * returns it, not started, as `handle.backup`.

  `launch_backup/1` runs **one** `OwnerGuard.start(pins.guards, opts)` with
  that payload, in the requester process and with the same pins, `D` and
  budgets. Call it at most once, only on the coordinator's
  `{:fallback, :backup}`; the coordinator refuses a backup it did not open.
  It submits no cancel: after an error that is the caller's. `{:error, why}`
  is `:deadline_exceeded` or one of the `:launch` reasons below; only
  `:unconfirmed` leaves open whether a GO was sent.

  **It blocks the requester**, at most until `A = min(now + activation_ms,
  D)` (a clock check, as every bound here). `Telelem.Serve.Requester` states
  what that means for noticing a client disconnect.

  ## Trusted setup (`config/1`, once)

  Everything is pinned once, at setup, independently of any request:

    * `:ingress`: a `Telelem.Serve.Ingress.Config` whose clock is
      `{Telelem.Instance.SystemClock, _}`, so the prepared deadline is in the
      `System.monotonic_time(:millisecond)` domain that `Handoff`,
      `CoordinatorStart`, `OwnerGuard` and `Upstream` use. Any other clock is
      `{:invalid, :ingress_clock}`.
    * `:authority`: one of two forms, both checked here:
        * the pid of a live local `Telelem.Admission.Authority` (checked by its
          initial call). Never re-resolved: once it exits, every later request
          is refused;
        * the `Telelem.Instance` handle of a live local instance whose current
          authority passes the same check. See "Authority successor".
    * `:store`: the pid of a live local `Telelem.Receipts.Store` (initial call
      checked first). The producer handle is resolved here, once, with
      `Store.producer/1` (a 5 s `GenServer.call`: a busy store delays setup,
      never a request) and accepted only if `Producer.binding/2` confirms it
      is that store's canonical handle, with actual mode `:sandbox` and
      limits within the §2 ceilings (`Producer.within_ceilings?/1`).
    * `:tree`: the exact root pid of a `Telelem.Serve.Tree`. It is resolved
      **once**, here, with `Telelem.Serve.Tree.resolve/2` (default 5 s
      bound); any resolve error is `{:invalid, :tree}`. The resulting
      `%Telelem.Serve.Tree.Pins{}` (root, `:coordinators`, `:guards`) is
      kept as is. Nothing re-resolves it: if that tree stops or is replaced,
      the config keeps naming the old pids (see "Stale pins"); a new setup
      must call `config/1` again.
    * `:holder` (optional): the pid of a live local supervisor from
      `Telelem.Wire.Holder.start_supervisor/1`. See "Kept upstream
      connections". Without it, or with nil, every attempt opens and closes its
      own connection.
    * `:bodies` (optional): the pid of a live local `Telelem.Wire.BodyBudget`, for the
      body reader (`Telelem.Serve.HTTP`). Never replaced: once it exits, every request
      is refused. Without it or with nil, requests are not counted and no body above
      `BodyBudget.free_bytes/0` is accepted.
    * `:units` (`1..2^31-1`), `:limits` (a `Telelem.Wire.Limits`, validated
      in full per request by the payload preflight), `:coordinator_ms`,
      `:grace_ms` and `:activation_ms` (each `1..60_000`).

  ## Authority successor (an instance handle only)

  The instance supervisor may restart its authority. With a handle, `start/4`
  reads the instance's current authority **once per request**, at its entry
  (step 2, before Ingress and the body read), and pins that pid for the whole
  request, its backup included. The request never moves to a successor, and
  nothing here retries it. What the loss of its authority does depends on when
  it happens:

    * before the coordinator is active (for example during the body read): a
      failed start (`{:coordinator, _, _}`), with no guard launched, nothing
      sent upstream and no receipt;
    * then, before terminal authorization: the coordinator ends the request as
      failed or, after commit, incomplete (`:authority_down`);
    * after terminal authorization: the outcome is still the marker write's.
      A timely acknowledgement gives `:done`, anything else incomplete
      (`Telelem.Handoff`, "Terminal authorization").

  A later request pins the authority that is current then.

  An authority is current only after it has fenced the ledger of the one before
  it (`Telelem.Admission.Authority`): grants never dispatched are released, and
  dispatched ones keep their units. So a successor dispatches no earlier grant,
  and units spent on a dispatch stay spent. A request that enters while there
  is no current authority (restarting, or the instance is gone) is refused with
  `:authority_unavailable`, also if a successor comes up while it is prepared;
  its Ingress and preflight errors still come first. The handle names one
  instance life; it never leads to another instance.

  ## Kept upstream connections (`:holder`, D-034)

  Each target decides for itself: only the payload of one whose `connections` is
  `:keep_http1` gets `reuse: [holder:, tenant:]`. The primary's and the backup's
  can differ. A target marked `:new`, the default, never gets it.

  If either target allows it, step 3 asks that supervisor once for its current
  holder. Every payload with `:reuse` has that holder and the authenticated
  request's tenant. No holder, or no answer within `Holder.call_ms/0`: no payload
  has `:reuse`. If the holder dies later, `Telelem.Wire.Upstream` connects by
  itself. None of this is an error of `start/4`.

  It changes no rule about a second attempt. A backup still needs the primary's
  refused connect, which only a new connection can have, its complete refusal, or, with
  `retry_failures`, another failure, such as a kept connection that was dead.

  ## Order of `start/4` (each step only if every earlier one succeeded)

    1. The config **shape** is re-checked: local pids, a well-formed `Pins`
       with three distinct pids, bounded integers. No process is contacted
       and no liveness is checked; nothing is looked up or rebound.
    2. The request's authority is pinned: one read of the instance's current
       authority for a handle, with no wait; a configured pid is used as it is.
       If there is none, that is reported only in step 4. Then
       `Ingress.prepare/3` runs **once**. Its deadline is the one system
       deadline `D`.
    3. Preflight, before any process exists: `Handoff.receipt_meta/1`; the
       exact gated payload (`id: :primary`, the prepared body and target,
       `gate` deadline and `terminal_deadline` both `D`) through
       `Upstream.validate_guarded!/1` with the caller standing in for the
       coordinator pid; the guard options. Only the coordinator pid differs
       in the real launch.
    4. `:authority_unavailable` if step 2 found no authority; it is not read
       again. Then clock reading `t1`: `t1 < D`, else `{:deadline_exceeded,
       :before_coordinator}`, and `S = min(t1 + coordinator_ms, D)`.
    5. **One** `CoordinatorStart.start(pins.coordinators, S, opts)` with
       `admission_authority`, `terminal_deadline: D`, `coordinator_grant:
       {:one_primary, units}` (for a plan with a backup `{:refusal_backup,
       units}`, and `retry_on`), `receipts: [store:, producer:, store_mode:
       :sandbox, meta:]` and `register_timeout: D - t1`. Its own fixed
       options add `requester: self()`, `attempts: [:primary]`
       (`[:primary, :backup]` with a backup),
       `terminal_ack: true`, `activation_limit: S`. Every wait in it is
       bounded by `S`. The registration timer is armed only at activation,
       at or after `t1`, so it fires **no earlier than `D`**.
    6. Only on `{:ok, h}` (the activation reply `:ok` received and checked
       before `S`): a fresh clock reading `< D`, else the launch is not
       attempted (`{:launch, :deadline_exceeded, _}`).
    7. **One** `OwnerGuard.start(pins.guards, opts)` with the real payload,
       contained. OwnerGuard has its own budget,
       `A = min(now + activation_ms, D)`.

  If any step after 2 fails, the verdict `:none` is reported for the prepared
  request's `Telelem.Serve.Switch` ticket: a failed start says nothing about a
  deployment. A handle passes the ticket on. (After a failure in step 2
  there is no ticket.)

  No body, authentication input, principal or target is part of the
  coordinator options, the guard's child spec (OwnerGuard sends the payload
  only in the owner's GO), any error or the returned handle.

  ## Results: observed evidence only

  Every error after step 4 carries a `failure` map:

      %{request_id: id, handoff: pid | nil,
        activation: :not_sent | :refused | :unconfirmed | :confirmed,
        go: :not_sent | :unconfirmed,
        cancel: :submitted | :not_submitted}

    * `activation`: what step 5 established. `:not_sent`: no activation
      was submitted (`handoff: nil`; a late inactive child may exist, see
      `CoordinatorStart` "late child"; it is silent and stops by itself at
      `S`). `:refused`: the coordinator's own refusal, received before `S`
      (not active, except `:duplicate`, which cannot happen for this child's
      only activation). `:unconfirmed`: submitted with no reply checked
      before `S`, so `handoff` may be active. `:confirmed`: the reply `:ok`
      was checked before `S`.
    * `go`: `:not_sent` when OwnerGuard was never called (every
      `:coordinator` error and `:deadline_exceeded`) or returned one of its
      typed errors (it sends GO only on its success path); `:unconfirmed`
      when it raised, threw, exited or returned an unknown shape.
    * `cancel`: whether this call submitted the one requester cancel (below).

  Errors:

  | Reason | Started |
  | --- | --- |
  | `:invalid_config` | nothing |
  | `{:invalid, :opts}` | nothing (bad `start/4` options) |
  | `{:ingress, Ingress.reason()}` | nothing |
  | `{:preflight, :receipt_meta \\| :upstream \\| :guard}` | nothing |
  | `:authority_unavailable` | nothing |
  | `{:deadline_exceeded, :before_coordinator}` | nothing |
  | `{:coordinator, {:not_sent, CoordinatorStart.not_sent()}, failure}` | no activation submitted |
  | `{:coordinator, {:refused, atom}, failure}` | a coordinator that refused (it stops) |
  | `{:coordinator, :unconfirmed, failure}` | a coordinator that may be active |
  | `{:coordinator, :unrecognized, failure}` | unknown (see below) |
  | `{:launch, why, failure}` | an active coordinator, maybe a guard/owner |

  `why` for `:launch` is `:deadline_exceeded` (step 6), OwnerGuard's typed
  `:expired`, `:start_failed`, `:guard_down`, `:witness_down`, or
  `:unconfirmed`. `{:coordinator, :unrecognized, _}` means
  `CoordinatorStart.start/3` raised, threw, exited or returned an unknown
  shape (it raises only before spawning, on options this module builds):
  `handoff: nil`, `activation: :unconfirmed`, no cancel (no pid to cancel).

  ## The one cancel: known possibly active coordinator only

  Exactly when the exact coordinator pid is known and it may be active,
  i.e. `{:coordinator, :unconfirmed, _}`, `{:coordinator, {:refused,
  :duplicate}, _}` and every `{:launch, _, _}`, the requester submits
  **one** `Telelem.Handoff.submit_cancel(h, :launch_failed)`: one
  `:gen_server.send_request/2` immediately abandoned with
  `:gen_server.receive_response(req, 0)`. It does not wait for the
  coordinator (a suspended or busy coordinator does not delay the return),
  and its reply, if any, is discarded. `cancel: :submitted` means only that
  the request was sent: not that the coordinator was alive, processed it,
  or ended the request. Because `Telelem.Handoff`'s requester calls arrive
  in send order, the cancel is handled after the activation request; an
  inactive coordinator answers it `{:error, :inactive}` and changes nothing
  (it stops at `S` by itself).

  In no case is anything else done: no retry, no second cancel, no
  `Handoff.cleaned/3` on anyone's behalf, no kill of the coordinator, guard,
  owner, helper or witness, no wait. This is **not a bounded rollback** and
  nothing here confirms cleanup: a guard or owner OwnerGuard started may run
  until its own activation limit, the coordinator's end, or its fence.

  Nothing in the caller's mailbox is consumed: the coordinator's messages to
  the requester (`{:failed, :launch_failed}`, `{:closed, report}`, keyed by
  `failure.handoff`), owner messages to the controller and guard/witness
  reports to the observer are left in place. On a launch failure OwnerGuard
  returns no `ref`, guard, owner or witness, so its witness (and a guard)
  may still report under a `ref` this module never learned, and those
  reports cannot be attributed to this request by this API and must not be.

  ## Stale pins

  `start/4` uses exactly the pins resolved at setup. If that tree has
  stopped, the coordinator start on the dead `:coordinators` pid is
  `{:coordinator, {:not_sent, :start_unconfirmed}, _}` (nothing submitted,
  nothing cancelled); a replacement tree is never used. If only a guard
  start reaches a dead `:guards` pin, OwnerGuard's `:start_failed` follows.

  ## Not covered

  A listener, the requester's downstream protocol, any dial (listener-free
  tests stop before it), real-time scheduling (every bound is a monotonic
  clock check), any overall latency, shutdown or cleanup bound, and hard
  bounds on Ingress's callbacks. OwnerGuard's own helper/witness lifetime
  after a launcher failure is OwnerGuard's (separate) contract.
  """

  alias Telelem.Admission.Authority
  alias Telelem.{Handoff, Instance}
  alias Telelem.Receipts.{Producer, Store}
  alias Telelem.Route.Revision
  alias Telelem.Sandbox.VerifiedTarget
  alias Telelem.Serve.{CoordinatorStart, Ingress, Switch, Tree}
  alias Telelem.Serve.Ingress.Prepared
  alias Telelem.Serve.Primary.{Backup, Config, Handle}
  alias Telelem.Serve.Tree.Pins
  alias Telelem.Wire.{BodyBudget, Holder, Limits, OwnerGuard, Upstream}

  @config_keys [
    :ingress,
    :authority,
    :store,
    :tree,
    :units,
    :limits,
    :coordinator_ms,
    :grace_ms,
    :activation_ms,
    :holder,
    :bodies
  ]
  @start_opt_keys [:controller, :observer]
  @max_units 2_147_483_647
  @max_coordinator_ms 60_000
  @launch_failures [:expired, :start_failed, :guard_down, :witness_down]
  @cancel_reason :launch_failed

  @type activation :: :not_sent | :refused | :unconfirmed | :confirmed
  @type launch_why ::
          :deadline_exceeded
          | :expired
          | :start_failed
          | :guard_down
          | :witness_down
          | :unconfirmed
  @type failure :: %{
          request_id: String.t(),
          handoff: pid() | nil,
          activation: activation(),
          go: :not_sent | :unconfirmed,
          cancel: :submitted | :not_submitted
        }
  @type reason ::
          :invalid_config
          | {:invalid, :opts}
          | {:ingress, Ingress.reason()}
          | {:preflight, :receipt_meta | :upstream | :guard}
          | :authority_unavailable
          | {:deadline_exceeded, :before_coordinator}
          | {:coordinator,
             {:not_sent, CoordinatorStart.not_sent()}
             | {:refused, atom()}
             | :unconfirmed
             | :unrecognized, failure()}
          | {:launch, launch_why(), failure()}

  # ── Setup ───────────────────────────────────────────────────────────────

  @doc "Validates and pins the trusted setup once. See the module doc."
  @spec config(keyword() | map()) :: {:ok, Config.t()} | {:error, {:invalid, atom()}}
  def config(opts) when is_list(opts) do
    if Keyword.keyword?(opts) and length(Enum.uniq(Keyword.keys(opts))) == length(opts),
      do: config(Map.new(opts)),
      else: {:error, {:invalid, :config}}
  end

  def config(%{} = opts) when not is_struct(opts) do
    with :ok <- only_keys(opts),
         {:ok, ingress} <- req(opts, :ingress, &match?(%Ingress.Config{}, &1)),
         :ok <- check(system_clock?(ingress), :ingress_clock),
         {:ok, auth} <- req(opts, :authority, &(authority?(&1) or instance?(&1))),
         {:ok, store} <- req(opts, :store, &receipts_store?/1),
         {:ok, producer} <- canonical_producer(store),
         {:ok, root} <- req(opts, :tree, &local_pid?/1),
         {:ok, pins} <- resolve_tree(root),
         {:ok, units} <- req(opts, :units, &in_range?(&1, @max_units)),
         {:ok, limits} <- req(opts, :limits, &match?(%Limits{}, &1)),
         {:ok, cms} <- req(opts, :coordinator_ms, &in_range?(&1, @max_coordinator_ms)),
         {:ok, grace} <- req(opts, :grace_ms, &in_range?(&1, OwnerGuard.bounds().grace_ms)),
         {:ok, act} <-
           req(opts, :activation_ms, &in_range?(&1, OwnerGuard.bounds().activation_ms)),
         holder = opts[:holder],
         :ok <- check(holder == nil or holder_supervisor?(holder), :holder),
         bodies = opts[:bodies],
         :ok <- check(bodies == nil or body_budget?(bodies), :bodies) do
      {:ok,
       %Config{
         ingress: ingress,
         authority: auth,
         store: store,
         producer: producer,
         tree: pins,
         units: units,
         limits: limits,
         coordinator_ms: cms,
         grace_ms: grace,
         activation_ms: act,
         holder: holder,
         bodies: bodies
       }}
    end
  end

  def config(_), do: {:error, {:invalid, :config}}

  # The one resolution of the exact root (Tree.resolve/2 checks the root's
  # initial call and takes one bounded which_children snapshot).
  defp resolve_tree(root) do
    case contained(fn -> Tree.resolve(root) end) do
      {:returned, {:ok, %Pins{root: ^root} = pins}} -> {:ok, pins}
      _ -> {:error, {:invalid, :tree}}
    end
  end

  # Resolved once from the pinned store and confirmed against that same pin
  # (ETS reads only): canonical, actual mode :sandbox, limits within §2.
  defp canonical_producer(store) do
    with {:returned, %Producer{} = p} <- contained(fn -> Store.producer(store) end),
         {:ok, %{mode: :sandbox, limits: l}} <- Producer.binding(p, store),
         true <- Producer.within_ceilings?(l) do
      {:ok, p}
    else
      _ -> {:error, {:invalid, :store}}
    end
  end

  # ── Start ───────────────────────────────────────────────────────────────

  @doc """
  Prepares and launches one primary attempt from the calling (requester)
  process. `opts`: optional `:controller` and `:observer` local pids (default
  `self()`), which receive the owner's `{:telelem_wire, ...}` messages and the
  guard/witness reports. See the module doc for order and results.
  """
  @spec start(Config.t(), term(), Ingress.body_reader(), keyword()) ::
          {:ok, Handle.t()} | {:error, reason()}
  def start(cfg, auth_input, body_reader, opts \\ [])

  def start(%Config{} = cfg, auth_input, body_reader, opts) do
    cond do
      not config_intact?(cfg) -> {:error, :invalid_config}
      not Ingress.body_reader?(body_reader) -> {:error, :invalid_config}
      true -> with {:ok, roles} <- start_opts(opts), do: run(cfg, auth_input, body_reader, roles)
    end
  end

  def start(_cfg, _auth_input, _body_reader, _opts), do: {:error, :invalid_config}

  defp run(cfg, auth_input, body_reader, roles) do
    # Read before Ingress, whose body read may block across an authority's death:
    # the request must not reach a successor. Its error comes after Ingress's.
    pinned = pin_authority(cfg)

    with {:ok, %Prepared{} = p} <- prepare(cfg, auth_input, body_reader) do
      case started(cfg, pinned, p, roles) do
        {:ok, handle} ->
          {:ok, %{handle | ticket: p.ticket}}

        {:error, _} = error ->
          Switch.report(p.ticket, :none)
          error
      end
    end
  end

  defp started(cfg, pinned, p, roles) do
    with {:ok, meta} <- receipt_meta(p),
         d = p.deadline_ms,
         common = {common_payload(cfg, p, d, roles), reuse(cfg.holder, p)},
         {:ok, payload} <-
           preflight_payload(common, d, {:primary, meta.deployment_id, p.target}),
         {:ok, backup} <- preflight_backup(common, p, d, meta),
         {:ok, guard_opts} <- preflight_guard(cfg, roles),
         {:ok, cfg} <- pinned,
         {:ok, t1} <- before_coordinator(d) do
      s = min(t1 + cfg.coordinator_ms, d)
      id = p.gateway_id

      case coordinator(cfg, meta, retry_on(p.revision, meta), {d, s, d - t1}) do
        {:ok, h} -> launch(cfg, id, h, d, {payload, backup}, guard_opts)
        {:error, why, h, activation} -> coordinator_failed(why, id, h, activation)
      end
    end
  end

  defp prepare(cfg, auth_input, body_reader) do
    case Ingress.prepare(cfg.ingress, auth_input, body_reader) do
      {:ok, %Prepared{}} = ok -> ok
      {:error, reason} -> {:error, {:ingress, reason}}
    end
  end

  defp receipt_meta(p) do
    case Handoff.receipt_meta(p) do
      {:ok, meta} -> {:ok, meta}
      _ -> {:error, {:preflight, :receipt_meta}}
    end
  end

  # The exact payload of the real launch, validated by the launcher's own
  # check with the caller standing in for the not-yet-started coordinator
  # (only `is_pid/1` and locality depend on it). The coordinator pid is put
  # in afterwards; nothing else changes. The target must be the one of the
  # deployment the receipts name for this attempt, so evidence and dial
  # cannot name different deployments.
  defp preflight_payload({common, reuse}, d, {id, dep, %VerifiedTarget{deployment_id: dep} = t}) do
    reuse = if keeps?(t), do: reuse, else: []
    payload = [id: id, gate: [target: t, deadline: d]] ++ common ++ reuse

    case contained(fn -> Upstream.validate_guarded!(payload) end) do
      {:returned, %{deadline: ^d}} -> {:ok, payload}
      _ -> {:error, {:preflight, :upstream}}
    end
  end

  defp preflight_payload(_common, _d, _lane), do: {:error, {:preflight, :upstream}}

  # What the primary's and the backup's payload share.
  defp common_payload(cfg, p, d, roles) do
    [
      handoff: self(),
      controller: roles.controller,
      body: p.body,
      share: p.share,
      limits: cfg.limits,
      terminal_deadline: d,
      long: Revision.long?(p.revision)
    ]
  end

  # For the payloads whose target allows it.
  defp reuse(nil, _p), do: []

  defp reuse(sup, p) do
    with true <- keeps?(p.target) or keeps?(p.backup_target),
         holder when is_pid(holder) <- Holder.current(sup) do
      [reuse: [holder: holder, tenant: p.tenant_id]]
    else
      _ -> []
    end
  end

  defp keeps?(target), do: match?(%VerifiedTarget{connections: :keep_http1}, target)

  # `nil`, or `{deployment_id, payload}` exactly when the receipt metadata
  # (and so the plan) names a backup.
  defp preflight_backup(common, p, d, %{backup_deployment_id: dep}) do
    with {:ok, payload} <- preflight_payload(common, d, {:backup, dep, p.backup_target}),
         do: {:ok, {dep, payload}}
  end

  defp preflight_backup(_common, %Prepared{backup_target: nil}, _d, _meta), do: {:ok, nil}
  defp preflight_backup(_common, _p, _d, _meta), do: {:error, {:preflight, :upstream}}

  # OwnerGuard's own option rules for everything except `:upstream`.
  defp preflight_guard(cfg, roles) do
    b = OwnerGuard.bounds()

    ok =
      Enum.all?([self(), roles.observer], &local_pid?/1) and
        in_range?(cfg.grace_ms, b.grace_ms) and in_range?(cfg.activation_ms, b.activation_ms)

    if ok,
      do:
        {:ok,
         [
           requester: self(),
           observer: roles.observer,
           grace_ms: cfg.grace_ms,
           activation_ms: cfg.activation_ms
         ]},
      else: {:error, {:preflight, :guard}}
  end

  # The request's one authority: the returned config names exactly this pid.
  defp pin_authority(%Config{authority: %Instance{} = inst} = cfg) do
    case contained(fn -> Instance.authority(inst) end) do
      {:returned, pid} -> {:ok, %{cfg | authority: pid}}
      :failed -> {:error, :authority_unavailable}
    end
  end

  defp pin_authority(%Config{} = cfg), do: {:ok, cfg}

  defp before_coordinator(d) do
    t1 = now()
    if t1 < d, do: {:ok, t1}, else: {:error, {:deadline_exceeded, :before_coordinator}}
  end

  # The ends of the primary, other than a refused connect, that open the backup.
  defp retry_on(%Revision{retry_failures: true}, %{backup_deployment_id: _}),
    do: [:upstream_refused, :attempt_failed]

  defp retry_on(_revision, %{backup_deployment_id: _}), do: [:upstream_refused]
  defp retry_on(_revision, _meta), do: []

  # One CoordinatorStart on the pinned coordinators branch, bounded by S.
  # `register_timeout` is `D - t1`, armed at activation (at or after t1), so
  # it fires no earlier than D.
  defp coordinator(cfg, meta, retry_on, {d, s, register_ms}) do
    mode = if is_map_key(meta, :backup_deployment_id), do: :refusal_backup, else: :one_primary

    opts = [
      admission_authority: cfg.authority,
      terminal_deadline: d,
      coordinator_grant: {mode, cfg.units},
      retry_on: retry_on,
      receipts: [store: cfg.store, producer: cfg.producer, store_mode: :sandbox, meta: meta],
      register_timeout: register_ms
    ]

    start_result(fn -> CoordinatorStart.start(cfg.tree.coordinators, s, opts) end)
  end

  @doc false
  # Classifies one CoordinatorStart result, contained (pure apart from
  # running `fun`). Only a confirmed activation proceeds to the launch.
  # Returns `{:ok, h}` or `{:error, why, h | nil, activation}`.
  def start_result(fun) do
    case contained(fun) do
      {:returned, {:ok, h}} when is_pid(h) ->
        {:ok, h}

      {:returned, {:error, {:not_sent, why}}} ->
        {:error, {:not_sent, why}, nil, :not_sent}

      {:returned, {:error, {:refused, reason, h}}} when is_atom(reason) and is_pid(h) ->
        {:error, {:refused, reason}, h, :refused}

      {:returned, {:error, {:unconfirmed, h}}} when is_pid(h) ->
        {:error, :unconfirmed, h, :unconfirmed}

      _ ->
        {:error, :unrecognized, nil, :unconfirmed}
    end
  end

  # Possibly active and exactly known: one cancel. Otherwise none.
  defp coordinator_failed(why, id, h, activation) do
    cancel =
      case why do
        :unconfirmed -> submit_cancel(h)
        {:refused, :duplicate} -> submit_cancel(h)
        _ -> :not_submitted
      end

    {:error,
     {:coordinator, why,
      %{request_id: id, handoff: h, activation: activation, go: :not_sent, cancel: cancel}}}
  end

  # From here on the coordinator's activation is confirmed.
  defp launch(cfg, id, h, d, {payload, backup}, guard_opts) do
    if now() < d do
      opts = launch_opts(payload, h, guard_opts)

      case launch_result(fn -> OwnerGuard.start(cfg.tree.guards, opts) end) do
        {:go_sent, %{guard: g, owner: o, witness: w, ref: ref}} ->
          {:ok,
           %Handle{
             request_id: id,
             handoff: h,
             guard: g,
             owner: o,
             witness: w,
             ref: ref,
             deadline_ms: d,
             backup: backup(backup, cfg, h, d, guard_opts)
           }}

        {:not_sent, why} ->
          launch_failed(why, :not_sent, id, h)

        :unconfirmed ->
          launch_failed(:unconfirmed, :unconfirmed, id, h)
      end
    else
      launch_failed(:deadline_exceeded, :not_sent, id, h)
    end
  end

  defp launch_opts(payload, h, guard_opts),
    do: [{:upstream, Keyword.put(payload, :handoff, h)} | guard_opts]

  defp backup(nil, _cfg, _h, _d, _guard_opts), do: nil

  defp backup({dep, payload}, cfg, h, d, guard_opts),
    do: %Backup{
      deployment_id: dep,
      guards: cfg.tree.guards,
      deadline_ms: d,
      guard_opts: launch_opts(payload, h, guard_opts)
    }

  @doc """
  Launches the prepared backup once, from the requester process that called
  `start/4`. See "Backup". `{:ok, owner}`: the one GO was sent to `owner`,
  never that anything was admitted, dialed or served.
  """
  @spec launch_backup(Backup.t()) :: {:ok, pid()} | {:error, launch_why()}
  def launch_backup(%Backup{} = b) do
    if now() < b.deadline_ms do
      case launch_result(fn -> OwnerGuard.start(b.guards, b.guard_opts) end) do
        {:go_sent, %{owner: owner}} -> {:ok, owner}
        {:not_sent, why} -> {:error, why}
        :unconfirmed -> {:error, :unconfirmed}
      end
    else
      {:error, :deadline_exceeded}
    end
  end

  @doc false
  # Classifies one OwnerGuard launch, contained. Only its handle is GO sent;
  # only its typed errors are GO not sent; anything else is unconfirmed.
  def launch_result(fun) do
    case contained(fun) do
      {:returned, {:ok, %{guard: g, owner: o, witness: w, ref: ref} = handle}}
      when is_pid(g) and is_pid(o) and is_pid(w) and is_reference(ref) and map_size(handle) == 4 ->
        {:go_sent, handle}

      {:returned, {:error, why}} when why in @launch_failures ->
        {:not_sent, why}

      _ ->
        :unconfirmed
    end
  end

  defp launch_failed(why, go, id, h) do
    {:error,
     {:launch, why,
      %{request_id: id, handoff: h, activation: :confirmed, go: go, cancel: submit_cancel(h)}}}
  end

  # The one requester cancel: submitted, never awaited. Nothing consumed.
  # Not contained: for a pid it only sends and abandons (it cannot fail), and
  # a raise would not show whether the request left, so none is reported.
  defp submit_cancel(h) when is_pid(h), do: Handoff.submit_cancel(h, @cancel_reason)

  @doc "The reason the requester's one cancel carries."
  def cancel_reason, do: @cancel_reason

  # ── Checks ──────────────────────────────────────────────────────────────

  defp start_opts(opts) do
    me = self()

    with true <- Keyword.keyword?(opts),
         [] <- Keyword.keys(opts) -- @start_opt_keys,
         true <- length(Enum.uniq(Keyword.keys(opts))) == length(opts),
         roles = %{
           controller: Keyword.get(opts, :controller, me),
           observer: Keyword.get(opts, :observer, me)
         },
         true <- local_pid?(roles.controller) and local_pid?(roles.observer) do
      {:ok, roles}
    else
      _ -> {:error, {:invalid, :opts}}
    end
  end

  # Shape only; no process is contacted and nothing is re-resolved. The pins
  # were checked in config/1.
  defp config_intact?(%Config{} = c) do
    b = OwnerGuard.bounds()

    match?(%Ingress.Config{}, c.ingress) and system_clock?(c.ingress) and
      authority_shape?(c.authority) and local_pid?(c.store) and pins_shape?(c.tree) and
      match?(%Producer{}, c.producer) and in_range?(c.units, @max_units) and
      match?(%Limits{}, c.limits) and in_range?(c.coordinator_ms, @max_coordinator_ms) and
      in_range?(c.grace_ms, b.grace_ms) and in_range?(c.activation_ms, b.activation_ms) and
      (c.holder == nil or local_pid?(c.holder)) and (c.bodies == nil or local_pid?(c.bodies))
  end

  defp authority_shape?(%Instance{sup: sup, table: table}),
    do: local_pid?(sup) and is_reference(table)

  defp authority_shape?(pid), do: local_pid?(pid)

  defp pins_shape?(%Pins{root: r, coordinators: c, guards: g}),
    do: Enum.all?([r, c, g], &local_pid?/1) and length(Enum.uniq([r, c, g])) == 3

  defp pins_shape?(_), do: false

  defp system_clock?(%Ingress.Config{clock: {Telelem.Instance.SystemClock, _}}), do: true
  defp system_clock?(_), do: false

  defp authority?(pid),
    do: live_local?(pid) and initial_call(pid) == {Authority, :init, 1}

  # A live local instance that owns exactly the handle's table, and whose
  # current authority is one.
  defp instance?(%Instance{sup: sup, table: table} = inst) do
    ok =
      contained(fn ->
        live_local?(sup) and initial_call(sup) == {:supervisor, Instance, 1} and
          :ets.info(table, :owner) == sup and authority?(Instance.authority(inst))
      end)

    ok == {:returned, true}
  end

  defp instance?(_), do: false

  # Checked before `Store.producer/1` is called, so an arbitrary pid is
  # refused without a call. The binding check is what accepts the store.
  defp receipts_store?(pid),
    do: live_local?(pid) and initial_call(pid) == {Store, :init, 1}

  defp body_budget?(pid),
    do: live_local?(pid) and initial_call(pid) == {BodyBudget, :init, 1}

  # `Holder.start_supervisor/1` gives a plain supervisor; its child says what it is.
  defp holder_supervisor?(sup) do
    live_local?(sup) and match?({:supervisor, _, _}, initial_call(sup)) and
      initial_call(Holder.current(sup)) == {Holder, :init, 1}
  end

  defp initial_call(pid) do
    case contained(fn -> :proc_lib.translate_initial_call(pid) end) do
      {:returned, mfa} -> mfa
      :failed -> nil
    end
  end

  defp live_local?(p), do: local_pid?(p) and Process.alive?(p)
  defp local_pid?(p), do: is_pid(p) and node(p) == node()
  defp in_range?(n, max), do: is_integer(n) and n >= 1 and n <= max

  defp check(true, _field), do: :ok
  defp check(false, field), do: {:error, {:invalid, field}}

  defp only_keys(opts) do
    case Map.keys(opts) -- @config_keys do
      [] -> :ok
      [k | _] when is_atom(k) -> {:error, {:invalid, k}}
      _ -> {:error, {:invalid, :config}}
    end
  end

  defp req(opts, key, valid?) do
    case Map.fetch(opts, key) do
      {:ok, v} -> if valid?.(v), do: {:ok, v}, else: {:error, {:invalid, key}}
      :error -> {:error, {:invalid, key}}
    end
  end

  defp now, do: System.monotonic_time(:millisecond)

  defp contained(fun) do
    {:returned, fun.()}
  catch
    _kind, _reason -> :failed
  end
end
