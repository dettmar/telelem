defmodule Telelem.HandoffScheduleTest do
  @moduledoc """
  Generated event orders against the real `Telelem.Handoff` and the real
  `Telelem.Admission.Authority`, with the refusal backup enabled
  (`coordinator_grant: {:refusal_backup, units}`, `terminal_ack: true`).

  One schedule is `{lane, point, events}`:

    1. Bring one request to `point` on `lane` (`:backup` means the primary's
       refusal was accepted first). At a held point the authority is suspended
       with the coordinator's request in its mailbox.
    2. Suspend the coordinator, queue `events` in order, resume it.
    3. Drive whatever is left of the request to its end.

  The mailbox order is exact: the test process writes every request itself, in
  the name of the attempt or requester, and waits for each kill or authority
  reply to be queued before the next event. A status request (`{:mark, i}`)
  sits between the events, so the log shows what was sent while handling each.

  The rules use only a VM trace of the coordinator (what it sent, also to dead
  processes, and the terminal grants it received), what this test submitted,
  and the authority's ledger. `Handoff`'s own `:trace` option is not used. The
  outcome must be explained by the one event being handled when it was sent,
  not by any event of the schedule, and no earlier event that had to end the
  request may have been handled without one. The requester reports a write only after
  it was handed the terminal; a write event before that is skipped, like an
  event of a dead process.

  No sleeps and no elapsed time as evidence: a deadline is far away, or (event
  `{:clock, :deadline}`) it is moved into the past in the suspended
  coordinator's state and its timer message is queued at that place. Timeouts
  only detect a hang.

  The retry properties run the same schedules with `retry_on` set to both classes.
  Attempts then also report `failed/3`, early, late and twice, and the request may
  get two send permissions, one per attempt.

  Not covered: the `Handoff` client functions and their timeouts, receipts,
  activation, forced cleanup kills, sockets, more than one request.

      scripts/mix test test/telelem/handoff_schedule_test.exs --seed 0

  Each property uses the ExUnit seed plus its offset, so `--seed` replays it.
  The default is 300 schedules per property. The full run prints its coverage:

      TELELEM_TEST_HANDOFF_SCHEDULES=1000 \\
        scripts/mix test test/telelem/handoff_schedule_test.exs --seed 0

  A failure prints the shrunk schedule; add it as a fixed schedule to keep it.
  """
  use ExUnit.Case, async: true
  use ExUnitProperties

  alias Telelem.Admission.Authority
  alias Telelem.{Handoff, Instance}

  # Killed authorities are reported by their supervisor.
  @moduletag :capture_log

  @wait 5_000
  @far 600_000
  @max_steps 50
  @default_schedules 300
  @units 4
  @marker "data: [DONE]\n\n"
  @tag_h :telelem_handoff
  @attempts [:primary, :backup]
  # The ledger requests that could release or lower a grant.
  @give_back [:cancel, :settle, :reconcile]

  # The classes of failed/3, each one an operation here. Only with retries.
  @failures [:upstream_refused, :attempt_failed]
  # Every way an attempt closes itself.
  @closes [:cleaned, :refused | @failures]
  @failure_points [:reserved, :authorizing, :authorized, :elected]

  # In protocol order.
  @steps [:attach, :begin_dispatch, :ready, :transfer, :finish]

  # point: {weight, steps completed, :held if the next step was sent and waits
  # for the suspended authority, events most relevant there}. A bare atom is
  # an operation of the schedule's lane.
  @points [
    idle: {1, 0, :done, [:attach, {:clock, :register}]},
    reserving: {1, 0, :held, [:refused, {:authority, :run}]},
    reserved: {2, 1, :done, [:begin_dispatch, :refused]},
    authorizing: {3, 1, :held, [:refused, {:authority, :run}]},
    authorized: {1, 2, :done, [:ready, :refused]},
    elected: {1, 3, :done, [:transfer, :finish]},
    committed: {2, 4, :done, [:finish, {:authority, :kill}]},
    finishing: {2, 4, :held, [{:authority, :run}, {:authority, :kill}]},
    terminal: {2, 5, :done, [{:authority, :kill}, {:requester, :write_ok}]}
  ]

  # What every property must reach (or it proves nothing about it), each with
  # one fixed schedule that reaches it.
  @must_reach [
    healthy: {:primary, :idle, []},
    backup_success: {:primary, :reserved, [{:primary, :refused}]},
    truncated: {:primary, :committed, [{:authority, :kill}]},
    refusal_race: {:primary, :authorizing, [{:primary, :refused}, {:authority, :run}]},
    loss_after_terminal: {:primary, :terminal, [{:authority, :kill}, {:requester, :write_ok}]}
  ]

  # The same for the retry properties, on top of the list above.
  @must_reach_retry [
    both_sent: {:primary, :authorized, [{:primary, :upstream_refused}]},
    retried_unsent: {:primary, :reserved, [{:primary, :attempt_failed}]},
    both_failed: {:backup, :authorized, [{:backup, :attempt_failed}]},
    failed_after_election: {:primary, :elected, [{:primary, :attempt_failed}]}
  ]

  for {tag, schedule} <- @must_reach do
    test "fixed schedule: #{tag}" do
      assert unquote(tag) in run_schedule!(unquote(Macro.escape(schedule)), false)
    end
  end

  for {tag, schedule} <- @must_reach_retry do
    test "fixed schedule with retries: #{tag}" do
      assert unquote(tag) in run_schedule!(unquote(Macro.escape(schedule)), true)
    end
  end

  # The successor's first snapshot is from before it handled the attempt's death.
  # The properties reach this only by a rare race; here it is certain, because the
  # attempt still lives at that snapshot.
  test "the successor may handle an owner's death after its first snapshot" do
    c = start!(false)

    try do
      c = bring_to(c, :primary, :committed)
      :ok = :sys.suspend(c.h)
      c = kill(c, :authority)
      successor = successor(c)
      first = Authority.snapshot(successor)
      assert [%{state: :dispatched}] = Map.values(first.grants)

      c = kill(c, :primary)
      assert {snap, true} = after_deaths(c, successor, first)
      assert [%{state: :unresolved}] = Map.values(snap.grants)
    after
      stop!(c)
    end
  end

  for offset <- 0..2 do
    @tag timeout: 600_000
    property "no generated event order breaks a rule (seed + #{offset})" do
      check_schedules!(unquote(offset), false, @must_reach)
    end
  end

  for offset <- 3..4 do
    @tag timeout: 600_000
    property "no generated event order breaks a rule with retries (seed + #{offset})" do
      check_schedules!(unquote(offset), true, @must_reach ++ @must_reach_retry)
    end
  end

  defp check_schedules!(offset, retry, must_reach) do
    seed = ExUnit.configuration()[:seed] + offset
    Process.put(:reached, %{})

    check all schedule <- schedule_gen(retry), initial_seed: seed, max_runs: schedules() do
      for tag <- run_schedule!(schedule, retry), do: count(tag)
    end

    reached = Process.get(:reached)

    if System.get_env("TELELEM_TEST_HANDOFF_SCHEDULES"),
      do: IO.puts("\nseed #{seed}: #{schedules()} schedules, reached #{inspect(reached)}")

    missing = Keyword.keys(must_reach) -- Map.keys(reached)
    assert missing == [], "seed #{seed} never reached #{inspect(missing)}"
  end

  defp schedules do
    case System.get_env("TELELEM_TEST_HANDOFF_SCHEDULES") do
      nil -> @default_schedules
      n -> String.to_integer(n)
    end
  end

  defp count(tag) do
    reached = Process.get(:reached)
    Process.put(:reached, Map.update(reached, tag, 1, &(&1 + 1)))
  end

  # ── generators ──────────────────────────────────────────────────────────

  defp schedule_gen(retry) do
    gen all lane <- member_of(@attempts),
            point <- frequency(for {p, {weight, _, _, _}} <- @points, do: {weight, constant(p)}),
            events <- list_of(event_gen(lane, point, retry), min_length: 2, max_length: 4) do
      {lane, point, events}
    end
  end

  # Half the events are the ones that matter at this point, half are any.
  defp event_gen(lane, point, retry) do
    {_, _, _, relevant} = @points[point]
    relevant = if retry and point in @failure_points, do: @failures ++ relevant, else: relevant

    likely =
      for ev <- relevant do
        if is_atom(ev), do: {lane, ev}, else: ev
      end

    one_of([member_of(likely), member_of(any_event(lane, if(retry, do: @failures, else: [])))])
  end

  defp any_event(lane, failures) do
    [other] = @attempts -- [lane]

    own = [:attach, :begin_dispatch, :ready, :transfer, :finish, :refused, :cleaned, :kill]

    for(op <- own ++ failures, do: {lane, op}) ++
      for(op <- [:attach, :begin_dispatch, :refused, :kill] ++ failures, do: {other, op}) ++
      for(op <- [:cancel, :write_ok, :write_error, :kill], do: {:requester, op}) ++
      [{:authority, :run}, {:authority, :kill}, {:clock, :deadline}, {:clock, :register}]
  end

  # ── one schedule ────────────────────────────────────────────────────────

  # Returns the coverage tags it reached; raises if a rule is broken.
  defp run_schedule!({lane, point, events} = schedule, retry) do
    c = start!(retry)

    try do
      c = c |> bring_to(lane, point) |> race(events) |> drive(@max_steps)
      verify!(schedule, c)
    after
      stop!(c)
    end
  end

  # One slot, units for two attempts: a wrongly opened backup could dispatch.
  defp start!(retry) do
    inst_id = {:handoff_schedule, System.unique_integer([:positive])}

    sup =
      start_supervised!(
        {Instance,
         id: inst_id,
         limits: %{slots: 1, units: 2 * @units},
         authority_spool: :none_sandbox_rehearsal,
         reserve_ttl: nil}
      )

    inst = Instance.handle(sup)
    :ok = Instance.subscribe(inst)

    pids = %{
      primary: idle(),
      backup: idle(),
      requester: idle(),
      probe: idle(),
      authority: Instance.authority(inst)
    }

    deadline = now() + @far

    {:ok, h} =
      Handoff.start(
        requester: pids.requester,
        attempts: @attempts,
        admission_authority: pids.authority,
        terminal_deadline: deadline,
        coordinator_grant: {:refusal_backup, @units},
        retry_on: if(retry, do: @failures, else: []),
        terminal_ack: true,
        cleanup_timeout: @far,
        register_timeout: @far
      )

    1 = :erlang.trace(h, true, [:send, :receive, :procs, {:tracer, self()}])

    %{
      h: h,
      retry: retry,
      inst_id: inst_id,
      inst_tag: inst.tag,
      pids: pids,
      dead: [],
      deadline: deadline,
      # Authority suspended with the coordinator's one request in its mailbox.
      held: false,
      stopped: false,
      # reply ref => {who, op}
      calls: %{},
      # index => event, without the skipped ones
      taken: %{},
      # attempts killed while the coordinator did not monitor them
      unwatched: [],
      # what was submitted and what the coordinator sent, newest first (entry/3)
      log: []
    }
  end

  defp stop!(c) do
    for pid <- [c.h | Map.values(Map.delete(c.pids, :authority))], do: Process.exit(pid, :kill)
    _ = stop_supervised(c.inst_id)
    flush()
  end

  defp flush do
    receive do
      {:trace, _, _, _} -> flush()
      {:trace, _, _, _, _} -> flush()
      {:telelem_admission, _, _} -> flush()
    after
      0 -> :ok
    end
  end

  # ── 1. reach the point ──────────────────────────────────────────────────

  defp bring_to(c, :primary, point), do: reach(c, :primary, point)

  # With retries the backup is opened by the failure of a primary that may have sent.
  defp bring_to(%{retry: true} = c, :backup, point) do
    {:ok, c} = c |> reach(:primary, :authorized) |> ask(:primary, :upstream_refused)
    reach(c, :backup, point)
  end

  defp bring_to(c, :backup, point) do
    {:ok, c} = c |> reach(:primary, :reserved) |> ask(:primary, :refused)
    reach(c, :backup, point)
  end

  defp reach(c, id, point) do
    {_, completed, next, _} = @points[point]
    c = @steps |> Enum.take(completed) |> Enum.reduce(c, &step(&2, id, &1))
    if next == :held, do: hold(c, id, Enum.at(@steps, completed)), else: c
  end

  # The authority is suspended first, so the request waits in its mailbox.
  defp hold(c, id, op) do
    authority = c.pids.authority
    :ok = :sys.suspend(authority)
    {request, c} = c |> post(id, op) |> elem(1) |> pump(fn _, to -> to == authority end)
    assert request != :stopped
    %{c | held: true}
  end

  defp step(c, id, :finish) do
    {{:pending, _}, c} = ask(c, id, :finish)

    {decision, c} =
      pump(c, fn msg, _ -> match?({@tag_h, _, {:terminal_decision, _, :ok}}, msg) end)

    assert decision != :stopped
    c
  end

  defp step(c, id, op) do
    {reply, c} = ask(c, id, op)
    assert reply in [:ok, :release], "#{id} #{op}: #{inspect(reply)}"
    c
  end

  # ── 2. queue the events ─────────────────────────────────────────────────

  defp race(c, events) do
    :ok = :sys.suspend(c.h)
    c = move_deadline(c, {:clock, :deadline} in events)
    mark(c, 0)

    c =
      events
      |> Enum.with_index()
      |> Enum.reduce(c, fn {event, i}, c ->
        c = if possible?(c, event), do: c |> queue(event) |> took(i, event), else: c
        mark(c, i + 1)
        c
      end)

    last = length(events)
    :ok = :sys.resume(c.h)
    {_, c} = pump(c, fn msg, _ -> match?({{:mark, ^last}, _}, msg) end)

    # Only now, if no event did it: its reply comes after every event.
    if c.held, do: :sys.resume(c.pids.authority)
    %{c | held: false}
  end

  # The clock passed the deadline while the coordinator was not running, so
  # every queued event is handled late, wherever its timer message is.
  defp move_deadline(c, false), do: c

  defp move_deadline(c, true) do
    past = now() - 1
    :sys.replace_state(c.h, &%{&1 | terminal_deadline: past})
    %{c | deadline: past}
  end

  # Mark `i` comes right before event `i` and right after event `i - 1`.
  defp mark(c, i), do: send(c.h, {:"$gen_call", {c.pids.probe, {:mark, i}}, :status})

  defp took(c, i, event), do: %{c | taken: Map.put(c.taken, i, event)}

  # The dead send nothing, and nobody writes a terminal they do not have.
  defp possible?(_c, {:clock, _}), do: true
  defp possible?(c, {:authority, :run}), do: c.held

  defp possible?(c, {:requester, op}) when op in [:write_ok, :write_error] do
    :requester not in c.dead and handed?(c.log)
  end

  defp possible?(c, {who, _op}), do: who not in c.dead

  defp queue(c, {:clock, timer}) do
    token = :sys.get_state(c.h).register_token
    name = if timer == :deadline, do: :terminal_deadline, else: :register_deadline
    send(c.h, {name, token})
    c
  end

  defp queue(c, {:authority, :run}) do
    before = queued(c.h)
    :ok = :sys.resume(c.pids.authority)
    until!(fn -> queued(c.h) > before end, "the authority's reply")
    %{c | held: false}
  end

  defp queue(c, {who, :kill}), do: kill(c, who)
  defp queue(c, {who, op}), do: c |> post(who, op) |> elem(1)

  # Returns once each of the coordinator's monitors has its :DOWN queued. It is
  # suspended, so it adds and removes no monitor meanwhile.
  defp kill(c, who) do
    pid = Map.fetch!(c.pids, who)
    {:monitors, monitors} = Process.info(c.h, :monitors)
    expected = Enum.count(monitors, &(&1 == {:process, pid}))

    ref = Process.monitor(pid)
    Process.exit(pid, :kill)
    assert_receive {:DOWN, ^ref, :process, ^pid, _}, @wait

    until!(
      fn ->
        {:messages, msgs} = Process.info(c.h, :messages)
        Enum.count(msgs, &match?({:DOWN, _, :process, ^pid, _}, &1)) >= expected
      end,
      "the :DOWN of #{who}"
    )

    unwatched = if expected == 0, do: [who | c.unwatched], else: c.unwatched
    %{c | dead: [who | c.dead], unwatched: unwatched, held: c.held and who != :authority}
  end

  defp queued(pid), do: elem(Process.info(pid, :message_queue_len), 1)

  # ── 3. drive to the end ─────────────────────────────────────────────────

  # Everyone still alive cooperates: the current attempt goes on, the requester
  # writes the terminal, and after the outcome each attempt acknowledges.
  defp drive(c, 0), do: flunk("the request never ended: #{inspect_log(c)}")

  defp drive(c, left) do
    case ask(c, :probe, :status) do
      {:stopped, c} -> c
      {status, c} -> c |> advance(status) |> drive(left - 1)
    end
  end

  defp advance(c, %{outcome: outcome} = st) when outcome != nil do
    open = for id <- @attempts, st.attempts[id].cleanup == nil, id not in c.dead, do: id
    Enum.reduce(open, c, &act(&2, &1, :cleaned))
  end

  defp advance(c, st) do
    current = if st.attempts.primary.cleanup == nil, do: :primary, else: :backup

    cond do
      st.terminal != nil ->
        act(c, :requester, :write_ok)

      st.terminal_pending or st.grant in [:reserving, :authorizing] ->
        # A round trip: its earlier reply is in the coordinator's mailbox.
        _ = Authority.snapshot(c.pids.authority)
        c

      current in c.dead ->
        # An opened backup that died before it attached: nobody watches it.
        act(c, :requester, :cancel)

      true ->
        act(c, current, next_op(st.phase, st.grant))
    end
  end

  defp next_op(:committed, _), do: :finish
  defp next_op(:elected, _), do: :transfer
  defp next_op(:open, :authorized), do: :ready
  defp next_op(:open, :reserved), do: :begin_dispatch
  defp next_op(:open, :idle), do: :attach

  defp act(c, who, op), do: c |> ask(who, op) |> elem(1)

  # ── requests and the send log ───────────────────────────────────────────

  # Sends one request as `who`, without waiting. All requests come from this
  # process, so they are queued in the order they are posted.
  defp post(c, who, op) do
    ref = make_ref()
    # Logged after everything already seen from the coordinator, so an entry
    # before it did happen before this request was sent.
    c = log(c, if(who != :probe, do: {:submitted, who, op}))
    send(c.h, {:"$gen_call", {Map.fetch!(c.pids, who), ref}, request(c, who, op)})
    {ref, %{c | calls: Map.put(c.calls, ref, {who, op})}}
  end

  # post/3, then the reply, or :stopped if the coordinator exited first.
  defp ask(c, who, op) do
    {ref, c} = post(c, who, op)

    case pump(c, fn msg, _ -> match?({^ref, _}, msg) end) do
      {:stopped, c} -> {:stopped, c}
      {{^ref, reply}, c} -> {reply, c}
    end
  end

  defp request(_c, :probe, :status), do: :status
  defp request(_c, :requester, :cancel), do: {:cancel, :client_gone}
  defp request(_c, :requester, :write_ok), do: {:terminal_written, :ok}
  defp request(_c, :requester, :write_error), do: {:terminal_written, {:error, :closed}}
  defp request(c, id, :attach), do: {:attach, id, c.deadline, :grant}
  defp request(c, id, :begin_dispatch), do: {:begin_dispatch, id, c.deadline}
  defp request(_c, id, :ready), do: {:ready, id}
  defp request(_c, _id, :transfer), do: {:transfer, "chunk"}
  defp request(_c, _id, :finish), do: {:finish, :t, @marker, make_ref()}
  defp request(_c, id, :refused), do: {:refused, id}
  defp request(_c, id, class) when class in @failures, do: {:failed, id, class}
  # The lowest claim: the coordinator must raise it after a permission.
  defp request(_c, id, :cleaned), do: {:cleaned, id, :none}

  # Moves what the coordinator sent into the log, in order, up to the first
  # message `last?` accepts (returned) or the coordinator's exit (:stopped).
  defp pump(%{stopped: true} = c, _last?), do: {:stopped, c}

  defp pump(%{h: h} = c, last?) do
    receive do
      {:trace, ^h, kind, msg, to} when kind in [:send, :send_to_non_existing_process] ->
        c = log(c, entry(c, msg, to))
        if last?.(msg, to), do: {msg, c}, else: pump(c, last?)

      {:trace, ^h, :receive, {:telelem_terminal_grant, authority, nonce, _}} ->
        granted = if authority == c.pids.authority, do: {:granted, nonce}
        pump(log(c, granted), last?)

      {:trace, ^h, :receive, _} ->
        pump(c, last?)

      {:trace, ^h, :exit, reason} ->
        {:stopped, log(%{c | stopped: true}, {:exit, reason})}
    after
      @wait -> flunk("the coordinator sent nothing more: #{inspect_log(c)}")
    end
  end

  defp log(c, nil), do: c
  defp log(c, entry), do: %{c | log: [entry | c.log]}

  # {:mark, i} | {:reply, who, op, reply} | {:requester | attempt, message}
  # | {:authority, request} | {:stray, request}: to any other authority
  # Added by post/3 and pump/2: {:submitted, who, op} | {:granted, nonce}
  defp entry(%{calls: calls, pids: pids}, msg, to) do
    case msg do
      {{:mark, i}, _status} ->
        {:mark, i}

      {ref, reply} when is_map_key(calls, ref) ->
        case calls[ref] do
          {:probe, _} -> nil
          {who, op} -> {:reply, who, op, reply}
        end

      {@tag_h, _h, message} ->
        {role(pids, to), message}

      {:"$gen_call", _from, request} ->
        {if(to == pids.authority, do: :authority, else: :stray), request}

      {:telelem_terminal_authorize, _h, nonce} ->
        {if(to == pids.authority, do: :authority, else: :stray), {:terminal_request, nonce}}

      # Only an authority issues these.
      {:telelem_terminal_grant, _authority, _nonce, _incarnation} ->
        {:stray, :terminal_grant}

      _sys_reply ->
        nil
    end
  end

  defp role(pids, pid), do: Enum.find_value(pids, fn {who, p} -> if p == pid, do: who end)

  # ── the rules ───────────────────────────────────────────────────────────

  defp verify!({_lane, _point, events} = schedule, c) do
    {snap, successor_ok?} = ledger(c)
    log = Enum.reverse(c.log)
    told = for {:requester, message} <- log, do: message

    permits = for {:reply, id, :begin_dispatch, :ok} <- log, do: id
    authorized = for {:authority, {:authorize, gid}} <- log, do: gid
    asked = for gid <- authorized, do: {role(c.pids, snap.grants[gid].owner), gid}

    # Everything sent from the handling of the first authority :DOWN on.
    after_loss = from_mark(log, Enum.find_index(events, &(&1 == {:authority, :kill})))
    after_deadline = from_mark(log, if({:clock, :deadline} in events, do: 0))

    v = %{
      c: c,
      log: log,
      told: told,
      snap: snap,
      successor_ok?: successor_ok?,
      after_loss: after_loss,
      after_deadline: after_deadline,
      permits: permits,
      asked: asked
    }

    case Enum.drop_while(told, &(not outcome?(&1))) do
      [outcome, {:closed, report}] ->
        before = Enum.take_while(log, &(&1 != {:requester, outcome}))
        v = Map.merge(v, %{before: before, cause: cause(c, events, before)})
        broken = for {rule, held?} <- rules(v, outcome, report), held? != true, do: rule
        if broken != [], do: violated!(broken, schedule, c, snap)
        coverage(v, outcome)

      _ ->
        violated!(["exactly one outcome, then only :closed"], schedule, c, snap)
    end
  end

  defp rules(v, outcome, report) do
    %{c: c, log: log, told: told, permits: permits, asked: asked} = v
    fallbacks = Enum.count(told, &match?({:fallback, _}, &1))
    elected = for {:elected, id} <- told, do: id
    content? = Enum.any?(told, &content?/1)
    spent = for {lane, gid} <- asked, spent?(v.snap, gid), do: lane

    requests = for {:authority, request} <- log, do: request
    given_back = for r <- requests, elem(r, 0) in @give_back, do: elem(r, 1)

    # Observed in this order: request, matching grant, terminal, write, done.
    terminals = Enum.filter(told, &terminal?/1)
    terminal? = terminals != []
    handed = {:requester, List.first(terminals)}
    nonces = for {:terminal_request, nonce} <- requests, do: nonce

    granted? =
      Enum.any?(nonces, fn nonce ->
        in_order?(log, [{:authority, {:terminal_request, nonce}}, {:granted, nonce}, handed])
      end)

    write = {:submitted, :requester, :write_ok}
    written? = in_order?(log, [handed, write, {:requester, {:done, :t}}])
    accepted? = {:reply, :requester, :write_ok, :ok} in log

    [
      # 1. No double dispatch; a backup only after a proved refusal, or with
      # retries after a failure of the primary.
      {"at most one send permission per attempt, and without retries one in total",
       permits == Enum.uniq(permits) and (c.retry or length(permits) <= 1)},
      {"at most one fallback, only by a report of the primary that allows it",
       fallbacks == 0 or (fallbacks == 1 and opened_rightly?(c, log, asked))},
      {"the backup is permitted only after a fallback",
       :backup not in permits or
         in_order?(log, [
           {:requester, {:fallback, :backup}},
           {:reply, :backup, :begin_dispatch, :ok}
         ])},
      {"no fallback and no permission once an attempt was elected",
       not Enum.any?(Enum.drop_while(log, &(not elected?(&1))), &opening?/1)},
      {"content only from the one elected attempt, which had the permission",
       length(elected) <= 1 and elected -- permits == [] and (elected != [] or not content?)},

      # 2. No refund of a permitted or uncertain dispatch.
      {"a permitted grant stays spent", permits -- spent == []},
      {"an authorize the living authority received for a living attempt stays spent",
       :authority in c.dead or
         Enum.all?(asked, fn {lane, _} -> lane in c.dead or lane in spent end)},
      # The cancel of a retried primary frees its slot; "stays spent" above is
      # what says that its units are not given back.
      {"no cancel, settle or reconcile of a grant asked to be authorized, but for a retry",
       not Enum.any?(asked, fn {lane, gid} ->
         gid in given_back and not (c.retry and lane == :primary and fallbacks == 1)
       end)},
      {"a permitted attempt is reported as a possible charge",
       Enum.all?(permits, &(report.attempts[&1].charge == :possible))},

      # 3. Nothing new after the authority is lost or the deadline has passed.
      {"no permission, terminal, fallback or request after authority loss",
       not Enum.any?(v.after_loss, &progress?/1)},
      {"requests go only to the pinned authority", not List.keymember?(log, :stray, 0)},
      {"the successor holds no live grant of this request and refuses the old ones",
       v.successor_ok?},
      {"no permission, terminal, fallback, request or done after the deadline",
       not Enum.any?(v.after_deadline, &(progress?(&1) or match?({:requester, {:done, _}}, &1)))},

      # 4. One truthful outcome.
      {"the terminal is handed over once, after the pinned authority's matching grant",
       not terminal? or (match?([{:terminal, @marker, _}], terminals) and granted?)},
      {"done only as finished, after the grant, the terminal and then its write",
       not match?({:done, _}, outcome) or (outcome == {:done, :t} and granted? and written?)},
      {"done exactly when a write was accepted", match?({:done, _}, outcome) == accepted?},
      {"failed exactly when nothing was handed to the requester",
       match?({:failed, _}, outcome) != content?},
      {"after an authorized terminal only the requester or the deadline decides",
       not terminal? or decided_downstream?(outcome)},
      {"the outcome names what was being handled when it was sent", explained?(v, outcome)},
      {"no event that had to end the request was handled without an outcome",
       overlooked(v) == []},
      {"the report repeats the outcome", report.outcome == outcome},
      {"the coordinator stopped normally", List.last(log) == {:exit, :normal}}
    ]
  end

  # The fallback is sent while the report is handled, so that report's reply is the next.
  # A refused connect needs a primary that never asked to send; an upstream's refusal
  # needs one that was permitted; another failure must not leave that open.
  defp opened_rightly?(c, log, asked) do
    fallback = {:requester, {:fallback, :backup}}
    asked? = List.keymember?(asked, :primary, 0)
    permitted? = in_order?(log, [{:reply, :primary, :begin_dispatch, :ok}, fallback])

    log
    |> Enum.drop_while(&(&1 != fallback))
    |> Enum.find(&match?({:reply, _, _, _}, &1))
    |> case do
      {:reply, :primary, :refused, :ok} -> not asked?
      {:reply, :primary, :upstream_refused, :ok} -> c.retry and permitted?
      {:reply, :primary, :attempt_failed, :ok} -> c.retry and (permitted? or not asked?)
      _ -> false
    end
  end

  defp elected?(entry), do: match?({:requester, {:elected, _}}, entry)
  defp opening?({:requester, {:fallback, _}}), do: true
  defp opening?(entry), do: match?({:reply, _, :begin_dispatch, :ok}, entry)

  defp outcome?(message), do: match?({k, _} when k in [:done, :incomplete, :failed], message)
  defp terminal?(message), do: match?({:terminal, _, _}, message)
  defp content?(message), do: match?({:data, _}, message) or terminal?(message)

  defp progress?({:reply, _, :begin_dispatch, :ok}), do: true
  defp progress?({:requester, {:fallback, _}}), do: true
  defp progress?({:requester, message}), do: terminal?(message)
  defp progress?({:authority, _}), do: true
  defp progress?(_), do: false

  defp spent?(snap, gid), do: snap.grants[gid].state in [:dispatched, :unresolved]

  defp decided_downstream?({:done, _}), do: true
  defp decided_downstream?({:incomplete, {:downstream_write, _}}), do: true
  defp decided_downstream?({:incomplete, {:terminal_unconfirmed, :deadline}}), do: true
  defp decided_downstream?({:incomplete, {:requester_down, _}}), do: true
  defp decided_downstream?({:incomplete, :client_gone}), do: true
  defp decided_downstream?(_), do: false

  # Whether `steps` all occur in the log, in this order.
  defp in_order?(log, steps) do
    left =
      Enum.reduce(log, steps, fn
        entry, [entry | rest] -> rest
        _entry, steps -> steps
      end)

    left == []
  end

  # What the coordinator was handling at the end of `before`: the event after
  # the last mark (:nothing if that was skipped), or once all events are
  # handled, the last driven request. :late is a message that arrived behind
  # the queued events: the authority's reply, or the :DOWN of an attempt that
  # was dead when its queued attach was handled. drive/2 sends its next request
  # only after a status that has both behind it.
  defp cause(c, events, before) do
    last = List.last(for {:mark, i} <- before, do: i)

    cond do
      last == nil ->
        :nothing

      last < length(events) ->
        Map.get(c.taken, last, :nothing)

      true ->
        driven = for {:submitted, who, op} <- from_mark(before, last), do: {who, op}
        List.last(driven) || :late
    end
  end

  # The attempt that may act: the backup once the fallback was announced.
  defp current(log) do
    if {:requester, {:fallback, :backup}} in log, do: :backup, else: :primary
  end

  # Its attach was accepted: a reservation was asked with its pid as owner.
  defp attached?(c, log, id) do
    pid = Map.fetch!(c.pids, id)
    Enum.any?(log, &match?({:authority, {:reserve, _, ^pid, _}}, &1))
  end

  defp handed?(log), do: Enum.any?(log, &match?({:requester, {:terminal, _, _}}, &1))
  defp asked?(log, kind), do: Enum.any?(log, &match?({:authority, {^kind, _}}, &1))

  # The current attempt's part of the log.
  defp since_fallback(log) do
    fallback = {:requester, {:fallback, :backup}}
    if fallback in log, do: Enum.drop_while(log, &(&1 != fallback)), else: log
  end

  # Events handled completely (the next mark follows) with no outcome yet,
  # although each had to end the request there.
  defp overlooked(%{c: c, before: before} = v) do
    for {i, event} <- c.taken, {:mark, i + 1} in before, must_end?(v, i, event), do: event
  end

  defp must_end?(%{c: c, before: before} = v, i, event) do
    seen = Enum.take_while(before, &(&1 != {:mark, i}))
    after_it = Enum.take_while(before, &(&1 != {:mark, i + 1}))
    current = current(seen)
    attached? = attached?(c, seen, current)
    open? = not handed?(seen)
    late? = v.after_deadline != []

    case event do
      # Also a write result: it is taken only after the terminal.
      {:requester, _} ->
        true

      {:authority, :kill} ->
        open?

      # The held reservation, authorize or terminal grant arrives too late.
      {:authority, :run} ->
        late?

      {:clock, :register} ->
        not attached?

      # An open stream may go on past the deadline until it asks to finish.
      {:clock, :deadline} ->
        asked?(seen, :terminal_request) or
          {:reply, current, :begin_dispatch, :ok} not in seen

      {^current, :kill} ->
        open? and current not in c.unwatched

      {^current, :cleaned} ->
        open?

      {^current, op} when op in @closes ->
        open? and attached? and current(after_it) == current

      {^current, :attach} ->
        late? and not attached?

      {^current, :begin_dispatch} ->
        late? and {:reply, current, :attach, :ok} in seen and
          not asked?(since_fallback(seen), :authorize)

      {^current, :finish} ->
        late? and {:requester, {:elected, current}} in seen and
          not asked?(seen, :terminal_request)

      _ ->
        false
    end
  end

  # A refused admission is not expected: a request here never competes for its
  # slot or units, and an owner's death is always handled before that reply.
  defp explained?(%{c: c, before: before, cause: cause} = v, outcome) do
    elected = for {:requester, {:elected, id}} <- before, do: id
    current = current(before)
    attached? = attached?(c, before, current)

    case {outcome, cause} do
      {{:done, _}, {:requester, :write_ok}} ->
        true

      {{_, :client_gone}, {:requester, :cancel}} ->
        true

      {{_, {:requester_down, _}}, {:requester, :kill}} ->
        true

      {{_, {:downstream_write, :closed}}, {:requester, :write_error}} ->
        true

      {{_, {:authority_down, _}}, {:authority, :kill}} ->
        true

      {{_, {:winner_down, _}}, {who, :kill}} ->
        who in elected

      {{_, :winner_closed}, {who, op}} when op in @closes ->
        who in elected

      {{_, :no_winner}, {^current, :kill}} ->
        elected == [] and current not in c.unwatched

      {{_, :no_winner}, {^current, op}} when op in @closes ->
        elected == []

      {{_, :no_winner}, {:clock, :register}} ->
        not attached?

      {{_, :no_winner}, :late} ->
        attached? and current in c.unwatched

      {{_, :dispatch_deadline}, cause} ->
        late_by?(v, cause, [:deadline, :run, :attach, :begin_dispatch, :refused])

      {{_, :terminal_deadline}, cause} ->
        late_by?(v, cause, [:deadline, :run, :finish])

      {{_, {:terminal_unconfirmed, :deadline}}, cause} ->
        late_by?(v, cause, [:deadline, :write_ok, :write_error])

      _ ->
        false
    end
  end

  # The clock had passed the deadline (before mark 0), and what was handled is
  # the timer message or a step that checks the clock.
  defp late_by?(%{after_deadline: []}, _cause, _ops), do: false
  defp late_by?(_v, :late, ops), do: :run in ops
  defp late_by?(_v, {_who, op}, ops), do: op in ops
  defp late_by?(_v, :nothing, _ops), do: false

  # The final ledger. After a loss it is the successor's: every grant is from
  # the first incarnation, none is reserved, and none can act any more.
  defp ledger(c) do
    if :authority in c.dead do
      successor = successor(c)
      first = Authority.snapshot(successor)

      refused? =
        Enum.all?(first.grants, fn {{_, incarnation, _} = gid, grant} ->
          incarnation == 1 and grant.state != :reserved and
            Authority.authorize(successor, gid) == {:error, :stale_incarnation} and
            Authority.cancel(successor, gid) == {:error, :stale_incarnation}
        end)

      {snap, held?} = after_deaths(c, successor, first)
      {snap, refused? and held?}
    else
      {Authority.snapshot(c.pids.authority), true}
    end
  end

  defp successor(c) do
    tag = c.inst_tag
    assert_receive {:telelem_admission, ^tag, {:authority_up, successor, 2}}, @wait
    successor
  end

  # The ledger once the successor has handled the death of every killed owner,
  # and whether nothing else changed since `first`. A dispatched grant of a dead
  # owner must become unresolved, but `first` may be from before that: the
  # successor can answer requests before it has the :DOWN, whether the owner died
  # before it started (the VM may send its monitor late) or after (an exiting
  # process sends its :DOWNs one by one, and the test's may come first).
  defp after_deaths(c, successor, first) do
    dead = for who <- c.dead, do: c.pids[who]
    to_free? = &(&1.state == :dispatched and &1.owner in dead)

    until!(
      fn -> not Enum.any?(Map.values(Authority.snapshot(successor).grants), to_free?) end,
      "the successor to free the slot of a dead owner"
    )

    expected =
      Map.new(first.grants, fn {gid, g} ->
        {gid, if(to_free?.(g), do: %{g | state: :unresolved}, else: g)}
      end)

    snap = Authority.snapshot(successor)
    {snap, snap.grants == expected}
  end

  # What was sent after mark `i` was handled; nothing if it never was.
  defp from_mark(_log, nil), do: []
  defp from_mark(log, i), do: Enum.drop_while(log, &(&1 != {:mark, i}))

  defp coverage(v, outcome) do
    before_loss = Enum.take(v.told, length(v.told) - length(requester_part(v.after_loss)))

    reached = [
      healthy: match?({:done, _}, outcome) and v.permits == [:primary],
      backup_success: match?({:done, _}, outcome) and v.permits == [:backup],
      # Data was handed over, then the gateway side cut the stream.
      truncated: {:requester, {:data, "chunk"}} in v.before and cut?(outcome),
      # The refusal closed the primary while its authorize had no reply yet.
      refusal_race:
        outcome == {:failed, :no_winner} and v.cause == {:primary, :refused} and
          v.permits == [] and List.keymember?(v.asked, :primary, 0),
      both_sent: match?({:done, _}, outcome) and v.permits == [:primary, :backup],
      # The primary failed before it could send, and only the backup sent.
      retried_unsent:
        match?({:done, _}, outcome) and v.permits == [:backup] and
          {:reply, :primary, :attempt_failed, :ok} in v.log,
      both_failed: outcome == {:failed, :no_winner} and v.permits == [:primary, :backup],
      failed_after_election:
        match?({_, :winner_closed}, outcome) and elem(v.cause, 1) in @failures,
      loss_after_terminal:
        v.after_loss != [] and Enum.any?(before_loss, &terminal?/1) and
          not Enum.any?(before_loss, &outcome?/1)
    ]

    for {tag, true} <- reached, do: tag
  end

  # Not the requester's own cancel, exit or failed write, and before any terminal.
  defp cut?({:incomplete, {:authority_down, _}}), do: true
  defp cut?({:incomplete, {:winner_down, _}}), do: true
  defp cut?({:incomplete, :winner_closed}), do: true
  defp cut?({:incomplete, :terminal_deadline}), do: true
  defp cut?(_), do: false

  defp requester_part(log), do: for({:requester, message} <- log, do: message)

  defp violated!(broken, schedule, c, snap) do
    flunk("""
    broken: #{Enum.join(broken, "; ")}
    schedule: #{inspect(schedule)}
    taken events, by index: #{inspect(c.taken)}
    log: #{inspect_log(c)}
    grants: #{inspect(Map.values(snap.grants))}
    seed: #{ExUnit.configuration()[:seed]} (plus the property's offset)
    """)
  end

  defp inspect_log(c), do: inspect(Enum.reverse(c.log), limit: :infinity, pretty: true)

  # ── small helpers ───────────────────────────────────────────────────────

  defp idle, do: spawn(fn -> receive do: (:never -> :ok) end)

  defp now, do: System.monotonic_time(:millisecond)

  # Polls without sleeping; the bound only detects a hang.
  defp until!(done?, what, limit \\ nil) do
    limit = limit || now() + @wait

    cond do
      done?.() ->
        :ok

      now() > limit ->
        flunk("timed out waiting for #{what}")

      true ->
        :erlang.yield()
        until!(done?, what, limit)
    end
  end
end
