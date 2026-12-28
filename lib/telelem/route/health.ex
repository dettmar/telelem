defmodule Telelem.Route.Health do
  @moduledoc """
  Pure rule that chooses between a route's preferred deployment and its backup
  while the preferred one keeps failing. `Telelem.Serve.Switch` holds the state
  and is what the serving path asks.

      new(now_ms) -> state
      choose(state, now_ms, deadline_ms) -> {:preferred | :backup, ticket, state}
      report(state, now_ms, ticket, :output | verdict) -> state
      verdict(ending, upstream, now_ms, deadline_ms) -> :complete | :failed | :none

  The choice is made once per request, before anything is sent. The rule never
  refuses a request and never has one sent again. (The one try at the backup after a
  refusal, or after another failure on a route that opted in, is the coordinator's. Here it is one verdict: the preferred deployment failed.)
  Time is an argument, in the caller's monotonic milliseconds (which may be negative).
  The state has a fixed size and holds no list of requests.

  ## The rule

   1. **Leave.** At home, on the preferred deployment, a failure adds 6 points
      and a first output removes 1, between 0 and 25. At 25, new requests go to
      the backup.
   2. **Trial.** While away, one live request at a time goes to the preferred
      deployment: at the earliest 60 s after the move or after the last failed
      trial, and at most one request in ten. One complete answer moves traffic
      back. A trial that has not reported by its deadline failed then.
   3. **Stay only while the backup delivers.** Traffic also goes back when
        * ten requests have ended without a complete answer. They are the first
          ten chosen since the backup's last complete answer, so fast errors
          cannot outrun healthy streams that are still running. If some of them
          never report, the last of their deadlines ends the stay; or
        * ten requests were chosen without any first output from the backup.
          The next ones go to the preferred deployment without a ticket. 30 s
          after the first of the ten was chosen, the stay is over.
   4. **A backup that failed must prove itself.** After such a return, the next
      move needs one complete trial answer from the backup. That trial starts
      when the preferred deployment has 25 points again, under the limits of
      point 2.

  ## Tickets and reports

  A ticket says what a request can still influence. The caller reports `:output`
  for it at the first output, and then exactly one verdict. A report changes
  nothing if it is from before the last move or for a trial that is over. Each
  trial has its own number. A trial that has not reported by its deadline is over
  at the next choice. The 60 s to the next one then count from that deadline, so
  a timeout reported just after that choice cannot shorten them. A `nil` ticket
  has no influence.

  ## Known limits

    * A move does not compare the two deployments. If the preferred one fails
      some requests and the backup fails more, but still completes some, traffic
      stays on the worse one between trials.
    * That a backup gives output but never completes is known only when its
      answers end. All requests chosen until then are lost.
    * Slow but correct answers are not noticed.
  """

  @failure_points 6
  @leave_at 25
  @trial_wait_ms 60_000
  @trial_every 10
  @max_unfinished 10
  @max_unanswered 10
  @unanswered_ms 30_000

  @enforce_keys [:due, :unanswered_since]
  defstruct [
    # The earliest time of the next trial, and when the first of the
    # `unanswered` choices was made.
    :due,
    :unanswered_since,
    # Who gets new requests, and the number of this stay.
    on: :preferred,
    stay: 0,
    # Source of every number below; only grows.
    seq: 0,
    # Points against the preferred deployment.
    score: 0,
    # Whether the backup may be used without a trial.
    trusted: true,
    # The open trial's number and deadline, and the choices since the last one.
    trial: nil,
    trial_deadline: nil,
    since_trial: @trial_every - 1,
    # Choices since the backup's last first output.
    unanswered: 0,
    # The first ten requests chosen since the backup's last complete answer.
    batch: 0,
    batch_chosen: 0,
    batch_ended: 0,
    batch_deadline: nil
  ]

  @type deployment :: :preferred | :backup
  @opaque t :: %__MODULE__{}
  @opaque ticket ::
            nil
            | {:trial, pos_integer()}
            | {:home, non_neg_integer()}
            | {:away, pos_integer(), pos_integer() | nil}
  @type verdict :: :complete | :failed | :none

  @doc """
  Whether a whole answer with this status, and no usable stream, is a failure of the
  deployment. Any other status is about the request. `Telelem.Wire.Upstream` asks the same
  ("Other failures").
  """
  defguard is_failed_status(code) when code in 500..599 or code in [401, 408, 429]

  @doc "At home, with everything cleared."
  @spec new(integer()) :: t()
  def new(now) when is_integer(now), do: %__MODULE__{due: now, unanswered_since: now}

  @doc "Chooses the deployment for one new request. `deadline` is that request's own."
  @spec choose(t(), integer(), integer()) :: {deployment(), ticket(), t()}
  def choose(%__MODULE__{} = s, now, deadline) when is_integer(now) and is_integer(deadline) do
    s =
      %{s | seq: s.seq + 1, since_trial: s.since_trial + 1}
      |> expire_trial(now)
      |> expire_stay(now)

    cond do
      trial_due?(s, now) ->
        s = %{s | trial: s.seq, trial_deadline: deadline, since_trial: 0}
        {other(s.on), {:trial, s.seq}, s}

      s.on == :preferred ->
        {:preferred, {:home, s.stay}, s}

      s.unanswered == @max_unanswered ->
        {:preferred, nil, s}

      true ->
        away(s, now, deadline)
    end
  end

  @doc "Records a first output or a final verdict for `ticket`."
  @spec report(t(), integer(), ticket(), :output | verdict()) :: t()
  def report(%__MODULE__{} = s, now, ticket, what)
      when is_integer(now) and what in [:output, :complete, :failed, :none],
      do: apply_report(s, now, ticket, what)

  @doc """
  The verdict on one request to one deployment, from what the requester knows.

  `ending` is `{:fallback, :backup}` as soon as the requester sees it, since that
  proves that the preferred deployment refused the connection or the request, or failed in
  another way before any output reached the client, whatever the backup does next.
  Else it is the `outcome` of `Telelem.Serve.Requester`'s evidence, with that
  evidence's `upstream`. `now` is when the ending was seen: a stream cut at or
  after the deadline says nothing about the upstream.
  """
  @spec verdict(term(), term(), integer(), integer()) :: verdict()
  def verdict({:fallback, :backup}, _upstream, _now, _deadline), do: :failed
  def verdict(:done, _upstream, _now, _deadline), do: :complete

  def verdict({:failed, :no_winner}, {:status, code}, _now, _deadline)
      when is_failed_status(code),
      do: :failed

  def verdict({:failed, :no_winner}, upstream, _now, _deadline)
      when upstream in [:timeout, :deadline, :other],
      do: :failed

  def verdict({:incomplete, :winner_closed}, _upstream, now, deadline) when now < deadline,
    do: :failed

  def verdict(_ending, _upstream, _now, _deadline), do: :none

  ## Choosing

  defp expire_trial(%{trial: n, trial_deadline: d} = s, now) when n != nil and now > d,
    do: %{s | trial: nil, due: d + @trial_wait_ms}

  defp expire_trial(s, _now), do: s

  defp expire_stay(%{on: :backup} = s, now) do
    silent? = s.unanswered == @max_unanswered and now > s.unanswered_since + @unanswered_ms
    unfinished? = s.batch_chosen == @max_unfinished and now > s.batch_deadline
    if silent? or unfinished?, do: backup_failed(s, now), else: s
  end

  defp expire_stay(s, _now), do: s

  defp trial_due?(s, now) do
    wanted? = s.on == :backup or (s.score == @leave_at and not s.trusted)
    wanted? and s.trial == nil and now >= s.due and s.since_trial >= @trial_every
  end

  defp away(s, now, deadline) do
    since = if s.unanswered == 0, do: now, else: s.unanswered_since
    s = %{s | unanswered: s.unanswered + 1, unanswered_since: since}

    if s.batch_chosen == @max_unfinished do
      {:backup, {:away, s.stay, nil}, s}
    else
      # No zero as the first bound: monotonic time may be negative.
      last = if s.batch_chosen == 0, do: deadline, else: max(s.batch_deadline, deadline)
      s = %{s | batch_chosen: s.batch_chosen + 1, batch_deadline: last}
      {:backup, {:away, s.stay, s.batch}, s}
    end
  end

  defp other(:preferred), do: :backup
  defp other(:backup), do: :preferred

  ## Reports

  defp apply_report(%{trial: n} = s, now, {:trial, n}, what) do
    case what do
      :output -> s
      :none -> %{s | trial: nil}
      :failed -> %{s | trial: nil, due: now + @trial_wait_ms}
      :complete -> trial_passed(s, now)
    end
  end

  defp apply_report(%{stay: stay} = s, now, {:home, stay}, what) do
    case what do
      :output -> %{s | score: max(s.score - 1, 0)}
      :failed -> leave(%{s | score: min(s.score + @failure_points, @leave_at)}, now)
      _ -> s
    end
  end

  defp apply_report(%{stay: stay} = s, now, {:away, stay, batch}, what) do
    cond do
      what == :output -> %{s | unanswered: 0}
      what == :complete -> new_batch(s)
      batch == s.batch -> unfinished(%{s | batch_ended: s.batch_ended + 1}, now)
      true -> s
    end
  end

  # No ticket, a trial that is over, or a request from before the last move.
  defp apply_report(s, _now, _ticket, _what), do: s

  defp trial_passed(%{on: :backup} = s, now), do: move(s, :preferred, now)

  defp trial_passed(%{on: :preferred} = s, now),
    do: move(%{s | trusted: true}, :backup, now + @trial_wait_ms)

  defp leave(%{score: @leave_at, trusted: true} = s, now),
    do: move(s, :backup, now + @trial_wait_ms)

  defp leave(s, _now), do: s

  defp unfinished(%{batch_ended: @max_unfinished} = s, now), do: backup_failed(s, now)
  defp unfinished(s, _now), do: s

  ## Moves

  defp backup_failed(s, now), do: move(%{s | trusted: false}, :preferred, now)

  # A new stay number: every ticket from before has no influence from here on.
  # `due` is the earliest time of the next trial.
  defp move(s, to, due) do
    seq = s.seq + 1
    s = %{s | on: to, stay: seq, seq: seq, score: 0, trial: nil, due: due, unanswered: 0}
    new_batch(s)
  end

  defp new_batch(s) do
    seq = s.seq + 1
    %{s | seq: seq, batch: seq, batch_chosen: 0, batch_ended: 0}
  end
end
