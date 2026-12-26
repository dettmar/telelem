defmodule Telelem.Serve.Switch do
  @moduledoc """
  The one process that holds the state of `Telelem.Route.Health` for a gateway's
  tenant and route. It decides nothing itself: that module has the rule.

      start_supervisor() -> {:ok, sup}
      choose(sup, rev, deadline_ms) -> {:preferred | :backup, ticket | nil}
      report(ticket, :output | :complete | :failed | :none) -> :ok

  `Telelem.Serve.Ingress` asks once per request, before anything is sent, and
  only if the route's revision allows a backup and both deployments are bound.
  `rev` is the number of the revision pinned for that request.

  ## Reports

  Whoever ends the request reports for its ticket: `:output` at the first
  output, then exactly one verdict. `Telelem.Serve.Ingress` and
  `Telelem.Serve.Primary` report `:none` if the request does not get as far as a
  running attempt, else `Telelem.Serve.Requester` reports. After a proved refusal
  of the preferred deployment the verdict is `:failed` at once, and nothing about
  the backup follows. If the requesting process dies there is no report; then the
  request's deadline ends the trial or the group of ten that it was in.

  A ticket names this process, the revision and the rule's own ticket. So a
  report changes nothing if the switch was restarted, or if the route was changed
  since. The rule numbers its tickets from the start for each revision; without
  the revision, an old ticket could pass for a new one.

  ## Revisions

  A newer revision starts at home, on its own preferred deployment, with
  everything cleared. A request pinned to an older one gets no ticket and has no
  influence.

  ## Loss

  The switch never fails a request. If it is gone, or does not answer within
  `call_ms/0` in all, `choose/3` gives `{:preferred, nil}`: the routing without a
  switch. A question that the caller has given up on is not counted when the
  switch gets to it. In the rare case that only the answer comes too late, it is
  counted like a request whose process died.

  The supervisor starts a lost switch again, at home, at most 3 times within
  60 s. One crash more ends the supervisor too, and nothing starts another.

  The state is a revision number and the rule's fixed set of numbers: no list of
  requests, no tenant and no deployment. The clock is
  `System.monotonic_time(:millisecond)`, read here, and `deadline_ms` is in it.
  """
  use GenServer

  alias Telelem.Route.Health

  @call_ms 100
  @restarts [max_restarts: 3, max_seconds: 60]

  @opaque ticket :: {pid(), pos_integer(), Health.ticket()}

  @doc "Starts a switch. No options are accepted."
  @spec start_link([]) :: GenServer.on_start()
  def start_link([]), do: GenServer.start_link(__MODULE__, :ok)

  @doc "Starts a supervisor with one switch (\"Loss\"), linked to the caller."
  @spec start_supervisor([]) :: Supervisor.on_start()
  def start_supervisor([] \\ []),
    do: Supervisor.start_link([{__MODULE__, []}], [strategy: :one_for_one] ++ @restarts)

  @doc "Whether `pid` is a live local supervisor from `start_supervisor/1`, with its switch."
  @spec supervisor?(term()) :: boolean()
  def supervisor?(pid) do
    is_pid(pid) and node(pid) == node() and
      match?({:supervisor, _, _}, :proc_lib.translate_initial_call(pid)) and
      is_pid(current(pid))
  end

  @doc "The switch that the supervisor has now, or nil. It may be gone by the time it is used."
  @spec current(pid()) :: pid() | nil
  def current(sup), do: current(sup, now() + @call_ms)

  @doc "The longest wait of `choose/3`, in ms."
  def call_ms, do: @call_ms

  @doc "Where one new request goes, and its ticket. `deadline` is the request's own."
  @spec choose(pid(), pos_integer(), integer()) :: {Health.deployment(), ticket() | nil}
  def choose(sup, rev, deadline) do
    until = min(now() + @call_ms, deadline)

    with pid when is_pid(pid) <- current(sup, until),
         {to, ticket} when ticket != nil <- call(pid, {:choose, rev, deadline, until}, until) do
      {to, {pid, rev, ticket}}
    else
      # The rule gives no ticket only with the preferred deployment.
      _ -> {:preferred, nil}
    end
  end

  @doc "Reports a first output or the one verdict. Never waits; without a ticket it does nothing."
  @spec report(ticket() | nil, :output | Health.verdict()) :: :ok
  def report(nil, _what), do: :ok
  def report({pid, rev, ticket}, what), do: GenServer.cast(pid, {:report, rev, ticket, what})

  defp current(sup, until) do
    case call(sup, :which_children, until) do
      [{__MODULE__, pid, _, _}] when is_pid(pid) -> pid
      _ -> nil
    end
  end

  # An answer after the limit is dropped (the call's alias is gone).
  defp call(pid, message, until) do
    GenServer.call(pid, message, max(until - now(), 0))
  catch
    :exit, _ -> :no_answer
  end

  # ── server ──────────────────────────────────────────────────────────────

  @impl true
  def init(:ok), do: {:ok, %{rev: 0, health: Health.new(now())}}

  @impl true
  def handle_call({:choose, rev, deadline, until}, _from, s) do
    now = now()

    if now >= until or rev < s.rev do
      {:reply, :none, s}
    else
      s = if rev > s.rev, do: %{rev: rev, health: Health.new(now)}, else: s
      {to, ticket, health} = Health.choose(s.health, now, deadline)
      {:reply, {to, ticket}, %{s | health: health}}
    end
  end

  @impl true
  def handle_cast({:report, rev, ticket, what}, %{rev: rev} = s),
    do: {:noreply, %{s | health: Health.report(s.health, now(), ticket, what)}}

  def handle_cast({:report, _older, _ticket, _what}, s), do: {:noreply, s}

  defp now, do: System.monotonic_time(:millisecond)
end
