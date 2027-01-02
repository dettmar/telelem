defmodule Telelem.Serve.Switch do
  @moduledoc """
  The shared state of `Telelem.Route.Health` for a gateway's tenant and route. It
  decides nothing itself: that module has the rule.

      start_link([]) -> {:ok, pid}
      table(pid) -> table                       # once, at setup
      choose(table, rev, deadline_ms) -> {:preferred | :backup, ticket | nil}
      report(ticket, :output | :complete | :failed | :none) -> :ok

  `Telelem.Serve.Ingress` asks once per request, when its body has been read and before
  anything is sent, and only if the route's revision allows a backup and both deployments
  are bound. `rev` is the number of the revision pinned for that request.

  ## No process in a request's way

  The state is one row of a public ETS table. `choose/3` and `report/2` run in the
  request's own process: read the row, apply the pure rule, and write the result
  only if the row is still the one that was read (one atomic compare and swap on
  its version). If another request was first, read again.

  No message is sent, so nothing can queue, and no request waits for a process. The
  process here only owns the table. It can be stuck without any effect.

  **Exact.** Every change is one successful swap on the state that it was computed
  from, so the changes have one order, as in a single process. The rule's limits
  (one open trial, one request in ten, ten without output) hold for that order, with
  any number of requests at once. The clock is read after the row, so time does not
  run backwards from one change to the next.

  **Bounded.** A swap fails only because another request's succeeded. After
  100 failures in a row, `choose/3` gives `{:preferred, nil}` and `report/2` drops
  the report; neither has changed anything. A dropped report is like one from a
  request whose process died (next section). The memory is that one row: a version,
  a revision number and the rule's fixed set of numbers. It has no list of requests,
  no tenant and no deployment.

  ## Reports

  Whoever ends the request reports for its ticket: `:output` at the first
  output, then exactly one verdict. `Telelem.Serve.Primary` reports `:none` if the
  request does not get as far as a running attempt, else `Telelem.Serve.Requester` reports. After a refusal by
  the preferred deployment that opened the backup, the verdict is `:failed` at once, and
  nothing about the backup follows. If the requesting process dies there is no report; then the
  request's deadline ends the trial or the group of ten that it was in.

  A ticket names this table, the revision and the rule's own ticket. The rule numbers
  its tickets from the start for each revision; without the revision, an old ticket
  could pass for a new one.

  ## Revisions

  A newer revision starts at home, on its own preferred deployment, with
  everything cleared. A request pinned to an older one gets no ticket and has no
  influence.

  ## Loss

  If the owner is gone, so is the table. Then `choose/3` gives `{:preferred, nil}` at
  once, the routing without a switch, and `report/2` does nothing. Nothing starts
  another: the owner runs no code after its start that could fail.

  The clock is `System.monotonic_time(:millisecond)`, and `deadline_ms` is in it.
  """
  use GenServer

  alias Telelem.Route.Health

  @tries 100

  @type table :: :ets.tid()
  @opaque ticket :: {table(), pos_integer(), Health.ticket()}

  @doc "Starts the owner of a new table, linked to the caller. No options are accepted."
  @spec start_link([]) :: GenServer.on_start()
  def start_link([]), do: GenServer.start_link(__MODULE__, :ok)

  @doc "The table of a live local switch, else nil. A call: for setup only, never per request."
  @spec table(term()) :: table() | nil
  def table(pid) do
    if is_pid(pid) and node(pid) == node() and
         :proc_lib.translate_initial_call(pid) == {__MODULE__, :init, 1},
       do: GenServer.call(pid, :table)
  end

  @doc "Where one new request goes, and its ticket. `deadline` is the request's own."
  @spec choose(table(), pos_integer(), integer()) :: {Health.deployment(), ticket() | nil}
  def choose(table, rev, deadline) do
    chosen =
      update(table, fn
        current, _health, _now when rev < current ->
          :unchanged

        current, health, now ->
          health = if rev > current, do: Health.new(now), else: health
          {to, ticket, health} = Health.choose(health, now, deadline)
          {{to, ticket}, rev, health}
      end)

    case chosen do
      {to, ticket} when ticket != nil -> {to, {table, rev, ticket}}
      # The rule gives no ticket only with the preferred deployment.
      _ -> {:preferred, nil}
    end
  end

  @doc "Reports a first output or the one verdict. Without a ticket it does nothing."
  @spec report(ticket() | nil, :output | Health.verdict()) :: :ok
  def report(nil, _what), do: :ok

  def report({table, rev, ticket}, what) do
    update(table, fn
      ^rev, health, now -> {:ok, rev, Health.report(health, now, ticket, what)}
      _newer, _health, _now -> :unchanged
    end)

    :ok
  end

  # `fun` gets the row's revision and state and the time. Its result, or :unchanged.
  defp update(table, fun, tries \\ @tries)
  defp update(_table, _fun, 0), do: :unchanged

  defp update(table, fun, tries) do
    with [{:state, version, rev, health}] <- read(table),
         {result, new_rev, new_health} <- fun.(rev, health, now()) do
      cond do
        {new_rev, new_health} == {rev, health} -> result
        swap(table, version, {:state, version + 1, new_rev, new_health}) -> result
        true -> update(table, fun, tries - 1)
      end
    else
      _ -> :unchanged
    end
  end

  # A lost table reads as empty, and a swap on one fails.
  defp read(table) do
    :ets.lookup(table, :state)
  rescue
    ArgumentError -> []
  end

  defp swap(table, version, row) do
    :ets.select_replace(table, [{{:state, version, :_, :_}, [], [{:const, row}]}]) == 1
  rescue
    ArgumentError -> false
  end

  # ── the owner ───────────────────────────────────────────────────────────

  @impl true
  def init(:ok) do
    table = :ets.new(__MODULE__, [:set, :public])
    true = :ets.insert(table, {:state, 1, 0, Health.new(now())})
    {:ok, table}
  end

  @impl true
  def handle_call(:table, _from, table), do: {:reply, table, table}

  defp now, do: System.monotonic_time(:millisecond)
end
