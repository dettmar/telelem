defmodule Telelem.Test.Serve.SwitchLog do
  @moduledoc """
  What a `Telelem.Serve.Switch` answered and was told: the calls of `choose/3` and
  `report/2` in any process, by an isolated `:trace` session. Also puts its rule into a
  given state, so that a test need not wait 60 s for a trial.

  A switch is named by its owner's pid or by its table. Nothing here asks the owner.
  """
  import ExUnit.Assertions

  alias Telelem.Route.Health
  alias Telelem.Serve.Switch

  @doc "Starts the log of one switch, for the calling test."
  def start(switch) do
    # A process of its own, since a tracer's own calls are not traced.
    collector = spawn_link(fn -> collect([]) end)
    session = :trace.session_create(:switch_log, collector, [])
    ExUnit.Callbacks.on_exit(fn -> :trace.session_destroy(session) end)
    {:module, _} = Code.ensure_loaded(Switch)
    returned = [{:_, [], [{:return_trace}]}]
    1 = :trace.function(session, {Switch, :choose, 3}, returned, [])
    1 = :trace.function(session, {Switch, :report, 2}, true, [])
    :trace.process(session, :all, true, [:call, :strict_monotonic_timestamp])
    {session, collector, table(switch)}
  end

  @doc """
  Since the last call, in order: `{:choose, ticket}` for each choice, with the rule's own
  ticket, and `{ticket, what}` for each report.
  """
  def take({session, collector, table}) do
    ref = :trace.delivered(session, :all)
    assert_receive {:trace_delivered, :all, ^ref}, 5_000
    send(collector, {:take, self(), ref})
    assert_receive {^ref, calls}, 5_000
    {log, _} = calls |> Enum.sort() |> Enum.flat_map_reduce(%{}, &entry(&1, &2, table))
    log
  end

  @doc "`take/1` without the tickets."
  def reports(log) do
    for {x, y} <- take(log), do: if(x == :choose, do: :choose, else: y)
  end

  defp collect(calls) do
    receive do
      {:trace_ts, pid, :call, {Switch, name, args}, at} ->
        collect([{at, pid, name, args} | calls])

      {:trace_ts, pid, :return_from, _, result, at} ->
        collect([{at, pid, :chose, result} | calls])

      {:take, from, ref} ->
        send(from, {ref, calls})
        collect([])
    end
  end

  # `asked`: the table that each process is asking.
  defp entry({_, pid, :choose, [table | _]}, asked, _), do: {[], Map.put(asked, pid, table)}

  defp entry({_, pid, :chose, {_to, ticket}}, asked, table) do
    if asked[pid] == table,
      do: {[{:choose, ticket && elem(ticket, 2)}], asked},
      else: {[], asked}
  end

  defp entry({_, _, :report, [{table, _, ticket}, what]}, asked, table),
    do: {[{ticket, what}], asked}

  defp entry(_, asked, _), do: {[], asked}

  @doc "The rule's state."
  def health(switch) do
    [{:state, _, _, health}] = :ets.lookup(table(switch), :state)
    health
  end

  @doc "Changes the rule's state, as that of revision `rev`, also while requests run."
  def put(switch, rev, fun) do
    table = table(switch)
    [{:state, version, _, health}] = :ets.lookup(table, :state)
    row = {:state, version + 1, rev, fun.(health)}

    case :ets.select_replace(table, [{{:state, version, :_, :_}, [], [{:const, row}]}]) do
      1 -> :ok
      0 -> put(table, rev, fun)
    end
  end

  @doc "The table of an owner, also of a suspended one."
  def table(pid) when is_pid(pid) do
    [table] = for t <- :ets.all(), :ets.info(t, :owner) == pid, do: t
    table
  end

  def table(table), do: table

  @doc "At home, with everything cleared."
  def home(_health \\ nil), do: Health.new(now())

  @doc "Just moved to the backup: five failures of the preferred deployment."
  def away(_health \\ nil) do
    Enum.reduce(1..5, home(), fn _, h ->
      {:preferred, ticket, h} = Health.choose(h, now(), now() + 1_000)
      Health.report(h, now(), ticket, :failed)
    end)
  end

  @doc "As if the wait for the next trial, in time and in requests, were over."
  def trial_due(health), do: %{health | due: now(), since_trial: 10}

  defp now, do: System.monotonic_time(:millisecond)
end
