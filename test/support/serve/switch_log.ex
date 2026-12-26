defmodule Telelem.Test.Serve.SwitchLog do
  @moduledoc """
  What a `Telelem.Serve.Switch` answered and was told, seen from outside: the messages of
  its process, by an isolated `:trace` session. Also puts it into a given state, so
  that a test need not wait 60 s for a trial.
  """
  import ExUnit.Assertions

  alias Telelem.Route.Health
  alias Telelem.Serve.Switch

  @doc "Starts the log of the switch that `sup` has now. The calling test gets the trace."
  def start(sup) do
    pid = Switch.current(sup)
    session = :trace.session_create(:switch_log, self(), [])
    ExUnit.Callbacks.on_exit(fn -> :trace.session_destroy(session) end)
    1 = :trace.process(session, pid, true, [:receive, :send])
    {session, pid}
  end

  @doc """
  Since the last call, in order: `{:choose, ticket}` for each choice it made, with the
  rule's own ticket, and `{ticket, what}` for each report.
  """
  def take({session, pid}) do
    ref = :trace.delivered(session, pid)
    assert_receive {:trace_delivered, ^pid, ^ref}, 5_000
    drain(pid)
  end

  @doc "`take/1` without the tickets."
  def reports(log) do
    for {x, y} <- take(log), do: if(x == :choose, do: :choose, else: y)
  end

  defp drain(pid) do
    receive do
      {:trace, ^pid, :send, {_, {to, ticket}}, _} when to in [:preferred, :backup] ->
        [{:choose, ticket} | drain(pid)]

      {:trace, ^pid, :receive, {:"$gen_cast", {:report, _rev, ticket, what}}} ->
        [{ticket, what} | drain(pid)]

      {:trace, ^pid, :receive, _} ->
        drain(pid)

      {:trace, ^pid, :send, _, _} ->
        drain(pid)
    after
      0 -> []
    end
  end

  @doc "The rule's state, once everything sent to the switch before was handled."
  def health(sup), do: :sys.get_state(Switch.current(sup)).health

  @doc "Changes the rule's state, as that of revision `rev`."
  def put(sup, rev, fun) do
    :sys.replace_state(Switch.current(sup), &%{&1 | rev: rev, health: fun.(&1.health)})
    :ok
  end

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
