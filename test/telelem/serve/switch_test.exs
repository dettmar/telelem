defmodule Telelem.Serve.SwitchTest do
  @moduledoc """
  The shared state around `Telelem.Route.Health`: which report counts, that requests at the
  same time cannot break the rule's limits, and that nothing here can hold up a request or
  grow. The rule has its own tests (`route/health_test.exs`), and the requests themselves
  are in `route_store/route_switch_test.exs`.

      scripts/mix test test/telelem/serve/switch_test.exs --seed 0
  """
  use ExUnit.Case, async: true

  alias Telelem.Serve.Switch
  alias Telelem.Test.Serve.SwitchLog, as: Log

  setup do
    pid = start_supervised!({Switch, []}, restart: :temporary)
    %{pid: pid, table: Switch.table(pid)}
  end

  test "five reported failures send the next request to the backup", %{table: t} do
    for _ <- 1..5 do
      assert {:preferred, ticket} = choose(t, 1)
      assert Switch.report(ticket, :failed) == :ok
    end

    assert {:backup, _} = choose(t, 1)
  end

  test "a newer revision starts at home; an older one gets no ticket and changes nothing",
       %{table: t} do
    old = for _ <- 1..5, do: elem(choose(t, 1), 1)
    :ok = Log.put(t, 1, &Log.away/1)
    assert {:backup, away} = choose(t, 1)

    assert {:preferred, fresh} = choose(t, 2)
    assert %{on: :preferred, stay: 0, score: 0} = cleared = Log.health(t)

    # The rule's own ticket is the same as five of the old ones: only the revision differs.
    assert elem(hd(old), 2) == elem(fresh, 2)
    for ticket <- [away | old], do: Switch.report(ticket, :failed)
    assert Log.health(t) == cleared

    assert choose(t, 1) == {:preferred, nil}
    assert Log.health(t) == cleared
    Switch.report(fresh, :failed)
    assert %{score: 6} = Log.health(t)
  end

  # ── many at once ────────────────────────────────────────────────────────

  test "at once: every choice counts, none twice", %{table: t} do
    for round <- 1..20 do
      :ok = Log.put(t, 1, &Log.home/1)
      tickets = at_once(200, fn -> elem(choose(t, 1), 1) end)
      # Without a ticket it was not counted: it gave up after too many failed swaps.
      counted = Enum.count(tickets, & &1)
      assert {round, Log.health(t).seq} == {round, counted}
    end
  end

  test "at once, with a trial due: exactly one trial and ten others to the backup", %{table: t} do
    for round <- 1..20 do
      :ok = Log.put(t, 1, &(&1 |> Log.away() |> Log.trial_due()))
      all = at_once(200, fn -> choose(t, 1) end)
      trials = for {:preferred, {_, _, {:trial, n}}} <- all, do: n
      to_backup = for {:backup, {_, _, {:away, _, _}}} <- all, do: 1
      assert {round, length(trials), length(to_backup)} == {round, 1, 10}
      # The others go to the preferred deployment without influence.
      assert Enum.count(all, &(&1 == {:preferred, nil})) == 189
      assert %{unanswered: 10, batch_chosen: 10, trial: n} = Log.health(t)
      assert trials == [n]
    end
  end

  test "at once: ten reports without a complete answer end the stay once", %{table: t} do
    for _ <- 1..20 do
      :ok = Log.put(t, 1, &Log.away/1)
      stay = Log.health(t).stay
      tickets = for _ <- 1..10, do: elem(choose(t, 1), 1)
      parent = self()
      # Each ends as often as it is told: a second report of one ticket would show here.
      for ticket <- tickets,
          do: spawn_link(fn -> send(parent, Switch.report(ticket, :failed)) end)

      for _ <- tickets, do: assert_receive(:ok, 5_000)
      assert %{on: :preferred, trusted: false, score: 0} = state = Log.health(t)
      assert state.stay > stay
    end
  end

  # ── a stuck or lost owner ───────────────────────────────────────────────

  test "a stuck owner changes nothing: no wait, no message, no growth", %{pid: pid, table: t} do
    :ok = Log.put(t, 1, &Log.away/1)
    true = :erlang.suspend_process(pid)
    size = {:ets.info(t, :size), :ets.info(t, :memory)}

    {us, _} =
      :timer.tc(fn ->
        for _ <- 1..10_000 do
          {:backup, ticket} = choose(t, 1)
          Switch.report(ticket, :output)
          Switch.report(ticket, :complete)
        end
      end)

    # 10,000 requests in far less than the wait of one blocked call each.
    assert us < 5_000_000
    assert Process.info(pid, :message_queue_len) == {:message_queue_len, 0}
    assert Process.info(self(), :messages) == {:messages, []}
    assert {1, memory} = {:ets.info(t, :size), :ets.info(t, :memory)}
    # Only the numbers in the row can take a word more or less.
    assert_in_delta memory, elem(size, 1), 16
    true = :erlang.resume_process(pid)
  end

  test "a lost owner: the preferred deployment at once, no ticket, and reports do nothing",
       %{pid: pid, table: t} do
    :ok = Log.put(t, 1, &Log.away/1)
    assert {:backup, ticket} = choose(t, 1)
    ref = Process.monitor(pid)
    Process.exit(pid, :kill)
    assert_receive {:DOWN, ^ref, :process, ^pid, :killed}, 2_000
    # The table goes with its owner, at the latest right after its exit.
    until!(fn -> :ets.info(t) == :undefined end)

    {us, _} =
      :timer.tc(fn ->
        for _ <- 1..1_000 do
          assert choose(t, 1) == {:preferred, nil}
          assert Switch.report(ticket, :failed) == :ok
        end
      end)

    assert us < 1_000_000
  end

  test "without a ticket a report does nothing" do
    assert Switch.report(nil, :failed) == :ok
  end

  test "table/1 knows only a live switch" do
    {:ok, bare} = Supervisor.start_link([], strategy: :one_for_one)
    dead = spawn(fn -> :ok end)
    for x <- [bare, self(), dead, nil, :name], do: assert(Switch.table(x) == nil)
    assert Process.alive?(bare)
  end

  defp choose(t, rev), do: Switch.choose(t, rev, now() + 10_000)

  # Released together, so that they meet in the swap.
  defp at_once(n, fun) do
    tasks = for _ <- 1..n, do: Task.async(fn -> receive(do: (:go -> fun.())) end)
    for task <- tasks, do: send(task.pid, :go)
    Task.await_many(tasks, 10_000)
  end

  defp until!(f, until \\ now() + 2_000) do
    cond do
      f.() -> :ok
      now() >= until -> flunk("not reached in time")
      true -> until!(f, until)
    end
  end

  defp now, do: System.monotonic_time(:millisecond)
end
