defmodule Telelem.Serve.SwitchTest do
  @moduledoc """
  The process around `Telelem.Route.Health`: which report counts, and that nothing here can
  hold up or fail a request. The rule has its own tests (`route/health_test.exs`), and the
  requests themselves are in `route_store/route_switch_test.exs`.

      scripts/mix test test/telelem/serve/switch_test.exs --seed 0
  """
  use ExUnit.Case, async: true

  alias Telelem.Serve.Switch
  alias Telelem.Test.Serve.SwitchLog, as: Log

  @t 2_000

  setup do
    %{sup: start_supervised!(spec(:switch))}
  end

  defp spec(id),
    do: %{
      id: id,
      start: {Switch, :start_supervisor, []},
      type: :supervisor,
      restart: :temporary
    }

  test "five reported failures send the next request to the backup", %{sup: sup} do
    for _ <- 1..5 do
      assert {:preferred, ticket} = choose(sup, 1)
      assert Switch.report(ticket, :failed) == :ok
    end

    assert {:backup, _} = choose(sup, 1)
  end

  test "a newer revision starts at home; an older one gets no ticket and changes nothing",
       %{sup: sup} do
    old = for _ <- 1..5, do: elem(choose(sup, 1), 1)
    :ok = Log.put(sup, 1, &Log.away/1)
    assert {:backup, away} = choose(sup, 1)

    assert {:preferred, fresh} = choose(sup, 2)
    assert %{on: :preferred, stay: 0, score: 0} = cleared = Log.health(sup)

    # The rule's own ticket is the same as five of the old ones: only the revision differs.
    assert elem(hd(old), 2) == elem(fresh, 2)
    for ticket <- [away | old], do: Switch.report(ticket, :failed)
    assert Log.health(sup) == cleared

    assert choose(sup, 1) == {:preferred, nil}
    assert Log.health(sup) == cleared
    Switch.report(fresh, :failed)
    assert %{score: 6} = Log.health(sup)
  end

  test "without a ticket a report does nothing" do
    assert Switch.report(nil, :failed) == :ok
  end

  @tag :capture_log
  test "a killed switch is replaced by one at home; a ticket of the old one has no influence",
       %{sup: sup} do
    :ok = Log.put(sup, 1, &Log.away/1)
    assert {:backup, ticket} = choose(sup, 1)
    old = kill!(sup)
    until!(fn -> Switch.current(sup) not in [nil, old] end)
    assert {:preferred, _} = choose(sup, 1)
    state = Log.health(sup)
    assert Switch.report(ticket, :failed) == :ok
    assert Log.health(sup) == state
  end

  @tag :capture_log
  test "the fourth crash ends it for good: the preferred deployment and no ticket", %{sup: sup} do
    ref = Process.monitor(sup)

    for _ <- 1..3 do
      old = kill!(sup)
      until!(fn -> Switch.current(sup) not in [nil, old] end)
    end

    kill!(sup)
    assert_receive {:DOWN, ^ref, :process, ^sup, _}, @t
    assert choose(sup, 1) == {:preferred, nil}
  end

  test "a blocked switch, or supervisor, costs call_ms at most, and what it was asked then does not count",
       %{sup: sup} do
    :ok = Log.put(sup, 1, &Log.away/1)
    before = Log.health(sup)

    for pid <- [Switch.current(sup), sup] do
      :ok = :sys.suspend(pid)
      t0 = now()
      assert choose(sup, 1) == {:preferred, nil}
      assert (now() - t0) in Switch.call_ms()..(Switch.call_ms() + @t)
      :ok = :sys.resume(pid)
      assert Log.health(sup) == before
    end

    # No late answer is left in the caller's mailbox.
    assert Process.info(self(), :messages) == {:messages, []}
  end

  test "it is not asked beyond the request's own deadline", %{sup: sup} do
    :ok = Log.put(sup, 1, &Log.away/1)
    before = Log.health(sup)
    assert Switch.choose(sup, 1, now()) == {:preferred, nil}
    assert Log.health(sup) == before
  end

  test "supervisor?/1 is true only for its own supervisor", %{sup: sup} do
    assert Switch.supervisor?(sup)
    {:ok, bare} = Supervisor.start_link([], strategy: :one_for_one)
    for x <- [bare, Switch.current(sup), nil, :name], do: refute(Switch.supervisor?(x))
  end

  defp choose(sup, rev), do: Switch.choose(sup, rev, now() + 10_000)

  defp kill!(sup) do
    pid = Switch.current(sup)
    ref = Process.monitor(pid)
    Process.exit(pid, :kill)
    assert_receive {:DOWN, ^ref, :process, ^pid, :killed}, @t
    pid
  end

  defp until!(f, until \\ now() + @t) do
    cond do
      f.() -> :ok
      now() >= until -> flunk("not reached in time")
      true -> until!(f, until)
    end
  end

  defp now, do: System.monotonic_time(:millisecond)
end
