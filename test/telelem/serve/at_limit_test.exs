defmodule Telelem.Serve.AtLimitTest do
  @moduledoc """
  `Telelem.Serve.AtLimit` on its own: each refusal is in exactly one report, and the counts
  take no more memory however many there are. What is counted, and when, is in
  `large_bodies_test.exs` and `request_limits_test.exs`; the event in
  `event_channel_test.exs`.

      scripts/mix test test/telelem/serve/at_limit_test.exs --seed 0
  """
  use ExUnit.Case, async: true

  alias Telelem.Serve.AtLimit

  @none %{memory: 0, large_bodies: 0, slots: 0}

  test "each limit is counted apart; a report has what is new and what there was in all" do
    counts = AtLimit.new()
    assert AtLimit.take(counts) == nil

    for limit <- [:memory, :slots, :memory], do: assert(AtLimit.count(counts, limit) == :ok)
    first = %{@none | memory: 2, slots: 1}
    assert AtLimit.take(counts) == %{refused: first, refused_total: first}
    assert AtLimit.take(counts) == nil

    AtLimit.count(counts, :large_bodies)

    assert AtLimit.take(counts) == %{
             refused: %{@none | large_bodies: 1},
             refused_total: %{first | large_bodies: 1}
           }

    assert Enum.sort(Map.keys(@none)) == Enum.sort(AtLimit.limits())
    assert_raise KeyError, fn -> AtLimit.count(counts, :files) end
  end

  test "counted by many processes while others take: every refusal once, and no memory for it" do
    counts = AtLimit.new()
    size = :atomics.info(counts)

    counting =
      for _ <- 1..8,
          do: Task.async(fn -> for _ <- 1..50_000, do: AtLimit.count(counts, :memory) end)

    taking =
      for _ <- 1..2 do
        Task.async(fn ->
          for _ <- 1..5_000, %{refused: %{memory: n}} <- [AtLimit.take(counts)], reduce: 0 do
            sum -> sum + n
          end
        end)
      end

    Task.await_many(counting, 60_000)
    taken = taking |> Task.await_many(60_000) |> Enum.sum()

    left =
      case AtLimit.take(counts) do
        nil -> 0
        %{refused: %{memory: n}} -> n
      end

    assert taken + left == 400_000
    AtLimit.count(counts, :memory)
    assert AtLimit.take(counts).refused_total == %{@none | memory: 400_001}
    assert :atomics.info(counts) == size
  end

  test "without counts nothing is counted, and only its own counts are accepted" do
    assert AtLimit.count(nil, :memory) == :ok
    assert AtLimit.counts?(AtLimit.new())

    for other <- [nil, make_ref(), :atomics.new(1, []), :counters.new(6, []), self()],
        do: refute(AtLimit.counts?(other))
  end
end
