defmodule Telelem.Route.HealthTest.Sim do
  @moduledoc """
  Synthetic requests against two made-up deployments, driven by the rule alone.
  No process, socket or real clock. It says nothing about a real upstream.

  Phases: 60 s healthy, then the fault, then 120 s healthy. A deployment's fault
  is a map with the shares of requests that fail fast (after 50 ms), stay silent
  (failed after 30 s) or are cut at a random moment after the first output, or a
  function from the time since the fault began to such a map.
  """

  alias Telelem.Route.Health

  # Monotonic time is usually negative in the BEAM.
  @start -1_000_000_000
  @before 60_000
  @after_fault 120_000

  @doc """
  Returns `good` (the share of requests from the fault phase with a complete
  answer) and `log`, in order: `{:choose, t, request, deployment, ticket, state}`
  and `{:report, t, request, what, state}`, with `t` since the fault began and the
  state after the step.
  """
  def run(seed, preferred, backup, opts \\ []) do
    o =
      Map.merge(
        %{
          rule: true,
          rate: 8.0,
          fault: 120_000,
          answer: 10_000,
          # What a silent request reports in the end: a verdict or :missing.
          silent: :failed
        },
        Map.new(opts)
      )

    o = Map.merge(o, %{preferred: preferred, backup: backup})
    {arrivals, rand} = arrivals(o, :rand.seed_s(:exsss, seed), 0.0, [])
    queue = arrivals |> Enum.with_index() |> Enum.map(fn {t, i} -> {t, i, :arrive} end)

    acc = %{state: Health.new(@start), rand: rand, log: [], total: 0, good: 0, seq: length(queue)}
    acc = loop(:gb_sets.from_list(queue), o, acc)
    %{good: acc.good / acc.total, log: Enum.reverse(acc.log)}
  end

  def median(xs), do: xs |> Enum.sort() |> Enum.at(div(length(xs), 2))

  defp arrivals(o, rand, t, acc) do
    {u, rand} = :rand.uniform_s(rand)
    t = t - :math.log(u) / o.rate * 1000

    if t < @before + o.fault + @after_fault,
      do: arrivals(o, rand, t, [trunc(t) - @before | acc]),
      else: {Enum.reverse(acc), rand}
  end

  defp loop(queue, o, acc) do
    if :gb_sets.is_empty(queue) do
      acc
    else
      {{t, i, event}, queue} = :gb_sets.take_smallest(queue)
      {new, acc} = step(event, t, i, o, acc)

      {queue, acc} =
        Enum.reduce(new, {queue, acc}, fn {at, event}, {queue, acc} ->
          {:gb_sets.add({at, acc.seq, event}, queue), %{acc | seq: acc.seq + 1}}
        end)

      loop(queue, o, acc)
    end
  end

  defp step(:arrive, t, i, o, acc) do
    {to, ticket, state} =
      if o.rule,
        do: Health.choose(acc.state, @start + t, @start + t + 120_000),
        else: {:preferred, nil, acc.state}

    in_fault? = t >= 0 and t < o.fault
    {ending, rand} = ending(Map.fetch!(o, to), t, in_fault?, acc.rand)
    {events, rand} = events(ending, t, o, rand)
    good? = in_fault? and ending == :complete

    acc = %{
      acc
      | state: state,
        rand: rand,
        total: acc.total + if(in_fault?, do: 1, else: 0),
        good: acc.good + if(good?, do: 1, else: 0),
        log: [{:choose, t, i, to, ticket, state} | acc.log]
    }

    {for({at, what} <- events, do: {at, {:report, i, ticket, what}}), acc}
  end

  defp step({:report, i, ticket, what}, t, _seq, _o, acc) do
    state = Health.report(acc.state, @start + t, ticket, what)
    {[], %{acc | state: state, log: [{:report, t, i, what, state} | acc.log]}}
  end

  defp ending(fault, t, in_fault?, rand) do
    shares = if is_function(fault), do: fault.(t), else: if(in_fault?, do: fault, else: %{})
    {u, rand} = :rand.uniform_s(rand)
    fast = Map.get(shares, :fast, 0)
    silent = fast + Map.get(shares, :silent, 0)
    cut = silent + Map.get(shares, :cut, 0)

    cond do
      u < fast -> {:fast, rand}
      u < silent -> {:silent, rand}
      u < cut -> {:cut, rand}
      true -> {:complete, rand}
    end
  end

  defp events(:fast, t, _o, rand), do: {[{t + 50, :failed}], rand}
  defp events(:silent, _t, %{silent: :missing}, rand), do: {[], rand}
  defp events(:silent, t, o, rand), do: {[{t + 30_000, o.silent}], rand}

  defp events(:cut, t, o, rand) do
    {u, rand} = :rand.uniform_s(rand)
    {[{t + 500, :output}, {t + 500 + trunc(u * o.answer), :failed}], rand}
  end

  defp events(:complete, t, o, rand),
    do: {[{t + 500, :output}, {t + 500 + o.answer, :complete}], rand}
end

defmodule Telelem.Route.HealthTest do
  @moduledoc """
  The pure rule that chooses between the preferred deployment and the backup.

  Rerun: scripts/mix test test/telelem/route/health_test.exs --seed <seed>
  The simulated cases use their own fixed seeds.
  """
  use ExUnit.Case, async: true

  alias Telelem.Route.Health
  alias Telelem.Route.HealthTest.Sim

  @seeds 1..15
  @long 120_000

  # 30% of requests fail: half fast, a third silent, a sixth cut.
  @mix30 %{fast: 0.15, silent: 0.10, cut: 0.05}
  @all_5xx %{fast: 1}

  defp choose(s, now, deadline \\ nil), do: Health.choose(s, now, deadline || now + @long)

  # `n` new requests at `now`, one after the other, that all end as `what`. A
  # complete answer has its first output before.
  defp requests(s, now, n, what) do
    Enum.reduce(1..n//1, s, fn _, s ->
      {_, ticket, s} = choose(s, now)
      s = if what == :complete, do: Health.report(s, now, ticket, :output), else: s
      Health.report(s, now, ticket, what)
    end)
  end

  # On the backup since time 0, with ten choices since the last trial, so that
  # only time holds the next trial back.
  defp away do
    s = 0 |> Health.new() |> requests(0, 5, :failed)
    assert s.on == :backup
    requests(s, 0, 10, :complete)
  end

  # At home after a failed backup, with 25 points against the preferred one.
  defp distrusting do
    s = requests(away(), 0, 10, :failed)
    assert %{on: :preferred, trusted: false} = s
    s = requests(s, 0, 5, :failed)
    assert %{on: :preferred, score: 25} = s
    s
  end

  describe "leaving the preferred deployment" do
    test "five failures in a row move new requests to the backup, four do not" do
      s = 0 |> Health.new() |> requests(0, 4, :failed)
      assert {:preferred, _, _} = choose(s, 0)
      s = requests(s, 0, 1, :failed)
      assert {:backup, _, _} = choose(s, 0)
    end

    test "a first output takes one point away, never below zero" do
      s = 0 |> Health.new() |> requests(0, 50, :output)
      assert s.score == 0
      s = s |> requests(0, 4, :failed) |> requests(0, 5, :output)
      assert s.score == 19
      # 19 + 6 = 25.
      assert requests(s, 0, 1, :failed).on == :backup
      assert requests(requests(s, 0, 1, :output), 0, 1, :failed).on == :preferred
    end

    test "100 verdicts of none move nothing" do
      s = 0 |> Health.new() |> requests(0, 100, :none)
      assert %{on: :preferred, stay: 0, score: 0} = s
      assert {:preferred, _, _} = choose(s, 0)
    end
  end

  describe "trials" do
    test "the first one starts 60 s after the move, alone, and one complete answer moves back" do
      s = away()
      assert {:backup, _, _} = choose(s, 59_999)
      assert {:preferred, trial, s} = choose(s, 60_000)

      # While it runs, every other request goes to the backup.
      s =
        Enum.reduce(1..30, s, fn _, s ->
          {:backup, ticket, s} = choose(s, 60_000)
          Health.report(s, 60_000, ticket, :output)
        end)

      assert Health.report(s, 61_000, trial, :output).on == :backup
      s = Health.report(s, 61_000, trial, :complete)
      assert {:preferred, _, _} = choose(s, 61_000)
    end

    test "a failed one is followed by 60 s without" do
      {:preferred, trial, s} = choose(away(), 60_000)
      s = s |> Health.report(70_000, trial, :failed) |> requests(70_000, 20, :complete)
      assert {:backup, _, _} = choose(s, 129_999)
      assert {:preferred, _, _} = choose(s, 130_000)
    end

    test "one that says nothing lets the next one start, but only one request in ten" do
      {:preferred, trial, s} = choose(away(), 60_000)
      s = s |> Health.report(60_001, trial, :none) |> requests(60_001, 9, :complete)
      assert {:preferred, {:trial, _}, _} = choose(s, 60_001)
      {:preferred, trial, s} = choose(away(), 60_000)
      s = s |> Health.report(60_001, trial, :none) |> requests(60_001, 8, :complete)
      assert {:backup, _, _} = choose(s, 60_001)
    end

    test "a silent one with a short deadline is followed by 60 s without, in either order" do
      # The timeout is reported just after the deadline: before or after the next
      # choice. `s` is ready for a trial at `t`.
      for {s, t, on, to} <- [
            {away(), 60_000, :backup, :preferred},
            {distrusting(), 0, :preferred, :backup}
          ],
          order <- [:choice_first, :report_first, :no_report] do
        {^to, trial, s} = choose(s, t, t + 30_000)
        # Enough requests for the limit of one in ten.
        s = requests(s, t, 20, if(on == :backup, do: :complete, else: :failed))
        late = t + 30_001

        {next, s} =
          case order do
            :report_first ->
              {next, _, s} = s |> Health.report(late, trial, :failed) |> choose(late)
              {next, s}

            _ ->
              {next, _, s} = choose(s, late)

              if order == :choice_first,
                do: assert(Health.report(s, late, trial, :failed) == s)

              {next, s}
          end

        assert next == on, "#{order}: a second trial at once"
        assert {^on, _, _} = choose(s, t + 89_999)
        assert {^to, {:trial, _}, _} = choose(s, t + 90_001)
      end
    end

    test "a late report of an old trial changes nothing, and the new trial decides" do
      # `s` is ready for a trial at `t`; `home` is where a complete one leads.
      for {s, t, on, goal} <- [
            {away(), 60_000, :backup, :preferred},
            {distrusting(), 0, :preferred, :backup}
          ],
          late <- [:complete, :failed, :none] do
        {^goal, a, s} = choose(s, t, t + 5_000)

        s =
          Enum.reduce(1..9, s, fn _, s ->
            {^on, ticket, s} = choose(s, t)
            Health.report(s, t, ticket, :output)
          end)

        # Keep the preferred deployment at 25 points for the trial of the backup.
        s = if on == :preferred, do: requests(s, t, 2, :failed), else: s

        assert {^on, _, _} = choose(s, t + 64_999)
        assert {^goal, b, s} = choose(s, t + 65_000)
        assert a != b
        assert Health.report(s, t + 65_001, a, late) == s

        assert Health.report(s, t + 65_002, b, :complete).on == goal
        failed = Health.report(s, t + 65_002, b, :failed)
        assert failed.on == on
        assert failed.due == t + 125_002
      end
    end
  end

  describe "staying on the backup" do
    test "ten endings without a complete answer end the stay, nine do not" do
      for what <- [:failed, :none] do
        s = requests(away(), 0, 9, what)
        assert s.on == :backup
        # Any complete answer starts the count again.
        assert (s |> requests(0, 1, :complete) |> requests(0, 9, what)).on == :backup
        assert requests(s, 0, 1, what).on == :preferred
      end
    end

    test "only the first ten chosen since the last complete answer count" do
      # Ten streams run; twenty requests chosen after them fail at once.
      {streams, s} =
        Enum.map_reduce(1..10, away(), fn _, s ->
          {:backup, ticket, s} = choose(s, 0)
          {ticket, Health.report(s, 0, ticket, :output)}
        end)

      s = requests(s, 0, 20, :failed)
      assert s.on == :backup
      assert Enum.reduce(streams, s, &Health.report(&2, 0, &1, :failed)).on == :preferred
    end

    test "ten that never report end the stay after the last of their deadlines" do
      # Output keeps the other limit away. Times below zero, as in the BEAM.
      t = -1_000_000
      s = t |> Health.new() |> requests(t, 5, :failed)

      s =
        Enum.reduce(1..10, s, fn i, s ->
          {:backup, ticket, s} = choose(s, t, t + 100 * i)
          Health.report(s, t, ticket, :output)
        end)

      assert {:backup, _, _} = choose(s, t + 1_000)
      assert {:preferred, {:home, _}, _} = choose(s, t + 1_001)
    end

    test "from the eleventh choice without any output, requests go home; after 30 s for good" do
      silent =
        Enum.reduce(1..10, away(), fn _, s ->
          {:backup, _, s} = choose(s, 0)
          s
        end)

      assert {:preferred, nil, s} = choose(silent, 30_000)
      assert s.on == :backup
      # A request without a ticket has no influence.
      assert Health.report(s, 30_000, nil, :failed) == s

      assert {:preferred, {:home, _}, s} = choose(silent, 30_001)
      assert %{on: :preferred, trusted: false} = s
    end

    test "after a failed backup, the next move needs one complete answer from it" do
      s = distrusting()
      assert {:backup, trial, s} = choose(s, 0)
      s = requests(s, 0, 20, :failed)
      assert s.on == :preferred
      assert Health.report(s, 0, trial, :failed).on == :preferred
      assert Health.report(s, 0, trial, :none).on == :preferred
      s = Health.report(s, 0, trial, :complete)
      assert %{on: :backup, trusted: true} = s
    end
  end

  describe "simulated faults" do
    test "every preferred call 5xx, the backup completes 70%: at least 60%, and no way home" do
      for seed <- @seeds do
        %{good: good, log: log} = Sim.run(seed, @all_5xx, @mix30)
        assert good >= 0.60, "seed #{seed}: #{good}"

        in_fault = Enum.filter(log, &(elem(&1, 1) in 0..119_999))
        away = Enum.drop_while(in_fault, &(state(&1).on == :preferred))
        assert away != []
        assert Enum.all?(away, &(state(&1).on == :backup)), "seed #{seed}: went home"
      end
    end

    test "a backup with output but no complete answer: ten endings, then only single trials" do
      for seed <- @seeds do
        %{log: log} = Sim.run(seed, @mix30, %{cut: 1}, fault: 600_000)
        # After the fault the backup is healthy again.
        log = Enum.take_while(log, &(elem(&1, 1) < 600_000))

        {_, moved} = Enum.split_while(log, &(state(&1).on == :preferred))
        {stay, home} = Enum.split_while(moved, &(state(&1).on == :backup))

        # The first ten chosen have all ended when the stay ends, and not before.
        first = for({:choose, _, i, :backup, {:away, _, _}, _} <- stay, do: i) |> Enum.take(10)
        ended = for {:report, _, i, :failed, _} <- stay ++ Enum.take(home, 1), i in first, do: i
        assert Enum.sort(ended) == first
        assert {:report, _, last, :failed, _} = hd(home)
        assert last in first

        assert Enum.all?(home, &(state(&1).on == :preferred))
        to_backup = for {:choose, t, _, :backup, ticket, _} <- home, do: {t, ticket}
        assert to_backup != []
        assert Enum.all?(to_backup, &match?({_, {:trial, _}}, &1))
        times = Enum.map(to_backup, &elem(&1, 0))
        gaps = Enum.zip_with(times, tl(times), &(&2 - &1))
        assert Enum.all?(gaps, &(&1 >= 60_000)), "seed #{seed}: #{inspect(gaps)}"
      end
    end

    test "fast errors do not outrun slow healthy streams" do
      for seed <- @seeds do
        %{log: log} = Sim.run(seed, @all_5xx, %{fast: 0.3}, answer: 60_000)
        {_, moved} = Enum.split_while(log, &(state(&1).on == :preferred))
        away = for {:choose, _, i, :backup, _, _} <- moved, into: MapSet.new(), do: i

        # Answers from before the move still arrive; they are not the backup's.
        {until, [_ | _]} =
          Enum.split_while(moved, fn step ->
            not (match?({:report, _, _, :complete, _}, step) and elem(step, 2) in away)
          end)

        assert Enum.count(until, &match?({:report, _, _, :failed, _}, &1)) > 10
        assert Enum.all?(until, &(state(&1).on == :backup)), "seed #{seed}: went home"
      end
    end

    test "a backup that goes dark gets ten more requests, whatever it reports" do
      for gap <- [60_000, 125], what <- [:failed, :none, :missing] do
        label = "one request every #{gap} ms, silent ones report #{what}"
        {counted, trials} = dark_after_one_answer(gap, what)
        assert counted == 10, label
        # From then on only trials of the backup, which never move traffic.
        assert trials <= div(200, 10), label
      end
    end

    test "a backup that recovers is used again after one complete trial" do
      dark = fn t -> if t in 20_000..99_999, do: %{silent: 1}, else: %{} end

      for seed <- @seeds do
        %{log: log} = Sim.run(seed, @all_5xx, dark, fault: 600_000)
        log = Enum.filter(log, &(elem(&1, 1) in 0..599_999))
        {_, dark_on} = Enum.split_while(log, &(elem(&1, 1) < 20_000))
        {_, home} = Enum.split_while(dark_on, &(state(&1).on == :backup))
        {waiting, back} = Enum.split_while(home, &(state(&1).on == :preferred))

        # Exactly the first complete trial answer moves traffic to the backup.
        assert {:report, _, i, :complete, %{on: :backup}} = hd(back)
        trials = for {:choose, _, i, :backup, {:trial, _}, _} <- waiting, do: i
        assert i in trials
        refute Enum.any?(waiting, &match?({:report, _, _, :complete, _}, &1))
        assert Enum.all?(back, &(state(&1).on == :backup)), "seed #{seed}: left again"
      end
    end

    test "healthy deployments: every request goes to the preferred one" do
      %{good: good, log: log} = Sim.run(1, %{}, %{})
      assert good == 1.0
      assert Enum.all?(log, &(state(&1).on == :preferred))
    end

    # KNOWN LIMIT, accepted for now: the rule asks whether the backup still
    # completes answers, not whether it is better than the preferred deployment.
    # Here it is worse (60% against 30% fast errors), and the rule loses to no
    # rule at all. This test documents that. If a change makes it fail because the
    # result is better, replace it with the new bound.
    test "known limit: a backup that fails more than the preferred deployment costs answers" do
      runs = fn opts ->
        for seed <- @seeds, do: Sim.run(seed, %{fast: 0.3}, %{fast: 0.6}, opts).good
      end

      without = Sim.median(runs.(rule: false))
      with_rule = Sim.median(runs.([]))
      assert_in_delta without, 0.70, 0.03
      assert_in_delta with_rule, 0.44, 0.06
    end
  end

  # The preferred deployment always fails. The backup answers one request and is
  # then silent; its requests report `what` after 30 s. Returns how many requests
  # went to it after its last output, without trials, and how many trials.
  defp dark_after_one_answer(gap, what) do
    events = for i <- 0..199, do: {i * gap, i, :arrive}

    loop = fn loop, queue, s, seen, away, trials ->
      if :gb_sets.is_empty(queue) do
        {away, trials}
      else
        {{t, i, event}, queue} = :gb_sets.take_smallest(queue)

        case event do
          {ticket, what} ->
            # Requests on their way before the first output do not count.
            away = if what == :output, do: 0, else: away
            loop.(loop, queue, Health.report(s, t, ticket, what), seen, away, trials)

          :arrive ->
            {to, ticket, s} = choose(s, t)

            {reports, seen, away, trials} =
              case {to, ticket} do
                {:preferred, _} -> {[{50, :failed}], seen, away, trials}
                {:backup, {:trial, _}} -> {silent(what), seen, away, trials + 1}
                {:backup, _} when seen -> {silent(what), seen, away + 1, trials}
                {:backup, _} -> {[{100, :output}, {10_100, :complete}], true, away, trials}
              end

            queue =
              Enum.reduce(reports, queue, fn {ms, what}, queue ->
                :gb_sets.add({t + ms, 1_000 + i, {ticket, what}}, queue)
              end)

            loop.(loop, queue, s, seen, away, trials)
        end
      end
    end

    loop.(loop, :gb_sets.from_list(events), Health.new(0), false, 0, 0)
  end

  defp silent(:missing), do: []
  defp silent(what), do: [{30_000, what}]

  defp state({:choose, _, _, _, _, s}), do: s
  defp state({:report, _, _, _, s}), do: s

  test "any order of choices and reports, late and double ones included, keeps the bounds" do
    for seed <- 1..100 do
      :rand.seed_s(:exsss, seed) |> any_order(seed)
    end
  end

  # Counts for itself, not from the state: `stay` only tells that a move happened.
  defp any_order(rand, seed) do
    start = %{
      s: Health.new(-1_000_000),
      t: -1_000_000,
      rand: rand,
      # Newest first: {ticket, stay it was given in}.
      tickets: [],
      choices: 0,
      trials: 0,
      quiet: 0,
      # {ticket, deadline} of the trial that may still decide.
      open: nil,
      # No trial before this time, after one that failed or did not report.
      wait: nil
    }

    Enum.reduce(1..2_000, start, fn step, m ->
      {mean, m} = pick(m, [50, 1_000, 50_000])
      {u, rand} = :rand.uniform_s(m.rand)
      m = %{m | t: m.t + trunc(-:math.log(u) * mean), rand: rand}
      {choose?, m} = pick(m, [true, false])
      label = "seed #{seed}, step #{step}"
      if choose? or m.tickets == [], do: any_choice(m, label), else: any_report(m, label)
    end)
  end

  defp any_choice(m, label) do
    {length, m} = pick(m, [5_000, 120_000])
    before = m.s.stay
    {to, ticket, s} = Health.choose(m.s, m.t, m.t + length)

    m =
      if m.open != nil and m.t > elem(m.open, 1),
        do: %{m | open: nil, wait: elem(m.open, 1) + 60_000},
        else: m

    m = if s.stay != before, do: %{m | quiet: 0, open: nil, wait: nil}, else: m
    m = %{m | s: s, choices: m.choices + 1, tickets: [{ticket, s.stay} | m.tickets]}

    m =
      case {ticket, to} do
        {{:trial, _}, _} ->
          assert to != s.on, label
          assert m.open == nil, "#{label}: two open trials"
          assert m.wait == nil or m.t >= m.wait, "#{label}: a trial too soon"
          %{m | trials: m.trials + 1, open: {ticket, m.t + length}}

        {_, :backup} ->
          %{m | quiet: m.quiet + 1}

        _ ->
          m
      end

    assert m.trials <= 1 + div(m.choices, 10), "#{label}: too many trials"
    assert m.quiet <= 10, "#{label}: more than ten without output"
    m
  end

  defp any_report(m, label) do
    # Often a recent ticket, sometimes any old one.
    {recent?, m} = pick(m, [true, true, false])
    pool = if recent?, do: Enum.take(m.tickets, 30), else: m.tickets
    {{ticket, given}, m} = pick(m, pool)
    {what, m} = pick(m, [:output, :complete, :failed, :none])
    before = m.s
    s = Health.report(before, m.t, ticket, what)
    m = %{m | s: s}
    trial? = match?({:trial, _}, ticket)
    deciding? = trial? and m.open != nil and elem(m.open, 0) == ticket

    if ticket == nil or given != before.stay or (trial? and not deciding?),
      do: assert(s == before, "#{label}: an old ticket changed something")

    cond do
      s.stay != before.stay -> %{m | quiet: 0, open: nil, wait: nil}
      deciding? and what == :failed -> %{m | open: nil, wait: m.t + 60_000}
      deciding? and what != :output -> %{m | open: nil}
      match?({:away, _, _}, ticket) and given == s.stay and what == :output -> %{m | quiet: 0}
      true -> m
    end
  end

  defp pick(m, list) do
    {i, rand} = :rand.uniform_s(length(list), m.rand)
    {Enum.at(list, i - 1), %{m | rand: rand}}
  end

  describe "verdict/4" do
    @deadline -5_000

    test "complete, and refused by the preferred deployment" do
      assert Health.verdict(:done, :not_observed, -6_000, @deadline) == :complete
      assert Health.verdict({:fallback, :backup}, :not_observed, -6_000, @deadline) == :failed
    end

    test "no usable stream" do
      for code <- [401, 408, 429, 500, 502, 503, 504, 599] do
        assert verdict({:failed, :no_winner}, {:status, code}) == :failed, "status #{code}"
      end

      for code <- [200, 204, 301, 400, 403, 404, 409, 413, 422, 499] do
        assert verdict({:failed, :no_winner}, {:status, code}) == :none, "status #{code}"
      end

      for upstream <- [:timeout, :deadline, :other] do
        assert verdict({:failed, :no_winner}, upstream) == :failed
      end

      assert verdict({:failed, :no_winner}, :not_observed) == :none
    end

    test "a cut counts only before the deadline" do
      cut = {:incomplete, :winner_closed}
      assert Health.verdict(cut, :not_observed, @deadline - 1, @deadline) == :failed
      assert Health.verdict(cut, :not_observed, @deadline, @deadline) == :none
      assert Health.verdict(cut, :not_observed, @deadline + 1, @deadline) == :none
    end

    test "everything else says nothing about the deployment" do
      for ending <- [
            :not_observed,
            {:failed, :admission_refused},
            {:failed, :launch_failed},
            {:failed, :authority_down},
            {:failed, :dispatch_deadline},
            {:failed, :winner_closed},
            {:failed, :handoff_down},
            {:incomplete, :authority_down},
            {:incomplete, :requester_down},
            {:incomplete, :terminal_deadline},
            {:incomplete, :write_failed},
            {:incomplete, {:downstream_write, :write_failed}},
            {:incomplete, {:terminal_unconfirmed, :deadline}},
            {:incomplete, :no_winner},
            {:incomplete, :other}
          ] do
        assert verdict(ending, :not_observed) == :none, inspect(ending)
      end
    end

    defp verdict(ending, upstream), do: Health.verdict(ending, upstream, -6_000, @deadline)
  end
end
