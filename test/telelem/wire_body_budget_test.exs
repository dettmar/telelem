defmodule Telelem.WireBodyBudgetTest do
  @moduledoc """
  `Telelem.Wire.BodyBudget` on its own: what it counts, for how long, and what happens when
  processes die in an unlucky order. The sockets are tuples of the form that `ssl` uses,
  with plain processes and real TCP ports in them.

  The same over real TLS, through the shipped composition:
  `test/route_store/large_bodies_test.exs`.

      scripts/mix test test/telelem/wire_body_budget_test.exs --seed 0
  """
  use ExUnit.Case, async: true
  use ExUnitProperties

  alias Telelem.Wire.BodyBudget, as: B

  @t 5_000
  @mib 1_048_576
  # Of large bodies.
  @unit 2 * @mib

  test "all three limits are required, and nothing else" do
    assert B.free_bytes() == @mib
    assert B.large?(@mib + 1) and not B.large?(@mib)
    good = [limit: 1, large: 1, stream: 1]
    assert {:ok, _} = B.start_link(good)

    for bad <- [
          [],
          Keyword.delete(good, :stream),
          Keyword.put(good, :limit, 0),
          Keyword.put(good, :large, 1.0),
          [{:size, 1} | good],
          [{:limit, 2} | good],
          [{:shares, 0} | good],
          [{:shares, :infinity} | good],
          [{:shares, 1}, {:shares, 1} | good]
        ],
        do: assert_raise(ArgumentError, fn -> B.start_link(bad) end)
  end

  test "with :shares there are never more than that, however small, and each that ends makes room" do
    {:ok, b} = B.start_link(limit: 100_000_000, large: 1_500_000, stream: 1, shares: 2)
    ask = fn bytes -> B.take(b, bytes, sock(idle!(), idle!())) end
    [one, two] = for _ <- 1..2, do: holder!(b, 0)
    # Whatever else has no room either.
    for bytes <- [0, @mib + 1, 100_000_000], do: assert(ask.(bytes) == {:full, :slots})
    assert B.counts(b) == %{used: 2, large: 0, shares: 2}
    gone!(one)
    until!(fn -> B.counts(b).shares == 1 end)
    assert ask.(100_000_000) == {:full, :memory}
    assert ask.(1_500_001) == {:full, :large_bodies}
    three = holder!(b, 0)
    assert ask.(0) == {:full, :slots}
    for h <- [two, three], do: gone!(h)
    until!(fn -> B.counts(b) == %{used: 0, large: 0, shares: 0} end)
  end

  # ── every request ───────────────────────────────────────────────────────

  test "a request costs a stream and its body above 16 KiB; both limits hold exactly" do
    {:ok, b} = B.start_link(limit: 10_000_000, large: 1_500_000, stream: 1_000_000)
    ask = fn bytes -> B.take(b, bytes, sock(idle!(), idle!())) end
    one = holder!(b, 0)
    two = holder!(b, 16_384)
    assert B.counts(b) == %{used: 2_000_000, large: 0, shares: 2}

    # 1 MiB and one byte: 1,000,000 + 4.5 x 1,032,193.
    large = holder!(b, @mib + 1)
    assert B.counts(b) == %{used: 2_000_000 + 5_644_869, large: @mib + 1, shares: 3}

    # Neither the memory nor the bytes for another large body.
    gone!(two)
    until!(fn -> B.counts(b).shares == 2 end)
    assert ask.(@mib + 1) == {:full, :memory}

    # The rest is 3,355,131: a stream and 523,362 bytes above 16 KiB, and not one more.
    assert ask.(16_384 + 523_363) == {:full, :memory}
    rest = holder!(b, 16_384 + 523_362)
    assert B.counts(b).used == 9_999_998
    assert ask.(0) == {:full, :memory}
    for h <- [one, large, rest], do: gone!(h)
    until!(fn -> B.counts(b) == %{used: 0, large: 0, shares: 0} end)
  end

  test "a kept connection lets go of its share, once; after a large part of a body only when each of its processes has collected" do
    {:ok, b} = B.start_link(limit: 1_000, large: 1, stream: 1_000)

    for bytes <- [0, 16_384] do
      h = holder!(b, bytes)
      run(h.pids.caller, fn -> B.kept(h.share, h.sock, bytes, [self()]) end)
      # The message came before this one.
      assert B.counts(b).shares == 0
      # Whatever still comes for it changes nothing.
      run(h.pids.caller, fn -> B.kept(h.share, h.sock, bytes, [self()]) end)
      next = holder!(b, 0)
      gone!(h)
      assert B.counts(b).shares == 1
      gone!(next)
      until!(fn -> B.counts(b).shares == 0 end)
    end

    # Above 64 KiB: what the process has left of the body is gone once the share is back.
    {:ok, b} = B.start_link(limit: 1_000_000, large: 1, stream: 1)
    h = holder!(b, 100_000)

    run(h.pids.caller, fn ->
      Process.put(:body, :binary.copy("x", 100_000))
      Process.delete(:body)
      B.kept(h.share, h.sock, 100_000, [self()])
    end)

    until!(fn -> B.counts(b).shares == 0 end)
    assert {:binary, []} = Process.info(h.pids.caller, :binary)
    assert Enum.all?(Map.values(h.pids), &Process.alive?/1)
  end

  # The budget's callbacks run in this test process, so it gets the answers to the collections
  # and says in which order they count.
  property "large: a share comes back with the last of ten collections of each process, in whatever order, and only without the attempt" do
    check all(seed <- integer(), attempt_first? <- boolean(), max_runs: 40) do
      :rand.seed(:exsss, seed)
      names = [:caller, :tls, :sender, :attempt, :up, :up_sender]
      all = Map.new(names, &{&1, spawn(fn -> runs() end)})
      kept = Map.values(Map.delete(all, :attempt))
      # Each has had a body, and has it no longer, but did not collect.
      for pid <- kept, do: run(pid, fn -> :binary.copy("x", @unit) end)

      {:ok, s} = B.init(%{limit: 100 * @mib, large: @unit, stream: 1, shares: :infinity})
      ref = make_ref()
      take = {:take, ref, @unit, [all.tls, all.sender]}
      {:reply, :ok, s} = B.handle_call(take, {all.caller, make_ref()}, s)
      {port, _, _} = open_port!()
      up = [all.up, all.up_sender]

      s =
        for msg <- [
              {:hold, ref, [all.attempt], nil},
              {:hold, ref, up, {all.attempt, port}},
              {:passed_on, ref, all.attempt},
              {:kept, ref, up, 10},
              {:kept, ref, [all.caller, all.tls, all.sender], 10}
            ],
            reduce: s,
            do: (s -> elem(B.handle_cast(msg, s), 1))

      s = if attempt_first?, do: ended(s, all.attempt), else: s
      s = collected(s, Enum.map(kept, &answer!/1), 0)
      # Nobody else is left, and none of them has any of it.
      for pid <- kept, do: assert(binaries(pid) < @mib)

      s =
        if attempt_first? do
          s
        else
          assert Map.values(s.shares[ref].holders) == [all.attempt]
          ended(s, all.attempt)
        end

      assert %{used: 0, used_large: 0, shares: shares, monitors: monitors} = s
      assert {shares, monitors} == {%{}, %{}}
      # The connection is there for the next one.
      assert :erlang.port_info(port) != :undefined
      for pid <- kept, do: assert(Process.alive?(pid))
      for pid <- kept, do: Process.exit(pid, :kill)
    end
  end

  # One answer after the other, each time any of those that are there.
  defp collected(s, [], n) do
    assert n == 50
    s
  end

  defp collected(s, answers, n) do
    assert {n, 1, @unit} == {n, map_size(s.shares), s.used_large}

    {{:garbage_collect, {_, pid, left}, _} = msg, rest} =
      List.pop_at(answers, :rand.uniform(length(answers)) - 1)

    {:noreply, s} = B.handle_info(msg, s)
    collected(s, if(left > 0, do: [answer!(pid) | rest], else: rest), n + 1)
  end

  defp answer!(pid) do
    assert_receive {:garbage_collect, {_, ^pid, _}, true} = msg, @t
    msg
  end

  defp ended(s, pid) do
    Process.exit(pid, :kill)
    assert_receive {:DOWN, _, :process, ^pid, _} = msg, @t
    {:noreply, s} = B.handle_info(msg, s)
    s
  end

  test "a port that was passed on outlives its attempt, and is the next one's to end" do
    b = budget!(limit: 100)
    {one, two} = {units!(b, 40), units!(b, 50)}
    a1 = attempt!(one)
    run(a1.pids.attempt, fn -> :ok = B.passed_on(one.share) end)

    # The next attempt has the same connection already when the first one ends.
    a2 = attempt!(two, {a1.port, a1.pids.up, nil})
    kill!(a1.pids.attempt)
    assert counts(b).shares == 2
    assert :erlang.port_info(a1.port) != :undefined
    # The first share does not wait for the port either.
    gone!(one)
    :ok = B.kept(one.share, a1.sock, @unit)
    until!(b, 50)
    assert :erlang.port_info(a1.port) != :undefined
    kill!(a2.pids.attempt)
    gone_port!(a1.port)
  end

  test "an attempt that lives on keeps the share of a client connection that let go" do
    {:ok, b} = B.start_link(limit: 1_000, large: 1, stream: 1_000)
    h = holder!(b, 0)
    a = attempt!(h, nil, 0)
    run(h.pids.caller, fn -> B.kept(h.share, h.sock, 0, [self()]) end)
    assert B.counts(b).shares == 1
    # The upstream's connection goes to the holder; then the attempt ends.
    run(a.pids.attempt, fn -> B.kept(h.share, a.sock, 0) end)
    assert B.counts(b).shares == 1
    kill!(a.pids.attempt)
    until!(fn -> B.counts(b).shares == 0 end)
    assert Enum.all?([a.pids.up, a.pids.up_sender, h.pids.tls], &Process.alive?/1)
  end

  test "without a connection only the caller is named, and never for a large body" do
    {:ok, b} = B.start_link(limit: 100_000_000, large: 100_000_000, stream: 1)
    assert B.take(b, @mib + 1, :none) == :error
    {caller, mon} = spawn_monitor(fn -> exit({:got, B.take(b, 10, :none)}) end)
    assert_receive {:DOWN, ^mon, :process, ^caller, {:got, {:ok, _}}}, @t
    until!(fn -> B.counts(b).shares == 0 end)
  end

  property "the sum of the living shares, never above a limit, whatever the order of events" do
    check all(
            steps <-
              list_of(
                one_of([
                  tuple({constant(:take), member_of([0, 20_000, 70_000, @mib, @mib + 1])}),
                  tuple({member_of([:kept, :killed]), integer(0..20)})
                ]),
                length: 1..40
              ),
            max_runs: 60
          ) do
      limits = [limit: 12_000_000, large: 2_500_000, stream: 1_000_000]
      {:ok, b} = B.start_link(limits)

      left =
        Enum.reduce(steps, [], fn
          {:take, bytes}, live ->
            used = live |> Enum.map(&elem(&1, 1)) |> Enum.sum()
            large = live |> Enum.map(&elem(&1, 2)) |> Enum.sum()
            # Written out here: 4.5 bytes for each above 16 KiB.
            cost = 1_000_000 + ceil(max(bytes - 16_384, 0) * 4.5)
            this = if bytes > @mib, do: bytes, else: 0

            if used + cost <= 12_000_000 and large + this <= 2_500_000 do
              [{holder!(b, bytes), cost, this, bytes} | live]
            else
              limit = if used + cost > 12_000_000, do: :memory, else: :large_bodies
              assert B.take(b, bytes, sock(idle!(), idle!())) == {:full, limit}
              live
            end

          {how, i}, live when live != [] ->
            {{h, _, _, bytes}, live} = List.pop_at(live, rem(i, length(live)))

            if how == :kept,
              do: run(h.pids.caller, fn -> B.kept(h.share, h.sock, bytes, [self()]) end),
              else: gone!(h)

            used = live |> Enum.map(&elem(&1, 1)) |> Enum.sum()
            until!(fn -> B.counts(b).used == used end)
            live

          _, [] ->
            []
        end)

      assert B.counts(b).shares == length(left)
      for {h, _, _, _} <- left, do: gone!(h)
      until!(fn -> B.counts(b) == %{used: 0, large: 0, shares: 0} end)
      assert :sys.get_state(b).monitors == %{}
    end
  end

  # ── large bodies: from here on sizes are in units of 2 MiB ──────────────

  test "exactly full is not too full, one byte more is, and a refusal takes nothing" do
    b = budget!(limit: 10)
    one = units!(b, 6)
    assert take(b, 5) == {:full, :large_bodies}
    two = units!(b, 4)
    assert take(b, 1) == {:full, :large_bodies}
    assert counts(b) == %{used: 10, shares: 2}
    gone!(one)
    until!(b, 4)
    three = units!(b, 6)
    for h <- [two, three], do: gone!(h)
    until!(b, 0)
  end

  property "a share is returned when the last of its processes is gone, in whatever order" do
    check all(
            order <- StreamData.constant([:caller, :tls, :sender, :attempt, :up, :up_sender]),
            seed <- StreamData.integer(),
            max_runs: 60
          ) do
      b = budget!(limit: 100)
      h = units!(b, 70)
      attempt = attempt!(h)
      all = Map.merge(h.pids, attempt.pids)
      order = Enum.sort_by(order, &:erlang.phash2({&1, seed}))
      {last, before} = List.pop_at(order, -1)

      for who <- before do
        kill!(all[who])
        assert counts(b) == %{used: 70, shares: 1}
        assert take(b, 31) == {:full, :large_bodies}
      end

      kill!(all[last])
      until!(b, 0)
    end
  end

  test "no gap: a process that hands the body over and dies at once leaves its share taken" do
    b = budget!(limit: 100)

    for _ <- 1..300 do
      next = idle!()
      test = self()
      sock = sock(idle!(), idle!())

      {caller, mon} =
        spawn_monitor(fn ->
          {:ok, share} = B.take(b, 60 * @unit, sock)
          for i <- [2, 3], do: Process.exit(elem(sock, i), :kill)
          send(test, {:share, share})
          B.hand_over(share, next)
          Process.exit(self(), :kill)
        end)

      assert_receive {:DOWN, ^mon, :process, ^caller, :killed}, @t
      assert counts(b).used == 60
      kill!(next)
      until!(b, 0)
    end
  end

  test "no budget, no answer or no such socket is an error; a late answer's share ends with its caller" do
    good = sock(idle!(), idle!())
    b = budget!(limit: 100)
    assert B.take(nil, 1, good) == :error

    for bad <- [
          nil,
          {},
          {:sslsocket, 1, 2, 3},
          put_elem(good, 0, :other),
          put_elem(good, 1, nil),
          put_elem(good, 3, nil)
        ],
        do: assert(B.take(b, 1, bad) == :error)

    assert counts(b) == %{used: 0, shares: 0}

    true = :erlang.suspend_process(b)
    {caller, mon} = spawn_monitor(fn -> exit({:got, B.take(b, 50 * @unit, good)}) end)
    assert_receive {:DOWN, ^mon, :process, ^caller, {:got, :error}}, @t
    true = :erlang.resume_process(b)
    assert counts(b).used == 50
    for i <- [2, 3], do: kill!(elem(good, i))
    until!(b, 0)

    Process.unlink(b)
    kill!(b)
    assert B.take(b, 1, good) == :error
    assert B.hand_over({b, make_ref()}, self()) == :ok
  end

  test "nothing is sent uncounted, or on a port that could stay: another form, or a closed socket" do
    b = budget!(limit: 100)
    assert B.sending({b, make_ref()}, {:other, 1, 2, 3}, 0) == :error
    assert B.sending({b, make_ref()}, {:other, 1, 2, 3}, @unit) == :error
    assert B.sending({b, make_ref()}, sock(idle!(), idle!()), @unit) == :error
    assert B.sending(nil, {:other, 1, 2, 3}, @unit) == :ok
  end

  test "requests that are not in the budget cannot change it" do
    b = budget!(limit: 100)
    B.hand_over({b, make_ref()}, self())
    for bytes <- [0, @mib], do: B.kept({b, make_ref()}, :none, bytes, [self()])
    send(b, {:look, make_ref()})
    send(b, {:garbage_collect, {make_ref(), self()}, true})
    send(b, {:DOWN, make_ref(), :process, self(), :normal})
    assert counts(b) == %{used: 0, shares: 0}
  end

  # ── collecting ──────────────────────────────────────────────────────────

  test "collect/2 frees what the share's processes no longer use, and lets none of them go" do
    b = budget!(limit: 100)
    h = units!(b, 60)
    a = attempt!(h)
    other = spawn(&runs/0)
    not_asked = spawn(&runs/0)
    garbage = [h.pids.caller, a.pids.attempt, other, not_asked]
    for pid <- garbage, do: run(pid, fn -> :binary.copy("x", @mib) end)
    for pid <- garbage, do: assert(binaries(pid) >= @mib)

    # The answers, as the budget gets them: from every process of the share and `other`.
    :erlang.trace(b, true, [:receive])
    assert B.collect(h.share, [other]) == :ok
    asked = [other | Map.values(h.pids) ++ Map.values(a.pids)]

    for pid <- asked,
        do: assert_receive({:trace, ^b, :receive, {:garbage_collect, {_, ^pid}, true}}, @t)

    :erlang.trace(b, false, [:receive])
    for pid <- garbage -- [not_asked], do: assert(binaries(pid) < @mib)
    assert binaries(not_asked) >= @mib

    # The share is as before: `other` has no part in it, and each of the rest still has.
    assert counts(b) == %{used: 60, shares: 1}
    kill!(other)
    {last, before} = Map.pop!(Map.merge(h.pids, a.pids), :sender)
    for {_, pid} <- before, do: kill!(pid)
    assert counts(b) == %{used: 60, shares: 1}
    B.collect(h.share, [])
    assert counts(b) == %{used: 60, shares: 1}
    kill!(last)
    until!(b, 0)

    # After the share, and without one.
    assert B.collect(h.share, [self()]) == :ok
    assert B.collect(nil, [self()]) == :ok
    assert counts(b) == %{used: 0, shares: 0}
  end

  defp binaries(pid) do
    {:binary, all} = Process.info(pid, :binary)
    all |> Enum.map(&elem(&1, 1)) |> Enum.sum()
  end

  # ── the upstream's port ─────────────────────────────────────────────────

  test "an attempt that is killed takes its port with it, with everything still queued" do
    b = budget!(limit: 100)
    h = units!(b, 50)
    a = attempt!(h, stuck_port!())
    assert queued(a.port) > @mib
    kill!(a.pids.attempt)
    gone_port!(a.port)
    for {_, pid} <- a.pids, do: kill!(pid)
    gone!(h)
    until!(b, 0)
  end

  test "a port goes with its owner by itself, although the upstream neither reads nor closes" do
    b = budget!(limit: 100)

    left =
      for _ <- 1..5 do
        h = units!(b, 100)
        {port, _, far} = stuck = stuck_port!()
        a = attempt!(h, stuck)
        assert queued(port) > @mib

        # The budget cannot end the port: it only looks when all is over.
        true = :erlang.suspend_process(b)
        for {_, pid} <- a.pids, do: kill!(pid)
        gone!(h)
        gone_port!(port)
        true = :erlang.resume_process(b)
        until!(b, 0)
        far
      end

    # The other sides were open all the time.
    for far <- left, do: assert(:ok = :gen_tcp.close(far))
  end

  test "a share is never returned while its port exists, whatever keeps the port" do
    b = budget!(limit: 100)
    h = units!(b, 50)
    {port, _, far} = stuck = stuck_port!()
    a = attempt!(h, stuck)
    # Undoes what sending/3 did, which nothing in the gateway does.
    :ok = :inet.setopts(port, linger: {false, 0})
    true = :erlang.suspend_process(b)
    for {_, pid} <- a.pids, do: kill!(pid)
    gone!(h)
    true = :erlang.resume_process(b)
    Process.sleep(300)
    assert :erlang.port_info(port) != :undefined
    assert counts(b).used == 50
    :ok = :gen_tcp.close(far)
    until!(b, 0)
    assert :erlang.port_info(port) == :undefined
  end

  test "an attempt that is killed never takes another request's port, or its share, with it" do
    b = budget!(limit: 100)
    {one, two} = {units!(b, 40), units!(b, 50)}
    {a1, a2} = {attempt!(one, stuck_port!()), attempt!(two, stuck_port!())}
    kill!(a1.pids.attempt)
    gone_port!(a1.port)
    for {_, pid} <- a1.pids, do: kill!(pid)
    gone!(one)
    until!(b, 50)
    assert queued(a2.port) > @mib
    assert Process.alive?(a2.pids.up)
    kill!(a2.pids.attempt)
    gone_port!(a2.port)
  end

  # ── arrived?/1, on real TCP ─────────────────────────────────────────────

  test "arrived: not while a byte is queued here or in the kernel; then yes, and the close is ordinary again" do
    {:ok, l} = :gen_tcp.listen(0, ip: {127, 0, 0, 1}, active: false, recbuf: 4096)
    {:ok, at} = :inet.port(l)
    show = [show_econnreset: true]

    # What the kernel takes at once, and what it does not.
    for {bytes, queued?} <- [{@mib, false}, {12 * @mib, true}] do
      opts = [:binary, active: false, sndbuf: 4 * @mib, high_watermark: 64 * @mib]
      {:ok, port} = :gen_tcp.connect({127, 0, 0, 1}, at, opts)
      {:ok, far} = :gen_tcp.accept(l)
      :ok = :inet.setopts(far, show)
      sock = sock(idle!(), idle!(), port)
      assert B.sending({budget!(limit: 1), make_ref()}, sock, @unit) == :ok
      :ok = :gen_tcp.send(port, :binary.copy("x", bytes))
      assert queued(port) > 0 == queued?
      sent = B.sent(sock)
      # What is still queued here counts as sent.
      assert sent == bytes
      refute B.arrived?(sock, sent)
      assert :inet.getopts(port, [:linger]) == {:ok, linger: {true, 0}}

      # All but the last bytes, which are more than fits into the other side's buffer: its
      # window is closed.
      left = div(@mib, 2)
      {:ok, _} = :gen_tcp.recv(far, bytes - left, @t)
      assert queued(port) == 0
      Process.sleep(50)
      refute B.arrived?(sock, sent)
      {:ok, _} = :gen_tcp.recv(far, left, @t)
      yes!(sock, sent)
      assert :inet.getopts(port, [:linger]) == {:ok, linger: {false, 0}}
      :ok = :gen_tcp.close(port)
      assert :gen_tcp.recv(far, 0, @t) == {:error, :closed}
      refute B.arrived?(sock, sent)
    end
  end

  test "arrived: a reset is no acknowledgement, although it leaves nothing outstanding" do
    # The other side delays its acknowledgement by 40 ms or more, normally: long enough for
    # a reset before it. If one comes all the same, that try shows nothing.
    shown =
      for _ <- 1..20 do
        {port, far, sock} = pair!()
        # An early answer, which nobody here has read yet.
        :ok = :gen_tcp.send(far, "answer")
        # Traffic before the request, all of it acknowledged: a handshake, or a request.
        :ok = :gen_tcp.send(port, String.duplicate("h", 3_000))
        yes!(sock, B.sent(sock))
        :ok = B.sending({budget!(limit: 1), make_ref()}, sock, @unit)

        # One byte: the SYN, which the kernel counts too, must not stand in for it.
        :ok = :inet.setopts(far, [{:raw, 6, 12, <<0::32>>}])
        :ok = :gen_tcp.send(port, "x")
        sent = B.sent(sock)
        assert sent == 3_001
        before = info(port)
        yes? = B.arrived?(sock, sent)
        reset!(far, port)
        later = info(port)

        if before.unacked == 1 and later.acked == before.acked do
          refute yes?
          # What the check asked before: nothing outstanding, nothing unsent, nothing here.
          assert %{state: 7, unacked: 0, unsent: 0} = later
          assert queued(port) == 0
          refute B.arrived?(sock, sent)
          assert :inet.getopts(port, [:linger]) == {:ok, linger: {true, 0}}
          :shown
        end
      end

    assert :shown in shown
  end

  test "arrived: no yes from a connection that was reset, also if all was acknowledged before" do
    {port, far, sock} = pair!()
    :ok = :gen_tcp.send(port, "all of it")
    sent = B.sent(sock)
    yes!(sock, sent)
    reset!(far, port)
    assert info(port).acked > sent
    refute B.arrived?(sock, sent)
  end

  test "arrived: the other side's FIN alone says nothing, and does not hide an acknowledgement" do
    # It ends its sending first, and reads on.
    {port, far, sock} = pair!(recbuf: 4096)
    :ok = :gen_tcp.shutdown(far, :write)
    until_state!(port, 8)
    :ok = :gen_tcp.send(port, :binary.copy("x", @mib))
    sent = B.sent(sock)
    refute B.arrived?(sock, sent)
    {:ok, _} = :gen_tcp.recv(far, @mib, @t)
    yes!(sock, sent)
    assert info(port).state == 8

    # It reads all, and then closes.
    {port, far, sock} = pair!()
    :ok = :gen_tcp.send(port, "all of it")
    {:ok, "all of it"} = :gen_tcp.recv(far, 9, @t)
    :ok = :gen_tcp.close(far)
    until_state!(port, 8)
    assert B.arrived?(sock, B.sent(sock))

    # It closes with a part unread: Linux then sends a reset.
    {port, far, sock} = pair!(recbuf: 4096)
    :ok = :gen_tcp.send(port, :binary.copy("x", @mib))
    :ok = :gen_tcp.close(far)
    until_state!(port, 7)
    refute B.arrived?(sock, B.sent(sock))
  end

  test "arrived: this side's own FIN does not count for a byte of the request" do
    {port, far, sock} = pair!(recbuf: 4096)
    :ok = :gen_tcp.send(port, :binary.copy("x", @mib))
    sent = B.sent(sock)
    :ok = :gen_tcp.shutdown(port, :write)
    refute B.arrived?(sock, sent)
    {:ok, _} = :gen_tcp.recv(far, @mib, @t)
    {:error, :closed} = :gen_tcp.recv(far, 0, @t)
    # All of it is there, and so is the FIN, but this side has closed: not asked again.
    refute B.arrived?(sock, sent)
  end

  test "arrived: a close before that is a reset, and no form or port that is unknown is a yes" do
    {:ok, l} = :gen_tcp.listen(0, ip: {127, 0, 0, 1}, active: false, recbuf: 4096)
    {:ok, at} = :inet.port(l)
    {:ok, port} = :gen_tcp.connect({127, 0, 0, 1}, at, active: false, sndbuf: 4 * @mib)
    {:ok, far} = :gen_tcp.accept(l)
    :ok = :inet.setopts(far, show_econnreset: true)
    :ok = B.sending({budget!(limit: 1), make_ref()}, sock(idle!(), idle!(), port), @unit)
    :ok = :gen_tcp.send(port, :binary.copy("x", @mib))
    :ok = :gen_tcp.close(port)
    assert {:error, :econnreset} = drained(far)

    for bad <- [nil, {}, {:other, 1, 2, 3}, sock(idle!(), idle!())] do
      assert B.sent(bad) == :infinity
      refute B.arrived?(bad, 0)
    end

    # A count that could not be read is never reached.
    {_port, _far, live} = pair!()
    assert B.arrived?(live, 0)
    refute B.arrived?(live, :infinity)
  end

  # ── helpers ─────────────────────────────────────────────────────────────

  # A connection: this side's port, the other side, and this side's port as `ssl` has it.
  defp pair!(opts \\ []) do
    {:ok, l} = :gen_tcp.listen(0, [ip: {127, 0, 0, 1}, active: false, mode: :binary] ++ opts)
    {:ok, at} = :inet.port(l)

    {:ok, port} =
      :gen_tcp.connect({127, 0, 0, 1}, at, active: false, nodelay: true, sndbuf: 4 * @mib)

    {:ok, far} = :gen_tcp.accept(l)
    {port, far, sock(idle!(), idle!(), port)}
  end

  # The last acknowledgement can take a moment.
  defp yes!(sock, sent),
    do: assert(Enum.any?(1..200, fn _ -> B.arrived?(sock, sent) or pause() end))

  defp pause, do: Process.sleep(10) != :ok

  # The kernel's own view, with the counts that a reset sets to zero.
  defp info(port) do
    {:ok, [{:raw, 6, 11, bin}]} = :inet.getopts(port, [{:raw, 6, 11, 148}])

    <<state, _::binary-size(23), unacked::native-32, _::binary-size(92), acked::native-64,
      _::binary-size(16), unsent::native-32>> = bin

    %{state: state, unacked: unacked, unsent: unsent, acked: acked}
  end

  defp until_state!(port, state),
    do: assert(Enum.any?(1..200, fn _ -> info(port).state == state or pause() end))

  defp reset!(far, port) do
    :ok = :inet.setopts(far, linger: {true, 0})
    :ok = :gen_tcp.close(far)
    until_state!(port, 7)
  end

  defp drained(far) do
    with {:ok, _} <- :gen_tcp.recv(far, 0, @t), do: drained(far)
  end

  # A budget that only large bodies can fill, of so many units.
  defp budget!(limit: units) do
    {:ok, b} = B.start_link(limit: 1_000_000 * @mib, large: units * @unit, stream: 1)
    b
  end

  defp counts(b) do
    %{large: bytes, shares: shares} = B.counts(b)
    %{used: div(bytes, @unit), shares: shares}
  end

  # From this test process, which holds nothing afterwards if it is refused.
  defp take(b, units), do: B.take(b, units * @unit, sock(idle!(), idle!()))
  defp units!(b, units), do: holder!(b, units * @unit)

  # A connection's process with a share, and its two TLS processes.
  defp holder!(b, bytes) do
    test = self()
    {tls, sender} = {idle!(), idle!()}
    sock = sock(tls, sender)

    caller =
      spawn(fn ->
        send(test, {self(), B.take(b, bytes, sock)})
        runs()
      end)

    assert_receive {^caller, {:ok, share}}, @t
    assert B.share?(share)
    %{share: share, sock: sock, pids: %{caller: caller, tls: tls, sender: sender}}
  end

  # An attempt that was handed the body and is sending it.
  defp attempt!(h, stuck \\ nil, bytes \\ @unit) do
    test = self()
    {port, owner, _} = stuck || open_port!()
    sender = idle!()
    sock = sock(owner, sender, port)
    pid = spawn(&runs/0)
    run(h.pids.caller, fn -> B.hand_over(h.share, pid) end)

    run(pid, fn ->
      :ok = B.sending(h.share, sock, bytes)
      send(test, {:sending, pid})
    end)

    assert_receive {:sending, ^pid}, @t
    %{port: port, sock: sock, pids: %{attempt: pid, up: owner, up_sender: sender}}
  end

  defp runs do
    receive do
      {:run, from, f} ->
        f.()
        send(from, {:ran, self()})
        runs()
    end
  end

  defp run(pid, f) do
    send(pid, {:run, self(), f})
    assert_receive {:ran, ^pid}, @t
  end

  defp gone!(h), do: for({_, pid} <- h.pids, do: kill!(pid))

  defp idle!, do: spawn(fn -> Process.sleep(:infinity) end)

  defp kill!(pid) do
    mon = Process.monitor(pid)
    Process.exit(pid, :kill)
    assert_receive {:DOWN, ^mon, :process, ^pid, _}, @t
  end

  # A port that has gone already, unless one is given.
  defp sock(tls, sender, port \\ nil),
    do: {:sslsocket, port || closed_port(), tls, sender, :gen_tcp, :cb, :tab, [self()]}

  defp closed_port do
    {:ok, l} = :gen_tcp.listen(0, ip: {127, 0, 0, 1})
    :ok = :gen_tcp.close(l)
    l
  end

  # An open port, and an owner that lives on if only the port is ended.
  defp open_port! do
    test = self()

    owner =
      spawn(fn ->
        Process.flag(:trap_exit, true)
        {:ok, port} = :gen_tcp.listen(0, ip: {127, 0, 0, 1})
        send(test, {:open, self(), port})
        Process.sleep(:infinity)
      end)

    assert_receive {:open, ^owner, port}, @t
    {port, owner, nil}
  end

  # A connected port whose other side does not read, with megabytes in its queue, its
  # owner, and that other side.
  defp stuck_port! do
    test = self()
    {:ok, l} = :gen_tcp.listen(0, ip: {127, 0, 0, 1}, active: false, recbuf: 4096)
    {:ok, at} = :inet.port(l)

    owner =
      spawn(fn ->
        {:ok, port} =
          :gen_tcp.connect({127, 0, 0, 1}, at, active: false, high_watermark: 64 * @mib)

        send(test, {:port, port})
        :ok = :gen_tcp.send(port, :binary.copy("x", 12 * @mib))
        send(test, :queued)
        Process.sleep(:infinity)
      end)

    {:ok, far} = :gen_tcp.accept(l)
    assert_receive {:port, port}, @t
    assert_receive :queued, @t
    :ok = :gen_tcp.close(l)
    {port, owner, far}
  end

  defp queued(port) do
    {:ok, [send_pend: n]} = :inet.getstat(port, [:send_pend])
    n
  end

  defp gone_port!(port, tries \\ 100) do
    cond do
      :erlang.port_info(port) == :undefined -> :ok
      tries == 0 -> flunk("the port is still there")
      true -> Process.sleep(20) && gone_port!(port, tries - 1)
    end
  end

  defp until!(b, used), do: until!(fn -> counts(b).used == used end)

  defp until!(fun), do: assert(Enum.any?(1..1_000, fn _ -> fun.() or Process.sleep(5) != :ok end))
end
