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

  test "the declared sizes, and no larger ones" do
    assert B.free_bytes() == @mib
    assert B.limit() == 512 * @mib
    assert :sys.get_state(budget!([])).limit == 512 * @mib

    for opts <- [[limit: 512 * @mib + 1], [limit: 0], [limit: 1.0], [size: 1]],
        do: assert_raise(ArgumentError, fn -> B.start_link(opts) end)
  end

  test "exactly full is not too full, one byte more is, and a refusal takes nothing" do
    b = budget!(limit: 10)
    one = holder!(b, 6)
    assert take(b, 5) == :full
    two = holder!(b, 4)
    assert take(b, 1) == :full
    assert B.counts(b) == %{used: 10, shares: 2}
    gone!(one)
    until!(b, 4)
    three = holder!(b, 6)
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
      h = holder!(b, 70)
      attempt = attempt!(h)
      all = Map.merge(h.pids, attempt.pids)
      order = Enum.sort_by(order, &:erlang.phash2({&1, seed}))
      {last, before} = List.pop_at(order, -1)

      for who <- before do
        kill!(all[who])
        assert B.counts(b) == %{used: 70, shares: 1}
        assert take(b, 31) == :full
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
          {:ok, share} = B.take(b, 60, sock)
          for i <- [2, 3], do: Process.exit(elem(sock, i), :kill)
          send(test, {:share, share})
          B.hand_over(share, next)
          Process.exit(self(), :kill)
        end)

      assert_receive {:DOWN, ^mon, :process, ^caller, :killed}, @t
      assert B.counts(b).used == 60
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

    assert B.counts(b) == %{used: 0, shares: 0}

    true = :erlang.suspend_process(b)
    {caller, mon} = spawn_monitor(fn -> exit({:got, B.take(b, 50, good)}) end)
    assert_receive {:DOWN, ^mon, :process, ^caller, {:got, :error}}, @t
    true = :erlang.resume_process(b)
    assert B.counts(b).used == 50
    for i <- [2, 3], do: kill!(elem(good, i))
    until!(b, 0)

    Process.unlink(b)
    kill!(b)
    assert B.take(b, 1, good) == :error
    assert B.hand_over({b, make_ref()}, self()) == :ok
  end

  test "nothing is sent uncounted, or on a port that could stay: another form, or a closed socket" do
    b = budget!(limit: 100)
    assert B.sending({b, make_ref()}, {:other, 1, 2, 3}) == :error
    assert B.sending({b, make_ref()}, sock(idle!(), idle!())) == :error
    assert B.sending(nil, {:other, 1, 2, 3}) == :ok
  end

  test "requests that are not in the budget cannot change it" do
    b = budget!(limit: 100)
    B.hand_over({b, make_ref()}, self())
    send(b, {:look, make_ref()})
    send(b, {:DOWN, make_ref(), :process, self(), :normal})
    assert B.counts(b) == %{used: 0, shares: 0}
  end

  # ── the upstream's port ─────────────────────────────────────────────────

  test "an attempt that is killed takes its port with it, with everything still queued" do
    b = budget!(limit: 100)
    h = holder!(b, 50)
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
        h = holder!(b, 100)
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
    h = holder!(b, 50)
    {port, _, far} = stuck = stuck_port!()
    a = attempt!(h, stuck)
    # Undoes what sending/2 did, which nothing in the gateway does.
    :ok = :inet.setopts(port, linger: {false, 0})
    true = :erlang.suspend_process(b)
    for {_, pid} <- a.pids, do: kill!(pid)
    gone!(h)
    true = :erlang.resume_process(b)
    Process.sleep(300)
    assert :erlang.port_info(port) != :undefined
    assert B.counts(b).used == 50
    :ok = :gen_tcp.close(far)
    until!(b, 0)
    assert :erlang.port_info(port) == :undefined
  end

  test "an attempt that is killed never takes another request's port, or its share, with it" do
    b = budget!(limit: 100)
    {one, two} = {holder!(b, 40), holder!(b, 50)}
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
      assert B.sending({budget!([]), make_ref()}, sock) == :ok
      :ok = :gen_tcp.send(port, :binary.copy("x", bytes))
      assert queued(port) > 0 == queued?
      sent = B.sent(sock)
      # What is still queued here counts as sent.
      assert sent == bytes
      assert B.arrived(sock, sent) == :no
      assert :inet.getopts(port, [:linger]) == {:ok, linger: {true, 0}}

      # All but the last bytes, which are more than fits into the other side's buffer: its
      # window is closed.
      left = div(@mib, 2)
      {:ok, _} = :gen_tcp.recv(far, bytes - left, @t)
      assert queued(port) == 0
      Process.sleep(50)
      assert B.arrived(sock, sent) == :no
      {:ok, _} = :gen_tcp.recv(far, left, @t)
      yes!(sock, sent)
      assert :inet.getopts(port, [:linger]) == {:ok, linger: {false, 0}}
      :ok = :gen_tcp.close(port)
      assert :gen_tcp.recv(far, 0, @t) == {:error, :closed}
      assert B.arrived(sock, sent) == :gone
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
        :ok = B.sending({budget!([]), make_ref()}, sock)

        # One byte: the SYN, which the kernel counts too, must not stand in for it.
        :ok = :inet.setopts(far, [{:raw, 6, 12, <<0::32>>}])
        :ok = :gen_tcp.send(port, "x")
        sent = B.sent(sock)
        assert sent == 3_001
        before = info(port)
        answer = B.arrived(sock, sent)
        reset!(far, port)
        later = info(port)

        if before.unacked == 1 and later.acked == before.acked do
          assert answer == :no
          # What the check asked before: nothing outstanding, nothing unsent, nothing here.
          assert %{state: 7, unacked: 0, unsent: 0} = later
          assert queued(port) == 0
          assert B.arrived(sock, sent) == :no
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
    assert B.arrived(sock, sent) == :no
  end

  test "arrived: the other side's FIN alone says nothing, and does not hide an acknowledgement" do
    # It ends its sending first, and reads on.
    {port, far, sock} = pair!(recbuf: 4096)
    :ok = :gen_tcp.shutdown(far, :write)
    until_state!(port, 8)
    :ok = :gen_tcp.send(port, :binary.copy("x", @mib))
    sent = B.sent(sock)
    assert B.arrived(sock, sent) == :no
    {:ok, _} = :gen_tcp.recv(far, @mib, @t)
    yes!(sock, sent)
    assert info(port).state == 8

    # It reads all, and then closes.
    {port, far, sock} = pair!()
    :ok = :gen_tcp.send(port, "all of it")
    {:ok, "all of it"} = :gen_tcp.recv(far, 9, @t)
    :ok = :gen_tcp.close(far)
    until_state!(port, 8)
    assert B.arrived(sock, B.sent(sock)) == :yes

    # It closes with a part unread: Linux then sends a reset.
    {port, far, sock} = pair!(recbuf: 4096)
    :ok = :gen_tcp.send(port, :binary.copy("x", @mib))
    :ok = :gen_tcp.close(far)
    until_state!(port, 7)
    assert B.arrived(sock, B.sent(sock)) == :no
  end

  test "arrived: this side's own FIN does not count for a byte of the request" do
    {port, far, sock} = pair!(recbuf: 4096)
    :ok = :gen_tcp.send(port, :binary.copy("x", @mib))
    sent = B.sent(sock)
    :ok = :gen_tcp.shutdown(port, :write)
    assert B.arrived(sock, sent) == :no
    {:ok, _} = :gen_tcp.recv(far, @mib, @t)
    {:error, :closed} = :gen_tcp.recv(far, 0, @t)
    # All of it is there, and so is the FIN, but this side has closed: not asked again.
    assert B.arrived(sock, sent) == :no
  end

  test "arrived: a close before that is a reset, and no form or port that is unknown is a yes" do
    {:ok, l} = :gen_tcp.listen(0, ip: {127, 0, 0, 1}, active: false, recbuf: 4096)
    {:ok, at} = :inet.port(l)
    {:ok, port} = :gen_tcp.connect({127, 0, 0, 1}, at, active: false, sndbuf: 4 * @mib)
    {:ok, far} = :gen_tcp.accept(l)
    :ok = :inet.setopts(far, show_econnreset: true)
    :ok = B.sending({budget!([]), make_ref()}, sock(idle!(), idle!(), port))
    :ok = :gen_tcp.send(port, :binary.copy("x", @mib))
    :ok = :gen_tcp.close(port)
    assert {:error, :econnreset} = drained(far)

    for bad <- [nil, {}, {:other, 1, 2, 3}, sock(idle!(), idle!())] do
      assert B.sent(bad) == :infinity
      assert B.arrived(bad, 0) == :gone
    end

    # A count that could not be read is never reached.
    {_port, _far, live} = pair!()
    assert B.arrived(live, 0) == :yes
    assert B.arrived(live, :infinity) == :no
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
    do: assert(Enum.any?(1..200, fn _ -> B.arrived(sock, sent) == :yes or pause() end))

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

  defp budget!(opts) do
    {:ok, b} = B.start_link(opts)
    b
  end

  # From this test process, which holds nothing afterwards if it is refused.
  defp take(b, bytes), do: B.take(b, bytes, sock(idle!(), idle!()))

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
    %{share: share, pids: %{caller: caller, tls: tls, sender: sender}}
  end

  # An attempt that was handed the body and is sending it.
  defp attempt!(h, stuck \\ nil) do
    test = self()
    {port, owner, _} = stuck || open_port!()
    sender = idle!()
    sock = sock(owner, sender, port)
    pid = spawn(&runs/0)
    run(h.pids.caller, fn -> B.hand_over(h.share, pid) end)

    run(pid, fn ->
      :ok = B.sending(h.share, sock)
      send(test, {:sending, pid})
    end)

    assert_receive {:sending, ^pid}, @t
    %{port: port, pids: %{attempt: pid, up: owner, up_sender: sender}}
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

  defp until!(b, used, tries \\ 250) do
    cond do
      B.counts(b).used == used -> :ok
      tries == 0 -> flunk("#{inspect(B.counts(b))}, not #{used}")
      true -> Process.sleep(20) && until!(b, used, tries - 1)
    end
  end
end
