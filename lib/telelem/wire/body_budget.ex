defmodule Telelem.Wire.BodyBudget do
  @moduledoc """
  The memory that all requests on the primary route may use together (D-065, D-082).

      start_link(limit: bytes, large: bytes, stream: bytes) -> {:ok, pid}
      take(pid, bytes, client_socket) -> {:ok, share} | {:full, limit} | :error
      hand_over(share, pid) -> :ok      # before that process gets the body
      sending(share, upstream_socket, bytes) -> :ok   # by the attempt, before it sends
      sent(upstream_socket) -> bytes           # by the attempt, directly after it sent
      arrived?(upstream_socket, bytes) -> boolean   # before it reports a success
      passed_on(share) -> :ok                  # before it gives the connection away
      kept(share, socket, bytes) -> :ok        # the request is over, the connection goes on

  `Telelem.Serve.HTTP` takes a share for the announced length after authentication and
  routing and **before it reads any of the body**. Without room the request is refused
  then. The gateway never reads more than the announced length, so a share is never
  smaller than its request.

  ## What a share costs

  `:stream`, the memory of one stream whatever its client does, and `body_cost/1`: 4.5 bytes
  for each byte of the body above 16 KiB, which `:stream` covers. All shares together are at
  most `:limit`. Bodies above `free_bytes/0` (1 MiB), the *large* ones, may also have at
  most `:large` body bytes together, so that they cannot take the room of all others.
  `Telelem.Serve.Sizing` works the three out and says where the figures come from.

  With `:shares` there are also never more shares than that, however small. That is for an
  operator's own number of streams (`--max-streams`): what is above it is then refused here,
  before its body is read, like what finds no memory.

  ## When a share comes back

  Not when the request ends. A process that handled a body keeps copies of it until it is
  cleaned up or gone, about four for each body, and an idle connection can keep them for a
  long time. So a share belongs to the processes that can hold a copy, and is returned when
  the last of them **is gone or was let go**:

    * the process of the client's connection, which called `take/3`;
    * the two TLS processes of that connection;
    * the attempt, and a backup attempt, from `hand_over/2`;
    * the two TLS processes of each attempt's upstream connection, from `sending/3`.

  **A connection that ends** takes its processes with it. A peer that ignores the close
  holds the share for as long as it holds our processes, normally about 5 s.

  **A connection that is kept** lets go of the share with `kept/4`, once its request is over.
  If the body was above 64 KiB, this process first has each of the connection's processes
  collect its garbage, which frees the copies, and lets go of each when that is done, however
  long it takes. It does not wait for them, and neither does the caller. What a smaller body
  leaves behind, up to about 200 KB on an idle connection, is not counted.

  **After a large body each process collects ten times.** The first time frees the copies. But
  the VM lets a process that once had many bytes in binaries gather as many again before it
  collects by itself: about 27 MiB after a body of 16 MiB. Nobody would count that garbage,
  since the share is back. Each collection halves that amount. After ten it is at most about
  70 KiB, and for most processes the 32 KiB of a new one (`Telelem.Wire.Limits`, "Early
  collection"; OTP 28, measured with 16 MiB, the largest body).

  ## Collecting for a stream that goes on

  A process that waits does not collect. So a stream keeps what its processes have finished
  with, copies of the request above all, for as long as they have little to do. `collect/2` has
  each of them collect now. The attempt asks for it (`Telelem.Wire.Upstream`, "Collecting").
  It is asked of this process because it alone knows all of them, and it only frees memory:
  **the share stays as it is**, with all its processes, also once they have answered.

  ## The upstream socket of a large body

  **The upstream socket's port** has a queue of what the kernel has not taken yet. By
  default a port whose owner exits stays, with that queue, until the upstream has read it,
  which may be never, and nothing can end it then. So `sending/3` first sets the socket to
  `linger: {true, 0}`: however it is closed later, what is still queued, here and in the
  kernel, is thrown away at once. Without that nothing is sent. An upstream that does not
  read therefore holds a share no longer than our own processes live.

  **Not after a success.** Thrown away must never be a part of a request that ends as a
  success. So the attempt first asks `arrived?/2`: whether the upstream's TCP has
  acknowledged every byte. Only then can it succeed, and only then is the socket set back
  to an ordinary close, without a reset. Nothing of the request is queued any more at that
  moment, here or in the kernel, and nothing but TLS's own closing message follows, so such
  a port cannot stay either.

  When an attempt is gone and its port is not, the port is also ended at once, since its
  TLS processes would try for about 10 s to close in an orderly way. That is only ever a
  port that this attempt named and did not pass on. A port goes a moment after its owner, so
  a share is not returned before `port_info/1` says so.

  **A connection that is given away** must outlive the attempt, and may carry another request
  before the attempt has exited. So the attempt calls `passed_on/1` first, once `arrived?/2`
  said yes: the queue has nothing of the body then, so the share need not wait for the port.

  ## No gap

  Every process is named here before it can have a copy. `hand_over/2` and `sending/3` only
  send a message, from a process that has the share already. Signals between two processes
  arrive in order, so this one always gets that message before it can learn that the
  sender is gone.

  `kept/4` is the last message of its sender about that share. The same process's next
  `take/3` comes after it, so the next request on a connection finds the earlier one's share
  returned if nothing had to be collected and its attempt is gone.

  ## Loss

  Nothing starts another one: a new one would not know the copies that still exist. Without
  it, or without an answer within one second, `take/3` gives `:error` and the request is
  refused. As no request can be served any more, the foreground then ends the gateway
  (`RouteStore.Foreground.Composition`).

  ## What it does not count

  An idle connection's leftovers of up to 64 KiB of body (above). For a body of up to 1 MiB
  that its upstream does not read: what the kernel still has of it once the attempt's
  processes are gone. Requests of the other routes, whose bodies have at most 4 KiB.

  What a client sends ahead of its turn on a kept connection. The gateway reads a few hundred
  KB of it at most, and the kernel keeps the rest, up to the connection's receive buffer. That
  grows with the bodies that were read on the connection, to at most the third number of
  `net.ipv4.tcp_rmem`: 6 MiB by default, which bodies of 1 MiB reach too. The launcher sets
  that number for the gateway's container, whatever the host has. It is a limit for each
  connection and not for all of them, so this memory has no bound of its own.
  """
  use GenServer

  @free 1_048_576
  # `:stream` was measured with a body of this size.
  @covered 16_384
  # What a body of this size leaves on a kept connection is not worth a collection.
  @leftover 65_536
  # How often a process collects before it lets go of a large body ("A connection that is kept").
  @collections 10
  @call_ms 1_000
  # When to look again for a port that was still there when everything else had gone.
  @look_ms 20
  # IPPROTO_TCP, TCP_INFO, and two of the kernel's TCP states.
  @tcp 6
  @tcp_info 11
  @established 1
  @close_wait 8

  @opaque share :: {pid(), reference()}

  @doc "The largest body that is not a large one."
  def free_bytes, do: @free

  @doc "Whether a body of this size is a large one: with a limit of its own, and its port named."
  def large?(bytes), do: bytes > @free

  @doc "The memory that a body of this size takes on top of `:stream`: 4.5 bytes for each above 16 KiB."
  @spec body_cost(non_neg_integer()) :: non_neg_integer()
  def body_cost(bytes), do: div(9 * max(bytes - @covered, 0) + 1, 2)

  @doc "The largest body with at most this `body_cost/1`."
  @spec largest_body(non_neg_integer()) :: pos_integer()
  def largest_body(cost), do: @covered + div(2 * cost, 9)

  @doc """
  Starts it, linked to the caller. Positive integers, the first three required: `:limit`, the
  memory of all shares together; `:large`, the body bytes of all large bodies together;
  `:stream`, the memory of one stream; `:shares`, the most shares at once, any number if not
  given.
  """
  @spec start_link(keyword()) :: GenServer.on_start()
  def start_link(opts) do
    unless Enum.sort(Keyword.keys(opts) -- [:shares]) == [:large, :limit, :stream] and
             Enum.all?(opts, fn {_, v} -> is_integer(v) and v > 0 end),
           do: raise(ArgumentError, "BodyBudget needs :limit, :large and :stream, all positive")

    # Any integer is less than `:infinity`, an atom.
    GenServer.start_link(__MODULE__, Map.merge(%{shares: :infinity}, Map.new(opts)))
  end

  @doc """
  Takes a share for a body of `bytes`, for the calling process and the TLS processes of
  `sock`, its client's `:ssl` socket. `{:full, limit}` without room, with the first of these
  that has none: `:slots` (`:shares`), `:memory` (`:limit`), `:large_bodies` (`:large`).
  `:error` without a budget, an
  answer or a socket of the known form. `:none` as the socket is for a caller that has no
  connection, as in a test without a server: only the caller is named, and a large body is
  an `:error`.
  """
  @spec take(pid() | nil, non_neg_integer(), term()) ::
          {:ok, share()} | {:full, :slots | :memory | :large_bodies} | :error
  def take(server, bytes, sock) when is_pid(server) and is_integer(bytes) and bytes >= 0 do
    with {:ok, pids, _port} <- client(sock, bytes) do
      ref = make_ref()

      # Without an answer in time the share may still be taken. It then ends with this
      # connection, like any other.
      case call(server, {:take, ref, bytes, pids}) do
        :ok -> {:ok, {server, ref}}
        {:full, _limit} = full -> full
        :no_answer -> :error
      end
    end
  end

  def take(_server, _bytes, _sock), do: :error

  defp client(:none, bytes), do: if(large?(bytes), do: :error, else: {:ok, [], nil})
  defp client(sock, _bytes), do: parts(sock)

  @doc "Names a process that is about to get the body. The caller has it. Does not wait."
  @spec hand_over(share() | nil, pid()) :: :ok
  def hand_over(nil, _pid), do: :ok
  def hand_over({server, ref}, pid), do: GenServer.cast(server, {:hold, ref, [pid], nil})

  @doc """
  Names the TLS processes of the connection that the calling attempt is about to send the
  body of `bytes` on. For a large body also the port, after it made sure that the port
  cannot outlive them ("The upstream socket of a large body"). Does not wait. On `:error`
  the caller must not send: the socket is closed, or not an `:ssl` socket of the known form.
  """
  @spec sending(share() | nil, term(), non_neg_integer()) :: :ok | :error
  def sending(nil, _sock, _bytes), do: :ok

  def sending({server, ref}, sock, bytes) do
    with {:ok, pids, port} <- parts(sock),
         {:ok, held} <- if(large?(bytes), do: no_linger(port), else: {:ok, nil}) do
      GenServer.cast(server, {:hold, ref, pids, held})
    else
      _ -> :error
    end
  end

  # The port itself: a TLS process could be busy.
  defp no_linger(port) do
    with :ok <- :inet.setopts(port, linger: {true, 0}), do: {:ok, {self(), port}}
  end

  @doc """
  The request with this body of `bytes` is over, but the connection `sock` goes on: its TLS
  processes, and `others`, let go of the share ("When a share comes back"). Does not wait.
  For the connection of an attempt with a large body only after `passed_on/1`.
  """
  @spec kept(share() | nil, term(), non_neg_integer(), [pid()]) :: :ok
  def kept(share, sock, bytes, others \\ [])
  def kept(nil, _sock, _bytes, _others), do: :ok

  def kept({server, ref}, sock, bytes, others) do
    # Without them the share stays until they are gone.
    pids = with {:ok, pids, _port} <- client(sock, bytes), do: pids, else: (_ -> [])
    GenServer.cast(server, {:kept, ref, others ++ pids, collections(bytes)})
  end

  defp collections(bytes) when bytes <= @leftover, do: 0
  defp collections(bytes), do: if(large?(bytes), do: @collections, else: 1)

  @doc """
  The attempt that calls this has the upstream's acknowledgement of its whole request
  (`arrived?/2`), and is about to give the connection away. Nothing of the body is in the port
  any more, so the share no longer waits for the port, and the port no longer ends with this
  attempt: from here on it can carry another request. Does not wait. Needed before anyone else
  can get the connection; without a port of this attempt it changes nothing.
  """
  @spec passed_on(share() | nil) :: :ok
  def passed_on(nil), do: :ok
  def passed_on({server, ref}), do: GenServer.cast(server, {:passed_on, ref, self()})

  @doc """
  Has every process of the share, and `others`, collect its garbage ("Collecting for a stream
  that goes on"). Does not wait, and changes nothing about the share: `others` do not get it.
  """
  @spec collect(share() | nil, [pid()]) :: :ok
  def collect(nil, _others), do: :ok
  def collect({server, ref}, others), do: GenServer.cast(server, {:collect, ref, others})

  @doc """
  Every byte that this `:ssl` socket's TCP connection was given to send since it was opened:
  the handshake, what TLS adds, and earlier requests too, and also what is still queued.
  `ssl` answers a send only once its bytes are counted here. `:infinity`, which nothing
  reaches, if it cannot be asked.
  """
  @spec sent(term()) :: non_neg_integer() | :infinity
  def sent(sock) do
    with {:ok, _pids, port} <- parts(sock),
         {:ok, [send_oct: n]} <- :inet.getstat(port, [:send_oct]) do
      n
    else
      _ -> :infinity
    end
  end

  @doc """
  Whether the other side's TCP has acknowledged the first `sent` bytes of this connection
  (`sent/1`, asked directly after a request was written). It says nothing about whether the
  other side's program has read them. If so, the socket also closes in the ordinary way
  again (`sending/3` changed that).

  `false` also if the connection is reset or closed by now, or if the kernel does not say:
  then nobody can tell. That takes nothing back from an earlier `true`.

  Two fields of one read of the kernel's `struct tcp_info`, whose layout only ever grows at
  its end:

    * `tcpi_bytes_acked` (Linux 4.1). Only a cumulative acknowledgement raises it, by what
      it covers. A reset, a close, a selective acknowledgement, a retransmission or a closed
      window does not. It covers the whole life of the connection, as `sent/1` does. It also
      counts this side's SYN as one byte, so it must be **more** than `sent`: with as many,
      the last byte is still missing.
    * `tcpi_state`: ESTABLISHED, or CLOSE_WAIT if the other side has ended its sending only.

  What is still outstanding is no proof: a reset empties that queue, and then its count is
  zero as well.
  """
  @spec arrived?(term(), non_neg_integer() | :infinity) :: boolean()
  def arrived?(sock, sent) do
    # Any integer is less than `:infinity`, an atom.
    with {:ok, _pids, port} <- parts(sock),
         {:ok, [{:raw, @tcp, @tcp_info, info}]} <-
           :inet.getopts(port, [{:raw, @tcp, @tcp_info, 128}]),
         <<state, _::binary-size(119), acked::native-64>>
         when state in [@established, @close_wait] and acked > sent <- info do
      _ = :inet.setopts(port, linger: {false, 0})
      true
    else
      _ -> false
    end
  end

  @doc "Whether this is a share. It says nothing about whether it was returned."
  def share?({server, ref}), do: is_pid(server) and node(server) == node() and is_reference(ref)
  def share?(_), do: false

  @doc "The memory taken, the bytes of large bodies in it, and the number of shares."
  def counts(server), do: GenServer.call(server, :counts)

  # The first fields of the pinned OTP's `#sslsocket{}`: the port, the connection's process
  # and the process that sends. Its other fields name processes that live on.
  defp parts(sock) when is_tuple(sock) and tuple_size(sock) > 3 do
    case {elem(sock, 0), elem(sock, 1), elem(sock, 2), elem(sock, 3)} do
      {:sslsocket, port, tls, sender} when is_port(port) and is_pid(tls) and is_pid(sender) ->
        {:ok, [tls, sender], port}

      _ ->
        :error
    end
  end

  defp parts(_), do: :error

  defp call(server, msg) do
    GenServer.call(server, msg, @call_ms)
  catch
    :exit, _ -> :no_answer
  end

  # ── server ──────────────────────────────────────────────────────────────

  # `shares`: ref => %{cost, large, holders, ports}. `holders` maps a live monitor to its
  # process, `ports` an attempt to the port it sends on. `monitors`: monitor => ref.
  @impl true
  def init(%{shares: most} = limits) do
    state = %{most: most, used: 0, used_large: 0, shares: %{}, monitors: %{}}
    {:ok, Map.merge(limits, state)}
  end

  @impl true
  def handle_call({:take, ref, bytes, pids}, {caller, _}, s) do
    cost = s.stream + body_cost(bytes)
    large = if large?(bytes), do: bytes, else: 0

    cond do
      map_size(s.shares) >= s.most ->
        {:reply, {:full, :slots}, s}

      s.used + cost > s.limit ->
        {:reply, {:full, :memory}, s}

      s.used_large + large > s.large ->
        {:reply, {:full, :large_bodies}, s}

      true ->
        share = %{cost: cost, large: large, holders: %{}, ports: %{}}
        s = %{s | used: s.used + cost, used_large: s.used_large + large}
        {:reply, :ok, hold(put_in(s.shares[ref], share), ref, [caller | pids])}
    end
  end

  def handle_call(:counts, _from, s),
    do: {:reply, %{used: s.used, large: s.used_large, shares: map_size(s.shares)}, s}

  @impl true
  # The sender holds the share, so it is there ("No gap").
  def handle_cast({:hold, ref, pids, port}, s) when is_map_key(s.shares, ref),
    do: {:noreply, s |> sends_on(ref, port) |> hold(ref, pids)}

  def handle_cast({:passed_on, ref, pid}, s) when is_map_key(s.shares, ref) do
    {_, s} = pop_in(s.shares[ref].ports[pid])
    {:noreply, s}
  end

  def handle_cast({:kept, ref, pids, 0}, s) when is_map_key(s.shares, ref),
    do: {:noreply, let_go(s, ref, pids)}

  # The answers come below. A process that is gone by now also gives one.
  def handle_cast({:kept, ref, pids, times}, s) when is_map_key(s.shares, ref) do
    for pid <- pids, do: :erlang.garbage_collect(pid, async: {ref, pid, times - 1})
    {:noreply, s}
  end

  # Its answers name no share, so they let nobody go: handle_info/2 ignores them.
  def handle_cast({:collect, ref, others}, s) when is_map_key(s.shares, ref) do
    for pid <- others ++ Map.values(s.shares[ref].holders),
        do: :erlang.garbage_collect(pid, async: {:collected, pid})

    {:noreply, s}
  end

  def handle_cast(_, s), do: {:noreply, s}

  @impl true
  def handle_info({:DOWN, mon, :process, pid, _}, s) when is_map_key(s.monitors, mon) do
    ref = Map.fetch!(s.monitors, mon)
    # An attempt closes its connection before it exits, unless it was killed.
    end_port(s.shares[ref].ports[pid])
    {:noreply, let_go(s, ref, [pid])}
  end

  def handle_info({:garbage_collect, {ref, pid, 0}, _}, s) when is_map_key(s.shares, ref),
    do: {:noreply, let_go(s, ref, [pid])}

  def handle_info({:garbage_collect, {ref, pid, left}, _}, s) when is_map_key(s.shares, ref) do
    :erlang.garbage_collect(pid, async: {ref, pid, left - 1})
    {:noreply, s}
  end

  def handle_info({:look, ref}, s) when is_map_key(s.shares, ref), do: {:noreply, settle(s, ref)}
  def handle_info(_, s), do: {:noreply, s}

  defp hold(s, ref, pids) do
    holders = Map.new(pids, &{Process.monitor(&1), &1})
    s = update_in(s.shares[ref].holders, &Map.merge(&1, holders))
    %{s | monitors: Map.merge(s.monitors, Map.new(holders, fn {mon, _} -> {mon, ref} end))}
  end

  # A DOWN that is already on its way has no monitor here any more and changes nothing.
  defp let_go(s, ref, pids) do
    {gone, left} = Map.split_with(s.shares[ref].holders, fn {_, pid} -> pid in pids end)
    gone = Map.keys(gone)
    Enum.each(gone, &Process.demonitor/1)
    settle(%{put_in(s.shares[ref].holders, left) | monitors: Map.drop(s.monitors, gone)}, ref)
  end

  defp sends_on(s, _ref, nil), do: s
  defp sends_on(s, ref, {pid, port}), do: put_in(s.shares[ref].ports[pid], port)

  defp settle(s, ref) do
    share = Map.fetch!(s.shares, ref)

    cond do
      share.holders != %{} ->
        s

      Enum.any?(share.ports, fn {_, port} -> :erlang.port_info(port) != :undefined end) ->
        Process.send_after(self(), {:look, ref}, @look_ms)
        s

      true ->
        s = %{s | used: s.used - share.cost, used_large: s.used_large - share.large}
        %{s | shares: Map.delete(s.shares, ref)}
    end
  end

  # Without effect on a port that has gone or is already closing.
  defp end_port(nil), do: :ok

  defp end_port(port) do
    Process.exit(port, :kill)
    :ok
  catch
    :error, _ -> :ok
  end
end
