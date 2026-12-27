defmodule Telelem.Wire.BodyBudget do
  @moduledoc """
  The memory that all request bodies above `free_bytes/0` (1 MiB) may use together:
  512 MiB of body bytes (D-062, D-065). Smaller bodies never come here.

      start_link([]) -> {:ok, pid}
      take(pid, bytes, client_socket) -> {:ok, share} | :full | :error
      hand_over(share, pid) -> :ok      # before that process gets the body
      sending(share, upstream_socket) -> :ok   # by the attempt, before it sends
      sent(upstream_socket) -> bytes           # by the attempt, directly after it sent
      arrived(upstream_socket, bytes) -> :yes | :no | :gone   # before it reports a success

  `Telelem.Serve.HTTP` takes a share of the announced length after authentication and
  routing and **before it reads any of the body**. Without room the request is refused
  then. The gateway never reads more than the announced length, so a share is never
  smaller than its body.

  ## When a share comes back

  Not when the request ends. A process that handled a large body keeps copies of it until
  it is cleaned up or gone, about four for each body, and an idle connection can keep them
  for a long time. So a share belongs to the processes that can hold a copy, and is
  returned when the last of them **is gone**:

    * the process of the client's connection, which called `take/3`;
    * the two TLS processes of that connection;
    * the attempt, and a backup attempt, from `hand_over/2`;
    * the two TLS processes of each attempt's upstream connection, from `sending/2`.

  That only ends if the connections do: after such a request the gateway closes the
  client's connection and does not keep the upstream's. A peer that ignores the close
  holds the share for as long as it holds our processes, normally about 5 s.

  **The upstream socket's port** has a queue of what the kernel has not taken yet. By
  default a port whose owner exits stays, with that queue, until the upstream has read it,
  which may be never, and nothing can end it then. So `sending/2` first sets the socket to
  `linger: {true, 0}`: however it is closed later, what is still queued, here and in the
  kernel, is thrown away at once. Without that nothing is sent. An upstream that does not
  read therefore holds a share no longer than our own processes live.

  **Not after a success.** Thrown away must never be a part of a request that ends as a
  success. So the attempt first asks `arrived/2`: whether the upstream's TCP has
  acknowledged every byte. Only then can it succeed, and only then is the socket set back
  to an ordinary close, without a reset. Nothing of the request is queued any more at that
  moment, here or in the kernel, and nothing but TLS's own closing message follows, so such
  a port cannot stay either.

  When an attempt is gone and its port is not, the port is also ended at once, since its
  TLS processes would try for about 10 s to close in an orderly way. That is only ever the
  port that this attempt named, whose connection no other request gets. A port goes a
  moment after its owner, so a share is not returned before `port_info/1` says so.

  ## No gap

  Every process is named here before it can have a copy. `hand_over/2` and `sending/2` only
  send a message, from a process that has the share already. Signals between two processes
  arrive in order, so this one always gets that message before it can learn that the
  sender is gone.

  ## Loss

  Nothing starts another one: a new one would not know the copies that still exist. Without
  it, or without an answer within one second, `take/3` gives `:error` and the request is
  refused. Bodies up to `free_bytes/0` are served as before, and so is a request that has
  its share already.

  ## What it does not count

  The bytes are those of the body, not of the memory: that is about four times as much.
  Copies in the kernel, and what a TLS process reads before anyone asks for it (one round
  of the driver's small reads), are not counted.
  """
  use GenServer

  @free 1_048_576
  @limit 512 * 1_048_576
  @call_ms 1_000
  # When to look again for a port that was still there when everything else had gone.
  @look_ms 20
  # IPPROTO_TCP, TCP_INFO, and two of the kernel's TCP states.
  @tcp 6
  @tcp_info 11
  @established 1
  @close_wait 8

  @opaque share :: {pid(), reference()}

  @doc "The largest body that needs no share."
  def free_bytes, do: @free

  @doc "The bytes of all shares together, at most."
  def limit, do: @limit

  @doc "Starts it, linked to the caller. `:limit` accepts a smaller value than `limit/0` only."
  @spec start_link(keyword()) :: GenServer.on_start()
  def start_link(opts) do
    limit = Keyword.get(opts, :limit, @limit)

    unless Keyword.keys(opts) -- [:limit] == [] and is_integer(limit) and limit in 1..@limit,
      do: raise(ArgumentError, "BodyBudget: only :limit is accepted, an integer in 1..#{@limit}")

    GenServer.start_link(__MODULE__, limit)
  end

  @doc """
  Takes a share of `bytes` for the calling process and the TLS processes of `sock`, its
  client's `:ssl` socket. `:full` without room. `:error` without a budget, an answer or a
  socket of the known form.
  """
  @spec take(pid() | nil, pos_integer(), term()) :: {:ok, share()} | :full | :error
  def take(server, bytes, sock) when is_pid(server) and is_integer(bytes) and bytes > 0 do
    with {:ok, pids, _port} <- parts(sock) do
      ref = make_ref()

      # Without an answer in time the share may still be taken. It then ends with this
      # connection, like any other.
      case call(server, {:take, ref, bytes, pids}) do
        :ok -> {:ok, {server, ref}}
        :full -> :full
        :no_answer -> :error
      end
    end
  end

  def take(_server, _bytes, _sock), do: :error

  @doc "Names a process that is about to get the body. The caller has it. Does not wait."
  @spec hand_over(share() | nil, pid()) :: :ok
  def hand_over(nil, _pid), do: :ok
  def hand_over({server, ref}, pid), do: GenServer.cast(server, {:hold, ref, [pid], nil})

  @doc """
  Names the TLS processes and the port of the connection that the calling attempt is about
  to send the body on, after it made sure that the port cannot outlive them ("When a share
  comes back"). Does not wait. On `:error` the caller must not send: the socket is closed,
  or not an `:ssl` socket of the known form.
  """
  @spec sending(share() | nil, term()) :: :ok | :error
  def sending(nil, _sock), do: :ok

  def sending({server, ref}, sock) do
    # The port itself: a TLS process could be busy.
    with {:ok, pids, port} <- parts(sock),
         :ok <- :inet.setopts(port, linger: {true, 0}) do
      GenServer.cast(server, {:hold, ref, pids, {self(), port}})
    else
      _ -> :error
    end
  end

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
  other side's program has read them.

    * `:yes`: they are acknowledged, and the connection is alive. The socket then also closes
      in the ordinary way again (`sending/2` changed that).
    * `:no`: they are not, or the connection was reset.
    * `:gone`: the socket is closed here, or the kernel does not say. Nobody can tell any
      more. It takes nothing back from an earlier `:yes`.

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
  @spec arrived(term(), non_neg_integer() | :infinity) :: :yes | :no | :gone
  def arrived(sock, sent) do
    with {:ok, _pids, port} <- parts(sock),
         {:ok, [{:raw, @tcp, @tcp_info, info}]} <-
           :inet.getopts(port, [{:raw, @tcp, @tcp_info, 128}]) do
      case info do
        # Any integer is less than `:infinity`, an atom.
        <<state, _::binary-size(119), acked::native-64>>
        when state in [@established, @close_wait] and acked > sent ->
          _ = :inet.setopts(port, linger: {false, 0})
          :yes

        _ ->
          :no
      end
    else
      _ -> :gone
    end
  end

  @doc "Whether this is a share. It says nothing about whether it was returned."
  def share?({server, ref}), do: is_pid(server) and node(server) == node() and is_reference(ref)
  def share?(_), do: false

  @doc "The bytes taken and the number of shares."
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

  # `shares`: ref => %{bytes, holders, ports}. `holders` is the number of live monitors,
  # `ports` maps an attempt to the port it sends on. `monitors`: monitor => ref.
  @impl true
  def init(limit), do: {:ok, %{limit: limit, used: 0, shares: %{}, monitors: %{}}}

  @impl true
  def handle_call({:take, ref, bytes, pids}, {caller, _}, s) do
    if s.used + bytes <= s.limit do
      share = %{bytes: bytes, holders: 0, ports: %{}}
      s = %{s | used: s.used + bytes, shares: Map.put(s.shares, ref, share)}
      {:reply, :ok, hold(s, ref, [caller | pids])}
    else
      {:reply, :full, s}
    end
  end

  def handle_call(:counts, _from, s),
    do: {:reply, %{used: s.used, shares: map_size(s.shares)}, s}

  @impl true
  # The sender holds the share, so it is there ("No gap").
  def handle_cast({:hold, ref, pids, port}, s) when is_map_key(s.shares, ref),
    do: {:noreply, s |> sends_on(ref, port) |> hold(ref, pids)}

  def handle_cast(_, s), do: {:noreply, s}

  @impl true
  def handle_info({:DOWN, mon, :process, pid, _}, s) when is_map_key(s.monitors, mon) do
    {ref, monitors} = Map.pop!(s.monitors, mon)
    share = Map.fetch!(s.shares, ref)
    # An attempt closes its connection before it exits, unless it was killed.
    end_port(share.ports[pid])
    share = %{share | holders: share.holders - 1}
    {:noreply, settle(%{s | monitors: monitors, shares: Map.put(s.shares, ref, share)}, ref)}
  end

  def handle_info({:look, ref}, s) when is_map_key(s.shares, ref), do: {:noreply, settle(s, ref)}
  def handle_info(_, s), do: {:noreply, s}

  defp hold(s, ref, pids) do
    monitors = Map.new(pids, &{Process.monitor(&1), ref})
    s = update_in(s.shares[ref].holders, &(&1 + map_size(monitors)))
    %{s | monitors: Map.merge(s.monitors, monitors)}
  end

  defp sends_on(s, _ref, nil), do: s
  defp sends_on(s, ref, {pid, port}), do: put_in(s.shares[ref].ports[pid], port)

  defp settle(s, ref) do
    share = Map.fetch!(s.shares, ref)

    cond do
      share.holders > 0 ->
        s

      Enum.any?(share.ports, fn {_, port} -> :erlang.port_info(port) != :undefined end) ->
        Process.send_after(self(), {:look, ref}, @look_ms)
        s

      true ->
        %{s | used: s.used - share.bytes, shares: Map.delete(s.shares, ref)}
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
