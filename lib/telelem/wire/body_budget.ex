defmodule Telelem.Wire.BodyBudget do
  @moduledoc """
  The memory that all request bodies above `free_bytes/0` (1 MiB) may use together:
  512 MiB of body bytes (D-062, D-065). Smaller bodies never come here.

      start_link([]) -> {:ok, pid}
      take(pid, bytes, client_socket) -> {:ok, share} | :full | :error
      hand_over(share, pid) -> :ok      # before that process gets the body
      sending(share, upstream_socket) -> :ok   # by the attempt, before it sends
      arrived?(upstream_socket) -> boolean     # by the attempt, before it reports a success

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
  success. So the attempt first asks `arrived?/1`: whether the upstream's TCP has
  acknowledged every byte. Only then can it succeed, and only then is the socket set back
  to an ordinary close, without a reset. Nothing is queued any more at that moment, here or
  in the kernel, and nothing but TLS's own closing message follows, so such a port cannot
  stay either.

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
  # IPPROTO_TCP and TCP_INFO.
  @tcp 6
  @tcp_info 11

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
  Whether the other side's TCP has acknowledged everything that was sent on this `:ssl`
  socket. Then the socket also closes in the ordinary way again (`sending/2` changed that).
  Says nothing about whether the other side's program has read it. `false` if that is not
  known, as for a socket that is closed already.

  The two counts in the kernel's `struct tcp_info` (Linux 4.6 or later, whose layout only
  ever grows at its end): packets sent and not acknowledged, and bytes not sent yet.
  """
  @spec arrived?(term()) :: boolean()
  def arrived?(sock) do
    # The queue here first: what leaves it is in the kernel's counts afterwards.
    with {:ok, _pids, port} <- parts(sock),
         {:ok, [send_pend: 0]} <- :inet.getstat(port, [:send_pend]),
         {:ok, [{:raw, @tcp, @tcp_info, info}]} <-
           :inet.getopts(port, [{:raw, @tcp, @tcp_info, 148}]),
         <<_::binary-size(24), 0::32, _::binary-size(116), 0::32>> <- info do
      :inet.setopts(port, linger: {false, 0}) == :ok
    else
      _ -> false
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
