defmodule Telelem.Wire.Holder do
  @moduledoc """
  Owns upstream connections **between** requests (D-034). While a request
  runs, its `Telelem.Wire.Upstream` attempt owns the connection; the holder
  never sends, never parses and never starts a connection.

  The ordinary composition starts one, under `start_supervisor/1`, and
  `Telelem.Serve.Primary` passes it to every attempt whose target allows it (`:reuse`,
  see `Telelem.Wire.Upstream`, "Kept connections").

  ## What it promises

    * It holds only what an attempt gave it after a clean exchange. The
      attempt decides that; the holder checks the limits.
    * **Any** byte, close or error from an idle connection discards it. Idle
      sockets sit with `active: :once`, so the holder sees it at once, and
      `take/3` looks again before it returns one.
    * A connection goes only to an attempt with the same `key/3`.
    * If the attempt dies while a connection changes hands, the holder closes
      it. If the holder dies, OTP `ssl` closes every socket it owns.
    * The holder never waits for a connection's `ssl` process, so an upstream
      that stalls one connection does not hold up the others.
    * No caller waits longer than `call_ms/0` for any one step here. No answer,
      no holder and no connection are all `:none` (or `:refused`), and the
      attempt then does what it does without a holder.

  ## Limits

  `start_link/1` accepts smaller values only, but for `:max_idle`, which follows from the
  machine (`Telelem.Serve.Sizing`) and may be up to 16,384.

  | Option | Default | Meaning |
  | --- | --- | --- |
  | `:max_idle` | 128 | connections held in all (see below) |
  | `:idle_ms` | 3,000 | from the end of one request to the start of the next |
  | `:max_age_ms` | 60,000 | from the TLS handshake |
  | `:max_uses` | 1,000 | requests per connection |

  `:max_idle` counts idle connections, those changing hands **and those waiting
  to be closed**: `:ssl.close/1` waits up to 5 s for a peer that does not close
  its side, and as long as the peer likes if it has blocked our `ssl` process.
  When full, the holder refuses the newest; its attempt closes it. So an
  upstream that never lets go of its connections costs at most `:max_idle` open
  sockets here, and then the reuse. The most recently used connection is handed
  out first.

  ## Loss and restart

  `start_supervisor/1` starts a holder again after a crash, with an empty list, at
  most 3 times within 60 s. One crash more ends the supervisor too, and nothing
  starts another. A request that finds no holder, or a dead one, opens its own
  connection and closes it. So losing a holder costs speed, not requests.

  ## Changing hands

  Every blocking `ssl` call is made for the attempt, not for the holder, in a
  helper that is given up after `call_ms/0`.

  Giving back, `give/4`:

    1. The attempt offers the connection. The holder counts it and monitors the
      attempt.
    2. The attempt makes the holder the socket's owner and arms the socket.
    3. The attempt says so, without waiting. This is the last step and the only
      one that lets another request have the connection.

  `go?` is asked after each of the two steps that can block. So a cancel that
  arrives during one of them stops the handover, and the attempt closes the
  connection.

  Taking, `take/3`:

    1. The holder takes the newest match from its list and names it.
    2. The attempt makes itself the owner and asks `ssl` whether the socket is
      still armed. It is not once anything was delivered, to whomever.
    3. The attempt says so. Without that, the holder closes the connection.

  `Mint.HTTP.controlling_process/2` is not used: it forwards waiting socket
  messages to the new owner, where leftover bytes would look like the answer to
  the next request.

  ## Not covered

    * A blocked `ssl` process is not ended, only counted. Its socket stays open
      until the peer goes away.
    * A new holder does not know the sockets an earlier one was still closing.
      They are not part of its `:max_idle`.
    * A connection that an attempt closes itself is not counted here.
    * Bytes still on their way when `take/3` looks. The attempt looks again, but
      later ones can reach the client. See `Telelem.Wire.Upstream`, "Kept
      connections".
  """
  use GenServer

  alias Telelem.Sandbox.VerifiedTarget
  alias Telelem.Wire.Limits

  @defaults [max_idle: 128, idle_ms: 3_000, max_age_ms: 60_000, max_uses: 1_000]
  @most Keyword.put(@defaults, :max_idle, 16_384)
  @call_ms 100
  @restarts [max_restarts: 3, max_seconds: 60]
  @tags [:ssl, :ssl_closed, :ssl_error]

  @typedoc "A connection with the time of its handshake and the requests it has carried."
  @type lease :: %{conn: Mint.HTTP.t(), opened_ms: integer(), uses: pos_integer()}
  @opaque key :: tuple()

  # ── API ─────────────────────────────────────────────────────────────────

  @doc "Starts a holder. Raises `ArgumentError` for an unknown option or one that is too large."
  @spec start_link(keyword()) :: GenServer.on_start()
  def start_link(opts \\ []) do
    for {k, v} <- opts do
      max = @most[k] || raise ArgumentError, "Holder: option #{inspect(k)} is not accepted"

      unless is_integer(v) and v in 1..max,
        do: raise(ArgumentError, "Holder: #{inspect(k)} must be an integer in 1..#{max}")
    end

    GenServer.start_link(__MODULE__, Map.new(Keyword.merge(@defaults, opts)))
  end

  @doc """
  Starts a supervisor with one holder ("Loss and restart"). It is linked to the
  caller; `opts` are those of `start_link/1`.
  """
  @spec start_supervisor(keyword()) :: Supervisor.on_start()
  def start_supervisor(opts \\ []),
    do: Supervisor.start_link([{__MODULE__, opts}], [strategy: :one_for_one] ++ @restarts)

  @doc """
  The holder that a supervisor from `start_supervisor/1` has now, or nil: there is
  none, or no answer within `call_ms/0`. It may be gone by the time it is used.
  """
  @spec current(pid()) :: pid() | nil
  def current(sup) do
    case call(sup, :which_children, @call_ms) do
      [{__MODULE__, pid, _, _}] when is_pid(pid) -> pid
      _ -> nil
    end
  end

  @doc """
  The longest wait for one step, in ms. `take/3` and `give/4` have two each,
  `untouched?/1` and `passive?/1` are one.
  """
  def call_ms, do: @call_ms

  @doc """
  What two requests must share to use one connection: the tenant, the
  deployment, its address and port, and every option the connection was opened
  with, the CA certificates included. These are the values themselves, compared as
  they are, so there is nothing to compute or to remember per request.

  No upstream credential exists yet. Once one does, a reference to it (never
  the credential) belongs in this key.
  """
  @spec key(String.t(), VerifiedTarget.t(), Limits.t()) :: key()
  def key(tenant_id, %VerifiedTarget{} = t, %Limits{} = l) do
    opened_with = {VerifiedTarget.tls_opts(t), l.upstream_recbuf, l.upstream_read_buffer}
    {tenant_id, t.deployment_id, t.address, t.port, opened_with}
  end

  @doc """
  Asks for an idle connection, for at most `wait_ms`. On `{:ok, lease}` the
  caller owns its socket, which is armed (`active: :once`) and has delivered
  nothing since its last request.
  """
  @spec take(pid(), key(), integer()) :: {:ok, lease()} | :none
  def take(_holder, _key, wait_ms) when wait_ms < 1, do: :none

  def take(holder, key, wait_ms) do
    ref = make_ref()
    me = self()

    with {:ok, lease} <- call(holder, {:take, ref, key, now() + wait_ms}, wait_ms),
         sock = Mint.HTTP.get_socket(lease.conn),
         true <- within(fn -> :ssl.controlling_process(sock, me) == :ok and armed?(sock) end) do
      GenServer.cast(holder, {:took, ref})
      {:ok, lease}
    else
      :none ->
        :none

      _ ->
        # Also without an answer: the holder may still name a connection.
        GenServer.cast(holder, {:not_taken, ref})
        :none
    end
  end

  @doc """
  Gives a connection to the holder. The caller must own its passive socket.
  `go?` is asked after each step that can block, and `false` stops here.

  After `:ok` the caller must not touch the connection. After `:refused` it must
  close it, whoever owns the socket by then. If it dies first, the holder does.
  """
  @spec give(pid(), key(), lease(), (-> boolean())) :: :ok | :refused
  def give(holder, key, lease, go? \\ fn -> true end) do
    ref = make_ref()
    sock = Mint.HTTP.get_socket(lease.conn)

    arm = fn ->
      :ssl.controlling_process(sock, holder) == :ok and :ssl.setopts(sock, active: :once) == :ok
    end

    with :ok <- call(holder, {:offer, ref, key, lease}, @call_ms),
         true <- go?.(),
         true <- within(arm),
         true <- go?.() do
      GenServer.cast(holder, {:given, ref, now()})
    else
      _ -> :refused
    end
  end

  @doc """
  Whether a socket from `take/3` is still armed, so that nothing was delivered
  from it. `false` too if `ssl` does not say so within `call_ms/0`.
  """
  def untouched?(sock), do: within(fn -> armed?(sock) end)

  @doc """
  Makes a socket of the caller passive. What it delivered before that is in the
  caller's mailbox (`touched?/1`). `false` if `ssl` does not do so within `call_ms/0`.
  """
  def passive?(sock), do: within(fn -> :ssl.setopts(sock, active: false) == :ok end)

  @doc "Whether the socket has a message waiting for the calling process. Consumes one."
  def touched?(sock) do
    receive do
      {tag, ^sock} when tag in @tags -> true
      {tag, ^sock, _} when tag in @tags -> true
    after
      0 -> false
    end
  end

  @doc """
  Counts: `idle`, `offered` (being given back), `lent` (being taken) and
  `closing`. Their sum never exceeds `:max_idle`.
  """
  def counts(holder), do: GenServer.call(holder, :counts)

  # An answer after the limit is dropped (the call's alias is gone).
  defp call(holder, msg, wait_ms) do
    GenServer.call(holder, msg, wait_ms)
  catch
    :exit, _ -> :no_answer
  end

  # `ssl` sets `active` to false when it delivers.
  defp armed?(sock), do: :ssl.getopts(sock, [:active]) == {:ok, [active: :once]}

  # Whether `f`, whose `ssl` calls have no timeout, returned true in time.
  defp within(f) do
    {pid, mon} = spawn_monitor(fn -> exit({:within, f.()}) end)

    receive do
      {:DOWN, ^mon, :process, _, reason} -> reason == {:within, true}
    after
      @call_ms ->
        Process.exit(pid, :kill)
        Process.demonitor(mon, [:flush])
        false
    end
  end

  # ── server ──────────────────────────────────────────────────────────────

  # `idle`: newest first, %{id, key, lease, until, timer}.
  # `moving`: ref => {:offered | :lent, monitor, key, lease}.
  # `closing`: the monitors of the processes that close a connection.
  @impl true
  def init(limits),
    do: {:ok, %{limits: limits, idle: [], moving: %{}, closing: MapSet.new()}}

  @impl true
  def handle_call({:offer, ref, key, lease}, {pid, _}, s) do
    held = length(s.idle) + map_size(s.moving) + MapSet.size(s.closing)

    if held < s.limits.max_idle and lease.uses < s.limits.max_uses and now() < old_at(s, lease),
      do: {:reply, :ok, move(s, ref, :offered, pid, key, lease)},
      else: {:reply, :refused, s}
  end

  def handle_call({:take, ref, key, until}, {pid, _}, s) do
    {lease, s} = pick(s, key, until)

    if lease,
      do: {:reply, {:ok, lease}, move(s, ref, :lent, pid, key, lease)},
      else: {:reply, :none, s}
  end

  def handle_call(:counts, _from, s) do
    how = Enum.frequencies_by(s.moving, fn {_, m} -> elem(m, 0) end)

    counts = %{
      idle: length(s.idle),
      offered: Map.get(how, :offered, 0),
      lent: Map.get(how, :lent, 0),
      closing: MapSet.size(s.closing)
    }

    {:reply, counts, s}
  end

  @impl true
  def handle_cast({:given, ref, at}, s) do
    case settle(s, ref) do
      {{:offered, _, key, lease}, s} -> {:noreply, list(s, key, lease, at)}
      {nil, s} -> {:noreply, s}
    end
  end

  def handle_cast({:took, ref}, s), do: {:noreply, s |> settle(ref) |> elem(1)}
  def handle_cast({:not_taken, ref}, s), do: {:noreply, discard(s, ref)}

  @impl true
  def handle_info({tag, sock}, s) when tag in @tags, do: {:noreply, touched(s, sock)}
  def handle_info({tag, sock, _}, s) when tag in @tags, do: {:noreply, touched(s, sock)}
  def handle_info({:expired, id}, s), do: {:noreply, drop(s, &(&1.id == id))}

  def handle_info({:DOWN, mon, :process, _, _}, s) do
    case Enum.find(s.moving, fn {_, m} -> elem(m, 1) == mon end) do
      {ref, _} -> {:noreply, discard(s, ref)}
      nil -> {:noreply, %{s | closing: MapSet.delete(s.closing, mon)}}
    end
  end

  def handle_info(_, s), do: {:noreply, s}

  @impl true
  # The state names tenants and addresses; a crash report needs neither.
  def format_status(status),
    do: Map.new(status, fn {k, _} -> {k, if(k == :log, do: [], else: :redacted)} end)

  # ── idle connections ────────────────────────────────────────────────────

  defp list(s, key, lease, at) do
    until = min(at + s.limits.idle_ms, old_at(s, lease))
    left = until - now()

    if left > 0 do
      id = make_ref()
      timer = Process.send_after(self(), {:expired, id}, left)
      %{s | idle: [%{id: id, key: key, lease: lease, until: until, timer: timer} | s.idle]}
    else
      close(s, lease)
    end
  end

  # The newest match that has not expired. Expired ones on the way are closed.
  defp pick(s, key, until) do
    now = now()
    e = if now < until, do: Enum.find(s.idle, &(&1.key === key))

    cond do
      e == nil -> {nil, s}
      now < e.until -> {e.lease, unlist(s, e)}
      true -> s |> drop(&(&1.id == e.id)) |> pick(key, until)
    end
  end

  # A message from a socket that is idle or changing hands: not usable.
  defp touched(s, sock) do
    case Enum.find(s.moving, fn {_, m} -> sock?(elem(m, 3), sock) end) do
      {ref, _} -> discard(s, ref)
      nil -> drop(s, &sock?(&1.lease, sock))
    end
  end

  defp drop(s, which) do
    case Enum.find(s.idle, which) do
      nil -> s
      e -> s |> unlist(e) |> close(e.lease)
    end
  end

  defp unlist(s, e) do
    Process.cancel_timer(e.timer)
    %{s | idle: List.delete(s.idle, e)}
  end

  defp sock?(lease, sock), do: Mint.HTTP.get_socket(lease.conn) == sock
  defp old_at(s, lease), do: lease.opened_ms + s.limits.max_age_ms

  # ── connections changing hands, or closing ──────────────────────────────

  defp move(s, ref, how, pid, key, lease),
    do: put_in(s.moving[ref], {how, Process.monitor(pid), key, lease})

  defp settle(s, ref) do
    {m, moving} = Map.pop(s.moving, ref)
    if m, do: Process.demonitor(elem(m, 1), [:flush])
    {m, %{s | moving: moving}}
  end

  defp discard(s, ref) do
    {m, s} = settle(s, ref)
    if m, do: close(s, elem(m, 3)), else: s
  end

  # Not waited for, but counted until it is done.
  defp close(s, lease) do
    {_, mon} = spawn_monitor(fn -> Mint.HTTP.close(lease.conn) end)
    %{s | closing: MapSet.put(s.closing, mon)}
  end

  defp now, do: System.monotonic_time(:millisecond)
end
