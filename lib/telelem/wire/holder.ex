defmodule Telelem.Wire.Holder do
  @moduledoc """
  Owns upstream connections **between** requests (D-034). While a request
  runs, its `Telelem.Wire.Upstream` attempt owns the connection; the holder
  never sends, never parses and never starts a connection.

  Off in the shipped profile: nothing there starts a holder or passes one to
  an attempt (`:reuse`, see `Telelem.Wire.Upstream`, "Kept connections").

  ## What it promises

    * It holds only what an attempt gave it after a clean exchange. The
      attempt decides that; the holder checks the limits.
    * **Any** byte, close or error from an idle connection discards it. Idle
      sockets sit with `active: :once`, so the holder sees it at once, and
      `take/3` looks again before it hands one out.
    * A connection goes only to an attempt with the same `key/3`.
    * One owner at a time. If the attempt dies while a connection changes
      hands, the holder closes it. If the holder dies, OTP `ssl` closes every
      socket it owns.
    * No caller waits longer than `call_ms/0` for one answer. No answer, no
      holder and no connection are all `:none` (or `:refused`), and the
      attempt then does what it does without a holder.

  ## Limits

  `start_link/1` accepts smaller values only.

  | Option | Default | Meaning |
  | --- | --- | --- |
  | `:max_idle` | 128 | connections held in all, those being given back included |
  | `:idle_ms` | 3,000 | from the end of one request to the start of the next |
  | `:max_age_ms` | 60,000 | from the TLS handshake |
  | `:max_uses` | 1,000 | requests per connection |

  When full it refuses the newest rather than close another. The most recently
  used connection is handed out first.

  ## Giving back: `give/3`, in the attempt's process

    1. The attempt offers the connection. The holder notes it and monitors the
      attempt.
    2. The attempt makes the holder the socket's owner.
    3. The attempt says so. The holder arms the socket and lists it as idle.

  `Mint.HTTP.controlling_process/2` is not used, here or in `take/3`: it
  forwards waiting socket messages to the new owner, where leftover bytes
  would look like the answer to the next request.

  ## Not covered

    * **Closing takes time.** `:ssl.close/1` waits up to 5 s for a peer that
      does not close its side. So `close/1` runs in a process of its own, and
      the socket can stay open that long after it was discarded.
    * **A stuck `ssl` process.** `take/3` makes the holder call the
      connection's `ssl` process, which has no timeout. An upstream that keeps
      that process busy blocks the holder. Requests are then served on new
      connections, each after waiting `call_ms/0` for the holder.
    * Bytes still on their way when `take/3` looks. See
      `Telelem.Wire.Upstream`, "Kept connections".
  """
  use GenServer

  alias Telelem.Sandbox.VerifiedTarget
  alias Telelem.Wire.Limits

  @defaults [max_idle: 128, idle_ms: 3_000, max_age_ms: 60_000, max_uses: 1_000]
  @call_ms 100
  @tags [:ssl, :ssl_closed, :ssl_error]

  @typedoc "A connection with the time of its handshake and the requests it has carried."
  @type lease :: %{conn: Mint.HTTP.t(), opened_ms: integer(), uses: pos_integer()}
  @opaque key :: tuple()

  # ── API ─────────────────────────────────────────────────────────────────

  @doc "Starts a holder. Raises `ArgumentError` for an unknown option or one above its default."
  @spec start_link(keyword()) :: GenServer.on_start()
  def start_link(opts \\ []) do
    for {k, v} <- opts do
      max = @defaults[k] || raise ArgumentError, "Holder: option #{inspect(k)} is not accepted"

      unless is_integer(v) and v in 1..max,
        do: raise(ArgumentError, "Holder: #{inspect(k)} must be an integer in 1..#{max}")
    end

    GenServer.start_link(__MODULE__, Map.new(Keyword.merge(@defaults, opts)))
  end

  @doc "The longest wait for one answer of the holder, in ms."
  def call_ms, do: @call_ms

  @doc """
  What two requests must share to use one connection: the tenant, the
  deployment, its address and port, and every option the connection was opened
  with, the CA certificates included (as a digest).

  No upstream credential exists yet. Once one does, a reference to it (never
  the credential) belongs in this key.
  """
  @spec key(String.t(), VerifiedTarget.t(), Limits.t()) :: key()
  def key(tenant_id, %VerifiedTarget{} = t, %Limits{} = l) do
    opened_with = {VerifiedTarget.tls_opts(t), l.upstream_recbuf, l.upstream_read_buffer}
    digest = :crypto.hash(:sha256, :erlang.term_to_binary(opened_with, [:deterministic]))
    {tenant_id, t.deployment_id, t.address, t.port, digest}
  end

  @doc """
  Asks for an idle connection, for at most `wait_ms`. On `{:ok, lease}` the
  caller owns its socket, which is passive and had delivered nothing.
  """
  @spec take(pid(), key(), integer()) :: {:ok, lease()} | :none
  def take(_holder, _key, wait_ms) when wait_ms < 1, do: :none

  def take(holder, key, wait_ms) do
    ref = make_ref()

    case call(holder, {:take, ref, key, now() + wait_ms}, wait_ms) do
      {:ok, lease} ->
        GenServer.cast(holder, {:took, ref})
        {:ok, lease}

      :none ->
        :none

      :no_answer ->
        # It may still handle the request and give this process a connection.
        GenServer.cast(holder, {:not_taken, ref})
        :none
    end
  end

  @doc """
  Gives a connection to the holder. The caller must own its passive socket. On
  `:refused` it still does, and must close it. After `:ok` it must not touch it.
  """
  @spec give(pid(), key(), lease()) :: :ok | :refused
  def give(holder, key, lease) do
    ref = make_ref()

    with :ok <- call(holder, {:offer, ref, key, lease}, @call_ms),
         :ok <- :ssl.controlling_process(Mint.HTTP.get_socket(lease.conn), holder) do
      # The holder owns it now, whatever this call returns.
      _ = call(holder, {:given, ref, now()}, @call_ms)
      :ok
    else
      _ ->
        GenServer.cast(holder, {:withdrawn, ref})
        :refused
    end
  end

  @doc "Closes a connection without waiting for it, from any process."
  @spec close(Mint.HTTP.t()) :: :ok
  def close(conn) do
    spawn(fn -> Mint.HTTP.close(conn) end)
    :ok
  end

  @doc "Whether the socket has a message waiting for the calling process. Consumes one."
  def touched?(sock) do
    receive do
      {tag, ^sock} when tag in @tags -> true
      {tag, ^sock, _} when tag in @tags -> true
    after
      0 -> false
    end
  end

  @doc "Counts: `idle`, `offered` (being given back) and `lent` (being taken)."
  def counts(holder), do: GenServer.call(holder, :counts)

  # An answer after the limit is dropped (the call's alias is gone).
  defp call(holder, msg, wait_ms) do
    GenServer.call(holder, msg, wait_ms)
  catch
    :exit, _ -> :no_answer
  end

  # ── server ──────────────────────────────────────────────────────────────

  # `idle`: newest first, %{key, lease, sock, until, timer}.
  # `moving`: ref => {:offered | :lent, monitor, key, lease}.
  @impl true
  def init(limits), do: {:ok, %{limits: limits, idle: [], moving: %{}}}

  @impl true
  def handle_call({:offer, ref, key, lease}, {pid, _}, s) do
    %{max_idle: max, max_uses: uses} = s.limits

    if length(s.idle) + count(s, :offered) < max and lease.uses < uses and
         now() < old_at(s, lease),
       do: {:reply, :ok, move(s, ref, :offered, pid, key, lease)},
       else: {:reply, :refused, s}
  end

  def handle_call({:given, ref, at}, _from, s) do
    case settle(s, ref) do
      {{:offered, _, key, lease}, s} -> {:reply, :ok, list(s, key, lease, at)}
      {nil, s} -> {:reply, :ok, s}
    end
  end

  def handle_call({:take, ref, key, until}, {pid, _}, s) do
    {found, s} = pick(s, key, pid, until)

    if found,
      do: {:reply, {:ok, found}, move(s, ref, :lent, pid, key, found)},
      else: {:reply, :none, s}
  end

  def handle_call(:counts, _from, s) do
    {:reply, %{idle: length(s.idle), offered: count(s, :offered), lent: count(s, :lent)}, s}
  end

  @impl true
  # `:withdrawn`: the attempt still owns the connection and closes it.
  def handle_cast({how, ref}, s) when how in [:took, :withdrawn], do: {:noreply, drop(s, ref)}
  def handle_cast({:not_taken, ref}, s), do: {:noreply, discard(s, ref)}

  @impl true
  def handle_info({tag, sock}, s) when tag in @tags, do: {:noreply, dead(s, sock)}
  def handle_info({tag, sock, _}, s) when tag in @tags, do: {:noreply, dead(s, sock)}
  def handle_info({:expired, sock}, s), do: {:noreply, dead(s, sock)}

  def handle_info({:DOWN, mon, :process, _, _}, s) do
    case Enum.find(s.moving, fn {_, m} -> elem(m, 1) == mon end) do
      {ref, _} -> {:noreply, discard(s, ref)}
      nil -> {:noreply, s}
    end
  end

  def handle_info(_, s), do: {:noreply, s}

  @impl true
  # The state names tenants and addresses; a crash report needs neither.
  def format_status(status),
    do: Map.new(status, fn {k, _} -> {k, if(k == :log, do: [], else: :redacted)} end)

  # ── idle connections ────────────────────────────────────────────────────

  defp list(s, key, lease, at) do
    sock = Mint.HTTP.get_socket(lease.conn)
    until = min(at + s.limits.idle_ms, old_at(s, lease))
    left = until - now()

    if left > 0 and :ssl.setopts(sock, active: :once) == :ok do
      timer = Process.send_after(self(), {:expired, sock}, left)
      e = %{key: key, lease: lease, sock: sock, until: until, timer: timer}
      %{s | idle: [e | s.idle]}
    else
      close(lease.conn)
      s
    end
  end

  # The newest match that is still usable, now owned by `pid`. Every other one
  # tried on the way is closed.
  defp pick(s, key, pid, until) do
    case now() < until && Enum.find(s.idle, &(&1.key == key)) do
      e when is_map(e) ->
        s = unlist(s, e)

        if now() < e.until and quiet?(e.sock) and :ssl.controlling_process(e.sock, pid) == :ok do
          {e.lease, s}
        else
          close(e.lease.conn)
          pick(s, key, pid, until)
        end

      _ ->
        {nil, s}
    end
  end

  # The `ssl` process answers `setopts` after all it had already delivered, so
  # the second look sees that too. The first look avoids the call for a
  # connection that is closing: its `ssl` process may answer seconds later.
  defp quiet?(sock),
    do: not touched?(sock) and :ssl.setopts(sock, active: false) == :ok and not touched?(sock)

  defp dead(s, sock) do
    case Enum.find(s.idle, &(&1.sock == sock)) do
      nil ->
        s

      e ->
        close(e.lease.conn)
        unlist(s, e)
    end
  end

  defp unlist(s, e) do
    Process.cancel_timer(e.timer)
    %{s | idle: List.delete(s.idle, e)}
  end

  defp old_at(s, lease), do: lease.opened_ms + s.limits.max_age_ms

  # ── connections changing hands ──────────────────────────────────────────

  defp move(s, ref, how, pid, key, lease),
    do: put_in(s.moving[ref], {how, Process.monitor(pid), key, lease})

  defp settle(s, ref) do
    {m, moving} = Map.pop(s.moving, ref)
    if m, do: Process.demonitor(elem(m, 1), [:flush])
    {m, %{s | moving: moving}}
  end

  defp drop(s, ref), do: s |> settle(ref) |> elem(1)

  defp discard(s, ref) do
    {m, s} = settle(s, ref)
    if m, do: close(elem(m, 3).conn)
    s
  end

  defp count(s, how), do: Enum.count(s.moving, fn {_, m} -> elem(m, 0) == how end)

  defp now, do: System.monotonic_time(:millisecond)
end
