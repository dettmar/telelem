defmodule Telelem.Serve.Listener do
  @moduledoc """
  One-shot owner of the TLS listener and its SNI credential holder. Its one production
  caller is the rehearsal bind step of `RouteStore.Foreground`:

      Telelem.Serve.Listener.start(material, plug, port, connections, gate)

  `connections` is the most client connections at once (`Telelem.Serve.Sizing`). `gate` is the required final check, with no default. A production caller must pass the
  full G3 gate, the very function that is the foreground's `io.gate`; only tests, whose VM
  is not the artifact, may pass `&Diagnostics.check/0`.

  Only a valid v2 or v3 boot manifest selects that step, for a synthetic rehearsal on
  container loopback; v1 keeps `no_bind/1`. A passing check does not authorize serving.

  **Runner-loss fence.** The listener and the holder are unlinked from the runner, so
  alone they would outlive a runner that dies without halting the VM. `start/5` therefore
  first spawns one fence process that monitors the calling process. When that process
  exits, for any reason, a normal return included, the fence halts this VM with status 1
  and `flush: false`: no output, no drain, no store close, as if the VM had been killed.
  That ends every socket the VM holds and releases the store lock. The fence is never
  disarmed, by `stop/1` or by a failed start: from step 2 on, the runner must end by
  halting the VM. The runner monitors the fence as it does the listener, so a lost fence
  makes `lost?/1` true and is a `DOWN` that ends in the runner's teardown.

  `start/5`, in the calling (runner) process:

    1. arms this VM's one launch permit (`OneShotSSL.Permit.arm/1`) with the final check; a
       second start in the same VM is refused here;
    2. spawns the fence, then starts the SNI holder with the certificate and key;
    3. starts Bandit with `options/3`: `ListenerSpec.options/1` unchanged plus the plug,
       `127.0.0.1`, the port, `OneShotSSL` and `tls_options/0`. No credential is in the
       options. `OneShotSSL.listen/2`, in the listener process, claims the permit and runs
       the final check right before the delegated listen;
    4. monitors the process that owns the listen socket (Thousand Island's `:listener`
       child, not only its supervisor) and reads the bound address back.

  The holder and Bandit are started linked with `trap_exit` set only for the duration of
  `start/5`, then monitored and unlinked at once; the fence is never linked. An exit
  therefore reaches the runner only as the `DOWN` of an exact monitor and cannot kill it.
  Any failure stops what was started except the fence, revokes an unclaimed permit and is
  the fixed `:error`; no reason is returned.

  Nothing is rebound: if the socket's owner dies, the runner gets its `DOWN` at once and
  `lost?/1` is true, whatever its supervisor does next. Thousand Island's restarts are
  denied by the consumed permit.

  `stop/1` stops the Thousand Island supervisor (at most 1000 ms), then the holder (at
  most 250 ms). `:ok` only if both stopped normally and they and the socket's owner are
  dead. A timeout kills nothing.
  Thousand Island's own drain is longer: it gives an open connection `shutdown_timeout`
  (default 15 s, unchanged here), and it stops its acceptor supervisors one after the
  other, so a lower value would not bound the whole stop. An idle connection, kept after a
  complete stream, closes at once. One that is busy, or that has not sent its first byte,
  and outlasts the 1000 ms gives `:error` and may stay open until the VM halts.

  Limits: the starts, the final check and the address read are not bounded here. The final
  check is a snapshot. The fence acts on the runner's exit only: not on a runner that is
  alive but stuck, and not if the fence itself was killed and the runner then dies before
  it has handled that `DOWN`.
  """

  alias Telelem.Serve.{ListenerSpec, OneShotSSL}
  alias Telelem.Serve.OneShotSSL.Permit
  alias Telelem.Wire.Limits
  alias __MODULE__.SNI

  @enforce_keys [:server, :socket_owner, :holder, :fence, :port, :monitors]
  defstruct @enforce_keys

  @type t :: %__MODULE__{
          server: pid(),
          socket_owner: pid(),
          holder: pid(),
          fence: pid(),
          port: :inet.port_number(),
          monitors: %{reference() => pid()}
        }

  @ip {127, 0, 0, 1}
  @server_stop_ms 1_000
  @holder_stop_ms 250

  @doc "Starts the holder and the listener once per VM; see the module doc."
  @spec start(term(), term(), :inet.port_number(), pos_integer(), (-> term())) ::
          {:ok, t()} | :error
  def start(%{cert: cert, key: {tag, der} = key}, plug, port, connections, check)
      when is_binary(cert) and is_atom(tag) and is_binary(der) and port in 0..65_535 and
             is_integer(connections) and is_function(check, 0) do
    case Permit.arm(check) do
      :ok -> armed([%{cert: cert, key: key}], fn -> options(plug, port, connections) end)
      _ -> :error
    end
  end

  def start(_material, _plug, _port, _connections, _check), do: :error

  defp armed(certs_keys, options) do
    fence = fence()
    mons = %{Process.monitor(fence) => fence}
    old = Process.flag(:trap_exit, true)

    result =
      case launch(fn -> SNI.start_link(certs_keys) end, mons) do
        {:ok, holder, mons} -> served(holder, fence, options, mons)
        :error -> stopped([], mons)
      end

    Process.flag(:trap_exit, old)
    if result == :error, do: Permit.revoke()
    result
  end

  # The runner-loss fence (module doc), not linked to anything. A runner that is already
  # dead when the monitor is set gives its DOWN at once, so no death is missed.
  defp fence do
    runner = self()

    spawn(fn ->
      ref = Process.monitor(runner)

      receive do
        {:DOWN, ^ref, :process, ^runner, _reason} -> :erlang.halt(1, flush: false)
      end
    end)
  end

  defp served(holder, fence, options, mons) do
    case launch(fn -> Bandit.start_link(options.()) end, mons) do
      {:ok, server, mons} -> bound(server, holder, fence, mons)
      :error -> stopped([{holder, @holder_stop_ms}], mons)
    end
  end

  defp bound(server, holder, fence, mons) do
    case contained(fn -> socket_owner(server) end) do
      {:returned, owner} when is_pid(owner) ->
        # An owner that is already dead gives its DOWN at once.
        mons = Map.put(mons, Process.monitor(owner), owner)
        addressed(server, owner, holder, fence, mons)

      _ ->
        stopped(stops(server, holder), mons)
    end
  end

  # The one child whose init opened the listen socket; the socket closes with it.
  defp socket_owner(server) do
    [owner] = for {:listener, pid, _, _} <- Supervisor.which_children(server), do: pid
    owner
  end

  defp addressed(server, owner, holder, fence, mons) do
    case contained(fn -> ThousandIsland.listener_info(server) end) do
      {:returned, {:ok, {@ip, port}}} when is_integer(port) and port > 0 ->
        {:ok,
         %__MODULE__{
           server: server,
           socket_owner: owner,
           holder: holder,
           fence: fence,
           port: port,
           monitors: mons
         }}

      _ ->
        stopped(stops(server, holder), mons)
    end
  end

  # Monitored, then unlinked; an EXIT delivered before the unlink is flushed (the
  # monitor still reports that exit).
  defp launch(start, mons) do
    case contained(start) do
      {:returned, {:ok, pid}} when is_pid(pid) ->
        ref = Process.monitor(pid)
        Process.unlink(pid)

        receive do
          {:EXIT, ^pid, _} -> :ok
        after
          0 -> :ok
        end

        {:ok, pid, Map.put(mons, ref, pid)}

      _ ->
        :error
    end
  end

  @doc false
  # The Bandit options; the plug is `{module, init_opts}` or `{fun/2, opts}`.
  def options(plug, port, connections) do
    ListenerSpec.options(connections)
    |> Keyword.update!(
      :thousand_island_options,
      &(&1 ++ [transport_module: OneShotSSL, transport_options: tls_options()])
    )
    |> Kernel.++(plug: plug, ip: @ip, port: port)
  end

  @doc """
  The listener's TLS `transport_options`: the SNI callback, as an external function
  with no captured environment, and the kernel's send buffer for each client,
  `downstream_sndbuf` of `Telelem.Wire.Limits`. Accepted connections inherit it; without
  it Linux lets it grow to megabytes for a client that does not read. The TLS process that
  writes to a client collects in full each time (`Telelem.Wire.Limits`, "Full collection").
  No certificate, key or other credential material.
  """
  def tls_options do
    [
      sni_fun: &SNI.sni/1,
      sndbuf: %Limits{}.downstream_sndbuf,
      sender_spawn_opts: Limits.full_sweep()
    ]
  end

  @doc "The bounded stop: the listener, then the holder, not the fence; see the module doc."
  @spec stop(t()) :: :ok | :error
  def stop(%__MODULE__{} = l) do
    result = stop_all(stops(l.server, l.holder), l.monitors)
    if Process.alive?(l.socket_owner), do: :error, else: result
  end

  defp stops(server, holder), do: [{server, @server_stop_ms}, {holder, @holder_stop_ms}]

  defp stopped(stops, mons) do
    _ = stop_all(stops, mons)
    :error
  end

  # In order, each attempted whatever the others returned; then every monitor is removed.
  defp stop_all(stops, mons) do
    results = for {pid, ms} <- stops, do: contained(fn -> GenServer.stop(pid, :normal, ms) end)
    gone = not Enum.any?(stops, fn {pid, _ms} -> Process.alive?(pid) end)
    for ref <- Map.keys(mons), do: Process.demonitor(ref, [:flush])
    if gone and Enum.all?(results, &(&1 == {:returned, :ok})), do: :ok, else: :error
  end

  @doc "True if the supervisor, the socket's owner, the holder or the fence is dead. Never waits."
  @spec lost?(t()) :: boolean()
  def lost?(%__MODULE__{} = l),
    do: not Enum.all?([l.server, l.socket_owner, l.holder, l.fence], &Process.alive?/1)

  defp contained(fun) do
    {:returned, fun.()}
  catch
    _, _ -> :failed
  end

  defmodule SNI do
    @moduledoc """
    SNI credential holder and callback of `Telelem.Serve.Listener`.

    One process, registered under this module's name, holds the `certs_keys`. `sni/1` is
    the listener's `sni_fun`: for exactly `~c"localhost"` it fetches them with a call
    bounded by `@lookup_ms`; every other name, and any lookup failure (no holder,
    timeout, holder exit), answers `:unrecognized`. It never raises, so OTP `ssl` never
    logs a crashed or erroneous `sni_fun`.
    """
    use GenServer

    @host ~c"localhost"
    @lookup_ms 1_000

    @doc "Starts the holder, linked to the caller."
    def start_link([_ | _] = certs_keys),
      do: GenServer.start_link(__MODULE__, certs_keys, name: __MODULE__)

    @doc "Stops the holder within `timeout` ms; `:ok` or `:error`."
    def stop(holder, timeout) do
      GenServer.stop(holder, :normal, timeout)
    catch
      :exit, _ -> :error
    end

    @doc "The listener's `sni_fun`; see the moduledoc."
    def sni(@host) do
      GenServer.call(__MODULE__, :certs_keys, @lookup_ms)
    catch
      :exit, _ -> :unrecognized
    end

    def sni(_name), do: :unrecognized

    @impl true
    def init(certs_keys), do: {:ok, certs_keys}

    @impl true
    def handle_call(:certs_keys, _from, certs_keys),
      do: {:reply, [certs_keys: certs_keys], certs_keys}

    # Replaces the `:state` field (the held `certs_keys`) with `:redacted`.
    @impl true
    def format_status(status), do: Map.replace(status, :state, :redacted)
  end
end
