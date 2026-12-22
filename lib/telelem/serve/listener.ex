defmodule Telelem.Serve.Listener do
  @moduledoc """
  One-shot owner of the TLS listener and its SNI credential holder, for a future bind
  step of `RouteStore.Foreground` (`io.bind`, which passes the boot material):

      bind: &Telelem.Serve.Listener.start(&1, plug, port, gate)

  `gate` is the required final check, with no default. A production caller must pass the
  full G3 gate, the same `fn -> RuntimeGate.run(rel) end` as the foreground's `io.gate`;
  only tests, whose VM is not the artifact, may pass `&Diagnostics.check/0`.

  Nothing selects it: the production bind step is `no_bind/1`, and starting this module
  is neither authorized nor implied by a passing check.

  **Required gate before any bind is selected: a runner-loss fence.** It does not exist.
  The processes here are unlinked from the runner, so a runner that dies without halting
  the VM (for example killed) would leave the listener accepting, with no owner to stop
  it, in a VM that still holds the store lock.

  `start/4`, in the calling (runner) process:

    1. arms this VM's one launch permit (`OneShotSSL.Permit.arm/1`) with the final check; a
       second start in the same VM is refused here;
    2. starts the SNI holder with the certificate and key;
    3. starts Bandit with `options/2`: `ListenerSpec.options/0` unchanged plus the plug,
       `127.0.0.1`, the port, `OneShotSSL` and the SNI callback. No credential is in the
       options. `OneShotSSL.listen/2`, in the listener process, claims the permit and runs
       the final check right before the delegated listen;
    4. reads the bound address back.

  Each process is started linked with `trap_exit` set only for the duration of `start/4`,
  then monitored and unlinked at once. An exit therefore reaches the runner only as the
  `DOWN` of an exact monitor and cannot kill it. Any failure stops what was started,
  revokes an unclaimed permit and is the fixed `:error`; no reason is returned.

  Nothing is rebound: if the listener process dies, Thousand Island's restarts are denied
  by the consumed permit, its supervisor gives up and the runner gets that `DOWN`.

  `stop/1` stops the Thousand Island supervisor (at most 1000 ms), then the holder (at
  most 250 ms). `:ok` only if both stopped normally and are dead. A timeout kills nothing.
  Thousand Island's own drain is longer: it gives an open connection `shutdown_timeout`
  (default 15 s, unchanged here), and it stops its 100 acceptor supervisors one after the
  other, so a lower value would not bound the whole stop. A connection that outlasts the
  1000 ms gives `:error` and may stay open until the VM halts.

  Limits: the starts, the final check and the address read are not bounded here. The final
  check is a snapshot.
  """

  alias Telelem.Serve.{ListenerSpec, OneShotSSL}
  alias Telelem.Serve.OneShotSSL.Permit
  alias __MODULE__.SNI

  @enforce_keys [:server, :holder, :port, :monitors]
  defstruct @enforce_keys

  @type t :: %__MODULE__{
          server: pid(),
          holder: pid(),
          port: :inet.port_number(),
          monitors: %{reference() => pid()}
        }

  @ip {127, 0, 0, 1}
  @server_stop_ms 1_000
  @holder_stop_ms 250

  @doc "Starts the holder and the listener once per VM; see the module doc."
  @spec start(term(), term(), :inet.port_number(), (-> term())) :: {:ok, t()} | :error
  def start(%{cert: cert, key: {tag, der} = key}, plug, port, check)
      when is_binary(cert) and is_atom(tag) and is_binary(der) and port in 0..65_535 and
             is_function(check, 0) do
    case Permit.arm(check) do
      :ok -> armed([%{cert: cert, key: key}], plug, port)
      _ -> :error
    end
  end

  def start(_material, _plug, _port, _check), do: :error

  defp armed(certs_keys, plug, port) do
    old = Process.flag(:trap_exit, true)

    result =
      with {:ok, holder, mons} <- launch(fn -> SNI.start_link(certs_keys) end, %{}) do
        case launch(fn -> Bandit.start_link(options(plug, port)) end, mons) do
          {:ok, server, mons} -> bound(server, holder, mons)
          :error -> stopped([{holder, @holder_stop_ms}], mons)
        end
      end

    Process.flag(:trap_exit, old)
    if result == :error, do: Permit.revoke()
    result
  end

  defp bound(server, holder, mons) do
    case contained(fn -> ThousandIsland.listener_info(server) end) do
      {:returned, {:ok, {@ip, port}}} when is_integer(port) and port > 0 ->
        {:ok, %__MODULE__{server: server, holder: holder, port: port, monitors: mons}}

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
  def options(plug, port) do
    ListenerSpec.options()
    |> Keyword.update!(
      :thousand_island_options,
      &(&1 ++ [transport_module: OneShotSSL, transport_options: tls_options()])
    )
    |> Kernel.++(plug: plug, ip: @ip, port: port)
  end

  @doc """
  The listener's TLS `transport_options`: only the SNI callback, as an external function
  with no captured environment. No certificate, key or other credential material.
  """
  def tls_options, do: [sni_fun: &SNI.sni/1]

  @doc "The bounded stop: the listener, then the holder; see the module doc."
  @spec stop(t()) :: :ok | :error
  def stop(%__MODULE__{} = l), do: stop_all(stops(l.server, l.holder), l.monitors)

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

  @doc "True if the listener supervisor or the holder is dead. Never waits."
  @spec lost?(t()) :: boolean()
  def lost?(%__MODULE__{server: s, holder: h}),
    do: not (Process.alive?(s) and Process.alive?(h))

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
