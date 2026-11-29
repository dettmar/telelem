defmodule Telelem.Test.Serve.HeldListenSSL do
  @moduledoc """
  Test-only Thousand Island transport for `Telelem.Test.Serve.HTTPSLoopbackChild`'s
  `:unpublished` mode: `Telelem.Test.Serve.OneShotSSL` (the pinned SSL
  transport behind the one-shot launch permit) with a barrier *after* a
  successful `listen/2`. Not production wiring and not a listener owner;
  nothing under `lib/` refers to it.

  `listen/2` calls `OneShotSSL.listen/2` once, which claims the child's launch
  permit and only then delegates to `ThousandIsland.Transports.SSL.listen/2`.
  Any error is returned unchanged. On `{:ok, socket}` it calls
  `HTTPSLoopbackChild.unpublished_bound/1` with that socket (fixed lines: the
  listen call counters, then the bound port and the child's OS PID; see that
  function) and then never returns: the Thousand Island listener stays in its
  `init/1`, so `Bandit.start_link/1` does not return,
  `ThousandIsland.listener_info/1` is never asked and the child never prints
  `ready`. The bound socket stays open until the VM halts (the test's
  `abort`, EOF, the watchdog or the `timeout` wrapper).

  Every other callback, including the optional `handshake/2`, is a plain
  `defdelegate` to `OneShotSSL`, which delegates each of them to
  `ThousandIsland.Transports.SSL`, so `handshake_timeout` and the TLS options
  behave as with the unwrapped transport.
  """
  @behaviour ThousandIsland.Transport

  alias Telelem.Test.Serve.{HTTPSLoopbackChild, OneShotSSL}

  @impl ThousandIsland.Transport
  def listen(port, options) do
    case OneShotSSL.listen(port, options) do
      {:ok, socket} ->
        HTTPSLoopbackChild.unpublished_bound(socket)
        hold()

      other ->
        other
    end
  end

  # Never returns; nothing sends this message.
  defp hold do
    receive do
      {__MODULE__, :never_sent} -> hold()
    end
  end

  @impl ThousandIsland.Transport
  defdelegate accept(listener_socket), to: OneShotSSL
  @impl ThousandIsland.Transport
  defdelegate handshake(socket), to: OneShotSSL
  @impl ThousandIsland.Transport
  defdelegate handshake(socket, timeout), to: OneShotSSL
  @impl ThousandIsland.Transport
  defdelegate upgrade(socket, opts), to: OneShotSSL
  @impl ThousandIsland.Transport
  defdelegate controlling_process(socket, pid), to: OneShotSSL
  @impl ThousandIsland.Transport
  defdelegate recv(socket, length, timeout), to: OneShotSSL
  @impl ThousandIsland.Transport
  defdelegate send(socket, data), to: OneShotSSL
  @impl ThousandIsland.Transport
  defdelegate sendfile(socket, filename, offset, length), to: OneShotSSL
  @impl ThousandIsland.Transport
  defdelegate getopts(socket, options), to: OneShotSSL
  @impl ThousandIsland.Transport
  defdelegate setopts(socket, options), to: OneShotSSL
  @impl ThousandIsland.Transport
  defdelegate shutdown(socket, way), to: OneShotSSL
  @impl ThousandIsland.Transport
  defdelegate close(socket), to: OneShotSSL
  @impl ThousandIsland.Transport
  defdelegate sockname(socket), to: OneShotSSL
  @impl ThousandIsland.Transport
  defdelegate peername(socket), to: OneShotSSL
  @impl ThousandIsland.Transport
  defdelegate peercert(socket), to: OneShotSSL
  @impl ThousandIsland.Transport
  defdelegate secure?(), to: OneShotSSL
  @impl ThousandIsland.Transport
  defdelegate getstat(socket), to: OneShotSSL
  @impl ThousandIsland.Transport
  defdelegate negotiated_protocol(socket), to: OneShotSSL
  @impl ThousandIsland.Transport
  defdelegate connection_information(socket), to: OneShotSSL
end
