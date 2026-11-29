defmodule Telelem.Test.Serve.OneShotSSL do
  @moduledoc """
  Test-only Thousand Island transport for `Telelem.Test.Serve.HTTPSLoopbackChild`'s
  permit modes: `ThousandIsland.Transports.SSL` (pinned 1.6.0) with a one-shot
  listen permit in front of `listen/2`. Not production wiring and not a listener
  owner; nothing under `lib/` refers to it.

  `listen/2` first claims the launch permit (`__MODULE__.Permit.claim/0`) and
  delegates to `ThousandIsland.Transports.SSL.listen/2` only if that claim
  succeeded. The claim happens before the delegated call, so the permit is
  consumed whatever the delegated call then does (bind error, raise): at most
  one delegated `listen/2` per permit. A denied claim returns
  `{:error, reason}` with a fixed atom from `Permit` and makes no `:ssl` call.

  Every other callback, including the optional `handshake/2`, is a plain
  `defdelegate` to `ThousandIsland.Transports.SSL`, so OTP `ssl` options and
  callbacks (the SNI `sni_fun`, ALPN, the configured `handshake_timeout`) behave
  as with the unwrapped transport. `handshake/2` matters: pinned
  `ThousandIsland.Socket` passes `handshake_timeout` only when the transport
  module exports `handshake/2`, and otherwise calls `handshake/1`, which waits
  without a deadline.

  Limits: a permit bounds calls that go through this module only. It does not
  stop other code in the VM from calling `:ssl.listen/2` or
  `ThousandIsland.Transports.SSL` directly, and it says nothing about listener
  teardown or socket lifetime after a failed start.
  """
  @behaviour ThousandIsland.Transport

  alias ThousandIsland.Transports.SSL
  alias __MODULE__.Permit

  @impl ThousandIsland.Transport
  def listen(port, options) do
    case Permit.claim() do
      :ok -> SSL.listen(port, options)
      {:error, _} = denied -> denied
    end
  end

  @impl ThousandIsland.Transport
  defdelegate accept(listener_socket), to: SSL
  @impl ThousandIsland.Transport
  defdelegate handshake(socket), to: SSL
  @impl ThousandIsland.Transport
  defdelegate handshake(socket, timeout), to: SSL
  @impl ThousandIsland.Transport
  defdelegate upgrade(socket, opts), to: SSL
  @impl ThousandIsland.Transport
  defdelegate controlling_process(socket, pid), to: SSL
  @impl ThousandIsland.Transport
  defdelegate recv(socket, length, timeout), to: SSL
  @impl ThousandIsland.Transport
  defdelegate send(socket, data), to: SSL
  @impl ThousandIsland.Transport
  defdelegate sendfile(socket, filename, offset, length), to: SSL
  @impl ThousandIsland.Transport
  defdelegate getopts(socket, options), to: SSL
  @impl ThousandIsland.Transport
  defdelegate setopts(socket, options), to: SSL
  @impl ThousandIsland.Transport
  defdelegate shutdown(socket, way), to: SSL
  @impl ThousandIsland.Transport
  defdelegate close(socket), to: SSL
  @impl ThousandIsland.Transport
  defdelegate sockname(socket), to: SSL
  @impl ThousandIsland.Transport
  defdelegate peername(socket), to: SSL
  @impl ThousandIsland.Transport
  defdelegate peercert(socket), to: SSL
  @impl ThousandIsland.Transport
  defdelegate secure?(), to: SSL
  @impl ThousandIsland.Transport
  defdelegate getstat(socket), to: SSL
  @impl ThousandIsland.Transport
  defdelegate negotiated_protocol(socket), to: SSL
  @impl ThousandIsland.Transport
  defdelegate connection_information(socket), to: SSL

  defmodule Permit do
    @moduledoc """
    One-shot listen permit: a one-slot `:atomics` cell, `0` armed, `1` claimed,
    `2` revoked. Every transition is one `compare_exchange` away from armed, so
    of any number of concurrent `claim/1` and `revoke/1` calls exactly one can
    move the cell, and nothing moves it back.

    `new/0`, `claim/1`, `revoke/1` and `state/1` work on a cell the caller holds
    (pure tests use these). The *launch* permit is one cell per VM in
    `:persistent_term`, created by `arm/0`; `claim/0` and `revoke/0` use it, and
    `claim/0` denies with `:listen_permit_unarmed` when there is none. Only the
    child VM entry calls `arm/0`, once, before any bind. `arm/0` refuses when a
    launch permit already exists, but its check and its write are two steps,
    not one atomic operation, so a second concurrent `arm/0` is not excluded;
    the child calls it from one process only.
    """

    @key {__MODULE__, :launch}
    @armed 0
    @claimed 1
    @revoked 2

    @type t :: :atomics.atomics_ref()
    @type denied :: :listen_permit_consumed | :listen_permit_revoked | :listen_permit_unarmed

    @doc "A new armed cell, not the launch permit."
    @spec new() :: t()
    def new, do: :atomics.new(1, signed: false)

    @doc "Armed to claimed; otherwise `{:error, reason}` and no change."
    @spec claim(t()) :: :ok | {:error, denied()}
    def claim(cell), do: cell |> :atomics.compare_exchange(1, @armed, @claimed) |> moved()

    @doc "Armed to revoked; `:ok` also if already revoked; a claimed cell stays claimed."
    @spec revoke(t()) :: :ok | {:error, :listen_permit_consumed}
    def revoke(cell) do
      case cell |> :atomics.compare_exchange(1, @armed, @revoked) |> moved() do
        {:error, :listen_permit_revoked} -> :ok
        other -> other
      end
    end

    @doc "`:armed`, `:claimed` or `:revoked`."
    @spec state(t()) :: :armed | :claimed | :revoked
    def state(cell), do: name(:atomics.get(cell, 1))

    @doc "Creates this VM's launch permit; `{:error, :already_armed}` if one exists."
    @spec arm() :: :ok | {:error, :already_armed}
    def arm do
      case :persistent_term.get(@key, nil) do
        nil -> :persistent_term.put(@key, new())
        _ -> {:error, :already_armed}
      end
    end

    @doc "Claims the launch permit; see `claim/1`."
    @spec claim() :: :ok | {:error, denied()}
    def claim, do: with_launch(&claim/1)

    @doc "Revokes the launch permit; see `revoke/1`."
    @spec revoke() :: :ok | {:error, :listen_permit_consumed | :listen_permit_unarmed}
    def revoke, do: with_launch(&revoke/1)

    defp with_launch(fun) do
      case :persistent_term.get(@key, nil) do
        nil -> {:error, :listen_permit_unarmed}
        cell -> fun.(cell)
      end
    end

    defp moved(:ok), do: :ok
    defp moved(@claimed), do: {:error, :listen_permit_consumed}
    defp moved(@revoked), do: {:error, :listen_permit_revoked}

    defp name(@armed), do: :armed
    defp name(@claimed), do: :claimed
    defp name(@revoked), do: :revoked
  end
end
