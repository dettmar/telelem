defmodule Telelem.Test.Wire.H2Peer do
  @moduledoc false
  # The HTTP/2 twin of `Telelem.Test.Wire.Peer`: a TLS server on loopback for one
  # connection. It reads and writes frames by hand, so that nothing of Mint checks
  # itself. `answer` maps the stream number of a complete request to the bytes to send.
  #
  # The test process gets `{:request, stream}`, `{:goaway, code}` and, once the
  # connection has ended, `:closed`.

  def start(pki, answer) do
    test = self()

    opts = [
      ip: {127, 0, 0, 1},
      mode: :binary,
      active: false,
      log_level: :none,
      alpn_preferred_protocols: ["h2"],
      cert: pki.server[:cert],
      key: pki.server[:key],
      cacerts: pki.server[:cacerts]
    ]

    {:ok, l} = :ssl.listen(0, opts)
    {:ok, {_, port}} = :ssl.sockname(l)

    pid =
      spawn(fn ->
        {:ok, t} = :ssl.transport_accept(l)
        {:ok, s} = :ssl.handshake(t, 5_000)
        :ok = :ssl.send(s, frame(4, 0, 0, ""))
        :ok = :ssl.setopts(s, active: true)
        serve(%{s: s, buf: "", preface: false, test: test, answer: answer})
      end)

    ExUnit.Callbacks.on_exit(fn ->
      Process.exit(pid, :kill)
      :ssl.close(l)
    end)

    %{port: port, pid: pid}
  end

  # Sends bytes; returns once TLS has them.
  def tell(%{pid: pid}, bytes) do
    ref = make_ref()
    send(pid, {:send, self(), ref, bytes})

    receive do
      {^ref, result} -> result
    after
      5_000 -> raise "the peer did not send #{inspect(bytes)}"
    end
  end

  # ── frames (RFC 9113 §4.1) ──────────────────────────────────────────────

  def frame(type, flags, stream, payload),
    do: <<byte_size(payload)::24, type, flags, 0::1, stream::31, payload::binary>>

  # 0x88 is `:status: 200` of the static table; 0x0F 0x10 is `content-type`, not indexed.
  @head <<0x88, 0x0F, 0x10, 17, "text/event-stream">>
  # Flags: 4 is END_HEADERS, 1 is END_STREAM.
  def head(n, more \\ "", flags \\ 4), do: frame(1, flags, n, @head <> more)
  def data(n, body, flags \\ 1), do: frame(0, flags, n, body)
  def answer(n, body), do: head(n) <> data(n, body)
  def reset(n), do: frame(3, 0, n, <<8::32>>)

  # ── the connection ──────────────────────────────────────────────────────

  defp serve(%{s: s} = c) do
    receive do
      {:ssl, ^s, d} ->
        serve(read(%{c | buf: c.buf <> d}))

      {:ssl_closed, ^s} ->
        send(c.test, :closed)

      {:ssl_error, ^s, _} ->
        send(c.test, :closed)

      {:send, from, ref, bytes} ->
        send(from, {ref, :ssl.send(s, bytes)})
        serve(c)
    end
  end

  defp read(%{preface: false, buf: <<"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n", rest::binary>>} = c),
    do: read(%{c | preface: true, buf: rest})

  defp read(
         %{
           preface: true,
           buf: <<len::24, type, flags, _::1, n::31, payload::binary-size(len), rest::binary>>
         } = c
       ) do
    got(c, type, flags, n, payload)
    read(%{c | buf: rest})
  end

  defp read(c), do: c

  # SETTINGS, answered with the acknowledgement.
  defp got(c, 4, 0, 0, _), do: :ssl.send(c.s, frame(4, 1, 0, ""))
  defp got(c, 7, _, 0, <<_::32, code::32, _::binary>>), do: send(c.test, {:goaway, code})

  # END_STREAM on DATA or HEADERS: the request is complete.
  defp got(c, type, flags, n, _) when type in [0, 1] and rem(flags, 2) == 1 do
    send(c.test, {:request, n})
    :ssl.send(c.s, c.answer.(n))
  end

  defp got(_, _, _, _, _), do: :ok
end
