defmodule Telelem.Test.Wire.Peer do
  @moduledoc false
  # A TLS server on loopback that sends exactly the bytes it is told to. Its
  # `script` maps `{connection, request}` (both from 1) to a list of steps:
  #
  #   * bytes, sent as one TLS record;
  #   * `:close`: close_notify and FIN;
  #   * `:cut`: FIN without close_notify;
  #   * `:reset`: a TCP reset. It can overtake what was sent before it;
  #   * `:freeze`: it stops reading, so it never answers a close, but still sends;
  #   * `:hold`: wait until `tell/3` sends more steps.
  #
  # The test process gets `{:conn, n, pid}`, `{:request, n, k, body}`,
  # `{:holding, n}`, `{:handshake_failed, n}`, and `{:closed, n}` once the
  # connection has ended; each passed through `wrap` first, to tell two peers apart.

  def start(pki, script, wrap \\ & &1) do
    test = {self(), wrap}

    opts = [
      ip: {127, 0, 0, 1},
      mode: :binary,
      active: false,
      reuseaddr: true,
      log_level: :none,
      cert: pki.server[:cert],
      key: pki.server[:key],
      cacerts: pki.server[:cacerts]
    ]

    {:ok, l} = :ssl.listen(0, opts)
    {:ok, {_, port}} = :ssl.sockname(l)
    pid = spawn(fn -> accept(l, test, script, 1) end)
    peer = %{port: port, listen: l, pid: pid}
    ExUnit.Callbacks.on_exit(fn -> stop(peer) end)
    peer
  end

  # New connects are refused; open connections stay.
  def stop(%{pid: pid, listen: l}) do
    :ssl.close(l)
    Process.exit(pid, :kill)
  end

  # Runs steps on connection `n`; returns once they are done (`:close`: begun).
  def tell(conns, n, steps) do
    ref = make_ref()
    send(Map.fetch!(conns, n), {:steps, self(), ref, steps})

    receive do
      {:told, ^ref} -> :ok
    after
      5_000 -> raise "the peer did not run #{inspect(steps)}"
    end
  end

  defp accept(l, test, script, n) do
    with {:ok, t} <- :ssl.transport_accept(l) do
      pid = spawn(fn -> handshake(t, test, script, n) end)
      :ok = :ssl.controlling_process(t, pid)
      send(pid, :go)
      accept(l, test, script, n + 1)
    end
  end

  defp handshake(t, test, script, n) do
    receive do: (:go -> :ok)

    case :ssl.handshake(t, 5_000) do
      {:ok, s} ->
        report(test, {:conn, n, self()})
        :ok = :ssl.setopts(s, active: true)
        serve(%{s: s, n: n, k: 1, buf: "", missing: 0, test: test, script: script})

      _ ->
        report(test, {:handshake_failed, n})
    end
  end

  defp serve(%{s: s} = c) do
    receive do
      {:ssl, ^s, data} -> received(c, data)
      {:ssl_closed, ^s} -> report(c.test, {:closed, c.n})
      {:ssl_error, ^s, _} -> report(c.test, {:closed, c.n})
      {:steps, from, ref, steps} -> steps(c, steps, {from, ref})
    end
  end

  # `missing` is what a body still lacks once its head is there. Until then its parts are only
  # collected: to join and split the buffer at every record copies it each time, which took
  # 4 s for 16 MiB.
  defp received(%{missing: 0} = c, data), do: requests(%{c | buf: c.buf <> data})

  defp received(c, data) when byte_size(data) < c.missing,
    do: serve(%{c | buf: [c.buf | data], missing: c.missing - byte_size(data)})

  defp received(c, data),
    do: requests(%{c | buf: IO.iodata_to_binary([c.buf | data]), missing: 0})

  defp requests(c) do
    with [head, rest] <- String.split(c.buf, "\r\n\r\n", parts: 2) do
      [_, len] = Regex.run(~r/content-length: (\d+)/i, head)
      len = String.to_integer(len)

      if byte_size(rest) >= len do
        {body, rest} = :erlang.split_binary(rest, len)
        report(c.test, {:request, c.n, c.k, body})
        steps(%{c | buf: rest, k: c.k + 1}, c.script.({c.n, c.k}), nil)
      else
        serve(%{c | missing: len - byte_size(rest)})
      end
    else
      _ -> serve(c)
    end
  end

  defp steps(c, [:hold | _], told) do
    told(told)
    report(c.test, {:holding, c.n})
    serve(c)
  end

  defp steps(c, [:close | _], told) do
    # First: `ssl` waits for the other side to close too.
    told(told)
    :ssl.close(c.s)
    report(c.test, {:closed, c.n})
  end

  # The socket's first two fields are its TCP port and its TLS process.
  defp steps(c, [:reset | _], told) do
    port = elem(c.s, 1)
    :ok = :inet.setopts(port, linger: {true, 0})
    :ok = :gen_tcp.close(port)
    told(told)
    report(c.test, {:closed, c.n})
  end

  defp steps(c, [:cut | rest], told) do
    :ok = c.s |> elem(1) |> :gen_tcp.shutdown(:write)
    steps(c, rest, told)
  end

  defp steps(c, [:freeze | rest], told) do
    true = c.s |> elem(2) |> :erlang.suspend_process()
    # An active port would answer the FIN by itself.
    :ok = c.s |> elem(1) |> :inet.setopts(active: false)
    steps(c, rest, told)
  end

  defp steps(c, [bytes | rest], told) do
    _ = :ssl.send(c.s, bytes)
    steps(c, rest, told)
  end

  defp steps(c, [], told) do
    told(told)
    if c.buf == "" or c.missing > 0, do: serve(c), else: requests(c)
  end

  defp report({pid, wrap}, message), do: send(pid, wrap.(message))

  defp told(nil), do: :ok
  defp told({from, ref}), do: send(from, {:told, ref})
end
