defmodule Telelem.Test.Serve.RawClient do
  @moduledoc """
  Test-only HTTP/1.1 client over a raw TLS socket, for tests about what a connection
  carries. It reads exactly one response by its own framing and returns the bytes that came
  after it, so a test sees both a second response and a connection that stays open.

  Every wait ends at a fixed limit; a timeout is never taken for a close.
  """
  import ExUnit.Assertions

  @io_ms 10_000

  @doc "One verified TLS 1.3 connection to `localhost`."
  def connect!(port, cacerts, timeout \\ @io_ms) do
    opts = [
      :binary,
      active: false,
      cacerts: cacerts,
      verify: :verify_peer,
      server_name_indication: ~c"localhost",
      versions: [:"tlsv1.3"],
      log_level: :none
    ]

    {:ok, sock} = :ssl.connect({127, 0, 0, 1}, port, opts, timeout)
    sock
  end

  @doc "The bytes of one request. `headers` are `{name, value}`, sent as given."
  def request(method, path, headers, body \\ "") do
    lines = for {name, value} <- headers, do: [name, ": ", value, "\r\n"]

    IO.iodata_to_binary([
      method,
      " ",
      path,
      " HTTP/1.1\r\nhost: localhost\r\n",
      lines,
      "\r\n",
      body
    ])
  end

  @doc "A `POST` with the body's own length and one `authorization` value."
  def post(path, auth, body, extra \\ []) do
    length = {"content-length", Integer.to_string(byte_size(body))}
    request("POST", path, [{"authorization", auth}, length | extra], body)
  end

  def send!(sock, bytes), do: :ok = :ssl.send(sock, bytes)

  @doc """
  The next response, `%{status:, headers:, body:, rest:}`, once it is complete. `rest` is
  what the socket gave beyond it; pass it to the next call.
  """
  def response!(sock, acc \\ "") do
    case parse(acc) do
      {:ok, response} ->
        response

      :more ->
        assert {:ok, data} = :ssl.recv(sock, 0, @io_ms)
        response!(sock, acc <> data)
    end
  end

  @doc "Everything up to the peer's close, whether or not it is a complete response."
  def until_closed!(sock, acc \\ "") do
    case :ssl.recv(sock, 0, @io_ms) do
      {:ok, data} ->
        until_closed!(sock, acc <> data)

      {:error, reason} ->
        assert reason != :timeout, "the peer did not close"
        acc
    end
  end

  @doc "The values of one header."
  def values(%{headers: headers}, name), do: for({^name, v} <- headers, do: v)

  @doc "The one response in `bytes`, or `:more`."
  def parse(bytes) do
    with [head, rest] <- :binary.split(bytes, "\r\n\r\n") do
      # Bandit answers a head that it cannot read as HTTP/1.0.
      [<<"HTTP/1.", v, " ", status::binary-size(3), _::binary>> | lines] =
        String.split(head, "\r\n")

      true = v in ~c"01"
      headers = for line <- lines, [k, v] = String.split(line, ": ", parts: 2), do: {k, v}

      body =
        case {values(%{headers: headers}, "content-length"),
              values(%{headers: headers}, "transfer-encoding")} do
          {[n], []} -> sized(rest, String.to_integer(n))
          {[], ["chunked"]} -> chunked(rest, "")
        end

      with {body, rest} <- body do
        {:ok, %{status: String.to_integer(status), headers: headers, body: body, rest: rest}}
      end
    else
      [_incomplete_head] -> :more
    end
  end

  defp sized(bytes, n) do
    case bytes do
      <<body::binary-size(^n), rest::binary>> -> {body, rest}
      _ -> :more
    end
  end

  defp chunked(bytes, acc) do
    with [size, rest] <- :binary.split(bytes, "\r\n"),
         n = String.to_integer(size, 16),
         <<chunk::binary-size(^n), "\r\n", rest::binary>> <- rest do
      if n == 0, do: {acc, rest}, else: chunked(rest, acc <> chunk)
    else
      _ -> :more
    end
  end
end
