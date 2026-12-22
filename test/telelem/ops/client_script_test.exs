defmodule Telelem.Ops.ClientScriptTest do
  # `scripts/telelem-ops` with a fake `curl` first on PATH that records what it was
  # given and prints a scripted answer. No socket is opened and no real curl runs, so
  # these tests say nothing about curl itself, TLS or a running gateway.
  use ExUnit.Case, async: true

  @moduletag :tmp_dir

  @script Path.expand("../../../scripts/telelem-ops", __DIR__)
  @token "synthetic-ops-client-token_0123456789~+/=="
  @json ~s({"route_id":"chat"})
  @verbs ["plan", "apply", "read"]

  # Directly, and by an explicit bash, where the script has only its own option resets.
  @ways [[], ["/bin/bash"]]

  setup %{tmp_dir: d} do
    File.write!(Path.join(d, "token"), @token <> "\n")
    File.write!(Path.join(d, "ca.pem"), "synthetic, read only by a real curl\n")
    File.mkdir_p!(Path.join(d, "bin"))
    :ok
  end

  # A curl that records its arguments, initial environment and stdin, runs `extra`,
  # prints `reply`, writes `report` (default: a complete response) to stderr and exits
  # with `exit`.
  defp fake_curl(d, reply, exit \\ 0, opts \\ []) do
    size = byte_size(reply)
    File.rm(Path.join(d, "calls"))
    File.write!(Path.join(d, "reply"), reply)
    File.write!(Path.join(d, "report"), Keyword.get(opts, :report, report(200, size, size)))
    path = Path.join(d, "bin/curl")

    File.write!(path, """
    #!/bin/sh
    PATH=/usr/bin:/bin
    cd '#{d}' || exit 99
    echo call >> calls
    cat /proc/$$/environ > environ
    for a in "$@"; do printf '%s\\000' "$a"; done > argv
    cat > stdin
    #{Keyword.get(opts, :extra, "")}
    cat reply
    cat report >&2
    exit #{exit}
    """)

    File.chmod!(path, 0o755)
  end

  # What the script's --write-out makes curl print.
  defp report(status, size, length) do
    "telelem-ops: HTTP status #{status}, #{size} body bytes, content-length #{length}\n"
  end

  defp args(d, verb, json \\ @json) do
    ["--port", "8443", "--cacert", Path.join(d, "ca.pem")] ++
      ["--token-file", Path.join(d, "token"), verb, json]
  end

  # Returns {exit status, stdout, stderr}. The token must be in neither output, ever.
  defp run(d, args, opts \\ []) do
    err = Path.join(d, "stderr")
    path = Keyword.get(opts, :path, Path.join(d, "bin"))
    command = Keyword.get(opts, :via, []) ++ [@script | args]

    {out, status} =
      System.cmd(
        "/bin/sh",
        ["-c", ~s(err=$1; shift; exec "$@" 2>"$err"), "sh", err | command],
        env: [{"PATH", path} | Keyword.get(opts, :env, [])]
      )

    err = File.read!(err)
    refute out =~ @token
    refute err =~ @token
    {status, out, err}
  end

  defp calls(d) do
    case File.read(Path.join(d, "calls")) do
      {:ok, text} -> length(String.split(text, "\n", trim: true))
      {:error, :enoent} -> 0
    end
  end

  defp recorded(d, name), do: File.read!(Path.join(d, name))

  test "one fixed curl call; the token is only on its stdin", %{tmp_dir: d} do
    # Settings that would change the request or expose the token if they got through.
    env = [
      {"token", "exported"},
      {"SHELLOPTS", "allexport:pipefail:verbose:xtrace"},
      {"https_proxy", "http://127.0.0.1:1"},
      {"CURL_HOME", d},
      {"CURL_CA_BUNDLE", "/elsewhere"},
      {"SSLKEYLOGFILE", Path.join(d, "keylog")}
    ]

    # The JSON is passed on as it is, whatever it looks like.
    for verb <- @verbs, via <- @ways, json <- [@json, "@/etc/hostname", "--insecure", ""] do
      fake_curl(d, "answer")
      assert {0, "answer", _err} = run(d, args(d, verb, json), env: env, via: via)
      assert calls(d) == 1

      report = report("%{http_code}", "%{size_download}", "%header{content-length}")

      # The whole argument list: one URL, verification on, this CA only, no retry, no
      # redirect.
      expected = [
        ~w(--disable --silent --show-error --proto =https --http1.1 --noproxy *),
        ~w(--max-time 30 --resolve localhost:8443:127.0.0.1),
        ["--cacert", Path.join(d, "ca.pem"), "--capath", "/dev/null"],
        ["--header", "@-", "--header", "Content-Type: application/json"],
        ["--header", "Expect:", "--data-raw", json, "--no-buffer", "--output", "-"],
        ["--write-out", "%{stderr}" <> String.trim(report) <> "\\n"],
        ["--url", "https://localhost:8443/v1/ops/#{verb}"]
      ]

      argv = d |> recorded("argv") |> String.split(<<0>>) |> Enum.drop(-1)
      assert argv == Enum.concat(expected)
      assert recorded(d, "stdin") == "Authorization: Bearer #{@token}\n"
      assert recorded(d, "environ") == ""
    end
  end

  test "a complete response is forwarded byte for byte, whatever it says", %{tmp_dir: d} do
    every_byte = :binary.list_to_bin(Enum.to_list(0..255))

    for verb <- @verbs,
        body <- ["\n", "a\n\n", "\0\d\0", every_byte, ~s({"ok":false,"error":"denied"})] do
      size = byte_size(body)
      fake_curl(d, body, 0, report: report(403, size, size))
      {status, out, err} = run(d, args(d, verb))
      assert {status, out} == {0, body}
      assert err =~ report(403, size, size)
      assert err =~ "last_plan_digest" == (verb == "apply")
      assert calls(d) == 1
    end
  end

  test "a zero exit from curl without a matching Content-Length is 5", %{tmp_dir: d} do
    # Closed after the status line (Sol's case), after "Content-Length: 0" and after
    # "Content-Length: 4"; a body ended only by the close; too few and too many bytes.
    lengths = [{0, ""}, {0, 0}, {0, 4}, {4, ""}, {4, 5}, {4, 3}]

    # Combined or malformed values, and a curl that does not know %header.
    malformed = ["4, 4", "4,4", "+4", "-4", "04", "4x", "4 4", "0x4", "%header{content-length}"]

    reports =
      Enum.map(lengths, fn {size, length} -> report(200, size, length) end) ++
        Enum.map(malformed, &report(200, 4, &1)) ++
        ["", report("000", 4, 4), report(200, 4, 4) <> "curl: more\n"]

    for verb <- @verbs, report <- reports do
      fake_curl(d, "part", 0, report: report)
      {status, out, err} = run(d, args(d, verb))
      assert {report, status, out} == {report, 5, "part"}
      assert err =~ "do not use what is on stdout"
      assert err =~ "last_plan_digest" == (verb == "apply")
      assert calls(d) == 1
    end
  end

  test "an incomplete or unknown transfer is 5, once, with what arrived", %{tmp_dir: d} do
    # errexit would end the script with curl's own status.
    env = [{"SHELLOPTS", "errexit:pipefail"}]

    # Timeout, partial body, failed write to stdout, empty reply, send and receive
    # errors, killed, and any other curl failure.
    for verb <- @verbs, via <- @ways, exit <- [1, 2, 18, 23, 26, 28, 52, 55, 56, 127, 137] do
      fake_curl(d, "part\0", exit)
      {status, out, err} = run(d, args(d, verb), env: env, via: via)
      assert {exit, status, out} == {exit, 5, "part\0"}
      assert err =~ "do not use what is on stdout"
      assert err =~ "last_plan_digest" == (verb == "apply")
      assert calls(d) == 1
    end
  end

  test "a failed connection, handshake or certificate check is 69", %{tmp_dir: d} do
    for verb <- @verbs, exit <- [6, 7, 35, 60, 77] do
      fake_curl(d, "", exit)
      assert {69, "", err} = run(d, args(d, verb))
      assert err =~ "nothing was sent"
      assert calls(d) == 1
    end
  end

  test "a signal does not end the script before it reports", %{tmp_dir: d} do
    # The script is the grandparent of curl. It is signalled only if that is what is
    # there.
    signal = """
    read -r _ _ _ parent _ < "/proc/$PPID/stat"
    if [ "$(cat "/proc/$parent/comm")" = telelem-ops ]; then
      kill -TERM "$parent" && echo sent > signalled
    fi
    """

    fake_curl(d, "", 143, extra: signal)

    assert {5, "", err} = run(d, args(d, "apply"))
    assert recorded(d, "signalled") == "sent\n"
    assert err =~ "last_plan_digest"
  end

  test "without curl nothing is sent", %{tmp_dir: d} do
    assert {69, "", err} = run(d, args(d, "apply"), path: Path.join(d, "absent"))
    assert err =~ "curl not found; nothing was sent"
  end

  defp put(args, flag, value) do
    List.replace_at(args, Enum.find_index(args, &(&1 == flag)) + 1, value)
  end

  test "bad usage and unreadable inputs never call curl", %{tmp_dir: d} do
    fake_curl(d, "")
    good = args(d, "read")

    for args <- [
          [],
          ["--help"],
          Enum.take(good, 7),
          good ++ ["extra"],
          Enum.drop(good, 2),
          ["--port", "8443" | good],
          ["--token", @token | good],
          ["--insecure" | good],
          args(d, "../receipts"),
          put(good, "--port", "65536"),
          put(good, "--port", "8443:evil")
        ] do
      assert {2, "", err} = run(d, args)
      assert err =~ "never whether the operation succeeded"
    end

    for flag <- ["--cacert", "--token-file"] do
      assert {2, "", err} = run(d, put(good, flag, Path.join(d, "absent")))
      assert err == "telelem-ops: #{flag} is not a readable file\n"
    end

    assert calls(d) == 0
  end

  test "a token file must hold exactly one bearer token", %{tmp_dir: d} do
    fake_curl(d, "")

    for text <- [
          "",
          "Bearer #{@token}\n",
          "#{@token}\r\n",
          "#{@token}\nX-Injected: 1\n",
          String.duplicate("a", 1018)
        ] do
      File.write!(Path.join(d, "token"), text)
      assert {2, "", err} = run(d, args(d, "read"))
      assert err == "telelem-ops: --token-file does not hold exactly one bearer token\n"
    end

    assert calls(d) == 0
  end
end
