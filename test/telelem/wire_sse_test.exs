defmodule Telelem.WireSSETest do
  # TEL-005 unit tests: SSE framing and declared limits. No sockets.
  use ExUnit.Case, async: true

  alias Telelem.Wire.{Limits, SSE}

  defp ev(obj), do: "data: " <> JSON.encode!(obj) <> "\n\n"

  defp delta(d, fin \\ nil),
    do: %{"choices" => [%{"index" => 0, "delta" => d, "finish_reason" => fin}]}

  test "splits only at event boundaries and keeps the partial frame as rest" do
    a = ev(delta(%{"content" => "hi"}))
    b = ev(delta(%{"content" => "there"}))
    stream = a <> b <> "data: {\"choices\":[{\"del"

    # Feed byte by byte: the same events come out, the tail stays partial.
    {events, rest} =
      stream
      |> :binary.bin_to_list()
      |> Enum.reduce({[], ""}, fn byte, {acc, rest} ->
        {:ok, evs, rest} = SSE.feed(rest, <<byte>>, 4096)
        {acc ++ evs, rest}
      end)

    assert Enum.map(events, &elem(&1, 1)) == [a, b]
    assert rest == "data: {\"choices\":[{\"del"
  end

  test "accepts LF, CRLF and CR terminators byte for byte" do
    for sep <- ["\n\n", "\r\n\r\n", "\r\r"] do
      e = "data: [DONE]" <> sep
      assert {:ok, [{:done, ^e, []}], ""} = SSE.feed("", e, 100)
    end
  end

  test "classifies heartbeat, preamble, semantic, done and error events" do
    assert SSE.classify(": keep-alive\n\n") == :comment
    assert SSE.classify(ev(delta(%{"role" => "assistant", "content" => ""}))) == :preamble
    assert SSE.classify(ev(delta(%{"role" => "assistant", "content" => nil}))) == :preamble
    assert SSE.classify(ev(delta(%{"content" => "x"}))) == :semantic

    tool = %{"tool_calls" => [%{"index" => 0, "function" => %{"arguments" => "{\"ci"}}]}
    assert SSE.classify(ev(delta(tool))) == :semantic
    assert SSE.classify(ev(delta(%{"function_call" => %{"arguments" => "{"}}))) == :semantic
    assert SSE.classify(ev(delta(%{}, "stop"))) == :semantic
    assert SSE.classify(ev(%{"choices" => [], "usage" => %{"total_tokens" => 1}})) == :semantic
    assert SSE.classify(ev(%{"error" => %{"message" => "boom"}})) == :error_event
    assert SSE.classify("data: [DONE]\n\n") == :done
    assert SSE.classify("data: not json\n\n") == :unsupported
  end

  test "reasoning counts as output only as a non-empty string or list" do
    for field <- ~w(reasoning reasoning_content reasoning_details) do
      assert SSE.classify(ev(delta(%{field => "hm"}))) == :semantic
      assert SSE.classify(ev(delta(%{field => [%{"text" => "hm"}]}))) == :semantic

      for v <- [nil, "", [], %{}, false, true, 0] do
        assert SSE.classify(ev(delta(%{"role" => "assistant", field => v}))) == :preamble
      end
    end

    assert SSE.classify(ev(delta(%{"unknown" => "hm"}))) == :preamble
  end

  test "a delta that is neither an object nor null is unsupported, and events before it are kept" do
    ok = ev(delta(%{"content" => "a"}))

    for d <- [1, 0, 1.5, true, false, "x", "", [], [1], [%{"content" => "x"}]] do
      for obj <- [
            delta(d),
            delta(d, "stop"),
            Map.put(delta(d), "usage", %{}),
            %{"choices" => [%{"delta" => %{"content" => "x"}}, %{"delta" => d}]},
            %{"choices" => %{"delta" => d}}
          ] do
        bad = ev(obj)

        assert SSE.feed("", ok <> bad, 4096) ==
                 {:ok, [{:semantic, ok, []}, {:unsupported, bad, []}], ""}
      end

      # The SDK raises on the error, whatever is next to it.
      assert SSE.classify(ev(Map.put(delta(d), "error", "x"))) == :error_event
    end

    for obj <- [delta(nil), delta(%{}), %{"choices" => [%{}]}, %{"choices" => nil}] do
      assert SSE.classify(ev(obj)) == :preamble
    end
  end

  test "a comment line next to data is refused, also around a mixed blank line" do
    chunk = ev(delta(%{"content" => "a"}, "stop"))
    assert SSE.classify(": c\n" <> chunk) == :unsupported
    assert SSE.classify("data: {}\n: c\n\n") == :unsupported

    # `\n\r\n` is a blank line to a client but no boundary here. Were the comment
    # skipped, two events of broken JSON would read as one valid `stop`.
    [head, tail] = String.split(chunk, ~s("finish_reason"), parts: 2)
    split = head <> "\n\r\n: c\ndata: " <> ~s("finish_reason") <> tail
    assert {:ok, [{:unsupported, ^split, []}], ""} = SSE.feed("", split, 4096)
  end

  test "an event with a blank line inside is refused; blank lines before it are not" do
    for blank <- ["\n\r\n", "\n\r", "\r\n\r"] do
      assert SSE.classify("data: {" <> blank <> "data: }\n\n") == :unsupported
      assert SSE.classify(": c" <> blank <> ": d\n\n") == :unsupported
    end

    for eol <- ["\n", "\r\n", "\r"] do
      assert SSE.classify("data: {" <> eol <> "data: }" <> eol <> eol) == :preamble
      assert SSE.classify(eol <> "data: {}" <> eol <> eol) == :preamble
      assert SSE.classify(eol <> eol) == :unsupported
    end
  end

  test "the success sentinel must be exact; SDK-terminal look-alikes are flagged, not accepted" do
    # The pinned SDK stops cleanly on any data that *starts with* [DONE].
    assert SSE.classify("data: [DONE]\n\n") == :done
    assert SSE.classify("data:[DONE]\n\n") == :done
    assert SSE.classify("data: [DONE]\r\n\r\n") == :done
    assert SSE.classify("data: [DONE]x\n\n") == :bad_sentinel
    assert SSE.classify("data: [DONE] \n\n") == :bad_sentinel
    assert SSE.classify("data: [DONE]\ndata: more\n\n") == :bad_sentinel
    assert SSE.classify("data:  [DONE]\n\n") == :unsupported
    assert SSE.classify("event: done\ndata: [DONE]\n\n") == :unsupported
    assert SSE.classify(": hb\ndata: [DONE]\n\n") == :unsupported
  end

  test "error events follow the SDK's truthiness test; finish reasons are extracted" do
    assert SSE.classify(ev(%{"error" => %{"message" => "x"}})) == :error_event
    assert SSE.classify(ev(%{"error" => "x"})) == :error_event
    assert SSE.classify(ev(Map.put(delta(%{"content" => "a"}), "error", nil))) == :semantic
    assert SSE.classify(ev(Map.put(delta(%{"content" => "a"}), "error", %{}))) == :semantic
  end

  test "a semantic event carries its non-empty finish reasons, whatever their type" do
    two = %{"choices" => [%{"finish_reason" => "stop"}, 1, %{"finish_reason" => 7}]}

    for {obj, reasons} <- [
          {delta(%{}, "stop"), ["stop"]},
          {delta(%{"content" => "a"}), []},
          {delta(%{"content" => "a"}, ""), []},
          {two, ["stop", 7]}
        ] do
      e = ev(obj)
      assert SSE.feed("", e, 4096) == {:ok, [{:semantic, e, reasons}], ""}
    end
  end

  test "the short path for one `data: ` line answers as the general one" do
    # A blank line in front changes nothing for a client, and rules the short path out.
    payloads =
      ["", " ", "{", "[DONE]", "[DONE]x", " [DONE]", ":", ": c", "data: {}", "1", "[]", "\xFF"] ++
        for obj <- [
              delta(%{"content" => "a\r\nb"}),
              delta(%{}, "stop"),
              delta(1),
              %{"error" => 1},
              %{}
            ],
            do: JSON.encode!(obj)

    for payload <- payloads do
      short = "data: " <> payload <> "\n\n"
      long = "\n" <> short
      assert {:ok, [{kind, ^short, finish}], ""} = SSE.feed("", short, 4096)
      assert SSE.feed("", long, 4096) == {:ok, [{kind, long, finish}], ""}
    end
  end

  test "cuts at every blank line of one kind, whatever the bytes around it" do
    # Many streams of the bytes that matter, against a search with the plain strings.
    :rand.seed(:exsss, {1, 2, 3})
    parts = ["\n", "\r", "\r\n", "\n\n", "data: ", "{}", ":", "x"]

    for _ <- 1..2_000 do
      stream = Enum.map_join(1..Enum.random(1..12), fn _ -> Enum.random(parts) end)
      {want, left} = cut(stream, [])
      assert {:ok, events, ^left} = SSE.feed("", stream, 4096)
      assert Enum.map(events, &elem(&1, 1)) == want
    end
  end

  defp cut(buf, acc) do
    case :binary.match(buf, ["\n\n", "\r\n\r\n", "\r\r"]) do
      {at, len} ->
        {ev, rest} = :erlang.split_binary(buf, at + len)
        cut(rest, [ev | acc])

      :nomatch ->
        {Enum.reverse(acc), buf}
    end
  end

  test "the first events of many processes at once are read alike" do
    # The search patterns are built on first use, possibly by several processes at once.
    stream = ev(delta(%{"content" => "a"})) <> ev(delta(%{}, "stop")) <> "data: [DONE]\n\n"
    want = SSE.feed("", stream, 4096)
    assert {:ok, [{:semantic, _, []}, {:semantic, _, ["stop"]}, {:done, _, []}], ""} = want

    keys = for name <- [:event_end, :line_end], do: {SSE, name}
    for k <- keys, do: assert(:persistent_term.erase(k))
    tasks = for _ <- 1..50, do: Task.async(fn -> SSE.feed("", stream, 4096) end)
    for r <- Task.await_many(tasks), do: assert(r == want)
    for k <- keys, do: assert(:persistent_term.get(k, nil))
  end

  test "an event or partial frame over max_event overflows instead of growing" do
    big = "data: " <> String.duplicate("x", 200)
    assert {:overflow, n} = SSE.feed("", big, 100)
    assert n > 100
    assert {:overflow, _} = SSE.feed("", big <> "\n\n", 100)
    assert {:ok, [_], ""} = SSE.feed("", big <> "\n\n", 1000)
  end

  test "limits reject an inconsistent budget" do
    assert %Limits{overflow: :abort} = Limits.new()

    assert_raise ArgumentError, ~r/window/, fn ->
      Limits.new(max_event: 100_000, window: 1_000)
    end

    assert_raise ArgumentError, ~r/high_water/, fn ->
      Limits.new(max_event: 1_000, window: 2_000, high_water: 1_000)
    end

    assert_raise ArgumentError, ~r/hard_cap/, fn -> Limits.new(hard_cap: 1) end
    assert_raise ArgumentError, ~r/cleanup/, fn -> Limits.new(cleanup_timeout_ms: 5_000) end
  end
end
