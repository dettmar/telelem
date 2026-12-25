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
      assert {:ok, [{:done, ^e}], ""} = SSE.feed("", e, 100)
    end
  end

  test "classifies heartbeat, preamble, semantic, done and error events" do
    assert SSE.classify(": keep-alive\n\n") == :comment
    assert SSE.classify("\n: after an extra blank line\n\n") == :comment
    assert SSE.classify("\n\n") == :unsupported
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

  test "comment lines are ignored next to data; other fields are not accepted" do
    chunk = ev(delta(%{"content" => "a"}, "stop"))
    assert SSE.classify(": c\n" <> chunk) == :semantic
    assert SSE.finish_reasons(": c\n" <> chunk) == ["stop"]
    assert SSE.classify("data: {\r\n: c\r\ndata: }\r\n\r\n") == :preamble
    assert SSE.classify(": c\ndata: {\"error\":\"x\"}\n\n") == :error_event
    assert SSE.classify(": c\ndata: not json\n\n") == :unsupported

    for line <- ["event: message", "id: 1", "retry: 1"] do
      assert SSE.classify(line <> "\n" <> chunk) == :unsupported
      assert SSE.classify(": c\n" <> line <> "\n" <> chunk) == :unsupported
      assert SSE.classify(line <> "\n\n") == :unsupported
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
    assert SSE.classify(": hb\ndata: [DONE]\n\n") == :done
    assert SSE.classify(": hb\ndata: [DONE]x\n\n") == :bad_sentinel
  end

  test "error events follow the SDK's truthiness test; finish reasons are extracted" do
    assert SSE.classify(ev(%{"error" => %{"message" => "x"}})) == :error_event
    assert SSE.classify(ev(%{"error" => "x"})) == :error_event
    assert SSE.classify(ev(Map.put(delta(%{"content" => "a"}), "error", nil))) == :semantic
    assert SSE.classify(ev(Map.put(delta(%{"content" => "a"}), "error", %{}))) == :semantic
    assert SSE.finish_reasons(ev(delta(%{}, "stop"))) == ["stop"]
    assert SSE.finish_reasons(ev(delta(%{"content" => "a"}))) == []
    assert SSE.finish_reasons("data: [DONE]\n\n") == []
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
