defmodule Telelem.Wire.SSE do
  @moduledoc """
  Incremental, size-checked Server-Sent Events splitter and classifier for the
  narrow M1 chat-completions grammar (TEL-005).

  It cuts the byte stream at event boundaries (a blank line: `\\n\\n`,
  `\\r\\n\\r\\n` or `\\r\\r`) and classifies each complete event. It never
  rewrites event bytes: the gateway forwards exactly what the upstream sent.

  Bytes after the last boundary stay in `rest`. They are a **partial frame**:
  if the stream ends or breaks they are discarded and counted, never forwarded
  and never completed.

  `feed/3` returns `{:overflow, size}` when an event, or the partial frame,
  is larger than `max_event`. The check runs on the concatenated buffer
  *after* a delivery has been appended. It is an abort threshold, not a cap on
  memory already held.

  ## Grammar (M1 only, deliberately narrow)

  Lines are parsed the way the pinned OpenAI SDK's SSE decoder does: a line
  starting with `:` is a comment, otherwise `field:value` with one leading
  space dropped from the value, and `data` values joined with `\\n`. The SDK
  stops iterating (a clean end) on **any** event whose data *starts with*
  `[DONE]`, and raises `APIError` on a JSON object whose `"error"` is truthy.
  So:

    * `:comment`: only comment lines (heartbeats).
    * `:done`: data is exactly `[DONE]`. This is the only success sentinel.
    * `:bad_sentinel`: data starts with `[DONE]` but is not exactly that. The
      SDK would treat it as a success marker, so it must never be forwarded.
    * `:error_event`: a JSON object with a truthy top-level `"error"`.
    * `:semantic`: a `chat.completion.chunk`-shaped object carrying content,
      reasoning, tool calls (or the older `function_call`), refusal, a finish
      reason or usage. Reasoning is a non-empty string or list in a delta's
      `reasoning`, `reasoning_content` or `reasoning_details`: providers send
      it under these names, and it is output like text.
    * `:preamble`: a JSON object with none of those (e.g. the role-only chunk).
    * `:unsupported`: anything else: non-data fields (`event:`, `id:`,
      `retry:`), data that is not a JSON object, a choice whose `delta` is
      neither an object nor null, a mix of comment and data lines, or a blank
      line between two lines. The splitter does not cut at a
      blank line made of mixed endings (`\\n\\r\\n`, `\\n\\r`, `\\r\\n\\r`), but a client
      ends an event there: read as one, two broken events could be a valid
      `stop`. This is outside the M1 grammar and is treated as a protocol
      violation, not forwarded.
  """

  @type kind ::
          :comment | :done | :bad_sentinel | :error_event | :semantic | :preamble | :unsupported
  @typedoc "Kind, bytes as received, and the non-empty `finish_reason` values it carries."
  @type event :: {kind(), binary(), [term()]}

  @doc """
  Appends `data` to `rest` and splits off complete events. Each is decoded once.

  Returns `{:ok, [event], rest}` or `{:overflow, bytes}`.
  """
  @spec feed(binary(), binary(), pos_integer()) ::
          {:ok, [event()], binary()} | {:overflow, non_neg_integer()}
  def feed(rest, data, max_event) do
    split(rest <> data, [], max_event)
  end

  defp split(buf, acc, max_event) do
    case boundary(buf) do
      nil ->
        if byte_size(buf) > max_event,
          do: {:overflow, byte_size(buf)},
          else: {:ok, Enum.reverse(acc), buf}

      pos when pos > max_event ->
        {:overflow, pos}

      pos ->
        <<ev::binary-size(^pos), more::binary>> = buf
        {kind, finish} = verdict(ev)
        split(more, [{kind, ev, finish} | acc], max_event)
    end
  end

  # Position just after the first event terminator, or nil.
  defp boundary(""), do: nil

  defp boundary(buf) do
    case :binary.match(buf, pattern(:event_end)) do
      {start, len} -> start + len
      :nomatch -> nil
    end
  end

  # Given the strings, `:binary.match/2` builds the search pattern again on every call,
  # which takes longer than the search. A built one cannot be a module attribute, so it
  # is built on first use and kept for the life of the VM. Two processes may both build
  # it then; either result will do.
  defp pattern(name) do
    key = {__MODULE__, name}

    with nil <- :persistent_term.get(key, nil) do
      built = name |> strings() |> :binary.compile_pattern()
      :persistent_term.put(key, built)
      built
    end
  end

  defp strings(:event_end), do: ["\n\n", "\r\n\r\n", "\r\r"]
  defp strings(:line_end), do: ["\n", "\r"]

  @doc """
  Whether `rest` holds nothing but blank lines and whole comment lines. Anything else
  at the end of a body, an unended line included, is an event cut short, or one that a
  client reads and this splitter did not cut (a blank line of mixed endings).
  """
  @spec nothing_left?(binary()) :: boolean()
  def nothing_left?(rest) do
    {unended, lines} = rest |> String.split(["\r\n", "\n", "\r"]) |> List.pop_at(-1)
    unended == "" and Enum.all?(lines, &(&1 == "" or String.starts_with?(&1, ":")))
  end

  @doc "Classifies one complete event (see the moduledoc grammar)."
  @spec classify(binary()) :: kind()
  def classify(ev), do: ev |> verdict() |> elem(0)

  # The usual event, one `data: ` line and one empty line with LF, needs no line
  # splitting. `general/1` gives the same answer for it.
  defp verdict("data: " <> tail = ev) do
    size = byte_size(tail) - 2

    case :binary.match(tail, pattern(:line_end)) do
      {^size, 1} when binary_part(tail, size, 2) == "\n\n" ->
        classify_data(binary_part(tail, 0, size))

      _ ->
        general(ev)
    end
  end

  defp verdict(ev), do: general(ev)

  defp general(ev) do
    # Runs of lines without a blank one between them.
    runs = ev |> String.split(["\r\n", "\n", "\r"]) |> Enum.chunk_by(&(&1 == ""))

    case Enum.reject(runs, &(hd(&1) == "")) do
      [lines] -> classify_lines(lines)
      _ -> {:unsupported, []}
    end
  end

  defp classify_lines(lines) do
    {comments, fields} = Enum.split_with(lines, &String.starts_with?(&1, ":"))
    parsed = Enum.map(fields, &field/1)

    cond do
      fields == [] -> {:comment, []}
      comments != [] -> {:unsupported, []}
      Enum.any?(parsed, fn {name, _} -> name != "data" end) -> {:unsupported, []}
      true -> classify_data(Enum.map_join(parsed, "\n", &elem(&1, 1)))
    end
  end

  defp field(line) do
    case String.split(line, ":", parts: 2) do
      [name, " " <> value] -> {name, value}
      [name, value] -> {name, value}
      [name] -> {name, ""}
    end
  end

  defp classify_data("[DONE]"), do: {:done, []}
  defp classify_data("[DONE]" <> _), do: {:bad_sentinel, []}

  defp classify_data(payload) do
    case JSON.decode(payload) do
      {:ok, %{} = obj} ->
        cond do
          truthy?(obj["error"]) -> {:error_event, []}
          bad_delta?(obj) -> {:unsupported, []}
          semantic?(obj) -> {:semantic, finish_reasons(obj)}
          true -> {:preamble, []}
        end

      _ ->
        {:unsupported, []}
    end
  end

  # Used to check the terminal grammar.
  defp finish_reasons(%{"choices" => choices}) when is_list(choices),
    do: for(%{} = ch <- choices, present?(ch["finish_reason"]), do: ch["finish_reason"])

  defp finish_reasons(_), do: []

  # `semantic?/1` reads fields of every delta: on anything else it would raise, and the
  # stack trace in the log could show the value.
  defp bad_delta?(obj) do
    Enum.any?(List.wrap(obj["choices"]), fn
      %{"delta" => d} -> d != nil and not is_map(d)
      _ -> false
    end)
  end

  defp semantic?(obj) do
    usage? = is_map(obj["usage"])

    choices? =
      Enum.any?(List.wrap(obj["choices"]), fn
        %{} = ch ->
          d = ch["delta"] || %{}

          present?(d["content"]) or reasoning?(d) or present?(d["tool_calls"]) or
            present?(d["function_call"]) or present?(d["refusal"]) or
            present?(ch["finish_reason"])

        _ ->
          false
      end)

    usage? or choices?
  end

  defp reasoning?(d) do
    Enum.any?(["reasoning", "reasoning_content", "reasoning_details"], fn name ->
      v = d[name]
      (is_binary(v) or is_list(v)) and present?(v)
    end)
  end

  # Python truthiness, as the SDK's `data.get("error")` test.
  defp truthy?(v), do: v not in [nil, false, 0, +0.0, "", [], %{}]

  defp present?(nil), do: false
  defp present?(""), do: false
  defp present?([]), do: false
  defp present?(_), do: true
end
