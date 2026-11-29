defmodule Telelem.Serve.LoggerContainmentTest do
  # Pure decision only. contain/0 changes the global :logger state, so its real
  # operations are exercised on the compiled listener-free runtime path
  # (scripts/runtime/verify), not in this shared test VM.
  use ExUnit.Case, async: true

  alias Telelem.Serve.LoggerContainment, as: C

  @keys [:ssl, :primary_level, :handlers, :ssl_handler_config, :module_levels, :diagnostics]

  test "only the exact expected snapshot passes" do
    assert C.check_pre(C.expected()) == :ok
    assert Map.keys(C.expected()) |> Enum.sort() == Enum.sort(@keys)
  end

  test "each differing key refuses with its own code, in codes/0 order" do
    codes = %{
      ssl: :ssl_not_pinned,
      primary_level: :primary_level_not_none,
      handlers: :handlers_unexpected,
      ssl_handler_config: :ssl_handler_config_unexpected,
      module_levels: :module_levels_unexpected,
      diagnostics: :diagnostics_before_unexpected
    }

    for k <- @keys do
      assert C.check_pre(Map.put(C.expected(), k, :other)) == {:refuse, [codes[k]]}
    end

    all = Map.new(@keys, &{&1, :other})
    want = Enum.filter(C.codes(), &(&1 in Map.values(codes)))
    assert C.check_pre(all) == {:refuse, want}
    assert want == Enum.map(@keys, &codes[&1])
  end

  test "any other shape or value is snapshot_invalid" do
    e = C.expected()

    for bad <- [
          nil,
          [],
          %{},
          Map.delete(e, :ssl),
          Map.put(e, :extra, :pinned),
          Map.put(e, :ssl, :none),
          Map.put(e, :handlers, true),
          Map.put(e, :diagnostics, {:refuse, []})
        ] do
      assert C.check_pre(bad) == {:refuse, [:snapshot_invalid]}
    end
  end

  test "codes are a fixed closed list of atoms" do
    assert C.codes() == Enum.uniq(C.codes())
    assert Enum.all?(C.codes(), &is_atom/1)
    assert hd(C.codes()) == :snapshot_invalid
  end

  test "observe/0 returns only fixed atoms in this (non-pinned) test VM" do
    s = C.observe()
    assert Enum.sort(Map.keys(s)) == Enum.sort(@keys)
    assert Enum.all?(s, fn {k, v} -> v in [C.expected()[k], :other] end)
    # The test VM has Elixir's default handler, so it is never the pinned state.
    assert {:refuse, _} = C.check_pre(s)
  end
end
