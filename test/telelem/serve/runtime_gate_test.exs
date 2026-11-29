defmodule Telelem.Serve.RuntimeGateTest do
  # Pure decision over synthetic snapshots. These fixtures are not evidence about a real
  # partial or untreated artifact boot; the real gate pass is observed only in the
  # artifact VM (RouteStore.Foreground).
  use ExUnit.Case, async: true

  alias Telelem.Serve.RuntimeGate, as: G

  @expected [
    {:kernel, ~c"10.6.3.4"},
    {:stdlib, ~c"7.3.0.3"},
    {:ssl, ~c"11.6.0.7"},
    {:telelem, ~c"0.1.0"},
    {:telelem_runtime, ~c"0.1.0"}
  ]

  defp good do
    %{
      apps: Enum.sort(@expected),
      code_mode: :embedded,
      distributed: false,
      logger_level: :none,
      logger_handlers: [],
      logger_module_levels: [],
      diagnostics: :ok
    }
  end

  test "only the exact expected state passes, in any expected order" do
    assert G.check(good(), @expected) == :ok
    assert G.check(good(), Enum.reverse(@expected)) == :ok
  end

  test "partial app sets and a missing hook refuse" do
    no_hook = Enum.sort(@expected -- [G.hook()])

    assert G.check(%{good() | apps: no_hook}, @expected) ==
             {:refuse, [:apps_mismatch, :hook_not_running]}

    no_ssl = Enum.sort(@expected -- [{:ssl, ~c"11.6.0.7"}])
    assert G.check(%{good() | apps: no_ssl}, @expected) == {:refuse, [:apps_mismatch]}

    extra = Enum.sort([{:mix, ~c"1.20.5"} | @expected])
    assert G.check(%{good() | apps: extra}, @expected) == {:refuse, [:apps_mismatch]}

    other_vsn = Enum.sort([{:ssl, ~c"11.6.0.8"} | @expected -- [{:ssl, ~c"11.6.0.7"}]])
    assert G.check(%{good() | apps: other_vsn}, @expected) == {:refuse, [:apps_mismatch]}

    hook_vsn = Enum.sort([{:telelem_runtime, ~c"0.2.0"} | no_hook])

    assert G.check(%{good() | apps: hook_vsn}, @expected) ==
             {:refuse, [:apps_mismatch, :hook_not_running]}

    assert G.check(%{good() | apps: :unobservable}, @expected) ==
             {:refuse, [:apps_unobservable, :apps_mismatch, :hook_not_running]}
  end

  test "each other field refuses with its own code" do
    for {k, v, code} <- [
          {:code_mode, :interactive, :code_mode_not_embedded},
          {:code_mode, :unobservable, :code_mode_not_embedded},
          {:distributed, true, :distributed},
          {:distributed, :unobservable, :distributed},
          {:logger_level, :debug, :logger_level_not_none},
          {:logger_level, :unobservable, :logger_level_not_none},
          {:logger_handlers, [:ssl_handler], :logger_handlers_present},
          {:logger_handlers, :unobservable, :logger_handlers_present},
          {:logger_module_levels, [ssl_logger: :debug], :logger_module_levels_present},
          {:logger_module_levels, :unobservable, :logger_module_levels_present},
          {:diagnostics, {:refuse, [:logger_handlers_present]}, :diagnostics_refused},
          {:diagnostics, :raised, :diagnostics_refused},
          {:diagnostics, :maybe, :diagnostics_refused}
        ] do
      assert G.check(Map.put(good(), k, v), @expected) == {:refuse, [code]}, inspect({k, v})
    end
  end

  test "the untreated ssl logger state refuses with every logger code" do
    s = %{
      good()
      | apps: Enum.sort(@expected -- [G.hook()]),
        logger_handlers: [:ssl_handler],
        logger_module_levels: [ssl_logger: :debug],
        diagnostics: {:refuse, [:logger_handlers_present, :logger_module_level_permissive]}
    }

    assert G.check(s, @expected) ==
             {:refuse,
              [
                :apps_mismatch,
                :hook_not_running,
                :logger_handlers_present,
                :logger_module_levels_present,
                :diagnostics_refused
              ]}
  end

  test "codes come in codes/0 order" do
    all = %{
      apps: :unobservable,
      code_mode: :interactive,
      distributed: true,
      logger_level: :all,
      logger_handlers: [:default],
      logger_module_levels: [x: :info],
      diagnostics: :raised
    }

    {:refuse, codes} = G.check(all, @expected)
    assert codes == Enum.filter(G.codes(), &(&1 in codes))
    assert :snapshot_invalid not in codes and :expected_invalid not in codes
  end

  test "an invalid expected set never passes" do
    for bad <- [
          nil,
          [],
          :invalid,
          @expected -- [G.hook()],
          [{:kernel, "10.6.3.4"} | tl(@expected)],
          [{:kernel, ~c"1"} | @expected],
          [:kernel | @expected]
        ] do
      assert {:refuse, codes} = G.check(good(), bad)
      assert :expected_invalid in codes and :apps_mismatch in codes, inspect(bad)
    end
  end

  test "any other snapshot shape is snapshot_invalid" do
    for bad <- [
          nil,
          %{},
          Map.delete(good(), :diagnostics),
          Map.put(good(), :extra, 1),
          good() |> Map.delete(:diagnostics) |> Map.put(:other, :ok),
          Map.to_list(good())
        ] do
      assert G.check(bad, @expected) == {:refuse, [:snapshot_invalid]}
    end
  end

  test "observe/0 has the snapshot keys and the test VM does not pass" do
    s = G.observe()

    assert Map.keys(s) |> Enum.sort() ==
             Enum.sort([
               :apps,
               :code_mode,
               :distributed,
               :logger_level,
               :logger_handlers,
               :logger_module_levels,
               :diagnostics
             ])

    # The test VM is interactive and does not run the hook application.
    assert {:refuse, codes} = G.run(@expected)
    assert :code_mode_not_embedded in codes and :hook_not_running in codes
  end
end
