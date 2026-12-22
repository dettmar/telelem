defmodule Telelem.Serve.RuntimeGate do
  @moduledoc """
  Same-VM runtime gate for the compiled, listener-free runtime artifact
  (scripts/runtime). The foreground store entry (`RouteStore.Foreground`)
  runs it before its first `Telelem.Ops.FileStore` call. The rehearsal listener
  (`Telelem.Serve.Listener`) runs it again, in the same VM, inside its listen
  callback immediately before it listens.

  `observe/0` reads a snapshot of this VM. `check/2` is a pure decision over
  a snapshot and the expected application set. `run/1` is
  `check(observe(), expected)`. Nothing here changes Logger, telemetry or
  application state, and nothing raises.

  ## Snapshot

  A map with exactly these keys:

    * `apps`: `application:which_applications/0` as a sorted list of
      `{name, vsn}` (vsn as a charlist), or `:unobservable`.
    * `code_mode`: `:code.get_mode/0`, or `:unobservable`.
    * `distributed`: `true` if this node is alive or named, `false` if not,
      or `:unobservable`.
    * `logger_level`: the primary `:logger` level, or `:unobservable`.
    * `logger_handlers`: the sorted `:logger` handler IDs, or
      `:unobservable`.
    * `logger_module_levels`: `:logger.get_module_level/0`, or
      `:unobservable`.
    * `diagnostics`: the result of a fresh call of the unchanged
      `Telelem.Serve.Diagnostics.check/0`, made last in `observe/0`, or
      `:raised`.

  ## Expected

  The exact `{name, vsn}` list of the artifact's `.rel` (any order). It
  must contain the boot hook `{:telelem_runtime, ~c"0.1.0"}` once; the hook
  application runs only after every application in the closure started and
  `Telelem.Serve.LoggerContainment.contain/0` returned `:ok`.

  ## Result

  `:ok` only when: the started set equals the expected set exactly (the
  hook included), the code server is in embedded mode, the node is not
  distributed, the primary level is `:none`, no handler is installed, no
  module level is set, and the fresh `Diagnostics.check/0` returned
  exactly `:ok`. Otherwise `{:refuse, codes}` with fixed codes in `codes/0`
  order.

  ## Limits

  A snapshot of separate reads, not one atomic view. `:logger`,
  application state and telemetry are global: anything could change right
  after the check, and nothing here prevents or detects that. A pass is
  not an authorization to serve, and it says nothing about another VM.
  """

  @hook {:telelem_runtime, ~c"0.1.0"}

  @codes [
    :snapshot_invalid,
    :expected_invalid,
    :apps_unobservable,
    :apps_mismatch,
    :hook_not_running,
    :code_mode_not_embedded,
    :distributed,
    :logger_level_not_none,
    :logger_handlers_present,
    :logger_module_levels_present,
    :diagnostics_refused
  ]

  @keys [
    :apps,
    :code_mode,
    :distributed,
    :logger_level,
    :logger_handlers,
    :logger_module_levels,
    :diagnostics
  ]

  @type code ::
          :snapshot_invalid
          | :expected_invalid
          | :apps_unobservable
          | :apps_mismatch
          | :hook_not_running
          | :code_mode_not_embedded
          | :distributed
          | :logger_level_not_none
          | :logger_handlers_present
          | :logger_module_levels_present
          | :diagnostics_refused

  @doc "Every refusal code, in the order `check/2` reports them."
  @spec codes() :: [code()]
  def codes, do: @codes

  @doc "The boot hook application that must be running."
  def hook, do: @hook

  @doc "Observe this VM, then decide against `expected`."
  @spec run(term()) :: :ok | {:refuse, [code()]}
  def run(expected), do: check(observe(), expected)

  @doc """
  Read the snapshot. `Diagnostics.check/0` is called last, so its result
  is the freshest read.
  """
  def observe do
    s = %{
      apps:
        read(fn ->
          :application.which_applications()
          |> Enum.map(fn {a, _desc, v} -> {a, v} end)
          |> Enum.sort()
        end),
      code_mode: read(&:code.get_mode/0),
      distributed: read(fn -> node() != :nonode@nohost or :erlang.is_alive() end),
      logger_level: read(fn -> Map.fetch!(:logger.get_primary_config(), :level) end),
      logger_handlers: read(fn -> Enum.sort(:logger.get_handler_ids()) end),
      logger_module_levels: read(&:logger.get_module_level/0)
    }

    diagnostics =
      try do
        Telelem.Serve.Diagnostics.check()
      catch
        _, _ -> :raised
      end

    Map.put(s, :diagnostics, diagnostics)
  end

  @doc "Pure decision over a snapshot (see moduledoc)."
  @spec check(term(), term()) :: :ok | {:refuse, [code()]}
  def check(%{} = s, expected) when map_size(s) == length(@keys) do
    if Enum.all?(@keys, &Map.has_key?(s, &1)) do
      decide(s, expected)
    else
      {:refuse, [:snapshot_invalid]}
    end
  end

  def check(_, _), do: {:refuse, [:snapshot_invalid]}

  defp decide(s, expected) do
    exp = expected_set(expected)
    apps = app_set(s.apps)

    found =
      [
        {:expected_invalid, exp == :invalid},
        {:apps_unobservable, apps == :invalid},
        {:apps_mismatch, exp == :invalid or apps == :invalid or apps != exp},
        {:hook_not_running, apps == :invalid or @hook not in apps},
        {:code_mode_not_embedded, s.code_mode != :embedded},
        {:distributed, s.distributed != false},
        {:logger_level_not_none, s.logger_level != :none},
        {:logger_handlers_present, s.logger_handlers != []},
        {:logger_module_levels_present, s.logger_module_levels != []},
        {:diagnostics_refused, s.diagnostics != :ok}
      ]
      |> Enum.filter(fn {_code, hit} -> hit end)
      |> Enum.map(fn {code, _} -> code end)

    if found == [], do: :ok, else: {:refuse, Enum.filter(@codes, &(&1 in found))}
  end

  # A sorted, duplicate-free list of {atom, charlist}, with the hook exactly once.
  defp expected_set(list) do
    case app_set(list) do
      :invalid -> :invalid
      set -> if @hook in set, do: set, else: :invalid
    end
  end

  defp app_set(list) when is_list(list) do
    if list != [] and Enum.all?(list, &app?/1) do
      sorted = Enum.sort(list)
      if length(Enum.uniq_by(sorted, &elem(&1, 0))) == length(sorted), do: sorted, else: :invalid
    else
      :invalid
    end
  end

  defp app_set(_), do: :invalid

  defp app?({a, v}) when is_atom(a) and is_list(v), do: v != [] and Enum.all?(v, &is_integer/1)
  defp app?(_), do: false

  defp read(fun) do
    fun.()
  catch
    _, _ -> :unobservable
  end
end
