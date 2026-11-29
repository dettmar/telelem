defmodule Telelem.Serve.LoggerContainment do
  @moduledoc """
  Pre-listener containment of the one `:logger` change that OTP `ssl` makes when
  it starts, for the listener-free compiled runtime (scripts/runtime).

  On the pinned OTP 28.5.0.8, `ssl` 11.6.0.7's `ssl_app:start/2` always calls
  `start_logger/0`. That adds the handler `ssl_handler` (`logger_std_h` to
  `standard_io`, level `debug`, `filter_default: :stop`, one domain filter
  `[:otp, :ssl]`, formatter `{:ssl_logger, %{}}`) and sets the module level
  `{:ssl_logger, :debug}`, which overrides the primary level for that module.
  No application environment disables it, and `Telelem.Serve.Diagnostics`
  refuses while it is in place.

  `contain/0` runs once, after every dependency has started and before anything
  could start a listener:

    1. It observes the state and recognizes **only** this exact pinned state:
       `ssl` started at 11.6.0.7, primary level `:none`, handler IDs exactly
       `[:ssl_handler]`, that handler's whole configuration exactly as pinned
       below, module levels exactly `[ssl_logger: :debug]`, and an unchanged
       `Telelem.Serve.Diagnostics.check/0` refusing with exactly
       `[:logger_handlers_present, :logger_module_level_permissive]`. Anything
       else refuses before any change.
    2. It runs `:logger.remove_handler(:ssl_handler)`, then
       `:logger.unset_module_level([:ssl_logger])`. Each must return `:ok`.
    3. It requires handler IDs `[]` and module levels `[]`, then a fresh,
       unchanged `Telelem.Serve.Diagnostics.check/0` returning `:ok`.

  It returns `:ok` or `{:refuse, codes}` with fixed codes from `codes/0`, and
  never raises. After a refusal in step 2 or 3 the state may be partly changed;
  the caller must then stop (the runtime boot hook fails the boot).

  ## Limits

  It changes only that handler and that module level. It does not mute,
  allowlist or filter anything else: telemetry, primary filters, other
  handlers and levels are untouched, and `Diagnostics` is called unchanged. Like
  `Diagnostics`, its observation is a set of separate reads, not one atomic
  view, and `:logger` is global: another process could add a handler or level
  between the reads and the changes, or later (for example if `ssl` were
  restarted, which would run `start_logger/0` again). It makes no claim about
  output or log events before it runs (no bootstrap-silence claim), and an `:ok`
  is not an authorization to start a listener.
  """

  alias Telelem.Serve.Diagnostics

  @ssl_vsn ~c"11.6.0.7"
  @handler :ssl_handler
  @module_levels [ssl_logger: :debug]
  @diagnostics_before {:refuse, [:logger_handlers_present, :logger_module_level_permissive]}

  # The whole handler configuration `:logger.get_handler_config(:ssl_handler)`
  # returns on the pinned OTP: what `ssl_app:start_logger/0` passes plus
  # `logger_std_h`'s defaults.
  @handler_config %{
    id: :ssl_handler,
    module: :logger_std_h,
    level: :debug,
    filter_default: :stop,
    filters: [filter_non_ssl: {&:logger_filters.domain/2, {:log, :sub, [:otp, :ssl]}}],
    formatter: {:ssl_logger, %{}},
    config: %{
      type: :standard_io,
      burst_limit_enable: true,
      burst_limit_max_count: 500,
      burst_limit_window_time: 1000,
      drop_mode_qlen: 200,
      flush_qlen: 1000,
      sync_mode_qlen: 10,
      filesync_repeat_interval: :no_repeat,
      overload_kill_enable: false,
      overload_kill_qlen: 20000,
      overload_kill_mem_size: 3_000_000,
      overload_kill_restart_after: 5000
    }
  }

  @codes [
    :snapshot_invalid,
    :ssl_not_pinned,
    :primary_level_not_none,
    :handlers_unexpected,
    :ssl_handler_config_unexpected,
    :module_levels_unexpected,
    :diagnostics_before_unexpected,
    :remove_handler_failed,
    :unset_module_level_failed,
    :post_state_unexpected,
    :diagnostics_after_refused
  ]

  @expected %{
    ssl: :pinned,
    primary_level: :none,
    handlers: :ssl_handler_only,
    ssl_handler_config: :pinned,
    module_levels: :ssl_logger_debug_only,
    diagnostics: :expected_refusal
  }

  @pre_codes [
    ssl: :ssl_not_pinned,
    primary_level: :primary_level_not_none,
    handlers: :handlers_unexpected,
    ssl_handler_config: :ssl_handler_config_unexpected,
    module_levels: :module_levels_unexpected,
    diagnostics: :diagnostics_before_unexpected
  ]

  @type code ::
          :snapshot_invalid
          | :ssl_not_pinned
          | :primary_level_not_none
          | :handlers_unexpected
          | :ssl_handler_config_unexpected
          | :module_levels_unexpected
          | :diagnostics_before_unexpected
          | :remove_handler_failed
          | :unset_module_level_failed
          | :post_state_unexpected
          | :diagnostics_after_refused

  @typedoc "Pre-state snapshot: each key is either its expected atom or `:other`."
  @type snapshot :: %{
          ssl: :pinned | :other,
          primary_level: :none | :other,
          handlers: :ssl_handler_only | :other,
          ssl_handler_config: :pinned | :other,
          module_levels: :ssl_logger_debug_only | :other,
          diagnostics: :expected_refusal | :other
        }

  @doc "Every refusal code, in the order they are reported."
  @spec codes() :: [code()]
  def codes, do: @codes

  @doc "The only pre-state snapshot `check_pre/1` accepts."
  @spec expected() :: snapshot()
  def expected, do: @expected

  @doc "Observe, change exactly the pinned ssl logger state, then re-check. See moduledoc."
  @spec contain() :: :ok | {:refuse, [code(), ...]}
  def contain do
    with :ok <- check_pre(observe()),
         :ok <- op(fn -> :logger.remove_handler(@handler) end, :remove_handler_failed),
         :ok <-
           op(fn -> :logger.unset_module_level([:ssl_logger]) end, :unset_module_level_failed),
         :ok <- post_state(),
         :ok <- diagnostics_after() do
      :ok
    end
  end

  @doc """
  Pure decision over a pre-state snapshot: `:ok` only for exactly `expected/0`;
  otherwise `{:refuse, codes}` with one code per differing key, in `codes/0`
  order. Any other shape refuses with `:snapshot_invalid`.
  """
  @spec check_pre(term()) :: :ok | {:refuse, [code(), ...]}
  def check_pre(%{} = s) when map_size(s) == map_size(@expected) do
    if Enum.all?(@expected, fn {k, v} -> Map.get(s, k) in [v, :other] end) do
      case for {k, c} <- @pre_codes, Map.fetch!(s, k) != @expected[k], do: c do
        [] -> :ok
        codes -> {:refuse, codes}
      end
    else
      {:refuse, [:snapshot_invalid]}
    end
  end

  def check_pre(_), do: {:refuse, [:snapshot_invalid]}

  @doc """
  Observe the pre-state. Never raises; anything unreadable is `:other`. Returns
  fixed atoms only, never handler configuration or other runtime terms.
  """
  @spec observe() :: snapshot()
  def observe do
    %{
      ssl:
        is(
          fn ->
            {:ssl, ~c"Erlang/OTP SSL application", @ssl_vsn} in Application.started_applications()
          end,
          :pinned
        ),
      primary_level: is(fn -> match?(%{level: :none}, :logger.get_primary_config()) end, :none),
      handlers: is(fn -> :logger.get_handler_ids() == [@handler] end, :ssl_handler_only),
      ssl_handler_config:
        is(fn -> :logger.get_handler_config(@handler) == {:ok, @handler_config} end, :pinned),
      module_levels:
        is(fn -> :logger.get_module_level() == @module_levels end, :ssl_logger_debug_only),
      diagnostics: is(fn -> Diagnostics.check() == @diagnostics_before end, :expected_refusal)
    }
  end

  defp post_state do
    ok = guard(fn -> :logger.get_handler_ids() == [] and :logger.get_module_level() == [] end)
    if ok == true, do: :ok, else: {:refuse, [:post_state_unexpected]}
  end

  defp diagnostics_after do
    if guard(fn -> Diagnostics.check() end) == :ok,
      do: :ok,
      else: {:refuse, [:diagnostics_after_refused]}
  end

  defp op(fun, code) do
    if guard(fun) == :ok, do: :ok, else: {:refuse, [code]}
  end

  defp is(fun, yes), do: if(guard(fun) == true, do: yes, else: :other)

  defp guard(fun) do
    fun.()
  rescue
    _ -> :error
  catch
    _, _ -> :error
  end
end
