defmodule RouteStore.ForegroundStopTest do
  @moduledoc """
  The compiled foreground entry's production close
  (`RouteStore.Foreground.store_stop/1`: `FileStore.stop/2` on the exact
  monitored pid, fixed 5000 ms timeout) and the decisions that use it,
  against a real `Telelem.Ops.FileStore`. The test runs in a separate,
  non-distributed, listener-free test VM: `elixir` running
  `test/support/route_store/foreground_stop_child.exs`, whose header lists
  each step. That VM covers one healthy store and one store held at the
  store's existing `:cas_synced` barrier, each with the production
  listener-disabled composition (`RouteStore.Foreground.Composition`) over
  that exact store, and one composed store whose authority is killed after the
  ready decision, up to its instance's restart limit (still live) and once more
  (the loop's `await/2`: internal, the store closed).

  The test checks that a healthy close keeps the decision
  (stopped/sigterm/closed, exit 0) and that the store terminates `:normal`
  and reopens. It also checks that a held close returns the fixed internal
  output (exit 1) after no less than the fixed timeout, with no `stopped`,
  while the store is still alive (nothing killed it) and the caller's
  mailbox is empty. It shows that the held write still lands after that
  timeout: a timed-out close proves neither quiescence nor rollback.
  Finally, an authority loss after readiness leaves the composition live
  with a successor authority. One loss beyond the limit ends in the fixed
  internal output with no further successor, every composition pid gone and
  the store closed and reopenable.

  Not covered: the artifact VM, `main/1`, `real_io/1`, the signal handler,
  the halt itself, and a store held any other way (a hung disk, a scheduler
  stall). The child gives every check that needs the artifact a constant
  pass.
  """
  use ExUnit.Case, async: true

  @moduletag :tmp_dir

  @child Path.expand("../support/route_store/foreground_stop_child.exs", __DIR__)
  @hard_limit_s 60
  @prefix "telelem-stop-child "

  test "bounded close on a real store: healthy keeps the decision, held is internal", %{
    tmp_dir: tmp
  } do
    {lines, status} = run_child(tmp)

    assert lines == [
             "isolated ok",
             "composed isolated ok",
             "healthy closed ok",
             "held timeout internal ok",
             "held late write ok",
             "authority successor ok",
             "loss internal ok",
             "done"
           ]

    assert status == 0
  end

  # The child under GNU coreutils `timeout -s KILL` (as in the HTTPS loopback test), so
  # it ends within @hard_limit_s. VM flag variables the runner may forward are unset.
  defp run_child(tmp) do
    timeout = System.find_executable("timeout") || flunk("timeout not on PATH")
    elixir = System.find_executable("elixir") || flunk("elixir not on PATH")
    ebin = Path.join(List.to_string(:code.lib_dir(:telelem)), "ebin")

    env =
      for(v <- ~w(ERL_AFLAGS ERL_FLAGS ERL_ZFLAGS ELIXIR_ERL_OPTIONS), do: {~c"#{v}", false}) ++
        [{~c"ERL_CRASH_DUMP_SECONDS", ~c"0"}]

    args = ["-s", "KILL", Integer.to_string(@hard_limit_s), elixir, "-pa", ebin, @child, tmp]

    port =
      Port.open(
        {:spawn_executable, timeout},
        [
          :binary,
          :exit_status,
          :use_stdio,
          :stderr_to_stdout,
          {:line, 4096},
          args: args,
          env: env
        ]
      )

    collect(port, System.monotonic_time(:millisecond) + (@hard_limit_s + 10) * 1000, [])
  end

  # Only the child's fixed lines are kept; any other output (for example a compiler
  # warning or a crash report; the child handles no secret) fails the test as shown.
  defp collect(port, deadline, acc) do
    left = max(deadline - System.monotonic_time(:millisecond), 0)

    receive do
      {^port, {:data, {:eol, @prefix <> text}}} ->
        collect(port, deadline, [text | acc])

      {^port, {:data, {_, other}}} ->
        flunk("unexpected child output #{inspect(other)} after #{inspect(Enum.reverse(acc))}")

      {^port, {:exit_status, s}} ->
        {Enum.reverse(acc), s}
    after
      left -> flunk("child did not exit")
    end
  end
end
