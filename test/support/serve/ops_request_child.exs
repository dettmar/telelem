# Test-only child VM of test/telelem/serve/ops_request_test.exs. Not a launcher and not the
# artifact entry.
#
# It takes a staged boot directory through the foreground's own parts, in the entry's
# order, with nothing replaced: BootCheck.inputs_with_auth/1, FileStore.start/1 on the
# provisioned store, Composition.start/1 and rehearsal_bind/5 (the real TLS listener). So
# the manifest's version alone decides whom the listener admits and whether it has the
# route operations. As in first_request_child.exs, the final check is Diagnostics.check/0
# (this VM is not the artifact) and this VM opens the admission itself, before "ready".
#
# Arguments: the sandbox root (holding boot/ and store/) and the manifest's SHA-256. Stdin:
# `stop`. It gets each token's digest in the boot directory, and a token only by a request.
# EOF halts with status 5; the test's `timeout -s KILL` bounds everything. Its own output is
# fixed text, a port and, for a failed step, that step's line number, never the reason.

for f <- ~w(store_lock boot_check foreground),
    do: Code.require_file("../../../scripts/route-store/#{f}.ex", __DIR__)

defmodule Telelem.Test.Serve.OpsRequestChild do
  @moduledoc false

  alias RouteStore.{BootCheck, Foreground}
  alias RouteStore.Foreground.{Admission, Composition}
  alias Telelem.Ops.FileStore
  alias Telelem.Serve.{Diagnostics, Listener, LoggerContainment}

  @prefix "telelem-ops-request "
  @tenant "local"
  @route "chat"
  @stop_ms 2_000

  def main(sandbox, manifest_sha256) do
    Process.flag(:trap_exit, true)
    main = self()
    spawn(fn -> read_stdin(main) end)

    status =
      try do
        run(sandbox, manifest_sha256)
      catch
        _kind, _reason ->
          line("failed at line #{failed_line(__STACKTRACE__)}")
          2
      end

    System.halt(status)
  end

  defp run(sandbox, manifest_sha256) do
    # Shows that the test captures this VM's real stderr.
    IO.write(:stderr, @prefix <> "stderr open\n")
    {:ok, _} = Application.ensure_all_started([:logger, :ssl, :bandit, :mint])
    :ok = LoggerContainment.contain()
    store_dir = Path.join(sandbox, "store")

    {:ok, _summary, material, bindings, auth} =
      BootCheck.inputs_with_auth(
        sandbox_root: sandbox,
        boot_dir: Path.join(sandbox, "boot"),
        store_dir: store_dir,
        tenant: @tenant,
        manifest_sha256: manifest_sha256
      )

    {:ok, store} =
      FileStore.start(
        name: :telelem_ops_request_store,
        dir: store_dir,
        tenant_id: @tenant,
        route_id: @route
      )

    limits = Telelem.Test.Serve.Box.limits()
    spec = %{store: store, tenant: @tenant, route: @route, bindings: bindings, auth: auth}
    {:ok, comp} = Composition.start(Map.put(spec, :limits, limits))

    :ok = Diagnostics.check()
    cell = Admission.new()
    check = &Diagnostics.check/0
    n = limits.connections
    {:ok, listener} = Foreground.rehearsal_bind(material, comp.http, n, cell, check)
    :ok = Admission.open(cell)
    line("ready #{listener.port}")

    "stop" = next_line()
    false = Composition.lost?(comp)
    :ok = Listener.stop(listener)
    :ok = Composition.stop(comp)
    :ok = FileStore.stop(store, @stop_ms)
    line("stopped")
    0
  end

  defp read_stdin(main) do
    case IO.gets(:stdio, "") do
      text when is_binary(text) ->
        send(main, {:line, String.trim_trailing(text, "\n")})
        read_stdin(main)

      _eof_or_error ->
        System.halt(5)
    end
  end

  # Bounded by the test's `timeout -s KILL` wrapper and by EOF.
  defp next_line do
    receive do
      {:line, text} -> text
    end
  end

  defp failed_line(stack) do
    Enum.find_value(stack, 0, fn {module, _, _, location} ->
      if module == __MODULE__, do: location[:line]
    end)
  end

  defp line(text), do: IO.write(:stdio, @prefix <> text <> "\n")
end
