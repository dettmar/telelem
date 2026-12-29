# Test-only child VM of test/telelem/serve/first_request_test.exs. Not a launcher, not a
# production listener owner and not the artifact entry.
#
# It serves the plug options of the production RouteStore.Foreground.Composition behind
# pinned Bandit over TLS on 127.0.0.1 port 0. Nothing of it is replaced: the
# authentication (a v2 manifest's choice, given in the spec), FileStore, Instance and
# authority, receipts store, tree, Primary, HTTP, Requester and guarded Upstream are
# what Composition.start/1 built. The entry's own v2 bind step, RouteStore.Foreground's
# rehearsal_bind/5, starts the listener over exactly those options. This VM opens the
# admission itself, right before "ready"; runner_fence_test.exs covers its order. The product
# Telelem.Serve.Listener owns it and the SNI credential holder: start/4 starts both
# (one-shot permit, and a second Diagnostics check inside the listen callback; this VM is
# not the artifact, so the full RuntimeGate cannot pass here) and stop/1 stops both.
#
# Stdin: line 1 is Base64 of the term {token_sha256, {max_attempts, ports}, upstream_ca_pem,
# listener_cert_der, listener_key}, with ports a map of deployment id to loopback port;
# line 2 is `receipt <request id>`. The raw token and the request and response markers are
# never given to this VM except by the one request itself. EOF halts with status 5; the
# test's `timeout -s KILL` bounds everything.
#
# Its own output is fixed text plus a port, counts, receipt atoms and source line
# numbers. A failed step prints only its line number, never the reason; nothing here
# catches, mutes or prints anything of the processes that handle the request.

for f <- ~w(store_lock boot_check foreground),
    do: Code.require_file("../../../scripts/route-store/#{f}.ex", __DIR__)

defmodule Telelem.Test.Serve.FirstRequestChild do
  @moduledoc false

  alias RouteStore.Foreground
  alias RouteStore.Foreground.{Admission, Composition}
  alias Telelem.Ops.FileStore
  alias Telelem.Receipts.{Receipt, Store}
  alias Telelem.Route.Revision
  alias Telelem.Sandbox.Bootstrap
  alias Telelem.Serve.{Diagnostics, Listener, LoggerContainment}

  @prefix "telelem-first-request "
  @tenant "local"
  @route "chat"
  @stop_ms 2_000

  def main(tmp) do
    Process.flag(:trap_exit, true)
    main = self()
    spawn(fn -> read_stdin(main) end)

    status =
      try do
        run(tmp)
      catch
        _kind, _reason ->
          line("failed at line #{failed_line(__STACKTRACE__)}")
          2
      end

    System.halt(status)
  end

  defp run(tmp) do
    # Shows that the test captures this VM's real stderr.
    IO.write(:stderr, @prefix <> "stderr open\n")

    {digest, {attempts, ports}, upstream_ca, cert, key} =
      next_line() |> Base.decode64!() |> :erlang.binary_to_term()

    {:ok, _} = Application.ensure_all_started([:logger, :ssl, :bandit, :mint])
    :ok = LoggerContainment.contain()

    store_dir = Path.join([tmp, "sbx", "store"])
    store = open_store(store_dir, attempts)
    bindings = bindings(tmp, store_dir, ports, upstream_ca)
    auth = {:bearer_sha256, digest}
    limits = Telelem.Test.Serve.Box.limits()
    spec = %{store: store, tenant: @tenant, route: @route, bindings: bindings, auth: auth}
    {:ok, comp} = Composition.start(Map.put(spec, :limits, limits))

    :ok = Diagnostics.check()
    material = %{cert: cert, key: key}
    cell = Admission.new()
    check = &Diagnostics.check/0
    n = limits.connections
    {:ok, listener} = Foreground.rehearsal_bind(material, comp.http, n, cell, check)
    {:ok, {{127, 0, 0, 1}, port}} = ThousandIsland.listener_info(listener.server)
    ^port = listener.port
    :ok = Admission.open(cell)
    line("ready #{port}")

    "receipt " <> id = next_line()
    line("receipt " <> receipt(comp.receipts, id))

    :ok = Listener.stop(listener)
    :ok = Composition.stop(comp)
    :ok = FileStore.stop(store, @stop_ms)
    line("stopped")
    0
  end

  # An in-VM read of the composition's own receipts store (no second HTTP request).
  # `total` is the number of receipts the store holds for any request id.
  defp receipt(store, id) do
    reader = %{
      tenant_id: @tenant,
      subject_id: "operator",
      mode: :sandbox,
      permissions: [:receipt_read]
    }

    found = Store.lookup(store, reader, id)
    %{receipts: total} = Store.stats(store)

    case found do
      {:ok, %Receipt{request_id: ^id} = r} ->
        events = Enum.map_join(r.events, ",", &"#{&1.kind}:#{&1.attempt}")
        "total #{total} #{r.completeness} #{r.observed_outcome} #{r.exposure} #{events}"

      _ ->
        "total #{total} not_found"
    end
  end

  defp open_store(dir, attempts) do
    File.mkdir_p!(dir)
    File.chmod!(dir, 0o700)

    # One attempt without a fallback, or two with one: the two accepted policies.
    revision =
      Revision.new!(
        route_id: @route,
        rev: 1,
        deployments: ["a", "b"],
        preferred: "a",
        fallback_on_refusal: attempts == 2,
        deadline_ms: 10_000,
        max_attempts: attempts
      )

    :ok = FileStore.provision(dir, @tenant, revision)

    {:ok, store} =
      FileStore.start(
        name: :telelem_first_request_store,
        dir: dir,
        tenant_id: @tenant,
        route_id: @route
      )

    store
  end

  defp bindings(tmp, store_dir, ports, ca_pem) do
    fixtures = Path.join(tmp, "fx")
    File.mkdir_p!(fixtures)

    doc = %{
      "version" => 2,
      "tenant_id" => @tenant,
      "mode" => "sandbox",
      "fixture_targets" =>
        Map.new(ports, fn {id, port} ->
          {id, %{"host" => "127.0.0.1", "port" => port, "ca_pem" => ca_pem}}
        end),
      "sandbox_store_root" => store_dir,
      "sandbox_signer_ref" => "sandbox:local-fixture"
    }

    {:ok, bindings} =
      Bootstrap.from_map(doc, fixture_root: fixtures, sandbox_root: Path.dirname(store_dir))

    bindings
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
