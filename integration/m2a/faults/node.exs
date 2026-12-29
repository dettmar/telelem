# Test-only process for the M2a fault rows that the built gateway cannot expose. Not a
# launcher and not the artifact entry. README.md has the commands and the limits.
#
# It takes a staged boot directory through the foreground's own parts, in the entry's order:
# BootCheck.inputs_with_auth/1, FileStore.start/1, Composition.start/1 and rehearsal_bind/5
# (the real TLS listener). It differs from the entry in five ways:
#   * its limits are those of a made-up box with 128 slots, not of this machine;
#   * this command loop replaces the foreground loop;
#   * one receipt reader of a second tenant is accepted besides the manifest's own tokens;
#   * the final check is Diagnostics.check/0 (this VM is not started as the artifact is);
#   * this VM opens the admission itself, before "ready", and takes no store lock.
#
# Arguments: the sandbox root (holding boot/ and store/), the manifest's SHA-256 and the
# SHA-256 of the second tenant's token, both in lowercase hex. No token is given to it.
#
# Stdin: one command per line. Stdout: one JSON object per line, for "ready", then for each
# command in order. A failed step prints only its line number here and halts with status 2;
# EOF halts with status 5. The caller must bound its life (`timeout -s KILL`).

# With the built artifact's modules on the code path (integration/sdk/run), these three are
# already there and are used as built.
for {file, module} <- [
      store_lock: RouteStore.StoreLock,
      boot_check: RouteStore.BootCheck,
      foreground: RouteStore.Foreground
    ],
    not Code.ensure_loaded?(module),
    do: Code.require_file("../../../scripts/route-store/#{file}.ex", __DIR__)

defmodule Telelem.Integration.FaultNode do
  @moduledoc false

  alias RouteStore.{BootCheck, Foreground}
  alias RouteStore.Foreground.{Admission, Composition}
  alias Telelem.Instance
  alias Telelem.Ops.FileStore
  alias Telelem.Receipts.{Producer, Writer}
  alias Telelem.Serve.{Bearer, Diagnostics, Listener, LoggerContainment, Sizing}
  alias Telelem.Wire.Holder

  @tenant "local"
  @second "second"
  @route "chat"
  @stop_ms 2_000
  # A hang guard only: a successor is reported when it is seen, never because time passed.
  @successor_ms 5_000

  def main(sandbox, manifest_sha256, second_sha256) do
    Process.flag(:trap_exit, true)
    main = self()
    spawn(fn -> read_stdin(main) end)

    status =
      try do
        run(sandbox, manifest_sha256, second_sha256)
      catch
        _kind, _reason ->
          line(%{event: "failed", line: failed_line(__STACKTRACE__)})
          2
      end

    System.halt(status)
  end

  defp run(sandbox, manifest_sha256, second_sha256) do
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
        name: :telelem_fault_node_store,
        dir: store_dir,
        tenant_id: @tenant,
        route_id: @route
      )

    # A made-up box whose open files allow 128 slots.
    memory = %{memory: 6 * 1024 ** 3, memory_from: :cgroup, others: 0, in_use: 0, private: 0}
    box = Map.merge(memory, %{cpus: 1, open_files: Sizing.files(128)})
    {:ok, limits} = Sizing.derive(box)
    spec = %{store: store, tenant: @tenant, route: @route, bindings: bindings, auth: auth}
    {:ok, comp} = Composition.start(Map.put(spec, :limits, limits))
    http = with_second_tenant(comp.http, second_sha256)

    :ok = Diagnostics.check()
    cell = Admission.new()
    check = &Diagnostics.check/0
    n = limits.connections
    {:ok, listener} = Foreground.rehearsal_bind(material, http, n, cell, check)
    :ok = Admission.open(cell)
    line(%{event: "ready", port: listener.port})

    %{authority: %Instance{} = instance, producer: producer} = http.primary
    node = %{comp: comp, instance: instance, producer: producer, listener: listener}
    loop(Map.put(node, :observer, nil))

    false = Composition.lost?(comp)
    :ok = Listener.stop(listener)
    :ok = Composition.stop(comp)
    :ok = FileStore.stop(store, @stop_ms)
    line(%{event: "stopped"})
    0
  end

  # The composition's own authentication decides first and is unchanged. Only a credential
  # that it refuses is tried as the second tenant's, which may read receipts and no more.
  defp with_second_tenant(http, sha256) do
    digest = Base.decode16!(sha256, case: :lower)
    {:ok, second} = Bearer.new([{digest, @second, "second-client", [:receipt_read]}])
    first = http.primary.ingress.authenticate

    both = fn input ->
      with {:error, _} <- first.(input), do: second.(input)
    end

    put_in(http.primary.ingress.authenticate, both)
  end

  defp loop(node) do
    case next_line() do
      "stop" ->
        :ok

      text ->
        {reply, node} = command(text, node)
        line(reply)
        loop(node)
    end
  end

  # ── Authority ───────────────────────────────────────────────────────────

  # The current authority and every grant its ledger still keeps, with its state. `folded`
  # counts the older finished grants that it no longer keeps.
  defp command("grants", node) do
    snap = Instance.snapshot(node.instance)

    grants =
      for {id, g} <- by_id(snap.grants),
          do: %{grant: grant(id), state: g.state, units: g.units, owner: inspect(g.owner)}

    kept = [
      :incarnation,
      :active,
      :available_units,
      :reserved_units,
      :encumbered_units,
      :spent_units,
      :folded,
      :stale_rejections
    ]

    {snap |> Map.take(kept) |> Map.merge(%{authority: inspect(snap.authority), grants: grants}),
     node}
  end

  defp command("kill-authority", node) do
    old = Instance.authority(node.instance)
    reply = %{killed: inspect(old), down: inspect(kill(old))}

    case successor(node.comp.instance, old, now() + @successor_ms) do
      {:ok, new} ->
        incarnation = Instance.incarnation(node.instance)
        {Map.merge(reply, %{successor: inspect(new), incarnation: incarnation}), node}

      :error ->
        {Map.put(reply, :error, "no_successor"), node}
    end
  end

  # Offers every kept grant of an earlier incarnation to the current authority. A refusal
  # changes only its `stale_rejections` count.
  defp command("old-grants", node) do
    snap = Instance.snapshot(node.instance)

    tried =
      for {{_, incarnation, _} = id, _} <- by_id(snap.grants), incarnation < snap.incarnation do
        case Instance.authorize(node.instance, id) do
          {:error, reason} -> %{grant: grant(id), refused: inspect(reason)}
          _ -> %{grant: grant(id), refused: nil}
        end
      end

    {%{old_grants: tried}, node}
  end

  # ── Optional observer ───────────────────────────────────────────────────

  defp command("attach-observer", %{observer: nil} = node) do
    pid = spawn(fn -> observe(%{}) end)
    :ok = Instance.subscribe(node.instance, pid)
    {%{observer: inspect(pid)}, %{node | observer: pid}}
  end

  # How many observations of each kind it has received.
  defp command("observer", %{observer: pid} = node) when is_pid(pid) do
    ref = make_ref()
    send(pid, {:seen, self(), ref})
    receive do: ({^ref, seen} -> {%{observer: inspect(pid), seen: seen}, node})
  end

  defp command("kill-observer", %{observer: pid} = node) when is_pid(pid),
    do: {%{killed: inspect(pid), down: inspect(kill(pid))}, %{node | observer: nil}}

  # ── Receipts ────────────────────────────────────────────────────────────

  # The coordinator is a request's only evidence writer. With none, or with one of an
  # earlier request still ending, nothing is killed.
  defp command("kill-coordinator", node) do
    case DynamicSupervisor.which_children(node.comp.tree.coordinators) do
      [{_, pid, _, _}] when is_pid(pid) ->
        {%{killed: inspect(pid), down: inspect(kill(pid))}, node}

      children ->
        {%{error: "not_one_coordinator", coordinators: length(children)}, node}
    end
  end

  defp command("pause-store", node) do
    :ok = :sys.suspend(node.comp.receipts)
    {%{store: "paused"}, node}
  end

  defp command("resume-store", node) do
    :ok = :sys.resume(node.comp.receipts)
    {%{store: "running"}, node}
  end

  # Read from the shared table and counters, so it also answers while the store is paused.
  defp command("store", %{producer: p} = node) do
    pending = %{pending: :ets.info(p.table, :size), max_pending: p.max_pending}
    {Map.merge(Producer.stats(p), pending), node}
  end

  # The tenant and request id of every receipt with evidence here, oldest first, and nothing
  # else of it: the receipt itself is read over HTTP. A request that ends before its
  # response header gets a fixed answer without its id. Changes nothing, and also answers
  # while the store is paused. The waiting rows are read first, so a row that the store
  # takes in between is still seen.
  defp command("receipt-ids", %{producer: p, comp: comp} = node) do
    waiting =
      for {_slot, stamp, key, _owner, _seq, _dropped, _event} <- :ets.tab2list(p.table),
          do: {stamp, key}

    keys = (waiting ++ retained(comp.receipts)) |> Enum.sort() |> Enum.map(&elem(&1, 1)) |> Enum.uniq()
    {%{receipts: for({tenant, id} <- keys, do: %{tenant: tenant, request_id: id})}, node}
  end

  # One complete receipt of the second tenant, through the product's own writer.
  defp command("second-receipt", %{producer: producer} = node) do
    id = "second-" <> Base.encode16(:crypto.strong_rand_bytes(8), case: :lower)
    {:ok, writer} = Writer.open(producer, @second, id)

    events = [
      {:ingress, 0, :none, :none, :none},
      {:dispatch, 1, "a", :none, :possible},
      {:commit, 1, "a", :none, :possible},
      {:terminal, 0, :none, :done, :possible}
    ]

    Enum.reduce(events, writer, fn {kind, attempt, deployment, outcome, exposure}, writer ->
      event = %{
        tenant_id: @second,
        request_id: id,
        route_rev: 1,
        attempt: attempt,
        deployment_id: deployment,
        at_ms: now(),
        kind: kind,
        outcome: outcome,
        exposure: exposure
      }

      {:ok, writer} = Writer.record(writer, event)
      writer
    end)

    {%{request_id: id}, node}
  end

  # ── Client connections ──────────────────────────────────────────────────

  defp command("connections", node), do: {%{connections: length(connections(node))}, node}

  # The next bytes on the one open client connection crash the process that holds it, with
  # those bytes as its last message: what a crash report would show.
  defp command("break-connection", node) do
    case connections(node) do
      [pid] ->
        :sys.replace_state(pid, fn {socket, _state} -> {socket, :broken} end)
        {%{broken: inspect(pid)}, node}

      pids ->
        {%{error: "not_one_connection", connections: length(pids)}, node}
    end
  end

  # ── Upstream connections ────────────────────────────────────────────────

  # The kept connections by state, and the open files of this whole process (`ls` itself
  # opens one).
  defp command("holder", node) do
    {:ok, files} = File.ls("/proc/self/fd")
    counts = with pid when is_pid(pid) <- Holder.current(node.comp.holder), do: Holder.counts(pid)
    {%{holder: counts, open_files: length(files)}, node}
  end

  defp command("kill-holder", node) do
    case Holder.current(node.comp.holder) do
      nil -> {%{error: "no_holder"}, node}
      pid -> {%{killed: inspect(pid), down: inspect(kill(pid))}, node}
    end
  end

  # ── Processes ───────────────────────────────────────────────────────────

  # How many live processes were started by each function (a behaviour's own init/1).
  defp command("processes", node) do
    counts = Process.list() |> Enum.flat_map(&started_by/1) |> Enum.frequencies()
    {%{processes: counts}, node}
  end

  # Unknown, or not possible now (an observer command without one, a second observer).
  defp command(_text, node), do: {%{error: "refused"}, node}

  # ── Helpers ─────────────────────────────────────────────────────────────

  defp connections(node) do
    {:ok, pids} = ThousandIsland.connection_pids(node.listener.server)
    pids
  end

  # {stamp, key} of every retained record. Only the store can read its tables, so the read
  # runs there; `:sys.replace_state/2` also answers while the store is paused.
  defp retained(store) do
    node = self()
    ref = make_ref()

    :sys.replace_state(store, fn s ->
      send(node, {ref, :ets.select(s.records, [{{:"$1", :_}, [], [:"$1"]}])})
      s
    end)

    receive do: ({^ref, retained} -> retained)
  end

  # The reason in the exact DOWN: `:noproc` if it was already gone.
  defp kill(pid) do
    ref = Process.monitor(pid)
    Process.exit(pid, :kill)
    receive do: ({:DOWN, ^ref, :process, ^pid, reason} -> reason)
  end

  # Reads the instance supervisor's own child list until it names another authority.
  defp successor(instance, old, until) do
    case authority_child(instance) do
      {:ok, pid} when pid != old -> {:ok, pid}
      :gone -> :error
      _ -> if now() < until, do: successor(instance, old, until), else: :error
    end
  end

  defp authority_child(instance) do
    case List.keyfind(Supervisor.which_children(instance), :authority, 0) do
      {:authority, pid, _, _} when is_pid(pid) -> {:ok, pid}
      _ -> :restarting
    end
  catch
    :exit, _ -> :gone
  end

  defp observe(seen) do
    receive do
      {:telelem_admission, _tag, event} ->
        observe(Map.update(seen, elem(event, 0), 1, &(&1 + 1)))

      {:seen, from, ref} ->
        send(from, {ref, seen})
        observe(seen)
    end
  end

  defp started_by(pid) do
    case Process.info(pid, [:dictionary, :initial_call]) do
      [dictionary: dictionary, initial_call: raw] ->
        case List.keyfind(dictionary, :"$initial_call", 0, {nil, raw}) do
          {_, {m, f, a}} -> [Exception.format_mfa(m, f, a)]
          {_, other} -> [inspect(other)]
        end

      # It ended after it was listed.
      nil ->
        []
    end
  end

  defp by_id(grants), do: Enum.sort_by(grants, &elem(&1, 0))

  # Without the instance id, which is the same for every grant here.
  defp grant({_instance, incarnation, seq}), do: "#{incarnation}.#{seq}"

  defp now, do: System.monotonic_time(:millisecond)

  defp read_stdin(main) do
    case IO.gets(:stdio, "") do
      text when is_binary(text) ->
        send(main, {:line, String.trim_trailing(text, "\n")})
        read_stdin(main)

      _eof_or_error ->
        System.halt(5)
    end
  end

  # Bounded by the caller's `timeout -s KILL` and by EOF.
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

  defp line(reply), do: IO.write(:stdio, JSON.encode!(reply) <> "\n")
end
